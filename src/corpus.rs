use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub const ALLOWED_METHODS: [&str; 4] = ["GET", "HEAD", "POST", "OPTIONS"];

pub const HOUR: f64 = 3600.0;

pub fn default_ua_class() -> String {
    "other".to_string()
}

mod body_json {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::value::RawValue;

    pub fn serialize<S: Serializer>(b: &Option<Bytes>, s: S) -> Result<S::Ok, S::Error> {
        match b {
            None => s.serialize_none(),
            Some(bytes) => {
                let text = std::str::from_utf8(bytes)
                    .map_err(serde::ser::Error::custom)?
                    .to_string();
                RawValue::from_string(text)
                    .map_err(serde::ser::Error::custom)?
                    .serialize(s)
            }
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Bytes>, D::Error> {
        let raw = Option::<Box<RawValue>>::deserialize(d)?;
        Ok(raw.map(|r| Bytes::from(r.get().as_bytes().to_vec())))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub ts: f64,
    pub duration: f64,
    pub method: String,
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub client: String,
    #[serde(default = "default_ua_class")]
    pub ua_class: String,
    #[serde(default, with = "body_json", skip_serializing_if = "Option::is_none")]
    pub body: Option<Bytes>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Default)]
pub struct Corpus {
    pub records: Vec<Record>,
    pub malformed: u64,
    pub skipped_method: u64,
}

#[must_use]
pub fn invalid_header(headers: &BTreeMap<String, String>) -> Option<&str> {
    headers
        .iter()
        .find(|(k, v)| {
            reqwest::header::HeaderName::from_bytes(k.as_bytes()).is_err()
                || reqwest::header::HeaderValue::from_str(v).is_err()
        })
        .map(|(k, _)| k.as_str())
}

fn intern_body(cache: &mut HashSet<Bytes>, body: Bytes) -> Bytes {
    if let Some(hit) = cache.get(body.as_ref()) {
        return hit.clone();
    }
    cache.insert(body.clone());
    body
}

fn open_reader(path: &Path) -> Result<Box<dyn Read>> {
    let file = File::open(path).with_context(|| format!("open corpus {}", path.display()))?;
    if path.extension().is_some_and(|e| e == "zst") {
        let dec = zstd::stream::read::Decoder::new(file)
            .with_context(|| format!("zstd decode {}", path.display()))?;
        Ok(Box::new(dec))
    } else {
        Ok(Box::new(file))
    }
}

enum Reject {
    Method(String),
    Malformed(String),
}

/// The serde message without its position, which is always line 1 here.
#[must_use]
pub fn json_reason(e: &serde_json::Error) -> String {
    let msg = e.to_string();
    match msg.rfind(" at line ") {
        Some(at) => msg[..at].to_string(),
        None => msg,
    }
}

fn parse_line(line: &[u8]) -> Result<Record, Reject> {
    let text = std::str::from_utf8(line)
        .map_err(|_| Reject::Malformed("the line is not valid UTF-8".to_string()))?;
    let rec: Record =
        serde_json::from_str(text.trim()).map_err(|e| Reject::Malformed(json_reason(&e)))?;
    if !ALLOWED_METHODS.contains(&rec.method.as_str()) {
        return Err(Reject::Method(format!(
            "method `{}` is not one of GET, HEAD, POST, OPTIONS",
            rec.method
        )));
    }
    if !rec.uri.starts_with('/') {
        return Err(Reject::Malformed(format!(
            "uri `{}` does not start with `/`",
            rec.uri
        )));
    }
    if rec.body.is_some() && rec.method != "POST" {
        return Err(Reject::Malformed("only POST may carry a body".to_string()));
    }
    if invalid_header(&rec.headers).is_some() {
        return Err(Reject::Malformed(
            "a header name or value is not valid HTTP".to_string(),
        ));
    }
    Ok(rec)
}

pub fn read(path: &Path) -> Result<Corpus> {
    let reader = BufReader::with_capacity(1 << 20, open_reader(path)?);
    let mut out = Corpus::default();
    let mut bodies: HashSet<Bytes> = HashSet::new();
    let mut first_skip: Option<(usize, String)> = None;
    for (i, line) in reader.split(b'\n').enumerate() {
        let line = line.with_context(|| format!("read corpus {}", path.display()))?;
        if line.trim_ascii().is_empty() {
            continue;
        }
        let reason = match parse_line(&line) {
            Ok(mut rec) => {
                if let Some(body) = rec.body.take() {
                    rec.body = Some(intern_body(&mut bodies, body));
                }
                out.records.push(rec);
                continue;
            }
            Err(Reject::Method(reason)) => {
                out.skipped_method += 1;
                reason
            }
            Err(Reject::Malformed(reason)) => {
                out.malformed += 1;
                reason
            }
        };
        first_skip.get_or_insert((i + 1, reason));
    }
    if out.records.is_empty() {
        match first_skip {
            Some((n, reason)) => bail!(
                "corpus {} holds no replayable record (line {n}: {reason})",
                path.display()
            ),
            None => bail!("corpus {} holds no replayable record", path.display()),
        }
    }
    out.records
        .sort_by(|a, b| a.ts.partial_cmp(&b.ts).unwrap_or(std::cmp::Ordering::Equal));
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowSpec {
    Full,
    PeakHour,
    Range,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Window {
    pub from: f64,
    pub to: f64,
    pub kind: String,
}

impl Window {
    #[must_use]
    pub fn label(&self) -> String {
        let a = fmt_utc(self.from);
        let b = fmt_utc(self.to);
        if self.to - self.from >= 60.0 && a.len() >= 16 && b.len() >= 16 && a[..10] == b[..10] {
            format!(
                "{} {}\u{2013}{} UTC ({})",
                &a[..10],
                &a[11..16],
                &b[11..16],
                self.kind
            )
        } else {
            format!("{a}\u{2013}{b} UTC ({})", self.kind)
        }
    }
}

#[must_use]
pub fn fmt_utc(ts: f64) -> String {
    #[allow(clippy::cast_possible_truncation)]
    let secs = ts.floor() as i64;
    jiff::Timestamp::from_second(secs).map_or_else(|_| format!("ts={ts}"), fmt_timestamp)
}

#[must_use]
pub fn fmt_timestamp(t: jiff::Timestamp) -> String {
    t.strftime("%Y-%m-%d %H:%M:%S").to_string()
}

pub fn parse_rfc3339(s: &str) -> Result<f64> {
    let t: jiff::Timestamp = s
        .parse()
        .map_err(|e| anyhow!("`{s}` is not RFC 3339 with a UTC offset: {e}"))?;
    #[allow(clippy::cast_precision_loss)]
    Ok(t.as_second() as f64 + f64::from(t.subsec_nanosecond()) / 1e9)
}

#[must_use]
pub fn peak_hour_start(records: &[Record]) -> Option<f64> {
    let mut best: Option<(i64, f64)> = None;
    let mut sums: std::collections::BTreeMap<i64, f64> = std::collections::BTreeMap::new();
    for r in records {
        #[allow(clippy::cast_possible_truncation)]
        let bucket = (r.ts / HOUR).floor() as i64;
        *sums.entry(bucket).or_insert(0.0) += r.duration;
    }
    for (bucket, sum) in sums {
        match best {
            Some((_, b)) if sum <= b => {}
            _ => best = Some((bucket, sum)),
        }
    }
    #[allow(clippy::cast_precision_loss)]
    best.map(|(bucket, _)| bucket as f64 * HOUR)
}

pub fn select(
    records: &[Record],
    spec: WindowSpec,
    range: Option<(f64, f64)>,
) -> Result<(Window, Vec<Record>)> {
    let (window, kept) = match spec {
        WindowSpec::Full => {
            let from = records.first().map_or(0.0, |r| r.ts);
            let to = records.last().map_or(0.0, |r| r.ts);
            (
                Window {
                    from,
                    to,
                    kind: "full".to_string(),
                },
                records.to_vec(),
            )
        }
        WindowSpec::PeakHour => {
            let from = peak_hour_start(records).unwrap_or_default();
            let to = from + HOUR;
            let kept = records
                .iter()
                .filter(|r| r.ts >= from && r.ts < to)
                .cloned()
                .collect();
            (
                Window {
                    from,
                    to,
                    kind: "peak-hour".to_string(),
                },
                kept,
            )
        }
        WindowSpec::Range => {
            let (from, to) = range.ok_or_else(|| anyhow!("--from and --to are both required"))?;
            if to <= from {
                bail!("--to must be after --from");
            }
            let kept = records
                .iter()
                .filter(|r| r.ts >= from && r.ts < to)
                .cloned()
                .collect();
            (
                Window {
                    from,
                    to,
                    kind: "range".to_string(),
                },
                kept,
            )
        }
    };
    if kept.is_empty() {
        bail!("no record falls inside {}", window.label());
    }
    Ok((window, kept))
}

#[must_use]
pub fn clients_first_seen(records: &[Record]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for r in records {
        if seen.insert(r.client.clone()) {
            out.push(r.client.clone());
        }
    }
    out
}

#[must_use]
pub fn count_5xx(records: &[Record]) -> u64 {
    records
        .iter()
        .filter(|r| r.status.is_some_and(|s| (500..600).contains(&s)))
        .count() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn rec(ts: f64, dur: f64, method: &str, client: &str) -> Record {
        Record {
            ts,
            duration: dur,
            method: method.to_string(),
            uri: "/".to_string(),
            status: Some(200),
            size: Some(0),
            client: client.to_string(),
            ua_class: "browser".to_string(),
            body: None,
            headers: BTreeMap::new(),
        }
    }

    fn sample_lines() -> String {
        let mut s = String::new();
        for (i, m) in ["GET", "HEAD", "POST", "OPTIONS", "PATCH"]
            .iter()
            .enumerate()
        {
            #[allow(clippy::cast_precision_loss)]
            let ts = 1_000_000.0 + i as f64;
            s.push_str(&format!(
                "{{\"ts\":{ts},\"duration\":0.1,\"method\":\"{m}\",\"uri\":\"/a\",\"status\":200,\"size\":3,\"client\":\"c-1\",\"ua_class\":\"browser\"}}\n"
            ));
        }
        s.push_str("not json at all\n");
        s
    }

    fn tmpdir() -> std::path::PathBuf {
        let base = std::env::temp_dir().join(format!(
            "reflood-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&base).unwrap();
        base
    }

    #[test]
    fn zst_and_plain_read_the_same() {
        let dir = tmpdir();
        let plain = dir.join("c.jsonl");
        let comp = dir.join("c.jsonl.zst");
        let text = sample_lines();
        std::fs::write(&plain, &text).unwrap();
        let mut enc = zstd::stream::write::Encoder::new(File::create(&comp).unwrap(), 3).unwrap();
        enc.write_all(text.as_bytes()).unwrap();
        enc.finish().unwrap();

        let a = read(&plain).unwrap();
        let b = read(&comp).unwrap();
        assert_eq!(a.records, b.records);
        assert_eq!(a.malformed, 1, "the bad line is counted");
        assert_eq!(a.skipped_method, 1, "PATCH is not replayable");
        let methods: Vec<&str> = a.records.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, ["GET", "HEAD", "POST", "OPTIONS"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn peak_hour_uses_duration_not_count() {
        let mut recs: Vec<Record> = (0..5).map(|i| rec(f64::from(i), 0.1, "GET", "a")).collect();
        recs.push(rec(3601.0, 30.0, "GET", "b"));
        recs.push(rec(3602.0, 30.0, "GET", "b"));
        assert!((peak_hour_start(&recs).unwrap() - 3600.0).abs() < f64::EPSILON);
        let (w, kept) = select(&recs, WindowSpec::PeakHour, None).unwrap();
        assert_eq!(kept.len(), 2);
        assert_eq!(w.kind, "peak-hour");
    }

    #[test]
    fn partial_hours_are_neither_dropped_nor_double_counted() {
        let recs = vec![
            rec(3599.0, 1.0, "GET", "a"),
            rec(3600.0, 1.0, "GET", "a"),
            rec(7199.0, 1.0, "GET", "a"),
            rec(7200.5, 5.0, "GET", "a"),
        ];
        let (_, full) = select(&recs, WindowSpec::Full, None).unwrap();
        assert_eq!(full.len(), 4, "full keeps every record");
        let (w, kept) = select(&recs, WindowSpec::PeakHour, None).unwrap();
        assert!((w.from - 7200.0).abs() < f64::EPSILON);
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn range_is_half_open() {
        let recs = vec![rec(10.0, 1.0, "GET", "a"), rec(20.0, 1.0, "GET", "a")];
        let (_, kept) = select(&recs, WindowSpec::Range, Some((10.0, 20.0))).unwrap();
        assert_eq!(kept.len(), 1, "[from, to): 10 is in, 20 is out");
    }

    #[test]
    fn empty_window_is_an_error() {
        let recs = vec![rec(10.0, 1.0, "GET", "a")];
        assert!(select(&recs, WindowSpec::Range, Some((100.0, 200.0))).is_err());
    }

    #[test]
    fn single_record_runs() {
        let recs = vec![rec(10.0, 1.0, "GET", "a")];
        let (w, kept) = select(&recs, WindowSpec::Full, None).unwrap();
        assert_eq!(kept.len(), 1);
        assert!((w.from - 10.0).abs() < f64::EPSILON);
    }

    #[test]
    fn rfc3339_needs_an_offset() {
        assert!(parse_rfc3339("2026-01-01T14:00:00").is_err());
        assert!(parse_rfc3339("2026-01-01 14:00:00").is_err());
        let z = parse_rfc3339("2026-01-01T14:00:00Z").unwrap();
        let off = parse_rfc3339("2026-01-01T16:00:00+02:00").unwrap();
        assert!((z - off).abs() < f64::EPSILON);
        assert!((z - 1_767_276_000.0).abs() < f64::EPSILON);
        let frac = parse_rfc3339("2026-01-01T16:00:00.25+02:00").unwrap();
        assert!((frac - 1_767_276_000.25).abs() < 1e-6);
    }

    #[test]
    fn utc_format_is_fixed() {
        assert_eq!(fmt_utc(1_767_276_000.0), "2026-01-01 14:00:00");
        assert_eq!(fmt_utc(1_767_225_600.9), "2026-01-01 00:00:00");
        assert_eq!(fmt_utc(5.0), "1970-01-01 00:00:05");
        assert_eq!(fmt_utc(-1.5), "1969-12-31 23:59:58");
        assert_eq!(fmt_utc(1e15), "ts=1000000000000000");
        let now = fmt_timestamp(jiff::Timestamp::now());
        assert_eq!(now.len(), 19, "{now}");
        assert_eq!((&now[4..5], &now[10..11], &now[13..14]), ("-", " ", ":"));
    }

    #[test]
    fn clients_keep_first_seen_order() {
        let recs = vec![
            rec(1.0, 0.0, "GET", "b"),
            rec(2.0, 0.0, "GET", "a"),
            rec(3.0, 0.0, "GET", "b"),
        ];
        assert_eq!(clients_first_seen(&recs), ["b", "a"]);
    }

    fn write(dir: &std::path::Path, text: &str) -> std::path::PathBuf {
        let p = dir.join("c.jsonl");
        std::fs::write(&p, text).unwrap();
        p
    }

    #[test]
    fn a_body_object_and_headers_are_read() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/v1/chat\",\"status\":200,\"size\":3,\"client\":\"c-1\",\"body\":{\"model\":\"gpt\",\"n\":2},\"headers\":{\"X-Flag\":\"yes\"}}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.malformed, 0);
        assert_eq!(c.skipped_method, 0);
        assert_eq!(c.records.len(), 1);
        let r = &c.records[0];
        assert_eq!(
            r.body.as_deref(),
            Some(b"{\"model\":\"gpt\",\"n\":2}".as_slice())
        );
        assert_eq!(r.headers.get("X-Flag").map(String::as_str), Some("yes"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_body_that_is_a_json_string_is_read_as_written() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":\"raw text with spaces\"}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 1);
        assert_eq!(
            c.records[0].body.as_deref(),
            Some(b"\"raw text with spaces\"".as_slice())
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_body_on_get_is_malformed() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{\"a\":1}}\n\
             {\"ts\":2.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 1, "only the POST is replayed");
        assert_eq!(c.malformed, 1, "the GET with a body counts as malformed");
        assert_eq!(c.skipped_method, 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_uri_without_a_leading_slash_is_malformed() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"@other.host/x\",\"client\":\"c-1\"}\n\
             {\"ts\":2.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"http://other.host/x\",\"client\":\"c-1\"}\n\
             {\"ts\":3.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"\",\"client\":\"c-1\"}\n\
             {\"ts\":4.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(
            c.records.len(),
            1,
            "only the uri with a leading slash is kept"
        );
        assert_eq!(c.records[0].uri, "/x");
        assert_eq!(c.malformed, 3);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_line_that_is_not_utf8_is_malformed_not_fatal() {
        let dir = tmpdir();
        let p = dir.join("c.jsonl");
        let mut bytes = b"{\"ts\":1.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"/\xff\",\"client\":\"c-1\"}\n".to_vec();
        bytes.extend_from_slice(
            b"{\"ts\":2.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        std::fs::write(&p, bytes).unwrap();
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 1);
        assert_eq!(c.malformed, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_corpus_with_no_replayable_record_names_the_first_bad_line() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "\n{\"ts\":1.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"x\",\"client\":\"c-1\"}\nnot json\n",
        );
        let err = read(&p).unwrap_err().to_string();
        assert!(err.contains("holds no replayable record"), "{err}");
        assert!(err.contains("line 2"), "the line is named: {err}");
        assert!(
            err.contains("uri `x` does not start with `/`"),
            "the reason is named: {err}"
        );

        let err = read(&write(&dir, "not json\n")).unwrap_err().to_string();
        assert!(err.contains("line 1: expected"), "{err}");
        assert!(!err.contains("at line"), "no position of the parser: {err}");

        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"PATCH\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        let err = read(&p).unwrap_err().to_string();
        assert!(err.contains("line 1: method `PATCH`"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_body_is_kept_byte_for_byte() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{ \"a\" : [1,  2] }}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(
            c.records[0].body.as_deref(),
            Some(b"{ \"a\" : [1,  2] }".as_slice()),
            "the send bytes are the corpus text, not a re-serialisation"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_record_without_body_and_headers_reads_with_none() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 1);
        assert!(c.records[0].body.is_none());
        assert!(c.records[0].headers.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn distinct_bodies_read_back_byte_for_byte() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.0,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{\"a\":1}}\n\
             {\"ts\":2.0,\"duration\":0.0,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{\"a\":2}}\n\
             {\"ts\":3.0,\"duration\":0.0,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{\"a\":1}}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 3, "interning keeps every record");
        let bodies: Vec<&[u8]> = c
            .records
            .iter()
            .map(|r| r.body.as_deref().unwrap())
            .collect();
        assert_eq!(bodies[0], b"{\"a\":1}".as_slice());
        assert_eq!(bodies[1], b"{\"a\":2}".as_slice());
        assert_eq!(bodies[2], bodies[0], "the repeat is the same copy");
        assert!(
            !std::ptr::eq(bodies[0].as_ptr(), bodies[1].as_ptr()),
            "different bodies stay different allocations"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_record_clone_shares_its_body_bytes() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":\"hello\"}\n",
        );
        let c = read(&p).unwrap();
        let clone = c.records[0].clone();
        let a = c.records[0].body.as_ref().unwrap();
        let b = clone.body.as_ref().unwrap();
        assert_eq!(a.as_ref(), b"\"hello\"".as_slice());
        assert!(
            std::ptr::eq(a.as_ptr(), b.as_ptr()),
            "cloning a record bumps a reference count, it does not copy the body"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn identical_bodies_are_one_allocation() {
        let dir = tmpdir();
        let p = dir.join("many.jsonl");
        let mut f = File::create(&p).unwrap();
        for i in 0..10_000 {
            writeln!(
                f,
                "{{\"ts\":{i}.0,\"duration\":0.0,\"method\":\"POST\",\"uri\":\"/\",\"client\":\"c\",\"body\":{{\"a\":1}}}}"
            )
            .unwrap();
        }
        drop(f);
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 10_000);
        let first = c.records[0].body.as_ref().unwrap().as_ptr();
        for r in &c.records {
            assert!(
                std::ptr::eq(first, r.body.as_ref().unwrap().as_ptr()),
                "every record points at the one interned copy"
            );
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_written_record_round_trips_through_valid_jsonl() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"body\":{ \"a\" : 1 }}\n\
             {\"ts\":2.0,\"duration\":0.1,\"method\":\"GET\",\"uri\":\"/x\",\"client\":\"c-1\"}\n",
        );
        let c = read(&p).unwrap();
        let out = serde_json::to_string(&c.records[0]).unwrap();
        let reparsed: Record = serde_json::from_str(&out).unwrap();
        assert_eq!(c.records[0], reparsed);
        assert!(out.contains("\"body\":{ \"a\" : 1 }"), "{out}");
        let plain = serde_json::to_string(&c.records[1]).unwrap();
        assert!(!plain.contains("body"), "{plain}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_record_header_with_an_invalid_value_is_malformed() {
        let dir = tmpdir();
        let p = write(
            &dir,
            "{\"ts\":1.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"headers\":{\"X-Bad\":\"a\\u0000b\"}}\n\
             {\"ts\":2.0,\"duration\":0.1,\"method\":\"POST\",\"uri\":\"/x\",\"client\":\"c-1\",\"headers\":{\"X-Ok\":\"fine\"}}\n",
        );
        let c = read(&p).unwrap();
        assert_eq!(c.records.len(), 1, "only the valid record is kept");
        assert_eq!(c.malformed, 1, "the bad header value counts as malformed");
        std::fs::remove_dir_all(&dir).ok();
    }
}
