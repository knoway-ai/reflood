use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::time::Instant;

use crate::metrics::{EventDef, MetricSet, Occ, Ref};
use crate::report::MetricStat;

#[derive(Debug, Default, Clone)]
pub struct Seen {
    pub count: u64,
    pub first: Option<Instant>,
    pub last: Option<Instant>,
    pub gaps: Vec<f64>,
    pub numbers: BTreeMap<String, Numbers>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Numbers {
    pub first: Option<f64>,
    pub last: Option<f64>,
    pub sum: f64,
}

#[derive(Debug)]
pub struct StreamDefs {
    sse_events: Vec<(String, EventDef)>,
    chunk_events: Vec<String>,
    all_events: Vec<String>,
    gaps_events: BTreeSet<String>,
    number_events: BTreeMap<String, BTreeSet<String>>,
    with_sse: bool,
}

impl StreamDefs {
    #[must_use]
    pub fn metric_set_gap_count(set: &MetricSet) -> usize {
        set.metrics()
            .iter()
            .filter(|m| m.kind_word() == "gaps")
            .count()
    }

    #[must_use]
    pub fn new(set: &MetricSet) -> Arc<Self> {
        let mut sse_events = Vec::new();
        let mut chunk_events = Vec::new();
        let mut all_events = Vec::new();
        let mut gaps_events = BTreeSet::new();
        let mut number_events: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for m in set.metrics() {
            if let Some(event) = m.gaps_event() {
                gaps_events.insert(event.to_string());
            }
            for src in m.value_sources() {
                if let crate::metrics::ValueSource::Event(r, pointer) = src {
                    number_events
                        .entry(r.name.clone())
                        .or_default()
                        .insert(pointer.clone());
                }
            }
        }
        for (name, def) in set.events() {
            all_events.push(name.clone());
            if def.chunk {
                chunk_events.push(name.clone());
            }
            if def.sse_event.is_some() || def.sse_json.is_some() {
                sse_events.push((name.clone(), def.clone()));
            }
        }
        Arc::new(Self {
            with_sse: !sse_events.is_empty(),
            sse_events,
            chunk_events,
            all_events,
            gaps_events,
            number_events,
        })
    }
}

#[derive(Debug)]
pub struct StreamTracker {
    defs: Arc<StreamDefs>,
    events: BTreeMap<String, Seen>,
    sse: Option<SseParser>,
}

impl StreamTracker {
    #[must_use]
    pub fn new(defs: &Arc<StreamDefs>) -> Self {
        let events = defs
            .all_events
            .iter()
            .map(|n| (n.clone(), Seen::default()))
            .collect();
        Self {
            defs: Arc::clone(defs),
            events,
            sse: defs.with_sse.then(SseParser::new),
        }
    }

    fn record(&mut self, name: &str, at: Instant, numbers: impl Fn(&str) -> Option<f64>) {
        let wants_gaps = self.defs.gaps_events.contains(name);
        let number_pointers = self.defs.number_events.get(name);
        if let Some(seen) = self.events.get_mut(name) {
            if wants_gaps && let Some(l) = seen.last {
                seen.gaps.push((at - l).as_secs_f64() * 1000.0);
            }
            seen.count += 1;
            if seen.first.is_none() {
                seen.first = Some(at);
            }
            seen.last = Some(at);
            if let Some(pointers) = number_pointers {
                for p in pointers {
                    if let Some(n) = numbers(p) {
                        let slots = seen.numbers.entry(p.clone()).or_default();
                        if slots.first.is_none() {
                            slots.first = Some(n);
                        }
                        slots.last = Some(n);
                        slots.sum += n;
                    }
                }
            }
        }
    }

    pub fn on_chunk(&mut self, chunk: &[u8], at: Instant) {
        let defs = Arc::clone(&self.defs);
        for name in &defs.chunk_events {
            self.record(name, at, |_| None);
        }
        let Some(sse) = &mut self.sse else {
            return;
        };
        for ev in sse.feed(chunk) {
            self.match_sse(ev, at, &defs);
        }
    }

    pub fn finish(&mut self, at: Instant) {
        let Some(sse) = &mut self.sse else {
            return;
        };
        let defs = Arc::clone(&self.defs);
        for ev in sse.finish() {
            self.match_sse(ev, at, &defs);
        }
    }

    fn match_sse(&mut self, ev: SseEvent, at: Instant, defs: &StreamDefs) {
        let mut json: Option<Option<serde_json::Value>> = None;
        for (name, def) in &defs.sse_events {
            if let Some(want) = &def.sse_event
                && *want != ev.event
            {
                continue;
            }
            let wants_number = defs.number_events.contains_key(name);
            if let Some(pointer) = &def.sse_json {
                if json.is_none() {
                    json = Some(serde_json::from_str(&ev.data).ok());
                }
                let Some(value) = json.as_ref().and_then(|j| j.as_ref()) else {
                    continue;
                };
                let Some(value) = value.pointer(pointer) else {
                    continue;
                };
                if value.is_null() {
                    continue;
                }
                if def.non_empty && is_empty_value(value) {
                    continue;
                }
            }
            if wants_number {
                if json.is_none() {
                    json = Some(serde_json::from_str(&ev.data).ok());
                }
                let parsed = json.as_ref().and_then(|j| j.as_ref());
                self.record(name, at, |p| {
                    parsed
                        .and_then(|v| v.pointer(p))
                        .and_then(serde_json::Value::as_f64)
                });
            } else {
                self.record(name, at, |_| None);
            }
        }
    }

    #[must_use]
    pub fn occurrence(&self, r: &Ref) -> Option<Instant> {
        let seen = self.events.get(&r.name)?;
        match r.occ {
            Occ::First => seen.first,
            _ => seen.last,
        }
    }

    #[must_use]
    pub fn count_of(&self, event: &str) -> u64 {
        self.events.get(event).map_or(0, |s| s.count)
    }

    #[must_use]
    pub fn numbers_of(&self, event: &str, pointer: &str) -> Numbers {
        self.events
            .get(event)
            .and_then(|s| s.numbers.get(pointer))
            .copied()
            .unwrap_or_default()
    }

    pub fn take_gaps(&mut self, event: &str) -> (Vec<f64>, u64) {
        match self.events.get_mut(event) {
            Some(s) => (std::mem::take(&mut s.gaps), s.count),
            None => (Vec::new(), 0),
        }
    }

    #[must_use]
    pub fn took_drop(&self) -> bool {
        self.sse.as_ref().is_some_and(SseParser::took_drop)
    }
}

fn is_empty_value(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::String(s) => s.is_empty(),
        serde_json::Value::Array(a) => a.is_empty(),
        serde_json::Value::Object(o) => o.is_empty(),
        _ => false,
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
struct SseEvent {
    event: String,
    data: String,
}

const TAIL_CAP: usize = 16 << 20;

pub const TAIL_CAP_MIB: usize = TAIL_CAP >> 20;

#[derive(Debug, Default)]
pub struct SseParser {
    buf: Vec<u8>,
    start: usize,
    cr_open: bool,
    bom_seen: usize,
    cap_hit: bool,
    fresh: bool,
    event: String,
    data: Vec<String>,
    dropped: u64,
}

impl SseParser {
    fn new() -> Self {
        Self {
            fresh: true,
            ..Self::default()
        }
    }

    fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        if chunk.is_empty() {
            return Vec::new();
        }
        if self.cr_open {
            self.cr_open = false;
            if chunk.first() == Some(&b'\n') {
                return self.drain(&chunk[1..]);
            }
        }
        self.drain(chunk)
    }

    fn finish(&mut self) -> Vec<SseEvent> {
        self.drain(&[])
    }

    fn drain(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        if self.fresh {
            const BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];
            let n = self.unread().len();
            let head: Option<u8> = n.checked_sub(1).map(|_| self.buf[self.start]);
            if self.bom_seen > 0 || head == Some(BOM[0]) {
                while self.bom_seen < 3
                    && self.bom_seen < n
                    && self.buf[self.start + self.bom_seen] == BOM[self.bom_seen]
                {
                    self.bom_seen += 1;
                }
                if self.bom_seen == 3 {
                    self.fresh = false;
                    self.start += 3;
                } else if n <= self.bom_seen {
                    return out;
                } else {
                    self.fresh = false;
                }
            } else {
                self.fresh = false;
            }
        }
        if self.cap_hit {
            let bytes_len = self.unread().len();
            let eol = self
                .unread()
                .iter()
                .position(|b| *b == b'\n' || *b == b'\r');
            match eol {
                Some(pos) => {
                    let eol_was_cr = self.buf[self.start + pos] == b'\r';
                    let mut end = pos + 1;
                    if eol_was_cr && self.buf.get(self.start + pos + 1) == Some(&b'\n') {
                        end += 1;
                    }
                    self.start += end;
                    self.cap_hit = false;
                    self.cr_open = eol_was_cr && pos + 1 == bytes_len;
                }
                None => {
                    self.dropped += self.unread().len() as u64;
                    self.start = self.buf.len();
                    self.compact();
                    return out;
                }
            }
        }
        while let Some((lo, hi, end, cr_open)) = self.line_span() {
            if hi - lo > TAIL_CAP {
                self.dropped += (hi + end - lo) as u64;
                self.start = hi + end;
                self.cr_open |= cr_open;
                continue;
            }
            let decoded = String::from_utf8_lossy(&self.buf[lo..hi]).into_owned();
            if let Some(ev) = self.line(&decoded) {
                out.push(ev);
            }
            if cr_open {
                self.cr_open = true;
            }
            self.start = hi + end;
        }
        self.compact();
        out
    }

    fn line_span(&self) -> Option<(usize, usize, usize, bool)> {
        let bytes = &self.buf[self.start..];
        let pos = bytes.iter().position(|b| *b == b'\n' || *b == b'\r')?;
        let lo = self.start;
        let hi = self.start + pos;
        let cr_open = bytes[pos] == b'\r' && pos + 1 == bytes.len();
        let end = match (bytes[pos], bytes.get(pos + 1)) {
            (b'\r', Some(b'\n')) => 2,
            _ => 1,
        };
        Some((lo, hi, end, cr_open))
    }

    fn unread(&self) -> &[u8] {
        &self.buf[self.start..]
    }

    fn compact(&mut self) {
        if self.unread().len() <= TAIL_CAP {
            if self.start > 0 {
                self.buf.drain(..self.start);
                self.start = 0;
            }
            return;
        }
        self.cap_hit = true;
        self.dropped += self.unread().len() as u64;
        self.start = self.buf.len();
    }

    #[cfg(test)]
    fn dropped(&self) -> u64 {
        self.dropped
    }

    pub fn took_drop(&self) -> bool {
        self.dropped > 0
    }

    fn line(&mut self, line: &str) -> Option<SseEvent> {
        if line.is_empty() {
            if self.data.is_empty() {
                self.event.clear();
                return None;
            }
            let event = std::mem::take(&mut self.event);
            let data = std::mem::take(&mut self.data);
            return Some(SseEvent {
                data: data.join("\n"),
                event: if event.is_empty() {
                    "message".to_string()
                } else {
                    event
                },
            });
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "event" => self.event = value.to_string(),
            "data" => self.data.push(value.to_string()),
            _ => {}
        }
        None
    }
}

/// The histogram holds microseconds; `sum_ms` and `count` are exact.
pub struct GapPool {
    hist: hdrhistogram::Histogram<u64>,
    sum_ms: f64,
    count: u64,
    missing: u64,
}

impl GapPool {
    pub fn new() -> Self {
        Self {
            hist: hdrhistogram::Histogram::<u64>::new(3).expect("3 significant digits"),
            sum_ms: 0.0,
            count: 0,
            missing: 0,
        }
    }

    pub fn fold(&mut self, observations: u64, gaps: &[f64]) {
        if observations < 2 {
            self.missing += 1;
        }
        for g in gaps {
            #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
            let us = (g * 1000.0).max(0.0) as u64;
            let _ = self.hist.record(us);
            self.sum_ms += g;
            self.count += 1;
        }
    }

    #[must_use]
    pub fn stats(&self, report: &[String], replay_secs: f64) -> Vec<MetricStat> {
        if self.count == 0 {
            return Vec::new();
        }
        let hist_us = |q: f64| self.hist.value_at_quantile(q) as f64 / 1000.0;
        report
            .iter()
            .filter_map(|stat| {
                let value = match stat.as_str() {
                    "min" => self.hist.min() as f64 / 1000.0,
                    "p50" => hist_us(0.50),
                    "p90" => hist_us(0.90),
                    "p95" => hist_us(0.95),
                    "p99" => hist_us(0.99),
                    "max" => self.hist.max() as f64 / 1000.0,
                    "mean" => self.sum_ms / self.count as f64,
                    "sum" => self.sum_ms,
                    "rate" if replay_secs > 0.0 => self.sum_ms / replay_secs,
                    _ => return None,
                };
                Some(MetricStat {
                    stat: stat.clone(),
                    value: value.max(0.0),
                })
            })
            .collect()
    }

    pub fn samples(&self) -> u64 {
        self.count
    }

    pub fn missing(&self) -> u64 {
        self.missing
    }
}

impl Default for GapPool {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_all(chunks: &[&str]) -> Vec<(String, String)> {
        let mut sse = SseParser::new();
        let mut out = Vec::new();
        for c in chunks {
            for ev in sse.feed(c.as_bytes()) {
                out.push((ev.event, ev.data));
            }
        }
        for ev in sse.finish() {
            out.push((ev.event, ev.data));
        }
        out
    }

    fn check_every_split(stream: &str, expected: &[(String, String)]) -> Result<(), String> {
        let bytes = stream.as_bytes();
        for cut in 0..=bytes.len() {
            let mut sse = SseParser::new();
            let mut got = Vec::new();
            for part in [&bytes[..cut], &[], &bytes[cut..]] {
                for ev in sse.feed(part) {
                    got.push((ev.event, ev.data));
                }
            }
            for ev in sse.finish() {
                got.push((ev.event, ev.data));
            }
            if got != expected {
                return Err(format!("split at byte {cut}: got {got:?}"));
            }
        }
        Ok(())
    }

    #[test]
    fn sse_lines_end_with_lf_crlf_or_cr() {
        let evs = parse_all(&["event: a\ndata: 1\n\n"]);
        assert_eq!(evs, [("a".to_string(), "1".to_string())]);
        let evs = parse_all(&["event: a\r\ndata: 1\r\n\r\n"]);
        assert_eq!(evs, [("a".to_string(), "1".to_string())]);
        let evs = parse_all(&["event: a\rdata: 1\r\r"]);
        assert_eq!(evs, [("a".to_string(), "1".to_string())]);
    }

    #[test]
    fn sse_every_byte_split_of_an_lf_stream_gives_the_same_events() {
        let stream = "event: a\ndata: {\"x\":1}\n\n: c\ndata: 2\n\n";
        let expected = vec![
            ("a".to_string(), "{\"x\":1}".to_string()),
            ("message".to_string(), "2".to_string()),
        ];
        check_every_split(stream, &expected).unwrap_or_else(|e| panic!("{e}"));
    }

    #[test]
    fn sse_every_byte_split_of_a_crlf_stream_gives_the_same_events() {
        let stream = "event: a\r\ndata: {\"x\":1}\r\n\r\n: c\r\ndata: 2\r\n\r\n";
        let expected = vec![
            ("a".to_string(), "{\"x\":1}".to_string()),
            ("message".to_string(), "2".to_string()),
        ];
        check_every_split(stream, &expected).unwrap_or_else(|e| panic!("{e}"));
    }

    #[test]
    fn sse_every_byte_split_of_a_cr_stream_gives_the_same_events() {
        let stream = "event: a\rdata: {\"x\":1}\r\r: c\rdata: 2\r\r";
        let expected = vec![
            ("a".to_string(), "{\"x\":1}".to_string()),
            ("message".to_string(), "2".to_string()),
        ];
        check_every_split(stream, &expected).unwrap_or_else(|e| panic!("{e}"));
    }

    #[test]
    fn sse_a_cr_at_a_chunk_edge_is_never_a_fake_empty_line() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"event: x\r").is_empty());
        let evs = sse.feed(b"\ndata: {\"a\":1}\n\n");
        assert_eq!(evs.len(), 1, "one event, not a fake one first");
        assert_eq!(evs[0].event, "x");
        assert_eq!(evs[0].data, "{\"a\":1}");
        let mut sse = SseParser::new();
        assert!(sse.feed(b"data: 1\r").is_empty());
        let got: Vec<(String, String)> = sse
            .feed(b"\n\n")
            .into_iter()
            .map(|e| (e.event, e.data))
            .collect();
        assert_eq!(
            got,
            [("message".to_string(), "1".to_string())],
            "the CRLF pair ends the data line once"
        );
    }

    #[test]
    fn sse_an_empty_chunk_changes_no_parser_state() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"").is_empty());
        assert!(sse.feed(b"\xEF\xBB\xBF").is_empty());
        assert!(sse.feed(b"").is_empty());
        let evs = sse.feed(b"data: 1\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "1".to_string())],
            "the BOM still applies after empty chunks"
        );
        let mut sse = SseParser::new();
        assert!(sse.feed(b"event: x\r").is_empty());
        assert!(sse.feed(b"").is_empty());
        let evs = sse.feed(b"\ndata: {\"a\":1}\n\n");
        assert_eq!(evs.len(), 1, "one event, not a fake one first");
        assert_eq!(evs[0].event, "x");
        assert_eq!(evs[0].data, "{\"a\":1}");
    }

    #[test]
    fn sse_an_event_type_without_data_dispatches_nothing() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"event: ping\n\n").is_empty());
        let evs = sse.feed(b"data: {\"a\":1}\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "{\"a\":1}".to_string())],
            "the typeless ping frame dispatched nothing and left no type"
        );
    }

    #[test]
    fn sse_an_empty_data_line_still_counts() {
        let evs = parse_all(&["data:\n\n"]);
        assert_eq!(evs, [("message".to_string(), "".to_string())]);
        let evs = parse_all(&["event: e\r", "data:\r\r"]);
        assert_eq!(evs, [("e".to_string(), "".to_string())]);
    }

    #[test]
    fn sse_cap_recovery_consumes_a_crlf_and_times_lines_at_their_chunk() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"event: x\n").is_empty());
        assert!(
            sse.feed(&vec![b'x'; TAIL_CAP * 2]).is_empty(),
            "the line is dropped"
        );
        assert!(
            sse.feed(b"\r\n").is_empty(),
            "the CRLF is consumed silently"
        );
        let evs = sse.feed(b"data: 7\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("x".to_string(), "7".to_string())],
            "the dropped line dispatches nothing and leaves the type: \
             the frame continues with data 7 and dispatches at its own chunk"
        );
        let mut sse = SseParser::new();
        assert!(sse.feed(&vec![b'x'; TAIL_CAP * 2]).is_empty());
        assert!(sse.feed(b"\r").is_empty(), "a trailing CR is held back");
        let evs = sse.feed(b"\ndata: 8\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "8".to_string())],
            "no fake empty line: the CR of the CRLF is consumed once and \
             the event after the recovery dispatches at its own chunk"
        );
    }

    #[test]
    fn sse_a_2_mib_line_fed_in_small_chunks_is_kept_whole() {
        let mut sse = SseParser::new();
        let mut line = b"data: ".to_vec();
        line.resize(line.len() + (2 << 20), b'a');
        line.extend_from_slice(b"\n\n");
        let mut got = Vec::new();
        for piece in line.chunks(16 << 10) {
            for ev in sse.feed(piece) {
                got.push((ev.event, ev.data));
            }
        }
        for ev in sse.finish() {
            got.push((ev.event, ev.data));
        }
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1.len(), 2 << 20, "the whole 2 MiB line arrived");
        assert!(!sse.took_drop(), "nothing was dropped");
    }

    #[test]
    fn sse_a_line_over_the_cap_is_dropped_and_reported() {
        let mut sse = SseParser::new();
        let mut line = b"data: ".to_vec();
        line.resize(line.len() + TAIL_CAP + 1, b'a');
        line.extend_from_slice(b"\n\n");
        assert!(sse.feed(&line).is_empty(), "the over-cap line is dropped");
        assert!(sse.took_drop(), "the drop is visible");
        let evs = sse.feed(b"data: 10\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "10".to_string())],
            "the next line parses normally"
        );
    }

    #[test]
    fn sse_the_rest_of_the_chunk_after_an_over_cap_line_parses_at_once() {
        let mut sse = SseParser::new();
        let mut line = b"data: ".to_vec();
        line.resize(line.len() + TAIL_CAP + 1, b'a');
        assert!(sse.feed(&line).is_empty());
        let got: Vec<(String, String)> = sse
            .feed(b"aaa\ndata: 1\n\n")
            .into_iter()
            .map(|e| (e.event, e.data))
            .collect();
        assert_eq!(got, [("message".to_string(), "1".to_string())]);
        assert!(sse.took_drop());
    }

    #[test]
    fn sse_a_cr_that_ends_an_over_cap_line_joins_the_next_lf() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"data: a\n").is_empty());
        let mut line = b"data: ".to_vec();
        line.resize(line.len() + TAIL_CAP + 1, b'x');
        assert!(sse.feed(&line).is_empty());
        assert!(sse.feed(b"x\r").is_empty());
        let got: Vec<(String, String)> = sse
            .feed(b"\ndata: b\n\n")
            .into_iter()
            .map(|e| (e.event, e.data))
            .collect();
        assert_eq!(got, [("message".to_string(), "a\nb".to_string())]);
    }

    #[test]
    fn sse_a_cr_that_ends_a_whole_over_cap_line_joins_the_next_lf() {
        let mut sse = SseParser::new();
        assert!(sse.feed(b"data: a\n").is_empty());
        let mut line = b"data: ".to_vec();
        line.resize(line.len() + TAIL_CAP + 1, b'x');
        line.push(b'\r');
        assert!(sse.feed(&line).is_empty());
        let got: Vec<(String, String)> = sse
            .feed(b"\ndata: b\n\n")
            .into_iter()
            .map(|e| (e.event, e.data))
            .collect();
        assert_eq!(got, [("message".to_string(), "a\nb".to_string())]);
    }

    #[test]
    fn sse_an_emoji_split_across_chunks_stays_whole() {
        let stream = "data: look \u{1F600} now\n\n";
        let expected = vec![("message".to_string(), "look \u{1F600} now".to_string())];
        check_every_split(stream, &expected).unwrap_or_else(|e| panic!("{e}"));
    }

    #[test]
    fn sse_a_bom_at_the_start_is_skipped() {
        let evs = parse_all(&["\u{FEFF}data: 1\n\n"]);
        assert_eq!(evs, [("message".to_string(), "1".to_string())]);
        let mut sse = SseParser::new();
        assert!(sse.feed(&[0xEF, 0xBB]).is_empty());
        let evs = sse.feed(b"\xBFdata: 1\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "1".to_string())],
            "the split BOM never reaches the data"
        );
    }

    #[test]
    fn sse_a_body_without_line_endings_is_capped() {
        let mut sse = SseParser::new();
        let blob = vec![b'x'; TAIL_CAP * 4];
        assert!(sse.feed(&blob).is_empty(), "no line end, no event");
        assert!(
            sse.unread().len() <= TAIL_CAP,
            "the tail never grows past the cap"
        );
        assert!(sse.dropped() >= (TAIL_CAP * 3) as u64, "the cap dropped");
        let mut sse = SseParser::new();
        sse.feed(&blob);
        assert!(sse.feed(b"more\n").is_empty(), "the dropped line is gone");
        let evs = sse.feed(b"data: 7\n\n");
        let got: Vec<(String, String)> = evs.into_iter().map(|e| (e.event, e.data)).collect();
        assert_eq!(
            got,
            [("message".to_string(), "7".to_string())],
            "the line after the dropped one parses normally"
        );
    }

    #[test]
    fn sse_a_line_split_across_chunks_is_one_line() {
        let evs = parse_all(&["data: hel", "lo\n\n"]);
        assert_eq!(evs, [("message".to_string(), "hello".to_string())]);
    }

    #[test]
    fn sse_an_event_split_across_chunks_dispatches_once() {
        let evs = parse_all(&["event: to", "ken\ndata: {\"x\":", "1}\n", "\n"]);
        assert_eq!(evs, [("token".to_string(), "{\"x\":1}".to_string())]);
    }

    #[test]
    fn sse_multi_line_data_joins_with_lf() {
        let evs = parse_all(&["data: one\ndata: two\n\n"]);
        assert_eq!(evs, [("message".to_string(), "one\ntwo".to_string())]);
    }

    #[test]
    fn sse_a_comment_is_ignored() {
        let evs = parse_all(&[": ping\n\n"]);
        assert!(evs.is_empty(), "a comment alone dispatches nothing");
        let evs = parse_all(&[": ping\ndata: 1\n\n"]);
        assert_eq!(evs, [("message".to_string(), "1".to_string())]);
    }

    #[test]
    fn sse_colon_with_and_without_a_space() {
        let evs = parse_all(&["data: x\n\n"]);
        assert_eq!(evs, [("message".to_string(), "x".to_string())]);
        let evs = parse_all(&["data:x\n\n"]);
        assert_eq!(evs, [("message".to_string(), "x".to_string())]);
        let evs = parse_all(&["data:  two spaces\n\n"]);
        assert_eq!(
            evs,
            [("message".to_string(), " two spaces".to_string())],
            "only one space is dropped"
        );
    }

    #[test]
    fn sse_done_is_just_data() {
        let evs = parse_all(&["data: [DONE]\n\n"]);
        assert_eq!(evs, [("message".to_string(), "[DONE]".to_string())]);
    }

    #[test]
    fn sse_a_stream_without_a_final_empty_line_dispatches_nothing() {
        let evs = parse_all(&["data: 1\ndata: 2\n"]);
        assert!(evs.is_empty(), "no dispatch without the empty line");
        let evs = parse_all(&["data: 1\n", "\n"]);
        assert_eq!(evs, [("message".to_string(), "1".to_string())]);
    }

    #[test]
    fn sse_a_default_event_type_is_message() {
        let evs = parse_all(&["data: 1\n\n"]);
        assert_eq!(evs[0].0, "message");
    }

    fn tracked(set_text: &str, chunks: &[&str]) -> StreamTracker {
        let input = crate::metrics::parse("t.toml", set_text);
        let set = crate::metrics::validate(&[input]).expect("a valid set");
        let defs = StreamDefs::new(&set);
        let mut t = StreamTracker::new(&defs);
        for (i, c) in chunks.iter().enumerate() {
            t.on_chunk(
                c.as_bytes(),
                Instant::now() + std::time::Duration::from_secs(i as u64),
            );
        }
        t.finish(Instant::now());
        t
    }

    fn seen_of(t: &StreamTracker, name: &str) -> Seen {
        t.events.get(name).cloned().unwrap_or_default()
    }

    #[test]
    fn matchers_sse_event_alone() {
        let t = tracked(
            "[events]\ne = { sse_event = \"delta\" }\n",
            &["event: delta\ndata: x\n\n", "event: other\ndata: y\n\n"],
        );
        assert_eq!(seen_of(&t, "e").count, 1, "only the delta event");
    }

    #[test]
    fn matchers_sse_json_alone() {
        let t = tracked(
            "[events]\ne = { sse_json = \"/a\" }\n",
            &[
                "data: {\"a\": 1}\n\n",
                "data: {\"b\": 2}\n\n",
                "data: [DONE]\n\n",
            ],
        );
        assert_eq!(seen_of(&t, "e").count, 1, "only the JSON with /a");
    }

    #[test]
    fn matchers_sse_event_with_sse_json() {
        let t = tracked(
            "[events]\ne = { sse_event = \"delta\", sse_json = \"/v\" }\n",
            &[
                "event: delta\ndata: {\"v\": 1}\n\n",
                "event: other\ndata: {\"v\": 1}\n\n",
                "event: delta\ndata: {\"w\": 1}\n\n",
            ],
        );
        assert_eq!(seen_of(&t, "e").count, 1, "both keys must hold");
    }

    #[test]
    fn matchers_non_empty_refuses_empty_shapes() {
        let t = tracked(
            "[events]\ne = { sse_json = \"/c\", non_empty = true }\n",
            &[
                "data: {\"c\": \"\"}\n\n",
                "data: {\"c\": []}\n\n",
                "data: {\"c\": {}}\n\n",
                "data: {\"c\": \"tok\"}\n\n",
                "data: {\"c\": 0}\n\n",
            ],
        );
        assert_eq!(seen_of(&t, "e").count, 2, "only the string and the 0");
    }

    #[test]
    fn matchers_a_null_pointer_value_never_matches() {
        let t = tracked(
            "[events]\ne = { sse_json = \"/c\" }\n",
            &["data: {\"c\": null}\n\n", "data: {\"c\": 1}\n\n"],
        );
        assert_eq!(seen_of(&t, "e").count, 1);
    }

    #[test]
    fn matchers_data_that_is_not_json_matches_nothing() {
        let t = tracked(
            "[events]\ne = { sse_json = \"/c\" }\n",
            &["data: [DONE]\n\n", "data: not json\n\n"],
        );
        assert_eq!(seen_of(&t, "e").count, 0);
    }

    #[test]
    fn matchers_chunk_true_matches_every_chunk() {
        let t = tracked(
            "[events]\nc = { chunk = true }\n\n[metrics]\ng = { gaps = \"c\" }\n",
            &["abc", "def", "ghi"],
        );
        assert_eq!(seen_of(&t, "c").count, 3);
        assert_eq!(seen_of(&t, "c").gaps.len(), 2, "gaps between the three");
    }

    #[test]
    fn gaps_are_kept_only_for_events_a_gaps_metric_reads() {
        let t = tracked(
            "[events]\na = { chunk = true }\nb = { chunk = true }\n\n\
             [metrics]\ng = { gaps = \"a\" }\n",
            &["x", "y", "z"],
        );
        assert_eq!(seen_of(&t, "a").gaps.len(), 2, "a feeds the gaps metric");
        assert!(seen_of(&t, "b").gaps.is_empty(), "b does not");
    }

    #[test]
    fn matchers_no_sse_matcher_means_no_parsing() {
        let t = tracked("[events]\nc = { chunk = true }\n", &["data: x\n\n"]);
        assert_eq!(seen_of(&t, "c").count, 1, "one chunk, no SSE work");
        assert!(t.sse.is_none(), "the parser was never built");
    }

    #[test]
    fn timers_use_first_and_last_of_a_declared_event() {
        let t = tracked("[events]\ne = { chunk = true }\n", &["a", "b", "c"]);
        let seen = seen_of(&t, "e");
        assert_eq!(seen.count, 3);
        assert!(seen.first.unwrap() < seen.last.unwrap());
    }

    #[test]
    fn gap_pool_statistics_read_milliseconds() {
        let mut pool = GapPool::new();
        for _ in 0..8 {
            pool.fold(9, &[20.0]);
        }
        let named = ["sum", "mean", "rate", "p50"];
        let report: Vec<String> = named.iter().map(ToString::to_string).collect();
        let stats = pool.stats(&report, 0.16);
        let get = |n: &str| {
            stats
                .iter()
                .find(|s| s.stat == n)
                .map(|s| s.value)
                .unwrap_or(f64::NAN)
        };
        assert!((get("sum") - 160.0).abs() < 1e-9, "sum {} ms", get("sum"));
        assert!((get("mean") - 20.0).abs() < 1e-9, "mean {} ms", get("mean"));
        assert!((get("rate") - 1000.0).abs() < 1e-9, "rate {}", get("rate"));
        assert!(
            (18.0..=22.0).contains(&get("p50")),
            "p50 {} ms is the quantised 20 ms",
            get("p50")
        );
    }

    #[test]
    fn gap_pool_missing_counts_requests_with_one_occurrence() {
        let mut pool = GapPool::new();
        pool.fold(5, &[20.0, 20.0]);
        pool.fold(1, &[]);
        pool.fold(0, &[]);
        assert_eq!(pool.samples(), 2);
        assert_eq!(pool.missing(), 2);
    }
}
