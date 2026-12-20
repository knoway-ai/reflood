use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use rand::{Rng, SeedableRng};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::corpus::{self, ALLOWED_METHODS, Record};

fn default_weight() -> f64 {
    1.0
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub method: String,
    pub uri: String,
    #[serde(default)]
    pub body: Option<Box<RawValue>>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "corpus::default_ua_class")]
    pub ua_class: String,
    #[serde(default = "default_weight")]
    pub weight: f64,
}

pub fn read_templates(path: &Path) -> Result<Vec<Template>> {
    let file = File::open(path).with_context(|| format!("open template {}", path.display()))?;
    let reader = BufReader::with_capacity(1 << 16, file);
    let mut out = Vec::new();
    for (i, line) in reader.lines().enumerate() {
        let n = i + 1;
        let at = format!("{}:{n}", path.display());
        let line = line.with_context(|| format!("read template {}", path.display()))?;
        let line = line.trim();
        if line.is_empty() {
            bail!("template {at}: the line is blank");
        }
        let t: Template = serde_json::from_str(line)
            .map_err(|e| anyhow!("template {at}: {}", crate::corpus::json_reason(&e)))?;
        check_template(&at, &t)?;
        out.push(t);
    }
    if out.is_empty() {
        bail!("template file {} holds no template", path.display());
    }
    check_weights(path, &out)?;
    Ok(out)
}

fn check_weights(path: &Path, templates: &[Template]) -> Result<()> {
    let at = |i: usize| format!("{}:{}", path.display(), i + 1);
    let mut total = 0.0f64;
    for (i, t) in templates.iter().enumerate() {
        slide(&mut total, &at(i), t.weight)?;
    }
    if !total.is_finite() {
        bail!(
            "template file {}: the weights sum to {}, which is not finite",
            path.display(),
            total
        );
    }
    let mut back = 0.0f64;
    for (i, t) in templates.iter().enumerate().rev() {
        slide(&mut back, &at(i), t.weight)?;
    }
    Ok(())
}

fn slide(total: &mut f64, at: &str, weight: f64) -> Result<()> {
    let before = *total;
    *total += weight;
    if *total == before {
        bail!(
            "template {at}: weight {weight} does not change the running total, \
             it can never be picked"
        );
    }
    Ok(())
}

fn check_template(at: &str, t: &Template) -> Result<()> {
    if !ALLOWED_METHODS.contains(&t.method.as_str()) {
        bail!(
            "template {at}: method `{}` is not one of GET, HEAD, POST, OPTIONS",
            t.method
        );
    }
    if !t.uri.starts_with('/') {
        bail!("template {at}: uri `{}` does not start with `/`", t.uri);
    }
    if t.body.is_some() && t.method != "POST" {
        bail!("template {at}: only POST may carry a body");
    }
    if !t.weight.is_finite() || t.weight <= 0.0 {
        bail!(
            "template {at}: weight must be a positive number, got {}",
            t.weight
        );
    }
    if let Some(name) = corpus::invalid_header(&t.headers) {
        bail!("template {at}: header `{name}` has a name or value that is not valid HTTP");
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arrival {
    Uniform,
    Poisson,
}

pub fn parse_arrival(s: &str) -> Result<Arrival> {
    match s {
        "uniform" => Ok(Arrival::Uniform),
        "poisson" => Ok(Arrival::Poisson),
        other => bail!("--arrival wants `uniform` or `poisson`, got `{other}`"),
    }
}

pub trait Arrivals {
    fn next(&mut self) -> f64;
}

pub struct Uniform {
    rate: f64,
    i: u64,
}

impl Uniform {
    #[must_use]
    pub fn new(rate: f64) -> Self {
        Self { rate, i: 0 }
    }
}

impl Arrivals for Uniform {
    fn next(&mut self) -> f64 {
        #[allow(clippy::cast_precision_loss)]
        let off = self.i as f64 / self.rate;
        self.i += 1;
        off
    }
}

pub struct Poisson {
    rate: f64,
    rng: rand::rngs::StdRng,
    pos: f64,
}

impl Poisson {
    #[must_use]
    pub fn new(rate: f64, seed: u64) -> Self {
        Self {
            rate,
            rng: rand::rngs::StdRng::seed_from_u64(seed),
            pos: 0.0,
        }
    }
}

impl Arrivals for Poisson {
    fn next(&mut self) -> f64 {
        // `u` lies in (0, 1], so `-ln(u)` is the standard exponential with mean 1.
        let u = 1.0 - self.rng.random::<f64>();
        self.pos += -u.ln() / self.rate;
        self.pos
    }
}

#[must_use]
pub fn pick<'t>(templates: &'t [Template], rng: &mut rand::rngs::StdRng) -> &'t Template {
    let total: f64 = templates.iter().map(|t| t.weight).sum();
    let mut drawn = rng.random_range(0.0f64..total);
    for t in templates {
        drawn -= t.weight;
        if drawn < 0.0 {
            return t;
        }
    }
    templates
        .last()
        .expect("read_templates refuses an empty file")
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct GenStats {
    pub written: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct GenSpec {
    pub rate: f64,
    pub duration: f64,
    pub start_ts: f64,
    pub arrival: Arrival,
    pub seed: u64,
    pub clients: u64,
}

fn arrivals_of(spec: &GenSpec) -> Box<dyn Arrivals> {
    match spec.arrival {
        Arrival::Uniform => Box::new(Uniform::new(spec.rate)),
        Arrival::Poisson => Box::new(Poisson::new(spec.rate, spec.seed ^ 0x5eed_1234)),
    }
}

pub fn run(out: &Path, spec: GenSpec, templates: &[Template]) -> Result<GenStats> {
    let mut arrivals = arrivals_of(&spec);
    let first = arrivals.next();
    if first >= spec.duration {
        bail!(
            "no request fits: --duration {n} s holds no arrival at --rate {r} per second",
            n = spec.duration,
            r = spec.rate
        );
    }
    let tmp = temp_path(out);
    let zst = out.extension().is_some_and(|e| e == "zst");
    let outcome = write_stream(&tmp, zst, first, &mut *arrivals, spec, templates)
        .with_context(|| format!("write {}", out.display()));
    match outcome {
        Ok(stats) => {
            if let Err(e) = std::fs::rename(&tmp, out) {
                let _ = std::fs::remove_file(&tmp);
                return Err(anyhow!(e).context(format!("write {}", out.display())));
            }
            Ok(stats)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(e)
        }
    }
}

pub fn temp_path(out: &Path) -> std::path::PathBuf {
    let mut os = out.as_os_str().to_os_string();
    os.push(format!(".tmp-{}", std::process::id()));
    std::path::PathBuf::from(os)
}

fn write_stream(
    tmp: &Path,
    zst: bool,
    first: f64,
    arrivals: &mut dyn Arrivals,
    spec: GenSpec,
    templates: &[Template],
) -> Result<GenStats> {
    let file = File::create(tmp).with_context(|| format!("create {}", tmp.display()))?;
    let mut stats = GenStats::default();
    if zst {
        let enc = zstd::stream::write::Encoder::new(file, 3)
            .with_context(|| format!("zstd encode {}", tmp.display()))?;
        let mut writer = BufWriter::with_capacity(1 << 20, enc);
        write_records(&mut writer, first, arrivals, spec, templates, &mut stats)?;
        let enc = writer
            .into_inner()
            .map_err(|e| e.into_error())
            .with_context(|| format!("write {}", tmp.display()))?;
        enc.finish()
            .with_context(|| format!("zstd encode {}", tmp.display()))?;
    } else {
        let mut writer = BufWriter::with_capacity(1 << 20, file);
        write_records(&mut writer, first, arrivals, spec, templates, &mut stats)?;
        writer
            .flush()
            .with_context(|| format!("flush {}", tmp.display()))?;
    }
    Ok(stats)
}

fn write_records<W: Write>(
    writer: &mut W,
    mut offset: f64,
    arrivals: &mut dyn Arrivals,
    spec: GenSpec,
    templates: &[Template],
    stats: &mut GenStats,
) -> Result<()> {
    let mut rng = rand::rngs::StdRng::seed_from_u64(spec.seed ^ 0xfeed_beef);
    loop {
        if offset >= spec.duration {
            return Ok(());
        }
        let t = pick(templates, &mut rng);
        let slot = stats.written % spec.clients;
        let rec = Record {
            ts: spec.start_ts + offset,
            duration: 0.0,
            method: t.method.clone(),
            uri: t.uri.clone(),
            status: None,
            size: None,
            client: format!("c-{}", slot + 1),
            ua_class: t.ua_class.clone(),
            body: t
                .body
                .as_ref()
                .map(|r| Bytes::copy_from_slice(r.get().as_bytes())),
            headers: t.headers.clone(),
        };
        writeln!(writer, "{}", serde_json::to_string(&rec)?)?;
        stats.written += 1;
        offset = arrivals.next();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir() -> std::path::PathBuf {
        let base = std::env::temp_dir().join(format!(
            "reflood-gen-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&base).unwrap();
        base
    }

    fn tpl(method: &str, uri: &str, weight: f64) -> Template {
        Template {
            method: method.to_string(),
            uri: uri.to_string(),
            body: None,
            headers: BTreeMap::new(),
            ua_class: "other".to_string(),
            weight,
        }
    }

    fn spec(rate: f64, duration: f64, arrival: Arrival, start_ts: f64) -> GenSpec {
        GenSpec {
            rate,
            duration,
            start_ts,
            arrival,
            seed: 1,
            clients: 1,
        }
    }

    fn read_lines(path: &Path) -> Vec<String> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn uniform_offsets_are_exact() {
        let mut u = Uniform::new(4.0);
        for i in 0..8 {
            #[allow(clippy::cast_precision_loss)]
            let want = i as f64 / 4.0;
            let got = u.next();
            assert!(got == want, "request {i}: {got} != {want}");
        }
    }

    #[test]
    fn uniform_records_land_on_the_exact_grid() {
        let dir = tmpdir();
        let out = dir.join("u.jsonl");
        let s = spec(4.0, 2.5, Arrival::Uniform, 1000.0);
        let stats = run(&out, s, &[tpl("GET", "/", 1.0)]).unwrap();
        assert_eq!(stats.written, 10, "offsets 0 through 2.25 at 4 per second");
        let c = corpus::read(&out).unwrap();
        assert_eq!(c.records.len(), 10);
        assert_eq!(c.malformed, 0, "every generated line parses back");
        for (i, r) in c.records.iter().enumerate() {
            #[allow(clippy::cast_precision_loss)]
            let want = 1000.0 + i as f64 / 4.0;
            assert!(r.ts == want, "request {i}: ts {} != {want}", r.ts);
            assert_eq!(r.duration, 0.0);
            assert_eq!(r.status, None);
            assert_eq!(r.size, None);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_uniform_rate_writes_rate_times_duration_records() {
        let dir = tmpdir();
        let out = dir.join("n.jsonl");
        for rate in [3.0, 7.0, 49.0, 98.0, 1000.0] {
            let stats = run(
                &out,
                spec(rate, 1.0, Arrival::Uniform, 0.0),
                &[tpl("GET", "/", 1.0)],
            )
            .unwrap();
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let want = rate as u64;
            assert_eq!(stats.written, want, "--rate {rate} --duration 1");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn poisson_mean_gap_is_within_5_percent_of_the_rate() {
        let rate = 50.0;
        let mut p = Poisson::new(rate, 7);
        let mut last = 0.0;
        for _ in 0..10_000 {
            last = p.next();
        }
        let mean = last / 10_000.0;
        let want = 1.0 / rate;
        let rel = (mean - want).abs() / want;
        assert!(rel < 0.05, "mean gap {mean}, want {want} (rel {rel})");
    }

    #[test]
    fn the_same_seed_writes_the_same_bytes() {
        let dir = tmpdir();
        let a = dir.join("a.jsonl");
        let b = dir.join("b.jsonl");
        let templates = [
            tpl("GET", "/a", 1.0),
            tpl("POST", "/b", 2.0),
            tpl("GET", "/c", 1.0),
        ];
        let s = GenSpec {
            rate: 20.0,
            duration: 5.0,
            start_ts: 1767225600.0,
            arrival: Arrival::Poisson,
            seed: 42,
            clients: 3,
        };
        run(&a, s, &templates).unwrap();
        run(&b, s, &templates).unwrap();
        let bya = std::fs::read(&a).unwrap();
        let byb = std::fs::read(&b).unwrap();
        assert!(!bya.is_empty());
        assert_eq!(bya, byb, "the same seed writes byte-identical files");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn weights_pick_templates_in_proportion() {
        let templates = [tpl("GET", "/one", 1.0), tpl("POST", "/three", 3.0)];
        let mut rng = rand::rngs::StdRng::seed_from_u64(11);
        let mut count = [0usize; 2];
        for _ in 0..10_000 {
            let t = pick(&templates, &mut rng);
            let slot = usize::from(t.uri == "/three");
            count[slot] += 1;
        }
        let n = 10_000.0;
        let share = count[0] as f64 / n;
        let want = 0.25;
        let rel = (share - want).abs() / want;
        assert!(
            rel < 0.05,
            "first share {share}, want {want} (rel {rel}): {count:?}"
        );
        let share3 = count[1] as f64 / n;
        let want3 = 0.75;
        let rel3 = (share3 - want3).abs() / want3;
        assert!(
            rel3 < 0.05,
            "second share {share3}, want {want3} (rel {rel3}): {count:?}"
        );
    }

    #[test]
    fn clients_rotate_in_turn() {
        let dir = tmpdir();
        let out = dir.join("c.jsonl");
        let s = GenSpec {
            clients: 3,
            ..spec(10.0, 1.0, Arrival::Uniform, 1000.0)
        };
        let stats = run(&out, s, &[tpl("GET", "/", 1.0)]).unwrap();
        assert_eq!(stats.written, 10);
        let lines = read_lines(&out);
        let clients: Vec<String> = lines
            .iter()
            .map(|l| serde_json::from_str::<Record>(l).unwrap().client)
            .collect();
        assert_eq!(
            clients,
            [
                "c-1", "c-2", "c-3", "c-1", "c-2", "c-3", "c-1", "c-2", "c-3", "c-1"
            ]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_bad_template_line_names_the_line() {
        let dir = tmpdir();
        let p = dir.join("t.jsonl");
        std::fs::write(&p, "{\"method\":\"GET\",\"uri\":\"/a\"}\nnot json\n").unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains(":2"), "the line number is in: {err}");
        assert!(err.contains("t.jsonl"), "the file is in: {err}");

        std::fs::write(
            &p,
            "{\"method\":\"GET\",\"uri\":\"/a\"}\n{\"method\":\"GET\",\"uri\":\"/b\",\"body\":{\"a\":1}}\n",
        )
        .unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains(":2"), "the line number is in: {err}");
        assert!(err.contains("body"), "the reason is in: {err}");

        std::fs::write(&p, "{\"method\":\"GET\",\"uri\":\"@other.host/x\"}\n").unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains(":1"), "the line number is in: {err}");
        assert!(
            err.contains("uri `@other.host/x` does not start with `/`"),
            "the reason is in: {err}"
        );

        std::fs::write(
            &p,
            "{\"method\":\"GET\",\"uri\":\"/a\",\"headers\":{\"X-Bad\":\"a\\u0000b\"}}\n",
        )
        .unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains("header `X-Bad`"), "the header is named: {err}");

        std::fs::write(&p, "{\"method\":\"GET\",\"uri\":\"/a\",\"weight\":0}\n").unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains(":1"), "the line number is in: {err}");
        assert!(err.contains("weight"), "the reason is in: {err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn zst_output_reads_back_with_the_right_count() {
        let dir = tmpdir();
        let out = dir.join("g.jsonl.zst");
        let s = spec(10.0, 3.0, Arrival::Uniform, 1000.0);
        let stats = run(&out, s, &[tpl("GET", "/", 1.0)]).unwrap();
        assert_eq!(stats.written, 30);
        let c = corpus::read(&out).unwrap();
        assert_eq!(c.records.len(), 30, "corpus::read counts the zst file");
        assert_eq!(c.malformed, 0);
        assert_eq!(c.records[0].client, "c-1");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_write_error_leaves_no_file_and_no_temporary() {
        let dir = tmpdir();
        let out = dir.join("o.jsonl");
        std::fs::create_dir(&out).unwrap();
        let err = run(
            &out,
            spec(10.0, 1.0, Arrival::Uniform, 1000.0),
            &[tpl("GET", "/", 1.0)],
        )
        .unwrap_err();
        assert!(out.is_dir(), "the rename onto a directory failed");
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
        assert!(
            format!("{err:#}").contains(&out.display().to_string()),
            "the error names the output path: {err:#}"
        );
        for entry in std::fs::read_dir(out.parent().unwrap()).unwrap() {
            let name = entry.unwrap().file_name();
            assert!(
                !name.to_string_lossy().contains(".tmp-"),
                "no temporary file left: {name:?}"
            );
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_normal_run_leaves_only_the_output_file() {
        let dir = tmpdir();
        let out = dir.join("o.jsonl.zst");
        run(
            &out,
            spec(10.0, 1.0, Arrival::Uniform, 1000.0),
            &[tpl("GET", "/", 1.0)],
        )
        .unwrap();
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["o.jsonl.zst"], "only the renamed file: {names:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_infinite_weight_total_is_refused() {
        let dir = tmpdir();
        let p = dir.join("t.jsonl");
        std::fs::write(
            &p,
            "{\"method\":\"GET\",\"uri\":\"/a\",\"weight\":1e308}\n{\"method\":\"GET\",\"uri\":\"/b\",\"weight\":1e308}\n",
        )
        .unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(
            err.contains("not finite"),
            "the total is named as not finite: {err}"
        );
        assert!(err.contains("t.jsonl"), "the file is named: {err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_weight_that_cannot_change_the_total_is_refused() {
        let dir = tmpdir();
        let p = dir.join("t.jsonl");
        std::fs::write(
            &p,
            "{\"method\":\"GET\",\"uri\":\"/a\",\"weight\":5e-324}\n{\"method\":\"GET\",\"uri\":\"/b\",\"weight\":2}\n",
        )
        .unwrap();
        let err = read_templates(&p).unwrap_err().to_string();
        assert!(err.contains(":1"), "the line is named: {err}");
        assert!(
            err.contains("does not change the running total"),
            "the reason is named: {err}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_duration_too_short_for_one_request_is_an_error() {
        let dir = tmpdir();
        let out = dir.join("e.jsonl");
        let s = spec(1.0, 0.0, Arrival::Uniform, 1000.0);
        let err = run(&out, s, &[tpl("GET", "/", 1.0)]).unwrap_err();
        assert!(err.to_string().contains("no request fits"), "{err}");
        assert!(!out.exists(), "nothing was created: {}", out.display());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn arrival_and_field_defaults() {
        assert_eq!(parse_arrival("uniform").unwrap(), Arrival::Uniform);
        assert_eq!(parse_arrival("poisson").unwrap(), Arrival::Poisson);
        assert!(parse_arrival("burst").is_err());
        let t: Template = serde_json::from_str("{\"method\":\"GET\",\"uri\":\"/\"}").unwrap();
        assert_eq!(t.ua_class, "other");
        assert_eq!(t.weight, 1.0);
        assert!(t.body.is_none());
        let dir = tmpdir();
        let p = dir.join("t.jsonl");
        std::fs::write(&p, "{\"method\":\"GET\",\"uri\":\"/\",\"boyd\":1}\n").unwrap();
        assert!(read_templates(&p).unwrap_err().to_string().contains(":1"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_generated_post_body_is_kept_byte_for_byte() {
        let dir = tmpdir();
        let out = dir.join("b.jsonl");
        let mut t = tpl("POST", "/v1/chat", 1.0);
        t.body = Some(
            serde_json::value::RawValue::from_string("{ \"model\" : \"gpt\" }".to_string())
                .unwrap(),
        );
        run(
            &out,
            spec(1.0, 1.0, Arrival::Uniform, 1000.0),
            std::slice::from_ref(&t),
        )
        .unwrap();
        let c = corpus::read(&out).unwrap();
        assert_eq!(c.records.len(), 1);
        assert_eq!(
            c.records[0].body.as_deref(),
            Some(b"{ \"model\" : \"gpt\" }".as_slice())
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
