use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Sender, channel};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::probe::RouteStats;

#[must_use]
pub fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    let idx = ((p * sorted.len() as f64).floor() as usize).min(sorted.len() - 1);
    Some(sorted[idx])
}

#[must_use]
pub fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

#[must_use]
pub fn csv_line(cells: &[String]) -> String {
    cells
        .iter()
        .map(|c| csv_field(c))
        .collect::<Vec<_>>()
        .join(",")
}

pub struct CsvWriter {
    tx: Option<Sender<Vec<String>>>,
    handle: tokio::task::JoinHandle<Result<()>>,
    path: PathBuf,
}

impl CsvWriter {
    pub fn create(path: &Path, header: &[&str]) -> Result<Self> {
        let file =
            std::fs::File::create(path).with_context(|| format!("create {}", path.display()))?;
        let (tx, rx) = channel::<Vec<String>>();
        let head: Vec<String> = header.iter().map(ToString::to_string).collect();
        let owned = path.to_path_buf();
        let for_task = owned.clone();
        let handle = tokio::task::spawn_blocking(move || -> Result<()> {
            let mut out = BufWriter::with_capacity(1 << 16, file);
            writeln!(out, "{}", csv_line(&head))?;
            while let Ok(row) = rx.recv() {
                writeln!(out, "{}", csv_line(&row))?;
            }
            out.flush()
                .with_context(|| format!("flush {}", for_task.display()))?;
            Ok(())
        });
        Ok(Self {
            tx: Some(tx),
            handle,
            path: owned,
        })
    }

    pub fn row(&self, cells: Vec<String>) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(cells);
        }
    }

    pub async fn finish(mut self) -> Result<()> {
        self.tx = None;
        self.handle
            .await
            .with_context(|| format!("writer task for {}", self.path.display()))?
    }
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file = std::fs::File::open(path).with_context(|| format!("hash {}", path.display()))?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut hasher)?;
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Fail(String),
    Aborted(String),
    TargetDown(String),
}

impl Verdict {
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::Fail(_) => 1,
            Verdict::Aborted(_) => 3,
            Verdict::TargetDown(_) => 4,
        }
    }

    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::Fail(_) => "FAIL",
            Verdict::Aborted(_) => "ABORTED",
            Verdict::TargetDown(_) => "TARGET-DOWN",
        }
    }

    #[must_use]
    pub fn reason(&self) -> String {
        match self {
            Verdict::Pass => "every rule held".to_string(),
            Verdict::Fail(r) | Verdict::Aborted(r) | Verdict::TargetDown(r) => r.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct RuleConfig {
    pub probe_ratio: f64,
    pub probe_floor_ms: f64,
    pub slow_p50_ms: f64,
    pub slow_max_ms: f64,
    pub lag_p99_ms: f64,
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            probe_ratio: 3.0,
            probe_floor_ms: 100.0,
            slow_p50_ms: 1000.0,
            slow_max_ms: 10000.0,
            lag_p99_ms: 100.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Manifest {
    pub label: String,
    pub base: String,
    pub window: String,
    pub window_from: f64,
    pub window_to: f64,
    pub speed: f64,
    pub corpus_path: String,
    pub corpus_sha256: String,
    pub reflood_version: String,
    pub started_utc: String,
    pub ended_utc: String,
    pub client_count: usize,
    pub source_range: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UaRow {
    pub ua_class: String,
    pub n: u64,
    pub then: BTreeMap<String, u64>,
    pub now: BTreeMap<String, u64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub p99_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub client_seconds: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SlowPath {
    pub prefix: Option<String>,
    pub n: u64,
    pub p50_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProbeRow {
    pub route: String,
    pub control_median_ms: Option<f64>,
    pub replay_p99_ms: Option<f64>,
    pub ratio: Option<f64>,
    pub replay_samples: usize,
    pub errors: usize,
    pub verdict: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GuardRow {
    pub window: u32,
    pub at_utc: String,
    pub rate: Option<f64>,
    pub outcome: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricStat {
    pub stat: String,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricRow {
    pub name: String,
    pub kind: String,
    pub unit: String,
    pub samples: u64,
    pub missing: u64,
    pub stats: Vec<MetricStat>,
}

#[cfg(test)]
#[must_use]
pub fn metric_stats(report: &[String], sorted: &[f64], replay_secs: f64) -> Vec<MetricStat> {
    if sorted.is_empty() {
        return Vec::new();
    }
    let n = sorted.len();
    let sum: f64 = sorted.iter().sum();
    let mean = sum / n as f64;
    crate::hist::pick_stats(
        report,
        [sorted[0], sorted[n - 1], sum, mean],
        replay_secs,
        |p| percentile(sorted, p),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitDir {
    Max,
    Min,
}

#[derive(Debug, Clone)]
pub struct MetricLimit {
    pub metric: String,
    pub stat: String,
    pub dir: LimitDir,
    pub value: f64,
}

#[must_use]
pub fn stat_unit(unit: &str, stat: &str) -> String {
    if stat == "rate" {
        format!("{unit}/s")
    } else {
        unit.to_string()
    }
}

#[must_use]
pub fn esc(s: &str) -> String {
    s.replace('|', "\\|")
}

#[must_use]
pub fn fmt_value(v: f64) -> String {
    if v == v.trunc() && v.abs() < 1e15 {
        format!("{v:.0}")
    } else {
        format!("{v:.3}")
    }
}

fn stat_cell(v: f64, unit: &str) -> String {
    let num = fmt_value(v);
    if unit.is_empty() {
        num
    } else {
        format!("{num} {unit}")
    }
}

#[must_use]
pub fn stat_of(row: &MetricRow, stat: &str) -> Option<f64> {
    row.stats.iter().find(|s| s.stat == stat).map(|s| s.value)
}

#[must_use]
pub fn metric_rule_rows(
    limits: &[MetricLimit],
    rows: &[MetricRow],
) -> (Vec<RuleRow>, Option<String>) {
    let mut out = Vec::new();
    let mut first_fail = None;
    for l in limits {
        let word = match l.dir {
            LimitDir::Max => "\u{2264}",
            LimitDir::Min => "\u{2265}",
        };
        let unit = rows
            .iter()
            .find(|r| r.name == l.metric)
            .map(|r| r.unit.as_str())
            .unwrap_or("");
        let unit = stat_unit(unit, &l.stat);
        let limit_cell = format!("{word} {}", stat_cell(l.value, &unit));
        let (measured, verdict) = match rows.iter().find(|r| r.name == l.metric) {
            Some(row) => match stat_of(row, &l.stat) {
                Some(v) => {
                    let held = match l.dir {
                        LimitDir::Max => v <= l.value,
                        LimitDir::Min => v >= l.value,
                    };
                    (stat_cell(v, &unit), if held { "PASS" } else { "FAIL" })
                }
                None => ("not measured".to_string(), "FAIL"),
            },
            None => ("not measured".to_string(), "FAIL"),
        };
        if verdict == "FAIL" && first_fail.is_none() {
            first_fail = Some(format!(
                "metric {} {} {} (limit {limit_cell})",
                l.metric, l.stat, measured
            ));
        }
        out.push(RuleRow {
            rule: format!("metric {} {}", l.metric, l.stat),
            limit: limit_cell,
            measured,
            verdict: verdict.to_string(),
        });
    }
    (out, first_fail)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RuleRow {
    pub rule: String,
    pub limit: String,
    pub measured: String,
    pub verdict: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Summary {
    pub duration_secs: f64,
    pub control_secs: f64,
    pub replay_secs: f64,
    pub corpus_lines: u64,
    pub physical_calls: u64,
    pub dropped: u64,
    pub max_inflight: u64,
    pub send_lag_p99_ms: Option<f64>,
    pub open_fds: u64,
    pub errors: u64,
    pub replay_5xx: u64,
    pub corpus_5xx: u64,
    pub probe_ticks_dropped: u64,
    pub corpus_malformed: u64,
    pub corpus_skipped_method: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Ramp {
    pub secs: f64,
    pub until_ts: f64,
    pub requests: u64,
    pub errors: u64,
    pub error_kinds: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Warm {
    pub requested: u64,
    pub opened: u64,
    pub errors: u64,
    pub secs: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Cap {
    pub max_in_flight: u64,
    pub peak: u64,
    pub wait_ms: [Option<f64>; 3],
    pub latency_ms: [Option<f64>; 3],
    pub planned_ms: [Option<f64>; 3],
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Report {
    pub verdict: String,
    pub reason: String,
    pub manifest: Manifest,
    pub summary: Summary,
    pub ua: Vec<UaRow>,
    pub slow_path: SlowPath,
    pub probe: Vec<ProbeRow>,
    pub guard: Vec<GuardRow>,
    pub rules: Vec<RuleRow>,
    pub rule_config: RuleConfig,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metrics: Vec<MetricRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ramp: Option<Ramp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm: Option<Warm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<Cap>,
}

pub struct RuleInput<'a> {
    pub slow: &'a SlowPath,
    pub replay_5xx: u64,
    pub corpus_5xx: u64,
    pub replay_errors: u64,
    pub lag_p99_ms: Option<f64>,
}

fn lag_ms(v: Option<f64>) -> String {
    v.map_or_else(|| "n/a".to_string(), |x| format!("{x:.0} ms"))
}

#[must_use]
pub fn ms(v: Option<f64>) -> String {
    v.map_or_else(|| "-".to_string(), |x| format!("{x:.0}"))
}

fn three_ms([p50, p99, max]: [Option<f64>; 3]) -> String {
    format!("p50 {} ms, p99 {} ms, max {} ms", ms(p50), ms(p99), ms(max))
}

#[must_use]
pub fn probe_rows(cfg: RuleConfig, stats: &[RouteStats]) -> Vec<ProbeRow> {
    stats
        .iter()
        .map(|s| {
            let ratio = match (s.control_median, s.replay_p99) {
                (Some(c), Some(p)) if c > 0.0 => Some(p / c),
                _ => None,
            };
            let verdict = if s.replay_samples < 5 {
                "WARN"
            } else if let (Some(c), Some(p)) = (s.control_median, s.replay_p99) {
                let limit = (cfg.probe_ratio * c).max(cfg.probe_floor_ms);
                if p <= limit { "PASS" } else { "FAIL" }
            } else {
                "WARN"
            };
            ProbeRow {
                route: s.route.clone(),
                control_median_ms: s.control_median,
                replay_p99_ms: s.replay_p99,
                ratio,
                replay_samples: s.replay_samples,
                errors: s.errors,
                verdict: verdict.to_string(),
            }
        })
        .collect()
}

fn probe_tally(rows: &[ProbeRow]) -> String {
    let count = |v: &str| rows.iter().filter(|r| r.verdict == v).count();
    let mut s = format!("{}/{} routes PASS", count("PASS"), rows.len());
    let warn = count("WARN");
    if warn > 0 {
        let _ = write!(s, ", {warn} WARN");
    }
    s
}

#[must_use]
pub fn evaluate(cfg: RuleConfig, input: &RuleInput, rows: &[ProbeRow]) -> (Vec<RuleRow>, Verdict) {
    let mut rules = Vec::new();
    let mut first_fail: Option<String> = None;
    let mut fail = |reason: String| {
        if first_fail.is_none() {
            first_fail = Some(reason);
        }
    };

    let failed: Vec<&ProbeRow> = rows.iter().filter(|r| r.verdict == "FAIL").collect();
    rules.push(RuleRow {
        rule: "probe route latency".to_string(),
        limit: format!(
            "p99 \u{2264} max({:.1}\u{d7} control median, {:.0} ms)",
            cfg.probe_ratio, cfg.probe_floor_ms
        ),
        measured: probe_tally(rows),
        verdict: if failed.is_empty() { "PASS" } else { "FAIL" }.to_string(),
    });
    if let Some(worst) = failed
        .iter()
        .max_by(|a, b| a.ratio.unwrap_or(0.0).total_cmp(&b.ratio.unwrap_or(0.0)))
    {
        fail(format!(
            "probe {} p99 {:.1}\u{d7} control median (limit {:.1}\u{d7})",
            worst.route,
            worst.ratio.unwrap_or(0.0),
            cfg.probe_ratio
        ));
    }

    let probe_errors: usize = rows.iter().map(|r| r.errors).sum();
    rules.push(RuleRow {
        rule: "probe errors".to_string(),
        limit: "0".to_string(),
        measured: probe_errors.to_string(),
        verdict: if probe_errors == 0 { "PASS" } else { "FAIL" }.to_string(),
    });
    if probe_errors > 0 {
        fail(format!("{probe_errors} probe requests failed (limit 0)"));
    }

    let slow_label = input
        .slow
        .prefix
        .clone()
        .unwrap_or_else(|| "(none)".to_string());
    if input.slow.n == 0 {
        rules.push(RuleRow {
            rule: format!("slow path {slow_label}"),
            limit: format!(
                "p50 < {:.0} ms, max < {:.0} ms",
                cfg.slow_p50_ms, cfg.slow_max_ms
            ),
            measured: "no matching request".to_string(),
            verdict: "PASS".to_string(),
        });
    } else {
        let p50_ok = input.slow.p50_ms.is_some_and(|v| v < cfg.slow_p50_ms);
        let max_ok = input.slow.max_ms.is_some_and(|v| v < cfg.slow_max_ms);
        rules.push(RuleRow {
            rule: format!("slow path {slow_label}"),
            limit: format!(
                "p50 < {:.0} ms, max < {:.0} ms",
                cfg.slow_p50_ms, cfg.slow_max_ms
            ),
            measured: format!(
                "p50 {} ms, max {} ms",
                ms(input.slow.p50_ms),
                ms(input.slow.max_ms)
            ),
            verdict: if p50_ok && max_ok { "PASS" } else { "FAIL" }.to_string(),
        });
        if !p50_ok {
            fail(format!(
                "slow path {slow_label} p50 {} ms (limit {:.0} ms)",
                ms(input.slow.p50_ms),
                cfg.slow_p50_ms
            ));
        } else if !max_ok {
            fail(format!(
                "slow path {slow_label} max {} ms (limit {:.0} ms)",
                ms(input.slow.max_ms),
                cfg.slow_max_ms
            ));
        }
    }

    let five_ok = input.replay_5xx <= input.corpus_5xx;
    rules.push(RuleRow {
        rule: "replay 5xx".to_string(),
        limit: format!("\u{2264} {} (corpus)", input.corpus_5xx),
        measured: input.replay_5xx.to_string(),
        verdict: if five_ok { "PASS" } else { "FAIL" }.to_string(),
    });
    if !five_ok {
        fail(format!(
            "replay returned {} 5xx, the corpus recorded {}",
            input.replay_5xx, input.corpus_5xx
        ));
    }

    rules.push(RuleRow {
        rule: "replay errors".to_string(),
        limit: "0".to_string(),
        measured: input.replay_errors.to_string(),
        verdict: if input.replay_errors == 0 {
            "PASS"
        } else {
            "FAIL"
        }
        .to_string(),
    });
    if input.replay_errors > 0 {
        fail(format!(
            "{} replay requests failed (limit 0)",
            input.replay_errors
        ));
    }

    let lag_ok = input.lag_p99_ms.is_none_or(|v| v <= cfg.lag_p99_ms);
    rules.push(RuleRow {
        rule: "scheduler send lag".to_string(),
        limit: format!("p99 \u{2264} {:.0} ms", cfg.lag_p99_ms),
        measured: lag_ms(input.lag_p99_ms),
        verdict: if lag_ok { "PASS" } else { "FAIL" }.to_string(),
    });
    if !lag_ok {
        fail(format!(
            "TOOL-LAGGED: p99 send lag {} (limit {:.0} ms) \u{2014} the tool, not the target",
            lag_ms(input.lag_p99_ms),
            cfg.lag_p99_ms
        ));
    }

    let verdict = first_fail.map_or(Verdict::Pass, Verdict::Fail);
    (rules, verdict)
}

#[must_use]
pub fn fmt_dur(secs: f64) -> String {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let total = secs.max(0.0).round() as u64;
    format!("{}m{:02}s", total / 60, total % 60)
}

#[must_use]
pub fn fmt_num(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push('\u{202f}');
        }
        out.push(c);
    }
    out
}

fn hist(map: &BTreeMap<String, u64>) -> String {
    if map.is_empty() {
        return "-".to_string();
    }
    map.iter()
        .map(|(k, v)| format!("{k}\u{d7}{v}"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[must_use]
#[allow(clippy::too_many_lines)]
pub fn render_md(r: &Report) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "# reflood {} \u{2014} {}", r.manifest.label, r.verdict);
    let _ = writeln!(s, "reason: {}", r.reason);
    let _ = writeln!(s);
    let _ = writeln!(
        s,
        "window: {} at {:.1}\u{d7}",
        r.manifest.window, r.manifest.speed
    );
    let warm = r
        .warm
        .as_ref()
        .map(|w| format!(" + warm-up {}", fmt_dur(w.secs)))
        .unwrap_or_default();
    let _ = writeln!(
        s,
        "duration: {} (control {}{warm} + replay {})",
        fmt_dur(r.summary.duration_secs),
        fmt_dur(r.summary.control_secs),
        fmt_dur(r.summary.replay_secs)
    );
    let _ = writeln!(
        s,
        "requests: {} corpus lines \u{2192} {} calls, {} dropped, max in-flight {}",
        fmt_num(r.summary.corpus_lines),
        fmt_num(r.summary.physical_calls),
        fmt_num(r.summary.dropped),
        r.summary.max_inflight
    );
    let tally = probe_tally(&r.probe);
    let worst = r
        .probe
        .iter()
        .max_by(|a, b| a.ratio.unwrap_or(0.0).total_cmp(&b.ratio.unwrap_or(0.0)));
    match worst {
        Some(w) if w.ratio.is_some() => {
            let _ = writeln!(
                s,
                "probe: {tally} (worst ratio {:.1}\u{d7} on {})",
                w.ratio.unwrap_or(0.0),
                w.route
            );
        }
        _ => {
            let _ = writeln!(s, "probe: {tally}");
        }
    }
    let slow_label = r
        .slow_path
        .prefix
        .clone()
        .unwrap_or_else(|| "(none)".to_string());
    let _ = writeln!(
        s,
        "slow path {}: p50 {} ms, max {} ms (limits {:.0} / {:.0})",
        slow_label,
        ms(r.slow_path.p50_ms),
        ms(r.slow_path.max_ms),
        r.rule_config.slow_p50_ms,
        r.rule_config.slow_max_ms
    );
    let _ = writeln!(
        s,
        "scheduler: p99 send lag {}",
        lag_ms(r.summary.send_lag_p99_ms)
    );
    if let Some(cap) = &r.cap {
        let _ = writeln!(
            s,
            "cap: at most {} in flight, peak {}; cap wait {}",
            cap.max_in_flight,
            cap.peak,
            three_ms(cap.wait_ms)
        );
        let _ = writeln!(
            s,
            "latency: {}; from the planned time to the end of the answer {}",
            three_ms(cap.latency_ms),
            three_ms(cap.planned_ms)
        );
    }
    if let Some(ramp) = &r.ramp {
        let _ = writeln!(
            s,
            "ramp: {} s, {} requests, {} errors ({}); the statistics below leave the ramp out",
            ramp.secs,
            fmt_num(ramp.requests),
            fmt_num(ramp.errors),
            hist(&ramp.error_kinds)
        );
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Run");
    let _ = writeln!(s);
    let _ = writeln!(s, "| field | value |");
    let _ = writeln!(s, "|---|---|");
    for (k, v) in [
        ("base", r.manifest.base.clone()),
        ("corpus", r.manifest.corpus_path.clone()),
        ("corpus sha256", r.manifest.corpus_sha256.clone()),
        ("reflood", r.manifest.reflood_version.clone()),
        ("started (UTC)", r.manifest.started_utc.clone()),
        ("ended (UTC)", r.manifest.ended_utc.clone()),
        ("clients", r.manifest.client_count.to_string()),
        (
            "source range",
            r.manifest
                .source_range
                .clone()
                .unwrap_or_else(|| "(OS default)".to_string()),
        ),
        ("errors", fmt_num(r.summary.errors)),
        ("open fds", fmt_num(r.summary.open_fds)),
        (
            "probe ticks dropped",
            fmt_num(r.summary.probe_ticks_dropped),
        ),
        (
            "corpus lines malformed",
            fmt_num(r.summary.corpus_malformed),
        ),
        (
            "corpus records with an unreplayable method",
            fmt_num(r.summary.corpus_skipped_method),
        ),
    ] {
        let _ = writeln!(s, "| {k} | {} |", esc(&v));
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Metrics");
    let _ = writeln!(s);
    let _ = writeln!(s, "| metric | samples | missing | statistics |");
    let _ = writeln!(s, "|---|---:|---:|---|");
    for m in &r.metrics {
        let cells: Vec<String> = m
            .stats
            .iter()
            .map(|st| {
                let unit = stat_unit(&m.unit, &st.stat);
                if unit.is_empty() {
                    format!("{} {:.1}", st.stat, st.value)
                } else {
                    format!("{} {:.1} {unit}", st.stat, st.value)
                }
            })
            .collect();
        let _ = writeln!(
            s,
            "| {} | {} | {} | {} |",
            m.name,
            fmt_num(m.samples),
            fmt_num(m.missing),
            esc(&cells.join(" \u{b7} "))
        );
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## By user-agent class");
    let _ = writeln!(s);
    let _ = writeln!(
        s,
        "| ua_class | n | then | now | p50 | p95 | p99 | max | client-seconds |"
    );
    let _ = writeln!(s, "|---|---:|---|---|---:|---:|---:|---:|---:|");
    for u in &r.ua {
        let _ = writeln!(
            s,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {:.1} |",
            esc(&u.ua_class),
            fmt_num(u.n),
            hist(&u.then),
            hist(&u.now),
            ms(u.p50_ms),
            ms(u.p95_ms),
            ms(u.p99_ms),
            ms(u.max_ms),
            u.client_seconds
        );
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Probe");
    let _ = writeln!(s);
    let _ = writeln!(
        s,
        "| route | control median ms | replay p99 ms | ratio | n | errors | verdict |"
    );
    let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|---|");
    for p in &r.probe {
        let _ = writeln!(
            s,
            "| {} | {} | {} | {} | {} | {} | {} |",
            esc(&p.route),
            ms(p.control_median_ms),
            ms(p.replay_p99_ms),
            p.ratio
                .map_or_else(|| "-".to_string(), |v| format!("{v:.2}")),
            p.replay_samples,
            p.errors,
            p.verdict
        );
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Guard");
    let _ = writeln!(s);
    if r.guard.is_empty() {
        let _ = writeln!(s, "No guard was configured for this run.");
    } else {
        let _ = writeln!(
            s,
            "| window | at (UTC) | rate per window | outcome | reason |"
        );
        let _ = writeln!(s, "|---:|---|---:|---|---|");
        for g in &r.guard {
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} | {} |",
                g.window,
                g.at_utc,
                g.rate
                    .map_or_else(|| "-".to_string(), |v| format!("{v:.0}")),
                g.outcome,
                esc(&g.reason)
            );
        }
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Rules");
    let _ = writeln!(s);
    let _ = writeln!(s, "| rule | limit | measured | verdict |");
    let _ = writeln!(s, "|---|---|---|---|");
    for rule in &r.rules {
        let _ = writeln!(
            s,
            "| {} | {} | {} | {} |",
            esc(&rule.rule),
            esc(&rule.limit),
            esc(&rule.measured),
            rule.verdict
        );
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(route: &str, control: f64, p99: f64, n: usize) -> RouteStats {
        RouteStats {
            route: route.to_string(),
            control_median: Some(control),
            replay_p99: Some(p99),
            replay_samples: n,
            errors: 0,
        }
    }

    fn empty_slow() -> SlowPath {
        SlowPath {
            prefix: None,
            n: 0,
            p50_ms: None,
            max_ms: None,
            note: "no prefix given".into(),
        }
    }

    #[test]
    fn percentiles_are_exact() {
        assert_eq!(percentile(&[], 0.5), None);
        assert_eq!(percentile(&[7.0], 0.5), Some(7.0));
        assert_eq!(percentile(&[7.0], 0.99), Some(7.0));
        assert_eq!(percentile(&[1.0, 2.0], 0.5), Some(2.0));
        assert_eq!(percentile(&[1.0, 2.0, 3.0], 0.5), Some(2.0));
        assert_eq!(percentile(&[1.0, 2.0, 3.0, 4.0], 0.5), Some(3.0));
        #[allow(clippy::cast_precision_loss)]
        let hundred: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&hundred, 0.99), Some(100.0));
        assert_eq!(percentile(&hundred, 0.50), Some(51.0));
    }

    #[test]
    fn csv_quoting_round_trips() {
        assert_eq!(csv_field("plain"), "plain");
        assert_eq!(csv_field("a,b"), "\"a,b\"");
        assert_eq!(csv_field("say \"hi\""), "\"say \"\"hi\"\"\"");
        assert_eq!(csv_field("two\nlines"), "\"two\nlines\"");
        let line = csv_line(&["a,b".into(), "c\"d".into(), "e".into()]);
        assert_eq!(line, "\"a,b\",\"c\"\"d\",e");
    }

    #[test]
    fn probe_ratio_boundary() {
        let cfg = RuleConfig::default();
        let rows = probe_rows(
            cfg,
            &[
                stats("/a", 1000.0, 2990.0, 30),
                stats("/b", 1000.0, 3010.0, 30),
            ],
        );
        assert_eq!(rows[0].verdict, "PASS", "2.99x passes");
        assert_eq!(rows[1].verdict, "FAIL", "3.01x fails");
    }

    #[test]
    fn probe_floor_saves_a_fast_route() {
        let cfg = RuleConfig::default();
        let rows = probe_rows(
            cfg,
            &[stats("/", 2.0, 99.0, 30), stats("/", 2.0, 101.0, 30)],
        );
        assert_eq!(rows[0].verdict, "PASS");
        assert_eq!(rows[1].verdict, "FAIL");
    }

    #[test]
    fn four_samples_warn_and_five_are_judged() {
        let cfg = RuleConfig::default();
        let rows = probe_rows(
            cfg,
            &[stats("/a", 1.0, 9999.0, 4), stats("/b", 1.0, 9999.0, 5)],
        );
        assert_eq!(rows[0].verdict, "WARN");
        assert_eq!(rows[1].verdict, "FAIL");
        assert_eq!(probe_tally(&rows), "0/2 routes PASS, 1 WARN");
    }

    #[test]
    fn one_probe_error_fails_the_run() {
        let cfg = RuleConfig::default();
        let mut st = stats("/a", 1.0, 1.0, 30);
        let clean = probe_rows(cfg, std::slice::from_ref(&st));
        let slow = empty_slow();
        let input = RuleInput {
            slow: &slow,
            replay_5xx: 0,
            corpus_5xx: 0,
            replay_errors: 0,
            lag_p99_ms: Some(0.0),
        };
        assert_eq!(evaluate(cfg, &input, &clean).1, Verdict::Pass);
        st.errors = 1;
        let dirty = probe_rows(cfg, &[st]);
        assert!(matches!(evaluate(cfg, &input, &dirty).1, Verdict::Fail(_)));
    }

    #[test]
    fn slow_path_boundary_and_empty_subset() {
        let cfg = RuleConfig::default();
        let ok = SlowPath {
            prefix: Some("/s".into()),
            n: 3,
            p50_ms: Some(999.0),
            max_ms: Some(1.0),
            note: String::new(),
        };
        let bad = SlowPath {
            prefix: Some("/s".into()),
            n: 3,
            p50_ms: Some(1000.0),
            max_ms: Some(1.0),
            note: String::new(),
        };
        let mk = |slow: &SlowPath| {
            let input = RuleInput {
                slow,
                replay_5xx: 0,
                corpus_5xx: 0,
                replay_errors: 0,
                lag_p99_ms: Some(0.0),
            };
            evaluate(cfg, &input, &[]).1
        };
        assert_eq!(mk(&ok), Verdict::Pass, "999 ms is under the 1000 ms limit");
        assert!(
            matches!(mk(&bad), Verdict::Fail(_)),
            "1000 ms is not under 1000 ms"
        );
        let empty = empty_slow();
        let input = RuleInput {
            slow: &empty,
            replay_5xx: 0,
            corpus_5xx: 0,
            replay_errors: 0,
            lag_p99_ms: Some(0.0),
        };
        let (rules, verdict) = evaluate(cfg, &input, &[]);
        assert_eq!(verdict, Verdict::Pass);
        assert!(rules.iter().any(|r| r.measured == "no matching request"));
    }

    #[test]
    fn five_xx_budget_comes_from_the_corpus() {
        let cfg = RuleConfig::default();
        let slow = empty_slow();
        let mk = |replay: u64| {
            let input = RuleInput {
                slow: &slow,
                replay_5xx: replay,
                corpus_5xx: 26,
                replay_errors: 0,
                lag_p99_ms: Some(0.0),
            };
            evaluate(cfg, &input, &[]).1
        };
        assert_eq!(mk(26), Verdict::Pass);
        assert!(matches!(mk(27), Verdict::Fail(_)));
    }

    #[test]
    fn one_replay_error_fails_the_run() {
        let cfg = RuleConfig::default();
        let slow = empty_slow();
        let mk = |errors: u64| {
            let input = RuleInput {
                slow: &slow,
                replay_5xx: 0,
                corpus_5xx: 0,
                replay_errors: errors,
                lag_p99_ms: Some(0.0),
            };
            evaluate(cfg, &input, &[])
        };
        let (rules, verdict) = mk(0);
        assert_eq!(verdict, Verdict::Pass);
        let names: Vec<&str> = rules.iter().map(|r| r.rule.as_str()).collect();
        let five = names.iter().position(|n| *n == "replay 5xx").unwrap();
        assert_eq!(names[five + 1], "replay errors");
        assert_eq!(
            mk(2).1,
            Verdict::Fail("2 replay requests failed (limit 0)".to_string())
        );
    }

    #[test]
    fn lag_boundary_is_tool_lagged() {
        let cfg = RuleConfig::default();
        let slow = empty_slow();
        let mk = |lag: Option<f64>| {
            let input = RuleInput {
                slow: &slow,
                replay_5xx: 0,
                corpus_5xx: 0,
                replay_errors: 0,
                lag_p99_ms: lag,
            };
            evaluate(cfg, &input, &[])
        };
        assert_eq!(mk(Some(100.0)).1, Verdict::Pass);
        match mk(Some(101.0)).1 {
            Verdict::Fail(r) => assert!(r.contains("TOOL-LAGGED"), "{r}"),
            other => panic!("expected FAIL, got {other:?}"),
        }
        let (rules, verdict) = mk(None);
        assert_eq!(
            verdict,
            Verdict::Pass,
            "an aborted run never fails on a lag it never measured"
        );
        assert!(rules.iter().any(|r| r.measured == "n/a"));
    }

    #[test]
    fn exit_codes_match_the_documented_table() {
        assert_eq!(Verdict::Pass.exit_code(), 0);
        assert_eq!(Verdict::Fail(String::new()).exit_code(), 1);
        assert_eq!(Verdict::Aborted(String::new()).exit_code(), 3);
        assert_eq!(Verdict::TargetDown(String::new()).exit_code(), 4);
    }

    fn golden_report() -> Report {
        Report {
            verdict: "PASS".into(),
            reason: "every rule held".into(),
            manifest: Manifest {
                label: "demo".into(),
                base: "http://127.0.0.1:8080".into(),
                window: "2026-01-01 14:00\u{2013}15:00 UTC (peak-hour)".into(),
                window_from: 1_767_276_000.0,
                window_to: 1_767_279_600.0,
                speed: 1.0,
                corpus_path: "corpus.jsonl".into(),
                corpus_sha256: "abc123".into(),
                reflood_version: "0.1.0".into(),
                started_utc: "2026-01-01 14:00:00".into(),
                ended_utc: "2026-01-01 15:04:03".into(),
                client_count: 97,
                source_range: Some("192.0.2.0/24".into()),
            },
            summary: Summary {
                duration_secs: 3843.0,
                control_secs: 300.0,
                replay_secs: 3543.0,
                corpus_lines: 3871,
                physical_calls: 4102,
                dropped: 0,
                max_inflight: 21,
                send_lag_p99_ms: Some(12.0),
                open_fds: 140,
                errors: 0,
                replay_5xx: 0,
                corpus_5xx: 26,
                probe_ticks_dropped: 0,
                corpus_malformed: 2,
                corpus_skipped_method: 1,
            },
            ua: vec![UaRow {
                ua_class: "browser".into(),
                n: 10,
                then: BTreeMap::from([("200".into(), 10)]),
                now: BTreeMap::from([("200".into(), 10)]),
                p50_ms: Some(5.0),
                p95_ms: Some(9.0),
                p99_ms: Some(9.0),
                max_ms: Some(9.0),
                client_seconds: 0.5,
            }],
            slow_path: SlowPath {
                prefix: Some("/slow".into()),
                n: 4,
                p50_ms: Some(210.0),
                max_ms: Some(1840.0),
                note: String::new(),
            },
            probe: probe_rows(RuleConfig::default(), &[stats("/", 2.0, 3.0, 30)]),
            guard: vec![GuardRow {
                window: 1,
                at_utc: "2026-01-01 14:05:00".into(),
                rate: Some(612.0),
                outcome: "PASS".into(),
                reason: String::new(),
            }],
            rules: vec![RuleRow {
                rule: "probe errors".into(),
                limit: "0".into(),
                measured: "0".into(),
                verdict: "PASS".into(),
            }],
            rule_config: RuleConfig::default(),
            metrics: vec![MetricRow {
                name: "total".into(),
                kind: "timer".into(),
                unit: "ms".into(),
                samples: 3,
                missing: 1,
                stats: vec![
                    MetricStat {
                        stat: "p50".into(),
                        value: 6.9,
                    },
                    MetricStat {
                        stat: "p99".into(),
                        value: 9.2,
                    },
                ],
            }],
            ramp: None,
            warm: None,
            cap: None,
        }
    }

    #[test]
    fn report_json_round_trips() {
        let r = golden_report();
        let text = serde_json::to_string_pretty(&r).unwrap();
        let back: Report = serde_json::from_str(&text).unwrap();
        assert_eq!(r, back);
    }

    #[test]
    fn a_report_with_no_metrics_writes_no_metrics_key_and_reads_back() {
        let mut r = golden_report();
        r.metrics.clear();
        let value = serde_json::to_value(&r).unwrap();
        assert!(value.get("metrics").is_none(), "no metrics, no key");
        let back: Report = serde_json::from_value(value).expect("the report reads back");
        assert_eq!(r, back);
    }

    #[test]
    fn no_ramp_writes_no_ramp_key_and_no_ramp_line() {
        let r = golden_report();
        let value = serde_json::to_value(&r).unwrap();
        assert!(value.get("ramp").is_none(), "no ramp, no key");
        assert!(!render_md(&r).contains("ramp:"));
    }

    #[test]
    fn a_ramp_gets_its_own_line_after_the_scheduler() {
        let mut r = golden_report();
        r.ramp = Some(Ramp {
            secs: 5.0,
            until_ts: 1_700_000_002.5,
            requests: 12_345,
            errors: 3,
            error_kinds: BTreeMap::from([("connect".to_string(), 3)]),
        });
        let md = render_md(&r);
        let lines: Vec<&str> = md.lines().collect();
        assert!(lines[8].starts_with("scheduler:"), "{}", lines[8]);
        assert_eq!(
            lines[9],
            "ramp: 5 s, 12\u{202f}345 requests, 3 errors (connect\u{d7}3); \
             the statistics below leave the ramp out"
        );
        let back: Report = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(r, back, "the ramp round-trips");
    }

    #[test]
    fn report_md_first_lines_are_the_documented_shape() {
        let md = render_md(&golden_report());
        let lines: Vec<&str> = md.lines().collect();
        assert_eq!(lines[0], "# reflood demo \u{2014} PASS");
        assert_eq!(lines[1], "reason: every rule held");
        assert_eq!(
            lines[3],
            "window: 2026-01-01 14:00\u{2013}15:00 UTC (peak-hour) at 1.0\u{d7}"
        );
        assert_eq!(lines[4], "duration: 64m03s (control 5m00s + replay 59m03s)");
        assert_eq!(
            lines[5],
            "requests: 3\u{202f}871 corpus lines \u{2192} 4\u{202f}102 calls, 0 dropped, max in-flight 21"
        );
        assert_eq!(
            lines[6],
            "probe: 1/1 routes PASS (worst ratio 1.5\u{d7} on /)"
        );
        assert_eq!(
            lines[7],
            "slow path /slow: p50 210 ms, max 1840 ms (limits 1000 / 10000)"
        );
        assert_eq!(lines[8], "scheduler: p99 send lag 12 ms");
        assert!(
            md.contains("| corpus lines malformed | 2 |"),
            "skipped corpus lines reach the report"
        );
        assert!(md.contains("| corpus records with an unreplayable method | 1 |"));
        assert!(
            md.contains("## Guard"),
            "the guard table is always in the report"
        );
        assert!(md.contains("## Rules"));
        let run = md.find("## Run").expect("the run section");
        let metrics = md.find("## Metrics").expect("the metrics section");
        let ua = md.find("## By user-agent class").expect("the ua section");
        assert!(
            run < metrics && metrics < ua,
            "## Metrics sits after ## Run"
        );
        assert!(
            md.contains("| total | 3 | 1 | p50 6.9 ms \u{b7} p99 9.2 ms |"),
            "one row per metric, unit on every statistic: {}",
            &md[metrics..ua.min(md.len())]
        );
    }

    #[test]
    fn an_empty_metric_set_prints_an_empty_metrics_table() {
        let mut r = golden_report();
        r.metrics.clear();
        let md = render_md(&r);
        let metrics = md.find("## Metrics").expect("the section is always there");
        let ua = md.find("## By user-agent class").expect("the ua section");
        assert!(metrics < ua);
        assert!(!md[metrics..ua].contains("| total |"));
    }

    #[test]
    fn a_rate_prints_its_unit_per_second() {
        let mut r = golden_report();
        r.metrics[0].stats.push(MetricStat {
            stat: "rate".into(),
            value: 2.5,
        });
        let md = render_md(&r);
        assert!(
            md.contains("| total | 3 | 1 | p50 6.9 ms \u{b7} p99 9.2 ms \u{b7} rate 2.5 ms/s |"),
            "{md}"
        );
    }

    #[test]
    fn a_pipe_in_a_ua_class_or_a_route_is_escaped() {
        let mut r = golden_report();
        r.ua[0].ua_class = "a|b".into();
        r.probe[0].route = "/x|y".into();
        r.probe[0].verdict = "WARN".into();
        r.manifest.corpus_path = "c|d.jsonl".into();
        r.metrics[0].unit = "m|s".into();
        r.rules[0].rule = "slow path /e|f".into();
        let md = render_md(&r);
        assert!(md.contains("| a\\|b | 10 |"), "{md}");
        assert!(md.contains("| /x\\|y | "), "{md}");
        assert!(md.contains("| corpus | c\\|d.jsonl |"), "{md}");
        assert!(md.contains(" m\\|s"), "{md}");
        assert!(md.contains("| slow path /e\\|f | "), "{md}");
        assert!(md.contains("\nprobe: 0/1 routes PASS, 1 WARN"), "{md}");
    }

    #[test]
    fn a_metric_with_no_samples_has_no_statistics() {
        let mut r = golden_report();
        r.metrics[0].samples = 0;
        r.metrics[0].missing = 4;
        r.metrics[0].stats = Vec::new();
        let md = render_md(&r);
        assert!(
            md.contains("| total | 0 | 4 |  |"),
            "no statistics print as an empty cell"
        );
    }

    #[test]
    fn metric_stats_are_exact_and_missing_never_reads_as_zero() {
        let report = [
            "min", "p50", "p90", "p95", "p99", "max", "mean", "sum", "rate",
        ];
        let named: Vec<String> = report.iter().map(ToString::to_string).collect();
        let mut sorted = vec![2.0, 4.0, 4.0, 10.0];
        sorted.sort_by(f64::total_cmp);
        let stats = metric_stats(&named, &sorted, 10.0);
        let get = |name: &str| {
            stats
                .iter()
                .find(|s| s.stat == name)
                .map(|s| s.value)
                .unwrap_or(f64::NAN)
        };
        assert_eq!(get("min"), 2.0);
        assert_eq!(get("p50"), 4.0, "nearest-rank p50 of 4 samples");
        assert_eq!(get("p90"), 10.0);
        assert_eq!(get("p95"), 10.0);
        assert_eq!(get("p99"), 10.0);
        assert_eq!(get("max"), 10.0);
        assert!((get("mean") - 5.0).abs() < 1e-9);
        assert_eq!(get("sum"), 20.0);
        assert!((get("rate") - 2.0).abs() < 1e-9, "sum over 10 s of replay");
        assert!(metric_stats(&named, &[], 10.0).is_empty());
        assert_eq!(metric_stats(&["bogus".to_string()], &sorted, 10.0).len(), 0);
        assert!(
            metric_stats(&["rate".to_string()], &sorted, 0.0).is_empty(),
            "no replay, no rate"
        );
    }

    fn limit(metric: &str, stat: &str, dir: LimitDir, value: f64) -> MetricLimit {
        MetricLimit {
            metric: metric.to_string(),
            stat: stat.to_string(),
            dir,
            value,
        }
    }

    #[test]
    fn a_metric_max_held_and_broken() {
        let rows = vec![MetricRow {
            name: "total".into(),
            kind: "timer".into(),
            unit: "ms".into(),
            samples: 3,
            missing: 0,
            stats: vec![MetricStat {
                stat: "p99".into(),
                value: 400.0,
            }],
        }];
        let (rules, fail) = metric_rule_rows(&[limit("total", "p99", LimitDir::Max, 500.0)], &rows);
        assert_eq!(fail, None, "400 ms under a 500 ms limit");
        assert_eq!(rules[0].verdict, "PASS");
        assert_eq!(rules[0].rule, "metric total p99");
        assert_eq!(rules[0].measured, "400 ms");
        assert_eq!(rules[0].limit, "\u{2264} 500 ms");
        let (rules, fail) = metric_rule_rows(&[limit("total", "p99", LimitDir::Max, 300.0)], &rows);
        assert!(fail.is_some(), "400 ms over a 300 ms limit");
        assert_eq!(rules[0].verdict, "FAIL");
        assert!(
            fail.unwrap().contains("400 ms"),
            "the reason has the number"
        );
    }

    #[test]
    fn a_metric_min_held_and_broken() {
        let rows = vec![MetricRow {
            name: "tokens_per_s".into(),
            kind: "ratio".into(),
            unit: String::new(),
            samples: 2,
            missing: 0,
            stats: vec![MetricStat {
                stat: "p50".into(),
                value: 25.0,
            }],
        }];
        let (rules, fail) =
            metric_rule_rows(&[limit("tokens_per_s", "p50", LimitDir::Min, 20.0)], &rows);
        assert_eq!(fail, None, "25 tps above a 20 floor");
        assert_eq!(rules[0].limit, "\u{2265} 20", "no unit, no space");
        let (_, fail) =
            metric_rule_rows(&[limit("tokens_per_s", "p50", LimitDir::Min, 30.0)], &rows);
        assert!(fail.is_some(), "25 tps below a 30 floor");
    }

    #[test]
    fn a_statistic_outside_the_report_list_is_checked_when_present() {
        let rows = vec![MetricRow {
            name: "total".into(),
            kind: "timer".into(),
            unit: "ms".into(),
            samples: 1,
            missing: 0,
            stats: vec![MetricStat {
                stat: "rate".into(),
                value: 12.5,
            }],
        }];
        let (rules, fail) = metric_rule_rows(&[limit("total", "rate", LimitDir::Max, 10.0)], &rows);
        assert!(fail.is_some(), "12.5/s over a 10/s limit");
        assert_eq!(rules[0].measured, "12.500 ms/s");
        assert_eq!(rules[0].limit, "\u{2264} 10 ms/s");
        let bare = vec![MetricRow {
            name: "total".into(),
            kind: "timer".into(),
            unit: String::new(),
            samples: 1,
            missing: 0,
            stats: vec![MetricStat {
                stat: "rate".into(),
                value: 3.0,
            }],
        }];
        let (rules, _) = metric_rule_rows(&[limit("total", "rate", LimitDir::Max, 2.0)], &bare);
        assert_eq!(rules[0].measured, "3 /s");
        assert_eq!(rules[0].limit, "\u{2264} 2 /s");
    }

    #[test]
    fn no_samples_gives_fail_not_measured() {
        let rows = vec![MetricRow {
            name: "total".into(),
            kind: "timer".into(),
            unit: "ms".into(),
            samples: 0,
            missing: 4,
            stats: Vec::new(),
        }];
        let (rules, fail) = metric_rule_rows(&[limit("total", "p99", LimitDir::Max, 500.0)], &rows);
        assert_eq!(rules[0].verdict, "FAIL");
        assert_eq!(rules[0].measured, "not measured");
        assert!(fail.unwrap().contains("not measured"));
    }

    #[test]
    fn an_unknown_metric_gives_fail_not_measured() {
        let (rules, fail) = metric_rule_rows(&[limit("ghost", "p50", LimitDir::Max, 1.0)], &[]);
        assert_eq!(rules[0].verdict, "FAIL");
        assert_eq!(rules[0].measured, "not measured");
        assert!(fail.is_some());
    }

    #[test]
    fn the_reason_names_the_first_failing_metric_rule() {
        let rows = vec![MetricRow {
            name: "total".into(),
            kind: "timer".into(),
            unit: "ms".into(),
            samples: 1,
            missing: 0,
            stats: vec![MetricStat {
                stat: "p99".into(),
                value: 900.0,
            }],
        }];
        let limits = [
            limit("total", "p99", LimitDir::Max, 800.0),
            limit("total", "p99", LimitDir::Max, 700.0),
        ];
        let (_, fail) = metric_rule_rows(&limits, &rows);
        let reason = fail.expect("the first failure");
        assert!(
            reason.contains("total") && reason.contains("p99") && reason.contains("800"),
            "the first failing rule names the limit: {reason}"
        );
    }

    #[test]
    fn duration_and_number_formatting() {
        assert_eq!(fmt_dur(3843.0), "64m03s");
        assert_eq!(fmt_dur(300.0), "5m00s");
        assert_eq!(fmt_num(3871), "3\u{202f}871");
        assert_eq!(fmt_num(0), "0");
        assert_eq!(fmt_num(1_000_000), "1\u{202f}000\u{202f}000");
    }
}
