use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Serialize;

use crate::report::{MetricRow, Report, esc, fmt_value, stat_unit};

#[derive(Debug, Clone)]
pub struct Limit {
    pub metric: String,
    pub stat: String,
    pub value: f64,
}

#[must_use]
pub fn parse_limit(s: &str) -> Option<Limit> {
    let (name, value) = s.split_once('=')?;
    let (metric, stat) = name.split_once(':')?;
    if metric.trim().is_empty() || stat.trim().is_empty() {
        return None;
    }
    let value: f64 = value.trim().parse().ok()?;
    if !value.is_finite() {
        return None;
    }
    Some(Limit {
        metric: metric.trim().to_string(),
        stat: stat.trim().to_string(),
        value,
    })
}

pub fn load_report(path: &Path) -> Result<Report> {
    let file: PathBuf = if path.is_dir() {
        path.join("report.json")
    } else {
        path.to_path_buf()
    };
    let text =
        std::fs::read_to_string(&file).with_context(|| format!("read {}", file.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parse {}", file.display()))
}

#[derive(Debug, Clone, Serialize)]
pub struct DiffRow {
    pub metric: String,
    pub stat: String,
    pub unit: String,
    pub a: Option<f64>,
    pub b: Option<f64>,
    pub diff: Option<f64>,
    pub ratio: Option<f64>,
    pub no_samples_a: bool,
    pub no_samples_b: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NotCompRow {
    pub metric: String,
    pub kind_a: String,
    pub unit_a: String,
    pub kind_b: String,
    pub unit_b: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CounterRow {
    pub name: String,
    pub unit: String,
    pub a: Option<f64>,
    pub b: Option<f64>,
    pub diff: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LimitRow {
    pub metric: String,
    pub stat: String,
    pub limit: f64,
    pub diff: Option<f64>,
    pub broken: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Side {
    pub path: String,
    pub label: String,
    pub verdict: String,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct CompareOut {
    pub a: Side,
    pub b: Side,
    pub warnings: Vec<String>,
    pub counters: Vec<CounterRow>,
    pub metrics: Vec<DiffRow>,
    pub not_comparable: Vec<NotCompRow>,
    pub limits: Vec<LimitRow>,
    pub only_a: Vec<String>,
    pub only_b: Vec<String>,
    #[serde(skip_serializing)]
    pub usage: Vec<String>,
}

fn diff_metric(a: &MetricRow, b: &MetricRow) -> Vec<DiffRow> {
    let no_a = a.samples == 0;
    let no_b = b.samples == 0;
    if a.stats.is_empty() && b.stats.is_empty() {
        return vec![DiffRow {
            metric: a.name.clone(),
            stat: String::new(),
            unit: a.unit.clone(),
            a: None,
            b: None,
            diff: None,
            ratio: None,
            no_samples_a: no_a,
            no_samples_b: no_b,
        }];
    }
    let mut rows = Vec::new();
    for stat in &a.stats {
        let bv = b.stats.iter().find(|s| s.stat == stat.stat);
        rows.push(DiffRow {
            metric: a.name.clone(),
            stat: stat.stat.clone(),
            unit: stat_unit(&a.unit, &stat.stat),
            a: Some(stat.value),
            b: bv.map(|s| s.value),
            diff: bv.map(|s| s.value - stat.value),
            ratio: bv
                .filter(|_| stat.value != 0.0)
                .map(|s| s.value / stat.value),
            no_samples_a: no_a,
            no_samples_b: no_b,
        });
    }
    for stat in &b.stats {
        if a.stats.iter().any(|s| s.stat == stat.stat) {
            continue;
        }
        rows.push(DiffRow {
            metric: b.name.clone(),
            stat: stat.stat.clone(),
            unit: stat_unit(&b.unit, &stat.stat),
            a: None,
            b: Some(stat.value),
            diff: None,
            ratio: None,
            no_samples_a: no_a,
            no_samples_b: no_b,
        });
    }
    rows
}

fn diff_metrics(
    a: &Report,
    b: &Report,
) -> (Vec<DiffRow>, Vec<NotCompRow>, Vec<String>, Vec<String>) {
    let mut rows = Vec::new();
    let mut not_comp = Vec::new();
    let mut only_a = Vec::new();
    let mut only_b = Vec::new();
    for m in &a.metrics {
        match b.metrics.iter().find(|x| x.name == m.name) {
            Some(mb) => {
                if m.kind == mb.kind && m.unit == mb.unit {
                    rows.extend(diff_metric(m, mb));
                } else {
                    not_comp.push(NotCompRow {
                        metric: m.name.clone(),
                        kind_a: m.kind.clone(),
                        unit_a: m.unit.clone(),
                        kind_b: mb.kind.clone(),
                        unit_b: mb.unit.clone(),
                    });
                }
            }
            None => {
                only_a.push(m.name.clone());
            }
        }
    }
    for m in &b.metrics {
        if !a.metrics.iter().any(|x| x.name == m.name) {
            only_b.push(m.name.clone());
        }
    }
    (rows, not_comp, only_a, only_b)
}

fn counter_rows(a: &Report, b: &Report) -> Vec<CounterRow> {
    let counters = [
        (
            "requests",
            Some(a.summary.physical_calls as f64),
            Some(b.summary.physical_calls as f64),
            "",
        ),
        (
            "errors",
            Some(a.summary.errors as f64),
            Some(b.summary.errors as f64),
            "",
        ),
        (
            "send lag p99",
            a.summary.send_lag_p99_ms,
            b.summary.send_lag_p99_ms,
            "ms",
        ),
    ];
    counters
        .into_iter()
        .map(|(name, av, bv, unit)| CounterRow {
            name: name.to_string(),
            unit: unit.to_string(),
            a: av,
            b: bv,
            diff: match (av, bv) {
                (Some(x), Some(y)) => Some(y - x),
                _ => None,
            },
        })
        .collect()
}

fn lag_warnings(a: &Report, b: &Report) -> Vec<String> {
    let mut out = Vec::new();
    let mut warn = |side: char, r: &Report| {
        let limit = r.rule_config.lag_p99_ms;
        if r.summary.send_lag_p99_ms.is_some_and(|v| v > limit) {
            out.push(format!(
                "run {side} ({}) send-lag p99 {:.0} ms is over its {:.0} ms limit \
                 (TOOL-LAGGED): it measured the tool, not the target, \
                 so this comparison is not evidence",
                r.manifest.label,
                r.summary.send_lag_p99_ms.unwrap_or(0.0),
                limit
            ));
        }
    };
    warn('A', a);
    warn('B', b);
    out
}

fn verdict_warnings(a: &Report, b: &Report) -> Vec<String> {
    let mut out = Vec::new();
    let mut warn = |side: char, r: &Report| {
        if r.verdict != "PASS" {
            out.push(format!(
                "run {side} ({}) verdict {} — {}",
                r.manifest.label, r.verdict, r.reason
            ));
        }
    };
    warn('A', a);
    warn('B', b);
    out
}

fn all_warnings(a: &Report, b: &Report) -> Vec<String> {
    let mut out = verdict_warnings(a, b);
    out.extend(lag_warnings(a, b));
    out
}

fn has_stat(r: &Report, metric: &str, stat: &str) -> bool {
    r.metrics
        .iter()
        .find(|m| m.name == metric)
        .is_some_and(|m| m.stats.iter().any(|s| s.stat == stat))
}

fn has_metric(r: &Report, metric: &str) -> bool {
    r.metrics.iter().any(|m| m.name == metric)
}

fn check_limits(
    limits: &[Limit],
    rows: &[DiffRow],
    not_comp: &[NotCompRow],
    a: &Report,
    b: &Report,
) -> Vec<LimitRow> {
    limits
        .iter()
        .map(|l| {
            if not_comp.iter().any(|n| n.metric == l.metric) {
                return LimitRow {
                    metric: l.metric.clone(),
                    stat: l.stat.clone(),
                    limit: l.value,
                    diff: None,
                    broken: true,
                    reason: Some(
                        "not comparable: the two reports give it different kinds or units"
                            .to_string(),
                    ),
                };
            }
            if !has_stat(a, &l.metric, &l.stat) {
                return LimitRow {
                    metric: l.metric.clone(),
                    stat: l.stat.clone(),
                    limit: l.value,
                    diff: None,
                    broken: true,
                    reason: Some(format!("{}:{} not measured in A", l.metric, l.stat)),
                };
            }
            if !has_stat(b, &l.metric, &l.stat) {
                return LimitRow {
                    metric: l.metric.clone(),
                    stat: l.stat.clone(),
                    limit: l.value,
                    diff: None,
                    broken: true,
                    reason: Some(format!("{}:{} not measured in B", l.metric, l.stat)),
                };
            }
            let diff = rows
                .iter()
                .find(|r| r.metric == l.metric && r.stat == l.stat)
                .and_then(|r| r.diff);
            LimitRow {
                metric: l.metric.clone(),
                stat: l.stat.clone(),
                limit: l.value,
                diff,
                broken: diff.is_some_and(|d| d > l.value),
                reason: None,
            }
        })
        .collect()
}

fn usage_errors(limits: &[Limit], not_comp: &[NotCompRow], a: &Report, b: &Report) -> Vec<String> {
    let mut out = Vec::new();
    for l in limits {
        if not_comp.iter().any(|n| n.metric == l.metric) {
            continue;
        }
        if !has_metric(a, &l.metric) && !has_metric(b, &l.metric) {
            out.push(format!(
                "--max-added names metric `{}`, which is in neither report",
                l.metric
            ));
            continue;
        }
        if !has_stat(a, &l.metric, &l.stat) && !has_stat(b, &l.metric, &l.stat) {
            out.push(format!(
                "--max-added names statistic `{}` of `{}`, which is in neither report",
                l.stat, l.metric
            ));
        }
    }
    out
}

fn cell(v: Option<f64>) -> String {
    v.map_or_else(|| "-".to_string(), fmt_value)
}

fn suffix(unit: &str) -> String {
    if unit.is_empty() {
        String::new()
    } else {
        format!(" {unit}")
    }
}

#[must_use]
pub fn render_md(out: &CompareOut) -> String {
    let mut s = String::new();
    for w in &out.warnings {
        let _ = writeln!(s, "WARNING: {}", esc(w));
    }
    let _ = writeln!(
        s,
        "# reflood compare — {} vs {}",
        esc(&out.a.label),
        esc(&out.b.label)
    );
    let _ = writeln!(
        s,
        "A: {} ({}) · B: {} ({})",
        esc(&out.a.path),
        esc(&out.a.verdict),
        esc(&out.b.path),
        esc(&out.b.verdict)
    );
    let _ = writeln!(s);

    let _ = writeln!(s, "## Counters");
    let _ = writeln!(s);
    let _ = writeln!(s, "| counter | A | B | B − A |");
    let _ = writeln!(s, "|---|---:|---:|---:|");
    for c in &out.counters {
        let _ = writeln!(
            s,
            "| {}{} | {} | {} | {} |",
            esc(&c.name),
            esc(&suffix(&c.unit)),
            cell(c.a),
            cell(c.b),
            cell(c.diff)
        );
    }
    let _ = writeln!(s);

    let _ = writeln!(s, "## Metrics");
    let _ = writeln!(s);
    let _ = writeln!(s, "| metric | stat | A | B | B − A | B / A |");
    let _ = writeln!(s, "|---|---|---:|---:|---:|---:|");
    for m in &out.metrics {
        let u = suffix(&m.unit);
        let side_of = |v: Option<f64>, no: bool, other: &str| -> String {
            if no {
                "no samples".to_string()
            } else if m.stat.is_empty() {
                "-".to_string()
            } else {
                v.map_or_else(|| format!("only in {other}"), |x| cell(Some(x)))
            }
        };
        let a_cell = side_of(m.a, m.no_samples_a, "B");
        let b_cell = side_of(m.b, m.no_samples_b, "A");
        let _ = writeln!(
            s,
            "| {} | {} | {}{} | {}{} | {}{} | {} |",
            esc(&m.metric),
            esc(&m.stat),
            esc(&a_cell),
            esc(&u),
            esc(&b_cell),
            esc(&u),
            esc(&cell(m.diff)),
            esc(&u),
            esc(&m
                .ratio
                .map_or_else(|| "-".to_string(), |x| format!("{x:.2}")))
        );
    }
    for n in &out.not_comparable {
        let _ = writeln!(
            s,
            "| {} | — | {} {} | {} {} | not comparable | not comparable |",
            esc(&n.metric),
            esc(&n.kind_a),
            esc(&suffix(&n.unit_a)),
            esc(&n.kind_b),
            esc(&suffix(&n.unit_b))
        );
    }
    for name in &out.only_a {
        let _ = writeln!(s, "| {} | — | only in A | — | — | — |", esc(name));
    }
    for name in &out.only_b {
        let _ = writeln!(s, "| {} | — | only in B | — | — | — |", esc(name));
    }
    let _ = writeln!(s);

    if !out.limits.is_empty() {
        let _ = writeln!(s, "## Limits");
        let _ = writeln!(s);
        let _ = writeln!(s, "| metric | stat | limit | B − A | verdict |");
        let _ = writeln!(s, "|---|---|---:|---:|---|");
        for l in &out.limits {
            let verdict = match (&l.reason, l.broken) {
                (Some(r), true) => format!("BROKEN ({r})"),
                (None, true) => "BROKEN".to_string(),
                (Some(r), false) => format!("held ({r})"),
                (None, false) => "held".to_string(),
            };
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} | {} |",
                esc(&l.metric),
                esc(&l.stat),
                fmt_value(l.limit),
                cell(l.diff),
                esc(&verdict)
            );
        }
    }
    s
}

pub fn compare(a_path: &Path, b_path: &Path, limits: &[Limit]) -> Result<CompareOut> {
    let a = load_report(a_path)?;
    let b = load_report(b_path)?;
    let (metrics, not_comparable, only_a, only_b) = diff_metrics(&a, &b);
    let limit_rows = check_limits(limits, &metrics, &not_comparable, &a, &b);
    let usage = usage_errors(limits, &not_comparable, &a, &b);
    Ok(CompareOut {
        a: Side {
            path: a_path.display().to_string(),
            label: a.manifest.label.clone(),
            verdict: a.verdict.clone(),
            reason: a.reason.clone(),
        },
        b: Side {
            path: b_path.display().to_string(),
            label: b.manifest.label.clone(),
            verdict: b.verdict.clone(),
            reason: b.reason.clone(),
        },
        warnings: all_warnings(&a, &b),
        counters: counter_rows(&a, &b),
        metrics,
        not_comparable,
        limits: limit_rows,
        only_a,
        only_b,
        usage,
    })
}

#[must_use]
pub fn exit_code(out: &CompareOut) -> u8 {
    if out.limits.iter().any(|l| l.broken) {
        1
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::{Manifest, MetricStat, RuleConfig, Summary};

    fn report(label: &str, lag_p99: Option<f64>, metrics: Vec<MetricRow>) -> Report {
        Report {
            verdict: "PASS".into(),
            reason: "every rule held".into(),
            manifest: Manifest {
                label: label.into(),
                base: "http://127.0.0.1:8080".into(),
                window: "w".into(),
                window_from: 0.0,
                window_to: 1.0,
                speed: 1.0,
                corpus_path: "corpus.jsonl".into(),
                corpus_sha256: "abc".into(),
                reflood_version: "0.1.0".into(),
                started_utc: "2026-01-01 14:00:00".into(),
                ended_utc: "2026-01-01 15:00:00".into(),
                client_count: 1,
                source_range: None,
            },
            summary: Summary {
                physical_calls: 100,
                errors: 0,
                send_lag_p99_ms: lag_p99,
                ..Summary::default()
            },
            ua: Vec::new(),
            slow_path: crate::report::SlowPath {
                prefix: None,
                n: 0,
                p50_ms: None,
                max_ms: None,
                note: String::new(),
            },
            probe: Vec::new(),
            guard: Vec::new(),
            rules: Vec::new(),
            rule_config: RuleConfig::default(),
            metrics,
            ramp: None,
            warm: None,
            cap: None,
        }
    }

    fn metric(name: &str, stats: &[(&str, f64)]) -> MetricRow {
        MetricRow {
            name: name.into(),
            kind: "timer".into(),
            unit: "ms".into(),
            samples: 10,
            missing: 0,
            stats: stats
                .iter()
                .map(|(s, v)| MetricStat {
                    stat: (*s).into(),
                    value: *v,
                })
                .collect(),
        }
    }

    fn get_row<'a>(out: &'a CompareOut, m: &str, s: &str) -> &'a DiffRow {
        out.metrics
            .iter()
            .find(|r| r.metric == m && r.stat == s)
            .unwrap_or_else(|| panic!("no row for {m}:{s}"))
    }

    #[test]
    fn diff_and_ratio_are_b_minus_a() {
        let a = report(
            "a",
            Some(10.0),
            vec![metric("total", &[("p50", 100.0), ("p99", 200.0)])],
        );
        let b = report(
            "b",
            Some(20.0),
            vec![metric("total", &[("p50", 115.0), ("p99", 250.0)])],
        );
        let (rows, _, only_a, only_b) = diff_metrics(&a, &b);
        assert!(only_a.is_empty() && only_b.is_empty());
        let p50 = rows.iter().find(|r| r.stat == "p50").unwrap();
        assert_eq!(p50.a, Some(100.0));
        assert_eq!(p50.b, Some(115.0));
        assert_eq!(p50.diff, Some(15.0));
        assert_eq!(p50.ratio, Some(1.15));
        assert_eq!(p50.unit, "ms");
        let p99 = rows.iter().find(|r| r.stat == "p99").unwrap();
        assert_eq!(p99.diff, Some(50.0));
        assert_eq!(p99.ratio, Some(1.25));
    }

    #[test]
    fn a_zero_gives_no_ratio_but_a_diff() {
        let a = report("a", None, vec![metric("total", &[("p50", 0.0)])]);
        let b = report("b", None, vec![metric("total", &[("p50", 5.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let r = &rows[0];
        assert_eq!(r.diff, Some(5.0), "the difference is well defined");
        assert_eq!(r.ratio, None, "0 in A gives no ratio");
    }

    #[test]
    fn a_negative_a_gives_a_ratio() {
        let a = report("a", None, vec![metric("total", &[("p50", -2.0)])]);
        let b = report("b", None, vec![metric("total", &[("p50", 2.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        assert_eq!(rows[0].ratio, Some(-1.0));
    }

    #[test]
    fn only_in_a_and_only_in_b_are_reported() {
        let a = report(
            "a",
            None,
            vec![
                metric("total", &[("p50", 1.0)]),
                metric("solo_a", &[("p50", 2.0)]),
            ],
        );
        let b = report(
            "b",
            None,
            vec![
                metric("total", &[("p50", 3.0)]),
                metric("solo_b", &[("p50", 4.0)]),
            ],
        );
        let (rows, _, only_a, only_b) = diff_metrics(&a, &b);
        assert_eq!(only_a, vec!["solo_a".to_string()]);
        assert_eq!(only_b, vec!["solo_b".to_string()]);
        assert_eq!(rows.len(), 1, "only the shared metric gets rows");
        assert_eq!(rows[0].metric, "total");
    }

    #[test]
    fn a_stat_in_only_one_report_is_kept() {
        let a = report(
            "a",
            None,
            vec![metric("total", &[("p50", 1.0), ("p99", 2.0)])],
        );
        let b = report(
            "b",
            None,
            vec![metric("total", &[("p50", 3.0), ("max", 9.0)])],
        );
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let p99 = rows.iter().find(|r| r.stat == "p99").unwrap();
        assert_eq!(p99.a, Some(2.0));
        assert_eq!(p99.b, None);
        assert_eq!(p99.diff, None);
        let max = rows.iter().find(|r| r.stat == "max").unwrap();
        assert_eq!(max.a, None);
        assert_eq!(max.b, Some(9.0));
    }

    #[test]
    fn the_tool_lagged_warning_fires_for_either_side() {
        let base = report("x", Some(50.0), vec![]);
        assert!(lag_warnings(&base, &base).is_empty());
        let mut a_lag = report("slow-a", Some(150.0), vec![]);
        a_lag.rule_config.lag_p99_ms = 100.0;
        let w = lag_warnings(&a_lag, &base);
        assert_eq!(w.len(), 1);
        let w0 = &w[0];
        assert!(w0.contains("run A"), "{w0}");
        assert!(w0.contains("TOOL-LAGGED"), "{w0}");
        let mut b_lag = report("slow-b", Some(999.0), vec![]);
        b_lag.rule_config.lag_p99_ms = 100.0;
        let w = lag_warnings(&base, &b_lag);
        assert_eq!(w.len(), 1);
        let w0 = &w[0];
        assert!(w0.contains("run B"), "{w0}");
        assert_eq!(lag_warnings(&a_lag, &b_lag).len(), 2);
    }

    #[test]
    fn a_missing_lag_never_warns() {
        let none = report("aborted", None, vec![]);
        assert!(lag_warnings(&none, &none).is_empty());
    }

    #[test]
    fn counters_are_side_by_side() {
        let mut a = report("a", Some(10.0), vec![]);
        a.summary.physical_calls = 100;
        a.summary.errors = 2;
        let mut b = report("b", Some(25.0), vec![]);
        b.summary.physical_calls = 115;
        b.summary.errors = 7;
        let rows = counter_rows(&a, &b);
        let req = rows.iter().find(|r| r.name == "requests").unwrap();
        assert_eq!(req.a, Some(100.0));
        assert_eq!(req.b, Some(115.0));
        assert_eq!(req.diff, Some(15.0));
        let err = rows.iter().find(|r| r.name == "errors").unwrap();
        assert_eq!(err.diff, Some(5.0));
        let lag = rows.iter().find(|r| r.name == "send lag p99").unwrap();
        assert_eq!(lag.a, Some(10.0));
        assert_eq!(lag.b, Some(25.0));
        assert_eq!(lag.diff, Some(15.0));
        assert_eq!(lag.unit, "ms");
    }

    #[test]
    fn a_lag_one_side_never_measured_is_missing() {
        let a = report("a", Some(10.0), vec![]);
        let b = report("b", None, vec![]);
        let rows = counter_rows(&a, &b);
        let lag = rows.iter().find(|r| r.name == "send lag p99").unwrap();
        assert_eq!(lag.a, Some(10.0));
        assert_eq!(lag.b, None);
        assert_eq!(lag.diff, None, "no difference with a missing side");
    }

    #[test]
    fn limits_parse_and_check() {
        let l = parse_limit("total:p99=5").expect("a well-formed limit");
        assert_eq!(l.metric, "total");
        assert_eq!(l.stat, "p99");
        assert_eq!(l.value, 5.0);
        assert!(parse_limit("total-p99=5").is_none(), "missing the colon");
        assert!(parse_limit("total:p99").is_none(), "missing the =");
        assert!(parse_limit("total:p99=abc").is_none(), "not a number");
        assert!(parse_limit(":p99=5").is_none(), "empty metric");
        assert!(parse_limit("total:=5").is_none(), "empty stat");
        assert!(parse_limit("total:p99=inf").is_none(), "not finite");

        let a = report("a", None, vec![metric("total", &[("p99", 100.0)])]);
        let b = report("b", None, vec![metric("total", &[("p99", 104.0)])]);
        let (rows, not_comp, _, _) = diff_metrics(&a, &b);
        let checked = check_limits(
            &[parse_limit("total:p99=5").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(!checked[0].broken, "4 ms added is under a 5 ms limit");
        assert_eq!(checked[0].reason, None);
        let checked = check_limits(
            &[parse_limit("total:p99=3").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken, "4 ms added is over a 3 ms limit");
        assert_eq!(checked[0].diff, Some(4.0));
    }

    #[test]
    fn exit_code_is_1_only_when_a_limit_broke() {
        let mk = |broken: bool| CompareOut {
            a: Side {
                path: String::new(),
                label: String::new(),
                verdict: String::new(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: String::new(),
                verdict: String::new(),
                reason: String::new(),
            },
            warnings: Vec::new(),
            counters: Vec::new(),
            metrics: Vec::new(),
            not_comparable: Vec::new(),
            limits: vec![LimitRow {
                metric: "total".into(),
                stat: "p99".into(),
                limit: 5.0,
                diff: Some(6.0),
                broken,
                reason: None,
            }],
            only_a: Vec::new(),
            only_b: Vec::new(),
            usage: Vec::new(),
        };
        assert_eq!(exit_code(&mk(true)), 1);
        assert_eq!(exit_code(&mk(false)), 0);
    }

    fn crafted_pair(tag: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("reflood-compare-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create work dir");
        let mut a = report(
            "direct",
            Some(150.0),
            vec![metric("total", &[("p50", 100.0)])],
        );
        a.summary.physical_calls = 100;
        a.summary.errors = 0;
        let mut b = report(
            "gateway",
            Some(20.0),
            vec![
                metric("total", &[("p50", 106.0)]),
                metric("extra", &[("p50", 1.0)]),
            ],
        );
        b.summary.physical_calls = 110;
        b.summary.errors = 1;
        b.rule_config.lag_p99_ms = 100.0;
        a.rule_config.lag_p99_ms = 100.0;
        std::fs::write(dir.join("a.json"), serde_json::to_string(&a).unwrap()).unwrap();
        std::fs::write(dir.join("b.json"), serde_json::to_string(&b).unwrap()).unwrap();
        dir
    }

    #[test]
    fn two_crafted_files_compare_end_to_end() {
        let dir = crafted_pair("e2e");
        let out = compare(
            &dir.join("a.json"),
            &dir.join("b.json"),
            &[parse_limit("total:p50=5").unwrap()],
        )
        .expect("both files read");
        let row = get_row(&out, "total", "p50");
        assert_eq!(row.a, Some(100.0));
        assert_eq!(row.b, Some(106.0));
        assert_eq!(row.diff, Some(6.0));
        assert_eq!(row.ratio, Some(1.06));
        let req = out.counters.iter().find(|c| c.name == "requests").unwrap();
        assert_eq!(req.diff, Some(10.0));
        let err = out.counters.iter().find(|c| c.name == "errors").unwrap();
        assert_eq!(err.diff, Some(1.0));
        assert_eq!(out.only_b, vec!["extra".to_string()]);
        assert!(out.only_a.is_empty());
        assert_eq!(out.warnings.len(), 1);
        assert!(out.warnings[0].contains("run A"), "{}", out.warnings[0]);
        assert!(out.limits[0].broken, "6 ms added breaks a 5 ms limit");
        assert_eq!(exit_code(&out), 1);
        let md = render_md(&out);
        assert!(md.contains("BROKEN"), "{md}");
        assert!(md.contains("only in B"), "{md}");
        assert!(md.contains("WARNING"), "{md}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_crafted_limit_held_exits_zero() {
        let dir = crafted_pair("held");
        let out = compare(
            &dir.join("a.json"),
            &dir.join("b.json"),
            &[parse_limit("total:p50=10").unwrap()],
        )
        .expect("both files read");
        assert!(!out.limits[0].broken, "6 ms added is under a 10 ms limit");
        assert_eq!(exit_code(&out), 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_unreadable_report_is_an_error() {
        let dir = std::env::temp_dir().join(format!("reflood-compare-bad-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert!(compare(&dir.join("missing.json"), &dir.join("missing.json"), &[]).is_err());
        std::fs::write(dir.join("junk.json"), "not json").unwrap();
        assert!(compare(&dir.join("junk.json"), &dir.join("junk.json"), &[]).is_err());
        let crafted = crafted_pair("dir");
        let with_dir =
            std::env::temp_dir().join(format!("reflood-compare-asdir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&with_dir);
        std::fs::create_dir_all(&with_dir).unwrap();
        std::fs::copy(crafted.join("a.json"), with_dir.join("report.json")).unwrap();
        let out = compare(&with_dir, &crafted.join("b.json"), &[]).expect("a directory reads");
        assert_eq!(out.a.label, "direct");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&with_dir).ok();
        std::fs::remove_dir_all(&crafted).ok();
    }

    #[test]
    fn parse_limit_rejects_nan_and_accepts_a_negative_zero() {
        assert!(parse_limit("total:p99=nan").is_none());
        assert!(
            parse_limit("total:p99=-0").is_some(),
            "a negative limit is legal"
        );
    }

    #[test]
    fn a_limit_on_a_statistic_missing_in_b_is_broken_with_the_reason() {
        let a = report(
            "a",
            None,
            vec![metric("total", &[("p50", 1.0), ("p99", 2.0)])],
        );
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (rows, not_comp, _, _) = diff_metrics(&a, &b);
        let checked = check_limits(
            &[parse_limit("total:p99=0").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken, "no B value: the limit cannot pass");
        assert_eq!(checked[0].diff, None);
        assert_eq!(
            checked[0].reason.as_deref(),
            Some("total:p99 not measured in B")
        );
        let checked = check_limits(
            &[parse_limit("total:p99=0").unwrap()],
            &rows,
            &not_comp,
            &b,
            &a,
        );
        assert!(checked[0].broken);
        assert_eq!(
            checked[0].reason.as_deref(),
            Some("total:p99 not measured in A")
        );
    }

    #[test]
    fn a_limit_on_a_metric_only_one_report_has_is_broken_not_a_usage_error() {
        let a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        let b = report("b", None, vec![]);
        let (rows, not_comp, _, _) = diff_metrics(&a, &b);
        let checked = check_limits(
            &[parse_limit("total:p50=0").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken, "A-only metric: the limit cannot pass");
        assert_eq!(
            checked[0].reason.as_deref(),
            Some("total:p50 not measured in B")
        );
        assert!(usage_errors(&[parse_limit("total:p50=0").unwrap()], &not_comp, &a, &b).is_empty());
    }

    #[test]
    fn a_limit_on_a_metric_in_neither_report_is_a_usage_error() {
        let a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        let b = report("b", None, vec![metric("total", &[("p50", 2.0)])]);
        let (_, not_comp, _, _) = diff_metrics(&a, &b);
        let errs = usage_errors(&[parse_limit("no-such:p50=0").unwrap()], &not_comp, &a, &b);
        assert_eq!(errs.len(), 1);
        let e0 = &errs[0];
        assert!(e0.contains("no-such"), "{e0}");
        assert!(e0.contains("in neither report"), "{e0}");
        let b_only = report("b", None, vec![metric("solo", &[("p50", 1.0)])]);
        let errs = usage_errors(
            &[parse_limit("solo:p50=0").unwrap()],
            &not_comp,
            &a,
            &b_only,
        );
        assert!(
            errs.is_empty(),
            "one-sided metric is broken, not a usage error: {errs:?}"
        );
    }

    #[test]
    fn a_limit_on_a_statistic_in_neither_report_is_a_usage_error() {
        let a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        let b = report("b", None, vec![metric("total", &[("p50", 2.0)])]);
        let (_, not_comp, _, _) = diff_metrics(&a, &b);
        let errs = usage_errors(&[parse_limit("total:p999=0").unwrap()], &not_comp, &a, &b);
        assert_eq!(errs.len(), 1);
        let e0 = &errs[0];
        assert!(e0.contains("p999"), "{e0}");
        assert!(e0.contains("in neither report"), "{e0}");
    }

    #[test]
    fn a_metric_with_no_samples_on_one_side_still_shows() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].samples = 0;
        a.metrics[0].stats = Vec::new();
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        assert_eq!(rows.len(), 1, "the metric does not vanish");
        assert!(rows[0].no_samples_a, "A produced nothing");
        assert!(!rows[0].no_samples_b);
        assert_eq!(rows[0].b, Some(3.0));
        let out = CompareOut {
            warnings: Vec::new(),
            counters: Vec::new(),
            metrics: rows,
            not_comparable: Vec::new(),
            limits: Vec::new(),
            only_a: Vec::new(),
            only_b: Vec::new(),
            usage: Vec::new(),
            a: Side {
                path: String::new(),
                label: "a".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: "b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
        };
        let md = render_md(&out);
        assert!(md.contains("no samples"), "{md}");
    }

    #[test]
    fn a_limit_on_a_no_samples_side_is_broken() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].samples = 0;
        a.metrics[0].stats = Vec::new();
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (rows, not_comp, _, _) = diff_metrics(&a, &b);
        let checked = check_limits(
            &[parse_limit("total:p50=0").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken, "no A statistics: the limit cannot pass");
        assert_eq!(
            checked[0].reason.as_deref(),
            Some("total:p50 not measured in A")
        );
    }

    #[test]
    fn a_metric_with_no_samples_on_both_sides_still_shows() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].samples = 0;
        a.metrics[0].stats = Vec::new();
        let mut b = report("b", None, vec![metric("total", &[("p50", 2.0)])]);
        b.metrics[0].samples = 0;
        b.metrics[0].stats = Vec::new();
        let (rows, _, only_a, only_b) = diff_metrics(&a, &b);
        assert_eq!(only_a.len() + only_b.len(), 0);
        assert_eq!(rows.len(), 1, "the metric does not vanish: {rows:?}");
        let r = &rows[0];
        assert!(r.no_samples_a && r.no_samples_b, "{r:?}");
        assert_eq!(r.a, None);
        assert_eq!(r.b, None);
        assert_eq!(r.diff, None);
        assert_eq!(r.unit, "ms", "the unit still comes from the metric");
        let out = CompareOut {
            warnings: Vec::new(),
            counters: Vec::new(),
            metrics: rows.clone(),
            not_comparable: Vec::new(),
            limits: Vec::new(),
            only_a: Vec::new(),
            only_b: Vec::new(),
            usage: Vec::new(),
            a: Side {
                path: String::new(),
                label: "a".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: "b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
        };
        let md = render_md(&out);
        let metrics = md.find("## Metrics").expect("the metrics table");
        assert!(
            md[metrics..].contains("no samples"),
            "both sides say no samples: {md}"
        );
        assert_eq!(
            md[metrics..].matches("no samples").count(),
            2,
            "once per side: {}",
            &md[metrics..]
        );
        let (_, not_comp, _, _) = diff_metrics(&a, &b);
        let checked = check_limits(
            &[parse_limit("total:p50=0").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken);
        assert_eq!(
            checked[0].reason.as_deref(),
            Some("total:p50 not measured in A")
        );
    }

    #[test]
    fn a_stat_in_only_one_report_says_only_in_that_cell() {
        let a = report(
            "a",
            None,
            vec![metric("total", &[("p50", 1.0), ("p99", 2.0)])],
        );
        let b = report(
            "b",
            None,
            vec![metric("total", &[("p50", 3.0), ("max", 9.0)])],
        );
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let out = CompareOut {
            warnings: Vec::new(),
            counters: Vec::new(),
            metrics: rows,
            not_comparable: Vec::new(),
            limits: Vec::new(),
            only_a: Vec::new(),
            only_b: Vec::new(),
            usage: Vec::new(),
            a: Side {
                path: String::new(),
                label: "a".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: "b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
        };
        let md = render_md(&out);
        let metrics = md.find("## Metrics").expect("the metrics table");
        let table = &md[metrics..];
        let p99 = table
            .lines()
            .find(|l| l.contains("p99"))
            .expect("the p99 row");
        assert!(p99.contains("only in A"), "the A cell: {p99}");
        assert!(!p99.contains("only in B"), "the B cell: {p99}");
        let max = table
            .lines()
            .find(|l| l.contains("max"))
            .expect("the max row");
        assert!(max.contains("only in B"), "the B cell: {max}");
        assert!(!max.contains("only in A"), "the A cell: {max}");
        let p50 = table
            .lines()
            .find(|l| l.contains("p50"))
            .expect("the p50 row");
        assert!(p50.contains("1"), "{p50}");
        assert!(p50.contains("3"), "{p50}");
    }

    #[test]
    fn samples_without_statistics_are_not_no_samples() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].stats = Vec::new();
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let r = &rows[0];
        assert!(!r.no_samples_a, "A has samples, only no statistics");
        assert_eq!(r.a, None);
        assert_eq!(r.b, Some(3.0));
        let (none, _, _, _) = diff_metrics(&a, &a);
        assert_eq!(none.len(), 1, "the metric does not vanish: {none:?}");
        assert!(!none[0].no_samples_a && !none[0].no_samples_b, "{none:?}");
        let mut rows = rows;
        rows.extend(none);
        let out = CompareOut {
            warnings: Vec::new(),
            counters: Vec::new(),
            metrics: rows.clone(),
            not_comparable: Vec::new(),
            limits: Vec::new(),
            only_a: Vec::new(),
            only_b: Vec::new(),
            usage: Vec::new(),
            a: Side {
                path: String::new(),
                label: "a".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: "b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
        };
        let md = render_md(&out);
        assert!(!md.contains("no samples"), "{md}");
        assert!(md.contains("| total | p50 | only in B"), "{md}");
        assert!(md.contains("| total |  | - "), "{md}");
    }

    #[test]
    fn a_rate_row_has_its_unit_per_second() {
        let a = report(
            "a",
            None,
            vec![metric("total", &[("p50", 1.0), ("rate", 2.0)])],
        );
        let b = report("b", None, vec![metric("total", &[("rate", 3.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let unit_of = |stat: &str| rows.iter().find(|r| r.stat == stat).unwrap().unit.clone();
        assert_eq!(unit_of("p50"), "ms");
        assert_eq!(unit_of("rate"), "ms/s");
        let b = report(
            "b",
            None,
            vec![metric("total", &[("p50", 1.0), ("rate", 3.0)])],
        );
        let a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        let (rows, _, _, _) = diff_metrics(&a, &b);
        let only_b = rows.iter().find(|r| r.stat == "rate").unwrap();
        assert_eq!(only_b.unit, "ms/s", "a statistic only in B too");
    }

    #[test]
    fn a_kind_or_unit_mismatch_is_not_comparable() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].kind = "count".into();
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (rows, not_comp, _, _) = diff_metrics(&a, &b);
        assert!(rows.is_empty(), "no difference is computed");
        assert_eq!(not_comp.len(), 1);
        assert_eq!(not_comp[0].kind_a, "count");
        assert_eq!(not_comp[0].kind_b, "timer");
        let checked = check_limits(
            &[parse_limit("total:p50=0").unwrap()],
            &rows,
            &not_comp,
            &a,
            &b,
        );
        assert!(checked[0].broken);
        assert!(
            checked[0]
                .reason
                .as_deref()
                .unwrap_or_default()
                .contains("not comparable"),
            "{}",
            checked[0].reason.as_deref().unwrap_or_default()
        );
        assert!(usage_errors(&[parse_limit("total:p50=0").unwrap()], &not_comp, &a, &b).is_empty());
    }

    #[test]
    fn a_unit_mismatch_is_not_comparable_too() {
        let mut a = report("a", None, vec![metric("total", &[("p50", 1.0)])]);
        a.metrics[0].unit = "s".into();
        let b = report("b", None, vec![metric("total", &[("p50", 3.0)])]);
        let (_, not_comp, _, _) = diff_metrics(&a, &b);
        assert_eq!(not_comp.len(), 1);
        assert_eq!(not_comp[0].unit_a, "s");
        assert_eq!(not_comp[0].unit_b, "ms");
    }

    #[test]
    fn markdown_cells_escape_a_pipe() {
        let mut a = report("a|b", None, vec![metric("to|tal", &[("p5|0", 1.0)])]);
        a.metrics[0].unit = "m|s".into();
        let b = report("b", None, vec![metric("to|tal", &[("p5|0", 3.0)])]);
        let (rows, not_comp, _only_a, only_b) = diff_metrics(&a, &b);
        let out = CompareOut {
            warnings: vec!["warn|ing".to_string()],
            counters: Vec::new(),
            metrics: rows,
            not_comparable: not_comp,
            limits: Vec::new(),
            only_a: vec!["so|lo".to_string()],
            only_b,
            usage: Vec::new(),
            a: Side {
                path: String::new(),
                label: "a|b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
            b: Side {
                path: String::new(),
                label: "b".into(),
                verdict: "PASS".into(),
                reason: String::new(),
            },
        };
        let md = render_md(&out);
        let metrics = md.find("## Metrics").expect("the metrics table");
        let limits = md.find("## Limits").unwrap_or(md.len());
        for line in md[metrics..limits]
            .lines()
            .skip(3)
            .filter(|l| !l.is_empty())
        {
            let cells = line.replace("\\|", "@").split('|').count();
            assert_eq!(cells, 8, "6 cells: {line}");
        }
        assert!(md.contains("to\\|tal"), "the metric name is escaped: {md}");
        assert!(md.contains("so\\|lo"), "the only-in name is escaped: {md}");
        assert!(md.contains("warn\\|ing"), "the warning is escaped: {md}");
        assert!(md.contains("a\\|b"), "the label is escaped: {md}");
    }

    #[test]
    fn a_non_pass_verdict_warns_with_the_reason() {
        let mut a = report("a", Some(10.0), vec![]);
        a.verdict = "FAIL".into();
        a.reason = "probe / p99 3.4x control median".into();
        let b = report("b", Some(10.0), vec![]);
        let w = all_warnings(&a, &b);
        assert_eq!(w.len(), 1);
        let w0 = &w[0];
        assert!(w0.contains("run A"), "{w0}");
        assert!(w0.contains("FAIL"), "{w0}");
        assert!(w0.contains("probe /"), "{w0}");
        let w = all_warnings(&b, &a);
        assert_eq!(w.len(), 1);
        let w0 = &w[0];
        assert!(w0.contains("run B"), "{w0}");
        assert_eq!(all_warnings(&a, &a).len(), 2);
    }

    #[test]
    fn a_pass_verdict_never_warns() {
        let a = report("a", Some(10.0), vec![]);
        let b = report("b", Some(10.0), vec![]);
        assert!(all_warnings(&a, &b).is_empty());
    }
}
