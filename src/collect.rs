use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::Outcome;
use crate::corpus::Record;
use crate::hist::Hist;
use crate::live;
use crate::metrics::{self, MetricSet};
use crate::report::{Cap, MetricLimit, MetricRow, Ramp, SlowPath, UaRow, csv_line};
use crate::stream::{GapPool, StreamDefs};

pub struct RunStats {
    main: u64,
    metrics: Vec<Hist>,
    gaps: Vec<GapPool>,
    ramp_requests: u64,
    ramp_error_kinds: BTreeMap<String, u64>,
    replay_5xx: u64,
    replay_errors: u64,
    slow_prefix: Option<String>,
    slow: Hist,
    classes: BTreeMap<String, ClassStats>,
    lag: Hist,
    cap: Option<CapStats>,
    live: Option<Arc<Mutex<LiveStats>>>,
}

/// The numbers of the live view, over the same outcomes as the report: the
/// ramp stays out.
#[derive(Debug, Default)]
pub struct LiveStats {
    classes: [u64; 4],
    ms: Hist,
    metrics: Vec<(usize, Hist)>,
    plan: Arc<Vec<Duration>>,
    slices: Vec<Hist>,
    lag: Hist,
    replay_5xx: u64,
    replay_errors: u64,
    slow_prefix: Option<String>,
    slow: Hist,
}

impl LiveStats {
    #[must_use]
    pub fn new(slots: &[usize], plan: Arc<Vec<Duration>>, slow_prefix: Option<String>) -> Self {
        Self {
            metrics: slots.iter().map(|&i| (i, Hist::new())).collect(),
            plan,
            slices: vec![Hist::new(); live::SLICES],
            slow_prefix,
            ..Self::default()
        }
    }

    fn fold(&mut self, o: &Outcome) {
        self.lag.record(o.lag_ms);
        if o.in_ramp {
            return;
        }
        self.replay_5xx += u64::from(o.final_status.is_some_and(|s| (500..600).contains(&s)));
        if self
            .slow_prefix
            .as_ref()
            .is_some_and(|p| o.uri.starts_with(p.as_str()))
        {
            self.slow.record(o.ms);
        }
        if let Some(n) = o
            .final_status
            .and_then(|s| usize::from(s / 100).checked_sub(2))
            .and_then(|i| self.classes.get_mut(i))
        {
            *n += 1;
        }
        self.replay_errors += u64::from(o.error_kind.is_some());
        self.ms.record(o.ms);
        let due = self.plan.get(o.index).map_or(0.0, Duration::as_secs_f64);
        let end = due + (o.cap_wait_ms + o.lag_ms + o.ms) / 1000.0;
        let planned = self.plan.last().map_or(0.0, Duration::as_secs_f64);
        let frac = if planned > 0.0 { end / planned } else { 1.0 };
        self.slices[live::slice_of(frac)].record(o.ms);
        for (slot, hist) in &mut self.metrics {
            if let Some(Some(v)) = o.metric_values.get(*slot) {
                hist.record(*v);
            }
        }
    }

    #[must_use]
    pub fn classes(&self) -> [u64; 4] {
        self.classes
    }

    #[must_use]
    pub fn replay_errors(&self) -> u64 {
        self.replay_errors
    }

    #[must_use]
    pub fn latency(&self) -> [Option<f64>; 3] {
        [0.50, 0.99, 1.0].map(|p| self.ms.quantile(p))
    }

    #[must_use]
    pub fn slice_p99(&self) -> Vec<Option<f64>> {
        self.slices.iter().map(|h| h.quantile(0.99)).collect()
    }

    #[must_use]
    pub fn metrics(&self) -> Vec<[Option<f64>; 2]> {
        self.metrics
            .iter()
            .map(|(_, h)| [h.quantile(0.50), h.quantile(0.99)])
            .collect()
    }

    #[must_use]
    pub fn replay_5xx(&self) -> u64 {
        self.replay_5xx
    }

    #[must_use]
    pub fn lag_p99(&self) -> Option<f64> {
        self.lag.quantile(0.99)
    }

    #[must_use]
    pub fn slow_path(&self) -> SlowPath {
        slow_path(self.slow_prefix.as_ref(), &self.slow)
    }
}

#[derive(Default)]
struct CapStats {
    wait: Hist,
    latency: Hist,
    planned: Hist,
}

#[derive(Default)]
struct ClassStats {
    now: BTreeMap<String, u64>,
    ms: Hist,
}

impl RunStats {
    #[must_use]
    pub fn new(set: &MetricSet) -> Self {
        Self {
            main: 0,
            metrics: set.metrics().iter().map(|_| Hist::new()).collect(),
            gaps: (0..StreamDefs::metric_set_gap_count(set))
                .map(|_| GapPool::new())
                .collect(),
            ramp_requests: 0,
            ramp_error_kinds: BTreeMap::new(),
            replay_5xx: 0,
            replay_errors: 0,
            slow_prefix: None,
            slow: Hist::new(),
            classes: BTreeMap::new(),
            lag: Hist::new(),
            cap: None,
            live: None,
        }
    }

    #[must_use]
    pub fn with_live(mut self, live: Option<Arc<Mutex<LiveStats>>>) -> Self {
        self.live = live;
        self
    }

    #[must_use]
    pub fn with_cap(mut self, on: bool) -> Self {
        self.cap = on.then(CapStats::default);
        self
    }

    #[must_use]
    pub fn with_slow_prefix(mut self, prefix: Option<String>) -> Self {
        self.slow_prefix = prefix;
        self
    }

    pub fn fold(&mut self, o: &Outcome) {
        if let Some(live) = &self.live {
            live.lock().unwrap_or_else(PoisonError::into_inner).fold(o);
        }
        self.lag.record(o.lag_ms);
        if o.in_ramp {
            self.ramp_requests += 1;
            if let Some(kind) = o.error_kind {
                *self.ramp_error_kinds.entry(kind.to_string()).or_insert(0) += 1;
            }
            return;
        }
        self.main += 1;
        if let Some(c) = &mut self.cap {
            c.wait.record(o.cap_wait_ms);
            c.latency.record(o.ms);
            c.planned.record(o.cap_wait_ms + o.lag_ms + o.ms);
        }
        if o.final_status.is_some_and(|s| (500..600).contains(&s)) {
            self.replay_5xx += 1;
        }
        if o.error_kind.is_some() {
            self.replay_errors += 1;
        }
        if let Some(prefix) = &self.slow_prefix
            && o.uri.starts_with(prefix.as_str())
        {
            self.slow.record(o.ms);
        }
        if !self.classes.contains_key(&o.ua_class) {
            self.classes
                .insert(o.ua_class.clone(), ClassStats::default());
        }
        if let Some(c) = self.classes.get_mut(&o.ua_class) {
            let key = o
                .final_status
                .map_or_else(|| "error".to_string(), |s| s.to_string());
            *c.now.entry(key).or_insert(0) += 1;
            c.ms.record(o.ms);
        }
        for (hist, v) in self.metrics.iter_mut().zip(&o.metric_values) {
            if let Some(v) = v {
                hist.record(*v);
            }
        }
        for (pool, (gaps, n)) in self.gaps.iter_mut().zip(&o.gaps) {
            pool.fold(*n, gaps);
        }
    }
}

impl RunStats {
    #[must_use]
    pub fn replay_5xx(&self) -> u64 {
        self.replay_5xx
    }

    #[must_use]
    pub fn replay_errors(&self) -> u64 {
        self.replay_errors
    }

    #[must_use]
    pub fn lag_p99(&self) -> Option<f64> {
        self.lag.quantile(0.99)
    }

    #[must_use]
    pub fn ramp_block(&self, secs: f64, until_ts: f64) -> Ramp {
        Ramp {
            secs,
            until_ts,
            requests: self.ramp_requests,
            errors: self.ramp_error_kinds.values().sum(),
            error_kinds: self.ramp_error_kinds.clone(),
        }
    }

    #[must_use]
    pub fn cap_block(&self, max_in_flight: u64, peak: u64) -> Cap {
        let none = CapStats::default();
        let c = self.cap.as_ref().unwrap_or(&none);
        let three = |h: &Hist| [h.quantile(0.50), h.quantile(0.99), h.quantile(1.0)];
        Cap {
            max_in_flight,
            peak,
            wait_ms: three(&c.wait),
            latency_ms: three(&c.latency),
            planned_ms: three(&c.planned),
        }
    }

    #[must_use]
    pub fn slow_path(&self) -> SlowPath {
        slow_path(self.slow_prefix.as_ref(), &self.slow)
    }

    #[must_use]
    pub fn ua_rows(&self, records: &[Record]) -> Vec<UaRow> {
        let mut classes: Vec<String> = records.iter().map(|r| r.ua_class.clone()).collect();
        classes.sort();
        classes.dedup();
        let none = ClassStats::default();
        classes
            .into_iter()
            .map(|class| {
                let mut then: BTreeMap<String, u64> = BTreeMap::new();
                let mut n = 0u64;
                for r in records.iter().filter(|r| r.ua_class == class) {
                    n += 1;
                    if let Some(s) = r.status {
                        *then.entry(s.to_string()).or_insert(0) += 1;
                    }
                }
                let c = self.classes.get(&class).unwrap_or(&none);
                UaRow {
                    n,
                    ua_class: class,
                    then,
                    now: c.now.clone(),
                    p50_ms: c.ms.quantile(0.50),
                    p95_ms: c.ms.quantile(0.95),
                    p99_ms: c.ms.quantile(0.99),
                    max_ms: c.ms.quantile(1.0),
                    // An empty sum is -0.0; a class with no outcome shows 0.
                    client_seconds: if c.ms.count() == 0 {
                        0.0
                    } else {
                        c.ms.sum() / 1000.0
                    },
                }
            })
            .collect()
    }
}

const FIXED_COLUMNS: [&str; 14] = [
    "scheduled_ts",
    "sent_ts",
    "lag_ms",
    "client",
    "ua_class",
    "method",
    "uri",
    "first_status",
    "final_status",
    "hops",
    "ms",
    "bytes",
    "corpus_status",
    "error",
];

fn slow_path(prefix: Option<&String>, slow: &Hist) -> SlowPath {
    let Some(prefix) = prefix else {
        return SlowPath {
            prefix: None,
            n: 0,
            p50_ms: None,
            max_ms: None,
            note: "no --slow-path-prefix given: the rule passes with nothing to check".to_string(),
        };
    };
    let note = if slow.count() == 0 {
        format!("no request matched {prefix}: the rule passes with nothing to check")
    } else {
        String::new()
    };
    SlowPath {
        prefix: Some(prefix.clone()),
        n: slow.count(),
        p50_ms: slow.quantile(0.50),
        max_ms: slow.quantile(1.0),
        note,
    }
}

pub struct Rows {
    out: BufWriter<File>,
    path: PathBuf,
    columns: Vec<usize>,
    pending: BTreeMap<usize, Option<String>>,
    next: usize,
    error: Option<std::io::Error>,
}

impl Rows {
    pub fn create(path: &Path, set: &MetricSet) -> Result<Self> {
        let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
        let columns: Vec<usize> = set
            .metrics()
            .iter()
            .enumerate()
            .filter(|(_, m)| m.kind_word() != "gaps")
            .map(|(i, _)| i)
            .collect();
        let mut header: Vec<String> = FIXED_COLUMNS.iter().map(ToString::to_string).collect();
        for i in &columns {
            header.push(format!("metric_{}", set.metrics()[*i].name()));
        }
        header.push("in_ramp".to_string());
        let mut out = BufWriter::with_capacity(1 << 16, file);
        writeln!(out, "{}", csv_line(&header))
            .with_context(|| format!("write {}", path.display()))?;
        Ok(Self {
            out,
            path: path.to_path_buf(),
            columns,
            pending: BTreeMap::new(),
            next: 0,
            error: None,
        })
    }

    fn line(&self, o: &Outcome) -> String {
        let mut cells = vec![
            format!("{:.6}", o.scheduled_ts),
            format!("{:.6}", o.sent_ts),
            format!("{:.3}", o.lag_ms),
            o.client.clone(),
            o.ua_class.clone(),
            o.method.clone(),
            o.uri.clone(),
            o.first_status.map_or_else(String::new, |s| s.to_string()),
            o.final_status.map_or_else(String::new, |s| s.to_string()),
            o.hops.to_string(),
            format!("{:.3}", o.ms),
            o.bytes.to_string(),
            o.corpus_status.map_or_else(String::new, |s| s.to_string()),
            o.error.clone(),
        ];
        for i in &self.columns {
            match o.metric_values.get(*i).and_then(|v| *v) {
                Some(v) => cells.push(format!("{v:.3}")),
                None => cells.push(String::new()),
            }
        }
        cells.push(if o.in_ramp { "1" } else { "0" }.to_string());
        csv_line(&cells)
    }

    fn push(&mut self, index: usize, line: String) {
        self.place(index, Some(line));
    }

    fn skip(&mut self, index: usize) {
        self.place(index, None);
    }

    fn place(&mut self, index: usize, line: Option<String>) {
        if index != self.next {
            self.pending.insert(index, line);
            return;
        }
        if let Some(line) = line {
            self.write(&line);
        }
        self.next += 1;
        while let Some(line) = self.pending.remove(&self.next) {
            if let Some(line) = line {
                self.write(&line);
            }
            self.next += 1;
        }
    }

    fn write(&mut self, line: &str) {
        if self.error.is_none()
            && let Err(e) = writeln!(self.out, "{line}")
        {
            self.error = Some(e);
        }
    }

    fn finish(mut self) -> Result<()> {
        for line in std::mem::take(&mut self.pending).into_values().flatten() {
            self.write(&line);
        }
        if let Some(e) = self.error.take() {
            return Err(e).with_context(|| format!("write {}", self.path.display()));
        }
        self.out
            .flush()
            .with_context(|| format!("flush {}", self.path.display()))
    }
}

pub enum Sent {
    Done(Box<Outcome>),
    Lost(usize),
}

pub struct OutcomeSender {
    tx: Option<mpsc::UnboundedSender<Sent>>,
    index: usize,
}

impl OutcomeSender {
    #[must_use]
    pub fn new(tx: mpsc::UnboundedSender<Sent>, index: usize) -> Self {
        Self {
            tx: Some(tx),
            index,
        }
    }

    pub fn send(mut self, o: Outcome) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Sent::Done(Box::new(o)));
        }
    }
}

impl Drop for OutcomeSender {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Sent::Lost(self.index));
        }
    }
}

pub struct Collected {
    pub stats: RunStats,
    pub rows: Result<()>,
    pub lost: u64,
}

pub fn spawn(
    mut rx: mpsc::UnboundedReceiver<Sent>,
    stats: RunStats,
    rows: Option<Rows>,
) -> JoinHandle<Collected> {
    tokio::task::spawn_blocking(move || {
        let mut stats = stats;
        let mut rows = rows;
        let mut lost = 0u64;
        while let Some(sent) = rx.blocking_recv() {
            match sent {
                Sent::Done(o) => {
                    if let Some(r) = rows.as_mut() {
                        let line = r.line(&o);
                        r.push(o.index, line);
                    }
                    stats.fold(&o);
                }
                Sent::Lost(index) => {
                    lost += 1;
                    if let Some(r) = rows.as_mut() {
                        r.skip(index);
                    }
                }
            }
        }
        Collected {
            stats,
            rows: rows.map_or(Ok(()), Rows::finish),
            lost,
        }
    })
}

pub async fn finish(collector: JoinHandle<Collected>) -> Result<Collected> {
    collector
        .await
        .map_err(|e| anyhow!("the result collector stopped, the run has no statistics: {e}"))
}

#[must_use]
pub fn metric_row_set(
    set: &MetricSet,
    stats: &RunStats,
    replay_secs: f64,
    limits: &[MetricLimit],
) -> Vec<MetricRow> {
    let mut gap_slot = 0usize;
    let mut gap_slots: BTreeMap<String, usize> = BTreeMap::new();
    let mut rows: Vec<MetricRow> = set
        .metrics()
        .iter()
        .zip(&stats.metrics)
        .map(|(m, hist)| {
            if m.kind_word() == "gaps" {
                let slot = gap_slot;
                gap_slot += 1;
                gap_slots.insert(m.name().to_string(), slot);
                return gap_row(m, stats.gaps.get(slot), replay_secs);
            }
            MetricRow {
                name: m.name().to_string(),
                kind: m.kind_word().to_string(),
                unit: m.unit().to_string(),
                samples: hist.count(),
                missing: stats.main - hist.count(),
                stats: hist.stats(m.report(), replay_secs),
            }
        })
        .collect();
    for l in limits {
        let Some(row) = rows.iter_mut().find(|r| r.name == l.metric) else {
            continue;
        };
        if row.stats.iter().any(|s| s.stat == l.stat) {
            continue;
        }
        let one = [l.stat.clone()];
        let extra = if row.kind == "gaps" {
            gap_slots
                .get(&l.metric)
                .and_then(|s| stats.gaps.get(*s))
                .map(|p| p.stats(&one, replay_secs))
                .unwrap_or_default()
        } else {
            set.metrics()
                .iter()
                .position(|m| m.name() == l.metric)
                .and_then(|i| stats.metrics.get(i))
                .map(|h| h.stats(&one, replay_secs))
                .unwrap_or_default()
        };
        row.stats.extend(extra);
    }
    rows
}

fn gap_row(m: &metrics::Metric, pool: Option<&GapPool>, replay_secs: f64) -> MetricRow {
    let Some(p) = pool else {
        return MetricRow {
            name: m.name().to_string(),
            kind: m.kind_word().to_string(),
            unit: m.unit().to_string(),
            samples: 0,
            missing: 0,
            stats: Vec::new(),
        };
    };
    MetricRow {
        name: m.name().to_string(),
        kind: m.kind_word().to_string(),
        unit: m.unit().to_string(),
        samples: p.samples(),
        missing: p.missing(),
        stats: p.stats(m.report(), replay_secs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::percentile;
    use std::time::Duration;

    fn set() -> MetricSet {
        let text = "[events]\ntok = { chunk = true }\n\n\
                    [metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n\
                    itl = { gaps = \"tok\" }\n";
        metrics::validate(&[metrics::parse("t.toml", text)]).expect("a valid set")
    }

    fn outcome(i: u32) -> Outcome {
        Outcome {
            metric_values: vec![(!i.is_multiple_of(7)).then_some(f64::from(i) * 0.37), None],
            gaps: vec![(vec![f64::from(i % 5)], u64::from(i % 3))],
            scheduled_ts: f64::from(i),
            sent_ts: 0.0,
            lag_ms: 0.0,
            cap_wait_ms: 0.0,
            client: String::new(),
            ua_class: String::new(),
            method: String::new(),
            uri: String::new(),
            first_status: None,
            final_status: None,
            hops: 0,
            ms: 0.0,
            bytes: 0,
            error: String::new(),
            error_kind: None,
            in_ramp: i < 10,
            corpus_status: None,
            index: i as usize,
        }
    }

    #[test]
    fn rows_wait_for_every_older_request_and_keep_schedule_order() {
        let dir = std::env::temp_dir().join(format!("reflood-rows-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("requests.csv");
        let set = set();
        let mut rows = Rows::create(&path, &set).expect("create");
        for i in [3u32, 1, 0, 2, 5] {
            let line = rows.line(&outcome(i));
            rows.push(i as usize, line);
            if i == 0 {
                assert_eq!(rows.pending.len(), 1, "3 waits for 2");
            }
        }
        assert_eq!((rows.next, rows.pending.len()), (4, 1), "5 waits for 4");
        rows.finish().expect("finish");
        let text = std::fs::read_to_string(&path).expect("read");
        let mut lines = text.lines();
        let header = lines.next().expect("a header");
        assert!(
            header.starts_with("scheduled_ts,sent_ts,lag_ms,"),
            "{header}"
        );
        assert!(
            header.ends_with(",metric_total,in_ramp"),
            "no gaps column: {header}"
        );
        let first: Vec<&str> = lines.map(|l| l.split(',').next().unwrap()).collect();
        assert_eq!(
            first,
            ["0.000000", "1.000000", "2.000000", "3.000000", "5.000000"]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_gap_closes_when_its_request_sends_a_marker() {
        let dir = std::env::temp_dir().join(format!("reflood-gap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("requests.csv");
        let mut rows = Rows::create(&path, &set()).expect("create");
        rows.push(0, rows.line(&outcome(0)));
        assert_eq!((rows.next, rows.pending.len()), (1, 0));
        rows.push(2, rows.line(&outcome(2)));
        rows.push(3, rows.line(&outcome(3)));
        assert_eq!((rows.next, rows.pending.len()), (1, 2));
        rows.skip(1);
        assert_eq!((rows.next, rows.pending.len()), (4, 0), "nothing waits");
        rows.finish().expect("finish");
        let text = std::fs::read_to_string(&path).expect("read");
        let first: Vec<&str> = text
            .lines()
            .skip(1)
            .map(|l| l.split(',').next().unwrap())
            .collect();
        assert_eq!(first, ["0.000000", "2.000000", "3.000000"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_task_that_ends_without_its_outcome_sends_a_marker() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        drop(OutcomeSender::new(tx.clone(), 7));
        let sender = OutcomeSender::new(tx.clone(), 8);
        let task = tokio::spawn(async move {
            let _held = sender;
            panic!("a send task that panics");
        });
        assert!(task.await.is_err());
        OutcomeSender::new(tx, 9).send(outcome(9));
        let mut got = Vec::new();
        while let Some(s) = rx.recv().await {
            got.push(match s {
                Sent::Lost(i) => format!("lost {i}"),
                Sent::Done(o) => format!("done {}", o.index),
            });
        }
        assert_eq!(got, ["lost 7", "lost 8", "done 9"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_thread_folds_like_fold_and_stops_when_the_senders_go() {
        let set = set();
        let (tx, rx) = mpsc::unbounded_channel();
        let collector = spawn(rx, RunStats::new(&set), None);
        let tx2 = tx.clone();
        for i in 0..500u32 {
            let t = if i.is_multiple_of(2) { &tx } else { &tx2 };
            t.send(Sent::Done(Box::new(outcome(i))))
                .expect("the collector is alive");
        }
        drop(tx);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!collector.is_finished(), "a sender is still alive");
        drop(tx2);
        let collected = tokio::time::timeout(Duration::from_secs(10), finish(collector))
            .await
            .expect("the collector stops once every sender is dropped")
            .expect("no panic");
        assert_eq!(collected.lost, 0);
        let stats = collected.stats;

        let mut direct = RunStats::new(&set);
        for i in 0..500u32 {
            direct.fold(&outcome(i));
        }
        let limits = [MetricLimit {
            metric: "total".to_string(),
            stat: "mean".to_string(),
            dir: crate::report::LimitDir::Max,
            value: 1.0,
        }];
        assert_eq!(
            metric_row_set(&set, &stats, 2.0, &limits),
            metric_row_set(&set, &direct, 2.0, &limits),
            "the thread folds like `fold`"
        );
    }

    #[test]
    fn the_live_stats_give_the_numbers_of_the_report() {
        let plan = (0..=60).map(Duration::from_secs).collect();
        let live = Arc::new(Mutex::new(LiveStats::new(&[0], Arc::new(plan), None)));
        let mut stats = RunStats::new(&set()).with_live(Some(Arc::clone(&live)));
        let statuses = [200, 204, 301, 404, 503, 502, 99, 600];
        for (i, status) in (5u32..).zip(statuses.iter().cycle().take(16)) {
            let mut o = outcome(i);
            o.final_status = Some(*status);
            o.ms = f64::from(i) * 3.0;
            if i % 6 == 0 {
                o.final_status = None;
                o.error_kind = Some("timeout");
            }
            stats.fold(&o);
        }
        let live = live.lock().unwrap();
        let record: Record = serde_json::from_value(serde_json::json!({
            "ts": 0.0, "duration": 0.0, "method": "GET", "uri": "/", "client": "c", "ua_class": "",
        }))
        .expect("a record");
        let row = stats.ua_rows(&[record]).remove(0);
        let mut classes = [0u64; 4];
        for (status, n) in &row.now {
            if let Some(c) = status
                .parse::<usize>()
                .ok()
                .and_then(|s| (s / 100).checked_sub(2))
                .and_then(|c| classes.get_mut(c))
            {
                *c += n;
            }
        }
        assert_eq!(live.classes(), classes);
        assert_eq!(live.classes(), [2, 1, 1, 2], "the ramp stays out");
        assert_eq!(live.latency(), [row.p50_ms, row.p99_ms, row.max_ms]);
        assert_eq!((live.replay_errors(), stats.replay_errors()), (2, 2));
        let report = stats.metrics[0].stats(&["p50".into(), "p99".into()], 1.0);
        assert_eq!(
            live.metrics()[0].map(Option::unwrap),
            [report[0].value, report[1].value]
        );
    }

    #[test]
    fn a_live_slice_holds_the_answers_that_end_in_it() {
        let plan = (0..=60).map(Duration::from_secs).collect();
        let live = Arc::new(Mutex::new(LiveStats::new(&[], Arc::new(plan), None)));
        let mut stats = RunStats::new(&set()).with_live(Some(Arc::clone(&live)));
        for (i, ms) in (10u32..).zip([20.0, 20.0, 30.0, 40.0, 50.0, 0.0, 60.0]) {
            let mut o = outcome(i);
            o.ms = ms;
            o.index = 10 * (i as usize - 10);
            o.lag_ms = 400.0;
            o.cap_wait_ms = 100.0;
            stats.fold(&o);
        }
        let mut ramp = outcome(1);
        ramp.index = 35;
        stats.fold(&ramp);
        let p99 = live.lock().unwrap().slice_p99();
        let at = |secs: f64| p99[live::slice_of(secs / 60.0)];
        assert_eq!(at(0.5), Some(20.0));
        assert_eq!(at(10.5), Some(20.0));
        assert_eq!(at(50.5), Some(0.0));
        assert_eq!(at(60.0), Some(60.0), "a late end goes in the last slice");
        assert_eq!(at(35.0), None, "the ramp stays out");
        assert_eq!(p99.iter().flatten().count(), 7);
    }

    #[test]
    fn the_live_rule_inputs_match_the_run_statistics() {
        let prefix = Some("/slow".to_string());
        let live = LiveStats::new(&[], Arc::new(Vec::new()), prefix.clone());
        let live = Arc::new(Mutex::new(live));
        let mut stats = RunStats::new(&set())
            .with_slow_prefix(prefix)
            .with_live(Some(Arc::clone(&live)));
        for i in 0..40u32 {
            let mut o = outcome(i);
            o.lag_ms = f64::from(i % 9);
            o.ms = f64::from(i * 3);
            o.uri = if i % 3 == 0 { "/slow/a" } else { "/fast" }.to_string();
            o.final_status = (i % 4 != 0).then_some(if i % 5 == 0 { 503 } else { 200 });
            o.error_kind = (i % 4 == 0).then_some("connect");
            stats.fold(&o);
        }
        let live = live.lock().unwrap();
        assert_eq!((live.replay_5xx(), live.replay_errors()), (5, 7));
        assert_eq!(live.replay_5xx(), stats.replay_5xx());
        assert_eq!(live.replay_errors(), stats.replay_errors());
        assert_eq!(live.lag_p99(), stats.lag_p99());
        assert_eq!(live.slow_path(), stats.slow_path());
        assert_eq!(live.slow_path().n, 10, "the ramp stays out");
    }

    #[tokio::test]
    async fn a_collector_panic_is_an_error_not_empty_statistics() {
        let collector: JoinHandle<Collected> =
            tokio::task::spawn_blocking(|| panic!("a fold that panics"));
        let Err(err) = finish(collector).await else {
            panic!("a panic of the collector must be an error");
        };
        let text = format!("{err:#}");
        assert!(text.contains("the result collector stopped"), "{text}");
        assert!(text.contains("panicked"), "{text}");
    }

    mod oracle {
        use super::super::*;
        use crate::report::percentile;

        pub fn ramp_block(secs: f64, until_ts: f64, outcomes: &[Outcome]) -> Ramp {
            let mut error_kinds: BTreeMap<String, u64> = BTreeMap::new();
            for kind in outcomes.iter().filter_map(|o| o.error_kind) {
                *error_kinds.entry(kind.to_string()).or_insert(0) += 1;
            }
            Ramp {
                secs,
                until_ts,
                requests: outcomes.len() as u64,
                errors: error_kinds.values().sum(),
                error_kinds,
            }
        }

        pub fn slow_path(prefix: &Option<String>, outcomes: &[Outcome]) -> SlowPath {
            let Some(prefix) = prefix else {
                return SlowPath {
                    prefix: None,
                    n: 0,
                    p50_ms: None,
                    max_ms: None,
                    note: "no --slow-path-prefix given: the rule passes with nothing to check"
                        .to_string(),
                };
            };
            let mut ms: Vec<f64> = outcomes
                .iter()
                .filter(|o| o.uri.starts_with(prefix.as_str()))
                .map(|o| o.ms)
                .collect();
            ms.sort_by(f64::total_cmp);
            let note = if ms.is_empty() {
                format!("no request matched {prefix}: the rule passes with nothing to check")
            } else {
                String::new()
            };
            SlowPath {
                prefix: Some(prefix.clone()),
                n: ms.len() as u64,
                p50_ms: percentile(&ms, 0.50),
                max_ms: ms.last().copied(),
                note,
            }
        }

        pub fn ua_rows(records: &[Record], outcomes: &[Outcome]) -> Vec<UaRow> {
            let mut classes: Vec<String> = records.iter().map(|r| r.ua_class.clone()).collect();
            classes.sort();
            classes.dedup();
            classes
                .into_iter()
                .map(|class| {
                    let mut then: BTreeMap<String, u64> = BTreeMap::new();
                    for r in records.iter().filter(|r| r.ua_class == class) {
                        if let Some(s) = r.status {
                            *then.entry(s.to_string()).or_insert(0) += 1;
                        }
                    }
                    let mut now: BTreeMap<String, u64> = BTreeMap::new();
                    let mut ms = Vec::new();
                    let mut seconds = 0.0;
                    for o in outcomes.iter().filter(|o| o.ua_class == class) {
                        let key = o
                            .final_status
                            .map_or_else(|| "error".to_string(), |s| s.to_string());
                        *now.entry(key).or_insert(0) += 1;
                        ms.push(o.ms);
                        seconds += o.ms / 1000.0;
                    }
                    ms.sort_by(f64::total_cmp);
                    UaRow {
                        n: records.iter().filter(|r| r.ua_class == class).count() as u64,
                        ua_class: class,
                        then,
                        now,
                        p50_ms: percentile(&ms, 0.50),
                        p95_ms: percentile(&ms, 0.95),
                        p99_ms: percentile(&ms, 0.99),
                        max_ms: ms.last().copied(),
                        client_seconds: seconds,
                    }
                })
                .collect()
        }
    }

    fn near(exact: Option<f64>, got: Option<f64>) -> bool {
        match (exact, got) {
            (Some(e), Some(g)) => {
                e.to_bits() == g.to_bits()
                    || (g.abs() <= e.abs() && (e - g).abs() < e.abs() / 4096.0)
            }
            (e, g) => e.is_none() && g.is_none(),
        }
    }

    #[test]
    fn the_folded_readers_match_the_oracle_within_the_bound() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        let set = set();
        let mut rng = StdRng::seed_from_u64(22);
        let classes = ["browser", "gptbot"];
        let mut records = Vec::new();
        let mut outcomes = Vec::new();
        for i in 0..5000u32 {
            let class = classes[(i % 2) as usize];
            let uri = if i.is_multiple_of(3) {
                "/slow/x"
            } else {
                "/fast"
            };
            let corpus_status = [200u16, 404, 503][(i % 3) as usize];
            let record: Record = serde_json::from_value(serde_json::json!({
                "ts": f64::from(i), "duration": 0.0, "method": "GET", "uri": uri,
                "status": corpus_status, "client": "c", "ua_class": class,
            }))
            .expect("a record");
            let (final_status, error_kind) = match rng.random_range(0u32..10) {
                0 => (Some(503), None),
                1 => (None, Some(["connect", "timeout"][(i % 2) as usize])),
                _ => (Some(200), None),
            };
            let mut o = outcome(i);
            o.in_ramp = i < 700;
            o.ua_class = class.to_string();
            o.uri = uri.to_string();
            o.final_status = final_status;
            o.error_kind = error_kind;
            o.ms = rng.random_range(0.0f64..1.0).powi(3) * 900.0;
            o.lag_ms = rng.random_range(0.0f64..1.0).powi(8) * 30.0;
            records.push(record);
            outcomes.push(o);
        }
        let mut stats = RunStats::new(&set).with_slow_prefix(Some("/slow".to_string()));
        for o in &outcomes {
            stats.fold(o);
        }
        let (ramp_o, main_o) = outcomes.split_at(700);
        let main_r = &records[700..];

        let (old, new) = (
            oracle::ramp_block(5.0, 1.0, ramp_o),
            stats.ramp_block(5.0, 1.0),
        );
        assert_eq!(
            (old.requests, old.errors, &old.error_kinds),
            (new.requests, new.errors, &new.error_kinds)
        );
        assert!(new.errors > 0, "the ramp has errors to count");

        let prefix = Some("/slow".to_string());
        let (old, new) = (oracle::slow_path(&prefix, main_o), stats.slow_path());
        assert_eq!(
            (old.n, old.max_ms, &old.note),
            (new.n, new.max_ms, &new.note)
        );
        assert!(
            near(old.p50_ms, new.p50_ms),
            "{:?} {:?}",
            old.p50_ms,
            new.p50_ms
        );
        let no_prefix = RunStats::new(&set).slow_path();
        assert_eq!(oracle::slow_path(&None, main_o).note, no_prefix.note);

        let old = oracle::ua_rows(main_r, main_o);
        let new = stats.ua_rows(main_r);
        assert_eq!(old.len(), new.len());
        for (o, n) in old.iter().zip(&new) {
            assert_eq!(
                (&o.ua_class, o.n, &o.then, &o.now),
                (&n.ua_class, n.n, &n.then, &n.now)
            );
            assert_eq!(o.max_ms, n.max_ms);
            for (e, g) in [
                (o.p50_ms, n.p50_ms),
                (o.p95_ms, n.p95_ms),
                (o.p99_ms, n.p99_ms),
            ] {
                assert!(near(e, g), "{}: {e:?} {g:?}", o.ua_class);
            }
            assert!((o.client_seconds - n.client_seconds).abs() <= 1e-9 * o.client_seconds);
        }

        let old_5xx = main_o
            .iter()
            .filter(|o| o.final_status.is_some_and(|s| (500..600).contains(&s)))
            .count() as u64;
        assert_eq!(old_5xx, stats.replay_5xx());
        assert!(old_5xx > 0);

        let mut lags: Vec<f64> = outcomes.iter().map(|o| o.lag_ms).collect();
        lags.sort_by(f64::total_cmp);
        assert!(
            near(percentile(&lags, 0.99), stats.lag_p99()),
            "the lag of every send"
        );
    }
}
