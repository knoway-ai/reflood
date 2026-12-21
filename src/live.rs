use std::collections::VecDeque;
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::io::{IsTerminal, Write};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::Metrics;
use crate::collect::LiveStats;
use crate::probe::{self, ProbeSample};
use crate::report::{self, ProbeRow, RuleConfig, RuleInput, RuleRow, fmt_dur, fmt_num, ms};

const FRAME: Duration = Duration::from_millis(250);
const MIN_COLUMNS: usize = 80;
/// The panel has at most 10 lines, and the cursor needs one more.
const MIN_ROWS: usize = 11;
const BAR: usize = 40;
/// The narrowest label column.
const NAME: usize = 11;
pub const SLICES: usize = 43;
const BLOCKS: [char; 7] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇'];
const LABEL: usize = 16;
const MIN_BAR: usize = 10;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Phase {
    Control {
        done: u32,
        passes: u32,
    },
    WarmUp {
        connections: usize,
    },
    Ramp,
    #[default]
    Replay,
    /// Every request is sent; the run waits for the last answers.
    Drain,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct View {
    pub label: String,
    pub phase: Phase,
    pub elapsed: Duration,
    pub planned: Duration,
    pub sent: u64,
    pub due: u64,
    pub total: u64,
    pub rate: f64,
    pub inflight: u64,
    pub classes: [u64; 4],
    pub errors: u64,
    pub latency: [Option<f64>; 3],
    pub metrics: Vec<MetricLine>,
    pub p99: Vec<Option<f64>>,
    pub peaks: Vec<u64>,
    /// Each pass rule so far: held, broken, or no verdict yet.
    pub rules: Vec<(String, Option<bool>)>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricLine {
    pub name: String,
    pub unit: String,
    pub p50_p99: [Option<f64>; 2],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ink {
    Plain,
    Dim,
    Bold,
    Bar,
    Warn,
    Bad,
    Good,
}

impl Ink {
    fn code(self) -> &'static str {
        match self {
            Ink::Plain => "",
            Ink::Dim => "2",
            Ink::Bold => "1",
            Ink::Bar => "36",
            Ink::Warn => "33",
            Ink::Bad => "31",
            Ink::Good => "32",
        }
    }
}

#[derive(Default)]
struct Part {
    text: Vec<(Ink, String)>,
    /// 0 keeps the part; a line too long drops the part of the highest rank first.
    rank: u8,
}

impl Part {
    fn len(&self) -> usize {
        self.text.iter().map(|(_, t)| t.chars().count()).sum()
    }
}

#[derive(Default)]
struct Line(Vec<Part>);

impl Line {
    fn add(mut self, ink: Ink, text: impl Into<String>) -> Self {
        if self.0.is_empty() {
            self.0.push(Part::default());
        }
        if let Some(part) = self.0.last_mut() {
            part.text.push((ink, text.into()));
        }
        self
    }

    fn part(mut self, rank: u8) -> Self {
        self.0.push(Part {
            text: Vec::new(),
            rank,
        });
        self
    }

    fn name(self, name: &str, column: usize) -> Self {
        let name = clip(&printable(name), LABEL);
        self.add(Ink::Dim, format!("{name:<column$}"))
    }

    fn len(&self) -> usize {
        self.0.iter().map(Part::len).sum()
    }

    fn render(&self, width: usize, color: bool) -> String {
        let mut kept: Vec<&Part> = self.0.iter().collect();
        while kept.iter().map(|p| p.len()).sum::<usize>() > width {
            let Some(i) = (0..kept.len())
                .filter(|&i| kept[i].rank > 0)
                .max_by_key(|&i| (kept[i].rank, i))
            else {
                break;
            };
            kept.remove(i);
        }
        let mut out = String::new();
        let mut left = width;
        for (ink, text) in kept.iter().flat_map(|p| &p.text) {
            let part: String = text.chars().take(left).collect();
            if part.is_empty() {
                continue;
            }
            left -= part.chars().count();
            if color && *ink != Ink::Plain {
                let _ = write!(out, "\x1b[{}m{part}\x1b[0m", ink.code());
            } else {
                out.push_str(&part);
            }
        }
        out
    }
}

pub fn slice_of(frac: f64) -> usize {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let slice = (frac * SLICES as f64).floor() as usize;
    slice.min(SLICES - 1)
}

fn progress(elapsed: Duration, planned: Duration) -> f64 {
    if planned.is_zero() {
        1.0
    } else {
        (elapsed.as_secs_f64() / planned.as_secs_f64()).min(1.0)
    }
}

fn bar(frac: f64, cells: usize) -> (String, String) {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let halves = (frac * (2 * cells) as f64).floor() as usize;
    let mut done = "\u{2501}".repeat(halves / 2);
    if halves % 2 == 1 {
        done.push('\u{2578}');
    }
    let rest = "\u{2500}".repeat(cells - done.chars().count());
    (done, rest)
}

/// Text from the user, with each char that is not printable ASCII as `?`, so
/// that one char takes one cell.
fn printable(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c == ' ' || c.is_ascii_graphic() {
                c
            } else {
                '?'
            }
        })
        .collect()
}

/// `s` cut to `n` chars, the last one `…`; at least 8 chars of `s` stay.
fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        return s.to_string();
    }
    let mut out: String = s.chars().take(n.max(9) - 1).collect();
    out.push('\u{2026}');
    out
}

/// The label takes the room that the rest leaves without the bar; the bar
/// takes the columns that are left after that, if they are enough.
fn header(v: &View, width: usize) -> Line {
    let clock = format!(
        "{} / {}",
        fmt_dur(v.elapsed.as_secs_f64()),
        fmt_dur(v.planned.as_secs_f64())
    );
    let (what, frac) = match v.phase {
        Phase::Control { done, passes } => (
            format!("   control   pass {} / {passes}", (done + 1).min(passes)),
            Some(f64::from(done) / f64::from(passes.max(1))),
        ),
        Phase::WarmUp { connections } => (
            format!("   warm-up   {} connections", fmt_num(connections as u64)),
            None,
        ),
        Phase::Ramp => (
            format!("   ramp   {clock}"),
            Some(progress(v.elapsed, v.planned)),
        ),
        Phase::Replay => (
            format!("   replay   {clock}"),
            Some(progress(v.elapsed, v.planned)),
        ),
        Phase::Drain => (
            format!(
                "   drain   {clock}   {} answers to come",
                fmt_num(v.inflight)
            ),
            None,
        ),
    };
    let percent = frac.map_or_else(String::new, |f| format!("   {:>3.0}%", (f * 100.0).floor()));
    let room = width.saturating_sub("reflood ".len() + what.chars().count() + percent.len());
    let line = Line::default()
        .add(
            Ink::Bold,
            format!("reflood {}", clip(&printable(&v.label), room)),
        )
        .add(Ink::Plain, what);
    let Some(frac) = frac else {
        return line;
    };
    let cells = width
        .saturating_sub(line.len() + 3 + percent.len())
        .min(BAR);
    let line = if cells < MIN_BAR {
        line
    } else {
        let (done, rest) = bar(frac, cells);
        line.add(Ink::Plain, "   ")
            .add(Ink::Bar, done)
            .add(Ink::Dim, rest)
    };
    line.add(Ink::Plain, percent)
}

fn sent_line(v: &View, column: usize) -> Line {
    let behind = v.due.saturating_sub(v.sent);
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let rate = v.rate.max(0.0).round() as u64;
    Line::default()
        .name("sent", column)
        .add(
            Ink::Plain,
            format!("{} / {}   ", fmt_num(v.sent), fmt_num(v.total)),
        )
        .add(
            if behind > 0 { Ink::Warn } else { Ink::Plain },
            format!("behind {}", fmt_num(behind)),
        )
        .part(1)
        .add(Ink::Plain, format!("   {} req/s", fmt_num(rate)))
        .part(0)
        .add(Ink::Plain, format!("   in flight {}", fmt_num(v.inflight)))
}

fn status_line(v: &View, column: usize) -> Line {
    let [ok, moved, client, server] = v.classes.map(fmt_num);
    let bad = |n: u64| if n > 0 { Ink::Bad } else { Ink::Plain };
    Line::default()
        .name("status", column)
        .add(Ink::Plain, format!("2xx {ok}"))
        .part(2)
        .add(Ink::Plain, format!("   3xx {moved}"))
        .part(1)
        .add(Ink::Plain, format!("   4xx {client}"))
        .part(0)
        .add(Ink::Plain, "   ")
        .add(bad(v.classes[3]), format!("5xx {server}"))
        .add(Ink::Plain, "   ")
        .add(bad(v.errors), format!("errors {}", fmt_num(v.errors)))
}

fn latency_line(v: &View, column: usize) -> Line {
    let [p50, p99, max] = v.latency.map(ms);
    Line::default().name("latency", column).add(
        Ink::Plain,
        format!("p50 {p50} ms   p99 {p99} ms   max {max} ms"),
    )
}

fn metric_line(m: &MetricLine, column: usize) -> Line {
    let [p50, p99] = m.p50_p99.map(|v| match v {
        None => "-".to_string(),
        Some(x) if m.unit.is_empty() => format!("{x:.1}"),
        Some(x) => format!("{x:.1} {}", printable(&m.unit)),
    });
    Line::default()
        .name(&m.name, column)
        .part(1)
        .add(Ink::Plain, format!("p50 {p50}   "))
        .part(0)
        .add(Ink::Plain, format!("p99 {p99}"))
}

fn median(values: &[Option<f64>]) -> Option<f64> {
    let mut seen: Vec<f64> = values.iter().flatten().copied().collect();
    seen.sort_by(f64::total_cmp);
    let n = seen.len();
    (n > 0).then(|| f64::midpoint(seen[(n - 1) / 2], seen[n / 2]))
}

/// One cell per slice, from 0 to 3 times the median; `█` above that.
fn curve(column: usize, values: &[Option<f64>], fmt: impl Fn(Option<f64>) -> String) -> Line {
    let peak = values.iter().flatten().copied().reduce(f64::max);
    let mid = median(values).unwrap_or(0.0);
    let top = if mid > 0.0 {
        3.0 * mid
    } else {
        peak.unwrap_or(0.0)
    };
    let mut runs: Vec<(Ink, String)> = Vec::new();
    for v in values {
        let (ink, glyph) = match *v {
            None => (Ink::Plain, ' '),
            Some(v) if v > top => (Ink::Bad, '\u{2588}'),
            Some(v) => {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let level = if top > 0.0 {
                    (v / top * 7.0) as usize
                } else {
                    0
                };
                let ink = if v > 1.5 * mid { Ink::Warn } else { Ink::Dim };
                (ink, BLOCKS[level.min(6)])
            }
        };
        match runs.last_mut() {
            Some((last, run)) if *last == ink => run.push(glyph),
            _ => runs.push((ink, glyph.to_string())),
        }
    }
    let mut line = Line::default().add(Ink::Plain, " ".repeat(column));
    for (ink, run) in runs {
        line = line.add(ink, run);
    }
    let line = line.add(Ink::Plain, " ".repeat(SLICES.saturating_sub(values.len())));
    let line = match peak {
        Some(_) => line
            .part(1)
            .add(Ink::Plain, "   ")
            .add(Ink::Dim, "scale")
            .add(Ink::Plain, format!(" 0 - {}", fmt(Some(top)))),
        None => line,
    };
    line.part(0)
        .add(Ink::Plain, "   ")
        .add(Ink::Dim, "peak")
        .add(Ink::Plain, format!(" {}", fmt(peak)))
}

/// Broken rules come first, then the rules not decided, then the held ones.
/// A line too long drops whole rules from the end and ends with `+N`.
fn rules_line(v: &View, column: usize, width: usize) -> Line {
    let order = |held: Option<bool>| match held {
        Some(false) => 0,
        None => 1,
        Some(true) => 2,
    };
    let mut rules: Vec<&(String, Option<bool>)> = v.rules.iter().collect();
    rules.sort_by_key(|(_, held)| order(*held));
    let cells = |(name, held): &&(String, Option<bool>)| {
        name.chars().count() + if held.is_some() { 2 } else { 0 }
    };
    let more = |n: usize| (n < rules.len()).then(|| format!(" +{}", rules.len() - n));
    let fits = |n: usize| {
        let text: usize = rules[..n].iter().map(cells).sum();
        column + text + 3 * n.saturating_sub(1) + more(n).map_or(0, |m| m.len()) <= width
    };
    let kept = (0..=rules.len()).rev().find(|&n| fits(n)).unwrap_or(0);
    let mut line = Line::default().name("rules", column);
    for (i, (name, held)) in rules[..kept].iter().enumerate() {
        if i > 0 {
            line = line.add(Ink::Plain, "   ");
        }
        line = match held {
            Some(true) => line.add(Ink::Plain, format!("{name} ")).add(Ink::Good, "✔"),
            Some(false) => line.add(Ink::Plain, format!("{name} ")).add(Ink::Bad, "✘"),
            None => line.add(Ink::Dim, name.clone()),
        };
    }
    match more(kept) {
        Some(more) => line.add(Ink::Dim, more),
        None => line,
    }
}

/// The pass rules of `report::evaluate`, short, with the guard state. A
/// rule is broken only where the report would fail for the same numbers.
fn marks(rows: &[RuleRow], probes: &[ProbeRow], guard: &str) -> Vec<(String, Option<bool>)> {
    let decided = |r: &RuleRow| match r.verdict.as_str() {
        "PASS" => Some(true),
        "FAIL" => Some(false),
        _ => None,
    };
    let held = |rule: &str| rows.iter().find(|r| r.rule == rule).and_then(decided);
    let passed = probes.iter().filter(|r| r.verdict == "PASS").count();
    let probe = match (held("probe route latency"), held("probe errors")) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (latency, errors) => latency.and(errors),
    };
    let mut out = vec![(format!("probe {passed}/{}", probes.len()), probe)];
    if let Some(slow) = rows
        .iter()
        .find(|r| r.rule.starts_with("slow path ") && r.rule != "slow path (none)")
    {
        out.push(("slow path".to_string(), decided(slow)));
    }
    for (rule, name) in [
        ("replay 5xx", "replay 5xx"),
        ("replay errors", "replay errors"),
        ("scheduler send lag", "send lag"),
    ] {
        out.push((name.to_string(), held(rule)));
    }
    let word = guard.split('(').next().unwrap_or_default();
    match word {
        "off" => {}
        "PASS" => out.push(("guard".to_string(), Some(true))),
        "ABORTED" => out.push(("guard".to_string(), Some(false))),
        "baseline" => out.push(("guard waiting".to_string(), None)),
        _ => out.push((format!("guard {word}"), None)),
    }
    out
}

pub fn draw(v: &View, width: usize, color: bool) -> Vec<String> {
    #[allow(clippy::cast_precision_loss)]
    let peaks: Vec<Option<f64>> = v.peaks.iter().map(|&n| Some(n as f64)).collect();
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let count = |n: Option<f64>| fmt_num(n.unwrap_or(0.0).ceil() as u64);
    let column = v
        .metrics
        .iter()
        .map(|m| clip(&printable(&m.name), LABEL).chars().count() + 2)
        .fold(NAME, usize::max);
    [
        header(v, width),
        sent_line(v, column),
        curve(column, &peaks, count),
        status_line(v, column),
        latency_line(v, column),
        curve(column, &v.p99, |n| format!("{} ms", ms(n))),
    ]
    .into_iter()
    .chain(v.metrics.iter().map(|m| metric_line(m, column)))
    .chain((!v.rules.is_empty()).then(|| rules_line(v, column, width)))
    .map(|l| l.render(width, color))
    .collect()
}

struct Term<W: Write> {
    out: W,
    height: usize,
}

impl<W: Write> Term<W> {
    fn new(out: W) -> Self {
        Self { out, height: 0 }
    }

    /// Notes go above the panel and stay; no lines erase the panel.
    fn frame(&mut self, notes: &[String], lines: &[String]) {
        let mut buf = String::new();
        if self.height > 0 {
            let _ = write!(buf, "\r\x1b[{}A", self.height);
        }
        for line in notes.iter().chain(lines) {
            buf.push_str(line);
            buf.push_str("\x1b[K\n");
        }
        buf.push_str("\x1b[J");
        self.height = lines.len();
        let _ = self.out.write_all(buf.as_bytes());
        let _ = self.out.flush();
    }
}

#[cfg(unix)]
fn size() -> Option<(usize, usize)> {
    let mut size = libc::winsize {
        ws_row: 0,
        ws_col: 0,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCGWINSZ writes one `winsize` into the struct that this
    // function owns.
    let rc = unsafe { libc::ioctl(libc::STDERR_FILENO, libc::TIOCGWINSZ, &raw mut size) };
    (rc == 0 && size.ws_col > 0).then_some((usize::from(size.ws_col), usize::from(size.ws_row)))
}

#[cfg(not(unix))]
fn size() -> Option<(usize, usize)> {
    None
}

/// `None` keeps the view off; else the flag says whether it draws in color.
pub fn mode(no_live: bool) -> Option<bool> {
    decide(
        no_live,
        std::io::stderr().is_terminal(),
        std::env::var_os("TERM").as_deref(),
        size(),
        std::env::var_os("NO_COLOR").as_deref(),
    )
}

fn decide(
    no_live: bool,
    terminal: bool,
    term: Option<&OsStr>,
    size: Option<(usize, usize)>,
    no_color: Option<&OsStr>,
) -> Option<bool> {
    let (columns, rows) = size?;
    if no_live
        || !terminal
        || term.is_some_and(|t| t == "dumb")
        || columns < MIN_COLUMNS
        || rows < MIN_ROWS
    {
        return None;
    }
    Some(no_color.is_none_or(OsStr::is_empty))
}

pub struct Source {
    pub label: String,
    pub metrics: Arc<Metrics>,
    pub plan: Arc<Vec<Duration>>,
    pub ramp: Duration,
    pub stats: Arc<Mutex<LiveStats>>,
    pub shown: Vec<(String, String)>,
    pub rules: RuleConfig,
    pub routes: Vec<String>,
    pub samples: Arc<tokio::sync::Mutex<Vec<ProbeSample>>>,
    pub guard: Arc<tokio::sync::Mutex<String>>,
    pub corpus_5xx: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Stage {
    phase: Phase,
    start: Option<Instant>,
}

impl Source {
    fn read(&self, now: Instant, stage: Stage) -> View {
        let elapsed = stage
            .start
            .map_or(Duration::ZERO, |s| now.saturating_duration_since(s));
        let reached = stage
            .start
            .map_or(0, |_| slice_of(progress(elapsed, self.planned())) + 1);
        let probes = report::probe_rows(
            self.rules,
            &probe::summarise(&self.routes, &self.samples.blocking_lock()),
        );
        let (classes, latency, errors, values, mut p99, rows) = {
            let stats = lock(&self.stats);
            let slow = stats.slow_path();
            let input = RuleInput {
                slow: &slow,
                replay_5xx: stats.replay_5xx(),
                corpus_5xx: self.corpus_5xx,
                replay_errors: stats.replay_errors(),
                lag_p99_ms: stats.lag_p99(),
            };
            (
                stats.classes(),
                stats.latency(),
                stats.replay_errors(),
                stats.metrics(),
                stats.slice_p99(),
                report::evaluate(self.rules, &input, &probes).0,
            )
        };
        p99.truncate(reached);
        View {
            label: self.label.clone(),
            phase: match stage.phase {
                Phase::Replay if elapsed < self.ramp => Phase::Ramp,
                phase => phase,
            },
            elapsed,
            planned: self.planned(),
            sent: self.metrics.sent.load(Ordering::Relaxed),
            due: stage
                .start
                .map_or(0, |_| self.plan.partition_point(|d| *d <= elapsed) as u64),
            total: self.plan.len() as u64,
            rate: 0.0,
            inflight: self.metrics.inflight.load(Ordering::Relaxed),
            classes,
            errors,
            latency,
            metrics: self
                .shown
                .iter()
                .zip(values)
                .map(|((name, unit), p50_p99)| MetricLine {
                    name: name.clone(),
                    unit: unit.clone(),
                    p50_p99,
                })
                .collect(),
            p99,
            peaks: Vec::new(),
            rules: marks(&rows, &probes, &self.guard.blocking_lock()),
        }
    }

    fn planned(&self) -> Duration {
        self.plan.last().copied().unwrap_or_default()
    }

    /// The highest in-flight count since the last call.
    fn peak(&self) -> u64 {
        let now = self.metrics.inflight.load(Ordering::Relaxed);
        self.metrics.peak.swap(now, Ordering::Relaxed).max(now)
    }
}

struct Peaks {
    slices: [u64; SLICES],
    last: usize,
}

impl Peaks {
    /// A frame covers the slices from the one of the last frame to `slice`.
    fn push(&mut self, slice: usize, peak: u64) -> Vec<u64> {
        for n in &mut self.slices[self.last.min(slice)..=slice] {
            *n = (*n).max(peak);
        }
        self.last = slice;
        self.slices[..=slice].to_vec()
    }
}

#[derive(Default)]
struct Rate(VecDeque<(Instant, u64)>);

impl Rate {
    fn push(&mut self, at: Instant, sent: u64) -> f64 {
        self.0.push_back((at, sent));
        while self.0.len() > 5 {
            self.0.pop_front();
        }
        let (from, base) = self.0[0];
        let secs = at.saturating_duration_since(from).as_secs_f64();
        if secs > 0.0 {
            #[allow(clippy::cast_precision_loss)]
            let n = sent.saturating_sub(base) as f64;
            n / secs
        } else {
            0.0
        }
    }
}

enum Note {
    Err(String),
    Out(String),
}

type Queue = Arc<Mutex<Vec<Note>>>;

#[derive(Clone, Default)]
pub struct Notes(Option<Queue>);

impl Notes {
    pub fn warn(&self, line: String) {
        match &self.0 {
            Some(queue) => lock(queue).push(Note::Err(line)),
            None => eprintln!("{line}"),
        }
    }

    pub fn print(&self, line: String) {
        match &self.0 {
            Some(queue) => lock(queue).push(Note::Out(line)),
            None => println!("{line}"),
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A stdout note first erases the panel, as stdout may be the same terminal.
fn show(term: &mut Term<impl Write>, queue: &Queue, lines: &[String]) {
    let notes = std::mem::take(&mut *lock(queue));
    let mut above = Vec::new();
    for note in notes {
        match note {
            Note::Err(line) => above.push(line),
            Note::Out(line) => {
                term.frame(&std::mem::take(&mut above), &[]);
                let _ = writeln!(std::io::stdout(), "{line}");
            }
        }
    }
    term.frame(&above, lines);
}

/// The view thread. A drop stops it and erases the panel.
#[derive(Default)]
pub struct Live {
    notes: Notes,
    stage: Arc<Mutex<Stage>>,
    run: Option<(mpsc::Sender<()>, JoinHandle<()>)>,
}

impl Live {
    /// An off view, or one that cannot start its thread, prints notes at once.
    pub fn start(color: Option<bool>, phase: Phase, src: Source) -> Self {
        let Some(color) = color else {
            return Self::default();
        };
        let queue = Queue::default();
        let stage = Arc::new(Mutex::new(Stage { phase, start: None }));
        let (tx, rx) = mpsc::channel();
        let (notes, shared) = (Arc::clone(&queue), Arc::clone(&stage));
        let thread = std::thread::Builder::new()
            .name("live".into())
            .spawn(move || run(&src, color, &notes, &shared, &rx));
        match thread {
            Ok(handle) => Self {
                notes: Notes(Some(queue)),
                stage,
                run: Some((tx, handle)),
            },
            Err(_) => Self::default(),
        }
    }

    pub fn phase(&self, phase: Phase) {
        lock(&self.stage).phase = phase;
    }

    pub fn replay(&self, start: Instant) {
        *lock(&self.stage) = Stage {
            phase: Phase::Replay,
            start: Some(start),
        };
    }

    pub fn is_on(&self) -> bool {
        self.run.is_some()
    }

    pub fn notes(&self) -> Notes {
        self.notes.clone()
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        if let Some((tx, handle)) = self.run.take() {
            drop(tx);
            let _ = handle.join();
        }
    }
}

fn run(src: &Source, color: bool, queue: &Queue, stage: &Mutex<Stage>, stop: &mpsc::Receiver<()>) {
    let mut term = Term::new(std::io::stderr());
    let mut rate = Rate::default();
    let mut peaks = Peaks {
        slices: [0; SLICES],
        last: 0,
    };
    let mut last = (MIN_COLUMNS, MIN_ROWS);
    loop {
        let now = Instant::now();
        let at = *lock(stage);
        let mut view = src.read(now, at);
        view.rate = rate.push(now, view.sent);
        if let Some(slice) = view.p99.len().checked_sub(1) {
            view.peaks = peaks.push(slice, src.peak());
        }
        last = size().unwrap_or(last);
        let (columns, rows) = last;
        // The last column stays free, so a full line never wraps.
        let lines = draw(&view, columns - 1, color);
        // A panel as high as the terminal would scroll, so it waits for room.
        show(
            &mut term,
            queue,
            if lines.len() < rows { &lines } else { &[] },
        );
        if !matches!(stop.recv_timeout(FRAME), Err(RecvTimeoutError::Timeout)) {
            break;
        }
    }
    show(&mut term, queue, &[]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view() -> View {
        View {
            label: "before-fix".into(),
            phase: Phase::Replay,
            elapsed: Duration::from_secs(800),
            planned: Duration::from_secs(3600),
            sent: 15_204,
            due: 15_204,
            total: 72_000,
            rate: 211.4,
            inflight: 38,
            classes: [15_180, 0, 12, 3],
            errors: 9,
            latency: [Some(42.2), Some(310.0), Some(1_904.6)],
            metrics: vec![
                MetricLine {
                    name: "ttft".into(),
                    unit: "ms".into(),
                    p50_p99: [Some(180.26), Some(640.0)],
                },
                MetricLine {
                    name: "output_tokens".into(),
                    unit: String::new(),
                    p50_p99: [Some(57.0), None],
                },
            ],
            p99: [40, 40, 80, 80, 120, 80, 80, 200, 320, 240, 120, 80, 0, 40]
                .map(|v| (v > 0).then_some(f64::from(v)))
                .to_vec(),
            peaks: vec![2, 2, 2, 2, 4, 4, 4, 10, 16, 14, 6, 4, 2, 2],
            rules: vec![
                ("probe 13/13".into(), Some(true)),
                ("replay 5xx".into(), Some(true)),
                ("replay errors".into(), Some(false)),
                ("send lag".into(), Some(true)),
                ("guard waiting".into(), None),
            ],
        }
    }

    fn pad() -> String {
        " ".repeat(SLICES - 14)
    }

    #[test]
    fn a_frame_without_color_is_plain_text() {
        assert_eq!(
            draw(&view(), 100, false),
            [
                format!(
                    "reflood before-fix   replay   13m20s / 60m00s   {}╸{}    22%",
                    "━".repeat(8),
                    "─".repeat(31)
                ),
                "sent           15\u{202f}204 / 72\u{202f}000   behind 0   211 req/s   in flight 38"
                    .to_string(),
                format!("{}▂▂▂▂▃▃▃▆██▄▃▂▂{}   scale 0 - 12   peak 16", " ".repeat(15), pad()),
                "status         2xx 15\u{202f}180   3xx 0   4xx 12   5xx 3   errors 9".to_string(),
                "latency        p50 42 ms   p99 310 ms   max 1905 ms".to_string(),
                format!(
                    "{}▂▂▃▃▄▃▃▆█▇▄▃ ▂{}   scale 0 - 240 ms   peak 320 ms",
                    " ".repeat(15),
                    pad()
                ),
                "ttft           p50 180.3 ms   p99 640.0 ms".to_string(),
                "output_tokens  p50 57.0   p99 -".to_string(),
                "rules          replay errors ✘   guard waiting   probe 13/13 ✔   replay 5xx ✔   send lag ✔"
                    .to_string(),
            ]
        );
    }

    #[test]
    fn at_80_columns_the_status_line_drops_3xx_then_4xx() {
        let v = View {
            classes: [1_234_567, 12_345, 123_456, 12_345],
            errors: 123_456,
            ..view()
        };
        assert_eq!(
            draw(&v, 79, false)[3],
            "status         2xx 1\u{202f}234\u{202f}567   4xx 123\u{202f}456   \
             5xx 12\u{202f}345   errors 123\u{202f}456"
        );
        assert!(
            draw(&v, 60, false)[3].starts_with("status         2xx 1\u{202f}234\u{202f}567   5xx")
        );
    }

    #[test]
    fn every_row_starts_its_values_in_the_column_of_the_longest_label() {
        let lines = draw(&view(), 100, false);
        let starts = |l: &String| l.chars().nth(14) == Some(' ') && l.chars().nth(15) != Some(' ');
        assert!(lines[1..].iter().all(starts), "{lines:#?}");
        let v = View {
            metrics: vec![MetricLine {
                name: "a_metric_of_20_chars".into(),
                unit: String::new(),
                p50_p99: [None, None],
            }],
            ..view()
        };
        assert_eq!(draw(&v, 100, false)[6], "a_metric_of_20_…  p50 -   p99 -");
    }

    #[test]
    fn at_80_columns_a_curve_drops_its_scale_and_keeps_its_peak() {
        let v = View {
            metrics: vec![MetricLine {
                name: "a_metric_of_20_chars".into(),
                unit: String::new(),
                p50_p99: [None, None],
            }],
            p99: vec![Some(1_234_567.0); SLICES],
            peaks: vec![12_345_678; SLICES],
            ..view()
        };
        let lines = draw(&v, 79, false);
        let blocks = "▃".repeat(SLICES);
        assert_eq!(
            lines[2],
            format!("{}{blocks}   peak 12\u{202f}345\u{202f}678", " ".repeat(18))
        );
        assert_eq!(
            lines[5],
            format!("{}{blocks}   peak 1234567 ms", " ".repeat(18))
        );
        assert_eq!(lines[5].chars().count(), 79);
    }

    fn row(values: &[f64], color: bool) -> String {
        let values: Vec<Option<f64>> = values.iter().map(|&v| Some(v)).collect();
        curve(11, &values, |n| format!("{} ms", ms(n))).render(100, color)
    }

    #[test]
    fn a_steady_curve_sits_low_and_dim() {
        let pad = " ".repeat(SLICES - 4);
        assert_eq!(
            row(&[10.0; 4], false),
            format!("           ▃▃▃▃{pad}   scale 0 - 30 ms   peak 10 ms")
        );
        assert_eq!(
            row(&[10.0; 4], true),
            format!(
                "           \x1b[2m▃▃▃▃\x1b[0m{pad}   \x1b[2mscale\x1b[0m 0 - 30 ms   \
                 \x1b[2mpeak\x1b[0m 10 ms"
            )
        );
        let pad = " ".repeat(SLICES - 1);
        assert_eq!(
            row(&[7.0], false),
            format!("           ▃{pad}   scale 0 - 21 ms   peak 7 ms"),
            "one value"
        );
    }

    #[test]
    fn a_stall_turns_yellow_then_red_above_the_scale() {
        let stall = [10.0, 10.0, 10.0, 16.0, 40.0, 10.0];
        let pad = " ".repeat(SLICES - 6);
        assert_eq!(
            row(&stall, false),
            format!("           ▃▃▃▄█▃{pad}   scale 0 - 30 ms   peak 40 ms")
        );
        assert_eq!(
            row(&stall, true),
            format!(
                "           \x1b[2m▃▃▃\x1b[0m\x1b[33m▄\x1b[0m\x1b[31m█\x1b[0m\x1b[2m▃\x1b[0m{pad}   \
                 \x1b[2mscale\x1b[0m 0 - 30 ms   \x1b[2mpeak\x1b[0m 40 ms"
            )
        );
    }

    #[test]
    fn a_median_of_zero_scales_to_the_peak() {
        let pad = " ".repeat(SLICES - 4);
        assert_eq!(
            row(&[0.0, 0.0, 0.0, 5.0], false),
            format!("           ▁▁▁▇{pad}   scale 0 - 5 ms   peak 5 ms")
        );
        assert_eq!(
            row(&[0.0, 0.0, 0.0, 5.0], true),
            format!(
                "           \x1b[2m▁▁▁\x1b[0m\x1b[33m▇\x1b[0m{pad}   \x1b[2mscale\x1b[0m 0 - 5 ms   \
                 \x1b[2mpeak\x1b[0m 5 ms"
            )
        );
        let v = View {
            peaks: vec![0, 1],
            ..view()
        };
        assert!(draw(&v, 100, false)[2].ends_with("   scale 0 - 2   peak 1"));
        assert_eq!(median(&[Some(1.0), None, Some(4.0)]), Some(2.5));
        assert_eq!(median(&[None]), None);
        let empty = curve(11, &[None], |n| format!("{} ms", ms(n)));
        assert_eq!(
            empty.render(100, false),
            format!("{}   peak - ms", " ".repeat(11 + SLICES))
        );
    }

    #[test]
    fn a_frame_with_color_wraps_each_styled_part() {
        let lines = draw(&view(), 100, true);
        assert_eq!(
            lines[0],
            format!(
                "\x1b[1mreflood before-fix\x1b[0m   replay   13m20s / 60m00s   \
                 \x1b[36m{}╸\x1b[0m\x1b[2m{}\x1b[0m    22%",
                "━".repeat(8),
                "─".repeat(31)
            )
        );
        assert_eq!(
            lines[1],
            "\x1b[2msent           \x1b[0m15\u{202f}204 / 72\u{202f}000   behind 0   211 req/s   in flight 38"
        );
        assert_eq!(
            lines[3],
            "\x1b[2mstatus         \x1b[0m2xx 15\u{202f}180   3xx 0   4xx 12   \
             \x1b[31m5xx 3\x1b[0m   \x1b[31merrors 9\x1b[0m"
        );
        assert_eq!(
            lines[6],
            "\x1b[2mttft           \x1b[0mp50 180.3 ms   p99 640.0 ms"
        );
        assert_eq!(
            lines[5],
            format!(
                "{}\x1b[2m▂▂▃▃▄▃▃\x1b[0m\x1b[33m▆\x1b[0m\x1b[31m█\x1b[0m\x1b[33m▇\x1b[0m\
                 \x1b[2m▄▃\x1b[0m \x1b[2m▂\x1b[0m{}   \x1b[2mscale\x1b[0m 0 - 240 ms   \
                 \x1b[2mpeak\x1b[0m 320 ms",
                " ".repeat(15),
                pad()
            )
        );
        assert_eq!(
            lines[8],
            "\x1b[2mrules          \x1b[0mreplay errors \x1b[31m✘\x1b[0m   \x1b[2mguard waiting\x1b[0m   \
             probe 13/13 \x1b[32m✔\x1b[0m   replay 5xx \x1b[32m✔\x1b[0m   send lag \x1b[32m✔\x1b[0m"
        );
    }

    #[test]
    fn a_narrow_width_cuts_each_line_and_keeps_the_codes_closed() {
        assert_eq!(
            draw(&view(), 24, false)[..2],
            [
                "reflood before-f…   repl",
                "sent           15\u{202f}204 / "
            ]
        );
        assert_eq!(draw(&view(), 24, false)[7], "output_tokens  p99 -");
        assert_eq!(
            draw(&view(), 9, true)[..2],
            ["\x1b[1mreflood b\x1b[0m", "\x1b[2msent     \x1b[0m"]
        );
        assert_eq!(draw(&view(), 0, true), ["", "", "", "", "", "", "", "", ""]);
        assert_eq!(draw(&view(), 20, false)[2], "               ▂▂▂▂▃");
    }

    #[test]
    fn an_empty_run_draws_zeros() {
        let v = View {
            label: "x".into(),
            ..View::default()
        };
        assert_eq!(
            draw(&v, 100, false),
            [
                format!(
                    "reflood x   replay   0m00s / 0m00s   {}   100%",
                    "━".repeat(40)
                ),
                "sent       0 / 0   behind 0   0 req/s   in flight 0".to_string(),
                format!("{}   peak 0", " ".repeat(11 + SLICES)),
                "status     2xx 0   3xx 0   4xx 0   5xx 0   errors 0".to_string(),
                "latency    p50 - ms   p99 - ms   max - ms".to_string(),
                format!("{}   peak - ms", " ".repeat(11 + SLICES)),
            ]
        );
    }

    #[test]
    fn a_stalled_run_shows_the_sends_behind_the_plan() {
        let v = View {
            sent: 1_000,
            due: 2_500,
            rate: 0.0,
            inflight: 1_000,
            ..view()
        };
        let lines = draw(&v, 100, true);
        assert_eq!(
            lines[1],
            "\x1b[2msent           \x1b[0m1\u{202f}000 / 72\u{202f}000   \
             \x1b[33mbehind 1\u{202f}500\x1b[0m   0 req/s   in flight 1\u{202f}000"
        );
    }

    #[test]
    fn the_header_follows_the_phase() {
        let head = |phase| draw(&View { phase, ..view() }, 100, false).remove(0);
        assert_eq!(
            head(Phase::Control {
                done: 7,
                passes: 30
            }),
            format!(
                "reflood before-fix   control   pass 8 / 30   {}{}    23%",
                "━".repeat(9),
                "─".repeat(31)
            )
        );
        assert_eq!(
            head(Phase::Control { done: 2, passes: 2 }),
            format!(
                "reflood before-fix   control   pass 2 / 2   {}   100%",
                "━".repeat(40)
            )
        );
        assert_eq!(
            head(Phase::WarmUp { connections: 1_200 }),
            "reflood before-fix   warm-up   1\u{202f}200 connections"
        );
        assert_eq!(
            head(Phase::Drain),
            "reflood before-fix   drain   13m20s / 60m00s   38 answers to come"
        );
        assert!(head(Phase::Ramp).starts_with("reflood before-fix   ramp   13m20s / 60m00s   ━"));
        let v = View {
            label: "l".repeat(60),
            inflight: 12_345,
            ..view()
        };
        let head = |phase| draw(&View { phase, ..v.clone() }, 79, false).remove(0);
        assert_eq!(
            head(Phase::Drain),
            format!(
                "reflood {}…   drain   13m20s / 60m00s   12\u{202f}345 answers to come",
                "l".repeat(19)
            )
        );
        let warm = head(Phase::WarmUp {
            connections: 12_345,
        });
        assert!(
            warm.ends_with("…   warm-up   12\u{202f}345 connections"),
            "{warm}"
        );
        assert_eq!(warm.chars().count(), 79);
    }

    #[test]
    fn a_stdout_note_erases_the_panel_and_a_stderr_note_goes_above_it() {
        let mut term = Term::new(Vec::new());
        term.frame(&[], &["p".into()]);
        let queue = Queue::default();
        let notes = Notes(Some(Arc::clone(&queue)));
        notes.warn("a".into());
        notes.print("b".into());
        notes.warn("c".into());
        show(&mut term, &queue, &["x".into()]);
        assert_eq!(
            String::from_utf8(term.out).unwrap(),
            "p\x1b[K\n\x1b[J\
             \r\x1b[1Aa\x1b[K\n\x1b[J\
             c\x1b[K\nx\x1b[K\n\x1b[J"
        );
        assert!(lock(&queue).is_empty());
    }

    #[test]
    fn at_80_columns_the_rules_drop_whole_rules_from_the_end() {
        let v = View {
            rules: vec![
                ("probe 13/13".into(), Some(true)),
                ("slow path".into(), Some(true)),
                ("replay 5xx".into(), Some(true)),
                ("replay errors".into(), Some(false)),
                ("send lag".into(), Some(true)),
                ("guard low".into(), None),
            ],
            ..view()
        };
        assert_eq!(
            draw(&v, 79, false).pop().unwrap(),
            "rules          replay errors ✘   guard low   probe 13/13 ✔   slow path ✔ +2"
        );
        let broken = [
            "probe 13/13",
            "slow path",
            "replay 5xx",
            "replay errors",
            "send lag",
            "guard",
        ];
        let v = View {
            rules: broken.map(|r| (r.to_string(), Some(false))).to_vec(),
            ..v
        };
        let line = draw(&v, 79, false).pop().unwrap();
        assert_eq!(
            line,
            "rules          probe 13/13 ✘   slow path ✘   replay 5xx ✘   replay errors ✘ +2"
        );
        assert!(line.chars().count() <= 79);
    }

    #[test]
    fn the_rules_come_from_the_verdict_code_and_the_guard_state() {
        let probe = |verdict: &str| ProbeRow {
            route: "/".into(),
            control_median_ms: Some(10.0),
            replay_p99_ms: Some(12.0),
            ratio: Some(1.2),
            replay_samples: 9,
            errors: 0,
            verdict: verdict.into(),
        };
        let probes = [probe("PASS"), probe("WARN")];
        let slow = |prefix: Option<&str>| report::SlowPath {
            prefix: prefix.map(String::from),
            n: 3,
            p50_ms: Some(10.0),
            max_ms: Some(20_000.0),
            note: String::new(),
        };
        let rows = |slow: &report::SlowPath| {
            let input = RuleInput {
                slow,
                replay_5xx: 2,
                corpus_5xx: 1,
                replay_errors: 0,
                lag_p99_ms: Some(3.0),
            };
            report::evaluate(RuleConfig::default(), &input, &probes).0
        };
        let mark = |name: &str, held| (name.to_string(), held);
        assert_eq!(
            marks(&rows(&slow(Some("/s"))), &probes, "PASS(12/window)"),
            [
                mark("probe 1/2", Some(true)),
                mark("slow path", Some(false)),
                mark("replay 5xx", Some(false)),
                mark("replay errors", Some(true)),
                mark("send lag", Some(true)),
                mark("guard", Some(true)),
            ]
        );
        let unslowed = rows(&slow(None));
        let off = marks(&unslowed, &probes, "off");
        assert_eq!(off.len(), 4, "no slow path and no guard: {off:?}");
        let guard = |state: &str| marks(&unslowed, &probes, state).pop();
        assert_eq!(guard("low(3/window)"), Some(mark("guard low", None)));
        assert_eq!(guard("ABORTED(x)"), Some(mark("guard", Some(false))));
        assert_eq!(guard("baseline"), Some(mark("guard waiting", None)));
        assert_eq!(guard("waiting"), Some(mark("guard waiting", None)));
        assert_eq!(guard("skipped(x)"), Some(mark("guard skipped", None)));
    }

    #[test]
    fn a_curve_fills_in_step_with_the_bar() {
        assert_eq!(slice_of(0.0), 0);
        assert_eq!(slice_of(0.5), SLICES / 2);
        assert_eq!(slice_of(1.0), SLICES - 1);
        assert_eq!(slice_of(-1.0), 0);
        let mut peaks = Peaks {
            slices: [0; SLICES],
            last: 0,
        };
        assert_eq!(peaks.push(0, 5), [5]);
        assert_eq!(
            peaks.push(3, 2),
            [5, 2, 2, 2],
            "a slow frame fills the slices it spans"
        );
        assert_eq!(peaks.push(3, 7), [5, 2, 2, 7]);
        assert_eq!(peaks.push(4, 1), [5, 2, 2, 7, 1]);
    }

    #[test]
    fn at_80_columns_the_rate_goes_first_and_no_number_is_cut() {
        let v = View {
            sent: 1_234_567,
            due: 2_000_000,
            total: 7_200_000,
            rate: 12_345.0,
            inflight: 12_345,
            ..view()
        };
        assert_eq!(
            draw(&v, 79, false)[1],
            "sent           1\u{202f}234\u{202f}567 / 7\u{202f}200\u{202f}000   \
             behind 765\u{202f}433   in flight 12\u{202f}345"
        );
    }

    #[test]
    fn the_view_moves_with_the_clock_and_the_counters_when_no_answer_comes() {
        let plan: Arc<Vec<_>> =
            Arc::new((0..100).map(|i| Duration::from_millis(100 * i)).collect());
        let metrics = Arc::new(Metrics::default());
        metrics.sent.store(5, Ordering::Relaxed);
        metrics.inflight.store(5, Ordering::Relaxed);
        let start = Instant::now();
        let src = Source {
            label: "stall".into(),
            metrics,
            plan: Arc::clone(&plan),
            ramp: Duration::from_secs(3),
            stats: Arc::new(Mutex::new(LiveStats::new(&[], plan, None))),
            shown: Vec::new(),
            rules: RuleConfig::default(),
            routes: Vec::new(),
            samples: Arc::default(),
            guard: Arc::new(tokio::sync::Mutex::new("off".into())),
            corpus_5xx: 0,
        };
        let secs = Duration::from_secs;
        let stage = Stage {
            phase: Phase::Replay,
            start: Some(start),
        };
        let a = src.read(start + secs(2), stage);
        let b = src.read(start + secs(4), stage);
        assert_eq!((a.phase, b.phase), (Phase::Ramp, Phase::Replay));
        assert!(draw(&a, 100, false)[0].starts_with("reflood stall   ramp   0m02s / "));
        assert_eq!((a.elapsed, a.due, a.sent, a.inflight), (secs(2), 21, 5, 5));
        assert_eq!((b.elapsed, b.due, b.sent, b.inflight), (secs(4), 41, 5, 5));
        assert!(draw(&b, 100, false)[1].contains("behind 36   0 req/s   in flight 5"));
        assert_eq!((b.classes, b.latency), ([0; 4], [None; 3]));
    }

    #[test]
    fn the_bar_fills_by_half_cells_and_stops_at_full() {
        let cells = |f: f64| {
            let (done, rest) = bar(f, 40);
            (
                done.chars().count(),
                rest.chars().count(),
                done.ends_with('╸'),
            )
        };
        assert_eq!(cells(0.0), (0, 40, false));
        assert_eq!(cells(0.5 / 40.0), (1, 39, true));
        assert_eq!(cells(1.0 / 40.0), (1, 39, false));
        assert_eq!(cells(1.0), (40, 0, false));
        assert!((progress(Duration::from_secs(90), Duration::from_secs(60)) - 1.0).abs() < 1e-12);
    }

    #[test]
    fn at_80_columns_the_bar_shrinks_and_the_percent_stays() {
        let v = View {
            label: "a-label-of-20-chars!".into(),
            ..view()
        };
        assert_eq!(
            draw(&v, 79, false)[0],
            format!(
                "reflood a-label-of-20-chars!   replay   13m20s / 60m00s   {}{}    22%",
                "━".repeat(3),
                "─".repeat(11)
            )
        );
        let v = View {
            label: "x".repeat(30),
            ..view()
        };
        assert!(draw(&v, 79, false)[0].ends_with("60m00s    22%"), "no bar");
    }

    #[test]
    fn at_80_columns_a_long_label_is_cut_and_the_clock_and_percent_stay() {
        let v = View {
            label: "l".repeat(60),
            ..view()
        };
        assert_eq!(
            draw(&v, 79, false)[0],
            format!(
                "reflood {}…   replay   13m20s / 60m00s    22%",
                "l".repeat(36)
            )
        );
        let v = View {
            elapsed: Duration::from_secs(6_100),
            planned: Duration::from_secs(7_300),
            ..v
        };
        let clock = format!("{} / {}", fmt_dur(6_100.0), fmt_dur(7_300.0));
        let line = draw(&v, 79, false).remove(0);
        assert!(
            line.ends_with(&format!("replay   {clock}    83%")),
            "{line}"
        );
        assert_eq!(line.chars().count(), 79);
        assert_eq!(clip("abcdefghijk", 3), "abcdefgh…", "8 chars stay");
    }

    #[test]
    fn a_label_and_a_metric_show_only_printable_ascii() {
        let v = View {
            label: "負荷\ttest".into(),
            metrics: vec![MetricLine {
                name: "時間".into(),
                unit: "µs".into(),
                p50_p99: [Some(1.0), None],
            }],
            ..view()
        };
        let lines = draw(&v, 100, false);
        assert!(lines[0].starts_with("reflood ???test   replay"));
        assert_eq!(lines[6], "??         p50 1.0 ?s   p99 -");
    }

    #[test]
    fn the_view_needs_a_wide_and_high_terminal_and_no_flag() {
        let fit = Some((80, 11));
        let with = |term: &str, size, no_color: Option<&str>| {
            decide(
                false,
                true,
                Some(OsStr::new(term)),
                size,
                no_color.map(OsStr::new),
            )
        };
        assert_eq!(with("xterm", fit, None), Some(true));
        assert_eq!(with("dumb", fit, None), None);
        assert_eq!(with("xterm", Some((79, 40)), None), None);
        assert_eq!(with("xterm", Some((200, 10)), None), None);
        assert_eq!(with("xterm", None, None), None);
        assert_eq!(with("xterm", fit, Some("1")), Some(false), "NO_COLOR");
        assert_eq!(
            with("xterm", fit, Some("")),
            Some(true),
            "an empty NO_COLOR"
        );
        assert_eq!(decide(true, true, None, fit, None), None, "--no-live");
        assert_eq!(decide(false, false, None, fit, None), None, "a pipe");
        assert_eq!(decide(false, true, None, fit, None), Some(true), "no TERM");
    }

    #[test]
    fn a_frame_goes_up_over_the_last_one_in_one_write() {
        let mut term = Term::new(Vec::new());
        term.frame(&[], &["a".into(), "b".into()]);
        term.frame(&["note".into()], &["c".into()]);
        term.frame(&[], &[]);
        assert_eq!(
            String::from_utf8(term.out).unwrap(),
            "a\x1b[K\nb\x1b[K\n\x1b[J\
             \r\x1b[2Anote\x1b[K\nc\x1b[K\n\x1b[J\
             \r\x1b[1A\x1b[J"
        );
    }

    #[test]
    fn the_rate_spans_the_last_second_of_frames() {
        let t = Instant::now();
        let mut rate = Rate::default();
        assert!(rate.push(t, 0).abs() < 1e-9);
        for i in 1..=8u32 {
            let got = rate.push(t + FRAME * i, u64::from(i) * 50);
            assert!((got - 200.0).abs() < 1e-6, "frame {i}: {got}");
        }
        let stalled = rate.push(t + FRAME * 9, 400);
        assert!((stalled - 150.0).abs() < 1e-6, "{stalled}");
    }

    #[test]
    fn an_off_view_has_no_thread_and_no_queue() {
        let live = Live::default();
        assert!(!live.is_on());
        assert!(live.notes().0.is_none());
    }
}
