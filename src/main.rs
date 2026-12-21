mod addr;
mod collect;
mod compare;
mod convert;
mod corpus;
mod generate;
mod guard;
mod hist;
mod live;
mod metrics;
mod ports;
mod probe;
mod report;
mod schedule;
mod setup;
mod stream;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, Parser, Subcommand};
use ipnet::Ipv4Net;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::time::Instant;

use reqwest::header::HeaderValue;

use collect::RunStats;
use corpus::{Record, WindowSpec};
use metrics::MetricSet;
use report::{
    CsvWriter, GuardRow, LimitDir, Manifest, MetricLimit, Report, RuleConfig, RuleInput, Summary,
    Verdict, metric_rule_rows,
};
use stream::{StreamDefs, StreamTracker};

const EXIT_USAGE: u8 = 2;

#[derive(Debug, Parser)]
#[command(name = "reflood", version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Replay a corpus against a target and write a report.
    Run(Box<RunArgs>),
    /// Print the busiest hour of a corpus and its client count.
    Peak(PeakArgs),
    /// Write a synthetic corpus at a set request rate.
    Gen(GenArgs),
    /// Turn an access log into a corpus.
    #[command(subcommand)]
    Convert(ConvertCmd),
    /// Print or check metric files.
    #[command(subcommand)]
    Metrics(MetricsCmd),
    /// Compare the metrics of two runs.
    Compare(CompareArgs),
}

#[derive(Debug, Subcommand)]
enum MetricsCmd {
    /// Print a built-in metric mode, the start of your own file.
    Show(MetricsShowArgs),
    /// Parse, merge and validate metric files and modes.
    Check(MetricsCheckArgs),
}

#[derive(Debug, Subcommand)]
enum ConvertCmd {
    /// Read Caddy's JSON access log.
    Caddy(CaddyArgs),
}

#[derive(Debug, Args)]
struct PeakArgs {
    /// Corpus file, `.jsonl` or `.jsonl.zst`.
    #[arg(long)]
    corpus: PathBuf,
}

#[derive(Debug, Args)]
struct GenArgs {
    /// Template file: one request template per line, JSONL.
    #[arg(long)]
    template: PathBuf,
    /// Requests per second.
    #[arg(long)]
    rate: f64,
    /// How long the generated file runs, in seconds.
    #[arg(long)]
    duration: f64,
    /// Corpus file to write; `.zst` is written compressed.
    #[arg(long)]
    out: PathBuf,
    /// How the arrivals are spaced: `uniform` or `poisson`.
    #[arg(long, default_value = "uniform")]
    arrival: String,
    /// Seed of every draw: the same seed writes the same bytes.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Count of distinct clients, `c-1` to `c-<N>` in turn.
    #[arg(long, default_value_t = 1)]
    clients: u64,
    /// Unix time of offset 0, seconds.
    #[arg(long, default_value_t = 1767225600.0)]
    start_ts: f64,
}

#[derive(Debug, Args)]
struct MetricsShowArgs {
    /// Mode name: `http`, `llm-openai` or `llm-anthropic`.
    mode: String,
}

#[derive(Debug, Args)]
struct MetricsCheckArgs {
    /// Metric file paths or mode names, merged into one set.
    #[arg(required = true, value_name = "FILE_OR_MODE")]
    inputs: Vec<String>,
}

#[derive(Debug, Args)]
struct CompareArgs {
    /// Run A: a `report.json` or a run directory. The baseline.
    a: PathBuf,
    /// Run B: a `report.json` or a run directory. The one the difference
    /// measures.
    b: PathBuf,
    /// A limit on B − A: `METRIC:STAT=VALUE`, in the metric's unit.
    /// Repeatable. Every broken limit prints and exits 1.
    #[arg(long = "max-added", value_name = "METRIC:STAT=VALUE")]
    max_added: Vec<String>,
    /// Print one JSON document instead of the Markdown table.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct CaddyArgs {
    /// Caddy JSON access log, one object per line.
    access_log: PathBuf,
    /// Corpus file to write.
    #[arg(long)]
    out: PathBuf,
    /// Name an address: `--name 203.0.113.9=gptbot-1` writes the label in place of the address.
    #[arg(long = "name", value_name = "IP=LABEL")]
    names: Vec<String>,
    /// Extra classification rule, tried before the built-in ones.
    #[arg(long = "ua-class", value_name = "CLASS=SUBSTRING")]
    ua_class: Vec<String>,
}

#[derive(Debug, Args)]
struct RunArgs {
    /// Corpus file, `.jsonl` or `.jsonl.zst`.
    #[arg(long)]
    corpus: PathBuf,
    /// Target base URL, for example `http://127.0.0.1:8080`.
    #[arg(long)]
    base: String,
    /// Which slice to replay: `full` or `peak-hour`.
    #[arg(long, default_value = "full", conflicts_with_all = ["from", "to"])]
    window: String,
    /// Start of an explicit window, RFC 3339 with a UTC offset.
    #[arg(long)]
    from: Option<String>,
    /// End of an explicit window, RFC 3339 with a UTC offset, exclusive.
    #[arg(long)]
    to: Option<String>,
    /// Replay speed. 1.0 is the original speed.
    #[arg(long, default_value_t = 1.0)]
    speed: f64,
    /// Seconds of send ramp: the send rate rises linearly from 0 to the full
    /// rate in the first N seconds. The statistics, except the send lag, leave it out.
    #[arg(long, default_value_t = 0.0, value_name = "N")]
    ramp_secs: f64,
    /// Name of this run. Goes in the report and in a header of every replayed request.
    #[arg(long)]
    label: String,
    /// Output directory. Defaults to `./reflood-out/<label>`.
    #[arg(long)]
    out: Option<PathBuf>,
    /// Probe passes to run before the replay starts.
    #[arg(long, default_value_t = 30)]
    control_passes: u32,
    /// Seconds between probe passes.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    probe_every_secs: u64,
    /// Route list for the probe. One route per line, first column.
    #[arg(long)]
    probe_routes: Option<PathBuf>,
    /// Per-request timeout for probe requests.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    probe_timeout_secs: u64,
    /// A `/metrics` endpoint the guard reads. Repeatable.
    #[arg(long = "guard-url", value_name = "URL")]
    guard_urls: Vec<String>,
    /// A counter the guard reads on every guard URL. Repeatable.
    #[arg(long = "guard-metric", value_name = "NAME")]
    guard_metrics: Vec<String>,
    /// Floor: the counter increase expected in one guard window.
    #[arg(long)]
    guard_min_per_window: Option<f64>,
    /// Turn the guard off even when guard URLs are given.
    #[arg(long)]
    no_guard: bool,
    /// Guard window length in seconds.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    guard_window_secs: u64,
    /// Per-request timeout for replayed requests.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
    request_timeout_secs: u64,
    /// Idle connections that each replay client keeps per host. Raise it for
    /// a high rate, so that connections are reused. 0 is refused.
    #[arg(long, default_value_t = NonZeroUsize::MIN)]
    pool_max_idle_per_host: NonZeroUsize,
    /// Connections to open in each replay client pool before the replay, with
    /// N `HEAD` requests to `--base`. At most `--pool-max-idle-per-host`.
    #[arg(long, default_value_t = 0, value_name = "N")]
    warm_connections: usize,
    /// Do not write `requests.csv`, and remove the one of an earlier run. The report does
    /// not change.
    #[arg(long)]
    no_requests_csv: bool,
    /// At most N requests in flight, over all the clients of the run. A due
    /// request waits for a free slot. The default is no cap: the open loop.
    #[arg(long, value_name = "N")]
    max_in_flight: Option<NonZeroUsize>,
    /// Range to take one source address per client from, e.g. `192.0.2.0/24`.
    #[arg(long)]
    source_range: Option<Ipv4Net>,
    /// User agent for a class: `--ua gptbot="GPTBot/1.2"`. Repeatable.
    #[arg(long = "ua", value_name = "CLASS=STRING")]
    ua: Vec<String>,
    /// Extra header on every replayed request: `--header X-Test:1`. Repeatable.
    #[arg(long = "header", value_name = "K:V")]
    headers: Vec<String>,
    /// URI prefix of the expensive routes to report and check separately.
    #[arg(long)]
    slow_path_prefix: Option<String>,
    /// A route may reach this multiple of its control median.
    #[arg(long, default_value_t = 3.0)]
    probe_ratio: f64,
    /// Below this many milliseconds a route always passes.
    #[arg(long, default_value_t = 100.0)]
    probe_floor_ms: f64,
    /// p50 limit for the slow-path subset, milliseconds.
    #[arg(long, default_value_t = 1000.0)]
    slow_p50_ms: f64,
    /// Max limit for the slow-path subset, milliseconds.
    #[arg(long, default_value_t = 10000.0)]
    slow_max_ms: f64,
    /// Print the plan and exit without sending anything.
    #[arg(long)]
    dry_run: bool,
    /// A statistic a run may not exceed: `METRIC:STAT=VALUE`, in the
    /// metric's unit. Repeatable. A broken one fails the run.
    #[arg(long = "max", value_name = "METRIC:STAT=VALUE")]
    max_limits: Vec<String>,
    /// A statistic a run may not fall below: `METRIC:STAT=VALUE`, in the
    /// metric's unit. Repeatable. A broken one fails the run.
    #[arg(long = "min", value_name = "METRIC:STAT=VALUE")]
    min_limits: Vec<String>,
    /// Metric file paths or mode names to measure. Repeatable; the default
    /// is the `http` mode.
    #[arg(long = "metrics", value_name = "FILE_OR_MODE")]
    metric_inputs: Vec<String>,
    /// Do not draw the live view on a terminal.
    #[arg(long)]
    no_live: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    // Runs before the async runtime starts its threads.
    if let Cmd::Run(args) = &cli.cmd
        && !args.dry_run
    {
        setup::apply();
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("reflood: cannot start the async runtime: {e}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    runtime.block_on(run_cli(cli))
}

async fn run_cli(cli: Cli) -> ExitCode {
    let outcome = match cli.cmd {
        Cmd::Run(args) => cmd_run(*args).await,
        Cmd::Peak(args) => cmd_peak(&args).map(|()| Verdict::Pass),
        Cmd::Gen(args) => cmd_gen(&args).map(|()| Verdict::Pass),
        Cmd::Convert(ConvertCmd::Caddy(args)) => cmd_convert(&args).map(|()| Verdict::Pass),
        Cmd::Metrics(MetricsCmd::Show(args)) => cmd_metrics_show(&args).map(|()| Verdict::Pass),
        Cmd::Metrics(MetricsCmd::Check(args)) => cmd_metrics_check(&args).map(|()| Verdict::Pass),
        Cmd::Compare(args) => cmd_compare(&args),
    };
    match outcome {
        Ok(verdict) =>
        {
            #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
            ExitCode::from(verdict.exit_code() as u8)
        }
        Err(e) => {
            eprintln!("reflood: {e:#}");
            ExitCode::from(EXIT_USAGE)
        }
    }
}

fn parse_pairs(items: &[String], sep: char, flag: &str) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for item in items {
        let (k, v) = item
            .split_once(sep)
            .with_context(|| format!("{flag} wants key{sep}value, got `{item}`"))?;
        if k.is_empty() || v.is_empty() {
            bail!("{flag} wants key{sep}value, got `{item}`");
        }
        out.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(out)
}

fn cmd_peak(args: &PeakArgs) -> Result<()> {
    let loaded = corpus::read(&args.corpus)?;
    let (window, records) = corpus::select(&loaded.records, WindowSpec::PeakHour, None)?;
    let sum: f64 = records.iter().map(|r| r.duration).sum();
    println!("peak hour:    {}", window.label());
    println!("requests:     {}", report::fmt_num(records.len() as u64));
    println!("duration sum: {sum:.0} s");
    println!(
        "clients:      {} in the hour, {} in the whole corpus",
        corpus::clients_first_seen(&records).len(),
        corpus::clients_first_seen(&loaded.records).len()
    );
    Ok(())
}

fn cmd_gen(args: &GenArgs) -> Result<()> {
    if args.rate <= 0.0 || !args.rate.is_finite() {
        bail!(
            "--rate must be a finite number greater than 0 (got {})",
            args.rate
        );
    }
    if args.duration <= 0.0 || !args.duration.is_finite() {
        bail!(
            "--duration must be a finite number greater than 0 (got {})",
            args.duration
        );
    }
    if args.start_ts < 0.0 || !args.start_ts.is_finite() {
        bail!(
            "--start-ts must be a finite number that is not negative (got {})",
            args.start_ts
        );
    }
    if args.clients == 0 {
        bail!("--clients must be at least 1");
    }
    let arrival = generate::parse_arrival(&args.arrival)?;
    let templates = generate::read_templates(&args.template)?;
    let spec = generate::GenSpec {
        rate: args.rate,
        duration: args.duration,
        start_ts: args.start_ts,
        arrival,
        seed: args.seed,
        clients: args.clients,
    };
    let stats = generate::run(&args.out, spec, &templates)?;
    println!(
        "wrote {} records over {} s ({} templates, seed {}) to {}",
        stats.written,
        spec.duration,
        templates.len(),
        spec.seed,
        args.out.display()
    );
    Ok(())
}

fn cmd_convert(args: &CaddyArgs) -> Result<()> {
    let names = parse_pairs(&args.names, '=', "--name")?;
    let rules = args
        .ua_class
        .iter()
        .map(|s| convert::UaRule::parse(s))
        .collect::<Result<Vec<_>>>()?;
    let stats = convert::run(&args.access_log, &args.out, names, rules)?;
    println!(
        "wrote {} records ({} lines skipped, {} clients) to {}",
        stats.written,
        stats.skipped,
        stats.clients,
        args.out.display()
    );
    println!("the pseudonymisation salt was random and is now gone");
    Ok(())
}

fn cmd_metrics_show(args: &MetricsShowArgs) -> Result<()> {
    let Some(text) = metrics::mode_text(&args.mode) else {
        bail!(
            "unknown mode `{}`: the modes are {}",
            args.mode,
            metrics::mode_list()
        );
    };
    print!("{text}");
    Ok(())
}

fn cmd_metrics_check(args: &MetricsCheckArgs) -> Result<()> {
    let inputs = load_metric_inputs(&args.inputs)?;
    match metrics::validate(&inputs) {
        Ok(set) => {
            for m in set.metrics() {
                let unit = if m.unit().is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", m.unit())
                };
                println!(
                    "{:<16} {:<28} {}{unit}",
                    m.name(),
                    m.detail(),
                    m.report().join(", ")
                );
            }
            println!(
                "{} metric{}, {} event{}, every name checked",
                set.metrics().len(),
                plural(set.metrics().len()),
                set.events().len(),
                plural(set.events().len())
            );
            Ok(())
        }
        Err(errors) => {
            for line in errors.lines() {
                eprintln!("reflood: {line}");
            }
            Err(anyhow!(
                "{} problem{}: the metric set is not usable",
                errors.len(),
                plural(errors.len())
            ))
        }
    }
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

fn cmd_compare(args: &CompareArgs) -> Result<Verdict> {
    let mut limits = Vec::with_capacity(args.max_added.len());
    for s in &args.max_added {
        let limit = compare::parse_limit(s)
            .with_context(|| format!("--max-added wants METRIC:STAT=VALUE, got `{s}`"))?;
        limits.push(limit);
    }
    let out = compare::compare(&args.a, &args.b, &limits)?;
    if let Some(line) = out.usage.first() {
        bail!("{line}");
    }
    for l in &out.limits {
        if l.broken {
            match &l.reason {
                Some(r) => eprintln!("reflood: limit broken: {} {}: {r}", l.metric, l.stat),
                None => eprintln!(
                    "reflood: limit broken: {} {} B − A {} > {}",
                    l.metric,
                    l.stat,
                    l.diff.map_or_else(String::new, |d| format!("{d:.3}")),
                    l.limit
                ),
            }
        }
    }
    if args.json {
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        print!("{}", compare::render_md(&out));
    }
    if compare::exit_code(&out) == 1 {
        return Ok(Verdict::Fail("a --max-added limit broke".to_string()));
    }
    Ok(Verdict::Pass)
}

fn has_path_shape(arg: &str) -> bool {
    arg.contains('/') || Path::new(arg).extension().is_some()
}

fn window_spec(args: &RunArgs) -> Result<(WindowSpec, Option<(f64, f64)>)> {
    match (args.from.as_deref(), args.to.as_deref()) {
        (Some(f), Some(t)) => {
            let range = (corpus::parse_rfc3339(f)?, corpus::parse_rfc3339(t)?);
            Ok((WindowSpec::Range, Some(range)))
        }
        (None, None) => match args.window.as_str() {
            "full" => Ok((WindowSpec::Full, None)),
            "peak-hour" => Ok((WindowSpec::PeakHour, None)),
            other => bail!("--window wants `full` or `peak-hour`, got `{other}`"),
        },
        _ => bail!("--from and --to must be given together"),
    }
}

fn load_metric_inputs(names: &[String]) -> Result<Vec<metrics::Input>> {
    let mut inputs = Vec::with_capacity(names.len());
    for arg in names {
        match metrics::mode_text(arg) {
            Some(text) => inputs.push(metrics::parse(arg, text)),
            None => {
                let read = std::fs::read_to_string(arg);
                if read.is_err() && !has_path_shape(arg) {
                    bail!(
                        "unknown mode `{arg}`: the modes are {}",
                        metrics::mode_list()
                    );
                }
                let text = read.with_context(|| format!("read metric file {arg}"))?;
                inputs.push(metrics::parse(arg, &text));
            }
        }
    }
    Ok(inputs)
}

fn load_metric_set(names: &[String]) -> Result<metrics::MetricSet> {
    let inputs = load_metric_inputs(names)?;
    match metrics::validate(&inputs) {
        Ok(set) => Ok(set),
        Err(errors) => {
            for line in errors.lines() {
                eprintln!("reflood: {line}");
            }
            Err(anyhow!(
                "{} problem{}: the metric set is not usable",
                errors.len(),
                plural(errors.len())
            ))
        }
    }
}

fn parse_run_limit(
    s: &str,
    flag: &str,
    dir: LimitDir,
    set: &metrics::MetricSet,
) -> Result<MetricLimit> {
    let limit = compare::parse_limit(s)
        .with_context(|| format!("{flag} wants METRIC:STAT=VALUE, got `{s}`"))?;
    if !set.metrics().iter().any(|m| m.name() == limit.metric) {
        bail!(
            "{flag} names metric `{}`, which is not in the metric set (the set has {})",
            limit.metric,
            set.metrics()
                .iter()
                .map(|m| m.name())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if !metrics::STATS.contains(&limit.stat.as_str()) {
        bail!(
            "{flag} wants a statistic of {} ({}), got `{}`",
            limit.metric,
            metrics::STATS.join(", "),
            limit.stat
        );
    }
    Ok(MetricLimit {
        metric: limit.metric,
        stat: limit.stat,
        dir,
        value: limit.value,
    })
}

fn guard_floor(args: &RunArgs) -> Result<Option<f64>> {
    if args.guard_urls.is_empty() {
        if args.guard_min_per_window.is_some() {
            bail!("--guard-min-per-window needs at least one --guard-url");
        }
        if !args.guard_metrics.is_empty() {
            bail!("--guard-metric needs at least one --guard-url");
        }
        return Ok(None);
    }
    let floor = match (args.guard_min_per_window, args.no_guard) {
        (Some(_), true) => bail!("--guard-min-per-window and --no-guard cannot both be given"),
        (None, false) => bail!(
            "--guard-url needs either --guard-min-per-window <n> or --no-guard: \
             a guard with no floor checks nothing"
        ),
        (min, _) => {
            if args.no_guard {
                None
            } else {
                min
            }
        }
    };
    if !args.no_guard && args.guard_metrics.is_empty() {
        bail!("--guard-url needs at least one --guard-metric");
    }
    Ok(floor)
}

#[derive(Debug, Default)]
struct Metrics {
    sent: AtomicU64,
    inflight: AtomicU64,
    max_inflight: AtomicU64,
    /// The highest count since the live view last read it.
    peak: AtomicU64,
    calls: AtomicU64,
    errors: AtomicU64,
}

impl Metrics {
    fn enter(&self) {
        let now = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_inflight.fetch_max(now, Ordering::SeqCst);
        if now > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(now, Ordering::Relaxed);
        }
    }
    fn leave(&self) {
        self.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone)]
struct Outcome {
    scheduled_ts: f64,
    sent_ts: f64,
    lag_ms: f64,
    cap_wait_ms: f64,
    client: String,
    ua_class: String,
    method: String,
    uri: String,
    first_status: Option<u16>,
    final_status: Option<u16>,
    hops: u32,
    ms: f64,
    bytes: u64,
    error: String,
    error_kind: Option<&'static str>,
    in_ramp: bool,
    corpus_status: Option<u16>,
    index: usize,
    metric_values: Vec<Option<f64>>,
    gaps: Vec<(Vec<f64>, u64)>,
}

struct SendCtx {
    base: String,
    origin: String,
    run_header: (reqwest::header::HeaderName, reqwest::header::HeaderValue),
    ua_default: (reqwest::header::HeaderName, reqwest::header::HeaderValue),
    ua_by_class: BTreeMap<String, (reqwest::header::HeaderName, reqwest::header::HeaderValue)>,
    headers: Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>,
    metrics: Arc<Metrics>,
    metric_set: MetricSet,
    stream_defs: std::sync::Arc<StreamDefs>,
    with_body_json: bool,
}

const BODY_CAP: u64 = 16 << 20;

#[derive(Debug, Default, Clone, Copy)]
struct Points {
    sent: Option<Instant>,
    headers: Option<Instant>,
    first_byte: Option<Instant>,
    end: Option<Instant>,
}

impl Points {
    fn of(&self, name: &str) -> Option<Instant> {
        match name {
            "sent" => self.sent,
            "headers" => self.headers,
            "first_byte" => self.first_byte,
            "end" => self.end,
            _ => None,
        }
    }
}

fn parse_header_pair(
    k: &str,
    v: &str,
    flag: &str,
) -> Result<(reqwest::header::HeaderName, reqwest::header::HeaderValue)> {
    let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
        .with_context(|| format!("{flag} has an invalid header name `{k}`"))?;
    let value = reqwest::header::HeaderValue::from_str(v)
        .with_context(|| format!("{flag} has an invalid value for `{k}`"))?;
    Ok((name, value))
}

fn origin_of(url: &str) -> Result<String> {
    let parsed = reqwest::Url::parse(url).with_context(|| format!("--base {url}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("--base {url} must be http or https");
    }
    Ok(parsed.origin().ascii_serialization())
}

fn method_of(name: &str) -> reqwest::Method {
    match name {
        "HEAD" => reqwest::Method::HEAD,
        "POST" => reqwest::Method::POST,
        "OPTIONS" => reqwest::Method::OPTIONS,
        _ => reqwest::Method::GET,
    }
}

fn transport_kind(e: &reqwest::Error, other: &'static str) -> &'static str {
    if e.is_timeout() {
        "timeout"
    } else if e.is_connect() {
        "connect"
    } else {
        other
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_one(
    client: reqwest::Client,
    ctx: Arc<SendCtx>,
    rec: Record,
    index: usize,
    sent_ts: f64,
    lag_ms: f64,
    cap_wait_ms: f64,
    in_ramp: bool,
    tx: collect::OutcomeSender,
) {
    ctx.metrics.enter();
    ctx.metrics.sent.fetch_add(1, Ordering::SeqCst);
    let started = Instant::now();
    let mut points = Points::default();
    let mut stream = StreamTracker::new(&ctx.stream_defs);
    let ua = ctx
        .ua_by_class
        .get(&rec.ua_class)
        .unwrap_or(&ctx.ua_default);
    let mut url = format!("{}{}", ctx.base.trim_end_matches('/'), rec.uri);
    let mut first_status = None;
    let mut final_status = None;
    let mut final_headers: Option<reqwest::header::HeaderMap> = None;
    let mut body_json: Option<serde_json::Value> = None;
    let mut hops = 0u32;
    let mut bytes = 0u64;
    let mut error = String::new();
    let mut error_kind = None;

    let method = method_of(&rec.method);
    let mut headers: Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)> =
        Vec::with_capacity(4 + rec.headers.len() + ctx.headers.len());
    let mut put = |name: reqwest::header::HeaderName, value: reqwest::header::HeaderValue| {
        if let Some(slot) = headers.iter_mut().find(|(n, _)| *n == name) {
            slot.1 = value;
        } else {
            headers.push((name, value));
        }
    };
    put(ua.0.clone(), ua.1.clone());
    if rec.body.is_some() {
        put(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    for (k, v) in &rec.headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            reqwest::header::HeaderValue::from_str(v),
        ) {
            put(name, value);
        }
    }
    for (name, value) in &ctx.headers {
        put(name.clone(), value.clone());
    }
    put(ctx.run_header.0.clone(), ctx.run_header.1.clone());
    loop {
        let mut req = client.request(method.clone(), &url);
        for (name, value) in &headers {
            req = req.header(name.clone(), value.clone());
        }
        if let Some(b) = &rec.body {
            req = req.body(b.clone());
        }
        ctx.metrics.calls.fetch_add(1, Ordering::SeqCst);
        if points.sent.is_none() {
            points.sent = Some(Instant::now());
        }
        match req.send().await {
            Err(e) => {
                error = e.to_string();
                error_kind = Some(transport_kind(&e, "send"));
                ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                break;
            }
            Ok(resp) => {
                let status = resp.status();
                if first_status.is_none() {
                    first_status = Some(status.as_u16());
                }
                final_status = Some(status.as_u16());
                let location = if status.is_redirection() {
                    resp.headers()
                        .get(reqwest::header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string)
                } else {
                    None
                };
                let Some(location) = location else {
                    points.headers = Some(Instant::now());
                    final_headers = Some(resp.headers().clone());
                    let is_sse = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|ct| {
                            ct.split(';')
                                .next()
                                .unwrap_or("")
                                .trim()
                                .eq_ignore_ascii_case("text/event-stream")
                        });
                    let buffer = ctx.with_body_json && !is_sse;
                    let mut buffered: Vec<u8> = Vec::new();
                    let mut over_cap = false;
                    let mut body = resp;
                    let mut first = true;
                    loop {
                        match body.chunk().await {
                            Ok(Some(chunk)) => {
                                if first {
                                    first = false;
                                    points.first_byte = Some(Instant::now());
                                }
                                bytes += chunk.len() as u64;
                                if buffer && !over_cap {
                                    if (buffered.len() as u64) + (chunk.len() as u64) <= BODY_CAP {
                                        buffered.extend_from_slice(&chunk);
                                    } else {
                                        over_cap = true;
                                        buffered.clear();
                                    }
                                }
                                stream.on_chunk(&chunk, Instant::now());
                            }
                            Ok(None) => {
                                points.end = Some(Instant::now());
                                stream.finish(Instant::now());
                                body_json = if buffer && !over_cap {
                                    serde_json::from_slice(&buffered).ok()
                                } else {
                                    None
                                };
                                if stream.took_drop() {
                                    error = format!(
                                        "sse: line over {} MiB dropped",
                                        stream::TAIL_CAP_MIB
                                    );
                                    error_kind = Some("sse");
                                    ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                                }
                                break;
                            }
                            Err(e) => {
                                error = format!("body: {e}");
                                error_kind = Some(transport_kind(&e, "body"));
                                ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                                break;
                            }
                        }
                    }
                    break;
                };
                let next = match reqwest::Url::parse(&url).and_then(|b| b.join(&location)) {
                    Ok(u) => u,
                    Err(e) => {
                        error = format!("bad-location: {e}");
                        error_kind = Some("redirect");
                        ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                };
                if next.origin().ascii_serialization() != ctx.origin {
                    error = "off-origin".to_string();
                    error_kind = Some("redirect");
                    ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                if hops >= 2 {
                    error = "too-many-redirects".to_string();
                    error_kind = Some("redirect");
                    ctx.metrics.errors.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                hops += 1;
                url = next.to_string();
            }
        }
    }

    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let ended = points.end.is_some();
    let mut values: Vec<Option<f64>> = Vec::with_capacity(ctx.metric_set.metrics().len());
    for m in ctx.metric_set.metrics() {
        let value = match m.kind_word() {
            "timer" => m.timer_points().and_then(|(from, to)| {
                let a = point_of(&points, &stream, from);
                let b = point_of(&points, &stream, to);
                match (a, b) {
                    (Some(a), Some(b)) => {
                        Some(b.saturating_duration_since(a).as_secs_f64() * 1000.0)
                    }
                    _ => None,
                }
            }),
            "count" => m.count_event().and_then(|e| {
                let n = stream.count_of(e);
                if ended { Some(n as f64) } else { None }
            }),
            "value" if ended => value_of(m, final_headers.as_ref(), body_json.as_ref(), &stream),
            _ => None,
        };
        values.push(value);
    }
    fill_ratios(&ctx.metric_set, &mut values, ended);
    let mut gaps_taken: BTreeMap<String, (Vec<f64>, u64)> = BTreeMap::new();
    let gaps_lists: Vec<(Vec<f64>, u64)> = ctx
        .metric_set
        .metrics()
        .iter()
        .filter_map(|m| {
            m.gaps_event().map(|event| {
                gaps_taken
                    .entry(event.to_string())
                    .or_insert_with(|| stream.take_gaps(event))
                    .clone()
            })
        })
        .collect();
    ctx.metrics.leave();
    tx.send(Outcome {
        scheduled_ts: rec.ts,
        sent_ts,
        lag_ms,
        cap_wait_ms,
        client: rec.client,
        ua_class: rec.ua_class,
        method: rec.method,
        uri: rec.uri,
        first_status,
        final_status,
        hops,
        ms,
        bytes,
        error,
        error_kind,
        in_ramp,
        corpus_status: rec.status,
        index,
        metric_values: values,
        gaps: gaps_lists,
    });
}

fn point_of(points: &Points, stream: &StreamTracker, r: &metrics::Ref) -> Option<Instant> {
    if metrics::Metric::is_fixed_point(r) {
        return points.of(&r.name);
    }
    stream.occurrence(r)
}

fn source_number(
    src: &metrics::ValueSource,
    headers: Option<&reqwest::header::HeaderMap>,
    body_json: Option<&serde_json::Value>,
    stream: &StreamTracker,
) -> Option<f64> {
    match src {
        metrics::ValueSource::Header(name) => {
            let v = headers?.get(name)?.to_str().ok()?;
            let n: f64 = v.trim().parse().ok()?;
            if n.is_finite() { Some(n) } else { None }
        }
        metrics::ValueSource::BodyJson(pointer) => body_json?.pointer(pointer)?.as_f64(),
        metrics::ValueSource::Event(r, pointer) => {
            if metrics::Metric::is_fixed_point(r) {
                return None;
            }
            let n = stream.numbers_of(&r.name, pointer);
            match r.occ {
                metrics::Occ::First => n.first,
                metrics::Occ::Last => n.last,
                metrics::Occ::Every => n.first.map(|_| n.sum),
            }
        }
    }
}

fn value_of(
    m: &metrics::Metric,
    headers: Option<&reqwest::header::HeaderMap>,
    body_json: Option<&serde_json::Value>,
    stream: &StreamTracker,
) -> Option<f64> {
    m.value_sources()
        .iter()
        .find_map(|src| source_number(src, headers, body_json, stream))
}

fn fill_ratios(set: &metrics::MetricSet, values: &mut [Option<f64>], ended: bool) {
    if !ended {
        return;
    }
    let slots: BTreeMap<&str, (usize, bool)> = set
        .metrics()
        .iter()
        .enumerate()
        .map(|(i, m)| (m.name(), (i, m.kind_word() == "timer")))
        .collect();
    let side_value = |name: &str, values: &[Option<f64>]| -> Option<f64> {
        let (i, is_timer) = slots.get(name)?;
        let v = values[*i]?;
        if *is_timer { Some(v / 1000.0) } else { Some(v) }
    };
    loop {
        let mut changed = false;
        for (i, m) in set.metrics().iter().enumerate() {
            if values[i].is_some() {
                continue;
            }
            let Some((num, den)) = m.ratio_parts() else {
                continue;
            };
            let (Some(x), Some(y)) = (side_value(num, values), side_value(den, values)) else {
                continue;
            };
            if y == 0.0 {
                continue;
            }
            values[i] = Some(x / y);
            changed = true;
        }
        if !changed {
            break;
        }
    }
}

fn open_fds() -> u64 {
    // The listing holds the fd of the open directory itself.
    std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count().saturating_sub(1) as u64)
}

fn remove_old(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(e).with_context(|| format!("remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

fn build_client(
    local: Option<IpAddr>,
    timeout: Duration,
    pool_max_idle_per_host: usize,
) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .pool_max_idle_per_host(pool_max_idle_per_host)
        .pool_idle_timeout(Duration::from_secs(30))
        .use_rustls_tls();
    if let Some(ip) = local {
        b = b.local_address(ip);
    }
    b.build().context("build HTTP client")
}

#[allow(clippy::too_many_lines)]
async fn cmd_run(args: RunArgs) -> Result<Verdict> {
    let (spec, range) = window_spec(&args)?;
    let loaded = corpus::read(&args.corpus)?;
    let corpus_sha256 = report::sha256_file(&args.corpus)?;
    let (window, records) = corpus::select(&loaded.records, spec, range)?;
    let clients = corpus::clients_first_seen(&records);
    let plan = schedule::offsets(
        &records.iter().map(|r| r.ts).collect::<Vec<_>>(),
        window.from,
        args.speed,
        args.ramp_secs,
    )?;
    // `records` is sorted by time, so the ramp is a prefix of it.
    let ramp_until = schedule::ramp_until(window.from, args.speed, args.ramp_secs);
    let ramp_len = if args.ramp_secs > 0.0 {
        records.partition_point(|r| r.ts < ramp_until)
    } else {
        0
    };
    if ramp_len == records.len() {
        bail!(
            "--ramp-secs {} covers the whole window: the ramp lasts {} s and the window \
             lasts {:.3} s of replay, so no request is left after the ramp",
            args.ramp_secs,
            args.ramp_secs,
            (window.to - window.from) / args.speed
        );
    }

    println!("window:  {}", window.label());
    println!(
        "clients: {} in the window, {} in the whole corpus",
        clients.len(),
        corpus::clients_first_seen(&loaded.records).len()
    );
    println!("records: {}", report::fmt_num(records.len() as u64));
    if args.ramp_secs > 0.0 {
        println!(
            "ramp:    {} s, {} records, the replay takes {} s longer",
            args.ramp_secs,
            report::fmt_num(ramp_len as u64),
            args.ramp_secs / 2.0
        );
    }
    if let Some(cap) = args.max_in_flight {
        println!("cap:     at most {cap} requests in flight");
    }

    let origin = origin_of(&args.base)?;
    for url in &args.guard_urls {
        guard::validate_url(url)?;
    }
    let guard_floor = guard_floor(&args)?;
    if args.warm_connections > args.pool_max_idle_per_host.get() {
        bail!(
            "--warm-connections {} is above --pool-max-idle-per-host {}: \
             the pool would close the extra connections at once",
            args.warm_connections,
            args.pool_max_idle_per_host
        );
    }
    let ua_by_class = parse_pairs(&args.ua, '=', "--ua")?;
    let headers = parse_pairs(&args.headers, ':', "--header")?;
    let label = args.label.clone();
    let run_header = parse_header_pair("X-Reflood-Run", &label, "--label")?;
    let ua_default = (
        reqwest::header::USER_AGENT,
        HeaderValue::from_static(concat!(
            "Mozilla/5.0 (compatible; reflood/",
            env!("CARGO_PKG_VERSION"),
            ")"
        )),
    );
    let mut ua_headers = BTreeMap::new();
    for (class, ua) in &ua_by_class {
        ua_headers.insert(class.clone(), parse_header_pair("User-Agent", ua, "--ua")?);
    }
    let mut header_pairs = Vec::new();
    for (k, v) in &headers {
        header_pairs.push(parse_header_pair(k, v, "--header")?);
    }
    let metric_names = if args.metric_inputs.is_empty() {
        vec!["http".to_string()]
    } else {
        args.metric_inputs.clone()
    };
    let metric_set = load_metric_set(&metric_names)?;
    let mut metric_limits = Vec::new();
    for s in &args.max_limits {
        metric_limits.push(parse_run_limit(s, "--max", LimitDir::Max, &metric_set)?);
    }
    for s in &args.min_limits {
        metric_limits.push(parse_run_limit(s, "--min", LimitDir::Min, &metric_set)?);
    }

    let addr_map = match args.source_range {
        Some(net) => Some(addr::assign(&clients, net)?),
        None => None,
    };
    let timeout = Duration::from_secs(args.request_timeout_secs);
    let mut per_client: BTreeMap<String, reqwest::Client> = BTreeMap::new();
    let idle = args.pool_max_idle_per_host.get();
    let shared = build_client(None, timeout, idle)?;
    if let Some(map) = &addr_map {
        for (client, ip) in map {
            per_client.insert(client.clone(), build_client(Some(*ip), timeout, idle)?);
        }
    }
    let probe_client = build_client(
        args.source_range
            .map(|n| IpAddr::V4(addr::probe_address(n))),
        Duration::from_secs(args.probe_timeout_secs),
        1,
    )?;
    let guard_client = build_client(None, Duration::from_secs(10), 1)?;

    let routes = match &args.probe_routes {
        Some(p) => probe::read_routes(p)?,
        None => vec!["/".to_string()],
    };

    if args.dry_run {
        for m in metric_set.metrics() {
            println!("metric:    {}", m.name());
        }
        println!("dry run: nothing was sent");
        return Ok(Verdict::Pass);
    }

    let out_dir = args
        .out
        .clone()
        .unwrap_or_else(|| PathBuf::from("reflood-out").join(&args.label));
    std::fs::create_dir_all(&out_dir)
        .with_context(|| format!("create output directory {}", out_dir.display()))?;
    for name in ["report.md", "report.json", "probe.csv", "guard.csv"] {
        remove_old(&out_dir.join(name))?;
    }
    let rows = if args.no_requests_csv {
        remove_old(&out_dir.join("requests.csv"))?;
        None
    } else {
        Some(collect::Rows::create(
            &out_dir.join("requests.csv"),
            &metric_set,
        )?)
    };

    let cfg = RuleConfig {
        probe_ratio: args.probe_ratio,
        probe_floor_ms: args.probe_floor_ms,
        slow_p50_ms: args.slow_p50_ms,
        slow_max_ms: args.slow_max_ms,
        lag_p99_ms: 100.0,
    };

    let metrics = Arc::new(Metrics::default());
    let stream_defs = StreamDefs::new(&metric_set);
    let with_body_json = metric_set.metrics().iter().any(|m| {
        m.value_sources()
            .iter()
            .any(|s| matches!(s, metrics::ValueSource::BodyJson(_)))
    });
    let ctx = Arc::new(SendCtx {
        base: args.base.clone(),
        origin,
        run_header,
        ua_default,
        ua_by_class: ua_headers,
        headers: header_pairs,
        metrics: Arc::clone(&metrics),
        metric_set: metric_set.clone(),
        stream_defs,
        with_body_json,
    });

    if let Some(warning) = ports::time_wait_warning() {
        eprintln!("reflood: warning: {warning}");
    }

    let started_at = jiff::Timestamp::now();
    let run_start = Instant::now();
    let samples = Arc::new(Mutex::new(Vec::<probe::ProbeSample>::new()));
    let stopper = Arc::new(Mutex::new(None::<Verdict>));

    if args.control_passes > 0 {
        println!(
            "control: {} probe pass{}, about {}",
            args.control_passes,
            if args.control_passes == 1 { "" } else { "es" },
            report::fmt_dur(f64::from(args.control_passes - 1) * args.probe_every_secs as f64)
        );
    }
    let plan = Arc::new(plan);
    let base_set = load_metric_set(&["http".to_string()])?;
    let shown: Vec<(usize, &metrics::Metric)> = metric_set
        .metrics()
        .iter()
        .enumerate()
        .filter(|(_, m)| {
            m.kind_word() != "gaps" && !base_set.metrics().iter().any(|b| b.name() == m.name())
        })
        .take(3)
        .collect();
    let live_stats = Arc::new(std::sync::Mutex::new(collect::LiveStats::new(
        &shown.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        Arc::clone(&plan),
        args.slow_path_prefix.clone(),
    )));
    let guard_status = Arc::new(Mutex::new(
        if guard_floor.is_some() {
            "waiting"
        } else {
            "off"
        }
        .to_string(),
    ));
    let corpus_5xx = corpus::count_5xx(&records[ramp_len..]);
    let pool_count = per_client.len().max(1);
    let first = match (args.control_passes, args.warm_connections) {
        (0, 0) => live::Phase::Replay,
        (0, n) => live::Phase::WarmUp {
            connections: pool_count * n,
        },
        (passes, _) => live::Phase::Control { done: 0, passes },
    };
    let live = live::Live::start(
        live::mode(args.no_live),
        first,
        live::Source {
            label: label.clone(),
            metrics: Arc::clone(&metrics),
            plan: Arc::clone(&plan),
            ramp: Duration::from_secs_f64(args.ramp_secs),
            stats: Arc::clone(&live_stats),
            shown: shown
                .iter()
                .map(|(_, m)| (m.name().to_string(), m.unit().to_string()))
                .collect(),
            rules: cfg,
            routes: routes.clone(),
            samples: Arc::clone(&samples),
            guard: Arc::clone(&guard_status),
            corpus_5xx,
        },
    );
    let control_start = Instant::now();
    let mut dead_passes = 0u32;
    for pass in 1..=args.control_passes {
        if pass > 1 {
            tokio::time::sleep(Duration::from_secs(args.probe_every_secs)).await;
        }
        let got = probe::run_pass(
            &probe_client,
            &args.base,
            &routes,
            probe::CONTROL,
            pass,
            None,
        )
        .await;
        if probe::pass_is_dead(&got) {
            dead_passes += 1;
        } else {
            dead_passes = 0;
        }
        samples.lock().await.extend(got);
        live.phase(live::Phase::Control {
            done: pass,
            passes: args.control_passes,
        });
        if dead_passes >= 3 {
            let verdict = Verdict::TargetDown(format!(
                "3 probe passes in a row could not reach {}",
                args.base
            ));
            drop(live);
            println!("# reflood {} \u{2014} {}", args.label, verdict.label());
            println!("reason: {}", verdict.reason());
            return Ok(verdict);
        }
    }
    let control_secs = control_start.elapsed().as_secs_f64();

    let warm = if args.warm_connections > 0 {
        let pools: Vec<reqwest::Client> = if per_client.is_empty() {
            vec![shared.clone()]
        } else {
            per_client.values().cloned().collect()
        };
        live.phase(live::Phase::WarmUp {
            connections: pool_count * args.warm_connections,
        });
        let warm_timeout = timeout.min(WARM_TIMEOUT);
        let w = warm_up(pools, args.warm_connections, &ctx, warm_timeout).await;
        let per_pool = if pool_count > 1 {
            format!(" ({} per pool, {pool_count} pools)", args.warm_connections)
        } else {
            String::new()
        };
        live.notes().print(format!(
            "warm-up: {} of {} connections opened in {:.2} s{per_pool}",
            w.opened, w.requested, w.secs
        ));
        if w.errors > 0 {
            live.notes().warn(format!(
                "reflood: warning: warm-up: {} of {} requests got no answer; the run goes on",
                w.errors, w.requested
            ));
        }
        Some(w)
    } else {
        None
    };

    let records = Arc::new(records);
    let replay_start = Instant::now();
    let replay_start_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());
    let ramp_end = replay_start + Duration::from_secs_f64(args.ramp_secs);
    let (stop_tx, stop_rx) = watch::channel(false);
    let (out_tx, out_rx) = mpsc::unbounded_channel::<collect::Sent>();
    live.replay(replay_start.into_std());

    let probe_task = tokio::spawn(spawn_probe(
        probe_client.clone(),
        args.base.clone(),
        routes.clone(),
        Duration::from_secs(args.probe_every_secs),
        Arc::clone(&samples),
        Arc::clone(&stopper),
        (args.ramp_secs > 0.0).then_some(ramp_end),
        stop_tx.clone(),
        stop_rx.clone(),
        live.notes(),
    ));

    let guard_rows = Arc::new(Mutex::new(Vec::<GuardRow>::new()));
    let guard_task = if let Some(min) = guard_floor {
        Some(tokio::spawn(spawn_guard(
            GuardTask {
                urls: args.guard_urls.clone(),
                metrics: args.guard_metrics.clone(),
                cfg: guard::GuardConfig {
                    min_per_window: min,
                    window_secs: {
                        #[allow(clippy::cast_precision_loss)]
                        let w = args.guard_window_secs as f64;
                        w
                    },
                },
                rows: Arc::clone(&guard_rows),
                status: Arc::clone(&guard_status),
                stopper: Arc::clone(&stopper),
                stop_tx: stop_tx.clone(),
                stop_rx: stop_rx.clone(),
                notes: live.notes(),
            },
            guard_client,
        )))
    } else {
        None
    };

    let collector = collect::spawn(
        out_rx,
        RunStats::new(&metric_set)
            .with_slow_prefix(args.slow_path_prefix.clone())
            .with_cap(args.max_in_flight.is_some())
            .with_live(live.is_on().then_some(live_stats)),
        rows,
    );

    let ticker = (!live.is_on()).then(|| {
        tokio::spawn(progress(Progress {
            metrics: Arc::clone(&metrics),
            total: records.len() as u64,
            routes: routes.clone(),
            samples: Arc::clone(&samples),
            rules: cfg,
            guard_status: Arc::clone(&guard_status),
            stop_rx: stop_rx.clone(),
        }))
    });

    let sends = {
        let records = Arc::clone(&records);
        let ctx = Arc::clone(&ctx);
        let shared = shared.clone();
        let out_tx = out_tx.clone();
        let start = replay_start;
        let deadlines = Arc::clone(&plan);
        let send = move |i: usize, cap_wait: Duration| {
            let client = per_client
                .get(&records[i].client)
                .cloned()
                .unwrap_or_else(|| shared.clone());
            let records = Arc::clone(&records);
            let ctx = Arc::clone(&ctx);
            let deadlines = Arc::clone(&deadlines);
            let tx = collect::OutcomeSender::new(out_tx.clone(), i);
            let in_ramp = i < ramp_len;
            async move {
                // The lag counts at the first poll, so a wait in the runtime queue counts.
                let released = deadlines[i] + cap_wait;
                let lag_ms = Instant::now()
                    .saturating_duration_since(start + released)
                    .as_secs_f64()
                    * 1000.0;
                let sent_ts = replay_start_unix + released.as_secs_f64() + lag_ms / 1000.0;
                let cap_wait_ms = cap_wait.as_secs_f64() * 1000.0;
                let rec = records[i].clone();
                send_one(
                    client,
                    ctx,
                    rec,
                    i,
                    sent_ts,
                    lag_ms,
                    cap_wait_ms,
                    in_ramp,
                    tx,
                )
                .await;
            }
        };
        schedule::drive(
            Arc::clone(&plan),
            start,
            args.max_in_flight,
            send,
            stop_rx.clone(),
        )
        .await?
    };

    live.phase(live::Phase::Drain);
    sends.wait().await;
    let replay_secs = replay_start.elapsed().as_secs_f64();
    let _ = stop_tx.send(true);
    drop(out_tx);
    let collected = collect::finish(collector).await?;
    let run_stats = collected.stats;
    let probe_dropped = probe_task.await.unwrap_or(0);
    if let Some(g) = guard_task {
        let _ = g.await;
    }
    if let Some(t) = ticker {
        t.abort();
    }
    drop(live);

    let main_records = &records[ramp_len..];
    let ramp = (args.ramp_secs > 0.0).then(|| run_stats.ramp_block(args.ramp_secs, ramp_until));
    let ramp_errors = ramp.as_ref().map_or(0, |r| r.errors);
    let max_inflight = metrics.max_inflight.load(Ordering::SeqCst);
    let cap = args
        .max_in_flight
        .map(|n| run_stats.cap_block(n.get() as u64, max_inflight));
    let main_secs = (replay_secs - args.ramp_secs).max(0.0);
    let stop_verdict = stopper.lock().await.clone();
    let all_samples = samples.lock().await.clone();
    let stats = probe::summarise(&routes, &all_samples);
    let probe_rows = report::probe_rows(cfg, &stats);
    let slow = run_stats.slow_path();
    let lag_p99 = run_stats.lag_p99();
    let replay_5xx = run_stats.replay_5xx();
    let input = RuleInput {
        slow: &slow,
        replay_5xx,
        corpus_5xx,
        replay_errors: run_stats.replay_errors(),
        lag_p99_ms: lag_p99,
    };
    let metric_rows = collect::metric_row_set(&metric_set, &run_stats, main_secs, &metric_limits);
    let (mut rules, rule_verdict) = report::evaluate(cfg, &input, &probe_rows);
    let (metric_rules, metric_fail) = metric_rule_rows(&metric_limits, &metric_rows);
    rules.extend(metric_rules);
    let rule_verdict = match (rule_verdict, metric_fail) {
        (Verdict::Pass, Some(reason)) => Verdict::Fail(reason),
        (other, _) => other,
    };
    let verdict = stop_verdict.unwrap_or(rule_verdict);

    let summary = Summary {
        duration_secs: run_start.elapsed().as_secs_f64(),
        control_secs,
        replay_secs,
        corpus_lines: records.len() as u64,
        physical_calls: metrics.calls.load(Ordering::SeqCst),
        dropped: records.len() as u64 - metrics.sent.load(Ordering::SeqCst),
        max_inflight,
        send_lag_p99_ms: lag_p99,
        corpus_malformed: loaded.malformed,
        corpus_skipped_method: loaded.skipped_method,
        open_fds: open_fds(),
        errors: metrics
            .errors
            .load(Ordering::SeqCst)
            .saturating_sub(ramp_errors),
        replay_5xx,
        corpus_5xx,
        probe_ticks_dropped: probe_dropped,
    };
    let manifest = Manifest {
        label: args.label.clone(),
        base: args.base.clone(),
        window: window.label(),
        window_from: window.from,
        window_to: window.to,
        speed: args.speed,
        corpus_path: args.corpus.display().to_string(),
        corpus_sha256,
        reflood_version: env!("CARGO_PKG_VERSION").to_string(),
        started_utc: corpus::fmt_timestamp(started_at),
        ended_utc: corpus::fmt_timestamp(jiff::Timestamp::now()),
        client_count: clients.len(),
        source_range: args.source_range.map(|n| n.to_string()),
    };
    let full = Report {
        verdict: verdict.label().to_string(),
        reason: verdict.reason(),
        manifest,
        summary,
        ua: run_stats.ua_rows(main_records),
        slow_path: slow,
        probe: probe_rows,
        guard: guard_rows.lock().await.clone(),
        rules,
        rule_config: cfg,
        metrics: metric_rows,
        ramp,
        warm,
        cap,
    };

    write_outputs(&out_dir, &full, &all_samples).await?;
    if collected.lost > 0 {
        eprintln!(
            "reflood: warning: {} send tasks ended without a result; they have no row and stay out of the statistics",
            collected.lost
        );
    }
    collected.rows?;
    let md = report::render_md(&full);
    // Must match the header of `report::render_md`: 9 lines, 1 more for a ramp and
    // 2 more for a cap.
    let head = 9 + usize::from(full.ramp.is_some()) + 2 * usize::from(full.cap.is_some());
    for line in md.lines().take(head) {
        println!("{line}");
    }
    println!("report: {}", out_dir.join("report.md").display());
    Ok(verdict)
}

const WARM_TIMEOUT: Duration = Duration::from_secs(5);

async fn warm_up(
    pools: Vec<reqwest::Client>,
    n: usize,
    ctx: &SendCtx,
    timeout: Duration,
) -> report::Warm {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(ctx.ua_default.0.clone(), ctx.ua_default.1.clone());
    for (name, value) in &ctx.headers {
        headers.insert(name.clone(), value.clone());
    }
    headers.insert(ctx.run_header.0.clone(), ctx.run_header.1.clone());
    headers.insert("X-Reflood-Warm", HeaderValue::from_static("1"));
    let start = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for client in &pools {
        for _ in 0..n {
            let req = client
                .head(&ctx.base)
                .headers(headers.clone())
                .timeout(timeout);
            set.spawn(async move { req.send().await.is_ok() });
        }
    }
    let (mut opened, mut errors) = (0u64, 0u64);
    while let Some(res) = set.join_next().await {
        if matches!(res, Ok(true)) {
            opened += 1;
        } else {
            errors += 1;
        }
    }
    report::Warm {
        requested: (pools.len() * n) as u64,
        opened,
        errors,
        secs: start.elapsed().as_secs_f64(),
    }
}

async fn write_outputs(
    dir: &std::path::Path,
    full: &Report,
    samples: &[probe::ProbeSample],
) -> Result<()> {
    std::fs::write(dir.join("report.md"), report::render_md(full))
        .with_context(|| format!("write {}", dir.join("report.md").display()))?;
    std::fs::write(
        dir.join("report.json"),
        serde_json::to_string_pretty(full)? + "\n",
    )
    .with_context(|| format!("write {}", dir.join("report.json").display()))?;

    let probe_csv = CsvWriter::create(
        &dir.join("probe.csv"),
        &["phase", "pass", "route", "ms", "status", "error"],
    )?;
    for s in samples {
        probe_csv.row(vec![
            s.phase.to_string(),
            s.pass.to_string(),
            s.route.clone(),
            format!("{:.3}", s.ms),
            s.status.map_or_else(String::new, |v| v.to_string()),
            s.error.clone(),
        ]);
    }
    probe_csv.finish().await?;

    let guard_csv = CsvWriter::create(
        &dir.join("guard.csv"),
        &["window", "at_utc", "rate", "outcome", "reason"],
    )?;
    for g in &full.guard {
        guard_csv.row(vec![
            g.window.to_string(),
            g.at_utc.clone(),
            g.rate.map_or_else(String::new, |v| format!("{v:.3}")),
            g.outcome.clone(),
            g.reason.clone(),
        ]);
    }
    guard_csv.finish().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn spawn_probe(
    client: reqwest::Client,
    base: String,
    routes: Vec<String>,
    period: Duration,
    samples: Arc<Mutex<Vec<probe::ProbeSample>>>,
    stopper: Arc<Mutex<Option<Verdict>>>,
    ramp_end: Option<Instant>,
    stop_tx: watch::Sender<bool>,
    mut stop_rx: watch::Receiver<bool>,
    notes: live::Notes,
) -> u64 {
    let ramp_end = ramp_end.map(Instant::into_std);
    let start = Instant::now();
    let mut tick: u32 = 0;
    let mut dropped = 0u64;
    let mut dead = 0u32;
    loop {
        tick += 1;
        if *stop_rx.borrow() {
            return dropped;
        }
        let deadline = start + period.mul_f64(f64::from(tick));
        if Instant::now() > deadline {
            dropped += 1;
            notes.warn(format!(
                "reflood: warning: probe tick {tick} dropped: the previous pass was still running"
            ));
            continue;
        }
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {}
            _ = stop_rx.changed() => return dropped,
        }
        if *stop_rx.borrow() {
            return dropped;
        }
        let got = tokio::select! {
            g = probe::run_pass(&client, &base, &routes, probe::REPLAY, tick, ramp_end) => g,
            _ = stop_rx.changed() => return dropped,
        };
        if probe::pass_is_dead(&got) {
            dead += 1;
        } else {
            dead = 0;
        }
        samples.lock().await.extend(got);
        if dead >= 3 {
            *stopper.lock().await = Some(Verdict::TargetDown(format!(
                "3 probe passes in a row could not reach {base}"
            )));
            let _ = stop_tx.send(true);
            return dropped;
        }
    }
}

struct GuardTask {
    urls: Vec<String>,
    metrics: Vec<String>,
    cfg: guard::GuardConfig,
    rows: Arc<Mutex<Vec<GuardRow>>>,
    status: Arc<Mutex<String>>,
    stopper: Arc<Mutex<Option<Verdict>>>,
    stop_tx: watch::Sender<bool>,
    stop_rx: watch::Receiver<bool>,
    notes: live::Notes,
}

async fn spawn_guard(mut task: GuardTask, client: reqwest::Client) {
    let mut state = guard::Guard::new(task.cfg);
    let start = Instant::now();
    let period = Duration::from_secs_f64(task.cfg.window_secs);
    let mut window = 0u32;
    loop {
        window += 1;
        let deadline = start + period.mul_f64(f64::from(window));
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {}
            _ = task.stop_rx.changed() => return,
        }
        if *task.stop_rx.borrow() {
            return;
        }
        let mut values = BTreeMap::new();
        let mut failed = None;
        for url in &task.urls {
            match client.get(url).send().await {
                Ok(resp) => match resp.text().await {
                    Ok(body) => {
                        for metric in &task.metrics {
                            match guard::parse_metric(&body, metric) {
                                Ok(v) => {
                                    values.insert(format!("{url}|{metric}"), v);
                                }
                                Err(e) => failed = Some(e.to_string()),
                            }
                        }
                    }
                    Err(e) => failed = Some(e.to_string()),
                },
                Err(e) => failed = Some(e.to_string()),
            }
        }
        let outcome = if let Some(reason) = &failed {
            task.notes
                .warn(format!("reflood: warning: guard scrape failed: {reason}"));
            state.scrape_failed()
        } else {
            state.sample(start.elapsed().as_secs_f64(), values)
        };
        let reason = match &outcome {
            guard::Outcome::Skip { reason } | guard::Outcome::Aborted { reason } => {
                (*reason).to_string()
            }
            _ => failed.clone().unwrap_or_default(),
        };
        *task.status.lock().await = match &outcome {
            guard::Outcome::Pass { rate } => format!("PASS({rate:.0}/window)"),
            guard::Outcome::Low { rate, .. } => format!("low({rate:.0}/window)"),
            guard::Outcome::Skip { reason } => format!("skipped({reason})"),
            guard::Outcome::Baseline => "baseline".to_string(),
            guard::Outcome::Aborted { reason } => format!("ABORTED({reason})"),
        };
        task.rows.lock().await.push(GuardRow {
            window,
            at_utc: corpus::fmt_timestamp(jiff::Timestamp::now()),
            rate: outcome.rate(),
            outcome: outcome.label().to_string(),
            reason,
        });
        if let guard::Outcome::Aborted { reason } = outcome {
            *task.stopper.lock().await =
                Some(Verdict::Aborted(format!("guard stopped the run: {reason}")));
            let _ = task.stop_tx.send(true);
            return;
        }
    }
}

struct Progress {
    metrics: Arc<Metrics>,
    total: u64,
    routes: Vec<String>,
    samples: Arc<Mutex<Vec<probe::ProbeSample>>>,
    rules: RuleConfig,
    guard_status: Arc<Mutex<String>>,
    stop_rx: watch::Receiver<bool>,
}

async fn progress(mut p: Progress) {
    let mut ticker = tokio::time::interval(Duration::from_secs(60));
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = p.stop_rx.changed() => return,
        }
        let sent = p.metrics.sent.load(Ordering::SeqCst);
        #[allow(clippy::cast_precision_loss)]
        let pct = if p.total == 0 {
            0.0
        } else {
            sent as f64 / p.total as f64 * 100.0
        };
        let worst = {
            let samples = p.samples.lock().await;
            report::probe_rows(p.rules, &probe::summarise(&p.routes, &samples))
                .iter()
                .filter_map(|r| r.ratio)
                .max_by(f64::total_cmp)
        };
        let probe_p99 = worst.map_or_else(|| "n/a".to_string(), |r| format!("{r:.1}x"));
        let guard = p.guard_status.lock().await.clone();
        eprintln!(
            "[{pct:.0}%|REPLAY] sent={sent}/{} inflight={} errs={} probe_p99={probe_p99} guard={guard}",
            p.total,
            p.metrics.inflight.load(Ordering::SeqCst),
            p.metrics.errors.load(Ordering::SeqCst)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracked(set_text: &str, chunks: &[&str]) -> StreamTracker {
        let input = metrics::parse("t.toml", set_text);
        let set = metrics::validate(&[input]).expect("a valid set");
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

    fn set_of(text: &str) -> metrics::MetricSet {
        let input = metrics::parse("t.toml", text);
        metrics::validate(&[input]).expect("a valid set")
    }

    fn plain() -> StreamTracker {
        StreamTracker::new(&StreamDefs::new(&set_of(
            "[metrics]\nz = { timer = [\"sent\", \"end\"] }\n",
        )))
    }

    #[test]
    fn pairs_need_a_separator() {
        let ok = parse_pairs(&["a=b".to_string()], '=', "--ua").unwrap();
        assert_eq!(ok["a"], "b");
        assert!(parse_pairs(&["ab".to_string()], '=', "--ua").is_err());
        assert!(parse_pairs(&["=b".to_string()], '=', "--ua").is_err());
        let h = parse_pairs(&["X-Test: 1".to_string()], ':', "--header").unwrap();
        assert_eq!(h["X-Test"], "1");
    }

    #[test]
    fn origins_are_scheme_host_port() {
        assert_eq!(
            origin_of("http://127.0.0.1:8080/x").unwrap(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            origin_of("https://example.invalid").unwrap(),
            "https://example.invalid"
        );
        assert!(origin_of("ftp://example.invalid").is_err());
        assert!(origin_of("nonsense").is_err());
    }

    #[test]
    fn the_four_methods_map_to_their_own() {
        assert_eq!(method_of("GET"), reqwest::Method::GET);
        assert_eq!(method_of("HEAD"), reqwest::Method::HEAD);
        assert_eq!(method_of("POST"), reqwest::Method::POST);
        assert_eq!(method_of("OPTIONS"), reqwest::Method::OPTIONS);
    }

    fn header_map(pairs: &[(&str, &str)]) -> reqwest::header::HeaderMap {
        let mut map = reqwest::header::HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                reqwest::header::HeaderName::from_bytes(k.as_bytes()).expect("a header name"),
                reqwest::header::HeaderValue::from_str(v).expect("a header value"),
            );
        }
        map
    }

    #[test]
    fn a_header_source_reads_a_finite_number() {
        let set = set_of("[metrics]\nv = { value = [{ header = \"x-count\" }] }\n");
        let m = &set.metrics()[0];
        let headers = header_map(&[("x-count", "12")]);
        assert_eq!(value_of(m, Some(&headers), None, &plain()), Some(12.0));
        let padded = header_map(&[("x-count", " 12 ")]);
        assert_eq!(value_of(m, Some(&padded), None, &plain()), Some(12.0));
        let bad = header_map(&[("x-count", "soon")]);
        assert_eq!(value_of(m, Some(&bad), None, &plain()), None);
        let inf = header_map(&[("x-count", "inf")]);
        assert_eq!(value_of(m, Some(&inf), None, &plain()), None);
        let inf_upper = header_map(&[("x-count", "Infinity")]);
        assert_eq!(value_of(m, Some(&inf_upper), None, &plain()), None);
        let nan = header_map(&[("x-count", "NaN")]);
        assert_eq!(value_of(m, Some(&nan), None, &plain()), None);
        assert_eq!(value_of(m, Some(&header_map(&[])), None, &plain()), None);
        assert_eq!(value_of(m, None, None, &plain()), None);
    }

    #[test]
    fn a_body_json_source_reads_a_pointer_in_the_body() {
        let set =
            set_of("[metrics]\nv = { value = [{ body_json = \"/usage/completion_tokens\" }] }\n");
        let m = &set.metrics()[0];
        let parse = |text: &str| serde_json::from_str(text).ok();
        let body = parse(r#"{"usage":{"completion_tokens":42},"other":1}"#);
        assert_eq!(value_of(m, None, body.as_ref(), &plain()), Some(42.0));
        let string_value = parse(r#"{"usage":{"completion_tokens":"42"}}"#);
        assert_eq!(
            value_of(m, None, string_value.as_ref(), &plain()),
            None,
            "a string is not a number"
        );
        let null_value = parse(r#"{"usage":{"completion_tokens":null}}"#);
        assert_eq!(value_of(m, None, null_value.as_ref(), &plain()), None);
        let other = parse(r#"{"other":1}"#);
        assert_eq!(value_of(m, None, other.as_ref(), &plain()), None);
        assert_eq!(
            value_of(m, None, parse("not json").as_ref(), &plain()),
            None
        );
        assert_eq!(value_of(m, None, None, &plain()), None);
    }

    #[test]
    fn an_event_source_reads_first_last_and_sum() {
        let text = "[events]\nu = { sse_json = \"/usage\" }\n\n\
             [metrics]\nfirst = { value = [{ event = \"first:u\", json = \"/usage/n\" }] }\n\
             last = { value = [{ event = \"last:u\", json = \"/usage/n\" }] }\n\
             every = { value = [{ event = \"u\", json = \"/usage/n\" }] }\n";
        let set = set_of(text);
        let get = |n: &str| {
            set.metrics()
                .iter()
                .find(|m| m.name() == n)
                .unwrap()
                .clone()
        };
        let stream = tracked(
            text,
            &[
                "data: {\"usage\":{\"n\":3}}\n\n",
                "data: {\"usage\":{\"n\":4}}\n\n",
            ],
        );
        assert_eq!(value_of(&get("first"), None, None, &stream), Some(3.0));
        assert_eq!(value_of(&get("last"), None, None, &stream), Some(4.0));
        assert_eq!(
            value_of(&get("every"), None, None, &stream),
            Some(7.0),
            "the sum"
        );
        let stream = tracked(
            text,
            &[
                "data: {\"usage\":{}}\n\n",
                "data: {\"usage\":{\"n\":5}}\n\n",
                "data: {\"usage\":{\"n\":\"7\"}}\n\n",
                "data: {\"usage\":{\"n\":2}}\n\n",
            ],
        );
        assert_eq!(value_of(&get("first"), None, None, &stream), Some(5.0));
        assert_eq!(value_of(&get("last"), None, None, &stream), Some(2.0));
        assert_eq!(value_of(&get("every"), None, None, &stream), Some(7.0));
        let stream = tracked(text, &["data: [DONE]\n\n"]);
        assert_eq!(value_of(&get("first"), None, None, &stream), None);
        assert_eq!(value_of(&get("last"), None, None, &stream), None);
        assert_eq!(value_of(&get("every"), None, None, &stream), None);
    }

    #[test]
    fn a_value_list_takes_the_first_source_that_yields() {
        let set = set_of(
            "[events]\nu = { sse_json = \"/usage\" }\n\n\
             [metrics]\nv = { value = [{ header = \"x-gone\" }, \
             { body_json = \"/n\" }, { event = \"u\", json = \"/n\" }] }\n",
        );
        let m = &set.metrics()[0];
        let stream = tracked(
            "[events]\nu = { sse_json = \"/usage\" }\n",
            &["data: {\"usage\":{\"n\":9}}\n\n"],
        );
        let body: serde_json::Value = serde_json::from_str("{\"n\":6}").expect("json");
        assert_eq!(
            value_of(m, Some(&header_map(&[])), Some(&body), &stream),
            Some(6.0)
        );
        assert_eq!(value_of(m, Some(&header_map(&[])), None, &stream), None);
    }

    #[test]
    fn a_body_over_the_cap_yields_nothing_and_the_events_still_carry_numbers() {
        let set = set_of(
            "[events]\nu = { sse_json = \"/usage\" }\n\n\
             [metrics]\nv = { value = [{ body_json = \"/usage/completion_tokens\" }, \
             { event = \"u\", json = \"/usage/completion_tokens\" }] }\n",
        );
        let m = &set.metrics()[0];
        let text = "[events]\nu = { sse_json = \"/usage\" }\n\n\
             [metrics]\nv = { value = [{ event = \"u\", json = \"/usage/completion_tokens\" }] }\n";
        let stream = tracked(text, &["data: {\"usage\":{\"completion_tokens\":5}}\n\n"]);
        assert_eq!(value_of(m, None, None, &stream), Some(5.0));
        let body: serde_json::Value =
            serde_json::from_str("{\"usage\":{\"completion_tokens\":3}}").expect("json");
        assert_eq!(value_of(m, None, Some(&body), &stream), Some(3.0));
    }

    #[test]
    fn the_body_is_only_buffered_for_a_body_json_source() {
        let with = set_of("[metrics]\nv = { value = [{ body_json = \"/n\" }] }\n");
        assert!(with.metrics().iter().any(|m| {
            m.value_sources()
                .iter()
                .any(|s| matches!(s, metrics::ValueSource::BodyJson(_)))
        }));
        let mode = set_of(metrics::mode_text("llm-openai").expect("the mode"));
        assert!(
            mode.metrics().iter().any(|m| m
                .value_sources()
                .iter()
                .any(|s| matches!(s, metrics::ValueSource::BodyJson(_)))),
            "llm-openai has a body_json source"
        );
        let without = set_of("[metrics]\nv = { value = [{ header = \"x-n\" }] }\n");
        assert!(!without.metrics().iter().any(|m| {
            m.value_sources()
                .iter()
                .any(|s| matches!(s, metrics::ValueSource::BodyJson(_)))
        }));
    }

    #[test]
    fn a_run_limit_parses_against_its_set() {
        let set = set_of(
            "[events]\ntok = { chunk = true }\n\n\
             [metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n\
             tps = { count = \"tok\" }\n",
        );
        let ok = parse_run_limit("total:p99=500", "--max", LimitDir::Max, &set)
            .expect("a well-formed limit");
        assert_eq!(ok.metric, "total");
        assert_eq!(ok.stat, "p99");
        assert_eq!(ok.value, 500.0);
        assert_eq!(ok.dir, LimitDir::Max);
        let ok = parse_run_limit("tps:mean=20", "--min", LimitDir::Min, &set).expect("a floor");
        assert_eq!(ok.dir, LimitDir::Min);
        assert!(parse_run_limit("total-p99=5", "--max", LimitDir::Max, &set).is_err());
        assert!(parse_run_limit("no-such:p99=5", "--max", LimitDir::Max, &set).is_err());
        assert!(parse_run_limit("total:p999=5", "--max", LimitDir::Max, &set).is_err());
        assert!(parse_run_limit("total:p99=abc", "--max", LimitDir::Max, &set).is_err());
        assert!(parse_run_limit("total:p99=inf", "--max", LimitDir::Max, &set).is_err());
        let err = parse_run_limit("ghost:p50=1", "--min", LimitDir::Min, &set)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--min"), "{err}");
        let err = parse_run_limit("total:p999=1", "--max", LimitDir::Max, &set)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--max"), "{err}");
    }

    fn folded(set: &metrics::MetricSet, outcomes: Vec<Outcome>) -> RunStats {
        let mut stats = RunStats::new(set);
        for o in outcomes {
            stats.fold(&o);
        }
        stats
    }

    #[test]
    fn the_ramp_stays_out_of_the_folded_statistics() {
        let set = set_of(
            "[events]\ntok = { chunk = true }\n\n\
             [metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n\
             itl = { gaps = \"tok\" }\n",
        );
        let mk = |in_ramp: bool, total: Option<f64>| Outcome {
            metric_values: vec![total, None],
            gaps: vec![(vec![5.0], 2)],
            scheduled_ts: 0.0,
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
            in_ramp,
            corpus_status: None,
            index: 0,
        };
        let stats = folded(
            &set,
            vec![
                mk(true, Some(1.0)),
                mk(true, None),
                mk(false, Some(7.0)),
                mk(false, None),
            ],
        );
        let rows = collect::metric_row_set(&set, &stats, 1.0, &[]);
        assert_eq!(
            (rows[0].samples, rows[0].missing),
            (1, 1),
            "only the main window"
        );
        assert_eq!(report::stat_of(&rows[0], "max"), Some(7.0));
        assert_eq!(
            (rows[1].samples, rows[1].missing),
            (2, 0),
            "ramp gaps left out"
        );
    }

    #[test]
    fn a_limit_statistic_outside_the_report_list_is_computed_and_shown() {
        let set =
            set_of("[metrics]\ntotal = { timer = [\"sent\", \"end\"], report = [\"p50\"] }\n");
        let limits = vec![MetricLimit {
            metric: "total".to_string(),
            stat: "min".to_string(),
            dir: LimitDir::Max,
            value: 1.0,
        }];
        let empty = || Outcome {
            metric_values: Vec::new(),
            gaps: Vec::new(),
            scheduled_ts: 0.0,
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
            in_ramp: false,
            corpus_status: None,
            index: 0,
        };
        let mut first = empty();
        first.metric_values = vec![Some(12.0)];
        let mut second = empty();
        second.metric_values = vec![Some(20.0)];
        let stats = folded(&set, vec![first, second]);
        let rows = collect::metric_row_set(&set, &stats, 1.0, &limits);
        let total = &rows[0];
        let get = |s: &str| report::stat_of(total, s);
        assert_eq!(get("p50"), Some(20.0), "the set's own statistic");
        assert_eq!(get("min"), Some(12.0), "computed for the limit, then shown");
    }

    #[test]
    fn a_limit_statistic_reads_sorted_samples() {
        let set =
            set_of("[metrics]\ntotal = { timer = [\"sent\", \"end\"], report = [\"p50\"] }\n");
        let limits = vec![
            MetricLimit {
                metric: "total".to_string(),
                stat: "min".to_string(),
                dir: LimitDir::Max,
                value: 100.0,
            },
            MetricLimit {
                metric: "total".to_string(),
                stat: "max".to_string(),
                dir: LimitDir::Max,
                value: 100.0,
            },
        ];
        let mk = |v: f64| Outcome {
            metric_values: vec![Some(v)],
            gaps: Vec::new(),
            scheduled_ts: 0.0,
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
            in_ramp: false,
            corpus_status: None,
            index: 0,
        };
        let stats = folded(&set, vec![mk(20.0), mk(5.0), mk(10.0)]);
        let rows = collect::metric_row_set(&set, &stats, 1.0, &limits);
        let total = &rows[0];
        let get = |s: &str| report::stat_of(total, s);
        assert_eq!(get("p50"), Some(10.0), "the set's own statistic");
        assert_eq!(get("min"), Some(5.0), "the limit's min reads sorted");
        assert_eq!(get("max"), Some(20.0), "the limit's max reads sorted");
    }

    #[test]
    fn a_gaps_limit_outside_the_report_list_is_computed_from_the_pool() {
        let set = set_of(
            "[events]\ntok = { chunk = true }\n\n\
             [metrics]\nitl = { gaps = \"tok\", report = [\"p50\"] }\n",
        );
        let limits = vec![MetricLimit {
            metric: "itl".to_string(),
            stat: "p90".to_string(),
            dir: LimitDir::Max,
            value: 1000.0,
        }];
        let outcome = Outcome {
            metric_values: Vec::new(),
            gaps: vec![(vec![10.0, 30.0], 3)],
            scheduled_ts: 0.0,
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
            in_ramp: false,
            corpus_status: None,
            index: 0,
        };
        let stats = folded(&set, vec![outcome]);
        let rows = collect::metric_row_set(&set, &stats, 1.0, &limits);
        let itl = &rows[0];
        let get = |s: &str| report::stat_of(itl, s);
        let p50 = get("p50").expect("a p50");
        assert!((p50 - 10.0).abs() < 0.1, "the set's own statistic: {p50}");
        let p90 = get("p90").expect("a p90");
        assert!(
            (p90 - 30.0).abs() < 0.1,
            "the limit's p90 comes from the pool's histogram: {p90}"
        );
    }

    #[test]
    fn ratios_divide_in_dependency_order() {
        let set = set_of(
            "[events]\ntok = { chunk = true }\n\n\
             [metrics]\ntokens = { count = \"tok\" }\n\
             decode = { timer = [\"first:tok\", \"end\"] }\n\
             tps = { ratio = [\"tokens\", \"decode\"] }\n\
             sq = { ratio = [\"tps\", \"tps\"] }\n",
        );
        let names: Vec<String> = set.metrics().iter().map(|m| m.name().to_string()).collect();
        let slot = |n: &str| names.iter().position(|x| x == n).unwrap();

        let mut values: Vec<Option<f64>> = vec![None; names.len()];
        values[slot("tokens")] = Some(500.0);
        values[slot("decode")] = Some(2000.0);
        fill_ratios(&set, &mut values, true);
        assert_eq!(
            values[slot("tps")],
            Some(250.0),
            "a timer counts in seconds"
        );
        assert_eq!(values[slot("sq")], Some(1.0), "a ratio of a ratio");

        let mut values: Vec<Option<f64>> = vec![None; names.len()];
        values[slot("tokens")] = Some(500.0);
        values[slot("decode")] = Some(0.0);
        fill_ratios(&set, &mut values, true);
        assert_eq!(values[slot("tps")], None);
        assert_eq!(values[slot("sq")], None);

        let mut values: Vec<Option<f64>> = vec![None; names.len()];
        values[slot("decode")] = Some(2.0);
        fill_ratios(&set, &mut values, true);
        assert_eq!(values[slot("tps")], None, "no numerator");
        assert_eq!(values[slot("sq")], None);

        let mut values: Vec<Option<f64>> = vec![None; names.len()];
        values[slot("tokens")] = Some(500.0);
        values[slot("decode")] = Some(2000.0);
        fill_ratios(&set, &mut values, false);
        assert_eq!(
            values[slot("tps")],
            None,
            "a ratio is a sample only on a completed response"
        );
        assert_eq!(values[slot("sq")], None);
    }
}
