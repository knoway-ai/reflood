use std::path::{Path, PathBuf};

fn example() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/small.jsonl")
}

struct WorkDir(PathBuf);

impl std::ops::Deref for WorkDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for WorkDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn workdir(name: &str) -> WorkDir {
    let dir = std::env::temp_dir().join(format!("reflood-cli-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create work dir");
    WorkDir(dir)
}

fn reflood(args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_reflood"))
        .args(args)
        .output()
        .expect("run reflood")
}

#[test]
fn a_dry_run_sends_nothing_and_prints_the_plan() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--dry-run",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("clients: 4 in the window, 4 in the whole corpus"),
        "{text}"
    );
    assert!(text.contains("records: 60"), "{text}");
    assert!(text.contains("dry run: nothing was sent"), "{text}");
}

#[test]
fn metric_limits_are_checked_at_startup_in_a_dry_run() {
    let corpus = example();
    let base = [
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
    ];
    let try_flag = |flag: &str, spec: &str| {
        let mut args: Vec<String> = base.iter().map(ToString::to_string).collect();
        args.push(flag.to_string());
        args.push(spec.to_string());
        args.push("--dry-run".to_string());
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        reflood(&refs)
    };

    let out = try_flag("--max", "no-such:p50=1");
    assert_eq!(out.status.code(), Some(2), "a bad metric is a usage error");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--max"), "{err}");
    assert!(err.contains("no-such"), "{err}");
    assert!(err.contains("total"), "the set's metrics are listed: {err}");

    let out = try_flag("--min", "total:p999=1");
    assert_eq!(
        out.status.code(),
        Some(2),
        "a bad statistic is a usage error"
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--min"), "{err}");
    assert!(err.contains("p999"), "{err}");

    for bad in ["abc", "inf", "nan", ""] {
        let out = try_flag("--max", &format!("total:p99={bad}"));
        assert_eq!(out.status.code(), Some(2), "--max total:p99={bad}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("--max"));
    }

    let mut args = base.to_vec();
    args.extend([
        "--max",
        "total:p99=500",
        "--min",
        "total:p99=0",
        "--dry-run",
    ]);
    let out = reflood(&args);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn a_zero_speed_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--speed",
        "0",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--speed"));
}

#[test]
fn a_zero_idle_pool_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--pool-max-idle-per-host",
        "0",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--pool-max-idle-per-host"));
}

#[test]
fn a_zero_cap_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--max-in-flight",
        "0",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--max-in-flight"));
}

#[test]
fn a_warm_up_above_the_pool_size_is_a_usage_error() {
    let corpus = example();
    for dry in [true, false] {
        let mut args = vec![
            "run",
            "--corpus",
            corpus.to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            "--pool-max-idle-per-host",
            "2",
            "--warm-connections",
            "3",
        ];
        if dry {
            args.push("--dry-run");
        }
        let out = reflood(&args);
        assert_eq!(out.status.code(), Some(2), "dry run: {dry}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("--warm-connections 3 is above --pool-max-idle-per-host 2"),
            "{err}"
        );
    }
}

#[test]
fn a_bad_ramp_is_a_usage_error() {
    for bad in [
        "--ramp-secs=-1",
        "--ramp-secs=abc",
        "--ramp-secs=nan",
        "--ramp-secs=inf",
        "--ramp-secs=1e300",
    ] {
        let out = reflood(&[
            "run",
            "--corpus",
            example().to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            bad,
            "--dry-run",
        ]);
        assert_eq!(out.status.code(), Some(2), "{bad}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("--ramp-secs"),
            "{bad}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn a_ramp_that_covers_the_whole_window_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--ramp-secs",
        "20",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("--ramp-secs 20 covers the whole window"),
        "{err}"
    );
    assert!(err.contains("the ramp lasts 20 s"), "{err}");
    assert!(err.contains("the window lasts 5.900 s of replay"), "{err}");
}

#[test]
fn a_dry_run_prints_the_ramp() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--ramp-secs",
        "4",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("ramp:    4 s, "), "{stdout}");
    assert!(stdout.contains("the replay takes 2 s longer"), "{stdout}");
}

#[test]
fn a_missing_base_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--label",
        "x",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--base"), "{err}");
}

#[test]
fn an_rfc3339_stamp_without_an_offset_is_rejected() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--from",
        "2026-01-01T00:00:00",
        "--to",
        "2026-01-01T01:00:00Z",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("`2026-01-01T00:00:00` is not RFC 3339 with a UTC offset"),
        "{err}"
    );
}

#[test]
fn an_empty_window_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--from",
        "2030-01-01T00:00:00Z",
        "--to",
        "2030-01-01T01:00:00Z",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("no record falls inside"), "{err}");
}

fn dry_run_with(extra: &[&str]) -> std::process::Output {
    let corpus = example();
    let mut args = vec![
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--dry-run",
    ];
    args.extend_from_slice(extra);
    reflood(&args)
}

#[test]
fn a_window_together_with_from_and_to_is_a_usage_error() {
    let range = [
        "--from",
        "2026-01-01T00:00:00Z",
        "--to",
        "2026-01-01T01:00:00Z",
    ];
    let out = dry_run_with(&range);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut both = range.to_vec();
    both.extend(["--window", "peak-hour"]);
    let out = dry_run_with(&both);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--window"));
}

#[test]
fn a_zero_period_or_timeout_is_a_usage_error() {
    for flag in [
        "--probe-every-secs",
        "--guard-window-secs",
        "--request-timeout-secs",
        "--probe-timeout-secs",
    ] {
        let out = dry_run_with(&[flag, "0"]);
        assert_eq!(out.status.code(), Some(2), "{flag}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(flag), "{flag}: {err}");
        assert_eq!(dry_run_with(&[flag, "1"]).status.code(), Some(0), "{flag}");
    }
}

#[test]
fn a_speed_that_puts_a_record_out_of_reach_is_a_usage_error() {
    let out = dry_run_with(&["--speed", "1e-19"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--speed"));
}

#[test]
fn a_guard_url_and_a_guard_metric_need_each_other() {
    let out = dry_run_with(&[
        "--guard-url",
        "http://127.0.0.1:9/metrics",
        "--guard-min-per-window",
        "1",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--guard-metric"), "{err}");

    let out = dry_run_with(&["--guard-metric", "work_total"]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--guard-url"), "{err}");

    let out = dry_run_with(&[
        "--guard-url",
        "http://127.0.0.1:9/metrics",
        "--guard-metric",
        "work_total",
        "--guard-min-per-window",
        "1",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn a_run_that_cannot_start_leaves_the_output_directory_alone() {
    let out = workdir("untouched");
    let old = [
        "requests.csv",
        "report.md",
        "report.json",
        "probe.csv",
        "guard.csv",
    ];
    for name in old {
        std::fs::write(out.join(name), "old").expect("write an old file");
    }
    let corpus = example();
    let missing = out.join("no-routes.tsv");
    for extra in [
        ["--source-range", "192.0.2.0/30"],
        ["--probe-routes", missing.to_str().unwrap()],
    ] {
        let mut args = vec![
            "run",
            "--corpus",
            corpus.to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            "--out",
            out.to_str().unwrap(),
            "--control-passes",
            "0",
        ];
        args.extend(extra);
        let res = reflood(&args);
        assert_eq!(res.status.code(), Some(2), "{extra:?}");
        for name in old {
            let text = std::fs::read_to_string(out.join(name)).expect("the old file stays");
            assert_eq!(text, "old", "{extra:?}: {name}");
        }
        args.push("--dry-run");
        assert_eq!(reflood(&args).status.code(), Some(2), "dry run {extra:?}");
    }
}

#[test]
fn peak_prints_the_busiest_hour() {
    let out = reflood(&["peak", "--corpus", example().to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("peak hour:"), "{text}");
    assert!(text.contains("requests:     60"), "{text}");
    assert!(text.contains("4 in the whole corpus"), "{text}");
}

#[test]
fn the_metrics_flag_is_checked_at_startup() {
    let dir = workdir("metrics");
    let good = dir.join("good.toml");
    std::fs::write(
        &good,
        "[metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n",
    )
    .expect("write good");
    let bad = dir.join("bad.toml");
    std::fs::write(&bad, "[metrics]\noops = { timer = [\"sent\", \"nope\"] }\n")
        .expect("write bad");

    for mode in ["llm-openai", "llm-anthropic"] {
        let out = reflood(&[
            "run",
            "--corpus",
            example().to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            "--metrics",
            mode,
            "--dry-run",
        ]);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{mode} runs in a dry run: stderr {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains("metric:    output_tokens"), "{text}");
        assert!(text.contains("metric:    tokens_per_s"), "{text}");
    }

    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--metrics",
        bad.to_str().unwrap(),
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("unknown event `nope`"), "{err}");

    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--metrics",
        good.to_str().unwrap(),
        "--dry-run",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("metric:    total"), "{text}");
    assert!(text.contains("dry run: nothing was sent"), "{text}");
}

#[test]
fn a_guard_url_that_is_not_a_metrics_endpoint_is_a_usage_error() {
    let corpus = example();
    for dry in [false, true] {
        let mut args = vec![
            "run",
            "--corpus",
            corpus.to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            "--guard-url",
            "http://127.0.0.1:9/notmetrics",
            "--guard-metric",
            "work_total",
            "--guard-min-per-window",
            "1",
            "--control-passes",
            "1",
        ];
        if dry {
            args.push("--dry-run");
        }
        let out = reflood(&args);
        assert_eq!(out.status.code(), Some(2), "dry run: {dry}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("must end in /metrics"),
            "dry run: {dry}: {err}"
        );
    }
}

#[test]
fn a_guard_url_without_a_floor_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--guard-url",
        "http://127.0.0.1:9/metrics",
        "--dry-run",
    ]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "a guard with no floor checks nothing"
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--guard-min-per-window"), "{err}");
    assert!(err.contains("--no-guard"), "{err}");
}

#[test]
fn a_floor_with_no_guard_url_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--guard-min-per-window",
        "100",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("--guard-min-per-window needs at least one --guard-url"),
        "{err}"
    );
}

#[test]
fn a_floor_together_with_no_guard_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--guard-url",
        "http://127.0.0.1:9/metrics",
        "--guard-min-per-window",
        "100",
        "--no-guard",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("--guard-min-per-window and --no-guard cannot both be given"),
        "{err}"
    );
}

#[test]
fn a_guard_url_with_no_guard_needs_no_metric() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--guard-url",
        "http://127.0.0.1:9/metrics",
        "--no-guard",
        "--dry-run",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn a_bad_base_url_is_a_usage_error_even_in_a_dry_run() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "ftp://example.invalid",
        "--label",
        "x",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--base"));
}

#[test]
fn metrics_show_prints_a_mode_verbatim() {
    let out = reflood(&["metrics", "show", "http"]);
    assert_eq!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stdout);
    let file = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/modes/http.toml");
    let expected = std::fs::read_to_string(file).unwrap();
    assert_eq!(text, expected, "show prints the embedded file unchanged");
}

#[test]
fn metrics_show_of_an_unknown_mode_lists_the_modes() {
    let out = reflood(&["metrics", "show", "no-such-mode"]);
    assert_eq!(out.status.code(), Some(2), "a usage error, not a crash");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("no-such-mode"), "{err}");
    assert!(
        err.contains("llm-openai"),
        "the list shows the modes: {err}"
    );
    assert!(
        err.contains("llm-anthropic") && err.contains("http"),
        "{err}"
    );
}

#[test]
fn metrics_check_accepts_a_good_file() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/modes/llm-openai.toml");
    let out = reflood(&["metrics", "check", path.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("ttft"), "{text}");
    assert!(text.contains("every name checked"), "{text}");
}

#[test]
fn metrics_check_prints_every_error_of_a_bad_file() {
    let dir = workdir("check");
    let file = dir.join("bad.toml");
    std::fs::write(
        &file,
        "[metrics]\na = { count = \"sent\", nonsense = 1 }\nb = { report = [\"p50\"] }\n",
    )
    .unwrap();
    let out = reflood(&["metrics", "check", file.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("unknown key `nonsense`"), "{err}");
    assert!(err.contains("wants exactly one kind key, got 0"), "{err}");
    assert!(err.contains("2 problems"), "both are counted: {err}");
}

#[test]
fn a_label_that_cannot_be_a_header_value_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "bad\nlabel",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--label"), "{err}");
}

#[test]
fn a_header_value_that_cannot_be_a_header_value_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--header",
        "X-Bad:no\ngood",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--header"), "{err}");
}

#[test]
fn a_ua_that_cannot_be_a_header_value_is_a_usage_error() {
    let out = reflood(&[
        "run",
        "--corpus",
        example().to_str().unwrap(),
        "--base",
        "http://127.0.0.1:1",
        "--label",
        "x",
        "--ua",
        "browser=no\ngood",
        "--dry-run",
    ]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--ua"), "{err}");
}

#[test]
fn gen_writes_plain_and_zst_output_that_read_back() {
    let dir = workdir("gen");
    let template = dir.join("template.jsonl");
    std::fs::write(
        &template,
        concat!(
            "{\"method\":\"GET\",\"uri\":\"/v1/models\"}\n",
            "{\"method\":\"POST\",\"uri\":\"/v1/chat/completions\",\"ua_class\":\"openai-other\",",
            "\"headers\":{\"x-test\":\"1\"},\"weight\":2,\"body\":{\"model\":\"gpt\",\"n\":1}}\n"
        ),
    )
    .expect("write template");
    let plain = dir.join("out.jsonl");
    let zst = dir.join("out.jsonl.zst");

    for out in [&plain, &zst] {
        let o = reflood(&[
            "gen",
            "--template",
            template.to_str().unwrap(),
            "--rate",
            "10",
            "--duration",
            "3",
            "--out",
            out.to_str().unwrap(),
        ]);
        assert_eq!(
            o.status.code(),
            Some(0),
            "stderr: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        let text = String::from_utf8_lossy(&o.stdout);
        assert!(text.contains("wrote 30 records"), "{text}");
    }

    let text = std::fs::read_to_string(&plain).expect("read plain");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 30, "10 per second, offsets 0, 0.1 … 2.9");
    for line in &lines {
        let r: serde_json::Value = serde_json::from_str(line).expect("one JSON record");
        assert_eq!(r["duration"], 0.0, "{line}");
        assert!(
            r.get("status").is_none() && r.get("size").is_none(),
            "{line}"
        );
    }

    let file = std::fs::File::open(&zst).expect("open zst");
    let dec = zstd::stream::read::Decoder::new(file).expect("zstd decoder");
    let decoded = std::io::read_to_string(std::io::BufReader::new(dec)).expect("decode");
    assert_eq!(
        decoded.lines().count(),
        30,
        "the same 30 records, compressed"
    );

    for corpus in [&plain, &zst] {
        let o = reflood(&[
            "run",
            "--corpus",
            corpus.to_str().unwrap(),
            "--base",
            "http://127.0.0.1:1",
            "--label",
            "x",
            "--dry-run",
        ]);
        assert_eq!(
            o.status.code(),
            Some(0),
            "stderr: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        let text = String::from_utf8_lossy(&o.stdout);
        assert!(text.contains("records: 30"), "{text}");
        assert!(text.contains("dry run: nothing was sent"), "{text}");
    }
}

#[test]
fn gen_a_non_finite_start_ts_is_a_usage_error() {
    let dir = workdir("gen3");
    let template = dir.join("t.jsonl");
    std::fs::write(&template, "{\"method\":\"GET\",\"uri\":\"/\"}\n").expect("write template");
    let out = dir.join("o.jsonl");
    for bad in ["nan", "inf", "-inf", "-1"] {
        // `--start-ts=<bad>` as one argument: a bare `-inf` would read as a flag.
        let flag = format!("--start-ts={bad}");
        let o = reflood(&[
            "gen",
            "--template",
            template.to_str().unwrap(),
            "--rate",
            "10",
            "--duration",
            "1",
            &flag,
            "--out",
            out.to_str().unwrap(),
        ]);
        assert_eq!(o.status.code(), Some(2), "--start-ts {bad} must be refused");
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(err.contains("--start-ts"), "{err}");
        assert!(!out.exists(), "nothing written for --start-ts {bad}");
    }
}

#[test]
fn gen_problems_are_usage_errors_that_name_the_line() {
    let dir = workdir("gen2");
    let template = dir.join("two.jsonl");
    std::fs::write(
        &template,
        "{\"method\":\"GET\",\"uri\":\"/a\"}\n{\"method\":\"DELETE\",\"uri\":\"/b\"}\n",
    )
    .expect("write template");
    let out = dir.join("o.jsonl");

    let o = reflood(&[
        "gen",
        "--template",
        template.to_str().unwrap(),
        "--rate",
        "10",
        "--duration",
        "1",
        "--out",
        out.to_str().unwrap(),
    ]);
    assert_eq!(o.status.code(), Some(2));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains(":2"), "the line is named: {err}");
    assert!(err.contains("two.jsonl"), "{err}");
    assert!(!out.exists(), "a usage error creates no output file");

    let o = reflood(&[
        "gen",
        "--template",
        template.to_str().unwrap(),
        "--rate",
        "10",
        "--duration",
        "1",
        "--arrival",
        "burst",
        "--out",
        out.to_str().unwrap(),
    ]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("--arrival"));

    let o = reflood(&[
        "gen",
        "--template",
        template.to_str().unwrap(),
        "--rate",
        "0",
        "--duration",
        "1",
        "--out",
        out.to_str().unwrap(),
    ]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("--rate"));
}

fn compare_fixtures(tag: &str) -> (WorkDir, PathBuf, PathBuf) {
    let dir = workdir(&format!("compare-{tag}"));
    let report = |calls: u64, errors: u64, total_p50: f64| -> String {
        format!(
            r#"{{"verdict":"PASS","reason":"every rule held",
"manifest":{{"label":"L","base":"http://127.0.0.1:8080","window":"w",
"window_from":0,"window_to":1,"speed":1,"corpus_path":"c.jsonl",
"corpus_sha256":"abc","reflood_version":"0.1.0",
"started_utc":"2026-01-01 14:00:00","ended_utc":"2026-01-01 15:00:00",
"client_count":1,"source_range":null}},
"summary":{{"duration_secs":1,"control_secs":0,"replay_secs":1,
"corpus_lines":1,"physical_calls":{calls},"dropped":0,"max_inflight":1,
"send_lag_p99_ms":10,"open_fds":0,"errors":{errors},"replay_5xx":0,
"corpus_5xx":0,"probe_ticks_dropped":0,"corpus_malformed":0,
"corpus_skipped_method":0}},
"ua":[],
"slow_path":{{"prefix":null,"n":0,"p50_ms":null,"max_ms":null,"note":""}},
"probe":[],"guard":[],"rules":[],
"rule_config":{{"probe_ratio":3,"probe_floor_ms":100,"slow_p50_ms":1000,
"slow_max_ms":10000,"lag_p99_ms":100}},
"metrics":[{{"name":"total","kind":"timer","unit":"ms","samples":1,
"missing":0,"stats":[{{"stat":"p50","value":{total_p50}}}]}}]}}"#
        )
    };
    let a = dir.join("a.json");
    let b_dir = dir.join("b");
    std::fs::write(&a, report(100, 0, 100.0)).unwrap();
    std::fs::create_dir_all(&b_dir).unwrap();
    std::fs::write(b_dir.join("report.json"), report(106, 1, 115.0)).unwrap();
    (dir, a, b_dir)
}

#[test]
fn compare_accepts_a_directory_and_a_file_path() {
    let (_dir, a, b) = compare_fixtures("paths");
    let out = reflood(&["compare", a.to_str().unwrap(), b.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("## Metrics"), "{text}");
    assert!(text.contains("115"), "{text}");
    assert!(text.contains("1.15"), "{text}");
}

#[test]
fn compare_json_parses_back() {
    let (_dir, a, b) = compare_fixtures("json");
    let out = reflood(&[
        "compare",
        "--json",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    let value: serde_json::Value = serde_json::from_str(&text).expect("one JSON document");
    let metrics = value["metrics"].as_array().expect("a metrics list");
    assert_eq!(metrics.len(), 1, "{text}");
    assert_eq!(metrics[0]["metric"], "total");
    assert_eq!(metrics[0]["a"], 100.0);
    assert_eq!(metrics[0]["b"], 115.0);
    assert_eq!(metrics[0]["diff"], 15.0);
    assert_eq!(metrics[0]["ratio"], 1.15);
    let counters = value["counters"].as_array().expect("a counters list");
    let errors = counters
        .iter()
        .find(|c| c["name"] == "errors")
        .expect("an errors row");
    assert_eq!(errors["diff"].as_f64(), Some(1.0));
}

#[test]
fn compare_exit_codes_for_limits_and_unknown_names() {
    let (_dir, a, b) = compare_fixtures("codes");
    let out = reflood(&[
        "compare",
        "--max-added",
        "total:p50=10",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1), "a broken limit fails");
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("limit broken"), "{text}");
    let out = reflood(&[
        "compare",
        "--max-added",
        "total:p50=20",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(0));
    let out = reflood(&[
        "compare",
        "--max-added",
        "no-such:p50=10",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(2));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("no-such"), "{text}");
    let out = reflood(&[
        "compare",
        "--max-added",
        "total:p999=10",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(2));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("in neither report"), "{text}");
    let out = reflood(&[
        "compare",
        "--max-added",
        "total:p50=abc",
        a.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(2));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("total:p50=abc"), "{text}");
    let out = reflood(&["compare", a.to_str().unwrap(), "/no/such/report.json"]);
    assert_eq!(out.status.code(), Some(2));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("/no/such/report.json"), "{text}");
}

#[test]
fn compare_a_limit_on_a_one_sided_statistic_is_broken() {
    let (dir, a, _b) = compare_fixtures("onesided");
    let b_json = dir.join("b.json");
    let b_report = std::fs::read_to_string(dir.join("b/report.json")).unwrap();
    let extra = r#""metrics":[{"name":"extra","kind":"timer","unit":"ms","samples":1,"missing":0,"stats":[{"stat":"p50","value":9}]},{"name":"total""#;
    let patched = b_report.replace(r#""metrics":[{"name":"total""#, extra);
    assert_ne!(patched, b_report, "the patch found its anchor");
    std::fs::write(&b_json, patched).unwrap();
    let out = reflood(&[
        "compare",
        "--max-added",
        "extra:p50=1",
        a.to_str().unwrap(),
        b_json.to_str().unwrap(),
    ]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "a limit that cannot be evaluated never passes; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("extra:p50 not measured in A"), "{text}");
    let out = reflood(&["compare", a.to_str().unwrap(), b_json.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    let extra_row = text
        .lines()
        .find(|l| l.contains("| extra |"))
        .expect("an extra row");
    assert!(extra_row.contains("only in B"), "{extra_row}");
}

#[test]
fn compare_a_kind_mismatch_is_not_comparable() {
    let (dir, a, b) = compare_fixtures("notcomp");
    let a_json = dir.join("a2.json");
    let a_report = std::fs::read_to_string(&a).unwrap();
    let patched = a_report.replace(r#""kind":"timer""#, r#""kind":"count""#);
    std::fs::write(&a_json, patched).unwrap();
    let out = reflood(&["compare", a_json.to_str().unwrap(), b.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("not comparable"), "{text}");
    assert!(text.contains("count"), "{text}");
    let out = reflood(&[
        "compare",
        "--max-added",
        "total:p50=5",
        a_json.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("not comparable"), "{text}");
}

#[test]
fn compare_a_non_pass_verdict_warns_and_reaches_the_json() {
    let (dir, a, b) = compare_fixtures("verdict");
    let a_json = dir.join("a3.json");
    let a_report = std::fs::read_to_string(&a).unwrap();
    let patched = a_report
        .replace(r#""verdict":"PASS""#, r#""verdict":"FAIL""#)
        .replace(
            r#""reason":"every rule held""#,
            r#""reason":"probe / p99 3.4x control median""#,
        );
    std::fs::write(&a_json, patched).unwrap();
    let out = reflood(&["compare", a_json.to_str().unwrap(), b.to_str().unwrap()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    let first = text.lines().next().unwrap_or_default();
    assert!(first.contains("WARNING"), "first line: {first}");
    assert!(first.contains("run A"), "{first}");
    assert!(first.contains("FAIL"), "{first}");
    assert!(first.contains("probe / p99"), "{first}");
    let out = reflood(&[
        "compare",
        "--json",
        a_json.to_str().unwrap(),
        b.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(0));
    let value: serde_json::Value =
        serde_json::from_str(&String::from_utf8_lossy(&out.stdout)).expect("one JSON document");
    assert_eq!(value["a"]["verdict"], "FAIL");
    assert_eq!(value["a"]["reason"], "probe / p99 3.4x control median");
    assert_eq!(value["b"]["verdict"], "PASS");
    assert_eq!(value["b"]["reason"], "every rule held");
    assert!(
        value["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("FAIL"))
    );
}
