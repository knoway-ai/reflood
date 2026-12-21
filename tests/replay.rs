#[path = "mock_server.rs"]
mod mock_server;

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use mock_server::Mock;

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
    let dir = std::env::temp_dir().join(format!("reflood-it-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create work dir");
    WorkDir(dir)
}

fn line(ts: f64, client: &str, uri: &str, method: &str, status: u16) -> String {
    format!(
        "{{\"ts\":{ts},\"duration\":0.01,\"method\":\"{method}\",\"uri\":{},\"status\":{status},\"size\":3,\"client\":\"{client}\",\"ua_class\":\"browser\"}}",
        serde_json::to_string(uri).expect("encode uri")
    )
}

fn line_with_body_and_headers(ts: f64, client: &str, uri: &str, body: &str) -> String {
    format!(
        "{{\"ts\":{ts},\"duration\":0.01,\"method\":\"POST\",\"uri\":{},\"status\":200,\"size\":3,\"client\":\"{client}\",\"ua_class\":\"browser\",\"headers\":{{\"X-Record\":\"from-corpus\",\"X-Both\":\"corpus\"}},\"body\":{body}}}",
        serde_json::to_string(uri).expect("encode uri")
    )
}

fn write_corpus(dir: &Path, lines: &[String]) -> PathBuf {
    let p = dir.join("corpus.jsonl");
    std::fs::write(&p, lines.join("\n") + "\n").expect("write corpus");
    p
}

fn write_routes(dir: &Path, routes: &[&str]) -> PathBuf {
    let p = dir.join("routes.tsv");
    std::fs::write(&p, routes.join("\n") + "\n").expect("write routes");
    p
}

async fn reflood(args: &[&str]) -> std::process::Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_reflood"))
        .args(args)
        .output()
        .await
        .expect("run reflood")
}

fn csv_rows(dir: &Path, name: &str) -> Vec<Vec<String>> {
    let text = std::fs::read_to_string(dir.join(name)).expect("read csv");
    text.lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .map(|l| {
            let mut cells = Vec::new();
            let mut cur = String::new();
            let mut quoted = false;
            let mut chars = l.chars().peekable();
            while let Some(c) = chars.next() {
                match c {
                    '"' if quoted && chars.peek() == Some(&'"') => {
                        cur.push('"');
                        chars.next();
                    }
                    '"' => quoted = !quoted,
                    ',' if !quoted => cells.push(std::mem::take(&mut cur)),
                    other => cur.push(other),
                }
            }
            cells.push(cur);
            cells
        })
        .collect()
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_arrive_from_two_source_addresses() {
    let mock = Mock::start().await;
    let dir = workdir("peers");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/fast", "GET", 200),
            line(1000.2, "c-two", "/fast", "GET", 200),
            line(1000.4, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let status = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "peers",
        "--out",
        out.to_str().unwrap(),
        "--source-range",
        "127.0.0.0/24",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert!(
        status.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&status.stderr)
    );

    let hits = mock.state.hits_for("/fast").await;
    let mut peers: Vec<String> = hits.iter().map(|h| h.peer.clone()).collect();
    peers.sort();
    peers.dedup();
    assert_eq!(
        peers,
        ["127.0.0.2", "127.0.0.3"],
        "one address per corpus client"
    );
    assert!(
        hits.iter().all(|h| h.run == "peers"),
        "every request carries X-Reflood-Run"
    );
    let probe = mock.state.hits_for("/robots.txt").await;
    assert!(!probe.is_empty(), "the probe did run");
    assert!(
        probe.iter().all(|h| h.peer == "127.0.0.255"),
        "the probe uses the last address in the range"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redirects_are_followed_twice_and_never_off_origin() {
    let mock = Mock::start().await;
    let dir = workdir("redirects");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/old", "GET", 200),
            line(1000.1, "c-one", "/loop", "GET", 200),
            line(1000.2, "c-one", "/away", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "redirects",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;

    let rows = csv_rows(&out, "requests.csv");
    let by_uri = |uri: &str| rows.iter().find(|r| r[6] == uri).expect("row").clone();
    let old = by_uri("/old");
    assert_eq!(old[7], "301", "first status");
    assert_eq!(old[8], "200", "final status");
    assert_eq!(old[9], "1", "one hop");
    let looping = by_uri("/loop");
    assert_eq!(looping[13], "too-many-redirects");
    assert_eq!(looping[9], "2", "two hops then give up");
    let away = by_uri("/away");
    assert_eq!(away[13], "off-origin");
    assert_eq!(away[9], "0", "an off-origin redirect is never followed");

    assert_eq!(res.status.code(), Some(1));
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    assert_eq!(json["summary"]["errors"], 2, "both redirect breaks count");
    assert_eq!(json["reason"], "2 replay requests failed (limit 0)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_probe_answer_of_500_is_a_probe_error() {
    let mock = Mock::start().await;
    let dir = workdir("probe500");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/fast", "GET", 200)]);
    let routes = write_routes(&dir, &["/fail-500"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "probe500",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "2",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(1),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    let probe = csv_rows(&out, "probe.csv");
    assert_eq!(probe.len(), 2);
    for row in &probe {
        assert_eq!(row[4], "500");
        assert_eq!(row[5], "status 500");
    }
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert_eq!(
        md.lines().nth(1),
        Some("reason: 2 probe requests failed (limit 0)")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_is_written_in_order_with_commas_and_quotes() {
    let mock = Mock::start().await;
    let dir = workdir("csv");
    let lines: Vec<String> = (0..40)
        .map(|i| {
            let ts = 1000.0 + f64::from(i) * 0.05;
            line(ts, "c-one", &format!("/q?a={i},b&c=\"x\""), "GET", 200)
        })
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "csv",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows.len(), 40, "one row per corpus line");
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row[6],
            format!("/q?a={i},b&c=\"x\""),
            "row {i} kept its uri and its place"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permissive_run_passes_and_a_strict_one_fails() {
    let mock = Mock::start().await;
    let dir = workdir("verdict");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/slow", "GET", 200),
            line(1000.2, "c-one", "/slow", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let common = |out: &str| {
        vec![
            "run".to_string(),
            "--corpus".to_string(),
            corpus.to_str().unwrap().to_string(),
            "--base".to_string(),
            mock.base(),
            "--label".to_string(),
            "verdict".to_string(),
            "--out".to_string(),
            out.to_string(),
            "--control-passes".to_string(),
            "1".to_string(),
            "--probe-every-secs".to_string(),
            "1".to_string(),
            "--probe-routes".to_string(),
            routes.to_str().unwrap().to_string(),
        ]
    };

    let permissive = dir.join("pass");
    let mut args = common(permissive.to_str().unwrap());
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let ok = reflood(&refs).await;
    assert_eq!(
        ok.status.code(),
        Some(0),
        "stdout: {}",
        String::from_utf8_lossy(&ok.stdout)
    );

    let strict = dir.join("fail");
    args = common(strict.to_str().unwrap());
    args.extend([
        "--slow-path-prefix".to_string(),
        "/slow".to_string(),
        "--slow-max-ms".to_string(),
        "1".to_string(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let bad = reflood(&refs).await;
    assert_eq!(bad.status.code(), Some(1), "a broken rule is exit 1");
    let md = std::fs::read_to_string(strict.join("report.md")).expect("report");
    assert!(
        md.starts_with("# reflood verdict \u{2014} FAIL"),
        "{}",
        &md[..60.min(md.len())]
    );
    assert!(
        md.lines()
            .nth(1)
            .unwrap()
            .starts_with("reason: slow path /slow")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flat_counters_abort_the_run() {
    let mock = Mock::with_metric(7.0).await;
    let dir = workdir("guard");
    let lines: Vec<String> = (0..60)
        .map(|i| line(1000.0 + f64::from(i) * 0.1, "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let metrics = format!("{}/metrics", mock.base());
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "guard",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--guard-url",
        &metrics,
        "--guard-metric",
        "work_total",
        "--guard-min-per-window",
        "100",
        "--guard-window-secs",
        "1",
    ])
    .await;
    assert_eq!(res.status.code(), Some(3), "a stalled target is exit 3");
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(
        md.starts_with("# reflood guard \u{2014} ABORTED"),
        "{}",
        &md[..60.min(md.len())]
    );
    assert!(md.contains("guard stopped the run: guard"));
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    assert!(
        json["summary"]["send_lag_p99_ms"].is_number(),
        "the lags measured before the abort survive the cancelled scheduler"
    );
    assert_eq!(json["summary"]["corpus_malformed"], 0);
    assert_eq!(json["summary"]["corpus_skipped_method"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_metrics_endpoint_aborts_the_run() {
    let mock = Mock::with_metric(7.0).await;
    mock.state.metrics_dead.store(true, Ordering::SeqCst);
    let dir = workdir("scrape");
    let lines: Vec<String> = (0..60)
        .map(|i| line(1000.0 + f64::from(i) * 0.1, "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let metrics = format!("{}/metrics", mock.base());
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "scrape",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--guard-url",
        &metrics,
        "--guard-metric",
        "work_total",
        "--guard-min-per-window",
        "1",
        "--guard-window-secs",
        "1",
    ])
    .await;
    assert_eq!(res.status.code(), Some(3));
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(
        md.contains("scrape-error"),
        "the report says why it stopped"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_that_never_answers_is_target_down() {
    let closed = tokio::net::TcpSocket::new_v4().expect("a socket");
    closed
        .bind("127.0.0.1:0".parse().expect("an address"))
        .expect("bind port 0");
    let base = format!("http://{}", closed.local_addr().expect("local addr"));

    let dir = workdir("down");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/fast", "GET", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    std::fs::create_dir_all(&out).expect("create out");
    let old = ["report.md", "report.json", "probe.csv", "guard.csv"];
    for name in old {
        std::fs::write(out.join(name), "an earlier run").expect("write an old report");
    }
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &base,
        "--label",
        "down",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "3",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(4),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert!(
        stdout.contains("control: 3 probe passes, about 0m02s\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!(
            "# reflood down \u{2014} TARGET-DOWN\nreason: 3 probe passes in a row could not reach {base}\n"
        )),
        "{stdout}"
    );
    for name in old {
        assert!(
            !out.join(name).exists(),
            "{name} of the earlier run is gone"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_example_corpus_passes_end_to_end() {
    let mock = Mock::start().await;
    let dir = workdir("example");
    let corpus = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/small.jsonl");
    let routes = write_routes(&dir, &["/robots.txt", "/fast"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "example",
        "--out",
        out.to_str().unwrap(),
        "--source-range",
        "127.0.0.0/24",
        "--control-passes",
        "2",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows.len(), 60, "60 corpus lines, 60 rows");
    assert!(
        rows.iter()
            .all(|r| r.last().map(String::as_str) == Some("0")),
        "a run without a ramp writes in_ramp 0 on every row"
    );
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    assert_eq!(json["verdict"], "PASS");
    assert_eq!(json["manifest"]["client_count"], 4);
    assert_eq!(json["summary"]["corpus_lines"], 60);
    assert!(out.join("probe.csv").exists());
    assert!(out.join("guard.csv").exists());
    let peers = mock.state.peers().await;
    assert!(peers.len() >= 5, "4 clients plus the probe: {peers:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_with_stderr_on_a_pipe_prints_no_escape_code() {
    let mock = Mock::start().await;
    let dir = workdir("pipe");
    let corpus = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/small.jsonl");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "pipe",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "0",
    ])
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert_eq!(res.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stdout.contains('\x1b'), "stdout: {stdout}");
    assert!(!stderr.contains('\x1b'), "stderr: {stderr}");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines.len(),
        13,
        "3 plan lines, 9 summary lines, the report path: {stdout}"
    );
    assert!(lines[0].starts_with("window:  "), "{stdout}");
    assert!(lines[2].starts_with("records: 60"), "{stdout}");
    assert_eq!(lines[3], "# reflood pipe \u{2014} PASS", "{stdout}");
    assert!(lines[12].starts_with("report: "), "{stdout}");
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_on_a_terminal_draws_the_view_and_keeps_the_summary() {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    let mock = Mock::start().await;
    let dir = workdir("pty");
    let corpus = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/small.jsonl");
    let out = dir.join("out");
    // std opens with O_CLOEXEC, so the children of other tests do not get
    // the terminal.
    let open = |path: &str| {
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).custom_flags(libc::O_NOCTTY);
        options.open(path).expect(path)
    };
    let master = open("/dev/ptmx");
    let fd = master.as_raw_fd();
    let mut name = [0 as libc::c_char; 64];
    let size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: the calls take the open master fd; ptsname_r writes at most
    // `name.len()` bytes, and the ioctl reads one `winsize`.
    let rc = unsafe {
        libc::grantpt(fd)
            | libc::unlockpt(fd)
            | libc::ptsname_r(fd, name.as_mut_ptr(), name.len())
            | libc::ioctl(fd, libc::TIOCSWINSZ, &raw const size)
    };
    assert_eq!(rc, 0, "pty: {}", std::io::Error::last_os_error());
    // SAFETY: ptsname_r ends the name with a NUL.
    let name = unsafe { std::ffi::CStr::from_ptr(name.as_ptr()) };
    let slave = open(name.to_str().expect("a pty name"));
    let reader = std::thread::spawn(move || {
        let mut tty = master;
        let (mut seen, mut buf) = (Vec::new(), [0u8; 4096]);
        // The read fails once the last fd of the other side closes.
        while let Ok(n @ 1..) = tty.read(&mut buf) {
            seen.extend_from_slice(&buf[..n]);
        }
        String::from_utf8_lossy(&seen).into_owned()
    });
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_reflood"));
    cmd.args([
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "pty",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "2",
        "--probe-every-secs",
        "1",
    ])
    .env("TERM", "xterm")
    .env_remove("NO_COLOR")
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::from(slave));
    let child = cmd.spawn().expect("start reflood");
    drop(cmd);
    let res = child.wait_with_output().await.expect("run reflood");
    let tty = reader.join().expect("the reader thread");
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert_eq!(res.status.code(), Some(0), "terminal: {tty:?}");

    for part in [
        "\x1b[1mreflood pty\x1b[0m   control   pass 1 / 2",
        "   replay   ",
        "\x1b[2msent       \x1b[0m",
        "\x1b[2mpeak\x1b[0m",
    ] {
        assert!(tty.contains(part), "no {part:?} in {tty:?}");
    }
    // The last frame erases the panel; a late note may print in it.
    let up = tty.rfind("\r\x1b[").expect("a frame");
    let erase = &tty[up..];
    assert!(
        erase.ends_with("\x1b[J") && !erase.contains("reflood pty"),
        "the panel goes at the end: {tty:?}"
    );
    assert!(!stdout.contains('\x1b'), "stdout: {stdout}");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 14, "{stdout}");
    assert!(lines[3].starts_with("control: 2 probe passes"), "{stdout}");
    assert_eq!(lines[4], "# reflood pty \u{2014} PASS", "{stdout}");
    assert!(lines[13].starts_with("report: "), "{stdout}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_user_agent_follows_the_record_not_the_client() {
    let mock = Mock::start().await;
    let dir = workdir("ua");
    let mut lines = vec![
        line(1000.0, "c-mixed", "/fast", "GET", 200),
        line(1000.2, "c-mixed", "/fast", "GET", 200),
    ];
    lines[1] = lines[1].replace("\"ua_class\":\"browser\"", "\"ua_class\":\"gptbot\"");
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "uatest",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--ua",
        "browser=BrowserUA/9",
        "--ua",
        "gptbot=GPTBotUA/9",
        "--header",
        "X-Test:hello",
    ])
    .await;
    assert!(
        res.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let hits = mock.state.hits_for("/fast").await;
    assert_eq!(hits.len(), 2);
    let mut uas: Vec<String> = hits.iter().map(|h| h.ua.clone()).collect();
    uas.sort();
    assert_eq!(
        uas,
        ["BrowserUA/9", "GPTBotUA/9"],
        "one client, two user agents"
    );
    for h in &hits {
        assert_eq!(h.run, "uatest", "X-Reflood-Run names the run");
        assert_eq!(h.header("x-test"), Some("hello"));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_guard_scrapes_from_its_own_address_with_get() {
    let mock = Mock::with_metric(7.0).await;
    let dir = workdir("guardpeer");
    let lines: Vec<String> = (0..30)
        .map(|i| line(1000.0 + f64::from(i) * 0.1, "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let metrics = format!("{}/metrics", mock.base());
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "guardpeer",
        "--out",
        out.to_str().unwrap(),
        "--source-range",
        "127.0.0.0/24",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--guard-url",
        &metrics,
        "--guard-metric",
        "work_total",
        "--guard-min-per-window",
        "0",
        "--guard-window-secs",
        "1",
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let scrapes = mock.state.hits_for("/metrics").await;
    assert!(!scrapes.is_empty(), "the guard did scrape");
    for s in &scrapes {
        assert_eq!(s.method, "GET", "the guard only ever reads");
        assert_eq!(
            s.peer, "127.0.0.1",
            "plain OS routing, not the probe address"
        );
    }
    let probes = mock.state.hits_for("/robots.txt").await;
    assert!(!probes.is_empty(), "the probe did run");
    assert!(probes.iter().all(|p| p.peer == "127.0.0.255"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeouts_fail_the_run_and_do_not_read_as_target_down() {
    let mock = Mock::start().await;
    let dir = workdir("timeout");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/fast", "GET", 200)]);
    let routes = write_routes(&dir, &["/hang"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "timeout",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "3",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--probe-timeout-secs",
        "1",
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(1),
        "every probe timed out: FAIL, not TARGET-DOWN"
    );
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(
        md.starts_with("# reflood timeout \u{2014} FAIL"),
        "{}",
        &md[..60.min(md.len())]
    );
    assert!(md.lines().nth(1).unwrap().contains("probe requests failed"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abort_cancels_the_probe_pass_in_flight() {
    let mock = Mock::with_metric(7.0).await;
    let dir = workdir("cancel");
    let lines: Vec<String> = (0..40)
        .map(|i| line(1000.0 + f64::from(i) * 0.1, "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/hang"]);
    let out = dir.join("out");
    let metrics = format!("{}/metrics", mock.base());
    let started = std::time::Instant::now();
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "cancel",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "0",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--probe-timeout-secs",
        "20",
        "--request-timeout-secs",
        "5",
        "--pool-max-idle-per-host",
        "4",
        "--guard-url",
        &metrics,
        "--guard-metric",
        "work_total",
        "--guard-min-per-window",
        "100",
        "--guard-window-secs",
        "1",
    ])
    .await;
    let elapsed = started.elapsed();
    assert!(!String::from_utf8_lossy(&res.stdout).contains("control:"));
    assert_eq!(
        res.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        elapsed < std::time::Duration::from_secs(7),
        "the abort waited for the hanging probe pass: {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_post_sends_its_body_bytes_and_the_command_line_wins_on_headers() {
    let mock = Mock::start().await;
    let dir = workdir("body");
    let corpus = write_corpus(
        &dir,
        &[
            line_with_body_and_headers(
                1000.0,
                "c-one",
                "/api",
                "{ \"model\" : \"gpt\", \"prompt\" : \"a  b\" }",
            ),
            line(1000.2, "c-one", "/fast", "GET", 200),
            line_with_body_and_headers(
                1000.4,
                "c-one",
                "/api",
                "{\"forged\":true}".replace(
                    "\"X-Record\":\"from-corpus\",\"X-Both\":\"corpus\"",
                    "\"X-Record\":\"from-corpus\",\"X-Both\":\"corpus\",\"X-Reflood-Run\":\"forged\"",
                )
                .as_str(),
            ),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "bodies",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--header",
        "X-Record:from-flag",
        "--header",
        "X-Both:flag",
        "--header",
        "X-Reflood-Run:forged",
    ])
    .await;
    assert!(
        res.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let hits = mock.state.hits_for("/api").await;
    assert_eq!(hits.len(), 2, "both POSTs reached the server");
    for post in &hits {
        assert_eq!(post.method, "POST");
        assert_eq!(
            post.header("content-type"),
            Some("application/json"),
            "a body sets the content type"
        );
        assert_eq!(
            post.header_values("content-type").len(),
            1,
            "exactly one content-type, not an appended pair"
        );
        assert_eq!(
            post.header("x-record"),
            Some("from-flag"),
            "the --header flag replaces the same record header"
        );
        assert_eq!(
            post.header_values("x-record").len(),
            1,
            "the replacement leaves one value, not two"
        );
        assert_eq!(
            post.header("x-both"),
            Some("flag"),
            "the --header flag replaces, it does not append"
        );
        assert_eq!(
            post.header_values("x-both").len(),
            1,
            "the replacement leaves one value, not two"
        );
        assert_eq!(
            post.run, "bodies",
            "X-Reflood-Run cannot be replaced by a --header flag or a corpus record"
        );
        assert_eq!(
            post.header_values("x-reflood-run").len(),
            1,
            "exactly one X-Reflood-Run, whatever the corpus tried"
        );
    }
    assert_eq!(
        hits[0].body.as_deref(),
        Some(b"{ \"model\" : \"gpt\", \"prompt\" : \"a  b\" }".as_slice()),
        "the exact corpus bytes, whitespace included"
    );
    assert_eq!(
        hits[1].body.as_deref(),
        Some(b"{\"forged\":true}".as_slice()),
        "each POST sends its own body"
    );

    let gets = mock.state.hits_for("/fast").await;
    assert_eq!(gets.len(), 1);
    assert_eq!(gets[0].body, None, "a bodyless GET sends no body");
    assert_eq!(
        gets[0].header("content-type"),
        None,
        "no body means no content type"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_http_metrics_split_headers_from_first_byte() {
    let mock = Mock::start().await;
    let dir = workdir("metrics");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/dribble", "GET", 200),
            line(1000.2, "c-one", "/dribble", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "metrics",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    for name in ["metric_total", "metric_headers", "metric_first_byte"] {
        assert!(head.contains(&format!(",{name}")), "csv header has {name}");
    }
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows.len(), 2);
    for row in &rows {
        let total: f64 = row[col("metric_total")].parse().expect("metric_total");
        let headers_ms: f64 = row[col("metric_headers")].parse().expect("metric_headers");
        let first_byte: f64 = row[col("metric_first_byte")]
            .parse()
            .expect("metric_first_byte");
        assert!(
            headers_ms < first_byte,
            "headers {headers_ms} ms must come before first_byte {first_byte} ms"
        );
        assert!(
            first_byte >= 50.0,
            "first_byte {first_byte} ms is under the 50 ms body delay"
        );
        assert!(
            total >= first_byte,
            "total {total} ms must cover first_byte {first_byte} ms"
        );
    }

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let metrics = json["metrics"].as_array().expect("a metrics list");
    assert_eq!(metrics.len(), 3, "the http set has three timers");
    let total = metrics
        .iter()
        .find(|m| m["name"] == "total")
        .expect("the total metric");
    assert_eq!(total["kind"], "timer");
    assert_eq!(total["unit"], "ms");
    assert_eq!(total["samples"], 2);
    assert_eq!(total["missing"], 0);
    let stats = total["stats"].as_array().expect("a stats list");
    assert!(
        stats.iter().any(|s| s["stat"] == "p50"),
        "the set's statistics are in the list: {stats:?}"
    );

    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    let run = md.find("## Run").expect("the run section");
    let metrics_at = md.find("## Metrics").expect("the metrics section");
    let ua = md.find("## By user-agent class").expect("the ua section");
    assert!(
        run < metrics_at && metrics_at < ua,
        "## Metrics right after ## Run"
    );
    assert!(
        md[metrics_at..ua].contains("| total |"),
        "one row per metric"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_metric_without_its_point_is_missing_never_zero() {
    let mock = Mock::start().await;
    let dir = workdir("missing");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/fast", "GET", 200),
            line(1000.2, "c-one", "/empty", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "missing",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let empty_row = rows.iter().find(|r| r[6] == "/empty").expect("row");
    assert_eq!(
        empty_row[col("metric_first_byte")],
        "",
        "no first chunk: the cell stays empty"
    );
    let fast_row = rows.iter().find(|r| r[6] == "/fast").expect("row");
    assert!(
        !fast_row[col("metric_first_byte")].is_empty(),
        "a body gives first_byte a value"
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let first_byte = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "first_byte")
        .expect("first_byte metric")
        .clone();
    assert_eq!(first_byte["samples"], 1, "only /fast has a first byte");
    assert_eq!(first_byte["missing"], 1, "the empty body is counted");
    let p50 = first_byte["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")
        .clone();
    assert!(
        p50["value"].as_f64().expect("a number") > 0.0,
        "the statistics use the one real sample: {p50}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_body_is_an_error_and_not_a_total() {
    let mock = Mock::start().await;
    let dir = workdir("broken");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/broken", "GET", 200),
            line(1000.2, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "broken",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(1),
        "the cut response fails the replay errors rule; stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert_eq!(
        md.lines().nth(1),
        Some("reason: 1 replay requests failed (limit 0)")
    );
    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let broken = rows.iter().find(|r| r[6] == "/broken").expect("row");
    assert!(
        broken[13].starts_with("body:"),
        "the error column names the body read: {}",
        broken[13]
    );
    assert_eq!(
        broken[col("metric_total")],
        "",
        "no end point: total is missing, not zero"
    );
    assert!(
        !broken[col("metric_first_byte")].is_empty(),
        "the chunk that arrived keeps first_byte"
    );
    let fast = rows.iter().find(|r| r[6] == "/fast").expect("row");
    assert!(fast[13].is_empty(), "the healthy request has no error");
    assert!(!fast[col("metric_total")].is_empty());

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let total = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "total")
        .expect("the total metric")
        .clone();
    assert_eq!(total["samples"], 1, "only /fast counts as a sample");
    assert_eq!(total["missing"], 1, "the cut body is missing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_llm_metrics_time_the_stream_events() {
    let mock = Mock::start().await;
    let dir = workdir("llm");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/sse", "POST", 200),
            line(1000.2, "c-one", "/sse", "POST", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("llm.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntoken = { sse_json = \"/choices/0/delta/content\", non_empty = true }\n\n\
         [metrics]\nttft = { timer = [\"sent\", \"first:token\"] }\n\
         itl = { gaps = \"token\", report = [\"sum\", \"mean\", \"rate\", \"p50\"] }\n\
         tokens = { count = \"token\" }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "llm",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    assert!(col("metric_tokens") > 0, "tokens has a csv column");
    assert!(
        !header_cols.contains(&"metric_itl"),
        "a gaps metric has no csv column"
    );
    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows.len(), 2);
    for row in &rows {
        let ttft: f64 = row[col("metric_ttft")].parse().expect("ttft");
        assert!(
            ttft >= 20.0,
            "ttft {ttft} ms is at least the first content chunk's 20 ms wait"
        );
        assert!(
            ttft < 170.0,
            "ttft {ttft} ms is the first content chunk, not the role chunk's 0 ms"
        );
        let tokens: f64 = row[col("metric_tokens")].parse().expect("tokens");
        assert_eq!(tokens, 5.0, "five content chunks");
    }

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let tokens = find("tokens");
    assert_eq!(tokens["kind"], "count");
    assert_eq!(
        tokens["samples"], 2,
        "one per-request value each: the csv row shows 5 occurrences"
    );
    assert_eq!(tokens["missing"], 0);

    let itl = find("itl");
    assert_eq!(itl["kind"], "gaps");
    assert_eq!(itl["samples"], 8, "4 gaps x 2 requests");
    assert_eq!(itl["missing"], 0);
    let stat = |n: &str| {
        itl["stats"]
            .as_array()
            .expect("stats")
            .iter()
            .find(|s| s["stat"] == n)
            .unwrap_or_else(|| panic!("the {n} of itl"))["value"]
            .as_f64()
            .expect("a number")
    };
    let (sum, mean) = (stat("sum"), stat("mean"));
    assert!(
        (8.0 * 10.0..8.0 * 170.0).contains(&sum),
        "itl sum {sum} ms is the 8 gaps in ms"
    );
    assert!(
        (10.0..170.0).contains(&mean),
        "itl mean {mean} ms is one gap in ms"
    );
    let rate = stat("rate");
    assert!(rate > 1.0, "itl rate {rate} is ms of gaps per second");
    let p50 = stat("p50");
    assert!(
        (10.0..170.0).contains(&p50),
        "itl p50 {p50} ms is about the 20 ms chunk spacing"
    );

    let ttft = find("ttft");
    assert_eq!(ttft["kind"], "timer");
    assert_eq!(ttft["samples"], 2);
    assert_eq!(ttft["missing"], 0);
    let p50 = ttft["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")
        .clone();
    let p50 = p50["value"].as_f64().expect("a number");
    assert!(
        (20.0..170.0).contains(&p50),
        "ttft p50 {p50} ms is about the first content chunk"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_of_zero_is_a_real_value_on_a_completed_response() {
    let mock = Mock::start().await;
    let dir = workdir("count0");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/empty", "GET", 200),
            line(1000.2, "c-one", "/broken", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("cnt.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntok = { sse_json = \"/c\" }\n\n\
         [metrics]\ntokens = { count = \"tok\" }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "count0",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(1),
        "the cut response fails the replay errors rule; stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let tokens = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "tokens")
        .expect("the tokens metric")
        .clone();
    assert_eq!(tokens["samples"], 1, "the empty body completed with 0");
    assert_eq!(tokens["missing"], 1, "the cut body never completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_gaps_metrics_on_one_event_both_get_the_samples() {
    let mock = Mock::start().await;
    let dir = workdir("gaps2");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/sse", "POST", 200),
            line(1000.2, "c-one", "/sse", "POST", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("gg.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntoken = { sse_json = \"/choices/0/delta/content\", non_empty = true }\n\n\
         [metrics]\nitl = { gaps = \"token\" }\n\
         itl_again = { gaps = \"token\" }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "gaps2",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let itl = find("itl");
    let itl_again = find("itl_again");
    for (name, row) in [("itl", &itl), ("itl_again", &itl_again)] {
        assert_eq!(row["kind"], "gaps", "{name}");
        assert_eq!(row["samples"], 8, "{name}: 4 gaps x 2 requests");
        assert_eq!(row["missing"], 0, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_sse_line_over_the_cap_sets_the_request_error() {
    let mock = Mock::start().await;
    let dir = workdir("cap");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/huge-line", "GET", 200),
            line(1000.2, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("c.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntok = { sse_json = \"/c\" }\n\n[metrics]\ntokens = { count = \"tok\" }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "cap",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    assert_eq!(
        res.status.code(),
        Some(1),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert_eq!(
        json["summary"]["errors"], 1,
        "the cap drop is a request error"
    );
    let rule = json["rules"]
        .as_array()
        .expect("rules")
        .iter()
        .find(|r| r["rule"] == "replay errors")
        .expect("the replay errors rule");
    assert_eq!(rule["measured"], "1", "the cap drop counts");
    assert_eq!(rule["verdict"], "FAIL");

    let rows = csv_rows(&out, "requests.csv");
    let huge = rows.iter().find(|r| r[6] == "/huge-line").expect("row");
    assert!(
        huge[13].contains("sse: line over 16 MiB dropped"),
        "the cap drop is visible in the error column: {}",
        huge[13]
    );
    let fast = rows.iter().find(|r| r[6] == "/fast").expect("row");
    assert!(fast[13].is_empty(), "the healthy request has no error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gaps_metric_counts_one_occurrence_as_missing() {
    let mock = Mock::start().await;
    let dir = workdir("gapmiss");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/sse", "POST", 200),
            line(1000.2, "c-one", "/one-token", "POST", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("g.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntoken = { sse_json = \"/choices/0/delta/content\", non_empty = true }\n\n\
         [metrics]\nitl = { gaps = \"token\" }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "gapmiss",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let itl = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "itl")
        .expect("the itl metric")
        .clone();
    assert_eq!(
        itl["samples"], 4,
        "one token produces no gap, the five-token request gives 4"
    );
    assert_eq!(itl["missing"], 1, "the one-token request is missing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_last_timer_point_measures_the_last_occurrence() {
    let mock = Mock::start().await;
    let dir = workdir("lastpt");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/sse", "POST", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("l.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntoken = { sse_json = \"/choices/0/delta/content\", non_empty = true }\n\n\
         [metrics]\nspan = { timer = [\"first:token\", \"last:token\"] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "lastpt",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let span = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "span")
        .expect("the span metric")
        .clone();
    let p50 = span["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")
        .clone();
    let p50 = p50["value"].as_f64().expect("a number");
    assert!(
        (19.0..170.0).contains(&p50),
        "the span from first to last token is {p50} ms, not ~0: `last:` took the last"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_sse_event_split_across_chunks_is_timed_at_the_completing_chunk() {
    let mock = Mock::start().await;
    let dir = workdir("split");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/split-sse", "POST", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("s.toml");
    std::fs::write(
        &metrics_file,
        "[events]\ntoken = { sse_json = \"/c\" }\n\n\
         [metrics]\nttft = { timer = [\"sent\", \"first:token\"] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "split",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let ttft = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "ttft")
        .expect("the ttft metric")
        .clone();
    let p50 = ttft["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")
        .clone();
    let p50 = p50["value"].as_f64().expect("a number");
    assert!(
        (100.0..250.0).contains(&p50),
        "ttft p50 {p50} ms is the completing chunk's 100 ms delay, not the first half's 0 ms"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_llm_openai_mode_measures_output_tokens_and_tokens_per_s() {
    let mock = Mock::start().await;
    let dir = workdir("openai");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/sse", "POST", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "openai",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let output_tokens = find("output_tokens");
    assert_eq!(output_tokens["kind"], "value");
    assert_eq!(output_tokens["samples"], 1, "the usage chunk held a number");
    assert_eq!(output_tokens["missing"], 0);
    let sum = output_tokens["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "sum")
        .expect("a sum")["value"]
        .as_f64()
        .expect("a number");
    assert_eq!(sum, 5.0, "the usage chunk said 5 completion tokens");

    let decode = find("decode");
    let decode_p50 = decode["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")["value"]
        .as_f64()
        .expect("a number");
    assert!(
        (80.0..500.0).contains(&decode_p50),
        "decode p50 {decode_p50} ms covers the four token gaps"
    );

    let tps = find("tokens_per_s");
    assert_eq!(tps["kind"], "ratio");
    assert_eq!(tps["samples"], 1);
    assert_eq!(tps["missing"], 0);
    let mean = tps["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "mean")
        .expect("a mean")["value"]
        .as_f64()
        .expect("a number");
    assert!(
        (20.0..90.0).contains(&mean),
        "tokens_per_s mean {mean} is tokens divided by decode seconds"
    );

    let ttft = find("ttft");
    assert_eq!(ttft["samples"], 1);
    assert_eq!(ttft["missing"], 0);
    let ttft_p50 = ttft["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "p50")
        .expect("a p50")["value"]
        .as_f64()
        .expect("a number");
    assert!(
        (20.0..170.0).contains(&ttft_p50),
        "ttft p50 {ttft_p50} ms is the first content chunk's 20 ms wait"
    );

    let itl = find("itl");
    assert_eq!(itl["samples"], 4, "4 gaps between 5 tokens");
    assert_eq!(itl["missing"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn llm_openai_without_the_usage_chunk_leaves_output_tokens_missing() {
    let mock = Mock::start().await;
    let dir = workdir("openai-nousage");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/sse-no-usage", "POST", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "openai-nousage",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let output_tokens = find("output_tokens");
    assert_eq!(output_tokens["samples"], 0, "no usage chunk, no number");
    assert_eq!(output_tokens["missing"], 1);
    let tps = find("tokens_per_s");
    assert_eq!(tps["samples"], 0, "no numerator, no ratio");
    assert_eq!(tps["missing"], 1);
    let ttft = find("ttft");
    assert_eq!(ttft["samples"], 1);
    let itl = find("itl");
    assert_eq!(itl["samples"], 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_llm_anthropic_mode_measures_output_tokens_and_tokens_per_s() {
    let mock = Mock::start().await;
    let dir = workdir("anthropic");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/anthropic", "POST", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "anthropic",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-anthropic",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let output_tokens = find("output_tokens");
    assert_eq!(output_tokens["samples"], 1, "message_delta held a number");
    assert_eq!(output_tokens["missing"], 0);
    let sum = output_tokens["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "sum")
        .expect("a sum")["value"]
        .as_f64()
        .expect("a number");
    assert_eq!(sum, 5.0, "message_delta said 5 output tokens");
    let tps = find("tokens_per_s");
    assert_eq!(tps["samples"], 1);
    let mean = tps["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "mean")
        .expect("a mean")["value"]
        .as_f64()
        .expect("a number");
    assert!(
        (20.0..90.0).contains(&mean),
        "tokens_per_s mean {mean} is tokens divided by decode seconds"
    );
    let ttft = find("ttft");
    assert_eq!(
        ttft["samples"], 1,
        "the first content_block_delta timed ttft"
    );
    let itl = find("itl");
    assert_eq!(itl["samples"], 4, "4 gaps between the 5 deltas");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_llm_modes_read_a_non_streaming_body() {
    let mock = Mock::start().await;
    let dir = workdir("jsonbody");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/openai-json", "POST", 200),
            line(1000.2, "c-one", "/anthropic-json", "POST", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "jsonbody",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let openai = rows.iter().find(|r| r[6] == "/openai-json").expect("row");
    assert_eq!(
        openai[col("metric_output_tokens")]
            .parse::<f64>()
            .expect("a number"),
        7.0,
        "the body said 7 completion tokens"
    );
    let anthropic = rows
        .iter()
        .find(|r| r[6] == "/anthropic-json")
        .expect("row");
    assert_eq!(
        anthropic[col("metric_output_tokens")],
        "",
        "the OpenAI mode reads completion_tokens, not output_tokens"
    );

    let out2 = dir.join("out2");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "jsonbody2",
        "--out",
        out2.to_str().unwrap(),
        "--metrics",
        "llm-anthropic",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    let head2 = std::fs::read_to_string(out2.join("requests.csv")).expect("csv");
    let header_cols2: Vec<&str> = head2.lines().next().expect("a header").split(',').collect();
    let col2 = |name: &str| {
        header_cols2
            .iter()
            .position(|c| *c == name)
            .expect("column")
    };
    let rows2 = csv_rows(&out2, "requests.csv");
    let openai2 = rows2.iter().find(|r| r[6] == "/openai-json").expect("row");
    assert_eq!(
        openai2[col2("metric_output_tokens")],
        "",
        "the Anthropic mode reads output_tokens, not completion_tokens"
    );
    let anthropic2 = rows2
        .iter()
        .find(|r| r[6] == "/anthropic-json")
        .expect("row");
    assert_eq!(
        anthropic2[col2("metric_output_tokens")]
            .parse::<f64>()
            .expect("a number"),
        9.0,
        "the body said 9 output tokens"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_over_the_cap_leaves_the_value_missing_and_the_response_complete() {
    let mock = Mock::start().await;
    let dir = workdir("bodycap");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/big-json", "GET", 200),
            line(1000.2, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "bodycap",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let big = rows.iter().find(|r| r[6] == "/big-json").expect("row");
    assert_eq!(
        big[col("metric_output_tokens")],
        "",
        "an over-cap body yields nothing"
    );
    assert!(
        big[13].is_empty(),
        "the over-cap body is not an error: {}",
        big[13]
    );
    assert!(
        !big[col("metric_total")].is_empty(),
        "the response completed and total is real"
    );
    let fast = rows.iter().find(|r| r[6] == "/fast").expect("row");
    assert_eq!(
        fast[col("metric_output_tokens")],
        "",
        "/fast has no usage either"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_header_source_reads_the_final_response_header() {
    let mock = Mock::start().await;
    let dir = workdir("hdrval");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/to-hdr", "GET", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("h.toml");
    std::fs::write(
        &metrics_file,
        "[metrics]\nremaining = { value = [{ header = \"x-remaining\" }] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "hdrval",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows[0][8], "200", "final status");
    assert_eq!(rows[0][9], "1", "one hop");
    assert_eq!(
        rows[0][col("metric_remaining")]
            .parse::<f64>()
            .expect("a number"),
        42.0,
        "the final answer said 42, the redirect said 7"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_every_event_source_sums_and_a_string_yields_nothing() {
    let mock = Mock::start().await;
    let dir = workdir("every");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/counted", "GET", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("e.toml");
    std::fs::write(
        &metrics_file,
        "[events]\nc = { sse_json = \"/n\" }\n\n\
         [metrics]\n\
         every = { value = [{ event = \"c\", json = \"/n\" }] }\n\
         first = { value = [{ event = \"first:c\", json = \"/n\" }] }\n\
         last = { value = [{ event = \"last:c\", json = \"/n\" }] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "every",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let row = &rows[0];
    assert_eq!(
        row[col("metric_every")].parse::<f64>().expect("a number"),
        5.0,
        "the sum of 2 and 3, and the string adds nothing"
    );
    assert_eq!(
        row[col("metric_first")].parse::<f64>().expect("a number"),
        2.0,
        "the string before the 2 is not a first value"
    );
    assert_eq!(
        row[col("metric_last")].parse::<f64>().expect("a number"),
        3.0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_on_a_cut_response_is_missing() {
    let mock = Mock::start().await;
    let dir = workdir("cutval");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/broken-json", "GET", 200),
            line(1000.2, "c-one", "/sse", "POST", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "cutval",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(1),
        "the cut response fails the replay errors rule; stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let output_tokens = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "output_tokens")
        .expect("the output_tokens metric")
        .clone();
    assert_eq!(
        output_tokens["samples"], 1,
        "only the completed response counts"
    );
    assert_eq!(output_tokens["missing"], 1, "the cut response is missing");

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let cut = rows.iter().find(|r| r[6] == "/broken-json").expect("row");
    assert!(
        !cut[col("metric_headers")].is_empty(),
        "the cut request did reach its headers"
    );
    assert!(
        cut[col("metric_tokens_per_s")].is_empty(),
        "no ratio sample on a cut response"
    );
    let done = rows.iter().find(|r| r[6] == "/sse").expect("row");
    assert!(
        !done[col("metric_tokens_per_s")].is_empty(),
        "the completed request has its ratio: tokens_per_s={:?} full row={:?}",
        done[col("metric_tokens_per_s")],
        done
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gaps_metric_and_a_value_source_on_one_event_both_work() {
    let mock = Mock::start().await;
    let dir = workdir("gapval");
    let corpus = write_corpus(
        &dir,
        &[line(1000.0, "c-one", "/gaps-and-value", "GET", 200)],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("gv.toml");
    std::fs::write(
        &metrics_file,
        "[events]\nu = { sse_json = \"/usage\" }\n\n\
         [metrics]\nitl = { gaps = \"u\" }\n\
         every = { value = [{ event = \"u\", json = \"/usage/n\" }] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "gapval",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let find = |n: &str| {
        json["metrics"]
            .as_array()
            .expect("metrics")
            .iter()
            .find(|m| m["name"] == n)
            .unwrap_or_else(|| panic!("the {n} metric"))
            .clone()
    };
    let itl = find("itl");
    assert_eq!(itl["kind"], "gaps");
    assert_eq!(itl["samples"], 2, "two gaps between the three occurrences");
    assert_eq!(itl["missing"], 0);
    let every = find("every");
    assert_eq!(every["kind"], "value");
    let sum = every["stats"]
        .as_array()
        .expect("stats")
        .iter()
        .find(|s| s["stat"] == "sum")
        .expect("a sum")["value"]
        .as_f64()
        .expect("a number");
    assert_eq!(sum, 6.0, "1 + 2 + 3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_pointers_on_one_event_keep_their_own_numbers() {
    let mock = Mock::start().await;
    let dir = workdir("twoptr");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/two-pointers", "GET", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let metrics_file = dir.join("tp.toml");
    std::fs::write(
        &metrics_file,
        "[events]\nu = { sse_json = \"/usage\" }\n\n\
         [metrics]\nx = { value = [{ event = \"u\", json = \"/usage/x\" }] }\n\
         y = { value = [{ event = \"u\", json = \"/usage/y\" }] }\n\
         fx = { value = [{ event = \"first:u\", json = \"/usage/x\" }] }\n\
         ly = { value = [{ event = \"last:u\", json = \"/usage/y\" }] }\n",
    )
    .expect("write metrics");
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "twoptr",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        metrics_file.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let row = &rows[0];
    assert_eq!(row[col("metric_x")].parse::<f64>().expect("x sum"), 3.0);
    assert_eq!(row[col("metric_y")].parse::<f64>().expect("y sum"), 40.0);
    assert_eq!(row[col("metric_fx")].parse::<f64>().expect("x first"), 1.0);
    assert_eq!(row[col("metric_ly")].parse::<f64>().expect("y last"), 30.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_sse_content_type_in_any_casing_is_never_parsed_as_json() {
    let mock = Mock::start().await;
    let dir = workdir("loudtype");
    let corpus = write_corpus(&dir, &[line(1000.0, "c-one", "/sse-loud-type", "GET", 200)]);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "loudtype",
        "--out",
        out.to_str().unwrap(),
        "--metrics",
        "llm-openai",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header_cols: Vec<&str> = head.lines().next().expect("a header").split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).expect("column");
    let rows = csv_rows(&out, "requests.csv");
    let row = &rows[0];
    assert_eq!(
        row[col("metric_output_tokens")]
            .parse::<f64>()
            .expect("a number"),
        4.0,
        "the usage event fired under the loud content type"
    );
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let itl = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "itl")
        .expect("the itl metric")
        .clone();
    assert_eq!(
        itl["missing"], 1,
        "one occurrence, no gap: the stream parsed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_max_metric_limit_passes_large_and_fails_zero() {
    let mock = Mock::start().await;
    let dir = workdir("limits");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/fast", "GET", 200),
            line(1000.2, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let common = || {
        vec![
            "run".to_string(),
            "--corpus".to_string(),
            corpus.to_str().unwrap().to_string(),
            "--base".to_string(),
            mock.base(),
            "--label".to_string(),
            "limits".to_string(),
            "--control-passes".to_string(),
            "1".to_string(),
            "--probe-every-secs".to_string(),
            "1".to_string(),
            "--probe-routes".to_string(),
            routes.to_str().unwrap().to_string(),
        ]
    };

    let out = dir.join("pass");
    let mut args = common();
    args.extend([
        "--out".to_string(),
        out.to_str().unwrap().to_string(),
        "--max".to_string(),
        "total:p99=100000".to_string(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let ok = reflood(&refs).await;
    assert_eq!(
        ok.status.code(),
        Some(0),
        "stdout: {}",
        String::from_utf8_lossy(&ok.stdout)
    );
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(md.contains("metric total p99"), "{md}");

    let out = dir.join("fail");
    let mut args = common();
    args.extend([
        "--out".to_string(),
        out.to_str().unwrap().to_string(),
        "--max".to_string(),
        "total:p99=0.001".to_string(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let bad = reflood(&refs).await;
    assert_eq!(bad.status.code(), Some(1), "a broken limit is exit 1");
    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(
        md.starts_with("# reflood limits \u{2014} FAIL"),
        "{}",
        &md[..60.min(md.len())]
    );
    let reason = md.lines().nth(1).unwrap();
    assert!(
        reason.contains("total") && reason.contains("p99"),
        "the reason names the first failing metric rule: {reason}"
    );
    assert!(
        md.contains("metric total p99"),
        "the rules table has the row: {md}"
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let rules = json["rules"].as_array().expect("a rules list");
    assert!(
        rules
            .iter()
            .any(|r| r["rule"] == "metric total p99" && r["verdict"] == "FAIL"),
        "{rules:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_on_a_statistic_outside_the_report_list_is_computed_and_shown() {
    let mock = Mock::start().await;
    let dir = workdir("limitp90");
    let corpus = write_corpus(
        &dir,
        &[
            line(1000.0, "c-one", "/fast", "GET", 200),
            line(1000.2, "c-one", "/fast", "GET", 200),
        ],
    );
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "limitp90",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--max",
        "total:p90=100000",
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let rules = json["rules"].as_array().expect("a rules list");
    let rule = rules
        .iter()
        .find(|r| r["rule"] == "metric total p90")
        .expect("a rules row for total p90")
        .clone();
    assert_eq!(rule["verdict"], "PASS");
    assert!(
        rule["measured"].as_str().unwrap_or("").contains("ms"),
        "the measured cell holds a number in ms: {rule}"
    );
    let total = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "total")
        .expect("the total metric")
        .clone();
    let stats = total["stats"].as_array().expect("a stats list");
    let p90 = stats
        .iter()
        .find(|s| s["stat"] == "p90")
        .expect("p90 is shown")
        .clone();
    assert!(
        p90["value"].as_f64().expect("a number") > 0.0,
        "the p90 the limit asked for: {p90}"
    );

    let md = std::fs::read_to_string(out.join("report.md")).expect("report");
    assert!(
        md.contains("metric total p90"),
        "the rules table has the row: {md}"
    );
    let metrics_at = md.find("## Metrics").expect("the metrics section");
    let ua = md.find("## By user-agent class").expect("the ua section");
    assert!(
        md[metrics_at..ua].contains("p90"),
        "the metrics table shows p90: {}",
        &md[metrics_at..ua]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ramp_is_counted_apart_from_the_main_statistics() {
    let mock = Mock::start().await;
    let dir = workdir("ramp");
    let lines: Vec<String> = (0..12)
        .map(|i| {
            let uri = if i < 2 { "/broken" } else { "/fast" };
            line(1000.0 + 0.25 * f64::from(i), "c-one", uri, "GET", 200)
        })
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &mock.base(),
        "--label",
        "ramp",
        "--out",
        out.to_str().unwrap(),
        "--ramp-secs",
        "2",
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert_eq!(
        res.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        stdout.contains("ramp:    2 s, 4 records, the replay takes 1 s longer"),
        "{stdout}"
    );
    assert!(
        stdout.contains(
            "ramp: 2 s, 4 requests, 2 errors (body\u{d7}2); the statistics below leave the ramp out"
        ),
        "the ramp line is in the printed header: {stdout}"
    );

    let rows = csv_rows(&out, "requests.csv");
    assert_eq!(rows.len(), 12, "every request is sent, the ramp included");
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse report.json");
    let ramp = &json["ramp"];
    assert_eq!(ramp["secs"], 2.0);
    assert_eq!(ramp["until_ts"], 1001.0);
    assert_eq!(ramp["requests"], 4);
    assert_eq!(ramp["errors"], 2);
    assert_eq!(ramp["error_kinds"]["body"], 2);
    assert_eq!(json["summary"]["errors"], 0, "the ramp errors stay out");
    assert_eq!(json["summary"]["corpus_lines"], 12);
    let total = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "total")
        .expect("the total metric");
    assert_eq!(
        total["samples"].as_u64().unwrap() + total["missing"].as_u64().unwrap(),
        8,
        "only the 8 requests after the ramp: {total}"
    );
    let ua = &json["ua"][0];
    assert_eq!(ua["n"], 8, "the class table leaves the ramp out: {ua}");
    assert_eq!(ua["now"]["200"], 8);
    let head = std::fs::read_to_string(out.join("requests.csv")).expect("csv");
    let header = head.lines().next().expect("a header");
    assert!(header.ends_with(",metric_first_byte,in_ramp"), "{header}");
    let marked: Vec<&str> = rows.iter().map(|r| r.last().unwrap().as_str()).collect();
    assert_eq!(
        marked,
        ["1", "1", "1", "1", "0", "0", "0", "0", "0", "0", "0", "0"]
    );

    let probe = csv_rows(&out, "probe.csv");
    let ramp_probes = probe.iter().filter(|r| r[0] == "ramp").count();
    let replay_probes = probe.iter().filter(|r| r[0] == "replay").count();
    assert!(
        ramp_probes >= 1,
        "the pass at 1 s is in the ramp: {probe:?}"
    );
    assert_eq!(json["probe"][0]["replay_samples"], replay_probes);

    let hits = mock.state.hits.lock().await.clone();
    assert!(hits.iter().all(|h| h.header("x-reflood-warm").is_none()));
    assert!(json.get("warm").is_none(), "no warm-up, no key");
    assert!(
        !stdout.contains("warm-up"),
        "no warm-up line or time: {stdout}"
    );
}

async fn ramp_run(
    name: &str,
    lines: &[String],
    extra: &[&str],
) -> (Option<i32>, serde_json::Value, Vec<Vec<String>>, WorkDir) {
    let mock = Mock::start().await;
    let dir = workdir(name);
    let corpus = write_corpus(&dir, lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let base = mock.base();
    let mut args = vec![
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &base,
        "--label",
        name,
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ];
    args.extend_from_slice(extra);
    let res = reflood(&args).await;
    let json = serde_json::from_str(
        &std::fs::read_to_string(out.join("report.json")).unwrap_or_else(|_| {
            panic!(
                "no report.json; stderr: {}",
                String::from_utf8_lossy(&res.stderr)
            )
        }),
    )
    .expect("parse report.json");
    let rows = csv_rows(&out, "requests.csv");
    (res.status.code(), json, rows, dir)
}

fn lines_with_one_5xx(at: u32) -> Vec<String> {
    (0..12)
        .map(|i| {
            let uri = if i == at { "/fail-500" } else { "/fast" };
            line(1000.0 + 0.25 * f64::from(i), "c-one", uri, "GET", 200)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ramp_5xx_leaves_the_5xx_rule_alone_and_a_main_5xx_fails_it() {
    let ramp = ["--ramp-secs", "2"];
    let (code, json, _, _) = ramp_run("ramp-5xx-in", &lines_with_one_5xx(1), &ramp).await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    assert_eq!(json["verdict"], "PASS");
    assert_eq!(json["summary"]["replay_5xx"], 0, "the ramp 5xx stays out");
    assert_eq!(json["ramp"]["requests"], 4);

    let (code, json, _, _) = ramp_run("ramp-5xx-out", &lines_with_one_5xx(8), &ramp).await;
    assert_eq!(code, Some(1), "{}", json["reason"]);
    assert_eq!(json["verdict"], "FAIL");
    assert_eq!(json["summary"]["replay_5xx"], 1, "a main 5xx counts");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ramp_at_double_speed_ends_at_half_the_corpus_time() {
    let dir = workdir("ramp-speed-metrics");
    let metrics_file = dir.join("rate.toml");
    std::fs::write(
        &metrics_file,
        "[metrics]\ntotal = { timer = [\"sent\", \"end\"], report = [\"sum\", \"rate\"] }\n",
    )
    .expect("write metrics");
    let lines: Vec<String> = (0..16)
        .map(|i| line(1000.0 + 0.25 * f64::from(i), "c-one", "/fast", "GET", 200))
        .collect();
    let (code, json, rows, _) = ramp_run(
        "ramp-speed",
        &lines,
        &[
            "--speed",
            "2",
            "--ramp-secs",
            "2",
            "--metrics",
            metrics_file.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    assert_eq!(json["ramp"]["until_ts"], 1002.0);
    assert_eq!(json["ramp"]["requests"], 8);
    let marked = rows.iter().filter(|r| r.last().unwrap() == "1").count();
    assert_eq!(marked, 8);

    let stat = |n: &str| {
        json["metrics"][0]["stats"]
            .as_array()
            .expect("stats")
            .iter()
            .find(|s| s["stat"] == n)
            .unwrap_or_else(|| panic!("the {n} stat"))["value"]
            .as_f64()
            .unwrap()
    };
    let replay_secs = json["summary"]["replay_secs"].as_f64().unwrap();
    let want = stat("sum") / (replay_secs - 2.0);
    assert!(
        (stat("rate") - want).abs() <= want * 1e-9,
        "rate {} against sum / (replay_secs - ramp) {want}",
        stat("rate")
    );

    let planned: Vec<f64> = rows
        .iter()
        .map(|r| r[1].parse::<f64>().unwrap() - r[2].parse::<f64>().unwrap() / 1000.0)
        .collect();
    let span = planned[15] - planned[0];
    assert!(
        (2.87..2.88).contains(&span),
        "planned send span {span} s, want 2.875"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_write_error_keeps_the_reports_and_exits_2() {
    let mock = Mock::start().await;
    let dir = workdir("rows-error");
    let lines: Vec<String> = (0..20)
        .map(|i| line(1000.0 + 0.01 * f64::from(i), "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    std::fs::create_dir_all(&out).expect("out dir");
    std::os::unix::fs::symlink("/dev/full", out.join("requests.csv")).expect("link");
    let base = mock.base();
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &base,
        "--label",
        "rows-error",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ])
    .await;
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert_eq!(res.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("requests.csv"), "{stderr}");
    assert!(out.join("report.md").exists(), "the report is kept");
    assert!(out.join("report.json").exists(), "the report is kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_answer_keeps_its_row_in_schedule_order() {
    let mut lines = vec![line(1000.0, "c-one", "/slow", "GET", 200)];
    lines.extend((1..6).map(|i| line(1000.0 + 0.01 * f64::from(i), "c-one", "/fast", "GET", 200)));
    let (code, json, rows, _) = ramp_run("csv-order", &lines, &[]).await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    let uris: Vec<&str> = rows.iter().map(|r| r[6].as_str()).collect();
    assert_eq!(uris, ["/slow", "/fast", "/fast", "/fast", "/fast", "/fast"]);
    let ts: Vec<f64> = rows.iter().map(|r| r[0].parse().expect("a ts")).collect();
    assert!(ts.is_sorted(), "{ts:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_report_statistics_match_the_rows_of_requests_csv() {
    let lines: Vec<String> = (0..40)
        .map(|i| {
            let uri = if i % 4 == 0 { "/slow" } else { "/fast" };
            line(1000.0 + 0.02 * f64::from(i), "c-one", uri, "GET", 200)
        })
        .collect();
    let (code, json, rows, dir) = ramp_run("csv-stats", &lines, &[]).await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    assert_eq!(rows.len(), 40);
    let exact = |col: usize, p: f64| -> f64 {
        let mut v: Vec<f64> = rows
            .iter()
            .map(|r| r[col].parse().expect("a number"))
            .collect();
        v.sort_by(f64::total_cmp);
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss
        )]
        let idx = ((p * v.len() as f64).floor() as usize).min(v.len() - 1);
        v[idx]
    };
    let close = |what: &str, csv: f64, report: f64| {
        assert!(
            (csv - report).abs() <= 0.001 + csv.abs() / 4096.0,
            "{what}: requests.csv gives {csv}, the report {report}"
        );
    };
    let csv = dir.join("out").join("requests.csv");
    let head = std::fs::read_to_string(csv).expect("requests.csv");
    let total_col = head
        .lines()
        .next()
        .and_then(|h| h.split(',').position(|c| c == "metric_total"))
        .expect("a metric_total column");
    let total = json["metrics"]
        .as_array()
        .expect("metrics")
        .iter()
        .find(|m| m["name"] == "total")
        .expect("the total metric");
    let stat = |name: &str| {
        total["stats"]
            .as_array()
            .expect("stats")
            .iter()
            .find(|s| s["stat"] == name)
            .and_then(|s| s["value"].as_f64())
            .expect("a statistic")
    };
    for (name, p) in [("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1.0)] {
        close(name, exact(total_col, p), stat(name));
    }
    let ua = &json["ua"][0];
    close(
        "ua p50",
        exact(10, 0.50),
        ua["p50_ms"].as_f64().expect("p50"),
    );
    close(
        "ua max",
        exact(10, 1.0),
        ua["max_ms"].as_f64().expect("max"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_requests_csv_writes_no_rows_file() {
    let mock = Mock::start().await;
    let dir = workdir("no-csv");
    let lines: Vec<String> = (0..5)
        .map(|i| line(1000.0 + 0.01 * f64::from(i), "c-one", "/fast", "GET", 200))
        .collect();
    let corpus = write_corpus(&dir, &lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    std::fs::create_dir_all(&out).expect("out dir");
    std::fs::write(out.join("requests.csv"), "rows of an earlier run\n").expect("old file");
    let base = mock.base();
    let res = reflood(&[
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        &base,
        "--label",
        "no-csv",
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
        "--no-requests-csv",
    ])
    .await;
    assert_eq!(
        res.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        !out.join("requests.csv").exists(),
        "no rows file, not even the old one"
    );
    assert!(out.join("probe.csv").exists() && out.join("guard.csv").exists());
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("report"))
            .expect("json");
    assert_eq!(json["ua"][0]["now"]["200"], 5, "every request is counted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_at_the_exact_ramp_end_is_in_the_main_window() {
    let lines: Vec<String> = (0..16)
        .map(|i| line(1000.0 + 0.25 * f64::from(i), "c-one", "/fast", "GET", 200))
        .collect();
    let (code, json, rows, _) = ramp_run("ramp-edge", &lines, &["--ramp-secs", "7.5"]).await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    assert_eq!(json["ramp"]["until_ts"], 1003.75);
    assert_eq!(
        json["ramp"]["requests"], 15,
        "only the records below the end"
    );
    assert_eq!(json["ua"][0]["n"], 1, "the last record is the main window");
    assert_eq!(rows.last().unwrap().last().unwrap(), "0");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ramp_starts_at_the_start_of_an_explicit_window() {
    let lines: Vec<String> = (0..16)
        .map(|i| line(1000.0 + 0.25 * f64::from(i), "c-one", "/fast", "GET", 200))
        .collect();
    let (code, json, rows, _) = ramp_run(
        "ramp-range",
        &lines,
        &[
            "--from",
            "1970-01-01T00:16:41Z",
            "--to",
            "1970-01-01T00:16:44Z",
            "--ramp-secs",
            "2",
        ],
    )
    .await;
    assert_eq!(code, Some(0), "{}", json["reason"]);
    assert_eq!(rows.len(), 12);
    assert_eq!(json["ramp"]["until_ts"], 1002.0);
    assert_eq!(json["ramp"]["requests"], 4);
    assert_eq!(json["summary"]["corpus_lines"], 12);
}

async fn warm_run(
    name: &str,
    base: &str,
    lines: &[String],
    extra: &[&str],
) -> (std::process::Output, Option<serde_json::Value>, WorkDir) {
    let dir = workdir(name);
    let corpus = write_corpus(&dir, lines);
    let routes = write_routes(&dir, &["/robots.txt"]);
    let out = dir.join("out");
    let mut args = vec![
        "run",
        "--corpus",
        corpus.to_str().unwrap(),
        "--base",
        base,
        "--label",
        name,
        "--out",
        out.to_str().unwrap(),
        "--control-passes",
        "1",
        "--probe-every-secs",
        "1",
        "--probe-routes",
        routes.to_str().unwrap(),
    ];
    args.extend_from_slice(extra);
    let res = reflood(&args).await;
    let json = std::fs::read_to_string(out.join("report.json"))
        .ok()
        .map(|t| serde_json::from_str(&t).expect("parse report.json"));
    (res, json, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_warm_up_opens_its_connections_before_the_replay() {
    let mock = Mock::start().await;
    mock.state.warm_expected.store(4, Ordering::SeqCst);
    let (res, json, _) = warm_run(
        "warm",
        &mock.base(),
        &[line(1000.0, "c-one", "/fast", "GET", 200)],
        &[
            "--pool-max-idle-per-host",
            "4",
            "--warm-connections",
            "4",
            "--header",
            "X-Test:1",
        ],
    )
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert_eq!(
        res.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        stdout.contains("warm-up: 4 of 4 connections opened in "),
        "{stdout}"
    );
    assert!(stdout.contains(" + warm-up "), "{stdout}");
    assert!(stdout.contains(" + replay "), "{stdout}");

    let hits = mock.state.hits.lock().await.clone();
    let warm: Vec<_> = hits
        .iter()
        .filter(|h| h.header("x-reflood-warm") == Some("1"))
        .collect();
    assert_eq!(warm.len(), 4, "{hits:?}");
    for h in &warm {
        assert_eq!(h.method, "HEAD");
        assert_eq!(h.uri, "/");
        assert_eq!(h.run, "warm");
        assert!(
            h.ua.starts_with("Mozilla/5.0 (compatible; reflood/"),
            "{h:?}"
        );
        assert_eq!(h.header("x-test"), Some("1"), "the --header pairs");
    }
    let mut ports: Vec<u16> = warm.iter().map(|h| h.port).collect();
    ports.sort_unstable();
    ports.dedup();
    assert_eq!(ports.len(), 4, "one connection per warm-up request");
    let last_warm = hits
        .iter()
        .rposition(|h| h.header("x-reflood-warm").is_some())
        .unwrap();
    let first_replay = hits.iter().position(|h| h.uri == "/fast").unwrap();
    assert!(
        last_warm < first_replay,
        "the warm-up comes first: {hits:?}"
    );
    assert!(
        ports.contains(&hits[first_replay].port),
        "the replay reuses a warm connection: {hits:?}"
    );

    let json = json.expect("report.json");
    let block = &json["warm"];
    assert_eq!(block["requested"], 4);
    assert_eq!(block["opened"], 4);
    assert_eq!(block["errors"], 0);
    assert!(block["secs"].as_f64().unwrap() >= 0.0);
    assert_eq!(json["summary"]["errors"], 0);
    assert_eq!(
        json["summary"]["physical_calls"], 1,
        "the warm-up is not a call"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_source_address_warms_its_own_pool() {
    let mock = Mock::start().await;
    mock.state.warm_expected.store(4, Ordering::SeqCst);
    let (res, json, _) = warm_run(
        "warm-peers",
        &mock.base(),
        &[
            line(1000.0, "c-one", "/fast", "GET", 200),
            line(1000.2, "c-two", "/fast", "GET", 200),
        ],
        &[
            "--source-range",
            "127.0.0.0/24",
            "--pool-max-idle-per-host",
            "2",
            "--warm-connections",
            "2",
        ],
    )
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert_eq!(
        res.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {}",
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        stdout.contains("warm-up: 4 of 4 connections opened in ")
            && stdout.contains(" s (2 per pool, 2 pools)"),
        "{stdout}"
    );
    let hits = mock.state.hits.lock().await.clone();
    for peer in ["127.0.0.2", "127.0.0.3"] {
        let mut ports: Vec<u16> = hits
            .iter()
            .filter(|h| h.peer == peer && h.header("x-reflood-warm").is_some())
            .map(|h| h.port)
            .collect();
        assert_eq!(ports.len(), 2, "{peer}: {hits:?}");
        ports.sort_unstable();
        ports.dedup();
        assert_eq!(ports.len(), 2, "{peer}: one connection per request");
    }
    let json = json.expect("report.json");
    assert_eq!(json["warm"]["requested"], 4);
    assert_eq!(json["warm"]["opened"], 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_warm_up_against_a_closed_port_reports_the_errors_and_goes_on() {
    let lines = [line(1000.0, "c-one", "/fast", "GET", 200)];
    let closed = "http://127.0.0.1:1";
    let (res, json, _) = warm_run(
        "warm-closed",
        closed,
        &lines,
        &["--pool-max-idle-per-host", "2", "--warm-connections", "2"],
    )
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(
        stdout.contains("warm-up: 0 of 2 connections opened in "),
        "{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("warning: warm-up: 2 of 2 requests got no answer; the run goes on"),
        "{stderr}"
    );
    let json = json.expect("the run goes on to the report");
    assert_eq!(json["warm"]["requested"], 2);
    assert_eq!(json["warm"]["opened"], 0);
    assert_eq!(json["warm"]["errors"], 2);

    let (cold, cold_json, _) = warm_run(
        "warm-closed-cold",
        closed,
        &lines,
        &["--pool-max-idle-per-host", "2", "--warm-connections", "0"],
    )
    .await;
    assert_eq!(
        res.status.code(),
        cold.status.code(),
        "the warm-up errors do not change the verdict"
    );
    assert_eq!(json["verdict"], cold_json.expect("report.json")["verdict"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cap_holds_the_requests_in_flight() {
    let mock = Mock::start().await;
    mock.state.warm_expected.store(2, Ordering::SeqCst);
    let lines: Vec<String> = (0..6)
        .map(|_| line(1000.0, "c-one", "/hold", "GET", 200))
        .collect();
    let (res, json, dir) = warm_run(
        "max-in-flight",
        &mock.base(),
        &lines,
        &[
            "--max-in-flight",
            "2",
            "--pool-max-idle-per-host",
            "2",
            "--warm-connections",
            "2",
        ],
    )
    .await;
    let stdout = String::from_utf8_lossy(&res.stdout);
    assert_eq!(res.status.code(), Some(0), "{stdout}");
    assert!(
        stdout.contains("cap:     at most 2 requests in flight"),
        "{stdout}"
    );
    assert!(
        stdout.contains("cap: at most 2 in flight, peak 2; cap wait p50 "),
        "{stdout}"
    );
    assert!(
        stdout.contains("; from the planned time to the end of the answer p50 "),
        "{stdout}"
    );
    assert!(!stdout.contains("TOOL-LAGGED"), "{stdout}");

    let json = json.expect("report.json");
    assert_eq!(json["verdict"], "PASS");
    assert_eq!(json["summary"]["max_inflight"], 2);
    let lag = json["summary"]["send_lag_p99_ms"].as_f64().unwrap();
    assert!(lag < 50.0, "the cap wait is not send lag: {lag} ms");
    let cap = &json["cap"];
    assert_eq!(cap["max_in_flight"], 2);
    assert_eq!(cap["peak"], 2);
    let stat = |block: &str, k: usize| cap[block][k].as_f64().unwrap();
    assert!((90.0..195.0).contains(&stat("wait_ms", 0)), "{cap}");
    assert!((190.0..1000.0).contains(&stat("wait_ms", 2)), "{cap}");
    assert!((90.0..195.0).contains(&stat("latency_ms", 2)), "{cap}");
    assert!(stat("planned_ms", 2) >= 290.0, "{cap}");

    let rows = csv_rows(&dir.join("out"), "requests.csv");
    assert_eq!(rows.len(), 6);
    let sent: Vec<f64> = rows.iter().map(|r| r[1].parse().unwrap()).collect();
    assert!(
        sent[4] - sent[0] >= 0.19 && sent[5] - sent[0] >= 0.19,
        "{sent:?}"
    );
    assert!(
        rows.iter().all(|r| r[2].parse::<f64>().unwrap() < 50.0),
        "{rows:?}"
    );

    let hits = mock.state.hits.lock().await.clone();
    let mut ports: Vec<u16> = hits
        .iter()
        .filter(|h| h.uri != "/robots.txt")
        .map(|h| h.port)
        .collect();
    ports.sort_unstable();
    ports.dedup();
    assert!(ports.len() <= 3, "{ports:?}");
}
