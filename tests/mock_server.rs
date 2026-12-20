use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use tokio::sync::{Mutex, Notify};
use tokio_stream::StreamExt as _;

#[derive(Debug, Clone)]
pub struct Hit {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub peer: String,
    pub port: u16,
    pub method: String,
    pub uri: String,
    pub ua: String,
    pub run: String,
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Option<Vec<u8>>,
}

impl Hit {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(name)
            .and_then(|vals| vals.first().map(String::as_str))
    }

    pub fn header_values(&self, name: &str) -> &[String] {
        self.headers.get(name).map_or(&[], Vec::as_slice)
    }
}

#[derive(Debug, Default)]
pub struct MockState {
    pub hits: Mutex<Vec<Hit>>,
    pub metric_value: f64,
    pub metrics_dead: AtomicBool,
    pub warm_expected: AtomicU64,
    pub warm_seen: AtomicU64,
    pub warm_ready: Notify,
}

impl MockState {
    pub async fn hits_for(&self, path: &str) -> Vec<Hit> {
        self.hits
            .lock()
            .await
            .iter()
            .filter(|h| h.uri == path)
            .cloned()
            .collect()
    }

    #[cfg(target_os = "linux")]
    pub async fn peers(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .hits
            .lock()
            .await
            .iter()
            .map(|h| h.peer.clone())
            .collect();
        v.sort();
        v.dedup();
        v
    }
}

pub struct Mock {
    pub addr: SocketAddr,
    pub state: Arc<MockState>,
}

impl Mock {
    pub async fn start() -> Self {
        Self::with_metric(0.0).await
    }

    pub async fn with_metric(value: f64) -> Self {
        let state = Arc::new(MockState {
            hits: Mutex::new(Vec::new()),
            metric_value: value,
            metrics_dead: AtomicBool::new(false),
            warm_expected: AtomicU64::new(0),
            warm_seen: AtomicU64::new(0),
            warm_ready: Notify::new(),
        });
        let app = Router::new()
            .fallback(handle)
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind port 0");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        Self { addr, state }
    }

    pub fn base(&self) -> String {
        format!("http://{}", self.addr)
    }
}

async fn handle(
    State(state): State<Arc<MockState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    req: Request<Body>,
) -> Response {
    let uri = req.uri().to_string();
    let method = req.method().to_string();
    let body: axum::body::Bytes = axum::body::to_bytes(req.into_body(), 1 << 20)
        .await
        .unwrap_or_default();
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string()
    };
    let mut all: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in &headers {
        all.entry(k.as_str().to_lowercase())
            .or_default()
            .push(v.to_str().unwrap_or_default().to_string());
    }
    state.hits.lock().await.push(Hit {
        peer: peer.ip().to_string(),
        port: peer.port(),
        method,
        uri: uri.clone(),
        ua: header("user-agent"),
        run: header("x-reflood-run"),
        headers: all,
        body: (!body.is_empty()).then(|| body.to_vec()),
    });

    // Hold the warm-up answers until all arrived, so no answer frees a
    // connection that another warm-up request could take.
    if header("x-reflood-warm") == "1" {
        let expected = state.warm_expected.load(Ordering::SeqCst);
        if state.warm_seen.fetch_add(1, Ordering::SeqCst) + 1 >= expected {
            state.warm_ready.notify_waiters();
        } else {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let woken = state.warm_ready.notified();
                    if state.warm_seen.load(Ordering::SeqCst) >= expected {
                        break;
                    }
                    woken.await;
                }
            })
            .await;
        }
    }

    let path = uri.split('?').next().unwrap_or("/").to_string();
    match path.as_str() {
        "/slow" => {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            (StatusCode::OK, "slow").into_response()
        }
        "/hold" => {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            (StatusCode::OK, "held").into_response()
        }
        "/hang" => {
            tokio::time::sleep(std::time::Duration::from_secs(8)).await;
            (StatusCode::OK, "late").into_response()
        }
        "/old" => redirect("/fast"),
        "/loop" => redirect("/loop"),
        "/away" => redirect("http://203.0.113.1/"),
        "/metrics" => {
            if state.metrics_dead.load(Ordering::SeqCst) {
                return (StatusCode::INTERNAL_SERVER_ERROR, String::new()).into_response();
            }
            (
                StatusCode::OK,
                format!(
                    "# TYPE work_total counter\nwork_total {}\n",
                    state.metric_value
                ),
            )
                .into_response()
        }
        "/robots.txt" => (StatusCode::OK, "User-agent: *\n").into_response(),
        "/empty" => (StatusCode::OK, String::new()).into_response(),
        "/fail-500" => (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response(),
        "/broken" => {
            let items: Vec<Result<&str, std::io::Error>> = vec![
                Ok("one"),
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "cut",
                )),
            ];
            let stream = tokio_stream::iter(items).then(|item| async move {
                // The client must read the first chunk before the reset, or the reset
                // discards the buffered bytes.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                item
            });
            Body::from_stream(stream).into_response()
        }
        "/broken-json" => {
            let items: Vec<Result<&str, std::io::Error>> = vec![
                Ok("{\"usage\":{\"completion_tokens\":5}"),
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "cut",
                )),
            ];
            let stream = tokio_stream::iter(items).then(|item| async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                item
            });
            Body::from_stream(stream).into_response()
        }
        "/gaps-and-value" => {
            let chunks = vec![
                "data: {\"usage\":{\"n\":1}}\n\n".to_string(),
                "data: {\"usage\":{\"n\":2}}\n\n".to_string(),
                "data: {\"usage\":{\"n\":3}}\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(chunks).then(|c| async move {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                Ok::<_, std::convert::Infallible>(c)
            });
            Body::from_stream(stream).into_response()
        }
        "/two-pointers" => {
            let chunks = vec![
                "data: {\"usage\":{\"x\":1,\"y\":10}}\n\n".to_string(),
                "data: {\"usage\":{\"x\":2}}\n\n".to_string(),
                "data: {\"usage\":{\"y\":30}}\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(chunks).map(Ok::<_, std::convert::Infallible>);
            Body::from_stream(stream).into_response()
        }
        "/sse-loud-type" => (
            [(axum::http::header::CONTENT_TYPE, "TEXT/Event-Stream")],
            "data: {\"usage\":{\"completion_tokens\":4}}\n\ndata: [DONE]\n\n",
        )
            .into_response(),
        "/huge-line" => {
            let mut line = b"data: ".to_vec();
            line.resize(line.len() + (17 << 20), b'a');
            line.push(b'\n');
            line.extend_from_slice(b"data: {\"c\":1}\n\n");
            let stream = tokio_stream::iter(vec![line]).map(Ok::<_, std::convert::Infallible>);
            Body::from_stream(stream).into_response()
        }
        "/one-token" => {
            let chunks = vec![
                "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n".to_string(),
                "data: {\"choices\":[{\"delta\":{\"content\":\"t\"}}]}\n\n".to_string(),
                "data: [DONE]\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(chunks).map(Ok::<_, std::convert::Infallible>);
            Body::from_stream(stream).into_response()
        }
        "/split-sse" => {
            let first = b"data: {\"c\":".to_vec();
            let second = b"1}\n\n".to_vec();
            let stream = tokio_stream::iter(vec![first])
                .map(Ok::<_, std::convert::Infallible>)
                .chain(tokio_stream::iter(vec![second]).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }));
            Body::from_stream(stream).into_response()
        }
        "/sse" => {
            let role = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
            let contents: Vec<String> = (0..5)
                .map(|i| {
                    format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"t{i}\"}}}}]}}\n\n")
                })
                .collect();
            let tail = vec![
                "data: {\"usage\":{\"completion_tokens\":5}}\n\n".to_string(),
                "data: [DONE]\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(vec![role.to_string()])
                .map(Ok::<_, std::convert::Infallible>)
                .chain(tokio_stream::iter(contents).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }))
                .chain(tokio_stream::iter(tail).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }));
            Body::from_stream(stream).into_response()
        }
        "/sse-no-usage" => {
            let role = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
            let contents: Vec<String> = (0..5)
                .map(|i| {
                    format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"t{i}\"}}}}]}}\n\n")
                })
                .collect();
            let tail = vec!["data: [DONE]\n\n".to_string()];
            let stream = tokio_stream::iter(vec![role.to_string()])
                .map(Ok::<_, std::convert::Infallible>)
                .chain(tokio_stream::iter(contents).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }))
                .chain(tokio_stream::iter(tail).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }));
            Body::from_stream(stream).into_response()
        }
        "/anthropic" => {
            let start = "event: message_start\ndata: {\"type\":\"message_start\"}\n\n";
            let contents: Vec<String> = (0..5)
                .map(|i| {
                    format!(
                        "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"delta\":{{\"text\":\"t{i}\"}}}}\n\n"
                    )
                })
                .collect();
            let tail = vec![
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n".to_string(),
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(vec![start.to_string()])
                .map(Ok::<_, std::convert::Infallible>)
                .chain(tokio_stream::iter(contents).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }))
                .chain(tokio_stream::iter(tail).then(|c| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok::<_, std::convert::Infallible>(c)
                }));
            Body::from_stream(stream).into_response()
        }
        "/openai-json" => (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            "{\"choices\":[],\"usage\":{\"completion_tokens\":7}}",
        )
            .into_response(),
        "/anthropic-json" => (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            "{\"usage\":{\"output_tokens\":9}}",
        )
            .into_response(),
        "/big-json" => {
            let mut body = b"{\"usage\":{\"completion_tokens\":3".to_vec();
            while body.len() < (17 << 20) + 64 {
                body.extend_from_slice(b" ");
                if body.len().is_multiple_of(4096) {
                    body.push(b'\n');
                }
            }
            body.extend_from_slice(b"}}");
            (
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response()
        }
        "/hdr" => ([("x-remaining", "42")], "ok").into_response(),
        "/to-hdr" => {
            let mut r = redirect("/hdr");
            r.headers_mut()
                .insert("x-remaining", axum::http::HeaderValue::from_static("7"));
            r
        }
        "/counted" => {
            let chunks = vec![
                "data: {\"n\":\"x\"}\n\n".to_string(),
                "data: {\"n\":2}\n\n".to_string(),
                "data: {\"n\":3}\n\n".to_string(),
            ];
            let stream = tokio_stream::iter(chunks).map(Ok::<_, std::convert::Infallible>);
            Body::from_stream(stream).into_response()
        }
        "/dribble" => {
            let stream = tokio_stream::iter(["later"]).then(|chunk| async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                Ok::<_, std::convert::Infallible>(chunk)
            });
            Body::from_stream(stream).into_response()
        }
        _ => (StatusCode::OK, "ok").into_response(),
    }
}

fn redirect(to: &str) -> Response {
    Response::builder()
        .status(StatusCode::MOVED_PERMANENTLY)
        .header("location", to)
        .body(Body::empty())
        .expect("build redirect")
        .into_response()
}
