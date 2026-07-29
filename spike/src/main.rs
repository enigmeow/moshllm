use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Spike {
    /// Unix-millis instant until which upstream bytes are suppressed.
    outage_until_ms: Arc<AtomicU64>,
    started: Instant,
}

impl Spike {
    fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }
    fn in_outage(&self) -> bool {
        self.now_ms() < self.outage_until_ms.load(Ordering::SeqCst)
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    let state = Spike {
        outage_until_ms: Arc::new(AtomicU64::new(0)),
        started: Instant::now(),
    };
    let app = Router::new()
        .route("/v1/messages", post(messages))
        .route("/spike/outage", post(outage))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:7345").await.unwrap();
    tracing::info!("spike listening on 127.0.0.1:7345");
    axum::serve(listener, app).await.unwrap();
}

async fn outage(State(s): State<Spike>, Query(q): Query<Vec<(String, String)>>) -> StatusCode {
    let secs: u64 = q
        .iter()
        .find(|(k, _)| k == "secs")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(60);
    let until = s.now_ms() + secs * 1000;
    s.outage_until_ms.store(until, Ordering::SeqCst);
    tracing::warn!("injecting {}s outage", secs);
    StatusCode::ACCEPTED
}

async fn messages(State(s): State<Spike>, headers: HeaderMap, body: String) -> Response {
    let client = reqwest::Client::new();
    let mut req = client
        .post("https://api.anthropic.com/v1/messages")
        .header("content-type", "application/json")
        .body(body);
    for name in ["authorization", "x-api-key", "anthropic-version", "anthropic-beta"] {
        if let Some(v) = headers.get(name) {
            req = req.header(name, v);
        }
    }
    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("upstream error: {e}");
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .unwrap();
        }
    };

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(64);
    let s2 = s.clone();
    tokio::spawn(async move {
        let mut stream = upstream.bytes_stream();
        let mut held: Vec<bytes::Bytes> = Vec::new();
        let mut ping = tokio::time::interval(Duration::from_secs(15));
        ping.tick().await; // consume immediate first tick
        let mut housekeep = tokio::time::interval(Duration::from_millis(500));
        let mut upstream_done = false;
        loop {
            tokio::select! {
                chunk = stream.next(), if !upstream_done => match chunk {
                    Some(Ok(b)) => {
                        if s2.in_outage() {
                            held.push(b);
                        } else {
                            for h in held.drain(..) {
                                if tx.send(Ok(h)).await.is_err() { return; }
                            }
                            if tx.send(Ok(b)).await.is_err() { return; }
                        }
                    }
                    Some(Err(e)) => {
                        tracing::error!("stream error: {e}");
                        upstream_done = true;
                    }
                    None => {
                        if s2.in_outage() {
                            tracing::warn!(
                                "upstream completed during outage; holding {} chunks until the window ends",
                                held.len()
                            );
                        } else {
                            tracing::info!("upstream completed");
                        }
                        upstream_done = true;
                    }
                },
                _ = ping.tick() => {
                    if s2.in_outage() {
                        let p = bytes::Bytes::from_static(
                            b"event: ping\ndata: {\"type\":\"ping\"}\n\n"
                        );
                        if tx.send(Ok(p)).await.is_err() { return; }
                        tracing::info!("emitted keepalive ping");
                    } else if !held.is_empty() {
                        for h in held.drain(..) {
                            if tx.send(Ok(h)).await.is_err() { return; }
                        }
                        tracing::info!("outage ended; flushed held chunks");
                    }
                }
                _ = housekeep.tick() => {
                    if !s2.in_outage() && !held.is_empty() {
                        for h in held.drain(..) {
                            if tx.send(Ok(h)).await.is_err() { return; }
                        }
                        tracing::info!("outage ended; flushed held chunks");
                    }
                    if upstream_done && !s2.in_outage() && held.is_empty() {
                        return;
                    }
                }
            }
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from_stream(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
        .unwrap()
}

async fn count_tokens(State(s): State<Spike>, headers: HeaderMap, body: String) -> Response {
    // Hold for the duration of any active outage, then answer for real.
    while s.in_outage() {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let client = reqwest::Client::new();
    let mut req = client
        .post("https://api.anthropic.com/v1/messages/count_tokens")
        .header("content-type", "application/json")
        .body(body);
    for name in ["authorization", "x-api-key", "anthropic-version", "anthropic-beta"] {
        if let Some(v) = headers.get(name) {
            req = req.header(name, v);
        }
    }
    match req.send().await {
        Ok(r) => {
            let status = r.status();
            let text = r.text().await.unwrap_or_default();
            Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(Body::from(text))
                .unwrap()
        }
        Err(_) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::empty())
            .unwrap(),
    }
}
