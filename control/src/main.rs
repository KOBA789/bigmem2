//! BIG MEMORY 2 control server: relays donor WebRTC offers to the storage server and serves its latest
//! status snapshot. The storage server dials in (WebSocket /storage; a new connection replaces the old
//! one); donors use POST /offer and GET /status. Never touches shard data. No authentication: trusted
//! networks only. Contracts: PROTOCOL.md.

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use log::{info, warn};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot};
use tower_http::cors::{Any, CorsLayer};

/// BIG MEMORY 2 control server: offer relay and status for donor pages.
#[derive(clap::Parser)]
#[command(version)]
struct Args {
    /// HTTP listen address (donor API and storage WebSocket). No auth: trusted networks only
    #[arg(long, env = "BIGMEM2_CONTROL_LISTEN", default_value = "0.0.0.0:8793")]
    listen: SocketAddr,
    /// Seconds to wait for the storage server's answer to an offer
    #[arg(long, env = "BIGMEM2_OFFER_TIMEOUT_SECS", default_value_t = 15)]
    offer_timeout_secs: u64,
    /// Maximum offers awaiting an answer at once
    #[arg(long, env = "BIGMEM2_MAX_PENDING_OFFERS", default_value_t = 32)]
    max_pending_offers: usize,
    /// Seconds after which the last status snapshot is reported stale
    #[arg(long, env = "BIGMEM2_STALE_SECS", default_value_t = 5)]
    stale_secs: u64,
}

type Answer = Result<Value, String>;

struct Ctl {
    args: Args,
    /// The current storage connection: (connection number, outgoing messages).
    storage: Mutex<Option<(u64, mpsc::Sender<String>)>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Answer>>>,
    /// Latest status: (snapshot, wall-clock receipt, monotonic receipt).
    status: Mutex<Option<(Value, SystemTime, Instant)>>,
    next: AtomicU64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = <Args as clap::Parser>::parse();
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let listen = args.listen;
    let ctl = Arc::new(Ctl {
        args,
        storage: Mutex::new(None),
        pending: Mutex::new(HashMap::new()),
        status: Mutex::new(None),
        next: AtomicU64::new(1),
    });
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE]);
    let router = Router::new()
        .route("/storage", get(storage))
        .route("/offer", post(offer))
        .route("/status", get(status))
        .layer(cors)
        .with_state(ctl);
    let http = tokio::net::TcpListener::bind(listen).await?;
    info!("http {listen}");
    axum::serve(http, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn storage(State(c): State<Arc<Ctl>>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |ws| storage_conn(c, ws))
}

async fn storage_conn(c: Arc<Ctl>, mut ws: WebSocket) {
    let n = c.next.fetch_add(1, Relaxed);
    let (tx, mut rx) = mpsc::channel(c.args.max_pending_offers);
    *c.storage.lock().unwrap() = Some((n, tx));
    info!("storage {n}: connected");
    loop {
        tokio::select! {
            m = ws.recv() => match m {
                Some(Ok(Message::Text(t))) => on_storage_msg(&c, &t),
                Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                Some(Ok(_)) => {}
            },
            m = rx.recv() => match m {
                // None: replaced by a newer connection
                Some(m) => if ws.send(Message::Text(m.into())).await.is_err() { break },
                None => break,
            },
        }
    }
    let mut s = c.storage.lock().unwrap();
    if s.as_ref().is_some_and(|(m, _)| *m == n) {
        *s = None;
        c.pending.lock().unwrap().clear(); // waiting offers fail now instead of timing out
    }
    info!("storage {n}: disconnected");
}

fn on_storage_msg(c: &Ctl, t: &str) {
    let Ok(m) = serde_json::from_str::<Value>(t) else {
        return warn!("storage: bad JSON");
    };
    let answer = match m["type"].as_str() {
        Some("status") => {
            let now = (m["status"].clone(), SystemTime::now(), Instant::now());
            *c.status.lock().unwrap() = Some(now);
            return;
        }
        Some("answer") => Ok(m["sdp"].clone()),
        Some("error") => Err(m["error"].as_str().unwrap_or("error").to_string()),
        _ => return warn!("storage: unexpected message {t:.200}"),
    };
    let tx = m["id"]
        .as_u64()
        .and_then(|id| c.pending.lock().unwrap().remove(&id));
    if let Some(tx) = tx {
        let _ = tx.send(answer);
    }
}

/// Relays an RTCSessionDescription offer to the storage server and returns its answer.
async fn offer(State(c): State<Arc<Ctl>>, Json(sdp): Json<Value>) -> Response {
    let err = |code, msg: &str| (code, msg.to_string()).into_response();
    let Some(tx) = c.storage.lock().unwrap().as_ref().map(|(_, tx)| tx.clone()) else {
        return err(StatusCode::SERVICE_UNAVAILABLE, "storage not connected");
    };
    let id = c.next.fetch_add(1, Relaxed);
    let (otx, orx) = oneshot::channel();
    {
        let mut p = c.pending.lock().unwrap();
        if p.len() >= c.args.max_pending_offers {
            return err(StatusCode::SERVICE_UNAVAILABLE, "too many pending offers");
        }
        p.insert(id, otx);
    }
    let msg = json!({"type": "offer", "id": id, "sdp": sdp}).to_string();
    let r = if tx.try_send(msg).is_err() {
        Err(err(StatusCode::SERVICE_UNAVAILABLE, "storage busy"))
    } else {
        match tokio::time::timeout(Duration::from_secs(c.args.offer_timeout_secs), orx).await {
            Ok(Ok(Ok(answer))) => Ok(Json(answer).into_response()),
            Ok(Ok(Err(e))) => Err(err(StatusCode::BAD_GATEWAY, &e)),
            Ok(Err(_)) => Err(err(StatusCode::BAD_GATEWAY, "storage disconnected")),
            Err(_) => Err(err(StatusCode::GATEWAY_TIMEOUT, "storage did not answer")),
        }
    };
    c.pending.lock().unwrap().remove(&id);
    r.unwrap_or_else(|e| e)
}

async fn status(State(c): State<Arc<Ctl>>) -> Json<Value> {
    let connected = c.storage.lock().unwrap().is_some();
    let s = c.status.lock().unwrap().clone();
    let (status, received_at, age_ms) = match s {
        Some((v, at, t)) => {
            let at = at
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            (v, Some(at), Some(t.elapsed().as_millis() as u64))
        }
        None => (Value::Null, None, None),
    };
    let stale = !connected || age_ms.is_none_or(|a| a > c.args.stale_secs * 1000);
    Json(json!({
        "connected": connected,
        "received_at": received_at,
        "age_ms": age_ms,
        "stale": stale,
        "status": status,
    }))
}
