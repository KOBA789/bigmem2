//! BIG MEMORY 2: a block device whose pages live, erasure coded, in browser tabs.
//!
//! Star topology: browsers (donors) connect to this coordinator over a WebSocket and lend a TypedArray.
//! The coordinator serves NBD on loopback only. HTTP is meant to sit behind nginx + Cloudflare Access;
//! every HTTP request (page, status, WebSocket) must carry a valid Access JWT unless BIGMEM2_NOAUTH=1
//! (local tests on a loopback port only).

mod auth;
mod codec;
mod nbd;
mod rtc;
mod store;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use anyhow::Context;
use futures::{SinkExt, StreamExt};
use webrtc::data_channel::DataChannelEvent;
use log::{info, warn};
use std::sync::Arc;
use std::time::Duration;
use store::{Link, Store};

const SIZES_MIB: [u64; 4] = [64, 128, 256, 512];

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

struct App {
    store: Arc<Store>,
    rtc: rtc::Config,
    auth: Option<auth::Access>,
    origins: Vec<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let http_addr: String = env("BIGMEM2_HTTP", "127.0.0.1:8793".to_string());
    let nbd_addr: String = env("BIGMEM2_NBD", "127.0.0.1:10810".to_string());
    let cfg = store::Config {
        device_size: env::<u64>("BIGMEM2_DEVICE_MIB", 1024) << 20,
        grace: Duration::from_secs(env("BIGMEM2_GRACE_SECS", 60)),
        op_timeout: Duration::from_millis(env("BIGMEM2_OP_TIMEOUT_MS", 5000)),
        hedge: Duration::from_millis(env("BIGMEM2_HEDGE_MS", 300)),
        reserve: env("BIGMEM2_RESERVE", 0.1),
        donor_inflight: env("BIGMEM2_DONOR_INFLIGHT", 256),
        repair_pages_per_sec: env("BIGMEM2_REPAIR_PPS", 500),
    };
    let noauth = std::env::var("BIGMEM2_NOAUTH").as_deref() == Ok("1");
    let auth = match (std::env::var("ACCESS_ISSUER"), std::env::var("ACCESS_AUD")) {
        (Ok(i), Ok(a)) if !i.is_empty() && !a.is_empty() => Some(auth::Access::new(i, a)),
        _ if noauth => None,
        _ => anyhow::bail!("ACCESS_ISSUER/ACCESS_AUD not set (BIGMEM2_NOAUTH=1 only for local tests)"),
    };
    let origins = std::env::var("ALLOWED_ORIGINS").unwrap_or_default().split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    let store = Store::new(cfg);
    tokio::spawn(store.clone().maintain());
    tokio::spawn(broadcast(store.clone()));

    let nbd = tokio::net::TcpListener::bind(&nbd_addr).await?;
    tokio::spawn(nbd::serve(nbd, store.clone()));

    let app = Arc::new(App { store, rtc: rtc::Config::from_env()?, auth, origins });
    let router = Router::new()
        .route("/bigmem2/", get(|| async { ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], include_str!("../static/index.html")) }))
        .route("/bigmem2/api/status", get(|State(a): State<Arc<App>>| async move { Json(a.store.status()) }))
        .route("/bigmem2/ws", get(ws))
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app);
    let http = tokio::net::TcpListener::bind(&http_addr).await?;
    info!("http {http_addr} (/bigmem2/), nbd {nbd_addr}, auth {}", if noauth { "OFF" } else { "Cloudflare Access" });
    axum::serve(http, router).with_graceful_shutdown(async { let _ = tokio::signal::ctrl_c().await; }).await?;
    Ok(())
}

async fn guard(State(a): State<Arc<App>>, headers: HeaderMap, req: Request, next: Next) -> Response {
    if let Some(auth) = &a.auth {
        if let Err(why) = auth.verify(&headers).await {
            warn!("auth rejected: {why}");
            return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
        }
    }
    next.run(req).await
}

async fn ws(State(a): State<Arc<App>>, headers: HeaderMap, up: WebSocketUpgrade) -> Response {
    let origin = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()).unwrap_or("");
    if !a.origins.is_empty() && !a.origins.iter().any(|o| o == origin) {
        return (StatusCode::FORBIDDEN, "origin").into_response();
    }
    up.max_message_size(1 << 20).on_upgrade(move |s| donor(s, a))
}

/// One donor connection. The WebSocket is the control channel: a JSON hello {token, mib, label, transport},
/// then (transport "rtc") one offer/answer, then status pushes. Data frames go over the WebSocket itself
/// ("ws", the baseline) or over two WebRTC DataChannels ("rtc", see rtc.rs).
async fn donor(sock: WebSocket, a: Arc<App>) {
    let (mut sink, mut stream) = sock.split();
    let next_json = async |stream: &mut futures::stream::SplitStream<WebSocket>| -> Option<serde_json::Value> {
        match tokio::time::timeout(Duration::from_secs(20), stream.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => serde_json::from_str(&t).ok(),
            _ => None,
        }
    };
    let Some(h) = next_json(&mut stream).await else { return };
    let token = h["token"].as_str().unwrap_or("").chars().take(64).collect::<String>();
    let mib = h["mib"].as_u64().unwrap_or(0);
    let transport = if h["transport"] == "rtc" { "rtc" } else { "ws" };
    let label = format!("{} · {transport}", h["label"].as_str().unwrap_or("").chars().take(40).collect::<String>());
    if token.len() < 16 || !SIZES_MIB.contains(&mib) {
        let _ = sink.send(Message::Text(r#"{"type":"error","error":"bad hello"}"#.into())).await;
        return;
    }
    let inflight = a.store.cfg.donor_inflight;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(1024);
    let mut tasks = vec![];
    let mut peer = None;
    let link = if transport == "rtc" {
        let cfg = serde_json::json!({"type": "rtc-config", "iceServers": a.rtc.ice_json});
        if sink.send(Message::Text(cfg.to_string().into())).await.is_err() {
            return;
        }
        let p = async {
            let offer = next_json(&mut stream).await.filter(|m| m["type"] == "offer").context("no offer")?;
            let (answer, ready) = rtc::answer(&a.rtc, offer["sdp"].as_str().unwrap_or("")).await?;
            let msg = serde_json::json!({"type": "answer", "sdp": answer});
            sink.send(Message::Text(msg.to_string().into())).await?;
            tokio::time::timeout(Duration::from_secs(20), ready).await.context("ICE/DTLS/SCTP timeout")?
        }
        .await;
        let p = match p {
            Ok(p) => p,
            Err(e) => {
                warn!("rtc setup failed: {e:#}");
                let msg = serde_json::json!({"type": "error", "error": format!("WebRTC: {e:#}")});
                let _ = sink.send(Message::Text(msg.to_string().into())).await;
                return;
            }
        };
        let (ltx, mut lrx) = tokio::sync::mpsc::channel::<Vec<u8>>(1024);
        for (dc, mut rx) in [(p.rel.clone(), std::mem::replace(&mut rx, tokio::sync::mpsc::channel(1).1)), (p.lossy.clone(), {
            let (t, r) = tokio::sync::mpsc::channel(1);
            drop(t);
            std::mem::replace(&mut lrx, r)
        })] {
            tasks.push(tokio::spawn(async move {
                while let Some(b) = rx.recv().await {
                    if dc.send(bytes::BytesMut::from(&b[..])).await.is_err() {
                        break;
                    }
                }
            }));
        }
        let retry = store::Retry {
            after: Duration::from_millis(env("BIGMEM2_LOSSY_RETRY_MS", 250)),
            tries: env("BIGMEM2_LOSSY_TRIES", 6),
        };
        let link = Arc::new(Link::new(tx, Some((ltx, retry)), inflight));
        for dc in [p.rel.clone(), p.lossy.clone()] {
            let link = link.clone();
            tasks.push(tokio::spawn(async move {
                while let Some(ev) = dc.poll().await {
                    match ev {
                        DataChannelEvent::OnMessage(m) => link.on_reply(&m.data),
                        DataChannelEvent::OnClose => break,
                        _ => {}
                    }
                }
            }));
        }
        peer = Some(p);
        link
    } else {
        Arc::new(Link::new(tx, None, inflight))
    };
    let (id, resumed) = a.store.attach(&token, mib << 20, &label, link.clone());
    let (ttx, mut trx) = tokio::sync::mpsc::channel::<String>(4);
    TEXT.lock().unwrap().insert(id, ttx);
    let welcome = serde_json::json!({"type": "welcome", "id": id, "resumed": resumed, "transport": transport});
    let ws_binary = transport == "ws";
    tasks.push(tokio::spawn(async move {
        if sink.send(Message::Text(welcome.to_string().into())).await.is_err() {
            return;
        }
        loop {
            let m = tokio::select! {
                b = rx.recv(), if ws_binary => match b { Some(b) => Message::Binary(b.into()), None => break },
                t = trx.recv() => match t { Some(t) => Message::Text(t.into()), None => break },
            };
            if sink.send(m).await.is_err() {
                break;
            }
        }
    }));
    let mut dead = peer.as_ref().map(|p| p.dead.clone());
    let mut gone = false;
    loop {
        tokio::select! {
            m = stream.next() => match m {
                Some(Ok(Message::Binary(b))) => link.on_reply(&b),
                Some(Ok(Message::Text(t))) if t.contains("\"bye\"") => { gone = true; break }
                Some(Ok(Message::Text(t))) if t.contains("\"rtc-info\"") => info!("donor {id} rtc-info {t}"),
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            },
            _ = async { match dead.as_mut() { Some(d) => { let _ = d.wait_for(|x| *x).await; } None => std::future::pending().await } } => {
                info!("donor {id}: peer connection lost");
                break;
            }
        }
    }
    for t in tasks {
        t.abort();
    }
    if let Some(p) = peer {
        let _ = p.pc.close().await;
    }
    a.store.detach(id, &link, gone);
}

/// Per-donor text channels for the 1 Hz status push (also keeps idle proxies from closing the socket).
static TEXT: std::sync::Mutex<std::collections::BTreeMap<u32, tokio::sync::mpsc::Sender<String>>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

async fn broadcast(store: Arc<Store>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let s = serde_json::json!({"type": "status", "status": store.status()}).to_string();
        let mut t = TEXT.lock().unwrap();
        t.retain(|_, tx| !tx.is_closed());
        for tx in t.values() {
            let _ = tx.try_send(s.clone());
        }
    }
}
