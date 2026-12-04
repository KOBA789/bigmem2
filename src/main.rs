//! BIG MEMORY 2: a block device whose pages live, erasure coded, in browser tabs.
//!
//! Star topology: browsers (donors) lend a TypedArray to this coordinator over WebRTC DataChannels
//! (rtc.rs). Signaling is one HTTP POST (non-trickle offer → answer). NBD is served on loopback only.
//! HTTP may sit behind nginx + Cloudflare Access: then every request must carry a valid Access JWT
//! (ACCESS_ISSUER/ACCESS_AUD); BIGMEM2_NOAUTH=1 turns that off for local tests.

mod auth;
mod codec;
mod nbd;
mod rtc;
mod store;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use log::{info, warn};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use store::{Link, Store};
use tokio::sync::mpsc;
use webrtc::data_channel::{DataChannel, DataChannelEvent};

const SIZES_MIB: [u64; 4] = [64, 128, 256, 512];

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

struct App {
    store: Arc<Store>,
    rtc: rtc::Config,
    retry: store::Retry,
    auth: Option<auth::Access>,
    origins: Vec<String>,
    page: String,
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
        write_grace: Duration::from_millis(env("BIGMEM2_WRITE_GRACE_MS", 1500)),
        reserve: env("BIGMEM2_RESERVE", 0.1),
        donor_inflight: env("BIGMEM2_DONOR_INFLIGHT", 256),
        repair_pages_per_sec: env("BIGMEM2_REPAIR_PPS", 500),
    };
    let retry = store::Retry {
        min: Duration::from_millis(env("BIGMEM2_LOSSY_RTO_MIN_MS", 50)),
        max: Duration::from_millis(env("BIGMEM2_LOSSY_RTO_MAX_MS", 2000)),
    };
    let noauth = std::env::var("BIGMEM2_NOAUTH").as_deref() == Ok("1");
    let auth = match (std::env::var("ACCESS_ISSUER"), std::env::var("ACCESS_AUD")) {
        (Ok(i), Ok(a)) if !i.is_empty() && !a.is_empty() => Some(auth::Access::new(i, a)),
        _ if noauth => None,
        _ => anyhow::bail!("ACCESS_ISSUER/ACCESS_AUD not set (BIGMEM2_NOAUTH=1 only for local tests)"),
    };
    let origins = std::env::var("ALLOWED_ORIGINS").unwrap_or_default().split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    let rtc = rtc::Config::from_env()?;
    let page = include_str!("../static/index.html").replace("/*ICE_SERVERS*/[]", &rtc.ice_json);
    let store = Store::new(cfg);
    tokio::spawn(store.clone().maintain());
    tokio::spawn(broadcast(store.clone()));

    let nbd = tokio::net::TcpListener::bind(&nbd_addr).await?;
    tokio::spawn(nbd::serve(nbd, store.clone()));

    let app = Arc::new(App { store, rtc, retry, auth, origins, page });
    let router = Router::new()
        .route("/bigmem2/", get(|State(a): State<Arc<App>>| async move { ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], a.page.clone()) }))
        .route("/bigmem2/api/status", get(|State(a): State<Arc<App>>| async move { Json(a.store.status()) }))
        .route("/bigmem2/offer", post(offer))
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

#[derive(serde::Deserialize)]
struct Hello {
    token: String,
    mib: u64,
    label: String,
    offer: webrtc::peer_connection::RTCSessionDescription,
}

/// POST /bigmem2/offer {token, mib, label, offer} → answer. The donor joins once both channels are open.
/// The same token again (same page, new peer connection) resumes a donor in grace with its memory.
async fn offer(State(a): State<Arc<App>>, headers: HeaderMap, Json(h): Json<Hello>) -> Response {
    let origin = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()).unwrap_or("");
    if !a.origins.is_empty() && !a.origins.iter().any(|o| o == origin) {
        return (StatusCode::FORBIDDEN, "origin").into_response();
    }
    if !(16..=64).contains(&h.token.len()) || !SIZES_MIB.contains(&h.mib) {
        return (StatusCode::BAD_REQUEST, "bad hello").into_response();
    }
    match rtc::answer(&a.rtc, h.offer).await {
        Ok((answer, ready)) => {
            let a = a.clone();
            let label: String = h.label.chars().take(40).collect();
            tokio::spawn(async move {
                match tokio::time::timeout(Duration::from_secs(30), ready).await {
                    Ok(Ok(peer)) => donor(a, peer, h.token, h.mib << 20, label).await,
                    Ok(Err(e)) => warn!("peer setup failed: {e:#}"),
                    Err(_) => warn!("peer setup timed out (ICE/DTLS/SCTP)"),
                }
            });
            ([(header::CONTENT_TYPE, "application/json")], answer).into_response()
        }
        Err(e) => {
            warn!("offer failed: {e:#}");
            (StatusCode::BAD_REQUEST, format!("{e:#}")).into_response()
        }
    }
}

/// Text (JSON) to every donor's "rel" channel: welcome and the 1 Hz status.
static TEXT: Mutex<BTreeMap<u32, mpsc::Sender<String>>> = Mutex::new(BTreeMap::new());

/// Runs one connected donor until its peer connection dies or it says bye.
async fn donor(a: Arc<App>, p: rtc::Peer, token: String, cap: u64, label: String) {
    let (rel_tx, rel_rx) = mpsc::channel::<Vec<u8>>(1024);
    let (lossy_tx, lossy_rx) = mpsc::channel::<Vec<u8>>(1024);
    let (text_tx, mut text_rx) = mpsc::channel::<String>(4);
    let link = Arc::new(Link::new(rel_tx, lossy_tx, a.retry, a.store.cfg.donor_inflight));
    let (id, resumed) = a.store.attach(&token, cap, &label, link.clone());
    TEXT.lock().unwrap().insert(id, text_tx.clone());
    let _ = text_tx.send(serde_json::json!({"type": "welcome", "id": id, "resumed": resumed}).to_string()).await;

    let sender = |dc: Arc<dyn DataChannel>, mut rx: mpsc::Receiver<Vec<u8>>| {
        tokio::spawn(async move {
            while let Some(b) = rx.recv().await {
                if dc.send(bytes::BytesMut::from(&b[..])).await.is_err() {
                    break;
                }
            }
        })
    };
    let rel = p.rel.clone();
    let mut tasks = vec![
        sender(p.rel.clone(), rel_rx),
        sender(p.lossy.clone(), lossy_rx),
        tokio::spawn(async move {
            while let Some(t) = text_rx.recv().await {
                if rel.send_text(&t).await.is_err() {
                    break;
                }
            }
        }),
    ];
    let (bye_tx, mut bye_rx) = mpsc::channel::<()>(1);
    for dc in [p.rel.clone(), p.lossy.clone()] {
        let (link, bye_tx) = (link.clone(), bye_tx.clone());
        tasks.push(tokio::spawn(async move {
            while let Some(ev) = dc.poll().await {
                match ev {
                    DataChannelEvent::OnMessage(m) if m.is_string => {
                        if m.data.windows(5).any(|w| w == b"\"bye\"") {
                            let _ = bye_tx.send(()).await;
                        } else {
                            info!("donor {id}: {}", String::from_utf8_lossy(&m.data));
                        }
                    }
                    DataChannelEvent::OnMessage(m) => link.on_reply(&m.data),
                    DataChannelEvent::OnClose => break,
                    _ => {}
                }
            }
        }));
    }
    let mut dead = p.dead.clone();
    let gone = tokio::select! {
        _ = bye_rx.recv() => true,
        _ = dead.wait_for(|d| *d) => false,
    };
    info!("donor {id}: {}", if gone { "bye" } else { "peer connection lost" });
    for t in tasks {
        t.abort();
    }
    let _ = p.pc.close().await;
    a.store.detach(id, &link, gone);
}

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
