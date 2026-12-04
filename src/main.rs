//! BIG MEMORY 2: a block device whose pages live, erasure coded, in browser tabs.
//!
//! Star topology: browsers (donors) lend a TypedArray to this coordinator over WebRTC DataChannels
//! (rtc.rs). Signaling is one HTTP POST (non-trickle offer → answer). NBD defaults to loopback.
//! No authentication: run it on an internal network (or behind an access-controlled proxy).

mod codec;
mod nbd;
mod rtc;
mod store;

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use log::{info, warn};
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use store::{Chan, Link, Store};
use tokio::sync::mpsc;
use webrtc::data_channel::DataChannelEvent;

const SIZES_MIB: [u64; 4] = [64, 128, 256, 512];

/// Pool memory from browser tabs over WebRTC and serve it as an NBD block device.
#[derive(clap::Parser)]
#[command(version)]
struct Args {
    /// HTTP listen address (donor page, signaling, status). No auth: trusted networks only
    #[arg(long, env = "BIGMEM2_HTTP", default_value = "0.0.0.0:8793")]
    http: SocketAddr,
    /// NBD listen address (keep on loopback)
    #[arg(long, env = "BIGMEM2_NBD", default_value = "127.0.0.1:10810")]
    nbd: SocketAddr,
    /// Virtual device size in MiB (thin-provisioned)
    #[arg(long, env = "BIGMEM2_DEVICE_MIB", default_value_t = 1024)]
    device_mib: u64,
    /// Seconds before a disconnected donor is dropped
    #[arg(long, env = "BIGMEM2_GRACE_SECS", default_value_t = 60)]
    grace_secs: u64,
    /// Per-operation timeout in milliseconds
    #[arg(long, env = "BIGMEM2_OP_TIMEOUT_MS", default_value_t = 10000)]
    op_timeout_ms: u64,
    /// WebRTC UDP bind addresses, IP:PORT or IP:LO-HI (a free port from the range per peer)
    #[arg(
        long,
        env = "BIGMEM2_RTC_UDP",
        value_delimiter = ',',
        default_value = "0.0.0.0:0"
    )]
    rtc_udp: Vec<String>,
    /// IP to advertise instead of the bound one (1:1 NAT, port forward)
    #[arg(long, env = "BIGMEM2_RTC_PUBLIC_IP")]
    rtc_public_ip: Option<IpAddr>,
    /// JSON array of RTCIceServer (STUN/TURN), also passed to the donor page
    #[arg(long, env = "BIGMEM2_ICE_SERVERS", default_value = "[]")]
    ice_servers: String,
}

struct App {
    store: Arc<Store>,
    rtc: rtc::Config,
    page: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = <Args as clap::Parser>::parse();
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cfg = store::Config {
        device_size: args.device_mib << 20,
        grace: Duration::from_secs(args.grace_secs),
        op_timeout: Duration::from_millis(args.op_timeout_ms),
    };
    let rtc = rtc::Config::new(args.ice_servers, args.rtc_udp, args.rtc_public_ip)?;
    let page = include_str!("../static/index.html").replace("/*ICE_SERVERS*/[]", &rtc.ice_json);
    let store = Store::new(cfg);
    tokio::spawn(store.clone().maintain());
    tokio::spawn(broadcast(store.clone()));

    let nbd = tokio::net::TcpListener::bind(args.nbd).await?;
    tokio::spawn(nbd::serve(nbd, store.clone()));

    let app = Arc::new(App { store, rtc, page });
    let router = Router::new()
        .route(
            "/",
            get(|State(a): State<Arc<App>>| async move {
                (
                    [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                    a.page.clone(),
                )
            }),
        )
        .route(
            "/status",
            get(|State(a): State<Arc<App>>| async move { Json(a.store.status()) }),
        )
        .route("/offer", post(offer))
        .with_state(app);
    let http = tokio::net::TcpListener::bind(args.http).await?;
    info!("http {}, nbd {}", args.http, args.nbd);
    axum::serve(http, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

#[derive(serde::Deserialize)]
struct Hello {
    token: String,
    mib: u64,
    label: String,
    offer: webrtc::peer_connection::RTCSessionDescription,
}

/// POST /offer {token, mib, label, offer} → answer. The donor joins once both channels are open.
/// The same token again (same page, new peer connection) resumes a donor in grace with its memory.
async fn offer(State(a): State<Arc<App>>, Json(h): Json<Hello>) -> Response {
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
    let (text_tx, mut text_rx) = mpsc::channel::<String>(4);
    let link = Arc::new(Link::new());
    let (id, resumed) = a.store.attach(&token, cap, &label, link.clone());
    TEXT.lock().unwrap().insert(id, text_tx.clone());
    let _ = text_tx
        .send(serde_json::json!({"type": "welcome", "id": id, "resumed": resumed}).to_string())
        .await;

    let (l, rel, lossy) = (link.clone(), p.rel.clone(), p.lossy.clone());
    let mut tasks = vec![tokio::spawn(async move {
        while let Some((chan, b)) = l.next_out().await {
            let dc = if chan == Chan::Rel { &rel } else { &lossy };
            if dc.send(bytes::BytesMut::from(&b[..])).await.is_err() {
                break;
            }
        }
    })];
    let rel = p.rel.clone();
    tasks.push(tokio::spawn(async move {
        while let Some(t) = text_rx.recv().await {
            if rel.send_text(&t).await.is_err() {
                break;
            }
        }
    }));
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
    info!(
        "donor {id}: {}",
        if gone { "bye" } else { "peer connection lost" }
    );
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
