//! BIG MEMORY 2 storage server: a block device whose pages live, erasure coded, in browser tabs.
//!
//! Star topology: browsers (donors) lend a TypedArray to this server over WebRTC DataChannels (rtc.rs).
//! This process accepts no HTTP: it dials the control server (control.rs), which relays donor offers
//! and receives status. NBD defaults to loopback. Contracts: PROTOCOL.md.

mod codec;
mod control;
mod nbd;
mod rtc;
mod store;

use log::{info, warn};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use store::{Chan, Link, Store};
use tokio::sync::mpsc;
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::RTCSessionDescription;

const SIZES_MIB: [u64; 4] = [64, 128, 256, 512];

/// BIG MEMORY 2 storage server: pools memory from browser tabs and serves it as an NBD block device.
#[derive(clap::Parser)]
#[command(version)]
struct Args {
    /// Control server WebSocket URL (offer relay and status)
    #[arg(
        long,
        env = "BIGMEM2_CONTROL_URL",
        default_value = "ws://127.0.0.1:8793/api/storage"
    )]
    control_url: String,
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
    /// JSON array of RTCIceServer (STUN/TURN) for this server's side of WebRTC
    #[arg(long, env = "BIGMEM2_ICE_SERVERS", default_value = "[]")]
    ice_servers: String,
}

pub struct App {
    store: Arc<Store>,
    rtc: rtc::Config,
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
    let store = Store::new(cfg);
    tokio::spawn(store.clone().maintain());

    let nbd = tokio::net::TcpListener::bind(args.nbd).await?;
    info!("nbd {}", args.nbd);
    tokio::spawn(nbd::serve(nbd, store.clone()));

    let app = Arc::new(App { store, rtc });
    tokio::spawn(control::run(args.control_url, app));
    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// Answers a donor's offer. The donor joins once both channels are open and it has said hello.
pub async fn offer(
    a: Arc<App>,
    offer: RTCSessionDescription,
) -> anyhow::Result<RTCSessionDescription> {
    let (answer, ready) = rtc::answer(&a.rtc, offer).await?;
    tokio::spawn(async move {
        match tokio::time::timeout(Duration::from_secs(30), ready).await {
            Ok(Ok(peer)) => donor(a, peer).await,
            Ok(Err(e)) => warn!("peer setup failed: {e:#}"),
            Err(_) => warn!("peer setup timed out (ICE/DTLS/SCTP)"),
        }
    });
    Ok(answer)
}

/// JSON messages from the donor on "rel".
#[derive(serde::Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Msg {
    Hello {
        token: String,
        capacity: u64,
        label: String,
    },
    Bye,
    #[serde(other)]
    Other,
}

/// Waits for a valid hello on "rel"; anything before it is dropped.
async fn hello(rel: &Arc<dyn DataChannel>) -> anyhow::Result<(String, u64, String)> {
    while let Some(ev) = rel.poll().await {
        let DataChannelEvent::OnMessage(m) = ev else {
            continue;
        };
        if !m.is_string {
            continue;
        }
        if let Ok(Msg::Hello {
            token,
            capacity,
            label,
        }) = serde_json::from_slice(&m.data)
        {
            anyhow::ensure!(
                (16..=64).contains(&token.len())
                    && capacity % (1 << 20) == 0
                    && SIZES_MIB.contains(&(capacity >> 20)),
                "bad hello"
            );
            return Ok((token, capacity, label.chars().take(40).collect()));
        }
    }
    anyhow::bail!("channel closed before hello")
}

/// Runs one connected donor until its peer connection dies or it says bye.
async fn donor(a: Arc<App>, p: rtc::Peer) {
    let h = tokio::time::timeout(Duration::from_secs(10), hello(&p.rel))
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("hello timed out")));
    let (token, cap, label) = match h {
        Ok(h) => h,
        Err(e) => {
            warn!("donor rejected: {e:#}");
            let _ = p.pc.close().await;
            return;
        }
    };
    let link = Arc::new(Link::new());
    let (id, resumed) = a.store.attach(&token, cap, &label, link.clone());
    info!(
        "donor {id}: {label}, {} MiB{}",
        cap >> 20,
        if resumed { ", resumed" } else { "" }
    );
    let welcome = serde_json::json!({"type": "welcome", "id": id, "resumed": resumed});
    let _ = p.rel.send_text(&welcome.to_string()).await;

    let (l, rel, lossy) = (link.clone(), p.rel.clone(), p.lossy.clone());
    let mut tasks = vec![tokio::spawn(async move {
        while let Some((chan, b)) = l.next_out().await {
            let dc = if chan == Chan::Rel { &rel } else { &lossy };
            if dc.send(bytes::BytesMut::from(&b[..])).await.is_err() {
                break;
            }
        }
    })];
    let (bye_tx, mut bye_rx) = mpsc::channel::<()>(1);
    for dc in [p.rel.clone(), p.lossy.clone()] {
        let (link, bye_tx) = (link.clone(), bye_tx.clone());
        tasks.push(tokio::spawn(async move {
            while let Some(ev) = dc.poll().await {
                match ev {
                    DataChannelEvent::OnMessage(m) if m.is_string => {
                        if let Ok(Msg::Bye) = serde_json::from_slice(&m.data) {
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
