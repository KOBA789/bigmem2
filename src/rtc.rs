//! WebRTC donor transport (webrtc-rs, same pinned stack as the parent demo).
//!
//! Signaling is one non-trickle offer/answer over HTTP (POST /bigmem2/offer). The page opens two
//! DataChannels: "rel" (reliable, unordered: writes and JSON control) and "lossy" (unordered,
//! maxRetransmits 0: reads, retried by `store::Link`). Configuration (all optional):
//!   BIGMEM2_ICE_SERVERS    JSON array of RTCIceServer ({"urls":[..],"username":..,"credential":..}),
//!                          used by the page and the coordinator. Default: none (host candidates only).
//!   BIGMEM2_RTC_UDP        comma-separated UDP bind addresses, "IP:PORT" or "IP:LO-HI" (a free port from the
//!                          range per peer, for firewalls / port forwards). Default "0.0.0.0:0".
//!   BIGMEM2_RTC_PUBLIC_IP  IP to advertise instead of the bound one (1:1 NAT, cloud VM, port forward).

use anyhow::Context;
use log::info;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use webrtc::data_channel::DataChannel;
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder,
    RTCIceCandidateType, RTCIceGatheringState, RTCIceServer, RTCPeerConnectionState,
    RTCSessionDescription, SettingEngineBuilder,
};

pub struct Config {
    ice_servers: Vec<RTCIceServer>,
    /// Same list as JSON, embedded in the page.
    pub ice_json: String,
    udp: Vec<String>,
    public_ip: Option<String>,
    /// Serializes port picking from ranges.
    pick: std::sync::Mutex<()>,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let ice_json = std::env::var("BIGMEM2_ICE_SERVERS").unwrap_or_else(|_| "[]".into());
        #[derive(serde::Deserialize)]
        struct Ice {
            urls: Vec<String>,
            #[serde(default)]
            username: String,
            #[serde(default)]
            credential: String,
        }
        let ice: Vec<Ice> = serde_json::from_str(&ice_json).context("BIGMEM2_ICE_SERVERS")?;
        let ice_servers = ice
            .into_iter()
            .map(|i| RTCIceServer {
                urls: i.urls,
                username: i.username,
                credential: i.credential,
            })
            .collect();
        let udp = std::env::var("BIGMEM2_RTC_UDP").unwrap_or_else(|_| "0.0.0.0:0".into());
        let public_ip = std::env::var("BIGMEM2_RTC_PUBLIC_IP")
            .ok()
            .filter(|s| !s.is_empty());
        let udp = udp.split(',').map(|s| s.trim().to_string()).collect();
        Ok(Config {
            ice_servers,
            ice_json,
            udp,
            public_ip,
            pick: Default::default(),
        })
    }

    /// "IP:LO-HI" → the first port that binds right now (released again for webrtc-rs to bind).
    fn bind_addrs(&self) -> anyhow::Result<Vec<String>> {
        let _g = self.pick.lock().unwrap();
        self.udp
            .iter()
            .map(|a| {
                let Some((ip, range)) = a.rsplit_once(':').filter(|(_, r)| r.contains('-')) else {
                    return Ok(a.clone());
                };
                let (lo, hi) = range.split_once('-').context("port range")?;
                (lo.parse::<u16>()?..=hi.parse::<u16>()?)
                    .map(|p| format!("{ip}:{p}"))
                    .find(|a| std::net::UdpSocket::bind(a).is_ok())
                    .with_context(|| format!("no free UDP port in {a}"))
            })
            .collect()
    }
}

/// An established peer: the two open channels and a flag that turns true when the peer is gone.
pub struct Peer {
    pub pc: Arc<dyn PeerConnection>,
    pub rel: Arc<dyn DataChannel>,
    pub lossy: Arc<dyn DataChannel>,
    pub dead: watch::Receiver<bool>,
}

struct Handler {
    gathered: mpsc::Sender<()>,
    channels: mpsc::Sender<Arc<dyn DataChannel>>,
    dead: watch::Sender<bool>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for Handler {
    async fn on_ice_gathering_state_change(&self, s: RTCIceGatheringState) {
        if s == RTCIceGatheringState::Complete {
            let _ = self.gathered.try_send(());
        }
    }
    async fn on_connection_state_change(&self, s: RTCPeerConnectionState) {
        info!("peer connection state: {s}");
        if matches!(
            s,
            RTCPeerConnectionState::Disconnected
                | RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed
        ) {
            let _ = self.dead.send(true);
        }
    }
    async fn on_data_channel(&self, dc: Arc<dyn DataChannel>) {
        let _ = self.channels.send(dc).await;
    }
}

/// Answers the page's offer. Returns the answer (JSON RTCSessionDescription) and a future that yields the
/// peer once both channels are open.
pub async fn answer(
    cfg: &Config,
    offer: RTCSessionDescription,
) -> anyhow::Result<(String, impl Future<Output = anyhow::Result<Peer>> + use<>)> {
    let mut se = SettingEngineBuilder::new()
        .with_multicast_dns_mode(rtc::ice::mdns::MulticastDnsMode::Disabled);
    if let Some(ip) = &cfg.public_ip {
        se = se.with_nat_1to1_ips(vec![ip.clone()], RTCIceCandidateType::Host);
    }
    let (gathered, mut gathered_rx) = mpsc::channel(1);
    let (channels, mut channels_rx) = mpsc::channel(4);
    let (dead, dead_rx) = watch::channel(false);
    let pc = PeerConnectionBuilder::new()
        .with_configuration(
            RTCConfigurationBuilder::new()
                .with_ice_servers(cfg.ice_servers.clone())
                .build(),
        )
        .with_setting_engine(se.build())
        .with_handler(Arc::new(Handler {
            gathered,
            channels,
            dead,
        }))
        .with_runtime(webrtc::runtime::default_runtime().context("runtime")?)
        .with_udp_addrs(cfg.bind_addrs()?)
        .build()
        .await?;
    pc.set_remote_description(offer).await?;
    let a = pc.create_answer(None).await?;
    pc.set_local_description(a).await?;
    let _ = tokio::time::timeout(Duration::from_secs(5), gathered_rx.recv()).await; // non-trickle
    let local = pc
        .local_description()
        .await
        .context("no local description")?;
    let pc: Arc<dyn PeerConnection> = Arc::new(pc);
    let ready = async move {
        let (mut rel, mut lossy) = (None, None);
        while rel.is_none() || lossy.is_none() {
            // on_data_channel fires for the page-created channels once they are open
            let dc = channels_rx
                .recv()
                .await
                .context("peer closed before channels opened")?;
            match dc.label().await?.as_str() {
                "rel" => rel = Some(dc),
                "lossy" => lossy = Some(dc),
                l => anyhow::bail!("unexpected channel {l}"),
            }
        }
        Ok(Peer {
            pc,
            rel: rel.unwrap(),
            lossy: lossy.unwrap(),
            dead: dead_rx,
        })
    };
    Ok((serde_json::to_string(&local)?, ready))
}
