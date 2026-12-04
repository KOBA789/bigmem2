//! WebRTC donor transport (webrtc-rs, same pinned stack as the parent demo).
//!
//! Signaling is one non-trickle offer/answer over the donor's control WebSocket. The page opens two
//! DataChannels: "rel" (ordered, reliable: writes) and "lossy" (unordered, maxRetransmits 0: reads, with
//! application-level timeout/retry in `store::Link`). Configuration (all optional):
//!   BIGMEM2_ICE_SERVERS  JSON array of RTCIceServer ({"urls":[..],"username":..,"credential":..}); given to
//!                        both the page and the coordinator. Default: no servers (host candidates only).
//!   BIGMEM2_RTC_UDP      comma-separated UDP bind addresses for the coordinator, e.g. "203.0.113.5:0"
//!                        (default "0.0.0.0:0").
//!   BIGMEM2_RTC_PUBLIC_IP  public IPv4 to advertise as a host candidate (1:1 NAT, e.g. a cloud VM).

use anyhow::Context;
use log::info;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder, RTCIceCandidateType,
    RTCIceGatheringState, RTCIceServer, RTCPeerConnectionState, RTCSessionDescription, SettingEngineBuilder,
};

pub struct Config {
    pub ice_servers: Vec<RTCIceServer>,
    /// Same list as JSON, handed to the page.
    pub ice_json: serde_json::Value,
    pub udp: Vec<String>,
    pub public_ip: Option<String>,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let ice_json: serde_json::Value =
            serde_json::from_str(&std::env::var("BIGMEM2_ICE_SERVERS").unwrap_or_else(|_| "[]".into()))
                .context("BIGMEM2_ICE_SERVERS")?;
        let ice_servers = serde_json::from_value(ice_json.clone()).context("BIGMEM2_ICE_SERVERS")?;
        let udp = std::env::var("BIGMEM2_RTC_UDP").unwrap_or_else(|_| "0.0.0.0:0".into());
        let public_ip = std::env::var("BIGMEM2_RTC_PUBLIC_IP").ok().filter(|s| !s.is_empty());
        Ok(Config { ice_servers, ice_json, udp: udp.split(',').map(|s| s.trim().to_string()).collect(), public_ip })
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
        if matches!(s, RTCPeerConnectionState::Disconnected | RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed) {
            let _ = self.dead.send(true);
        }
    }
    async fn on_data_channel(&self, dc: Arc<dyn DataChannel>) {
        let _ = self.channels.send(dc).await;
    }
}

/// Answers the page's offer. Returns the answer SDP (JSON) and a future-ish handle that yields the peer
/// once both channels are open.
pub async fn answer(cfg: &Config, offer: &str) -> anyhow::Result<(String, impl Future<Output = anyhow::Result<Peer>>)> {
    let offer: RTCSessionDescription = serde_json::from_str(offer)?;
    let mut se = SettingEngineBuilder::new().with_multicast_dns_mode(rtc::ice::mdns::MulticastDnsMode::Disabled);
    if let Some(ip) = &cfg.public_ip {
        se = se.with_nat_1to1_ips(vec![ip.clone()], RTCIceCandidateType::Host);
    }
    let (gathered, mut gathered_rx) = mpsc::channel(1);
    let (channels, mut channels_rx) = mpsc::channel(4);
    let (dead, dead_rx) = watch::channel(false);
    let pc = PeerConnectionBuilder::new()
        .with_configuration(RTCConfigurationBuilder::new().with_ice_servers(cfg.ice_servers.clone()).build())
        .with_setting_engine(se.build())
        .with_handler(Arc::new(Handler { gathered, channels, dead }))
        .with_runtime(webrtc::runtime::default_runtime().context("runtime")?)
        .with_udp_addrs(cfg.udp.clone())
        .build()
        .await?;
    pc.set_remote_description(offer).await?;
    let a = pc.create_answer(None).await?;
    pc.set_local_description(a).await?;
    let _ = tokio::time::timeout(Duration::from_secs(5), gathered_rx.recv()).await; // non-trickle
    let local = pc.local_description().await.context("no local description")?;
    let pc: Arc<dyn PeerConnection> = Arc::new(pc);
    let sdp = serde_json::to_string(&local)?;
    let ready = async move {
        let (mut rel, mut lossy) = (None, None);
        while rel.is_none() || lossy.is_none() {
            let dc = channels_rx.recv().await.context("peer closed before channels opened")?;
            // on_data_channel fires for the page-created channels once they are open
            match dc.label().await?.as_str() {
                "rel" => rel = Some(dc),
                "lossy" => lossy = Some(dc),
                l => anyhow::bail!("unexpected channel {l}"),
            }
        }
        Ok(Peer { pc, rel: rel.unwrap(), lossy: lossy.unwrap(), dead: dead_rx })
    };
    Ok((sdp, ready))
}
