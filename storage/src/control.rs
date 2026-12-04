//! Outbound WebSocket to the control server: answers relayed donor offers and pushes status once per
//! second (a slow socket skips ticks instead of queueing them). Reconnects every 2 s while down; the data
//! plane (NBD, connected donors) never depends on this connection.

use crate::App;
use futures::{SinkExt, StreamExt};
use log::{info, warn};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;

pub async fn run(url: String, app: Arc<App>) {
    loop {
        match session(&url, &app).await {
            Ok(()) => info!("control: disconnected"),
            Err(e) => warn!("control: {e:#}"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn session(url: &str, app: &Arc<App>) -> anyhow::Result<()> {
    let connect = tokio_tungstenite::connect_async(url);
    let (ws, _) = tokio::time::timeout(Duration::from_secs(10), connect).await??;
    info!("control: connected to {url}");
    let (mut tx, mut rx) = ws.split();
    let (out_tx, mut out_rx) = mpsc::channel::<String>(16);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let out = tokio::select! {
            m = rx.next() => match m.transpose()? {
                Some(Message::Text(t)) => {
                    on_offer(app.clone(), &t, out_tx.clone());
                    continue;
                }
                Some(Message::Close(_)) | None => return Ok(()),
                Some(_) => continue,
            },
            Some(m) = out_rx.recv() => m,
            _ = tick.tick() => json!({"type": "status", "status": app.store.status()}).to_string(),
        };
        tx.send(Message::text(out)).await?;
    }
}

/// `{"type":"offer","id":N,"sdp":{..}}` → `{"type":"answer","id":N,"sdp":{..}}` or `{"type":"error","id":N,"error":".."}`.
fn on_offer(app: Arc<App>, text: &str, out: mpsc::Sender<String>) {
    #[derive(serde::Deserialize)]
    struct Offer {
        id: u64,
        sdp: serde_json::Value,
    }
    let Ok(Offer { id, sdp }) = serde_json::from_str(text) else {
        return warn!("control: unexpected message {text:.200}");
    };
    tokio::spawn(async move {
        let r = match serde_json::from_value(sdp) {
            Ok(sdp) => crate::offer(app, sdp).await,
            Err(e) => Err(e.into()),
        };
        let reply = match r {
            Ok(sdp) => json!({"type": "answer", "id": id, "sdp": sdp}),
            Err(e) => {
                warn!("offer {id}: {e:#}");
                json!({"type": "error", "id": id, "error": format!("{e:#}")})
            }
        };
        let _ = out.send(reply.to_string()).await;
    });
}
