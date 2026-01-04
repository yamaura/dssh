use std::time::Duration;

use iroh::{
    EndpointId, Watcher as _,
    endpoint::{ConnectionType, Endpoint},
};
use tokio_stream::StreamExt;
use tracing::info;

pub const ALPN: &[u8] = b"dssh/ssh/0";

pub mod client;

/// Initialize tracing once; ignores errors if already set by the caller.
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
}

pub fn spawn_conn_type_logger(endpoint: Endpoint, peer: EndpointId) {
    let Some(watcher) = endpoint.conn_type(peer) else {
        return;
    };

    tokio::spawn(async move {
        let mut s = watcher.stream();
        while let Some(ct) = s.next().await {
            match ct {
                ConnectionType::Direct(addr) => info!(%peer, %addr, "P2P direct (UDP)"),
                ConnectionType::Relay(url) => info!(%peer, %url, "Relayed"),
                ConnectionType::Mixed(addr, url) => {
                    info!(%peer, %addr, %url, "Mixed (UDP + Relay)")
                }
                ConnectionType::None => info!(%peer, "No verified path"),
            }
        }
    });
}

pub async fn require_direct(ep: &Endpoint, peer: EndpointId, deadline: Duration) -> bool {
    let Some(w) = ep.conn_type(peer) else {
        return false;
    };
    let mut s = w.stream();

    tokio::time::timeout(deadline, async {
        while let Some(ct) = s.next().await {
            match ct {
                ConnectionType::Direct(_) => return true,
                ConnectionType::Relay(_) | ConnectionType::Mixed(_, _) | ConnectionType::None => {}
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}
