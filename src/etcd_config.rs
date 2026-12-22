use std::time::Duration;
use tokio::sync::mpsc;
use etcd_client::{Client, EventType, WatchOptions};

use crate::config::BackendConfig;
use crate::reload::BackendUpdate;

const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Keeps the backend list in sync with an etcd key for as long as via-porta runs.
/// Updates go through the same channel as the config file watcher. If etcd is unreachable
/// or the watch drops, it logs, waits (1 s doubling to 30 s) and reconnects; the local
/// config stays in effect meanwhile.
pub async fn start_etcd_watcher(endpoint: &str, key: &str, sender: mpsc::Sender<BackendUpdate>) {
    let mut delay = Duration::from_secs(1);
    loop {
        match watch_once(endpoint, key, &sender, &mut delay).await {
            Ok(()) => tracing::warn!("etcd: watch ended, reconnecting in {:?}", delay),
            Err(e) => tracing::warn!("etcd: {}, retrying in {:?}", e, delay),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY_DELAY);
    }
}

/// One connection: load the current value, then follow changes until the stream ends.
async fn watch_once(
    endpoint: &str,
    key: &str,
    sender: &mpsc::Sender<BackendUpdate>,
    delay: &mut Duration,
) -> Result<(), etcd_client::Error> {
    let mut client = Client::connect([endpoint], None).await?;
    let resp = client.get(key.as_bytes(), None).await?;
    *delay = Duration::from_secs(1);
    if let Some(kv) = resp.kvs().first() {
        send_backends(kv.value(), sender).await;
    }

    let mut stream = client.watch(key.as_bytes(), Some(WatchOptions::new())).await?;
    while let Some(resp) = stream.message().await? {
        for event in resp.events() {
            if event.event_type() == EventType::Put {
                if let Some(kv) = event.kv() {
                    send_backends(kv.value(), sender).await;
                }
            }
        }
    }
    Ok(())
}

async fn send_backends(value: &[u8], sender: &mpsc::Sender<BackendUpdate>) {
    match serde_yaml::from_slice::<Vec<BackendConfig>>(value) {
        Ok(backends) => {
            let _ = sender.send(BackendUpdate { backends, routes: None }).await;
        }
        Err(e) => tracing::warn!("etcd: ignoring a value that isn't a backend list: {}", e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keeps_retrying_while_etcd_is_unreachable() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let (tx, _rx) = mpsc::channel(1);
        let watcher = tokio::time::timeout(Duration::from_millis(1500), start_etcd_watcher(&endpoint, "/via-porta/backends", tx));
        assert!(watcher.await.is_err(), "the watcher gave up instead of retrying");
    }
}
