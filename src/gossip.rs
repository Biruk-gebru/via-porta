use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use chitchat::{ChitchatConfig, ChitchatId, FailureDetectorConfig, spawn_chitchat, transport::UdpTransport};
use reqwest::Client;
use crate::dashboard::SharedDashboard;

/// Sanitise a backend URL into a key-safe string.
/// "http://127.0.0.1:4000" becomes "http_127.0.0.1-4000"
fn url_to_key(url: &str) -> String {
    url.replace("://", "_").replace(':', "-")
}

pub async fn start_gossip(
    node_id: String,
    listen_addr: SocketAddr,
    seed_nodes: Vec<String>,
    dashboard: SharedDashboard,
    client: Client,
    cooldown: Duration,
    failure_threshold: u64,
) {
    // ChitchatId uniquely identifies this node in the cluster. The generation is the
    // start time, so a restarted node is newer than its old self and peers drop the
    // stale state from its previous run.
    let generation = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let chitchat_id = ChitchatId::new(node_id, generation, listen_addr);

    let config = ChitchatConfig {
        chitchat_id,
        cluster_id: "via-porta".to_string(),
        gossip_interval: Duration::from_secs(1),
        listen_addr,
        seed_nodes,
        failure_detector_config: FailureDetectorConfig::default(),
        marked_for_deletion_grace_period: Duration::from_secs(30),
        catchup_callback: None,
        extra_liveness_predicate: None,
    };

    // spawn_chitchat starts the UDP gossip listener in the background
    // and returns a handle we use to read/write shared state.
    let handle = match spawn_chitchat(config, Vec::new(), &UdpTransport).await {
        Ok(h) => h,
        Err(e) => {
            tracing::warn!("gossip: failed to start ({}), running without peer sync", e);
            return;
        }
    };

    let handle = Arc::new(handle);
    let dashboard_writer = dashboard.clone();
    let handle_writer = Arc::clone(&handle);

    // WRITER TASK: every 2 seconds, publish our local health state
    // into chitchat so peers can see it.
    // We snapshot the dashboard under a short lock, then write to
    // chitchat after releasing it (avoids holding both locks).
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;

            let snapshot: Vec<(String, bool, String)> = {
                let dash = dashboard_writer.lock().unwrap();
                dash.backends.iter().map(|b| {
                    (b.url.clone(), b.is_healthy, b.circuit_state.to_db_string().to_string())
                }).collect()
            };

            let chitchat_mutex = handle_writer.chitchat();
            let mut chitchat = chitchat_mutex.lock().await;
            for (url, healthy, circuit) in &snapshot {
                let key_prefix = url_to_key(url);
                chitchat.self_node_state().set(
                    format!("backend/{}/is_healthy", key_prefix),
                    if *healthy { "true" } else { "false" },
                );
                chitchat.self_node_state().set(
                    format!("backend/{}/circuit_state", key_prefix),
                    circuit.as_str(),
                );
            }
        }
    });

    // READER TASK: every 2 seconds, read peer states from chitchat. A peer's
    // "unhealthy" report triggers our own check of that backend (see double_check).
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Snapshot all peer state while holding the chitchat lock
            let mut peer_reports: Vec<(String, bool)> = Vec::new();
            {
                let chitchat_mutex = handle.chitchat();
                let chitchat = chitchat_mutex.lock().await;
                for (node_id, node_state) in chitchat.node_states() {
                    if *node_id == *chitchat.self_chitchat_id() {
                        continue;
                    }
                    for (key, value) in node_state.key_values() {
                        let key: &str = key;
                        if let Some(url_key) = key.strip_prefix("backend/") {
                            if let Some(url_key) = url_key.strip_suffix("/is_healthy") {
                                if value == "false" {
                                    peer_reports.push((url_key.to_string(), false));
                                }
                            }
                        }
                    }
                }
            }
            // chitchat lock released here

            let reported: Vec<String> = peer_reports.into_iter().map(|(url_key, _)| url_key).collect();
            double_check(&reported, &dashboard, &client, cooldown, failure_threshold).await;
        }
    });
}

/// A peer says these backends (keys from `url_to_key`) are down. Don't take its word for it:
/// for each one we still think is healthy, check it ourselves right now and let our own
/// probe decide. One peer with a bad network path can't take a backend out, but a real
/// outage is caught without waiting for our next health-check round.
async fn double_check(reported: &[String], dashboard: &SharedDashboard, client: &Client, cooldown: Duration, failure_threshold: u64) {
    let to_check: Vec<(String, String)> = {
        let dash = dashboard.lock().unwrap();
        dash.backends.iter()
            .filter(|b| b.is_healthy && reported.contains(&url_to_key(&b.url)))
            .map(|b| (b.url.clone(), b.health_path.clone()))
            .collect()
    };
    for (url, health_path) in to_check {
        tracing::info!("gossip: a peer reports {} down, checking it ourselves", url);
        crate::health::check_backend(dashboard, client, &url, &health_path, cooldown, failure_threshold).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::{BackendInfo, DashboardState};

    async fn ok_backend() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(|| async { "ok" });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    async fn dead_backend() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    }

    async fn after_peer_says_down(url: &str) -> bool {
        let dashboard = DashboardState::for_test(vec![BackendInfo::new(url, 1, "/health".into(), "api")]);
        double_check(&[url_to_key(url)], &dashboard, &Client::new(), Duration::from_secs(30), 5).await;
        let healthy = dashboard.lock().unwrap().backends[0].is_healthy;
        healthy
    }

    #[tokio::test]
    async fn a_peers_report_does_not_take_down_a_backend_we_can_reach() {
        let url = ok_backend().await;
        assert!(after_peer_says_down(&url).await, "one peer's word took a reachable backend out");
    }

    #[tokio::test]
    async fn a_peers_report_is_confirmed_by_our_own_check() {
        let url = dead_backend().await;
        assert!(!after_peer_says_down(&url).await);
    }
}
