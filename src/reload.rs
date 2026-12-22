use std::sync::RwLock;

use crate::balancer::RouteState;
use crate::config::{BackendConfig, BalancingMode, RouteConfig};
use crate::dashboard::{BackendInfo, SharedDashboard};
use crate::expand_backends;

/// What a config source can change while via-porta runs: the top-level backend list and,
/// from config.yaml, the routes' backend lists. etcd only holds the top-level list.
pub struct BackendUpdate {
    pub backends: Vec<BackendConfig>,
    pub routes: Option<Vec<RouteConfig>>,
}

/// Apply a reloaded backend list to the balancer and the dashboard.
pub fn apply_update(
    update: &BackendUpdate,
    top_level: &RwLock<Vec<String>>,
    _routes: &[RouteState],
    dashboard: &SharedDashboard,
    balancing: BalancingMode,
) {
    *top_level.write().unwrap() = expand_backends(&update.backends, balancing);

    let mut dash = dashboard.lock().unwrap();
    for bc in &update.backends {
        let health_path = bc.health_path.clone().unwrap_or_else(|| "/".to_string());
        if let Some(existing) = dash.backends.iter_mut().find(|b| b.url == bc.url) {
            existing.weight = bc.weight;
            existing.health_path = health_path;
        } else {
            dash.backends.push(BackendInfo::new(&bc.url, bc.weight, health_path, "reloaded"));
        }
    }
    let urls: Vec<&str> = update.backends.iter().map(|b| b.url.as_str()).collect();
    dash.backends.retain(|b| urls.contains(&b.url.as_str()));
    dash.status_msg = format!("Config reloaded: {} backends active", update.backends.len());
}
