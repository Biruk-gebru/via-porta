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

fn same_route(a: &RouteConfig, b: &RouteConfig) -> bool {
    let header = |r: &RouteConfig| r.match_header.as_ref().map(|h| (h.name.clone(), h.value.clone()));
    a.match_pattern == b.match_pattern && header(a) == header(b)
}

/// Apply a reloaded config: the top-level list, each existing route's backend list (a route
/// is matched by its path and header pattern; adding or removing routes needs a restart),
/// then the dashboard, which the health checker and the balancer read.
pub fn apply_update(
    update: &BackendUpdate,
    top_level: &RwLock<Vec<String>>,
    routes: &[RouteState],
    dashboard: &SharedDashboard,
    balancing: BalancingMode,
) {
    *top_level.write().unwrap() = expand_backends(&update.backends, balancing);
    if let Some(new_routes) = &update.routes {
        for route in routes {
            if let Some(new) = new_routes.iter().find(|r| same_route(r, &route.config)) {
                *route.backends.write().unwrap() = expand_backends(&new.backends, balancing);
            }
        }
    }

    let configs: Vec<&BackendConfig> = update.backends.iter()
        .chain(update.routes.iter().flatten().flat_map(|r| r.backends.iter()))
        .collect();
    sync_dashboard(dashboard, routes, &configs);
    let mut dash = dashboard.lock().unwrap();
    dash.status_msg = format!("Config reloaded: {} backends active", dash.backends.len());
}

/// Make the dashboard list exactly the backends traffic can reach: every route's pool and
/// split groups, then the top-level list. Anything else is dropped, new ones start fresh,
/// and a pin stays on the same server even if its position moves. Weight and health path
/// come from the first config entry for that URL.
pub fn sync_dashboard(dashboard: &SharedDashboard, routes: &[RouteState], configs: &[&BackendConfig]) {
    let mut wanted: Vec<(String, String)> = Vec::new();
    let mut want = |url: &str, label: &str| {
        if !wanted.iter().any(|(u, _)| u == url) {
            wanted.push((url.to_string(), label.to_string()));
        }
    };
    for route in routes {
        let label = route.config.label.clone()
            .or_else(|| route.config.match_pattern.clone())
            .unwrap_or_else(|| "*".to_string());
        for url in route.backends.read().unwrap().iter() {
            want(url, &label);
        }
        for url in route.config.split.iter().flatten().flat_map(|g| g.backends.iter()) {
            want(url, &label);
        }
    }
    for c in configs {
        want(&c.url, "default");
    }

    let mut dash = dashboard.lock().unwrap();
    let pinned_url = dash.pinned_backend.and_then(|i| dash.backends.get(i)).map(|b| b.url.clone());
    dash.backends.retain(|b| wanted.iter().any(|(u, _)| *u == b.url));
    for (url, label) in &wanted {
        let config = configs.iter().find(|c| c.url == *url);
        let weight = config.map_or(1, |c| c.weight);
        let health_path = config.and_then(|c| c.health_path.clone()).unwrap_or_else(|| "/".to_string());
        match dash.backends.iter_mut().find(|b| b.url == *url) {
            Some(b) => {
                b.weight = weight;
                b.health_path = health_path;
                b.route_label = label.clone();
            }
            None => dash.backends.push(BackendInfo::new(url, weight, health_path, label)),
        }
    }
    dash.pinned_backend = pinned_url.and_then(|url| dash.backends.iter().position(|b| b.url == url));
    dash.selected_backend = dash.selected_backend.min(dash.backends.len().saturating_sub(1));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::DashboardState;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    const A: &str = "http://127.0.0.1:4000";
    const B: &str = "http://127.0.0.1:4001";
    const C: &str = "http://127.0.0.1:4002";

    fn backend(url: &str) -> BackendConfig {
        BackendConfig { url: url.to_string(), weight: 1, health_path: None }
    }

    fn route_config(pattern: &str, urls: &[&str]) -> RouteConfig {
        RouteConfig {
            match_pattern: Some(pattern.to_string()),
            backends: urls.iter().map(|u| backend(u)).collect(),
            match_header: None,
            split: None,
            label: None,
            ip_rules: None,
        }
    }

    fn route_state(cfg: RouteConfig, dashboard: &SharedDashboard) -> RouteState {
        RouteState {
            backends: Arc::new(RwLock::new(cfg.backends.iter().map(|b| b.url.clone()).collect())),
            config: cfg,
            counter: AtomicUsize::new(0),
            dashboard: Arc::clone(dashboard),
            ip_rules: None,
        }
    }

    fn reload(routes: &[RouteState], dashboard: &SharedDashboard, new_routes: Vec<RouteConfig>) {
        let update = BackendUpdate { backends: vec![], routes: Some(new_routes) };
        apply_update(&update, &RwLock::new(vec![]), routes, dashboard, BalancingMode::RoundRobin);
    }

    fn dashboard_urls(dashboard: &SharedDashboard) -> Vec<String> {
        dashboard.lock().unwrap().backends.iter().map(|b| b.url.clone()).collect()
    }

    #[test]
    fn a_reload_swaps_a_routes_backends() {
        let dashboard = DashboardState::for_test(vec![BackendInfo::new(A, 1, "/".into(), "api")]);
        let routes = [route_state(route_config("/api/*", &[A]), &dashboard)];
        reload(&routes, &dashboard, vec![route_config("/api/*", &[B])]);
        assert_eq!(routes[0].next_backend("10.0.0.1", BalancingMode::RoundRobin), Some(B.to_string()));
        assert_eq!(dashboard_urls(&dashboard), [B]);
    }

    #[test]
    fn a_server_removed_from_config_stops_getting_traffic() {
        let dashboard = DashboardState::for_test(vec![
            BackendInfo::new(A, 1, "/".into(), "*"),
            BackendInfo::new(B, 1, "/".into(), "*"),
        ]);
        let routes = [route_state(route_config("*", &[A, B]), &dashboard)];
        reload(&routes, &dashboard, vec![route_config("*", &[A])]);
        for _ in 0..10 {
            assert_eq!(routes[0].next_backend("10.0.0.1", BalancingMode::RoundRobin), Some(A.to_string()), "removed server still picked");
        }
    }

    #[test]
    fn every_backend_a_route_can_reach_is_on_the_dashboard() {
        let dashboard = DashboardState::for_test(vec![]);
        let routes = [route_state(route_config("*", &[C]), &dashboard)];
        reload(&routes, &dashboard, vec![route_config("*", &[C])]);
        assert_eq!(dashboard_urls(&dashboard), [C], "a route's server would never be health checked");
    }

    #[test]
    fn a_pin_stays_on_its_server_when_another_is_removed() {
        let dashboard = DashboardState::for_test(vec![
            BackendInfo::new(A, 1, "/".into(), "*"),
            BackendInfo::new(B, 1, "/".into(), "*"),
        ]);
        dashboard.lock().unwrap().pinned_backend = Some(1);
        let routes = [route_state(route_config("*", &[A, B]), &dashboard)];
        reload(&routes, &dashboard, vec![route_config("*", &[B])]);
        let dash = dashboard.lock().unwrap();
        assert_eq!(dash.pinned_backend.and_then(|i| dash.backends.get(i)).map(|b| b.url.as_str()), Some(B));
    }
}
