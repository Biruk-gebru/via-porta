use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use reqwest::Client;
use std::sync::RwLock;
use tokio::sync::mpsc;

use crate::dashboard::{SharedDashboard, CircuitState, DashboardState};
use crate::config::{BalancingMode, RouteConfig, SplitGroupConfig};
use crate::rate_limiter::RateLimiter;
use crate::config::LogRecord;
use crate::middleware::ip_rules::IpRules;

use rustc_hash::FxHasher;
use std::hash::{Hash, Hasher};

/// A backend can take traffic unless it is disabled, unhealthy, or its circuit is open.
/// Backends the dashboard doesn't know about are never health-checked, so they count as available.
fn is_available(dash: &DashboardState, url: &str) -> bool {
    dash.backends.iter()
        .find(|b| b.url == url)
        .map(|b| {
            !b.manually_disabled && match &b.circuit_state {
                CircuitState::Closed   => b.is_healthy,
                CircuitState::Open { .. } => false,
                CircuitState::HalfOpen => true,
            }
        })
        .unwrap_or(true)
}

/// Per-route state: owns a backend pool, round-robin counter, and dashboard reference.
pub struct RouteState {
    pub config: RouteConfig,
    pub backends: Arc<RwLock<Vec<String>>>,
    pub counter: AtomicUsize,
    pub dashboard: SharedDashboard,
    pub ip_rules: Option<IpRules>,
}

impl RouteState {
    /// Pick the next healthy backend from this route's pool.
    pub fn next_backend(&self, client_ip: &str, balancing: BalancingMode) -> Option<String> {
        let backends = self.backends.read().unwrap();
        let dash = self.dashboard.lock().unwrap();

        let healthy_backends: Vec<&String> = backends.iter().filter(|url| is_available(&dash, url)).collect();

        if healthy_backends.is_empty() {
            return None;
        }

        if let Some(pin_idx) = dash.pinned_backend {
            if let Some(b) = dash.backends.get(pin_idx) {
                let eligible = !b.manually_disabled
                    && !matches!(b.circuit_state, CircuitState::Open { .. });
                if eligible {
                    return Some(b.url.clone());
                }
                // Pinned backend is down, fall through to normal balancing
            }
        }

        match balancing {
            BalancingMode::RoundRobin | BalancingMode::WeightedRoundRobin => {
                let index = self.counter.fetch_add(1, Ordering::Relaxed) % healthy_backends.len();
                Some(healthy_backends[index].clone())
            }
            BalancingMode::LeastConnections => {
                healthy_backends
                    .iter()
                    .min_by_key(|url| {
                        dash.backends.iter()
                            .find(|b| &b.url == **url)
                            .map(|b| b.active_connections.load(Ordering::Relaxed))
                            .unwrap_or(i64::MAX)
                    })
                    .map(|url| url.to_string())
            }
            BalancingMode::IpHash => {
                let mut hasher = FxHasher::default();
                client_ip.hash(&mut hasher);
                let index = (hasher.finish() as usize) % healthy_backends.len();
                Some(healthy_backends[index].clone())
            }
        }
    }
}

impl RouteState {
    /// Pick a backend for a canary/A-B split. Groups with no available backend are
    /// dropped before the weighted roll, so a dead canary's share goes to the others.
    /// `roll(total)` returns a value in 0..total.
    pub fn next_split_backend(&self, groups: &[SplitGroupConfig], roll: impl FnOnce(u32) -> u32) -> Option<String> {
        let dash = self.dashboard.lock().unwrap();
        let live: Vec<(u32, Vec<&String>)> = groups.iter()
            .map(|g| (g.weight, g.backends.iter().filter(|url| is_available(&dash, url)).collect::<Vec<_>>()))
            .filter(|(weight, backends)| *weight > 0 && !backends.is_empty())
            .collect();

        let total_weight: u32 = live.iter().map(|(weight, _)| weight).sum();
        if total_weight == 0 {
            return None;
        }
        let r = roll(total_weight);
        let mut cumulative = 0u32;
        let (_, backends) = live.iter().find(|(weight, _)| {
            cumulative += weight;
            r < cumulative
        })?;
        let idx = self.counter.fetch_add(1, Ordering::Relaxed) % backends.len();
        Some(backends[idx].clone())
    }
}

/// Shared reference to the gateway state, passed to every request handler.
pub type SharedState = Arc<GateWayState>;

/// Top-level gateway state shared across all routes and request handlers.
pub struct GateWayState {
    pub routes: Vec<RouteState>,
    pub client: Client,
    pub global_dashboard: SharedDashboard,
    pub balancing: BalancingMode,
    pub rate_limiter: Option<Arc<RateLimiter>>,
    pub max_body_bytes: Option<usize>,
    pub log_tx : Option<mpsc::Sender<LogRecord>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::{BackendInfo, DashboardState};
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI64, AtomicU64};
    use std::time::Instant;

    const STABLE: &str = "http://127.0.0.1:4000";
    const CANARY: &str = "http://127.0.0.1:4002";

    fn backend(url: &str, circuit_state: CircuitState) -> BackendInfo {
        BackendInfo {
            url: url.to_string(),
            weight: 1,
            request_count: 0,
            error_count: 0,
            latency_history: VecDeque::new(),
            last_hit: None,
            health_path: "/health".to_string(),
            is_healthy: circuit_state == CircuitState::Closed,
            last_checked: None,
            failed_count: 0,
            circuit_state,
            manually_disabled: false,
            active_connections: Arc::new(AtomicI64::new(0)),
            route_label: "api".to_string(),
        }
    }

    fn route(backends: Vec<BackendInfo>) -> RouteState {
        let dashboard = Arc::new(Mutex::new(DashboardState {
            backends,
            recent_request: VecDeque::new(),
            total_request: 0,
            status_msg: String::new(),
            health_check_interval_secs: 5,
            selected_backend: 0,
            pinned_backend: None,
            current_tab: 0,
            search_mode: false,
            search_query: String::new(),
            blocked_requests: Arc::new(AtomicU64::new(0)),
        }));
        RouteState {
            config: RouteConfig {
                match_pattern: Some("/api/*".to_string()),
                backends: vec![],
                match_header: None,
                split: None,
                label: None,
                ip_rules: None,
            },
            backends: Arc::new(RwLock::new(vec![])),
            counter: AtomicUsize::new(0),
            dashboard,
            ip_rules: None,
        }
    }

    fn split() -> Vec<SplitGroupConfig> {
        vec![
            SplitGroupConfig { backends: vec![STABLE.to_string()], weight: 90 },
            SplitGroupConfig { backends: vec![CANARY.to_string()], weight: 10 },
        ]
    }

    // roll(total) = total - 1 is the very last slot, which belongs to the canary.
    fn last_slot(total: u32) -> u32 { total - 1 }

    #[test]
    fn split_sends_the_canary_slice_to_a_healthy_canary() {
        let r = route(vec![backend(STABLE, CircuitState::Closed), backend(CANARY, CircuitState::Closed)]);
        assert_eq!(r.next_split_backend(&split(), last_slot), Some(CANARY.to_string()));
    }

    #[test]
    fn split_skips_a_canary_whose_circuit_is_open() {
        let down = CircuitState::Open { tripped_at: Instant::now() };
        let r = route(vec![backend(STABLE, CircuitState::Closed), backend(CANARY, down)]);
        assert_eq!(r.next_split_backend(&split(), last_slot), Some(STABLE.to_string()));
    }

    #[test]
    fn split_skips_a_manually_disabled_canary() {
        let mut canary = backend(CANARY, CircuitState::Closed);
        canary.manually_disabled = true;
        let r = route(vec![backend(STABLE, CircuitState::Closed), canary]);
        assert_eq!(r.next_split_backend(&split(), last_slot), Some(STABLE.to_string()));
    }

    #[test]
    fn split_returns_none_when_every_group_is_down() {
        let down = || CircuitState::Open { tripped_at: Instant::now() };
        let r = route(vec![backend(STABLE, down()), backend(CANARY, down())]);
        assert_eq!(r.next_split_backend(&split(), last_slot), None);
    }
}
