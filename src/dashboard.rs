use std::collections::VecDeque;
use std::time::Instant;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicI64, AtomicU64};
use serde::Serialize;

/// Circuit breaker state machine: Closed (normal) -> Open (tripped) -> HalfOpen (probing).
#[derive(Clone, Debug)]
pub enum CircuitState {
    Closed,
    Open { tripped_at: Instant },
    HalfOpen,
}

impl CircuitState {
    pub fn to_db_string(&self) -> &str {
        match self {
            CircuitState::Closed => "closed",
            CircuitState::Open { .. } => "open",
            CircuitState::HalfOpen => "half_open",
        }
    }

    pub fn from_db_string(s: &str) -> Self {
        match s {
            "half_open" => CircuitState::HalfOpen,
            _ => CircuitState::Closed,
        }
    }
}

impl PartialEq for CircuitState {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (CircuitState::Closed, CircuitState::Closed)
            | (CircuitState::Open { .. }, CircuitState::Open { .. })
            | (CircuitState::HalfOpen, CircuitState::HalfOpen)
        )
    }
}

/// Runtime state for a single backend server, shared between proxy, health checker, and TUI.
pub struct BackendInfo {
    pub url: String,
    pub weight: u32,
    pub request_count: u64,
    pub error_count: u64,                    // 5xx responses — for error rate bar
    pub latency_history: VecDeque<u128>,     // last 30 request durations (ms) — for sparkline
    pub last_hit: Option<Instant>,
    pub health_path: String,
    pub is_healthy: bool,
    pub last_checked: Option<Instant>,
    pub failed_count: u64,
    pub consecutive_errors: u64,             // failed real requests in a row, for outlier detection
    pub circuit_state: CircuitState,
    pub manually_disabled: bool,
    pub active_connections: Arc<AtomicI64>,
    pub route_label: String,
}

impl BackendInfo {
    /// A fresh backend with no history: healthy, circuit closed, nothing counted yet.
    pub fn new(url: &str, weight: u32, health_path: String, route_label: &str) -> Self {
        BackendInfo {
            url: url.to_string(),
            weight,
            request_count: 0,
            error_count: 0,
            latency_history: VecDeque::new(),
            last_hit: None,
            health_path,
            is_healthy: true,
            last_checked: None,
            failed_count: 0,
            consecutive_errors: 0,
            circuit_state: CircuitState::Closed,
            manually_disabled: false,
            active_connections: Arc::new(AtomicI64::new(0)),
            route_label: route_label.to_string(),
        }
    }

    /// A backend for tests: healthy exactly when its circuit is Closed.
    #[cfg(test)]
    pub fn for_test(url: &str, circuit_state: CircuitState) -> Self {
        let mut b = BackendInfo::new(url, 1, "/health".to_string(), "api");
        b.is_healthy = circuit_state == CircuitState::Closed;
        b.circuit_state = circuit_state;
        b
    }
}

#[cfg(test)]
impl DashboardState {
    /// An empty dashboard around the given backends, for tests.
    pub fn for_test(backends: Vec<BackendInfo>) -> SharedDashboard {
        Arc::new(Mutex::new(DashboardState {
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
        }))
    }
}

/// A single proxied request, stored in the TUI's recent request log.
pub struct RequestLog {
    pub method: String,
    pub path: String, 
    pub backends: String,
    pub status: u16,
    pub duration_ms: u128,
    pub request_id: String,
}

/// Central state shared between all components via Arc<Mutex>.
pub struct DashboardState {
    pub backends: Vec<BackendInfo>,
    pub recent_request: VecDeque<RequestLog>,
    pub total_request: u64,
    pub status_msg: String,
    pub health_check_interval_secs: u64,
    pub selected_backend: usize,
    pub pinned_backend: Option<usize>,
    pub current_tab: usize,      // 0=Overview, 1=Request Log, 2=Config
    pub search_mode: bool,       // true when user pressed '/' to filter
    pub search_query: String,    // the current filter string
    pub blocked_requests: Arc<AtomicU64>,
}

#[derive(Serialize)]
pub struct BackendDto {
    pub url: String,
    pub healthy: bool,
    pub manually_disabled: bool,
    pub request_count: u64,
    pub active_connections: i64,
    pub route_label: String,
}


pub type SharedDashboard = Arc<Mutex<DashboardState>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_state_roundtrip_closed() {
        let state = CircuitState::Closed;
        assert_eq!(state.to_db_string(), "closed");
        assert_eq!(CircuitState::from_db_string("closed"), CircuitState::Closed);
    }

    #[test]
    fn circuit_state_roundtrip_half_open() {
        let state = CircuitState::HalfOpen;
        assert_eq!(state.to_db_string(), "half_open");
        assert_eq!(CircuitState::from_db_string("half_open"), CircuitState::HalfOpen);
    }

    #[test]
    fn circuit_state_open_restores_as_closed() {
        let state = CircuitState::Open { tripped_at: Instant::now() };
        assert_eq!(state.to_db_string(), "open");
        // Open can't be restored (Instant is lost), so it becomes Closed
        assert_eq!(CircuitState::from_db_string("open"), CircuitState::Closed);
    }

    #[test]
    fn circuit_state_unknown_string_defaults_to_closed() {
        assert_eq!(CircuitState::from_db_string("garbage"), CircuitState::Closed);
        assert_eq!(CircuitState::from_db_string(""), CircuitState::Closed);
    }
}