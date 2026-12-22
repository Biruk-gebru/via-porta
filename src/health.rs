use crate::dashboard::{BackendInfo, CircuitState, SharedDashboard};
use reqwest::Client;
use std::time::{Duration, Instant};
use tokio::time;

/// Spawns a background task that pings each backend's health endpoint
/// and drives the circuit breaker state machine (Closed -> Open -> HalfOpen).
pub fn start_health_checker(
    dashboard: SharedDashboard,
    client: Client,
    interval_secs: u64,
    cooldown_secs: u64,
    failure_threshold: u64,
) {
    tokio::spawn(async move {
        let mut ticker = time::interval(Duration::from_secs(interval_secs));

        loop {
            ticker.tick().await;

            // Snapshot URLs without holding the lock during network I/O
            let backends_snapshot: Vec<(String, String)> = {
                let dash = dashboard.lock().unwrap();
                dash.backends
                    .iter()
                    .map(|b| (b.url.clone(), b.health_path.clone()))
                    .collect()
            };

            for (url, health_path) in backends_snapshot {
                check_backend(&dashboard, &client, &url, &health_path, Duration::from_secs(cooldown_secs), failure_threshold).await;
            }
        }
    });
}
/// Knock on one backend's health endpoint: healthy if it answers below 500 within 2 s.
async fn probe(client: &Client, url: &str, health_path: &str) -> bool {
    client
        .get(format!("{}{}", url, health_path))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .map(|r| r.status().as_u16() < 500)
        .unwrap_or(false)
}

/// Probe one backend and apply the result to its health and circuit state.
pub async fn check_backend(
    dashboard: &SharedDashboard,
    client: &Client,
    url: &str,
    health_path: &str,
    cooldown: Duration,
    failure_threshold: u64,
) {
    let ok = probe(client, url, health_path).await;
    let mut dash = dashboard.lock().unwrap();
    let msg = dash.backends.iter_mut().find(|b| b.url == url).and_then(|info| {
        info.last_checked = Some(Instant::now());
        record_probe(info, ok, cooldown, failure_threshold)
    });
    if let Some(msg) = msg {
        dash.status_msg = msg;
    }
}

/// Apply one health probe result to a backend's health flag and circuit state.
/// An Open circuit ignores probes until its cooldown ends; the first probe after
/// that is the HalfOpen trial, so no real request is ever sent to test it.
/// Returns a status line for the TUI when something worth showing happened.
fn record_probe(info: &mut BackendInfo, probe_ok: bool, cooldown: Duration, failure_threshold: u64) -> Option<String> {
    if let CircuitState::Open { tripped_at } = info.circuit_state {
        if tripped_at.elapsed() < cooldown {
            return None;
        }
        info.circuit_state = CircuitState::HalfOpen;
    }

    let url = &info.url;
    let trial = info.circuit_state == CircuitState::HalfOpen;
    if probe_ok {
        info.failed_count = 0;
        info.is_healthy = true;
        info.circuit_state = CircuitState::Closed;
        return trial.then(|| format!("✓ {} passed its trial -circuit Closed", url));
    }

    info.is_healthy = false;
    info.failed_count += 1;
    if trial || info.failed_count >= failure_threshold {
        info.circuit_state = CircuitState::Open { tripped_at: Instant::now() };
        let why = if trial { "trial failed" } else { "tripped" };
        Some(format!("⚡ {} {} -circuit Open ({}s cooldown)", url, why, cooldown.as_secs()))
    } else {
        Some(format!("⚠ {} unhealthy ({}/{} failures)", url, info.failed_count, failure_threshold))
    }
}

/// Passive outlier detection: count a real request's outcome against its backend.
/// `failure_threshold` failures in a row trip a Closed circuit Open, and from there the
/// health checker owns the cooldown and the trial, the same as a probe-tripped circuit.
pub fn record_request(info: &mut BackendInfo, ok: bool, failure_threshold: u64) -> Option<String> {
    if ok {
        info.consecutive_errors = 0;
        return None;
    }
    info.consecutive_errors += 1;
    if info.circuit_state != CircuitState::Closed || info.consecutive_errors < failure_threshold {
        return None;
    }
    info.consecutive_errors = 0;
    info.is_healthy = false;
    info.circuit_state = CircuitState::Open { tripped_at: Instant::now() };
    Some(format!("⚡ {} tripped by {} failed requests -circuit Open", info.url, failure_threshold))
}

#[cfg(test)]
mod tests {
    use super::*;

    const COOLDOWN: Duration = Duration::from_secs(30);
    const THRESHOLD: u64 = 5;

    fn tripped(ago: Duration) -> BackendInfo {
        let mut b = BackendInfo::for_test("http://127.0.0.1:4001", CircuitState::Open { tripped_at: Instant::now() - ago });
        b.failed_count = THRESHOLD;
        b
    }

    #[test]
    fn trips_open_after_threshold_failures() {
        let mut b = BackendInfo::for_test("http://127.0.0.1:4001", CircuitState::Closed);
        for _ in 0..THRESHOLD - 1 {
            record_probe(&mut b, false, COOLDOWN, THRESHOLD);
            assert_eq!(b.circuit_state, CircuitState::Closed);
        }
        record_probe(&mut b, false, COOLDOWN, THRESHOLD);
        assert!(matches!(b.circuit_state, CircuitState::Open { .. }));
    }

    #[test]
    fn open_ignores_a_good_probe_until_the_cooldown_ends() {
        let mut b = tripped(Duration::from_secs(5));
        record_probe(&mut b, true, COOLDOWN, THRESHOLD);
        assert!(matches!(b.circuit_state, CircuitState::Open { .. }), "closed after 5s of a 30s cooldown");
        assert!(!b.is_healthy);
    }

    #[test]
    fn after_the_cooldown_a_good_probe_closes_the_circuit() {
        let mut b = tripped(COOLDOWN + Duration::from_secs(1));
        record_probe(&mut b, true, COOLDOWN, THRESHOLD);
        assert_eq!(b.circuit_state, CircuitState::Closed);
        assert!(b.is_healthy);
    }

    #[test]
    fn after_the_cooldown_a_bad_probe_reopens_with_a_fresh_cooldown() {
        let mut b = tripped(COOLDOWN + Duration::from_secs(1));
        record_probe(&mut b, false, COOLDOWN, THRESHOLD);
        match b.circuit_state {
            CircuitState::Open { tripped_at } => assert!(tripped_at.elapsed() < Duration::from_secs(1)),
            other => panic!("expected a fresh Open, got {:?}", other),
        }
    }

    #[test]
    fn a_good_request_resets_the_failure_run() {
        let mut b = BackendInfo::for_test("http://127.0.0.1:4001", CircuitState::Closed);
        for _ in 0..THRESHOLD - 1 {
            record_request(&mut b, false, THRESHOLD);
        }
        record_request(&mut b, true, THRESHOLD);
        for _ in 0..THRESHOLD - 1 {
            record_request(&mut b, false, THRESHOLD);
        }
        assert_eq!(b.circuit_state, CircuitState::Closed);
    }

    #[test]
    fn failed_requests_do_not_reset_an_open_cooldown() {
        let mut b = tripped(Duration::from_secs(20));
        let before = match b.circuit_state { CircuitState::Open { tripped_at } => tripped_at, _ => unreachable!() };
        for _ in 0..THRESHOLD {
            record_request(&mut b, false, THRESHOLD);
        }
        assert!(matches!(b.circuit_state, CircuitState::Open { tripped_at } if tripped_at == before));
    }
}
