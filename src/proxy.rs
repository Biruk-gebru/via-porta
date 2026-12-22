use axum::response::{IntoResponse, Response};
use axum::extract::Request as AxumRequest;
use axum::http::StatusCode;
use axum::body::Body;
use axum::extract::State;
use axum::extract::ConnectInfo;
use axum::http::{Extensions, HeaderMap};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;
use rand::RngExt;
use chrono::Utc;

use metrics::{gauge, counter, histogram};

use crate::balancer::SharedState;
use crate::config::LogRecord;
use crate::dashboard::RequestLog;

/// RAII guard that decrements a backend's active connection count on drop.
struct ConnectionGuard(Arc<AtomicI64>, String);
impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
        gauge!("active_connections", "backend" => self.1.clone()).set(self.0.load(Ordering::Relaxed) as f64);
    }
}

/// Resolve the client IP: the left-most `X-Forwarded-For` entry when present
/// and parseable, otherwise the peer address of the connection itself.
/// IPv4-mapped IPv6 addresses (`::ffff:1.2.3.4`) come back as plain IPv4.
pub fn resolve_client_ip(headers: &HeaderMap, extensions: &Extensions) -> Option<IpAddr> {
    headers
        .get("X-Forwarded-For")
        .and_then(|e| e.to_str().ok())
        .and_then(|e| e.split(',').next())
        .map(str::trim)
        .and_then(|e| e.parse::<IpAddr>().ok())
        .or_else(|| {
            extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ConnectInfo(addr)| addr.ip())
        })
        .map(|ip| ip.to_canonical())
}

/// Main request handler. Matches the request to a route, selects a backend,
/// forwards the request, and records metrics.
pub async fn proxy_request(State(state): State<SharedState>, request: AxumRequest) -> impl IntoResponse {
    let client = &state.client;
    let start_time = Instant::now();

    let (parts, body) = request.into_parts();
    let method = parts.method;
    let uri = parts.uri;
    let headers = parts.headers;
    let path = uri.path();
    let request_id = headers
        .get("X-Request-ID")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    let route_state = state.routes.iter().find(|r| crate::router::match_route(&r.config, path, &headers));

    let route = match route_state {
        Some(r) => r,
        None => return (StatusCode::NOT_FOUND, "No route matched").into_response(),
    };

    if let Some(max) = state.max_body_bytes {
        if let Some(cl) = headers
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<usize>().ok())
        {
            if cl > max {
                return (StatusCode::PAYLOAD_TOO_LARGE, "Body too large").into_response();
            }
        }
    }

    let limit = state.max_body_bytes.unwrap_or(usize::MAX);
    let bytes = match axum::body::to_bytes(body, limit).await {
        Ok(b) => b,
        Err(_) => return (StatusCode::PAYLOAD_TOO_LARGE, "Body too large").into_response(),
    };

    let client_ip_addr = resolve_client_ip(&headers, &parts.extensions);
    let client_ip = client_ip_addr.map(|ip| ip.to_string()).unwrap_or_default();

    // Per-IP rate limit
    if let Some(limiter) = &state.rate_limiter {
        if let Some(ip_addr) = client_ip_addr {
            if !limiter.check_and_record(ip_addr) {
                return (StatusCode::TOO_MANY_REQUESTS, "Rate limit exceeded").into_response();
            }
        }
    }

    // Traffic splitting: weighted random group selection if split is configured,
    // otherwise standard load balancing.
    let available_backend: String = if let Some(split_groups) = &route.config.split {
        match route.next_split_backend(split_groups, |total| rand::rng().random_range(0..total)) {
            Some(b) => b,
            None => return (StatusCode::SERVICE_UNAVAILABLE, "No healthy backends available").into_response(),
        }
    } else {
        match route.next_backend(&client_ip, state.balancing) {
            Some(b) => b,
            None => return (StatusCode::SERVICE_UNAVAILABLE, "No healthy backends available").into_response(),
        }
    };

    // Increment active connections; RAII guard decrements on return.
    let conn_arc: Option<Arc<AtomicI64>> = {
        let Ok(mut dash) = state.global_dashboard.lock() else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "Dashboard lock poisoned").into_response();
        };
        dash.backends
            .iter_mut()
            .find(|b| b.url == available_backend)
            .map(|info| {
                info.active_connections.fetch_add(1, Ordering::Relaxed);
                Arc::clone(&info.active_connections)
            })
    };
    let backend_label = available_backend.clone();
    gauge!("active_connections", "backend" => backend_label)
        .set(conn_arc.as_ref().map_or(0, |a| a.load(Ordering::Relaxed)) as f64);
    let _guard = conn_arc.map(|arc| ConnectionGuard(arc, available_backend.clone()));

    // Save owned copies before method/uri are moved into the reqwest call
    let method_str = method.to_string();
    let path_str = uri.to_string();

    let target_uri = format!("{}{}", available_backend, uri);

    let proxy_response = client
        .request(method, target_uri)
        .headers(headers)
        .body(bytes)
        .send()
        .await
        .map_err(|e| e.to_string());

    let response = match proxy_response {
        Ok(r) => r,
        Err(e) => {
            if let Ok(mut dash) = state.global_dashboard.lock() {
                let msg = dash.backends.iter_mut()
                    .find(|b| b.url == available_backend)
                    .and_then(|info| crate::health::record_request(info, false, state.failure_threshold));
                if let Some(msg) = msg {
                    dash.status_msg = msg;
                }
            }
            return (StatusCode::BAD_GATEWAY, e).into_response();
        }
    };

    let duration = start_time.elapsed().as_millis();
    let status = response.status();

    counter!("request_count", "backend" => available_backend.clone(), "status" => status.to_string()).increment(1);
    histogram!("request_duration", "backend" => available_backend.clone(), "status" => status.to_string()).record(duration as f64);

    // Fire-and-forget: non-blocking send to background log writer.
    // try_send() drops the record silently if the channel is full — never stalls the request path.
    if let Some(log_tx) = &state.log_tx {
        let _ = log_tx.try_send(LogRecord {
            timestamp: Utc::now().to_rfc3339(),
            request_id: request_id.clone(),
            method: method_str.clone(),
            path: path_str.clone(),
            backend: available_backend.clone(),
            status: status.as_u16(),
            duration_ms: duration,
            client_ip: client_ip.clone(),
        });
    }

    // Record to TUI dashboard (scoped so the lock drops before the .await)
    if let Ok(mut dash) = state.global_dashboard.lock() {
        let mut trip_msg = None;
        if let Some(info) = dash.backends.iter_mut().find(|b| b.url == available_backend) {
            trip_msg = crate::health::record_request(info, status.as_u16() < 500, state.failure_threshold);
            info.request_count += 1;
            info.last_hit = Some(Instant::now());
            // Track latency for sparkline (last 30 samples)
            info.latency_history.push_back(duration);
            if info.latency_history.len() > 30 {
                info.latency_history.pop_front();
            }
            // Track 5xx for error rate bar
            if status.as_u16() >= 500 {
                info.error_count += 1;
            }
        }
        if let Some(msg) = trip_msg {
            dash.status_msg = msg;
        }
        dash.total_request += 1;

        dash.recent_request.push_front(RequestLog {
            method: method_str,
            path: path_str,
            backends: available_backend,
            status: status.as_u16(),
            duration_ms: duration,
            request_id,
        });

        if dash.recent_request.len() > 20 {
            dash.recent_request.pop_back();
        }
    }

    let body = match response.bytes().await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("Failed to read response body: {}", e)).into_response(),
    };

    Response::builder()
        .status(status)
        .body(Body::from(body))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Failed to build response").into_response())
}
#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn peer(addr: &str) -> Extensions {
        let mut ext = Extensions::new();
        ext.insert(ConnectInfo(addr.parse::<SocketAddr>().unwrap()));
        ext
    }

    fn xff(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("X-Forwarded-For", HeaderValue::from_str(value).unwrap());
        h
    }

    #[test]
    fn falls_back_to_peer_address_when_header_absent() {
        let got = resolve_client_ip(&HeaderMap::new(), &peer("203.0.113.9:52000"));
        assert_eq!(got, Some("203.0.113.9".parse().unwrap()));
    }

    #[test]
    fn forwarded_header_wins_over_peer_address() {
        let got = resolve_client_ip(&xff("198.51.100.2"), &peer("203.0.113.9:52000"));
        assert_eq!(got, Some("198.51.100.2".parse().unwrap()));
    }

    #[test]
    fn takes_left_most_entry_of_a_forwarded_chain() {
        let got = resolve_client_ip(&xff("198.51.100.2, 10.0.0.1, 10.0.0.2"), &peer("203.0.113.9:52000"));
        assert_eq!(got, Some("198.51.100.2".parse().unwrap()));
    }

    #[test]
    fn unparseable_forwarded_header_falls_back_to_peer_address() {
        let got = resolve_client_ip(&xff("not-an-ip"), &peer("203.0.113.9:52000"));
        assert_eq!(got, Some("203.0.113.9".parse().unwrap()));
    }

    #[test]
    fn resolves_ipv6_peer_address() {
        let got = resolve_client_ip(&HeaderMap::new(), &peer("[2001:db8::1]:52000"));
        assert_eq!(got, Some("2001:db8::1".parse().unwrap()));
    }

    #[test]
    fn ipv4_mapped_peer_comes_back_as_ipv4() {
        let got = resolve_client_ip(&HeaderMap::new(), &peer("[::ffff:192.168.1.5]:52000"));
        assert_eq!(got, Some("192.168.1.5".parse().unwrap()));
    }

    #[test]
    fn returns_none_without_header_or_peer_address() {
        assert_eq!(resolve_client_ip(&HeaderMap::new(), &Extensions::new()), None);
    }

    use crate::balancer::{GateWayState, RouteState};
    use crate::config::{BalancingMode, RouteConfig};
    use crate::dashboard::{BackendInfo, CircuitState, DashboardState};
    use std::sync::RwLock;
    use std::sync::atomic::AtomicUsize;

    fn gateway(url: &str, failure_threshold: u64) -> SharedState {
        let dashboard = DashboardState::for_test(vec![BackendInfo::for_test(url, CircuitState::Closed)]);
        Arc::new(GateWayState {
            routes: vec![RouteState {
                config: RouteConfig {
                    match_pattern: Some("*".to_string()),
                    backends: vec![],
                    match_header: None,
                    split: None,
                    label: None,
                    ip_rules: None,
                },
                backends: Arc::new(RwLock::new(vec![url.to_string()])),
                counter: AtomicUsize::new(0),
                dashboard: Arc::clone(&dashboard),
                ip_rules: None,
            }],
            client: reqwest::Client::new(),
            global_dashboard: dashboard,
            balancing: BalancingMode::RoundRobin,
            rate_limiter: None,
            max_body_bytes: None,
            log_tx: None,
            failure_threshold,
        })
    }

    async fn send(state: &SharedState) -> StatusCode {
        let request = AxumRequest::builder().uri("/api/users").body(Body::empty()).unwrap();
        proxy_request(State(Arc::clone(state)), request).await.into_response().status()
    }

    #[tokio::test]
    async fn consecutive_5xx_responses_trip_the_circuit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&hits);
        let backend = axum::Router::new().fallback(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            async { StatusCode::INTERNAL_SERVER_ERROR }
        });
        tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });

        let state = gateway(&url, 5);
        for _ in 0..5 {
            assert_eq!(send(&state).await, StatusCode::INTERNAL_SERVER_ERROR);
        }
        assert_eq!(send(&state).await, StatusCode::SERVICE_UNAVAILABLE, "6th request still forwarded");
        assert_eq!(hits.load(Ordering::Relaxed), 5);
    }

    #[tokio::test]
    async fn consecutive_connection_failures_trip_the_circuit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        let state = gateway(&url, 5);
        for _ in 0..5 {
            assert_eq!(send(&state).await, StatusCode::BAD_GATEWAY);
        }
        assert_eq!(send(&state).await, StatusCode::SERVICE_UNAVAILABLE, "6th request still forwarded");
    }
}
