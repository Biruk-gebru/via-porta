mod proxy;
mod balancer;
mod middleware;
mod config;
mod dashboard;
mod tui;
mod health;
mod router;
mod rate_limiter;
mod admin;
mod persistence;
mod etcd_config;
mod gossip;

use crate::balancer::{GateWayState, RouteState, SharedState};
use crate::proxy::proxy_request;
use crate::middleware::client_ip::identify_client;
use crate::middleware::ip_rules::{ip_filter, parse_cidrs, IpRules};
use ipnetwork::IpNetwork;
use crate::middleware::auth::require_auth;
use crate::config::{AuthConfig, Config, BackendConfig, BalancingMode, RouteConfig, LogRecord};
use crate::dashboard::{BackendInfo, CircuitState, DashboardState, SharedDashboard};
use crate::rate_limiter::{rate_limit, RateLimiter};
use crate::middleware::request_id::check_and_inject_request_id;
use crate::admin::{AdminState, admin_router};
use axum::Router;
use axum::routing::get;
use axum::middleware::from_fn;
use reqwest::Client;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::mpsc;
use tower_http::trace::TraceLayer;
use std::time::Duration;
use axum_server::tls_rustls::RustlsConfig;
use arc_swap::ArcSwap;


#[tokio::main]
async fn main() {
    // Tracing goes to a file so it doesn't corrupt the TUI
    let log_file = std::fs::File::create("via-porta.log").expect("Failed to create log file");
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_writer(log_file).with_env_filter(env_filter).init();

    let db = sqlx::SqlitePool::connect("sqlite://via_porta_state.db?mode=rwc").await.expect("Failed to connect to SQLite");
    persistence::init_db(&db).await;
    let saved_state = persistence::load_state(&db).await;

    let config_data: Config = Config::load_config();
    let interval_secs = config_data.health_check_interval_secs.unwrap_or(5);
    let auth_cfg = Arc::new(config_data.auth.clone());


    let max_body_bytes = config_data.max_body_size_mb.map(|mb| (mb * 1024 * 1024) as usize);

    let initial_urls: Vec<String> = expand_backends(&config_data.backends, config_data.balancing);

    // Shared backend URL list (hot-swappable via config watcher)
    let backends_lock = Arc::new(RwLock::new(initial_urls.clone()));
    // Pre-parse CIDRs at startup so we don't parse per-request
    let ip_rules_arc = Arc::new(ArcSwap::from_pointee(config_data.ip_rules.as_ref().map(IpRules::from_config)));

    // Access log: create channel; spawn writer only if access_log is configured and enabled
    let (log_tx, mut log_rx) = tokio::sync::mpsc::channel::<LogRecord>(256);
    if let Some(ref al) = config_data.access_log {
        if al.enabled {
            let log_path = al.path.clone();
            tokio::spawn(async move {
                use tokio::io::AsyncWriteExt;
                let mut file: tokio::fs::File = tokio::fs::OpenOptions::new()
                    .create(true).append(true).open(&log_path).await
                    .expect("Failed to open access log");
                while let Some(record) = log_rx.recv().await {
                    if let Ok(mut line) = serde_json::to_string(&record) {
                        line.push('\n');
                        let _ = file.write_all(line.as_bytes()).await;
                    }
                }
            });
        }
    }


    // Dashboard must be built before routes so we can clone the Arc into each RouteState
    let dashboard: SharedDashboard = Arc::new(Mutex::new(DashboardState {
        backends: config_data.backends.iter().map(|b| {
            let label = config_data.routes.iter()
                .find(|r| r.backends.iter().any(|rb| rb.url == b.url))
                .map(|r| r.label.clone()
                    .unwrap_or_else(|| r.match_pattern.clone().unwrap_or_else(|| "*".to_string())))
                .unwrap_or_else(|| "default".to_string());

            let saved = saved_state.iter().find(|s| s.url == b.url);
            BackendInfo {
                url: b.url.clone(),
                health_path: b.health_path.clone().unwrap_or_else(|| "/".to_string()),
                request_count: saved.map_or(0, |s| s.request_count as u64),
                error_count: saved.map_or(0, |s| s.error_count as u64),
                latency_history: VecDeque::new(),
                weight: b.weight,
                last_hit: None,
                is_healthy: true,
                last_checked: None,
                circuit_state: saved.map_or(CircuitState::Closed, |s| CircuitState::from_db_string(&s.circuit_state)),
                failed_count: saved.map_or(0, |s| s.failed_count as u64),
                consecutive_errors: 0,
                manually_disabled: false,
                active_connections: Arc::new(AtomicI64::new(0)),
                route_label: label,
            }
        }).collect(),
        recent_request: VecDeque::new(),
        total_request: 0,
        status_msg: String::new(),
        health_check_interval_secs: interval_secs,
        selected_backend: 0,
        pinned_backend: None,
        current_tab: 0,
        search_mode: false,
        search_query: String::new(),
        blocked_requests: Arc::new(AtomicU64::new(0)),
    }));

    // Build one RouteState per route; if no routes block, synthesise a catch-all.
    let routes: Vec<RouteState> = if config_data.routes.is_empty() {
        vec![RouteState {
            config: RouteConfig {
                match_pattern: Some("*".to_string()),
                backends: config_data.backends.clone(),
                match_header: None,
                split: None,
                label: None,
                ip_rules: None,
            },
            backends: Arc::clone(&backends_lock),
            counter: AtomicUsize::new(0),
            dashboard: Arc::clone(&dashboard),
            ip_rules: None,
        }]
    } else {
        let mut route_configs = config_data.routes.clone();
        router::sort_by_specificity(&mut route_configs);
        route_configs.iter()
            .map(|r| route_state(r, config_data.balancing, &dashboard))
            .collect()
    };

    // Channel for config watcher
    let (tx, mut rx) = mpsc::channel::<Vec<BackendConfig>>(10);

    // Per-IP rate limiter (None if not configured)
    let rate_limiter: Option<Arc<RateLimiter>> = config_data.rate_limit.as_ref()
        .filter(|rl| rl.per == "ip")
        .map(|rl| Arc::new(RateLimiter::new(rl.requests, rl.window_secs)));

    // Shared gateway state
    let state = Arc::new(GateWayState {
        routes,
        client: if config_data.http2.unwrap_or(false) {
            Client::builder().http2_prior_knowledge().build().unwrap()
            } else {
                Client::new()
            },
        global_dashboard: Arc::clone(&dashboard),
        balancing: config_data.balancing,
        max_body_bytes,
        log_tx: Some(log_tx),
        failure_threshold: config_data.circuit_breaker.failure_threshold,
    });

    // Start the health checker
    health::start_health_checker(
        Arc::clone(&dashboard),
        state.client.clone(),
        interval_secs,
        config_data.circuit_breaker.cooldown,
        config_data.circuit_breaker.failure_threshold,
    );

    // Purge stale IP rate-limit entries every 60s
    if let Some(limiter_arc) = rate_limiter.clone() {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                limiter_arc.evict_stale();
            }
        });
    }

    // Start gossip peer sync if configured
    if let Some(ref gossip_cfg) = config_data.gossip {
        let listen_addr = SocketAddr::from(([0, 0, 0, 0], gossip_cfg.listen_port));
        gossip::start_gossip(
            gossip_cfg.node_id.clone(),
            listen_addr,
            gossip_cfg.seed_nodes.clone(),
            Arc::clone(&dashboard),
        ).await;
    }

    // Background task: hot-swaps backend lists when config changes
    let backends_for_updater = Arc::clone(&backends_lock);
    let dashboard_for_updater = Arc::clone(&dashboard);
    let balancing_mode_for_updater = config_data.balancing;
    tokio::spawn(async move {
        while let Some(new_backends) = rx.recv().await {
            let new_urls: Vec<String> = expand_backends(&new_backends, balancing_mode_for_updater);

            // Update the balancer's URL list
            {
                let mut backends = backends_for_updater.write().unwrap();
                *backends = new_urls.clone();
            }

            // Sync the dashboard so the TUI reflects the new config
            {
                let mut dash = dashboard_for_updater.lock().unwrap();

                for bc in &new_backends {
                    if let Some(existing) = dash.backends.iter_mut().find(|b| b.url == bc.url) {
                        existing.weight = bc.weight;
                        existing.health_path = bc.health_path.clone().unwrap_or_else(|| "/".to_string());
                    } else {
                        dash.backends.push(BackendInfo {
                            url: bc.url.clone(),
                            health_path: bc.health_path.clone().unwrap_or_else(|| "/".to_string()),
                            request_count: 0,
                            error_count: 0,
                            latency_history: VecDeque::new(),
                            weight: bc.weight,
                            last_hit: None,
                            is_healthy: true,
                            last_checked: None,
                            circuit_state: CircuitState::Closed,
                            failed_count: 0,
                            consecutive_errors: 0,
                            manually_disabled: false,
                            active_connections: Arc::new(AtomicI64::new(0)),
                            route_label: "reloaded".to_string(),
                        });
                    }
                }

                // Remove backends that were dropped from config
                let unique_urls: Vec<&str> = new_backends.iter().map(|b| b.url.as_str()).collect();
                dash.backends.retain(|b| unique_urls.contains(&b.url.as_str()));

                dash.status_msg = format!("Config reloaded: {} backends active", new_backends.len());
            }
        }
    });

    if let Some(ref admin_cfg) = config_data.admin {
    let admin_state = Arc::new(AdminState {
        dashboard: Arc::clone(&dashboard),
        token: admin_cfg.token.clone(),
    });
    let admin_app = admin_router(admin_state);
    let admin_addr = format!("0.0.0.0:{}", admin_cfg.port);
    let admin_listener = tokio::net::TcpListener::bind(&admin_addr).await.unwrap();
    tokio::spawn(async move {
        axum::serve(admin_listener, admin_app).await.unwrap();
    });
}


    // Watch config.yaml for changes
    Config::start_watcher("config.yaml", tx.clone(), Arc::clone(&ip_rules_arc));

    // Start etcd watcher if configured
    if let Some(ref etcd_cfg) = config_data.etcd {
        let endpoint = etcd_cfg.endpoint.clone();
        let key = etcd_cfg.key.clone();
        let etcd_tx = tx.clone();
        tokio::spawn(async move {
            etcd_config::start_etcd_watcher(&endpoint, &key, etcd_tx).await;
        });
    }

    let blocked_counter = {
        let dash = dashboard.lock().unwrap();
        Arc::clone(&dash.blocked_requests)
    };

    let trusted_proxies = Arc::new(parse_cidrs(&config_data.trusted_proxies));
    let app = build_router(state, ip_rules_arc, blocked_counter, rate_limiter, auth_cfg, trusted_proxies);

    let record_handle = metrics_exporter_prometheus::PrometheusBuilder::new().install_recorder().expect("Failed to install Prometheus recorder");
        
    let metrics_app = Router::new()
        .route("/metrics", get(move || async move { record_handle.render() }));
    let metrics_listener = tokio::net::TcpListener::bind("0.0.0.0:9090").await.unwrap();
    tokio::spawn(async move {
        axum::serve(metrics_listener, metrics_app.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
    });

    if let Some(tls) = config_data.tls {
        let rustls_config = RustlsConfig::from_pem_file(&tls.cert_path, &tls.key_path).await.unwrap();
        Config::start_cert_watcher(&tls.cert_path, &tls.key_path, rustls_config.clone());
        tokio::spawn(async move {
            axum_server::bind_rustls(SocketAddr::from(([0, 0, 0, 0], 3000)), rustls_config)
                .serve(app.into_make_service_with_connect_info::<SocketAddr>())
                .await
                .unwrap();
        });
    } else {
        let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
        // Axum runs in background so the TUI can own the main thread
        tokio::spawn(async move {
            axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
        });
    }

    // Spawn a background task that saves state on Ctrl+C
    let shutdown_dashboard = Arc::clone(&dashboard);
    let shutdown_db = db.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("Ctrl+C received, saving state...");
        let backends: Vec<_> = shutdown_dashboard.lock()
            .map(|dash| dash.backends.iter().map(|b| (b.url.clone(), b.request_count, b.error_count, b.failed_count, b.circuit_state.to_db_string().to_string())).collect())
            .unwrap_or_default();
        for (url, req, err, fail, circuit) in &backends {
            let _ = sqlx::query("INSERT OR REPLACE INTO backend_state (url, request_count, error_count, failed_count, circuit_state) VALUES (?, ?, ?, ?, ?)")
                .bind(url).bind(*req as i64).bind(*err as i64).bind(*fail as i64).bind(circuit)
                .execute(&shutdown_db).await;
        }
        std::process::exit(0);
    });

    // TUI blocks until the user presses 'q'
    tui::run_tui(Arc::clone(&dashboard)).expect("TUI crashed");

    // Save state on clean exit (user pressed 'q')
    if let Ok(dash) = dashboard.lock() {
        persistence::save_state(&db, &dash.backends).await;
    }
}

/// Expands a backend list into a rotation Vec, repeating each URL `weight` times.
/// With mode=RoundRobin all weights are ignored and each URL appears exactly once.
/// With mode=WeightedRoundRobin a backend with weight=3 gets 3 slots in the rotation.
/// Runtime state for one configured route. `ip_rules` holds only the route's own
/// rules; the IP filter falls back to the live global rules when it is `None`.
fn route_state(r: &RouteConfig, balancing: BalancingMode, dashboard: &SharedDashboard) -> RouteState {
    RouteState {
        config: r.clone(),
        backends: Arc::new(RwLock::new(expand_backends(&r.backends, balancing))),
        counter: AtomicUsize::new(0),
        dashboard: Arc::clone(dashboard),
        ip_rules: r.ip_rules.as_ref().map(IpRules::from_config),
    }
}

/// The proxy's middleware stack. Layers wrap from the bottom up, so the last
/// `.layer` is the first to see a request.
fn build_router(
    state: SharedState,
    ip_rules: Arc<ArcSwap<Option<IpRules>>>,
    blocked: Arc<AtomicU64>,
    limiter: Option<Arc<RateLimiter>>,
    auth_cfg: Arc<Option<AuthConfig>>,
    trusted_proxies: Arc<Vec<IpNetwork>>,
) -> Router {
    let gate_state = Arc::clone(&state);
    // Runs top to bottom on the way in: trace, identify the client, IP rules, rate limit,
    // auth, request id, then the proxy. The cheapest ways to say no come first.
    Router::new()
        .fallback(proxy_request)
        .with_state(state)
        .layer(from_fn(check_and_inject_request_id))
        .layer(from_fn(move |req, next| require_auth(req, next, Arc::clone(&auth_cfg))))
        .layer(from_fn(move |req, next| rate_limit(req, next, limiter.clone())))
        .layer(from_fn(move |req, next| {
            ip_filter(req, next, Arc::clone(&gate_state), Arc::clone(&ip_rules), Arc::clone(&blocked))
        }))
        .layer(from_fn(move |req, next| identify_client(req, next, Arc::clone(&trusted_proxies))))
        .layer(TraceLayer::new_for_http())
}

pub fn expand_backends(backends: &[BackendConfig], mode: BalancingMode) -> Vec<String> {
    match mode {
        BalancingMode::RoundRobin | BalancingMode::LeastConnections | BalancingMode::IpHash => {
            backends.iter().map(|b| b.url.clone()).collect()
        }
        BalancingMode::WeightedRoundRobin => backends
            .iter()
            .flat_map(|b| std::iter::repeat(b.url.clone()).take(b.weight as usize))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{IpRulesConfig, IpRulesMode};
    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    const CLIENT: [u8; 4] = [203, 0, 113, 9];

    fn rules(mode: IpRulesMode, cidrs: &[&str]) -> IpRulesConfig {
        IpRulesConfig { mode, cidrs: cidrs.iter().map(|c| c.to_string()).collect() }
    }

    fn route(pattern: &str, url: &str, ip_rules: Option<IpRulesConfig>) -> RouteConfig {
        RouteConfig {
            match_pattern: Some(pattern.to_string()),
            backends: vec![BackendConfig { url: url.to_string(), weight: 1, health_path: None }],
            match_header: None,
            split: None,
            label: None,
            ip_rules,
        }
    }

    async fn ok_backend() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(|| async { "ok" });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    struct Gateway {
        app: Router,
        global: Arc<ArcSwap<Option<IpRules>>>,
    }

    fn gateway(routes: &[RouteConfig], global: Option<IpRulesConfig>, max_body_bytes: Option<usize>) -> Gateway {
        gateway_with(routes, global, max_body_bytes, None, None, &[])
    }

    /// Builds the gateway the way `main` does: routes via `route_state`, stack via `build_router`.
    fn gateway_with(
        routes: &[RouteConfig],
        global: Option<IpRulesConfig>,
        max_body_bytes: Option<usize>,
        rate_limiter: Option<Arc<RateLimiter>>,
        auth: Option<AuthConfig>,
        trusted_proxies: &[&str],
    ) -> Gateway {
        let dashboard = DashboardState::for_test(vec![]);
        let state = Arc::new(GateWayState {
            routes: routes.iter().map(|r| route_state(r, BalancingMode::RoundRobin, &dashboard)).collect(),
            client: Client::new(),
            global_dashboard: Arc::clone(&dashboard),
            balancing: BalancingMode::RoundRobin,
            max_body_bytes,
            log_tx: None,
            failure_threshold: 5,
        });
        let global = Arc::new(ArcSwap::from_pointee(global.as_ref().map(IpRules::from_config)));
        let trusted = trusted_proxies.iter().map(|c| c.parse().unwrap()).collect();
        let app = build_router(state, Arc::clone(&global), Arc::new(AtomicU64::new(0)), rate_limiter, Arc::new(auth), Arc::new(trusted));
        Gateway { app, global }
    }

    async fn send(app: &Router, path: &str, body: Body) -> StatusCode {
        send_as(app, path, body, CLIENT, None).await.0
    }

    /// Sends from `peer`, optionally with an `X-Forwarded-For` header; returns the status and body.
    async fn send_as(app: &Router, path: &str, body: Body, peer: [u8; 4], xff: Option<&str>) -> (StatusCode, String) {
        let mut request = Request::builder().uri(path).body(body).unwrap();
        request.extensions_mut().insert(ConnectInfo(SocketAddr::from((peer, 50000))));
        if let Some(xff) = xff {
            request.headers_mut().insert("X-Forwarded-For", xff.parse().unwrap());
        }
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        (status, String::from_utf8_lossy(&body).to_string())
    }

    /// A backend that answers with the `X-Forwarded-For` it received.
    async fn xff_echo_backend() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(|headers: axum::http::HeaderMap| async move {
            headers.get("X-Forwarded-For").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default()
        });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    #[tokio::test]
    async fn a_routes_own_rules_replace_the_global_rules() {
        let url = ok_backend().await;
        let routes = [
            route("/public/*", &url, Some(rules(IpRulesMode::Denylist, &["192.0.2.66/32"]))),
            route("*", &url, None),
        ];
        let gw = gateway(&routes, Some(rules(IpRulesMode::Allowlist, &["10.0.0.0/8"])), None);
        assert_eq!(send(&gw.app, "/public/page", Body::empty()).await, StatusCode::OK, "own denylist doesn't list the client");
        assert_eq!(send(&gw.app, "/private", Body::empty()).await, StatusCode::FORBIDDEN, "global allowlist still applies");
    }

    #[tokio::test]
    async fn reloading_the_global_rules_reaches_routes_without_their_own() {
        let url = ok_backend().await;
        let gw = gateway(&[route("*", &url, None)], Some(rules(IpRulesMode::Denylist, &["203.0.113.9/32"])), None);
        assert_eq!(send(&gw.app, "/x", Body::empty()).await, StatusCode::FORBIDDEN);
        gw.global.store(Arc::new(None));
        assert_eq!(send(&gw.app, "/x", Body::empty()).await, StatusCode::OK, "still blocked by a stale copy of the old rules");
    }

    #[tokio::test]
    async fn route_rules_are_checked_before_the_body_is_read() {
        let url = ok_backend().await;
        let routes = [route("*", &url, Some(rules(IpRulesMode::Denylist, &["203.0.113.9/32"])))];
        let gw = gateway(&routes, None, Some(10));
        assert_eq!(send(&gw.app, "/upload", Body::from(vec![0u8; 100])).await, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn the_rate_limit_answers_before_any_token_is_checked() {
        let url = ok_backend().await;
        let auth = AuthConfig { secret: "test-secret".to_string(), required_claims: None, issuer: None };
        let limiter = Arc::new(RateLimiter::new(1, 60));
        let gw = gateway_with(&[route("*", &url, None)], None, None, Some(limiter), Some(auth), &[]);
        assert_eq!(send(&gw.app, "/x", Body::empty()).await, StatusCode::UNAUTHORIZED);
        assert_eq!(send(&gw.app, "/x", Body::empty()).await, StatusCode::TOO_MANY_REQUESTS, "token checked before the limit");
    }

    #[tokio::test]
    async fn a_forged_forwarded_header_cannot_dodge_the_rate_limit() {
        let url = ok_backend().await;
        let gw = gateway_with(&[route("*", &url, None)], None, None, Some(Arc::new(RateLimiter::new(1, 60))), None, &[]);
        let (first, _) = send_as(&gw.app, "/x", Body::empty(), CLIENT, Some("198.51.100.1")).await;
        let (second, _) = send_as(&gw.app, "/x", Body::empty(), CLIENT, Some("198.51.100.2")).await;
        assert_eq!(first, StatusCode::OK);
        assert_eq!(second, StatusCode::TOO_MANY_REQUESTS, "a new fake IP got a fresh budget");
    }

    #[tokio::test]
    async fn a_forged_forwarded_header_cannot_get_through_an_allowlist() {
        let url = ok_backend().await;
        let gw = gateway(&[route("*", &url, None)], Some(rules(IpRulesMode::Allowlist, &["10.0.0.0/8"])), None);
        let (status, _) = send_as(&gw.app, "/admin", Body::empty(), CLIENT, Some("10.0.0.1")).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "claimed to be 10.0.0.1 and got in");
    }

    #[tokio::test]
    async fn the_backend_sees_the_real_client_address() {
        let url = xff_echo_backend().await;
        let gw = gateway(&[route("*", &url, None)], None, None);
        let (_, seen) = send_as(&gw.app, "/x", Body::empty(), CLIENT, Some("10.0.0.1")).await;
        assert_eq!(seen, "203.0.113.9", "backend was handed the forged header");
    }

    const CLOUDFLARE_EDGE: [u8; 4] = [173, 245, 48, 5];

    #[tokio::test]
    async fn behind_a_trusted_proxy_each_real_client_gets_its_own_limit() {
        let url = ok_backend().await;
        let limiter = Some(Arc::new(RateLimiter::new(1, 60)));
        let gw = gateway_with(&[route("*", &url, None)], None, None, limiter, None, &["173.245.48.0/20"]);
        let (a, _) = send_as(&gw.app, "/x", Body::empty(), CLOUDFLARE_EDGE, Some("198.51.100.1")).await;
        let (b, _) = send_as(&gw.app, "/x", Body::empty(), CLOUDFLARE_EDGE, Some("198.51.100.2")).await;
        let (a_again, _) = send_as(&gw.app, "/x", Body::empty(), CLOUDFLARE_EDGE, Some("10.9.9.9, 198.51.100.1")).await;
        assert_eq!((a, b), (StatusCode::OK, StatusCode::OK), "two visitors behind the proxy share one budget");
        assert_eq!(a_again, StatusCode::TOO_MANY_REQUESTS, "a forged entry in front gave visitor A a new budget");
    }

    #[tokio::test]
    async fn behind_a_trusted_proxy_the_backend_gets_the_full_chain() {
        let url = xff_echo_backend().await;
        let gw = gateway_with(&[route("*", &url, None)], None, None, None, None, &["173.245.48.0/20"]);
        let (_, seen) = send_as(&gw.app, "/x", Body::empty(), CLOUDFLARE_EDGE, Some("198.51.100.2")).await;
        assert_eq!(seen, "198.51.100.2, 173.245.48.5");
    }
}
