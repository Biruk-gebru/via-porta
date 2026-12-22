use std::time::SystemTime;
use std::fs;
use std::sync::Arc;
use tokio::sync::mpsc;
use notify::Watcher;
use std::path::Path;
use axum_server::tls_rustls::RustlsConfig;
use arc_swap::ArcSwap;
use crate::middleware::ip_rules::IpRules;
use crate::reload::BackendUpdate;

#[derive(serde::Serialize)]
pub struct LogRecord {
    pub timestamp: String,   // ISO-8601 string, formatted before sending
    pub request_id: String,
    pub method: String,
    pub path: String,
    pub backend: String,
    pub status: u16,
    pub duration_ms: u128,   // matches elapsed().as_millis()
    pub client_ip: String,
}

#[derive(serde::Deserialize)]
pub struct AccessLogConfig {
    pub path: String,
    pub enabled: bool,
}

#[derive(serde::Deserialize,Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum IpRulesMode {
    Allowlist,
    Denylist,
}

#[derive(serde::Deserialize, Clone)]
pub struct IpRulesConfig {
    pub mode: IpRulesMode,
    pub cidrs: Vec<String>,
}

#[derive(serde::Deserialize, Clone)]
pub struct SplitGroupConfig {
    pub backends: Vec<String>,
    pub weight: u32,
}

#[derive(serde::Deserialize, Clone)]
pub struct HeaderMatch {
    pub name: String,   // the header name to match on, e.g. "X-Version"
    pub value: String,  // the expected value, e.g. "v2"
}

#[derive(serde::Deserialize, Clone)]
pub struct RouteConfig {
    #[serde(rename = "match")]
    pub match_pattern: Option<String>,
    #[serde(default)]
    pub backends: Vec<BackendConfig>,
    pub match_header: Option<HeaderMatch>,
    pub split: Option<Vec<SplitGroupConfig>>,  // for 8C canary: [{backends:[...], weight:90}, ...]
    pub label: Option<String>,                 // optional display name shown in TUI
    pub ip_rules: Option<IpRulesConfig>,
}

#[derive(serde::Deserialize, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub enum BalancingMode {
    #[default]
    RoundRobin,
    WeightedRoundRobin,
    LeastConnections,
    IpHash,
}

#[derive(serde::Deserialize, Clone)]
pub struct AuthConfig {
    pub secret: String,
    pub required_claims: Option<Vec<String>>,
    pub issuer: Option<String>,
}

#[derive(serde::Deserialize, Clone)]
pub struct BackendConfig {
    pub url: String,
    pub health_path: Option<String>,
    #[serde(default = "default_weight")]
    pub weight: u32, // for weighted round robin; defaults to 1
}

#[derive(serde::Deserialize, Clone)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u64,
    pub cooldown: u64,
}

#[derive(serde::Deserialize, Clone)]
pub struct RateLimitConfig {
    pub requests: u64,
    pub window_secs: u64,
    pub per: String,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        CircuitBreakerConfig { failure_threshold: 5, cooldown: 30 }
    }
}

#[derive(serde::Deserialize, Clone)]
pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
}

fn default_weight() -> u32 { 1 }

#[derive(serde::Deserialize)]
pub struct Config {
    pub backends: Vec<BackendConfig>,
    pub health_check_interval_secs: Option<u64>,
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerConfig,
    pub auth: Option<AuthConfig>,
    #[serde(default)]
    pub balancing: BalancingMode,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    pub ip_rules: Option<IpRulesConfig>,
    /// Proxies (CIDRs) allowed to tell us the client's address via X-Forwarded-For.
    /// Empty means trust nobody: the header is ignored and the peer address is used.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
    pub rate_limit: Option<RateLimitConfig>,
    pub max_body_size_mb: Option<u64>,
    pub access_log: Option<AccessLogConfig>,
    pub admin: Option<AdminConfig>,
    pub tls: Option<TlsConfig>,
    pub http2: Option<bool>,
    pub etcd: Option<EtcdConfig>,
    pub gossip: Option<GossipConfig>,
}

#[derive(serde::Deserialize, Clone)]
pub struct AdminConfig {
    pub port: u16,
    pub token: String,
}

#[derive(serde::Deserialize, Clone)]
pub struct EtcdConfig {
    pub endpoint: String,
    pub key: String,
}

#[derive(serde::Deserialize, Clone)]
pub struct GossipConfig {
    pub node_id: String,
    pub listen_port: u16,
    pub seed_nodes: Vec<String>,
}

impl Config {
    pub fn load_config() -> Config {
        let path = "config.yaml";
        let content = fs::read_to_string(path).expect("Failed to read config");
        serde_yaml::from_str(&content).expect("Failed to parse config")
    }

    pub fn start_watcher(path: &str, sender: mpsc::Sender<BackendUpdate>, ip_rules_arc: Arc<ArcSwap<Option<IpRules>>>) {
        let path = path.to_string();
        let path_clone = path.clone();

        std::thread::spawn(move || {
            let sender_clone = sender.clone();

            let mut watcher = notify::recommended_watcher(move |result: notify::Result<notify::Event>| {
                match result {
                    Ok(event) => {
                        if let notify::EventKind::Modify(_) = event.kind {
                            std::thread::sleep(std::time::Duration::from_millis(100));
                            let content = match fs::read_to_string(&path_clone) {
                                Ok(c) => c,
                                Err(e) => { tracing::warn!("config reload: failed to read config: {}", e); return; }
                            };
                            let config: Config = match serde_yaml::from_str(&content) {
                                Ok(c) => c,
                                Err(e) => { tracing::warn!("config reload: failed to parse config, keeping the old one: {}", e); return; }
                            };
                            let _ = sender_clone.blocking_send(BackendUpdate { backends: config.backends, routes: Some(config.routes) });
                            ip_rules_arc.store(Arc::new(config.ip_rules.as_ref().map(IpRules::from_config)));
                        }
                    },
                    Err(e) => tracing::warn!("config reload: error watching file: {:?}", e),
                }
            }).expect("Failed to create watcher");

            watcher.watch(Path::new(&path), notify::RecursiveMode::NonRecursive).expect("Failed to watch file");

            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        });
    }

    /// Polls the cert and key every 5 seconds and reloads them when either changes.
    /// A file that is briefly missing (renewal tools swap files around) skips that round
    /// instead of killing the watcher.
    pub fn start_cert_watcher(cert_path: &str, key_path: &str, rustls_config: RustlsConfig) {
        let cert = cert_path.to_string();
        let key = key_path.to_string();
        tokio::spawn(async move {
            let mut last = (modified(&cert), modified(&key));
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let now = (modified(&cert), modified(&key));
                if !cert_files_changed(last, now) {
                    continue;
                }
                match rustls_config.reload_from_pem_file(&cert, &key).await {
                    Ok(()) => last = now,
                    Err(e) => tracing::warn!("TLS reload failed, keeping the old certificate: {}", e),
                }
            }
        });
    }
}

fn modified(path: &str) -> Option<SystemTime> {
    fs::metadata(path).and_then(|m| m.modified()).ok()
}

type CertTimes = (Option<SystemTime>, Option<SystemTime>);

/// Reload only when both files are readable and at least one changed since the last load.
fn cert_files_changed(last: CertTimes, now: CertTimes) -> bool {
    now.0.is_some() && now.1.is_some() && now != last
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn at(secs: u64) -> Option<SystemTime> {
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
    }

    #[test]
    fn a_missing_file_skips_the_round() {
        assert!(!cert_files_changed((at(1), at(1)), (None, at(1))));
        assert!(!cert_files_changed((at(1), at(1)), (at(2), None)));
    }

    #[test]
    fn a_renewed_cert_is_reloaded() {
        assert!(cert_files_changed((at(1), at(1)), (at(2), at(2))));
    }

    #[test]
    fn unchanged_files_are_left_alone() {
        assert!(!cert_files_changed((at(1), at(1)), (at(1), at(1))));
    }

    #[test]
    fn a_file_that_comes_back_renewed_is_reloaded() {
        assert!(cert_files_changed((None, at(1)), (at(2), at(1))));
    }
}
