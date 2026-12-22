use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use ipnetwork::IpNetwork;
use arc_swap::ArcSwap;

use crate::balancer::SharedState;
use crate::config::{IpRulesConfig, IpRulesMode};
use crate::middleware::client_ip::ClientIp;
use crate::router::match_route;

/// Parse CIDR strings, skipping (and reporting) any that are malformed.
pub fn parse_cidrs(cidrs: &[String]) -> Vec<IpNetwork> {
    cidrs.iter()
        .filter_map(|s| {
            s.parse::<IpNetwork>()
            .map_err(|e| tracing::warn!("Bad CIDR '{}': {}", s, e))
            .ok()
        })
        .collect()
}

/// Pre-parsed CIDR rules for IP allowlist/denylist filtering.
pub struct IpRules {
    pub mode: IpRulesMode,
    pub networks: Vec<IpNetwork>,
}

impl IpRules {
    pub fn from_config(cfg: &IpRulesConfig) -> Self {
        IpRules {
            mode: cfg.mode.clone(),
            networks: parse_cidrs(&cfg.cidrs),
        }
    }

    pub fn is_allowed(&self, ip: IpAddr) -> bool {
        let matched = self.networks.iter().any(|n| n.contains(ip));
        match self.mode {
            IpRulesMode::Allowlist => matched,
            IpRulesMode::Denylist => !matched,
        }
    }
}

/// Middleware that checks the client IP before anything expensive runs. A request is
/// checked against its route's own rules if the route has any, otherwise against the
/// live global rules. Increments the blocked counter on rejection.
pub async fn ip_filter(
    request: Request,
    next: Next,
    state: SharedState,
    global: Arc<ArcSwap<Option<IpRules>>>,
    blocked: Arc<AtomicU64>,
) -> impl IntoResponse {
    let global = global.load();
    let route = state.routes.iter().find(|r| match_route(&r.config, request.uri().path(), request.headers()));
    let Some(rules) = route.and_then(|r| r.ip_rules.as_ref()).or((**global).as_ref()) else {
        return next.run(request).await;
    };

    let Some(&ClientIp(client_ip)) = request.extensions().get::<ClientIp>() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Could not determine client IP").into_response();
    };

    if !rules.is_allowed(client_ip) {
        blocked.fetch_add(1, Ordering::Relaxed);
        return (StatusCode::FORBIDDEN, "IP address not allowed").into_response();
    }

    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_rules(mode: IpRulesMode, cidrs: &[&str]) -> IpRules {
        IpRules {
            mode,
            networks: cidrs.iter().filter_map(|s| s.parse().ok()).collect(),
        }
    }

    #[test]
    fn denylist_blocks_matching_ip() {
        let rules = make_rules(IpRulesMode::Denylist, &["192.168.1.0/24"]);
        let ip: IpAddr = "192.168.1.50".parse().unwrap();
        assert!(!rules.is_allowed(ip));
    }

    #[test]
    fn denylist_allows_non_matching_ip() {
        let rules = make_rules(IpRulesMode::Denylist, &["192.168.1.0/24"]);
        let ip: IpAddr = "10.0.0.1".parse().unwrap();
        assert!(rules.is_allowed(ip));
    }

    #[test]
    fn allowlist_allows_matching_ip() {
        let rules = make_rules(IpRulesMode::Allowlist, &["10.0.0.0/8"]);
        let ip: IpAddr = "10.5.3.1".parse().unwrap();
        assert!(rules.is_allowed(ip));
    }

    #[test]
    fn allowlist_blocks_non_matching_ip() {
        let rules = make_rules(IpRulesMode::Allowlist, &["10.0.0.0/8"]);
        let ip: IpAddr = "192.168.1.1".parse().unwrap();
        assert!(!rules.is_allowed(ip));
    }

    #[test]
    fn multiple_cidrs() {
        let rules = make_rules(IpRulesMode::Denylist, &["192.168.1.0/24", "10.0.0.0/8"]);
        assert!(!rules.is_allowed("192.168.1.5".parse().unwrap()));
        assert!(!rules.is_allowed("10.5.0.1".parse().unwrap()));
        assert!(rules.is_allowed("172.16.0.1".parse().unwrap()));
    }

    #[test]
    fn empty_denylist_allows_everything() {
        let rules = make_rules(IpRulesMode::Denylist, &[]);
        assert!(rules.is_allowed("1.2.3.4".parse().unwrap()));
    }

    #[test]
    fn empty_allowlist_blocks_everything() {
        let rules = make_rules(IpRulesMode::Allowlist, &[]);
        assert!(!rules.is_allowed("1.2.3.4".parse().unwrap()));
    }
}