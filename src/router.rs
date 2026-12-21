use crate::config::RouteConfig;
use axum::http::HeaderMap;

/// Checks if a request path matches a route pattern (exact, glob prefix, or catch-all).
pub fn matches_path(pattern: &str, path: &str) -> bool {
    match pattern {
        "*" => true,
        p if p == path => true,
        p if p.ends_with("/*") => {
            let prefix = &p[..p.len() - 1]; // keep the trailing /
            path.starts_with(prefix) || path == &p[..p.len() - 2]
        }
        _ => false,
    }
}

/// How specific a route is, compared field by field: exact path beats a prefix,
/// a longer prefix beats a shorter one, a prefix beats the catch-all, and on a tie
/// a route that also matches a header wins. Same order as the Kubernetes Gateway API.
fn specificity(route: &RouteConfig) -> (u8, usize, bool) {
    let (kind, len) = match route.match_pattern.as_deref() {
        None | Some("*") => (0, 0),
        Some(p) if p.ends_with("/*") => (1, p.len() - 2),
        Some(p) => (2, p.len()),
    };
    (kind, len, route.match_header.is_some())
}

/// Puts the most specific route first, so first-match routing picks the best match
/// whatever order the routes were written in. Stable: ties keep their config order.
pub fn sort_by_specificity(routes: &mut [RouteConfig]) {
    routes.sort_by_key(|r| std::cmp::Reverse(specificity(r)));
}

/// Returns true if the request matches this route's path and header conditions (AND logic).
pub fn match_route(route: &RouteConfig, path: &str, headers: &HeaderMap) -> bool {
    let path_ok = match &route.match_pattern {
        Some(p) => matches_path(p, path),
        None => true,
    };

    let header_ok = match &route.match_header {
        Some(hm) => headers
            .get(hm.name.to_lowercase().as_str())
            .and_then(|v| v.to_str().ok())
            .map(|v| v == hm.value)
            .unwrap_or(false),
        None => true,
    };

    path_ok && header_ok
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HeaderMatch;

    #[test]
    fn catch_all_matches_everything() {
        assert!(matches_path("*", "/"));
        assert!(matches_path("*", "/api/users"));
        assert!(matches_path("*", "/anything/at/all"));
    }

    #[test]
    fn exact_match() {
        assert!(matches_path("/health", "/health"));
        assert!(!matches_path("/health", "/healthz"));
        assert!(!matches_path("/health", "/health/deep"));
    }

    #[test]
    fn glob_prefix_match() {
        assert!(matches_path("/api/*", "/api/users"));
        assert!(matches_path("/api/*", "/api/orders/123"));
        assert!(!matches_path("/api/*", "/static/file.js"));
        assert!(!matches_path("/api/*", "/apiary"));
    }

    #[test]
    fn no_match_returns_false() {
        assert!(!matches_path("/api/*", "/static/file.js"));
        assert!(!matches_path("/health", "/"));
    }

    fn route(pattern: Option<&str>, header: Option<(&str, &str)>, label: &str) -> RouteConfig {
        RouteConfig {
            match_pattern: pattern.map(str::to_string),
            backends: vec![],
            match_header: header.map(|(name, value)| HeaderMatch { name: name.to_string(), value: value.to_string() }),
            split: None,
            label: Some(label.to_string()),
            ip_rules: None,
        }
    }

    fn labels(routes: &[RouteConfig]) -> Vec<&str> {
        routes.iter().map(|r| r.label.as_deref().unwrap()).collect()
    }

    #[test]
    fn sort_puts_exact_before_longer_prefix_before_shorter_prefix_before_catch_all() {
        let mut routes = vec![
            route(Some("*"), None, "catch-all"),
            route(Some("/api/*"), None, "api"),
            route(Some("/api/users"), None, "users"),
            route(Some("/api/v2/*"), None, "v2"),
        ];
        sort_by_specificity(&mut routes);
        assert_eq!(labels(&routes), ["users", "v2", "api", "catch-all"]);
    }

    #[test]
    fn sort_prefers_a_header_match_on_the_same_path() {
        let mut routes = vec![
            route(Some("/api/*"), None, "api"),
            route(Some("/api/*"), Some(("X-Version", "v2")), "api-v2"),
        ];
        sort_by_specificity(&mut routes);
        assert_eq!(labels(&routes), ["api-v2", "api"]);
    }

    #[test]
    fn sort_keeps_config_order_for_ties() {
        let mut routes = vec![
            route(Some("/aa/*"), None, "first"),
            route(Some("/bb/*"), None, "second"),
        ];
        sort_by_specificity(&mut routes);
        assert_eq!(labels(&routes), ["first", "second"]);
    }

    #[test]
    fn catch_all_written_first_no_longer_swallows_everything() {
        let mut routes = vec![
            route(Some("*"), None, "catch-all"),
            route(Some("/api/*"), None, "api"),
        ];
        sort_by_specificity(&mut routes);
        let headers = HeaderMap::new();
        let hit = routes.iter().find(|r| match_route(r, "/api/users", &headers)).unwrap();
        assert_eq!(hit.label.as_deref(), Some("api"));
    }

    #[test]
    fn match_route_path_only() {
        let route = RouteConfig {
            match_pattern: Some("/api/*".to_string()),
            backends: vec![],
            match_header: None,
            split: None,
            label: None,
            ip_rules: None,
        };
        let headers = HeaderMap::new();
        assert!(match_route(&route, "/api/users", &headers));
        assert!(!match_route(&route, "/static/x", &headers));
    }

    #[test]
    fn match_route_header_and_path() {
        let route = RouteConfig {
            match_pattern: Some("/api/*".to_string()),
            backends: vec![],
            match_header: Some(HeaderMatch {
                name: "X-Version".to_string(),
                value: "v2".to_string(),
            }),
            split: None,
            label: None,
            ip_rules: None,
        };
        let mut headers = HeaderMap::new();
        headers.insert("x-version", "v2".parse().unwrap());
        assert!(match_route(&route, "/api/users", &headers));

        headers.insert("x-version", "v1".parse().unwrap());
        assert!(!match_route(&route, "/api/users", &headers));
    }

    #[test]
    fn match_route_no_pattern_matches_any_path() {
        let route = RouteConfig {
            match_pattern: None,
            backends: vec![],
            match_header: None,
            split: None,
            label: None,
            ip_rules: None,
        };
        let headers = HeaderMap::new();
        assert!(match_route(&route, "/literally/anything", &headers));
    }
}
