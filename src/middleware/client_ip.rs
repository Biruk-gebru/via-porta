use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use ipnetwork::IpNetwork;

/// The client's address, worked out once at the door and read by the IP rules,
/// the rate limiter and IP-hash balancing.
#[derive(Clone, Copy, Debug)]
pub struct ClientIp(pub IpAddr);

/// The entries of every `X-Forwarded-For` header, in order, left to right.
fn forwarded_chain(headers: &HeaderMap) -> Vec<&str> {
    headers
        .get_all("X-Forwarded-For")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .collect()
}

/// Who the client is. The peer address can't be faked, so it is the answer unless the
/// peer is a trusted proxy. Only then is `X-Forwarded-For` read, from the right (the end
/// our own proxies append to), skipping trusted hops: the first address that isn't one
/// of ours is the client. Anything left of it was written by the client and is ignored.
pub fn resolve_client_ip(headers: &HeaderMap, peer: IpAddr, trusted: &[IpNetwork]) -> IpAddr {
    let is_trusted = |ip: IpAddr| trusted.iter().any(|n| n.contains(ip));
    let mut client = peer.to_canonical();
    if !is_trusted(client) {
        return client;
    }
    for entry in forwarded_chain(headers).iter().rev() {
        let Ok(ip) = entry.parse::<IpAddr>() else { break };
        client = ip.to_canonical();
        if !is_trusted(client) {
            break;
        }
    }
    client
}

/// Middleware: resolve the client once and record it, then pass an honest
/// `X-Forwarded-For` on to the backend. From an untrusted peer the header is replaced
/// with the peer address; from a trusted proxy the peer address is appended.
pub async fn identify_client(mut request: Request, next: Next, trusted: Arc<Vec<IpNetwork>>) -> Response {
    let Some(peer) = request.extensions().get::<ConnectInfo<SocketAddr>>().map(|c| c.0.ip().to_canonical()) else {
        return next.run(request).await;
    };
    let client = resolve_client_ip(request.headers(), peer, &trusted);

    let chain = if trusted.iter().any(|n| n.contains(peer)) {
        let mut chain = forwarded_chain(request.headers()).join(", ");
        if !chain.is_empty() {
            chain.push_str(", ");
        }
        chain + &peer.to_string()
    } else {
        peer.to_string()
    };
    if let Ok(value) = HeaderValue::from_str(&chain) {
        request.headers_mut().insert("X-Forwarded-For", value);
    }

    request.extensions_mut().insert(ClientIp(client));
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn xff(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("X-Forwarded-For", HeaderValue::from_str(value).unwrap());
        h
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn cloudflare() -> Vec<IpNetwork> {
        vec!["173.245.48.0/20".parse().unwrap()]
    }

    #[test]
    fn an_untrusted_peer_is_the_client_whatever_the_header_says() {
        assert_eq!(resolve_client_ip(&xff("10.0.0.1"), ip("203.0.113.9"), &cloudflare()), ip("203.0.113.9"));
    }

    #[test]
    fn with_no_trusted_proxies_the_header_is_never_read() {
        assert_eq!(resolve_client_ip(&xff("10.0.0.1"), ip("173.245.48.5"), &[]), ip("173.245.48.5"));
    }

    #[test]
    fn a_trusted_proxy_vouches_for_the_address_it_appended() {
        assert_eq!(resolve_client_ip(&xff("198.51.100.2"), ip("173.245.48.5"), &cloudflare()), ip("198.51.100.2"));
    }

    #[test]
    fn a_forged_entry_left_of_the_real_one_is_ignored() {
        assert_eq!(resolve_client_ip(&xff("10.0.0.1, 198.51.100.2"), ip("173.245.48.5"), &cloudflare()), ip("198.51.100.2"));
    }

    #[test]
    fn trusted_hops_are_skipped_from_the_right() {
        assert_eq!(resolve_client_ip(&xff("198.51.100.2, 173.245.48.9"), ip("173.245.48.5"), &cloudflare()), ip("198.51.100.2"));
    }

    #[test]
    fn a_trusted_proxy_without_the_header_is_the_client() {
        assert_eq!(resolve_client_ip(&HeaderMap::new(), ip("173.245.48.5"), &cloudflare()), ip("173.245.48.5"));
    }

    #[test]
    fn an_unparseable_entry_stops_the_walk_at_the_last_good_hop() {
        assert_eq!(resolve_client_ip(&xff("198.51.100.2, not-an-ip"), ip("173.245.48.5"), &cloudflare()), ip("173.245.48.5"));
    }

    #[test]
    fn ipv4_mapped_addresses_come_back_as_ipv4() {
        assert_eq!(resolve_client_ip(&HeaderMap::new(), ip("::ffff:192.168.1.5"), &[]), ip("192.168.1.5"));
    }
}
