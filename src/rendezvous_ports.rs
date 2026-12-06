//! Pick a rendezvous port group when the ID server was configured without one.
//!
//! The office path blocks 21116 and reaches the same hbbs on 31116. An explicit
//! port is left alone. The winner is remembered for the current gateway and
//! dropped when that registration fails, so the next attempt probes again.

use std::{sync::Mutex, time::Duration};

use hbb_common::{
    config::{Config, RENDEZVOUS_PORT},
    futures_util::{future::join_all, StreamExt},
    log, protobuf::Message as _,
    rendezvous_proto::*,
    socket_client::{check_port, connect_tcp_local, increase_port},
    tokio::{self, net::UdpSocket, time::timeout},
};

pub const CANDIDATES: &[u16] = &[21116, 31116];
const PROBE_TIMEOUT: Duration = Duration::from_millis(1200);

struct Cache {
    key: String,
    host: String,
    port: u16,
}

static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

pub fn has_explicit_port(host: &str) -> bool {
    let host = host.trim();
    if host.is_empty() {
        return false;
    }
    if hbb_common::is_ipv6_str(host) {
        return host.starts_with('[') && host.contains("]:");
    }
    host.contains(':')
}

pub fn invalidate() {
    *CACHE.lock().unwrap() = None;
}

/// `host` is either `ip` or `ip:port`. A bare address is probed.
pub async fn resolve_one(host: String) -> String {
    let host = host.trim().to_owned();
    if host.is_empty() {
        return host;
    }
    if has_explicit_port(&host) {
        return check_port(host, RENDEZVOUS_PORT);
    }
    let key = network_key();
    log::info!("p2p: probing rendezvous ports for {host} (cache key {key})");
    if let Some(port) = cached(&key, &host) {
        log::info!("p2p: rendezvous port {port} selected");
        return format!("{host}:{port}");
    }
    if let Some(port) = probe_first(&host).await {
        *CACHE.lock().unwrap() = Some(Cache {
            key,
            host: host.clone(),
            port,
        });
        log::info!("p2p: rendezvous port {port} selected");
        return format!("{host}:{port}");
    }
    log::info!("p2p: rendezvous port {RENDEZVOUS_PORT} selected");
    check_port(host, RENDEZVOUS_PORT)
}

/// Empty relay follows the rendezvous group (`port + 1`). A relay hbbs returned
/// on the same host is moved onto that same group.
pub fn effective_relay(offered: &str, rendezvous: &str) -> String {
    let offered = offered.trim();
    if offered.is_empty() {
        let derived = increase_port(rendezvous, 1);
        log::info!("p2p: relay {derived} from rendezvous {rendezvous}");
        return derived;
    }
    let aligned = align_relay(offered, rendezvous);
    if aligned != offered {
        log::info!("p2p: relay {offered} -> {aligned}");
    }
    aligned
}

pub fn align_relay(relay: &str, rendezvous: &str) -> String {
    let Some((relay_host, _)) = split_host_port(relay) else {
        return relay.to_owned();
    };
    let Some((rendezvous_host, Some(rendezvous_port))) = split_host_port(rendezvous) else {
        return relay.to_owned();
    };
    if !relay_host.eq_ignore_ascii_case(&rendezvous_host) {
        return relay.to_owned();
    }
    format!("{relay_host}:{}", rendezvous_port.saturating_add(1))
}

fn cached(key: &str, host: &str) -> Option<u16> {
    let cache = CACHE.lock().unwrap();
    let cache = cache.as_ref()?;
    if cache.host != host {
        return None;
    }
    // A Mac with no gateway stores "global". A later lookup that does find a
    // gateway, or the reverse, still reuses that answer for the same host.
    if cache.key == key || cache.key == "global" || key == "global" {
        Some(cache.port)
    } else {
        None
    }
}

fn network_key() -> String {
    crate::direct_p2p::gateway_v4()
        .map(|ip| ip.to_string())
        .unwrap_or_else(|| "global".to_owned())
}

fn port_candidates() -> Vec<u16> {
    let custom = Config::get_option("rendezvous-port-candidates");
    if custom.is_empty() {
        return CANDIDATES.to_vec();
    }
    let parsed: Vec<u16> = custom
        .split([',', ' '])
        .filter_map(|item| item.trim().parse().ok())
        .filter(|port| *port > 0)
        .collect();
    if parsed.is_empty() {
        CANDIDATES.to_vec()
    } else {
        parsed
    }
}

fn choose_port(results: &[(u16, bool, bool)]) -> Option<u16> {
    if let Some((port, _, _)) = results.iter().copied().find(|(_, udp, _)| *udp) {
        return Some(port);
    }
    results
        .iter()
        .copied()
        .find(|(_, _, tcp)| *tcp)
        .map(|(port, _, _)| port)
}

async fn probe_first(host: &str) -> Option<u16> {
    let mut jobs = Vec::new();
    for port in port_candidates() {
        let addr = format!("{host}:{port}");
        jobs.push(async move {
            let (udp_ok, tcp_ok) = tokio::join!(probe_udp(addr.clone()), probe_tcp(addr));
            (port, udp_ok, tcp_ok)
        });
    }
    let results = join_all(jobs).await;
    let port = choose_port(&results)?;
    let via_udp = results.iter().any(|(p, udp, _)| *p == port && *udp);
    log::info!(
        "p2p: rendezvous port {port} answered {}",
        if via_udp { "UDP" } else { "TCP" }
    );
    Some(port)
}

fn rendezvous_reply(buf: &[u8]) -> bool {
    let Ok(msg) = RendezvousMessage::parse_from_bytes(buf) else {
        return false;
    };
    matches!(
        msg.union,
        Some(
            rendezvous_message::Union::TestNatResponse(_)
                | rendezvous_message::Union::RegisterPeerResponse(_)
        )
    )
}

async fn probe_udp(addr: String) -> bool {
    let Ok(socket) = UdpSocket::bind("0.0.0.0:0").await else {
        return false;
    };
    let mut msg = RendezvousMessage::new();
    msg.set_test_nat_request(TestNatRequest::default());
    let Ok(bytes) = msg.write_to_bytes() else {
        return false;
    };
    if socket.send_to(&bytes, addr.as_str()).await.is_err() {
        return false;
    }
    let mut buf = [0u8; 1500];
    let deadline = std::time::Instant::now() + PROBE_TIMEOUT;
    while let Some(rest) = deadline.checked_duration_since(std::time::Instant::now()) {
        let Ok(Ok(n)) = timeout(rest, socket.recv(&mut buf)).await else {
            return false;
        };
        if rendezvous_reply(&buf[..n]) {
            return true;
        }
    }
    false
}

async fn probe_tcp(addr: String) -> bool {
    let Ok(Ok(mut stream)) = timeout(
        PROBE_TIMEOUT,
        connect_tcp_local(addr.as_str(), None, PROBE_TIMEOUT.as_millis() as u64),
    )
    .await
    else {
        return false;
    };
    let mut msg = RendezvousMessage::new();
    msg.set_test_nat_request(TestNatRequest::default());
    if timeout(PROBE_TIMEOUT, stream.send(&msg)).await.is_err() {
        return false;
    }
    let Ok(Some(Ok(bytes))) = timeout(PROBE_TIMEOUT, stream.next()).await else {
        return false;
    };
    rendezvous_reply(&bytes)
}

fn split_host_port(addr: &str) -> Option<(String, Option<u16>)> {
    let addr = addr.trim();
    if addr.is_empty() {
        return None;
    }
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port) = rest.split_once("]:")?;
        let port = if port.is_empty() {
            None
        } else {
            Some(port.parse().ok()?)
        };
        return Some((format!("[{host}]"), port));
    }
    if hbb_common::is_ipv6_str(addr) {
        return Some((addr.to_owned(), None));
    }
    match addr.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => {
            Some((host.to_owned(), port.parse().ok()))
        }
        _ => Some((addr.to_owned(), None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_port_is_honored_and_bare_host_is_not() {
        assert!(has_explicit_port("82.108.73.185:31116"));
        assert!(!has_explicit_port("82.108.73.185"));
        assert!(!has_explicit_port("2001:db8::1"));
        assert!(has_explicit_port("[2001:db8::1]:21116"));
    }

    #[test]
    fn udp_answer_beats_a_tcp_handshake_on_the_blocked_port() {
        let results = [(21116, false, true), (31116, true, true)];
        assert_eq!(choose_port(&results), Some(31116));
        assert_eq!(choose_port(&[(21116, true, false)]), Some(21116));
        assert_eq!(choose_port(&[(21116, false, true)]), Some(21116));
        assert_eq!(choose_port(&[(21116, false, false)]), None);
    }

    #[test]
    fn empty_relay_uses_the_rendezvous_group() {
        assert_eq!(
            effective_relay("", "82.108.73.185:31116"),
            "82.108.73.185:31117"
        );
        assert_eq!(
            effective_relay("82.108.73.185:21117", "82.108.73.185:31116"),
            "82.108.73.185:31117"
        );
    }

    #[test]
    fn relay_port_follows_the_rendezvous_group() {
        assert_eq!(
            align_relay("82.108.73.185:21117", "82.108.73.185:31116"),
            "82.108.73.185:31117"
        );
        assert_eq!(
            align_relay("82.108.73.185:31117", "82.108.73.185:31116"),
            "82.108.73.185:31117"
        );
        assert_eq!(
            align_relay("10.0.0.2:21117", "82.108.73.185:31116"),
            "10.0.0.2:21117"
        );
    }
}
