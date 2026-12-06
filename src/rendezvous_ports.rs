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

/// Office UDP allows 3478, 8443 and 443 and blocks 2111x. Home still answers 21116.
pub const CANDIDATES: &[u16] = &[21116, 31116, 3478, 8443, 443];
/// hbbr listens on 21117. 31117 is the redirect that the office can open.
pub const RELAY_CANDIDATES: &[u16] = &[31117, 21117];
const PROBE_TIMEOUT: Duration = Duration::from_millis(1200);

struct Cache {
    key: String,
    host: String,
    port: u16,
    relays: Vec<u16>,
    reachable: String,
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
    if let Some(port) = probe_and_store(&key, &host).await {
        log::info!("p2p: rendezvous port {port} selected");
        return format!("{host}:{port}");
    }
    log::info!("p2p: rendezvous port {RENDEZVOUS_PORT} selected");
    check_port(host, RENDEZVOUS_PORT)
}

/// A relay hbbs (or the user) named is used as given. An empty one follows a
/// relay port this network actually reached, then the rendezvous port plus one.
pub fn effective_relay(offered: &str, rendezvous: &str) -> String {
    let offered = offered.trim();
    if !offered.is_empty() {
        log::info!("p2p: relay negotiated {offered}");
        return offered.to_owned();
    }
    if let Some(port) = preferred_relay_port() {
        if let Some((host, _)) = split_host_port(rendezvous) {
            let derived = format!("{host}:{port}");
            log::info!("p2p: relay negotiated {derived}");
            return derived;
        }
    }
    let derived = increase_port(rendezvous, 1);
    log::info!("p2p: relay {derived} from rendezvous {rendezvous}");
    derived
}

pub fn probe_ports() -> Vec<u16> {
    port_candidates()
}

pub fn host_of(addr: &str) -> String {
    split_host_port(addr)
        .map(|(host, _)| host)
        .unwrap_or_else(|| addr.trim().to_owned())
}

/// Probe when registration used an explicit port and the bare-host probe did not run.
pub async fn ensure_probed(addr: &str) {
    let Some((host, _)) = split_host_port(addr) else {
        return;
    };
    let key = network_key();
    if cached(&key, &host).is_some() {
        return;
    }
    probe_and_store(&key, &host).await;
}

pub fn write_reach(msg: &mut impl hbb_common::protobuf::Message) {
    let relays = {
        let cache = CACHE.lock().unwrap();
        cache.as_ref().map(|cache| cache.relays.clone()).unwrap_or_default()
    };
    if relays.is_empty() {
        return;
    }
    let blob = relays
        .iter()
        .map(|port| port.to_string())
        .collect::<Vec<_>>()
        .join(",");
    crate::direct_p2p::write_text(msg, crate::direct_p2p::REACH_FIELD, &blob);
}

fn preferred_relay_port() -> Option<u16> {
    let cache = CACHE.lock().unwrap();
    let relays = cache.as_ref()?.relays.as_slice();
    if relays.contains(&31117) {
        Some(31117)
    } else {
        relays.first().copied()
    }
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

async fn probe_and_store(key: &str, host: &str) -> Option<u16> {
    let mut jobs = Vec::new();
    for port in port_candidates() {
        let addr = format!("{host}:{port}");
        jobs.push(async move {
            let (udp_ok, tcp_ok) = tokio::join!(probe_udp(addr.clone()), probe_tcp(addr));
            (port, udp_ok, tcp_ok)
        });
    }
    let relay_host = host.to_owned();
    let (results, relays) = tokio::join!(join_all(jobs), probe_relays(relay_host));
    let reachable = reachable_list(&results);
    if !reachable.is_empty() {
        log::info!("p2p: rendezvous ports reachable=[{reachable}]");
    }
    let port = choose_port(&results)?;
    let via_udp = results.iter().any(|(p, udp, _)| *p == port && *udp);
    log::info!(
        "p2p: rendezvous port {port} answered {}",
        if via_udp { "UDP" } else { "TCP" }
    );
    *CACHE.lock().unwrap() = Some(Cache {
        key: key.to_owned(),
        host: host.to_owned(),
        port,
        relays,
        reachable,
    });
    Some(port)
}

fn reachable_list(results: &[(u16, bool, bool)]) -> String {
    results
        .iter()
        .filter_map(|(port, udp, tcp)| {
            if *udp {
                Some(format!("{port}/udp"))
            } else if *tcp {
                Some(format!("{port}/tcp"))
            } else {
                None
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

async fn probe_relays(host: String) -> Vec<u16> {
    let mut jobs = Vec::new();
    for port in RELAY_CANDIDATES {
        let addr = format!("{host}:{port}");
        jobs.push(async move {
            let ok = probe_relay_tcp(addr).await;
            (port, ok)
        });
    }
    let mut open = Vec::new();
    for (port, ok) in join_all(jobs).await {
        if ok {
            open.push(*port);
        }
    }
    open
}

async fn probe_relay_tcp(addr: String) -> bool {
    timeout(
        PROBE_TIMEOUT,
        tokio::net::TcpStream::connect(addr.as_str()),
    )
    .await
    .is_ok_and(|res| res.is_ok())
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
        // hbbs already picked this relay. Do not move it onto the rendezvous group.
        assert_eq!(
            effective_relay("82.108.73.185:31117", "82.108.73.185:21116"),
            "82.108.73.185:31117"
        );
        assert_eq!(
            effective_relay("82.108.73.185:21117", "82.108.73.185:31116"),
            "82.108.73.185:21117"
        );
    }

    fn reachable_list_prefers_udp_label() {
        assert_eq!(
            reachable_list(&[(21116, true, true), (443, false, true), (3478, false, false)]),
            "21116/udp,443/tcp"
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
