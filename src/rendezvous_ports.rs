//! Pick a rendezvous port group when the ID server was configured without one.
//!
//! The office path blocks 21116 and reaches the same hbbs on 31116. An explicit
//! port is left alone. The winner is remembered for the current gateway and
//! dropped when that registration fails, so the next attempt probes again.

use std::{
    net::IpAddr,
    sync::Mutex,
    time::Duration,
};

use hbb_common::{
    config::{Config, RENDEZVOUS_PORT},
    log, tokio,
    protobuf::Message as _,
    rendezvous_proto::*,
    socket_client::check_port,
    tokio::{net::UdpSocket, time::timeout},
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
    cache.as_ref().and_then(|cache| {
        (cache.key == key && cache.host == host).then_some(cache.port)
    })
}

fn network_key() -> String {
    #[cfg(not(target_os = "ios"))]
    if let Ok(gateway) = default_net::get_default_gateway() {
        if let IpAddr::V4(ip) = gateway.ip_addr {
            if !ip.is_unspecified() && !ip.is_loopback() {
                return ip.to_string();
            }
        }
    }
    "none".to_owned()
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

async fn probe_first(host: &str) -> Option<u16> {
    let (tx, mut rx) = hbb_common::tokio::sync::mpsc::unbounded_channel();
    for port in port_candidates() {
        let addr = format!("{host}:{port}");
        let tx = tx.clone();
        hbb_common::tokio::spawn(async move {
            let udp = probe_udp(addr.clone());
            let tcp = probe_tcp(addr);
            if tokio::select! {
                ok = udp => ok,
                ok = tcp => ok,
            } {
                tx.send(port).ok();
            }
        });
    }
    drop(tx);
    timeout(PROBE_TIMEOUT + Duration::from_millis(300), rx.recv())
        .await
        .ok()
        .flatten()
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
    timeout(PROBE_TIMEOUT, socket.recv(&mut buf)).await.is_ok()
}

async fn probe_tcp(addr: String) -> bool {
    timeout(
        PROBE_TIMEOUT,
        hbb_common::tokio::net::TcpStream::connect(addr),
    )
    .await
    .ok()
    .and_then(|result| result.ok())
    .is_some()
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
