//! Direct-path helpers for the punch: port-prediction spray, and a gateway
//! mapping (UPnP IGD, NAT-PMP, PCP) the controlled side can publish.
//!
//! A symmetric NAT gives the punch socket a new external port for the peer,
//! different from the port hbbs observed. The cone side has to aim at that
//! port. Sampling several mappings tells us the allocation step; the other
//! side sprays a bounded set around the prediction and always tries the
//! advertised port first, so a cone peer still connects on the first probe.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{Mutex, Once},
    time::{Duration, Instant},
};

use hbb_common::{
    anyhow::bail,
    log,
    protobuf::Message as _,
    rendezvous_proto::*,
    tokio::{self, net::UdpSocket, time::timeout},
    ResultType,
};

/// Hard cap on ports one punch will probe. Phase 2 retransmits this set, so
/// the cap is also the cap on packet fan-out.
pub const MAX_SPRAY_PORTS: usize = 16;
/// How far past an unclassified mapping we look. A port-incrementing carrier
/// NAT moves by 1–3 per allocation; 12 covers that plus a few unrelated flows.
const UNKNOWN_SPRAY_SPAN: u16 = 12;
const MAP_LEASE_SECS: u32 = 7200;
const MAP_DESC: &str = "RustDesk";
/// LAN probes go out alone before the public punch, so a same-office path can win
/// without waiting on a NAT mapping that belongs to a different egress flow.
pub const LAN_HEAD_START: Duration = Duration::from_millis(400);
/// Unknown protobuf field carried inside punch messages. Old peers ignore it.
/// Deployed hbbs drops it until the 0003 patch copies it through.
pub const DIRECT_FIELD: u32 = 20;
pub const EGRESS_FIELD: u32 = 21;
/// Comma-separated public IPs hbbs has observed for the other peer.
pub const IPS_FIELD: u32 = 22;
/// Comma-separated relay ports this client can reach.
pub const REACH_FIELD: u32 = 23;
/// Peer id on a NAT test, so hbbs can file the source address under that id.
pub const SENDER_FIELD: u32 = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MappingClass {
    /// One sample, or deltas that are not a single step. Spray a short window.
    Unknown = 0,
    /// Every sample mapped to the same port.
    Cone = 1,
    /// Each new destination (or socket) took the same positive step.
    Sequential = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PortHint {
    pub port: u16,
    pub stride: u16,
    pub allocated_after: u16,
    pub class: MappingClass,
}

impl PortHint {
    pub fn plain(port: u16) -> Self {
        Self {
            port,
            stride: 0,
            allocated_after: 0,
            class: MappingClass::Unknown,
        }
    }
}

impl Default for PortHint {
    fn default() -> Self {
        Self::plain(0)
    }
}

/// Low 16 bits are the port, so an old peer that truncates with `as u16` still
/// aims at the right port and simply does not spray.
///
/// ```text
/// 15                         0  port
/// 23                       16  stride (0–255)
/// 28                     24  allocations after `port` (0–31)
/// 30                     29  class (0 unknown, 1 cone, 2 sequential)
/// ```
pub fn pack_port_hint(hint: PortHint) -> i32 {
    let stride = (hint.stride as u32) & 0xff;
    let after = (hint.allocated_after as u32) & 0x1f;
    let class = (hint.class as u32) & 0x3;
    (hint.port as u32 | (stride << 16) | (after << 24) | (class << 29)) as i32
}

pub fn unpack_port_hint(raw: i32) -> PortHint {
    let u = raw as u32;
    let class = match (u >> 29) & 0x3 {
        1 => MappingClass::Cone,
        2 => MappingClass::Sequential,
        _ => MappingClass::Unknown,
    };
    PortHint {
        port: (u & 0xffff) as u16,
        stride: ((u >> 16) & 0xff) as u16,
        allocated_after: ((u >> 24) & 0x1f) as u16,
        class,
    }
}

/// `ports` is in allocation order. Two or more equal ports are cone. A single
/// repeated positive step (1–32) is sequential. Anything else, including a
/// single sample, is unknown: one port cannot prove the NAT is cone.
pub fn classify_mappings(ports: &[u16]) -> (MappingClass, u16) {
    let ports: Vec<u16> = ports.iter().copied().filter(|p| *p > 0).collect();
    if ports.len() < 2 {
        return (MappingClass::Unknown, 0);
    }
    if ports.iter().all(|p| *p == ports[0]) {
        return (MappingClass::Cone, 0);
    }
    let mut stride = 0u16;
    for pair in ports.windows(2) {
        if pair[1] <= pair[0] {
            return (MappingClass::Unknown, 0);
        }
        let step = pair[1] - pair[0];
        if step == 0 || step > 32 {
            return (MappingClass::Unknown, 0);
        }
        if stride == 0 {
            stride = step;
        } else if step != stride {
            return (MappingClass::Unknown, 0);
        }
    }
    (MappingClass::Sequential, stride)
}

fn push_port(out: &mut Vec<u16>, port: u16) {
    if port > 0 && !out.contains(&port) && out.len() < MAX_SPRAY_PORTS {
        out.push(port);
    }
}

fn push_offset(out: &mut Vec<u16>, base: u16, add: u16) {
    let port = base.saturating_add(add);
    if port != base {
        push_port(out, port);
    }
}

/// Exact ports first (UPnP mapping, then the port hbbs observed), then the
/// predicted window. Cone classification adds nothing: the observed port is
/// the port the peer will answer on.
pub fn spray_ports(advertised: u16, upnp: u16, hint: PortHint) -> Vec<u16> {
    let mut out = Vec::with_capacity(MAX_SPRAY_PORTS);
    push_port(&mut out, upnp);
    push_port(&mut out, advertised);
    match hint.class {
        MappingClass::Cone => {}
        MappingClass::Sequential => {
            let stride = hint.stride.max(1);
            let steps = hint.allocated_after.saturating_add(1);
            let predicted = advertised.saturating_add(stride.saturating_mul(steps));
            if predicted != advertised {
                push_port(&mut out, predicted);
            }
            for i in 1..6 {
                push_offset(&mut out, predicted, stride.saturating_mul(i));
            }
            // The sample count can be off by a flow we did not see.
            for i in 1..=4 {
                push_offset(&mut out, advertised, i);
            }
        }
        MappingClass::Unknown => {
            for i in 1..=UNKNOWN_SPRAY_SPAN {
                push_offset(&mut out, advertised, i);
            }
        }
    }
    out
}

fn win_path(plan: &PunchPlan, from: SocketAddr) -> &'static str {
    if plan.lan.iter().any(|addr| addr.ip() == from.ip()) {
        "LAN"
    } else {
        path_name(from.port(), plan.advertised_port, plan.upnp_port)
    }
}

fn accepts_from(plan: &PunchPlan, from: SocketAddr) -> bool {
    let ip = from.ip();
    plan.lan
        .iter()
        .chain(plan.exact.iter())
        .chain(plan.predicted.iter())
        .any(|addr| addr.ip() == ip)
}

pub fn is_lan_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !ip.is_unspecified()
                && !ip.is_loopback()
                && !ip.is_broadcast()
                && !ip.is_multicast()
                && (ip.is_private() || ip.is_link_local())
        }
        // Unique-local (fc00::/7). Link-local needs a zone id and is not dialable from here.
        IpAddr::V6(ip) => (ip.segments()[0] & 0xfe00) == 0xfc00,
    }
}

pub fn path_name(peer_port: u16, advertised: u16, upnp: u16) -> &'static str {
    if upnp > 0 && peer_port == upnp {
        "UPnP"
    } else if advertised > 0 && peer_port != advertised {
        "predicted"
    } else {
        "UDP"
    }
}

#[derive(Clone, Debug)]
pub struct PunchPlan {
    pub exact: Vec<SocketAddr>,
    pub predicted: Vec<SocketAddr>,
    /// LAN sockets tried for the first 400ms, then together with the public targets.
    pub lan: Vec<SocketAddr>,
    pub advertised_port: u16,
    pub upnp_port: u16,
    /// Extra local UDP sockets. They send the same probes so more egress flows exist.
    pub extras: Vec<std::sync::Arc<UdpSocket>>,
}

impl PunchPlan {
    /// `spray` is false when *our* NAT allocates a new port per destination:
    /// probing extra peer ports would mint extra mappings and walk off the
    /// port the peer was told to aim at. We then send only to the peer's
    /// exact addresses and let them spray us.
    pub fn v4(peer: SocketAddr, upnp: u16, hint: PortHint, spray: bool) -> Self {
        let advertised = peer.port();
        let hint = if spray { hint } else { PortHint::plain(0) };
        let mut hint = hint;
        if !spray {
            hint.class = MappingClass::Cone;
        }
        let ports = spray_ports(advertised, upnp, hint);
        let mut exact = Vec::new();
        let mut predicted = Vec::new();
        for port in ports {
            let mut addr = peer;
            addr.set_port(port);
            if port == upnp || port == advertised {
                exact.push(addr);
            } else if spray {
                predicted.push(addr);
            }
        }
        if exact.is_empty() {
            if advertised > 0 {
                exact.push(peer);
            } else if let Some(addr) = predicted.first().copied() {
                exact.push(addr);
            }
        }
        Self {
            exact,
            predicted,
            lan: Vec::new(),
            advertised_port: advertised,
            upnp_port: upnp,
            extras: Vec::new(),
        }
    }

    pub fn with_extras(mut self, extras: Vec<std::sync::Arc<UdpSocket>>) -> Self {
        self.extras = extras;
        self
    }

    /// LAN addresses are probed immediately. Other extra sockets (recent egress
    /// observations) join the public exact set and wait out the LAN head start.
    pub fn with_peer_targets(mut self, extra: Vec<SocketAddr>) -> Self {
        for addr in extra {
            if addr.port() == 0 {
                continue;
            }
            if is_lan_ip(addr.ip()) {
                if !self.lan.iter().any(|have| have == &addr) {
                    self.lan.push(addr);
                }
            } else if !self.exact.iter().any(|have| have == &addr) {
                self.exact.push(addr);
            }
        }
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DirectInfo {
    pub lan: Vec<SocketAddr>,
    pub egress: Vec<SocketAddr>,
    pub hard: bool,
}

impl DirectInfo {
    pub fn targets(&self) -> Vec<SocketAddr> {
        self.lan
            .iter()
            .chain(self.egress.iter())
            .copied()
            .collect()
    }
}

pub fn encode_direct(info: &DirectInfo) -> String {
    if info.lan.is_empty() && info.egress.is_empty() && !info.hard {
        return String::new();
    }
    let join = |addrs: &[SocketAddr]| {
        addrs
            .iter()
            .take(8)
            .map(|addr| addr.to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        "{}|{}|{}",
        join(&info.lan),
        join(&info.egress),
        if info.hard { "h" } else { "" }
    )
}

pub fn decode_direct(blob: &str) -> DirectInfo {
    if blob.is_empty() {
        return DirectInfo::default();
    }
    let mut parts = blob.splitn(3, '|');
    DirectInfo {
        lan: parse_addrs(parts.next().unwrap_or("")),
        egress: parse_addrs(parts.next().unwrap_or("")),
        hard: parts.next().unwrap_or("").contains('h'),
    }
}

fn parse_addrs(text: &str) -> Vec<SocketAddr> {
    text.split(',')
        .filter(|item| !item.is_empty())
        .filter_map(|item| item.parse().ok())
        .collect()
}

pub fn write_text(msg: &mut impl hbb_common::protobuf::Message, field: u32, text: &str) {
    if text.is_empty() {
        return;
    }
    msg.mut_special_fields()
        .mut_unknown_fields()
        .add_length_delimited(field, text.as_bytes().to_vec());
}

pub fn read_text(msg: &impl hbb_common::protobuf::Message, field: u32) -> String {
    match msg.special_fields().unknown_fields().get(field) {
        Some(hbb_common::protobuf::UnknownValueRef::LengthDelimited(bytes)) => {
            String::from_utf8_lossy(bytes).into_owned()
        }
        _ => String::new(),
    }
}

/// One socket per public IP, all on the port the NAT kept.
pub fn egress_targets(ips: &str, port: u16) -> Vec<SocketAddr> {
    if port == 0 {
        return Vec::new();
    }
    let mut out = Vec::new();
    for item in ips.split([',', ' ']) {
        let Ok(ip) = item.trim().parse::<IpAddr>() else {
            continue;
        };
        if ip.is_unspecified() || ip.is_loopback() || is_lan_ip(ip) {
            continue;
        }
        let addr = SocketAddr::new(ip, port);
        if !out.contains(&addr) {
            out.push(addr);
        }
    }
    out.truncate(8);
    out
}

pub fn write_direct_blob(msg: &mut impl hbb_common::protobuf::Message, blob: &str) {
    if blob.is_empty() {
        return;
    }
    msg.mut_special_fields()
        .mut_unknown_fields()
        .add_length_delimited(DIRECT_FIELD, blob.as_bytes().to_vec());
}

pub fn read_direct_blob(msg: &impl hbb_common::protobuf::Message) -> String {
    match msg.special_fields().unknown_fields().get(DIRECT_FIELD) {
        Some(hbb_common::protobuf::UnknownValueRef::LengthDelimited(bytes)) => {
            String::from_utf8_lossy(bytes).into_owned()
        }
        _ => String::new(),
    }
}

pub fn note_egress_from_nat(msg: &TestNatResponse) {
    let Some(hbb_common::protobuf::UnknownValueRef::LengthDelimited(bytes)) =
        msg.special_fields().unknown_fields().get(EGRESS_FIELD)
    else {
        return;
    };
    let Ok(text) = std::str::from_utf8(bytes) else {
        return;
    };
    let Ok(ip) = text.parse::<IpAddr>() else {
        return;
    };
    note_egress(ip, msg.port as u16);
}

/// Send NAT tests from the punch sockets to every rendezvous port and collect
/// the public addresses hbbs writes back. Two passes, so a load-balanced NAT
/// can show more than one egress IP.
pub async fn learn_egress(
    sockets: &[std::sync::Arc<UdpSocket>],
    host: &str,
    ports: &[u16],
    id: &str,
) -> Vec<IpAddr> {
    if sockets.is_empty() || host.is_empty() || ports.is_empty() {
        return Vec::new();
    }
    let mut req = TestNatRequest::default();
    write_text(&mut req, SENDER_FIELD, id);
    let mut msg = RendezvousMessage::new();
    msg.set_test_nat_request(req);
    let Ok(bytes) = msg.write_to_bytes() else {
        return Vec::new();
    };
    for _ in 0..2 {
        for socket in sockets {
            for port in ports {
                let dest = format!("{host}:{port}");
                socket.send_to(&bytes, dest).await.ok();
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let deadline = Instant::now() + Duration::from_millis(700);
    let mut found = Vec::new();
    let mut buf = [0u8; 1500];
    while Instant::now() < deadline {
        let mut progress = false;
        for socket in sockets {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                break;
            }
            let wait = rest.min(Duration::from_millis(40));
            if let Ok(Ok((n, _))) = timeout(wait, socket.recv_from(&mut buf)).await {
                progress = true;
                if let Some(ip) = egress_ip_from_nat(&buf[..n]) {
                    note_egress(ip, 1);
                    if !found.contains(&ip) {
                        found.push(ip);
                    }
                }
            }
        }
        if !progress {
            break;
        }
    }
    if !found.is_empty() {
        log::info!(
            "p2p: egress set=[{}]",
            found
                .iter()
                .map(|ip| ip.to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
    }
    found
}

fn egress_ip_from_nat(buf: &[u8]) -> Option<IpAddr> {
    let msg = RendezvousMessage::parse_from_bytes(buf).ok()?;
    let resp = match msg.union {
        Some(rendezvous_message::Union::TestNatResponse(resp)) => resp,
        _ => return None,
    };
    let text = read_text(&resp, EGRESS_FIELD);
    let ip = text.parse::<IpAddr>().ok()?;
    (!ip.is_unspecified() && !ip.is_loopback() && !is_lan_ip(ip)).then_some(ip)
}

pub fn note_egress(ip: IpAddr, port: u16) {
    if port == 0 || ip.is_unspecified() || ip.is_loopback() {
        return;
    }
    let mut samples = EGRESS.lock().unwrap();
    if let Some(existing) = samples.iter_mut().find(|sample| sample.ip == ip) {
        existing.port = port;
        return;
    }
    samples.push(EgressSample { ip, port });
    if samples.len() > 4 {
        samples.remove(0);
    }
}

pub fn egress_varies() -> bool {
    let samples = EGRESS.lock().unwrap();
    let mut ips = samples.iter().map(|sample| sample.ip);
    let Some(first) = ips.next() else {
        return false;
    };
    ips.any(|ip| ip != first)
}

pub fn our_direct_info(udp_port: u16) -> DirectInfo {
    let hard = egress_varies();
    DirectInfo {
        lan: local_lan_sockets(udp_port),
        egress: if hard {
            EGRESS
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(3)
                .map(|sample| SocketAddr::new(sample.ip, sample.port))
                .collect()
        } else {
            Vec::new()
        },
        hard,
    }
}

fn local_lan_sockets(udp_port: u16) -> Vec<SocketAddr> {
    if udp_port == 0 {
        return Vec::new();
    }
    let mut out = Vec::new();
    #[cfg(not(target_os = "ios"))]
    for interface in default_net::get_interfaces() {
        for ipv4 in &interface.ipv4 {
            if is_lan_ip(IpAddr::V4(ipv4.addr)) {
                out.push(SocketAddr::new(IpAddr::V4(ipv4.addr), udp_port));
            }
        }
        for ipv6 in &interface.ipv6 {
            if is_lan_ip(IpAddr::V6(ipv6.addr)) {
                out.push(SocketAddr::new(IpAddr::V6(ipv6.addr), udp_port));
            }
        }
    }
    if out.is_empty() {
        if let Some(ip) = outbound_lan_ip() {
            out.push(SocketAddr::new(ip, udp_port));
            log::info!("p2p: LAN address without a default gateway: {ip}:{udp_port}");
        }
    }
    out.truncate(8);
    out
}

fn outbound_lan_ip() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("1.1.1.1:80").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    is_lan_ip(ip).then_some(ip)
}

pub(crate) fn gateway_v4() -> Option<Ipv4Addr> {
    if let Ok(gw) = default_net::get_default_gateway() {
        if let IpAddr::V4(ip) = gw.ip_addr {
            if !ip.is_unspecified() && !ip.is_loopback() && !ip.is_broadcast() {
                return Some(ip);
            }
        }
    }
    routing_table_gateway(&routing_table_text())
}

fn gateway_fallback() -> Option<Ipv4Addr> {
    routing_table_gateway(&routing_table_text())
}

fn routing_table_text() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("/sbin/route")
            .args(["-n", "get", "default"])
            .output()
        {
            return String::from_utf8_lossy(&out.stdout).into_owned();
        }
    }
    #[cfg(target_os = "windows")]
    {
        if let Ok(out) = std::process::Command::new("route")
            .args(["print", "-4"])
            .output()
        {
            return String::from_utf8_lossy(&out.stdout).into_owned();
        }
    }
    String::new()
}

fn routing_table_gateway(text: &str) -> Option<Ipv4Addr> {
    for line in text.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("gateway:") {
            if let Ok(ip) = rest.trim().parse::<Ipv4Addr>() {
                if !ip.is_unspecified() && !ip.is_loopback() {
                    return Some(ip);
                }
            }
        }
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 3 && cols[0] == "0.0.0.0" && cols[1] == "0.0.0.0" {
            if let Ok(ip) = cols[2].parse::<Ipv4Addr>() {
                if !ip.is_unspecified() && !ip.is_loopback() {
                    return Some(ip);
                }
            }
        }
    }
    None
}

struct EgressSample {
    ip: IpAddr,
    port: u16,
}

static EGRESS: Mutex<Vec<EgressSample>> = Mutex::new(Vec::new());

pub struct PunchWin {
    pub peer: SocketAddr,
    pub path: &'static str,
    pub init: Option<bytes::BytesMut>,
    pub probes_sent: u32,
    /// The local socket the winning packet arrived on. KCP uses this one.
    pub socket: std::sync::Arc<UdpSocket>,
}

async fn recv_first(
    sockets: &[std::sync::Arc<UdpSocket>],
) -> (usize, std::io::Result<(Vec<u8>, SocketAddr)>) {
    use hbb_common::futures_util::future::select_all;
    if sockets.is_empty() {
        return (
            0,
            Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "no punch socket",
            )),
        );
    }
    let futs: Vec<_> = sockets
        .iter()
        .cloned()
        .map(|socket| {
            Box::pin(async move {
                let mut buf = vec![0u8; 1500];
                match socket.recv_from(&mut buf).await {
                    Ok((n, from)) => {
                        buf.truncate(n);
                        Ok((buf, from))
                    }
                    Err(err) => Err(err),
                }
            })
        })
        .collect();
    let (res, idx, _) = select_all(futs).await;
    (idx, res)
}

/// Probe `plan` until a punch acknowledgement (connector) or the peer's first
/// real datagram (listener). Same packet layout as [`crate::common::punch_udp`].
pub async fn punch_candidates(
    socket: std::sync::Arc<UdpSocket>,
    plan: &PunchPlan,
    listen: bool,
) -> ResultType<PunchWin> {
    use crate::common::{punch_packet, punch_tid, PUNCH_ACK, PUNCH_PACKET_LEN, PUNCH_PROBE};
    use hbb_common::tokio::time::Instant;

    if plan.exact.is_empty() && plan.predicted.is_empty() && plan.lan.is_empty() {
        bail!("p2p: no UDP punch destination");
    }
    if !plan.lan.is_empty() {
        log::info!(
            "p2p: trying LAN {}",
            plan.lan
                .iter()
                .map(|addr| addr.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let tid = ((hbb_common::time_based_rand() as u64) << 32) | hbb_common::time_based_rand() as u64;
    let probe = punch_packet(&PUNCH_PROBE, tid);
    let mut data = [0u8; 1500];
    let sockets: Vec<std::sync::Arc<UdpSocket>> = std::iter::once(socket.clone())
        .chain(plan.extras.iter().cloned())
        .collect();
    for sock in &sockets {
        loop {
            match sock.try_recv_from(&mut data) {
                Ok(_) => {}
                Err(_) => break,
            }
        }
    }

    let phase1 = Duration::from_millis(350);
    let public_ips: std::collections::HashSet<IpAddr> = plan
        .exact
        .iter()
        .chain(plan.predicted.iter())
        .map(|addr| addr.ip())
        .filter(|ip| !is_lan_ip(*ip))
        .collect();
    // Several public IPs means the NAT is spreading flows. Keep spraying longer
    // than the single-address punch; relay is already racing underneath.
    let deadline = if public_ips.len() > 1 {
        Duration::from_secs(6)
    } else {
        Duration::from_secs(3)
    };
    let mut retry = Duration::from_millis(30);
    let max_interval = Duration::from_millis(200);
    let started = Instant::now();
    let mut next_probe = started;
    let mut probes_sent = 0u32;
    let mut probes_seen = 0u32;
    let mut acked = false;

    loop {
        let now = Instant::now();
        let port_count = plan.lan.len() + plan.exact.len() + plan.predicted.len();
        if now.duration_since(started) >= deadline {
            bail!(
                "p2p: UDP punch is timed out, {probes_sent} probes sent across {port_count} ports, {probes_seen} probes received, acked: {acked}"
            );
        }
        let head = if plan.lan.is_empty() {
            Duration::ZERO
        } else {
            LAN_HEAD_START
        };
        tokio::select! {
            _ = tokio::time::sleep_until(started + deadline) => {
                bail!(
                    "p2p: UDP punch is timed out, {probes_sent} probes sent across {port_count} ports, {probes_seen} probes received, acked: {acked}"
                );
            }
            _ = tokio::time::sleep_until(next_probe) => {
                let elapsed = started.elapsed();
                let public_ok = elapsed >= head;
                let spray = elapsed >= head + phase1;
                let dests: Vec<SocketAddr> = plan
                    .lan
                    .iter()
                    .chain(plan.exact.iter().filter(|_| public_ok))
                    .chain(plan.predicted.iter().filter(|_| spray))
                    .copied()
                    .collect();
                for sock in &sockets {
                    for dest in &dests {
                        if sock.send_to(&probe, *dest).await.is_ok() {
                            probes_sent += 1;
                        }
                    }
                }
                retry = std::cmp::min(retry.mul_f64(1.5), max_interval);
                next_probe = Instant::now() + retry;
            }
            (idx, res) = recv_first(&sockets) => match res {
                Err(e) => {
                    log::trace!("p2p: punch recv error (treated as loss): {e}");
                    hbb_common::sleep(0.01).await;
                }
                Ok((bytes, from)) => {
                    if !accepts_from(&plan, from) {
                        continue;
                    }
                    let n = bytes.len();
                    let ack = punch_tid(&bytes, &PUNCH_ACK);
                    if ack == Some(tid) {
                        log::info!("p2p: punch candidate won {from}");
                        if !listen {
                            return Ok(PunchWin {
                                path: win_path(&plan, from),
                                peer: from,
                                init: None,
                                probes_sent,
                                socket: sockets.get(idx).cloned().unwrap_or_else(|| socket.clone()),
                            });
                        }
                        acked = true;
                    } else if let Some(peer_tid) = punch_tid(&bytes, &PUNCH_PROBE) {
                        probes_seen += 1;
                        if let Some(sock) = sockets.get(idx) {
                            sock.send_to(&punch_packet(&PUNCH_ACK, peer_tid), from)
                                .await
                                .ok();
                        }
                    } else if ack.is_none() && n > 0 && n != PUNCH_PACKET_LEN {
                        if rendezvous_message_is_nat_test(&bytes) {
                            continue;
                        }
                        log::info!("p2p: punch candidate won {from}");
                        return Ok(PunchWin {
                            path: win_path(&plan, from),
                            peer: from,
                            init: Some(bytes::BytesMut::from(&bytes[..])),
                            probes_sent,
                            socket: sockets.get(idx).cloned().unwrap_or_else(|| socket.clone()),
                        });
                    }
                }
            }
        }
    }
}

fn rendezvous_message_is_nat_test(buf: &[u8]) -> bool {
    let Ok(msg) = RendezvousMessage::parse_from_bytes(buf) else {
        return false;
    };
    matches!(
        msg.union,
        Some(rendezvous_message::Union::TestNatResponse(_))
            | Some(rendezvous_message::Union::TestNatRequest(_))
    )
}

#[derive(Clone, Debug)]
pub struct Advertisement {
    pub packed_udp_port: i32,
    pub upnp_port: i32,
    pub local_symmetric: bool,
}

/// Map `socket` on the gateway when one answers. `mapped_port` is the port
/// hbbs already reported for this socket.
///
/// A second socket cannot tell cone from symmetric: both hand out a new
/// external port per socket. The hint therefore stays "unknown", and the peer
/// tries the advertised port immediately, then a short window past it. Opening
/// extra sockets here would only burn mappings the punch still needs.
pub async fn advertise_udp(
    socket: &UdpSocket,
    mapped_port: u16,
    map_wait: Duration,
) -> Advertisement {
    let local = socket.local_addr().ok();
    let mapped = match local {
        Some(local) => map_local(local, map_wait).await,
        None => None,
    };
    let upnp_port = mapped.as_ref().map(|m| m.external_port as i32).unwrap_or(0);
    let packed = if mapped_port > 0 {
        pack_port_hint(PortHint::plain(mapped_port))
    } else if upnp_port > 0 {
        // NAT test missed, but the router will forward this port. Old hbbs
        // that only copy `udp_port` still deliver it.
        upnp_port
    } else {
        0
    };
    if let Some(m) = &mapped {
        log::info!(
            "p2p: {} mapped local {:?} -> public udp {} tcp_mapped={}",
            m.method,
            local,
            m.external_port,
            m.tcp_mapped
        );
    }
    log::info!("p2p: udp advertisement port={mapped_port} upnp={upnp_port}");
    Advertisement {
        packed_udp_port: packed,
        upnp_port,
        local_symmetric: false,
    }
}

#[derive(Clone, Debug)]
pub struct GatewayMap {
    pub method: &'static str,
    pub external_port: u16,
    pub external_ip: Option<Ipv4Addr>,
    pub tcp_mapped: bool,
}

struct Discover {
    done: bool,
    gateway: Option<Ipv4Addr>,
    natpmp: bool,
    pcp: bool,
    igd: Option<igd_next::Gateway>,
    external_ip: Option<Ipv4Addr>,
}

fn discover_slot() -> std::sync::MutexGuard<'static, Option<Discover>> {
    static DISCOVER: Mutex<Option<Discover>> = Mutex::new(None);
    DISCOVER.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn warm_gateway() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        std::thread::spawn(|| {
            let found = std::panic::catch_unwind(discover).ok();
            let mut slot = discover_slot();
            *slot = found.or(Some(Discover {
                done: true,
                gateway: None,
                natpmp: false,
                pcp: false,
                igd: None,
                external_ip: None,
            }));
        });
    });
}

fn discover() -> Discover {
    let gateway = match default_net::get_default_gateway() {
        Ok(gw) => match gw.ip_addr {
            IpAddr::V4(ip) if !ip.is_unspecified() && !ip.is_loopback() && !ip.is_broadcast() => {
                Some(ip)
            }
            other => {
                log::info!("p2p: default gateway {other} is not a usable IPv4");
                None
            }
        },
        Err(err) => {
            log::info!("p2p: no default gateway: {err}");
            gateway_fallback().map(|ip| {
                log::info!("p2p: default gateway {ip} from the routing table");
                ip
            })
        }
    };
    let mut found = Discover {
        done: true,
        gateway,
        natpmp: false,
        pcp: false,
        igd: None,
        external_ip: None,
    };
    if let Some(gw) = gateway {
        match natpmp_public(gw) {
            Ok(ip) => {
                found.natpmp = true;
                found.external_ip = Some(ip);
                log::info!("p2p: NAT-PMP gateway {gw} external {ip}");
            }
            Err(err) => log::info!("p2p: NAT-PMP not available on {gw}: {err}"),
        }
        match pcp_announce(gw) {
            Ok(()) => {
                found.pcp = true;
                log::info!("p2p: PCP gateway {gw}");
            }
            Err(err) => log::info!("p2p: PCP not available on {gw}: {err}"),
        }
    }
    match igd_search() {
        Ok((gw, ip)) => {
            log::info!("p2p: UPnP IGD {} external {ip:?}", gw.addr);
            if found.external_ip.is_none() {
                found.external_ip = ip;
            }
            found.igd = Some(gw);
        }
        Err(err) => log::info!("p2p: UPnP IGD not available: {err}"),
    }
    if !found.natpmp && !found.pcp && found.igd.is_none() {
        log::info!("p2p: no UPnP/NAT-PMP/PCP gateway; port mapping disabled");
    }
    found
}

/// Wait until gateway discovery finishes (or `wait` elapses), then map
/// `local`. Returns `None` when the network has no mapper; that is normal
/// on a carrier CGNAT and must not fail the punch.
pub async fn map_local(local: SocketAddr, wait: Duration) -> Option<GatewayMap> {
    let v4 = routable_v4(local)?;
    warm_gateway();
    let start = std::time::Instant::now();
    let discovered = loop {
        if let Some(found) = discover_slot().as_ref() {
            if found.done {
                break found.clone_flags();
            }
        }
        if start.elapsed() >= wait {
            log::info!("p2p: gateway discovery not finished within {wait:?}");
            return None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    if !discovered.natpmp && !discovered.pcp && !discovered.have_igd {
        return None;
    }
    let apply_wait = wait.saturating_sub(start.elapsed()).max(Duration::from_millis(200));
    let joined = timeout(
        apply_wait,
        tokio::task::spawn_blocking(move || apply_mapping(v4, &discovered)),
    )
    .await;
    match joined {
        Ok(Ok(Ok(mapped))) => Some(mapped),
        Ok(Ok(Err(err))) => {
            log::info!("p2p: gateway mapping failed: {err}");
            None
        }
        Ok(Err(err)) => {
            log::info!("p2p: gateway mapping task failed: {err}");
            None
        }
        Err(_) => {
            log::info!("p2p: gateway mapping timed out");
            None
        }
    }
}

struct DiscoverFlags {
    gateway: Option<Ipv4Addr>,
    natpmp: bool,
    pcp: bool,
    have_igd: bool,
    external_ip: Option<Ipv4Addr>,
}

impl Discover {
    fn clone_flags(&self) -> DiscoverFlags {
        DiscoverFlags {
            gateway: self.gateway,
            natpmp: self.natpmp,
            pcp: self.pcp,
            have_igd: self.igd.is_some(),
            external_ip: self.external_ip,
        }
    }
}

fn apply_mapping(local: SocketAddrV4, flags: &DiscoverFlags) -> Result<GatewayMap, String> {
    if flags.natpmp {
        if let Some(gw) = flags.gateway {
            if let Ok(port) = natpmp_map(gw, 1, local.port(), local.port(), MAP_LEASE_SECS) {
                let tcp = natpmp_map(gw, 2, local.port(), port, MAP_LEASE_SECS).is_ok();
                return Ok(GatewayMap {
                    method: "nat-pmp",
                    external_port: port,
                    external_ip: flags.external_ip,
                    tcp_mapped: tcp,
                });
            }
        }
    }
    if flags.pcp {
        if let Some(gw) = flags.gateway {
            if let Ok(port) = pcp_map(gw, *local.ip(), 17, local.port(), local.port(), MAP_LEASE_SECS)
            {
                let tcp = pcp_map(gw, *local.ip(), 6, local.port(), port, MAP_LEASE_SECS).is_ok();
                return Ok(GatewayMap {
                    method: "pcp",
                    external_port: port,
                    external_ip: flags.external_ip,
                    tcp_mapped: tcp,
                });
            }
        }
    }
    if flags.have_igd {
        if let Some(mapped) = igd_map(local) {
            return Ok(mapped);
        }
    }
    Err("no mapper accepted the port".to_owned())
}

fn igd_map(local: SocketAddrV4) -> Option<GatewayMap> {
    let igd = discover_slot().as_ref().and_then(|d| d.igd.clone())?;
    let addr = SocketAddr::V4(local);
    let udp_port = if igd
        .add_port(
            igd_next::PortMappingProtocol::UDP,
            local.port(),
            addr,
            MAP_LEASE_SECS,
            MAP_DESC,
        )
        .is_ok()
    {
        local.port()
    } else {
        igd.add_any_port(
            igd_next::PortMappingProtocol::UDP,
            addr,
            MAP_LEASE_SECS,
            MAP_DESC,
        )
        .ok()?
    };
    let tcp_mapped = igd
        .add_port(
            igd_next::PortMappingProtocol::TCP,
            udp_port,
            addr,
            MAP_LEASE_SECS,
            MAP_DESC,
        )
        .is_ok();
    let external_ip = igd.get_external_ip().ok().and_then(|ip| match ip {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
    });
    Some(GatewayMap {
        method: "upnp",
        external_port: udp_port,
        external_ip,
        tcp_mapped,
    })
}

fn routable_v4(local: SocketAddr) -> Option<SocketAddrV4> {
    let port = local.port();
    if port == 0 {
        return None;
    }
    let ip = match local.ip() {
        IpAddr::V4(ip) if !ip.is_unspecified() && !ip.is_loopback() => ip,
        _ => match default_net::interface::get_local_ipaddr() {
            Some(IpAddr::V4(ip)) if !ip.is_loopback() && !ip.is_unspecified() => ip,
            _ => return None,
        },
    };
    Some(SocketAddrV4::new(ip, port))
}

fn udp_exchange(gateway: Ipv4Addr, payload: &[u8], timeouts: &[Duration]) -> Result<Vec<u8>, String> {
    let sock = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).map_err(|e| e.to_string())?;
    let dest = SocketAddr::new(IpAddr::V4(gateway), 5351);
    let mut buf = [0u8; 1100];
    let mut last = "no response".to_owned();
    for wait in timeouts {
        sock.set_read_timeout(Some(*wait)).map_err(|e| e.to_string())?;
        sock.send_to(payload, dest).map_err(|e| e.to_string())?;
        match sock.recv_from(&mut buf) {
            Ok((n, _)) if n > 0 => return Ok(buf[..n].to_vec()),
            Ok(_) => last = "empty response".to_owned(),
            Err(err) => last = err.to_string(),
        }
    }
    Err(last)
}

const PORT_MAP_TIMEOUTS: [Duration; 2] = [Duration::from_millis(250), Duration::from_millis(500)];

fn natpmp_public(gateway: Ipv4Addr) -> Result<Ipv4Addr, String> {
    let buf = udp_exchange(gateway, &[0, 0], &PORT_MAP_TIMEOUTS)?;
    if buf.len() < 12 || buf[0] != 0 || buf[1] != 128 {
        return Err(format!("unexpected NAT-PMP public-address reply {buf:?}"));
    }
    let result = u16::from_be_bytes([buf[2], buf[3]]);
    if result != 0 {
        return Err(format!("NAT-PMP result {result}"));
    }
    Ok(Ipv4Addr::new(buf[8], buf[9], buf[10], buf[11]))
}

pub(crate) fn natpmp_map_request(opcode: u8, internal: u16, external: u16, lifetime: u32) -> [u8; 12] {
    let mut req = [0u8; 12];
    req[1] = opcode;
    req[4..6].copy_from_slice(&internal.to_be_bytes());
    req[6..8].copy_from_slice(&external.to_be_bytes());
    req[8..12].copy_from_slice(&lifetime.to_be_bytes());
    req
}

fn natpmp_map(
    gateway: Ipv4Addr,
    opcode: u8,
    internal: u16,
    external: u16,
    lifetime: u32,
) -> Result<u16, String> {
    let req = natpmp_map_request(opcode, internal, external, lifetime);
    let buf = udp_exchange(gateway, &req, &PORT_MAP_TIMEOUTS)?;
    if buf.len() < 16 || buf[0] != 0 || buf[1] != opcode.wrapping_add(128) {
        return Err(format!("unexpected NAT-PMP map reply {buf:?}"));
    }
    let result = u16::from_be_bytes([buf[2], buf[3]]);
    if result != 0 {
        return Err(format!("NAT-PMP map result {result}"));
    }
    let port = u16::from_be_bytes([buf[10], buf[11]]);
    if port == 0 {
        return Err("NAT-PMP mapped port 0".to_owned());
    }
    Ok(port)
}

pub(crate) fn pcp_map_request(
    client: Ipv4Addr,
    protocol: u8,
    internal: u16,
    external: u16,
    lifetime: u32,
    nonce: &[u8; 12],
) -> [u8; 60] {
    let mut req = [0u8; 60];
    req[0] = 2;
    req[1] = 1;
    req[4..8].copy_from_slice(&lifetime.to_be_bytes());
    req[18] = 0xff;
    req[19] = 0xff;
    req[20..24].copy_from_slice(&client.octets());
    req[24..36].copy_from_slice(nonce);
    req[36] = protocol;
    req[40..42].copy_from_slice(&internal.to_be_bytes());
    req[42..44].copy_from_slice(&external.to_be_bytes());
    req
}

fn pcp_announce(gateway: Ipv4Addr) -> Result<(), String> {
    let mut req = [0u8; 24];
    req[0] = 2;
    let buf = udp_exchange(gateway, &req, &PORT_MAP_TIMEOUTS)?;
    if buf.len() < 24 || buf[0] != 2 || (buf[1] & 0x7f) != 0 || (buf[1] & 0x80) == 0 {
        return Err(format!("unexpected PCP announce reply {buf:?}"));
    }
    let result = u16::from_be_bytes([buf[2], buf[3]]);
    if result != 0 {
        return Err(format!("PCP announce result {result}"));
    }
    Ok(())
}

fn pcp_map(
    gateway: Ipv4Addr,
    client: Ipv4Addr,
    protocol: u8,
    internal: u16,
    external: u16,
    lifetime: u32,
) -> Result<u16, String> {
    let mut nonce = [0u8; 12];
    for chunk in nonce.chunks_mut(4) {
        chunk.copy_from_slice(&hbb_common::time_based_rand().to_le_bytes());
    }
    let req = pcp_map_request(client, protocol, internal, external, lifetime, &nonce);
    let buf = udp_exchange(gateway, &req, &PORT_MAP_TIMEOUTS)?;
    if buf.len() < 44 || buf[0] != 2 || (buf[1] & 0x7f) != 1 || (buf[1] & 0x80) == 0 {
        return Err(format!("unexpected PCP map reply {buf:?}"));
    }
    let result = u16::from_be_bytes([buf[2], buf[3]]);
    if result != 0 {
        return Err(format!("PCP map result {result}"));
    }
    if buf[24..36] != nonce {
        return Err("PCP map nonce mismatch".to_owned());
    }
    let port = u16::from_be_bytes([buf[42], buf[43]]);
    if port == 0 {
        return Err("PCP mapped port 0".to_owned());
    }
    Ok(port)
}

fn igd_search() -> Result<(igd_next::Gateway, Option<Ipv4Addr>), String> {
    let opts = igd_next::SearchOptions {
        timeout: Some(Duration::from_millis(1200)),
        ..Default::default()
    };
    let gw = igd_next::search_gateway(opts).map_err(|e| e.to_string())?;
    let ip = gw.get_external_ip().ok().and_then(|ip| match ip {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
    });
    Ok((gw, ip))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_cone_sequential_and_unknown() {
        assert_eq!(classify_mappings(&[]), (MappingClass::Unknown, 0));
        assert_eq!(classify_mappings(&[42547]), (MappingClass::Unknown, 0));
        assert_eq!(
            classify_mappings(&[2000, 2000, 2000]),
            (MappingClass::Cone, 0)
        );
        assert_eq!(
            classify_mappings(&[100, 102, 104]),
            (MappingClass::Sequential, 2)
        );
        assert_eq!(
            classify_mappings(&[42547, 42549, 42552]),
            (MappingClass::Unknown, 0)
        );
        assert_eq!(classify_mappings(&[10, 8]), (MappingClass::Unknown, 0));
        assert_eq!(classify_mappings(&[10, 50]), (MappingClass::Unknown, 0));
    }

    #[test]
    fn spray_keeps_exact_ports_first_and_bounds_the_window() {
        let cone = spray_ports(4000, 4000, PortHint {
            port: 4000,
            stride: 0,
            allocated_after: 0,
            class: MappingClass::Cone,
        });
        assert_eq!(cone, vec![4000]);

        let unknown = spray_ports(42547, 0, PortHint::plain(42547));
        assert_eq!(unknown[0], 42547);
        assert_eq!(unknown[1], 42548);
        assert!(unknown.len() <= MAX_SPRAY_PORTS);
        assert!(!unknown.contains(&0));
        assert!(unknown.windows(2).all(|w| w[1] > w[0]));

        let sequential = PortHint {
            port: 100,
            stride: 2,
            allocated_after: 2,
            class: MappingClass::Sequential,
        };
        let ports = spray_ports(100, 90, sequential);
        assert_eq!(&ports[..2], &[90, 100]);
        // Two samples after 100, stride 2 → the next mapping is 100+6.
        assert!(ports.contains(&106), "{ports:?}");
        assert!(ports.len() <= MAX_SPRAY_PORTS);
    }

    #[test]
    fn spray_does_not_wrap_past_65535() {
        let ports = spray_ports(65530, 0, PortHint::plain(65530));
        assert!(ports.iter().all(|p| *p >= 65530));
        assert!(!ports.contains(&0));
        assert!(!ports.contains(&1));
    }

    #[test]
    fn egress_targets_use_the_preserved_port() {
        let targets = egress_targets(
            "202.86.180.130, 182.93.37.138, 10.0.0.4, not-an-ip",
            59419,
        );
        assert_eq!(
            targets,
            vec![
                "202.86.180.130:59419".parse().unwrap(),
                "182.93.37.138:59419".parse().unwrap(),
            ]
        );
        assert!(egress_targets("202.86.180.130", 0).is_empty());
    }

    fn pack_roundtrip_and_low_16_is_the_port() {
        let hint = PortHint {
            port: 42547,
            stride: 3,
            allocated_after: 2,
            class: MappingClass::Sequential,
        };
        let packed = pack_port_hint(hint);
        assert!(packed > 0);
        assert_eq!(packed as u16, 42547);
        assert_eq!(unpack_port_hint(packed), hint);
        assert_eq!(unpack_port_hint(42547), PortHint::plain(42547));
        assert_eq!(unpack_port_hint(0), PortHint::plain(0));
    }

    #[test]
    fn path_name_distinguishes_upnp_prediction_and_plain_punch() {
        assert_eq!(path_name(90, 100, 90), "UPnP");
        assert_eq!(path_name(106, 100, 0), "predicted");
        assert_eq!(path_name(100, 100, 0), "UDP");
        assert_eq!(path_name(100, 100, 100), "UPnP");
    }

    #[test]
    fn symmetric_plan_does_not_spray_extra_destinations() {
        let peer = SocketAddr::from(([1, 2, 3, 4], 42547));
        let hint = PortHint {
            port: 42547,
            stride: 2,
            allocated_after: 2,
            class: MappingClass::Sequential,
        };
        let plan = PunchPlan::v4(peer, 0, hint, false);
        assert!(plan.predicted.is_empty());
        assert_eq!(plan.exact.len(), 1);
        assert_eq!(plan.exact[0].port(), 42547);
    }

    #[test]
    fn cone_plan_sprays_the_peer_prediction() {
        let peer = SocketAddr::from(([112, 96, 64, 15], 42547));
        let hint = PortHint {
            port: 42547,
            stride: 2,
            allocated_after: 2,
            class: MappingClass::Sequential,
        };
        let plan = PunchPlan::v4(peer, 0, hint, true);
        assert_eq!(plan.exact[0].port(), 42547);
        assert!(plan.predicted.iter().any(|a| a.port() == 42553));
        assert!(plan.exact.len() + plan.predicted.len() <= MAX_SPRAY_PORTS);
    }

    #[test]
    fn natpmp_and_pcp_requests_match_the_rfcs() {
        let req = natpmp_map_request(1, 5000, 5000, 7200);
        assert_eq!(req[0], 0);
        assert_eq!(req[1], 1);
        assert_eq!(u16::from_be_bytes([req[4], req[5]]), 5000);
        assert_eq!(u16::from_be_bytes([req[6], req[7]]), 5000);
        assert_eq!(u32::from_be_bytes(req[8..12].try_into().unwrap()), 7200);

        let nonce = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let req = pcp_map_request(Ipv4Addr::new(192, 168, 0, 195), 17, 5000, 5000, 7200, &nonce);
        assert_eq!(req.len(), 60);
        assert_eq!(req[0], 2);
        assert_eq!(req[1], 1);
        assert_eq!(&req[18..20], &[0xff, 0xff]);
        assert_eq!(&req[20..24], &[192, 168, 0, 195]);
        assert_eq!(&req[24..36], &nonce);
        assert_eq!(req[36], 17);
        assert_eq!(u16::from_be_bytes([req[40], req[41]]), 5000);
        assert_eq!(u16::from_be_bytes([req[42], req[43]]), 5000);
    }

    #[test]
    fn lan_blob_roundtrip_and_private_addresses_are_lan() {
        let info = DirectInfo {
            lan: vec![SocketAddr::from(([192, 168, 0, 5], 40000))],
            egress: vec![SocketAddr::from(([182, 93, 37, 138], 42547))],
            hard: true,
        };
        let back = decode_direct(&encode_direct(&info));
        assert_eq!(back, info);
        assert!(decode_direct("").targets().is_empty());
        assert!(is_lan_ip(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))));
        assert!(!is_lan_ip(IpAddr::V4(Ipv4Addr::new(182, 93, 37, 138))));
        let plan = PunchPlan::v4(SocketAddr::from(([1, 2, 3, 4], 9)), 0, PortHint::plain(9), false)
            .with_peer_targets(info.targets());
        assert_eq!(plan.lan, info.lan);
        assert!(plan.exact.iter().any(|addr| addr.ip().to_string() == "182.93.37.138"));
    }

    #[test]
    fn routing_table_gateway_reads_macos_and_windows() {
        let macos = "destination: default\ngateway: 192.168.0.1\ninterface: en0\n";
        assert_eq!(
            routing_table_gateway(macos),
            Some(Ipv4Addr::new(192, 168, 0, 1))
        );
        let windows = "Network Destination        Netmask          Gateway\n          0.0.0.0          0.0.0.0     10.1.1.1\n";
        assert_eq!(
            routing_table_gateway(windows),
            Some(Ipv4Addr::new(10, 1, 1, 1))
        );
        assert_eq!(routing_table_gateway("gateway: 0.0.0.0\n"), None);
    }
}
