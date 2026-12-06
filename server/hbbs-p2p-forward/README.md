# hbbs: forward direct-path candidates

`0001-forward-p2p-candidates.patch` is against **rustdesk-server master `691a45e851f68fd7144d5936990a7f7eab9278b4`** (`src/rendezvous_server.rs` only). hbbr does not change.

The patch makes hbbs:

1. Answer `TestNatRequest` on UDP 21116 with the source port it actually sees (same response TCP already sends).
2. Accept `PunchHoleSent` on that UDP socket, and set `PunchHoleResponse.is_udp` so the controller punches the observed UDP port instead of the TCP one.
3. Copy these fields through instead of dropping them:
   - `PunchHoleRequest` → `PunchHole`: `udp_port`, `force_relay`, `upnp_port`, `socket_addr_v6`
   - `PunchHoleRequest` → `FetchLocalAddr`: `socket_addr_v6`
   - `PunchHoleSent` → `PunchHoleResponse`: `upnp_port`, `socket_addr_v6`, and `is_udp` when the sent message arrived on UDP
   - `LocalAddr` → `PunchHoleResponse`: `socket_addr_v6`

`RelayResponse` is already forwarded as a whole struct, so `upnp_port` and `socket_addr_v6` on that message need no extra copy.

No new protobuf fields. `udp_port`'s low 16 bits are still the mapped port; this client also stores an allocation hint in the high bits. An old peer truncates with `as u16` and keeps working. `upnp_port` is a real UDP port (0 if the router has no mapping).

## Deploy

The running hbbs on this network is rustdesk-server master plus the UDP NAT-test / `udp_port` / `force_relay` / `is_udp` behavior. If `git apply` stops on a hunk you already have, do not force it. Put the missing fields into the struct literals by hand:

```rust
msg_out.set_punch_hole(PunchHole {
    socket_addr,
    nat_type: ph.nat_type,
    relay_server,
    udp_port: ph.udp_port,
    force_relay: ph.force_relay,
    upnp_port: ph.upnp_port,
    socket_addr_v6: ph.socket_addr_v6,
    ..Default::default()
});
```

```rust
let mut p = PunchHoleResponse {
    socket_addr: AddrMangle::encode(addr).into(),
    pk: self.get_pk(&phs.version, phs.id).await,
    relay_server: phs.relay_server.clone(),
    is_udp,
    upnp_port: phs.upnp_port,
    socket_addr_v6: phs.socket_addr_v6,
    ..Default::default()
};
```

`handle_hole_sent` takes the new `is_udp: bool`. The UDP arm passes `true`, the TCP arm passes `false`.

From a clean master, apply both patches in order:

```bash
git clone https://github.com/rustdesk/rustdesk-server.git
cd rustdesk-server
git checkout 691a45e851f68fd7144d5936990a7f7eab9278b4
git apply --check /path/to/0001-forward-p2p-candidates.patch
git apply /path/to/0001-forward-p2p-candidates.patch
git apply --check /path/to/0002-tcp-ws-register.patch
git apply /path/to/0002-tcp-ws-register.patch
git apply --check /path/to/0003-forward-direct-candidates.patch
git apply /path/to/0003-forward-direct-candidates.patch
git apply --check /path/to/0004-tcp-sink-for-replies.patch
git apply /path/to/0004-tcp-sink-for-replies.patch
git apply --check /path/to/0005-advertise-configured-relay.patch
git apply /path/to/0005-advertise-configured-relay.patch
git apply --check /path/to/0006-extra-rendezvous-ports.patch
git apply /path/to/0006-extra-rendezvous-ports.patch
git apply --check /path/to/0007-negotiate-relay-and-egress.patch
git apply /path/to/0007-negotiate-relay-and-egress.patch
cargo build --release --bin hbbs
```

## TCP and WebSocket registration

`0002-tcp-ws-register.patch` applies on top of the patch above. It does not change UDP registration.

Clients that cannot use UDP (`Use WebSocket`, or UDP disabled) connect to TCP 21116 or WebSocket 21118 and send `RegisterPk` on that socket. The stock server answers `NOT_SUPPORT` and closes. This patch:

- answers `RegisterPeer` and `RegisterPk` on that connection and leaves it open
- keeps the write half keyed by the peer address, and refreshes `last_reg_time` while the socket stays up
- sends `PunchHole`, `FetchLocalAddr`, `RequestRelay`, and the other datagrams that would have gone to that address out the TCP/WebSocket socket instead
- drops the peer offline when the socket closes

An empty frame every 20 seconds is the heartbeat. The `RegisterPk` OK sets `keep_alive` to 60 seconds, which this client turns into a 90 second receive timeout. UDP peers are still reached only by UDP.

`0003-forward-direct-candidates.patch` copies protobuf field 20 from `PunchHoleRequest` onto `PunchHole` and from `PunchHoleSent` onto `PunchHoleResponse`, and puts the source IP in field 21 of `TestNatResponse`. Those numbers are not in the stock schema. Old clients ignore them. Without this patch a new client still punches; the LAN list and the egress IP are simply dropped.

`0004-tcp-sink-for-replies.patch` keeps the write half of every TCP/WS connection until that connection closes and sends punch and relay replies on it. A missing sink is logged as `p2p: no TCP sink for …, not sending UDP`. Those replies are not written to the UDP socket, whose source port is 21116 and is blocked on the way back to a client that dialed 31116.

`0005-advertise-configured-relay.patch` rewrites `relay_server` on forwarded `PunchHole`, `RequestRelay`, `RelayResponse`, and `PunchHoleResponse` to the `-r` address when the value is empty or names the same host. A client that registered on 21116 and derived relay 21117 is told to use `-r` (for example `82.108.73.185:31117`). A relay on a different host is left as sent. The LAN `local_ip` rewrite still applies when the peer is on the server LAN.

`0007-negotiate-relay-and-egress.patch` records each peer's recent public IPs and the relay ports it reported. Forwarded punch and relay messages use a relay in the intersection of the two reports, preferring `-r`. A peer that reports nothing is assumed to reach the relay next to its rendezvous port (`31116` → `31117`) and `-r`. Field 22 on `PunchHole` and `PunchHoleResponse` is the IP list. Old clients ignore it.

`0006-extra-rendezvous-ports.patch` listens for the same rendezvous protocol on extra ports. `-p` stays the primary port (21116, plus 21115 and 21118). `--extra-ports 31116,443,3478,8443` adds UDP and TCP on each of those, and TCP on port-1 (31115, 442, 3477, 8442) for the NAT test and online query. A peer registered on an extra UDP port is answered from that port. With no `--extra-ports`, hbbs behaves as before. hbbr is unchanged: keep the 31117 → 21117 redirect, and do not redirect a port hbbs itself binds. Remove the rendezvous redirects (31115 and 31116) only after this binary is running with `--extra-ports`, or those packets still land on 21116 and the extra sockets stay idle.

Replace only the hbbs binary. Keep the unit, keys, database, and arguments. Confirm UDP 21116 is open, then restart hbbs. hbbr stays as it is.

Without this build, IPv6 addresses and UPnP ports in the punch messages are dropped, and a symmetric peer can only be reached by the fixed spray around the NAT-test port. With it, both sides see each other's IPv6 address and mapped port on the first punch.

## What you should see

Controller log, after the server is updated:

- `p2p: trying IPv6 UDP to [2001:…]`
- `p2p: UDP punch to … upnp=<port>` with `upnp` greater than 0 when the controlled router mapped a port

If `upnp` stays 0 and there is no IPv6 line, the server is still dropping those fields, or that side has no mapping and no global IPv6.
