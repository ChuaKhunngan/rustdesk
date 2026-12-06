# Direct connections before relay

This branch makes a session try a direct path first and use the hbbr relay only when those paths miss. It does not change video, FEC, or scheduling. The work is NAT traversal: IPv6, a router port mapping, and a bounded guess at a symmetric NAT's next port.

The failure this is aimed at: a phone hotspot in front of a symmetric, port-incrementing NAT (consecutive UDP NAT tests landed on 42547, then 42549, then 42552) talking to a Windows PC behind a home router. Both sides punched the port hbbs had observed, which is the mapping toward hbbs, not toward the peer. Nineteen probes went out, none came back, and the relay did not start until the TCP punch's long timeout (~20s) also expired. A second relay attempt then failed with `Failed to receive public key` because the TCP-only fallback had opened its own relay and was cancelled when the first one won.

## What each side does

Search the log for `p2p:`. The line that says `path won:` or `won` is the one that carried the session.

| Log line | What happened |
| --- | --- |
| `p2p: won IPv6 UDP` / `p2p: won IPv6 TCP` | Both peers had a global IPv6 address and it connected. This is tried in parallel with IPv4, not after it. |
| `p2p: won UPnP` / `p2p: nat-pmp mapped` / `p2p: pcp mapped` / `p2p: upnp mapped` | The controlled side's router published a public UDP port (and, when it accepted it, TCP on the same port). The other side connected to that port. |
| `p2p: won predicted from …` | The working source port was not the one hbbs observed. The cone side's spray hit the symmetric side's real mapping. |
| `p2p: won LAN` | A private or unique-local address connected. Tried for 400ms before the public punch. |
| `p2p: won UDP` | Ordinary UDP punch: the observed port was the right one (cone or restricted-cone NAT). |
| `p2p: rendezvous ports reachable=[…]` | Every probed port that returned a real hbbs reply, tagged `/udp` or `/tcp`. UDP wins when both answered. |
| `p2p: rendezvous port <p> selected` | The ID server had no port. `<p>` is the first UDP answer, else the first TCP answer, from `21116`, `31116`, `3478`, `8443`, `443`. |
| `p2p: relay negotiated <host:port>` | hbbs chose a relay both peers can open (`21117` or `31117` today). The client dials that address and does not rewrite it. |
| `p2p: egress set=[…]` | NAT tests from the punch socket, across the rendezvous ports, saw these public IPs. |
| `p2p: peer egress set=[…]` | hbbs has seen the other peer on these public IPs. The punch aims at each of them on the preserved UDP port. |
| `p2p: punch candidate won <ip:port>` | A probe to that address was the one that came back. KCP and the input channel use the socket that received it. |
| `p2p: egress IP varies` | NAT tests saw more than one public IP. This side does not spray extra public ports. |
| `p2p: input priority channel active` | Mouse, keyboard, and touch are sent ahead of video. A second KCP channel is used when both peers support it. |
| `p2p: won TCP` / `p2p: won UPnP TCP` | TCP connected, either the usual simultaneous-open punch or a connect to the mapped port. |
| `p2p: path won: relay` | Direct attempts missed. Relay was started 1.5s into the direct attempt so the handshake overlaps the end of the punch instead of starting after a 20s TCP timeout. |
| `p2p: direct attempts failed` | Every direct leg failed. The next line says whether relay then ran. |
| `p2p: no UPnP/NAT-PMP/PCP gateway` | No mapper answered. Expected on a carrier CGNAT. The punch continues without a mapping. |
| `p2p: no global IPv6 address` | This machine has no global IPv6. The v4 punch is unchanged. |
| `UDP punch is timed out, N probes sent across M ports` | The spray ran and nothing came back. `M` is the number of destination ports, capped at 16. |

`direct_failures updated` and `used to establish … connection` are the older lines; the `p2p:` lines are the ones that name the winner.

## IPv6

Carrier hotspots usually have a global IPv6 address. The client already knew how to bind one and put it in `socket_addr_v6`, but two things dropped it on the floor:

- With a self-hosted rendezvous server, an empty `enable-ipv6-punch` setting was treated as off. It is now on unless you set the option to `N`. UDP punch and WebRTC are unchanged.
- Stock hbbs does not copy `socket_addr_v6` from the punch request onto the message the other peer sees. The patch in `server/hbbs-p2p-forward/` does. Until that hbbs is deployed, IPv6 is gathered and logged on each side and then thrown away by the server.

Both sides listen for IPv6 UDP and for IPv6 TCP on the same address, and each also tries a TCP connect to the peer's IPv6 address. The first of those to finish is the one kept. A failed IPv6 probe does not delay IPv4; they run together. If a probe finds no address, the next connection tries again after 5 seconds instead of waiting a minute.

## Router port mapping

On the controlled side (and, best-effort, on the controller) the punch socket's local UDP port is mapped on the default gateway:

1. NAT-PMP (UDP/5351, RFC 6886), then
2. PCP MAP (the same port, RFC 6887), then
3. UPnP IGD via the `igd-next` 0.15 crate (`add_port`, or `add_any_port` if the router will not keep the requested external port).

UPnP is the crate. NAT-PMP and PCP are short, fixed packet formats; there is no maintained NAT-PMP crate that builds on the 1.75 toolchain without pulling a C library and a newer `netdev`. Discovery runs in the background from process start. If nothing answers, the failure is one log line and the punch goes on. A lease is two hours. When the router also accepts a TCP mapping on that external port, a TCP listener is bound on the same local port and the controller's existing TCP connect to the observed UDP port can land on it.

The external port is sent as `PunchHoleSent.upnp_port` / `PunchHoleRequest.upnp_port`. hbbs has to copy that field (see the server patch). Many home routers also use the mapping as the outbound source port, so hbbs then observes it as the UDP source and the controller punches it even before the patch is deployed. The patch covers routers that only forward inbound.

## Symmetric NAT

The NAT-test socket and the punch socket are already the same socket. Under a symmetric NAT the mapping toward hbbs and the mapping toward the peer are different ports, usually a small step up (the hotspot above stepped by 2, then by 3).

A new socket gets a new external port on a cone NAT and on a symmetric NAT, so extra NAT-test sockets cannot tell them apart, and opening them would only use up the ports the punch still needs. Each side therefore aims at the port hbbs observed (and at the UPnP port, when there is one) for the first 350ms. If nothing comes back, it also probes the next 12 ports, 16 destinations at most. A cone or restricted-cone peer answers on the observed port inside that first window, so the spray is only the miss path. The low 16 bits of `udp_port` are still that observed port. The high bits can carry a stride and a sample count when a measurement has them, and an old peer that truncates with `as u16` keeps punching the same port it always did. Spraying a destination list is skipped only when this side already knows a new destination would change its own external port; that guess is not made from other sockets, because those get a new port on a cone NAT too.

The controlled side no longer treats "TCP NAT test said symmetric" as a reason to skip UDP and open the relay immediately. That test talks to hbbs on two TCP ports and says nothing about the UDP mapping toward the peer.

## Relay, and the duplicate public-key error

Direct attempts are capped at 4 seconds (3 seconds minimum when a UDP socket is in the race; the UDP punch itself already stops at 3 seconds). At 1.5 seconds, if nothing direct has won, one relay is started so its handshake overlaps the rest of the punch. A direct win before that 1.5 seconds drops the relay future while it is still asleep, so no `RequestRelay` is sent.

The second connection attempt exists only to carry a TCP punch. It used to call the same relay fallback, so both attempts opened a relay, `select_ok` kept one, and the controlled side of the abandoned relay logged `Failed to receive public key` (the peer reset before sending a key). That attempt no longer requests a relay. One failed direct path produces one relay.

If a direct path wins after the relay request has already been sent, the in-flight relay is dropped and the controlled side can still log `Failed to receive public key` once. That is the abandoned relay, not a broken session. The log line `p2p: direct path won; abandoning in-flight relay` is the pair to it.

## How to test

Use two machines on this branch, and hbbs rebuilt with `server/hbbs-p2p-forward/`. hbbr can stay as it is.

1. **Phone hotspot vs home router.** Put the controlling Mac on the carrier hotspot and the controlled Windows PC on the home LAN. Connect. On the PC you want either `p2p: nat-pmp mapped` / `pcp mapped` / `upnp mapped` or, if the router has no mapper, `p2p: spraying UDP toward …`. On the Mac, `p2p: path won:` should name `UPnP`, `predicted`, `IPv6`, or `UDP` within a few seconds. If every direct line fails, `p2p: path won: relay` should follow at roughly 2–5 seconds, not ~20.
2. **IPv6.** On the hotspot, `curl -6 -m 5 https://ifconfig.co` (or the system's network panel) should show a global address. The Mac log should contain `p2p: trying IPv6 UDP to [2…]` before any relay line. If hbbs is not yet patched, that line is absent on the peer even when this side found an address: the server dropped `socket_addr_v6`.
3. **Same public IPv4.** Two machines behind one router still get `FetchLocalAddr` and use the LAN. That is unchanged, and it does not exercise UDP. To exercise UDP, the two public IPv4 addresses have to differ.
4. **Mapper absent.** A phone as the controlled side will log `p2p: no UPnP/NAT-PMP/PCP gateway` and still punch. That is success for the "fail silently" requirement, not a bug.
5. **Old peer.** A build that does not know the high bits of `udp_port` still punches the low 16 bits. You lose the spray, not the connection attempt.

Set `enable-ipv6-punch` to `N` to turn IPv6 off again. Leave it empty to keep the new default.

## Server

Deploy the patch described in `server/hbbs-p2p-forward/README.md`. It is optional for the spray (that only needs the `udp_port` field this deployment already forwards) and required for IPv6 and for the UPnP port when the router's outbound source port is not the mapped port.

## Same office, different public IPs

hbbs only sends `FetchLocalAddr` when both peers show the same public IP. A firewall that load-balances each flow onto a different egress address makes that check fail, and the port hbbs observed belongs to the flow toward hbbs, not toward the peer.

Each side now puts its LAN sockets (private IPv4 and unique-local IPv6, plus the local UDP port) and, once two NAT tests disagree, a short list of recent egress addresses into an extra protobuf field (`20`) on `PunchHoleRequest` / `PunchHole` / `PunchHoleSent` / `PunchHoleResponse`. Old clients ignore the field. hbbs built before `0003-forward-direct-candidates.patch` drops it; the punch then behaves as before. With that patch deployed, the punch tries the LAN addresses for 400ms before the public targets, in the same 3 second budget, and the relay still starts at 1.5s. A LAN win logs `p2p: won LAN`. On macOS, `default_net` often reports no gateway; the routing table (`route -n get default`) and the address used to reach the internet are used instead. The local address hbbs returns (`is_local: true`) is also tried as a LAN target. If that and the relay response are silent, the client connects to hbbr with the uuid it already sent instead of waiting out the full rendezvous timeout. Replies to a TCP punch or relay request stay on that TCP connection. `p2p: no TCP sink for …, not sending UDP` means hbbs refused to aim a UDP packet at a TCP source port. Unreachable LAN addresses time out inside that punch; they do not add a separate wait.

If the NAT tests report more than one public IP, the log says `p2p: egress IP varies` and this side stops spraying extra public ports (each new destination would only mint another mapping). It still sends to every public IP hbbs recorded for the peer, on the UDP port that NAT kept.

## Office multi-egress

The office NAT keeps the source port and picks a different public IP per flow, from a small set. hbbs remembers each public IP it sees for a peer (registration, NAT test, punch) for ten minutes and puts the list in protobuf field 22 of `PunchHole` and `PunchHoleResponse`. Old clients ignore the field. Both sides then punch every IP in that list at the preserved UDP port, for up to six seconds when the list has more than one address, from the main punch socket and two extra local sockets. The first reply wins. `p2p: punch candidate won` names it, and KCP plus the input channel run on the socket that received it.

## Rendezvous port groups

If the ID server is set without a port, the client probes `21116`, `31116`, `3478`, `8443`, and `443` together. A port counts only when UDP or TCP returns a parsed hbbs reply. The first UDP answer wins; TCP is the fallback. The same probe checks TCP `31117` and `21117` and reports the open ones on registration (protobuf field 23). hbbs picks a relay in the intersection and prefers `-r` when both sides listed it. An old client that sends no list is treated as able to reach the relay next to the port it registered on (`31116` means `31117`) and `-r`. An ID server that already contains a port is still used as typed; the probe still runs so the reachable set is known. The choice is cached for the current default gateway and dropped if registration then fails. Set `rendezvous-port-candidates` to override the rendezvous list.

A relay hbbs returns is dialed as given. The log line is `p2p: relay negotiated <host:port>`.

hbbr stays the official binary. `21117` is its listen port and `31117` is the existing redirect. Do not redirect `443`, `3478`, or `8443` onto hbbr: hbbs is bound to those. No further redirect is required while both networks can open `31117`.

## Input ahead of video

Direct UDP sessions open a second KCP conversation for mouse, keyboard, and touch when both builds were compiled with `direct-input-lane` (this branch's desktop workflow does). The controlled side sends `direct_input_key` in the login response; a peer that omits it keeps input on the main stream. Either way the controller drains queued mouse moves down to the latest one and never drops a click or a key, and the controlled side gives a video frame 25ms to enter the socket buffer and then drops that frame so reading input is not stuck behind it. The log line `p2p: input priority channel active` means this scheduling is on.

## Not verified here

This tree was checked with `cargo test` of the port-prediction unit tests and a loopback punch against the existing probe format, on Linux. It was not run against a carrier NAT, a home-router UPnP/NAT-PMP/PCP implementation, or a real IPv6 path. Windows and macOS were not compiled. The PCP and NAT-PMP byte layouts are tested; a live gateway was not.
