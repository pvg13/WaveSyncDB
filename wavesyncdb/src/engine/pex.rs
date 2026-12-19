//! Peer exchange (M2 "relay optional", Phase 2 item 6).
//!
//! A group member asks the other members it is connected to for the
//! addresses of the members THEY are connected to, so one surviving path into
//! the group (a LAN neighbour, a cached address, any relay) rebuilds the whole
//! mesh without the relay's introductions.
//!
//! When:
//! * once per (group, peer) when the peer first passes that group's checks on
//!   its current connection (a verified sync request or push, or a verified
//!   PEX request), and
//! * on a jittered ~60 s tick to every connected member.
//!
//! Security (see the protocol module for the wire format):
//! * Requests and responses carry the group topic and a MAC with the group
//!   key; the MAC'd bytes name the requester, so neither can be replayed on
//!   another connection. A topic we do not hold is silently ignored (the
//!   peer may belong to another group of ours); a MAC failure for a topic we
//!   hold rejects the peer for that group (time-boxed backoff).
//! * Scoping: an answer for group G lists only peers that passed G's checks
//!   on their current connection. A member of group A is never revealed to
//!   a peer asking about group B.
//! * Received addresses are untrusted hints: bounded (16 peers × 8
//!   addresses), validated like identify addresses, cached with the `pex`
//!   kind (ranked below addresses learned first-hand), and dialed only
//!   through Noise (which authenticates the peer id) — nothing syncs before
//!   the group check passes on the new connection.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;

use libp2p::request_response;
use libp2p::{Multiaddr, PeerId};

use super::EngineRunner;
use super::pex_protocol::{
    MAX_PEX_ADDRS_PER_PEER, MAX_PEX_PEERS, PexPeer, PexRequest, PexResponse,
};

/// How often the engine looks at PEX timers.
pub(crate) const PEX_TICK: std::time::Duration = std::time::Duration::from_secs(5);

/// Base period of the full refresh (every connected member asked again);
/// each round adds up to 20 % jitter.
const PEX_REFRESH: std::time::Duration = std::time::Duration::from_secs(60);

/// Follow-up asks after a peer's first one. Members that joined the
/// responder just after us are learned within seconds instead of at the
/// next refresh, which is what lets two members behind filtering NATs dial
/// each other at about the same time (each one's outbound dial opens its own
/// NAT for the other's).
const PEX_FOLLOWUPS: [std::time::Duration; 2] = [
    std::time::Duration::from_secs(10),
    std::time::Duration::from_secs(30),
];

/// Minimum spacing between two answers to the same (peer, group).
const PEX_SERVE_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Most requests one refresh tick sends per group.
const PEX_REQUESTS_PER_TICK: usize = 8;

/// Most addresses remembered per connected peer for answering.
const MAX_KNOWN_ADDRS: usize = 12;

/// Engine-side PEX bookkeeping. Everything here is about peers on their
/// CURRENT connection and is dropped on full disconnect.
#[derive(Default)]
pub(crate) struct PexState {
    /// Per effective topic: peers that passed that group's checks on their
    /// current connection. The only peers an answer for that group may list.
    pub(crate) members: HashMap<String, HashSet<PeerId>>,
    /// Addresses we could hand out for each connected peer: its identify
    /// listen addresses (already filtered to cacheable ones) and the
    /// endpoint of our connection to it.
    known_addrs: HashMap<PeerId, Vec<Multiaddr>>,
    /// Peers we reach over loopback (they run on this host): loopback
    /// addresses they hand us are meaningful.
    loopback_peers: HashSet<PeerId>,
    /// In-flight requests: who we asked, about which group.
    outbound: HashMap<request_response::OutboundRequestId, (PeerId, String)>,
    /// Last answer per (peer, group), for the serve rate limit.
    last_served: HashMap<(PeerId, String), tokio::time::Instant>,
    /// Scheduled follow-up asks (see [`PEX_FOLLOWUPS`]).
    followups: Vec<(tokio::time::Instant, PeerId, String)>,
    /// When the next full refresh is due (`None` until the first tick).
    next_refresh: Option<tokio::time::Instant>,
    /// Direct (non-circuit) endpoint of our connection to each peer.
    direct_endpoints: HashMap<PeerId, Multiaddr>,
    /// Connected members that told us they run a member relay (item 7).
    pub(crate) member_relays: HashSet<PeerId>,
    /// Our circuit listeners through member relays (item 7).
    pub(crate) member_relay_listeners: HashMap<PeerId, libp2p::core::transport::ListenerId>,
}

fn jittered_refresh() -> std::time::Duration {
    PEX_REFRESH + std::time::Duration::from_millis(rand::random::<u64>() % 12_000)
}

impl PexState {
    pub(crate) fn direct_endpoint(&self, peer: &PeerId) -> Option<Multiaddr> {
        self.direct_endpoints.get(peer).cloned()
    }

    fn remember_addr(&mut self, peer: PeerId, addr: Multiaddr) {
        let v = self.known_addrs.entry(peer).or_default();
        if !v.contains(&addr) {
            v.push(addr);
            if v.len() > MAX_KNOWN_ADDRS {
                v.remove(0);
            }
        }
    }
}

/// Strip a trailing `/p2p/<id>`; `None` if it names a peer other than `pid`.
fn normalize_addr(mut addr: Multiaddr, pid: &PeerId) -> Option<Multiaddr> {
    if let Some(libp2p::multiaddr::Protocol::P2p(last)) = addr.iter().last() {
        if &last != pid {
            return None;
        }
        addr.pop();
    }
    Some(addr)
}

/// Validate one received peer entry: parse, bound, and keep only addresses
/// worth dialing. `None` when nothing usable is left.
pub(crate) fn validate_pex_peer(
    p: &PexPeer,
    allow_loopback: bool,
    tcp_enabled: bool,
) -> Option<(PeerId, Vec<Multiaddr>)> {
    let pid: PeerId = p.peer_id.parse().ok()?;
    let mut out: Vec<Multiaddr> = Vec::new();
    for s in p.addrs.iter().take(MAX_PEX_ADDRS_PER_PEER) {
        let Ok(a) = s.parse::<Multiaddr>() else {
            continue;
        };
        let Some(a) = normalize_addr(a, &pid) else {
            continue;
        };
        // A circuit must not loop back through the peer itself.
        if crate::peer_addrs::circuit_relay_peer(&a) == Some(pid) {
            continue;
        }
        if crate::peer_addrs::is_cacheable_addr(&a, allow_loopback)
            && super::uses_native_transport(&a, tcp_enabled)
            && !out.contains(&a)
        {
            out.push(a);
        }
    }
    (!out.is_empty()).then_some((pid, out))
}

impl EngineRunner {
    /// Remember the identify-reported (already filtered) listen addresses of
    /// a connected peer, for answering PEX requests about it.
    pub(super) fn pex_note_identify(&mut self, peer: PeerId, addrs: &[Multiaddr]) {
        for a in addrs {
            self.pex.remember_addr(peer, a.clone());
        }
    }

    /// Remember the endpoint of a new connection to `peer`. For an inbound
    /// connection this is the peer's address as seen from here (with QUIC
    /// port reuse usually its listening socket through its NAT), which is
    /// what lets a third member reach a peer whose own listen addresses are
    /// all private.
    pub(super) fn pex_note_endpoint(
        &mut self,
        peer: PeerId,
        entry: Option<&(Multiaddr, crate::peer_addrs::AddrKind, bool)>,
    ) {
        let Some((addr, _, _)) = entry else {
            return;
        };
        if crate::peer_addrs::addr_scope(addr) == Some(crate::peer_addrs::AddrScope::Loopback) {
            self.pex.loopback_peers.insert(peer);
        }
        self.pex.remember_addr(peer, addr.clone());
        if !crate::peer_addrs::is_circuit_addr(addr) {
            self.pex.direct_endpoints.insert(peer, addr.clone());
            // A member relay we only reached through a circuit so far can
            // now carry our reservation.
            self.member_relay_try_listen(peer);
        }
    }

    /// Drop everything PEX knows about `peer` (full disconnect).
    pub(super) fn pex_forget(&mut self, peer: &PeerId) {
        self.pex.known_addrs.remove(peer);
        self.pex.loopback_peers.remove(peer);
        for set in self.pex.members.values_mut() {
            set.remove(peer);
        }
        self.pex.last_served.retain(|(p, _), _| p != peer);
        self.pex.direct_endpoints.remove(peer);
        self.member_relay_forget(peer);
    }

    /// `peer` passed the checks of group `topic` on its current connection.
    /// The first time per connection, ask it for the group's other members.
    pub(super) fn pex_note_member(&mut self, topic: &str, peer: PeerId) {
        if peer == self.local_peer_id || self.infrastructure_peers.contains(&peer) {
            return;
        }
        if self
            .groups
            .get(topic)
            .is_some_and(|g| g.group_key.is_some())
        {
            self.member_relay_allow(peer);
        }
        let newly = self
            .pex
            .members
            .entry(topic.to_string())
            .or_default()
            .insert(peer);
        if newly {
            self.send_pex_request(peer, topic);
            let now = tokio::time::Instant::now();
            for d in PEX_FOLLOWUPS {
                self.pex.followups.push((now + d, peer, topic.to_string()));
            }
        }
    }

    fn send_pex_request(&mut self, peer: PeerId, topic: &str) {
        let Some(g) = self.groups.get(topic) else {
            return;
        };
        let mut req = PexRequest {
            topic: topic.to_string(),
            requester: self.local_peer_id.to_string(),
            hmac: None,
        };
        if let Some(gk) = &g.group_key {
            let Ok(bytes) = serde_json::to_vec(&req) else {
                return;
            };
            req.hmac = Some(gk.mac(&bytes));
        }
        let id = self.swarm.behaviour_mut().pex.send_request(&peer, req);
        self.pex.outbound.insert(id, (peer, topic.to_string()));
    }

    /// Runs every [`PEX_TICK`]: due follow-up asks, and the periodic full
    /// refresh (every connected member asked again, bounded per group), so
    /// addresses that changed and members that joined later propagate
    /// without the relay.
    pub(super) fn pex_tick(&mut self) {
        let now = tokio::time::Instant::now();
        let mut asks: Vec<(PeerId, String)> = Vec::new();
        let members = &self.pex.members;
        self.pex.followups.retain(|(due, peer, topic)| {
            if *due > now {
                return true;
            }
            // Only while the peer is still a member on this connection.
            if members.get(topic).is_some_and(|m| m.contains(peer)) {
                asks.push((*peer, topic.clone()));
            }
            false
        });
        let refresh_due = match self.pex.next_refresh {
            None => {
                self.pex.next_refresh = Some(now + jittered_refresh());
                false
            }
            Some(t) => t <= now,
        };
        if refresh_due {
            self.pex.next_refresh = Some(now + jittered_refresh());
        }
        for (topic, members) in self.pex.members.iter().filter(|_| refresh_due) {
            asks.extend(
                members
                    .iter()
                    .filter(|p| self.swarm.is_connected(p))
                    .take(PEX_REQUESTS_PER_TICK)
                    .map(|p| (*p, topic.clone())),
            );
        }
        for (peer, topic) in asks {
            self.send_pex_request(peer, &topic);
        }
        // Keep the serve rate-limit map from growing.
        self.pex
            .last_served
            .retain(|_, t| now.duration_since(*t) < PEX_SERVE_MIN_INTERVAL);
    }

    pub(super) fn handle_pex_event(
        &mut self,
        event: request_response::Event<PexRequest, PexResponse>,
    ) {
        match event {
            request_response::Event::Message {
                peer,
                message:
                    request_response::Message::Request {
                        request, channel, ..
                    },
                ..
            } => self.handle_pex_request(peer, request, channel),
            request_response::Event::Message {
                peer,
                message:
                    request_response::Message::Response {
                        request_id,
                        response,
                    },
                ..
            } => self.handle_pex_response(peer, request_id, response),
            request_response::Event::OutboundFailure {
                request_id, error, ..
            } => {
                // Includes `UnsupportedProtocols` from peers that predate PEX.
                if let Some((peer, _)) = self.pex.outbound.remove(&request_id) {
                    tracing::debug!("PEX request to {peer} failed: {error}");
                }
            }
            _ => {}
        }
    }

    fn handle_pex_request(
        &mut self,
        peer: PeerId,
        req: PexRequest,
        channel: request_response::ResponseChannel<PexResponse>,
    ) {
        let topic = req.topic.clone();
        let Some(g) = self.groups.get(&topic) else {
            // A topic none of our groups hold: silently ignore (the peer may
            // share another group with us; never reject on topic alone).
            tracing::debug!("ignoring PEX request from {peer} for an unknown topic");
            return;
        };
        if g.is_rejected(&peer) || req.requester != peer.to_string() {
            return;
        }
        match g.group_key.clone() {
            Some(gk) => {
                let Some(tag) = req.hmac else {
                    tracing::debug!(peer = %peer, "dropping unauthenticated PEX request");
                    return;
                };
                let unsigned = PexRequest {
                    hmac: None,
                    ..req.clone()
                };
                if !gk.verify_message(&unsigned, &tag).is_valid() {
                    self.reject_peer_for_group(&topic, peer);
                    return;
                }
                // Proven member of this group.
                if let Some(g) = self.groups.get_mut(&topic) {
                    g.rejected_peers.remove(&peer);
                }
                self.pex_note_member(&topic, peer);
            }
            None => {
                // No passphrase: no membership proof exists, so answer only
                // peers that already passed this group's (topic) checks.
                if !self
                    .pex
                    .members
                    .get(&topic)
                    .is_some_and(|m| m.contains(&peer))
                {
                    return;
                }
            }
        }

        let now = tokio::time::Instant::now();
        let key = (peer, topic.clone());
        if self
            .pex
            .last_served
            .get(&key)
            .is_some_and(|t| now.duration_since(*t) < PEX_SERVE_MIN_INTERVAL)
        {
            return;
        }
        self.pex.last_served.insert(key, now);

        let Some(g) = self.groups.get(&topic) else {
            return;
        };
        let mut peers: Vec<PexPeer> = Vec::new();
        if let Some(members) = self.pex.members.get(&topic) {
            for m in members {
                if peers.len() >= MAX_PEX_PEERS {
                    break;
                }
                if *m == peer || !self.swarm.is_connected(m) || g.is_rejected(m) {
                    continue;
                }
                let Some(addrs) = self.pex.known_addrs.get(m) else {
                    continue;
                };
                let addrs: Vec<String> = addrs
                    .iter()
                    .rev() // newest first
                    .take(MAX_PEX_ADDRS_PER_PEER)
                    .map(|a| a.to_string())
                    .collect();
                if !addrs.is_empty() {
                    peers.push(PexPeer {
                        peer_id: m.to_string(),
                        addrs,
                    });
                }
            }
        }
        let mut resp = PexResponse {
            topic: topic.clone(),
            requester: req.requester,
            peers,
            member_relay: self.member_relay_serving(),
            hmac: None,
        };
        if let Some(gk) = &g.group_key {
            let Ok(bytes) = serde_json::to_vec(&resp) else {
                return;
            };
            resp.hmac = Some(gk.mac(&bytes));
        }
        tracing::debug!(
            "PEX: answering {peer} with {} member(s) of its group",
            resp.peers.len()
        );
        if self
            .swarm
            .behaviour_mut()
            .pex
            .send_response(channel, resp)
            .is_ok()
        {
            self.diagnostics
                .pex_requests_served
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn handle_pex_response(
        &mut self,
        peer: PeerId,
        request_id: request_response::OutboundRequestId,
        resp: PexResponse,
    ) {
        let Some((asked, topic)) = self.pex.outbound.remove(&request_id) else {
            return;
        };
        if asked != peer || resp.topic != topic || resp.requester != self.local_peer_id.to_string()
        {
            tracing::debug!("dropping mismatched PEX response from {peer}");
            return;
        }
        let Some(g) = self.groups.get(&topic) else {
            return;
        };
        if let Some(gk) = g.group_key.clone() {
            let Some(tag) = resp.hmac else {
                tracing::debug!(peer = %peer, "dropping unauthenticated PEX response");
                return;
            };
            let unsigned = PexResponse {
                hmac: None,
                ..resp.clone()
            };
            if !gk.verify_message(&unsigned, &tag).is_valid() {
                self.reject_peer_for_group(&topic, peer);
                return;
            }
        }

        if resp.member_relay {
            self.member_relay_candidate(peer);
        }

        let allow_loopback = self.pex.loopback_peers.contains(&peer);
        let tcp_enabled = self.config.tcp_enabled;
        let mut learned: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
        for p in resp.peers.iter().take(MAX_PEX_PEERS) {
            let Some((pid, addrs)) = validate_pex_peer(p, allow_loopback, tcp_enabled) else {
                continue;
            };
            if pid == self.local_peer_id
                || pid == peer
                || self.infrastructure_peers.contains(&pid)
                || self.groups.get(&topic).is_some_and(|g| g.is_rejected(&pid))
            {
                continue;
            }
            learned.push((pid, addrs));
        }
        if learned.is_empty() {
            return;
        }
        let n_addrs: usize = learned.iter().map(|(_, a)| a.len()).sum();
        self.diagnostics
            .pex_addrs_learned
            .fetch_add(n_addrs as u64, Ordering::Relaxed);

        // Cache them (lowest-ranked direct kind) so a restart can reuse them.
        let db = self.default_group().db.clone();
        let rows: Vec<(String, Vec<(Multiaddr, crate::peer_addrs::AddrKind)>)> = learned
            .iter()
            .map(|(pid, addrs)| {
                (
                    pid.to_string(),
                    addrs
                        .iter()
                        .map(|a| {
                            let kind = if crate::peer_addrs::is_circuit_addr(a) {
                                crate::peer_addrs::AddrKind::Circuit
                            } else {
                                crate::peer_addrs::AddrKind::Pex
                            };
                            (a.clone(), kind)
                        })
                        .collect(),
                )
            })
            .collect();
        tokio::spawn(async move {
            for (pid, addrs) in rows {
                if let Err(e) = crate::peer_addrs::record_learned(&db, &pid, &addrs, false).await {
                    tracing::debug!("peer_addrs::record_learned (pex) failed: {e}");
                }
            }
        });

        // Members we are connected to: keep their addresses for the
        // reconnect sweep (e.g. a circuit through a member relay, needed
        // once today's path goes away). Bounded like the hint path.
        // Members we are not connected to are dialed, but only with
        // something new: a known, unreachable member is left to the sweep's
        // backoff instead of being re-dialed every refresh.
        let mut to_dial: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
        for (pid, addrs) in learned {
            if self.swarm.is_connected(&pid) {
                let w = self.wanted_peers.entry(pid).or_default();
                for a in addrs {
                    if !w.contains(&a) {
                        w.push(a);
                    }
                }
                if w.len() > 24 {
                    let excess = w.len() - 24;
                    w.drain(..excess);
                }
            } else if !self
                .wanted_peers
                .get(&pid)
                .is_some_and(|w| addrs.iter().all(|a| w.contains(a)))
            {
                to_dial.push((pid, addrs));
            }
        }
        if !to_dial.is_empty() {
            tracing::info!(
                "PEX: {peer} introduced {} member(s) we are not connected to",
                to_dial.len()
            );
            self.dial_member_circuits(&to_dial);
            self.dial_peer_hints(to_dial);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pid() -> PeerId {
        libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id()
    }

    #[test]
    fn validate_bounds_and_filters() {
        let p = pid();
        let other = pid();
        let relay = pid();
        let mut addrs = vec![
            format!("/ip4/8.8.8.8/udp/4001/quic-v1/p2p/{p}"),
            format!("/ip4/8.8.4.4/udp/4001/quic-v1/p2p/{other}"), // names another peer
            "/ip4/127.0.0.1/udp/4001/quic-v1".to_string(),        // loopback
            "/ip4/0.0.0.0/udp/4001/quic-v1".to_string(),          // unspecified
            "garbage".to_string(),
            format!("/ip4/9.9.9.9/udp/1/quic-v1/p2p/{relay}/p2p-circuit/p2p/{p}"),
            format!("/ip4/9.9.9.9/udp/1/quic-v1/p2p/{p}/p2p-circuit/p2p/{p}"), // via itself
        ];
        let entry = PexPeer {
            peer_id: p.to_string(),
            addrs: addrs.clone(),
        };
        let (got, a) = validate_pex_peer(&entry, false, false).unwrap();
        assert_eq!(got, p);
        assert_eq!(
            a,
            vec![
                "/ip4/8.8.8.8/udp/4001/quic-v1"
                    .parse::<Multiaddr>()
                    .unwrap(),
                format!("/ip4/9.9.9.9/udp/1/quic-v1/p2p/{relay}/p2p-circuit")
                    .parse()
                    .unwrap(),
            ]
        );
        // Loopback only when the responder is on this host.
        let (_, a) = validate_pex_peer(&entry, true, false).unwrap();
        assert!(
            a.iter()
                .any(|x| x.to_string().starts_with("/ip4/127.0.0.1"))
        );

        // At most MAX_PEX_ADDRS_PER_PEER addresses are even looked at.
        addrs = (0..50)
            .map(|i| format!("/ip4/8.8.{i}.1/udp/4001/quic-v1"))
            .collect();
        let (_, a) = validate_pex_peer(
            &PexPeer {
                peer_id: p.to_string(),
                addrs,
            },
            false,
            false,
        )
        .unwrap();
        assert_eq!(a.len(), MAX_PEX_ADDRS_PER_PEER);

        // A bad peer id or nothing usable yields nothing.
        assert!(
            validate_pex_peer(
                &PexPeer {
                    peer_id: "nope".into(),
                    addrs: vec!["/ip4/8.8.8.8/udp/1/quic-v1".into()],
                },
                false,
                false
            )
            .is_none()
        );
        assert!(
            validate_pex_peer(
                &PexPeer {
                    peer_id: p.to_string(),
                    addrs: vec!["/ip4/0.0.0.0/udp/1/quic-v1".into()],
                },
                false,
                false
            )
            .is_none()
        );
    }
}
