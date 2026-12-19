//! Member relays (M2 "relay optional", Phase 2 item 7).
//!
//! **Server side** (opt-in, `with_member_relay(true)`, off by default and
//! never switched on automatically): the node runs libp2p's circuit relay v2
//! server with tight limits, restricted to members of its own groups. The
//! relay behaviour has no authentication hook, but it consults its
//! reservation and circuit-source rate limiters with the requesting peer id
//! before accepting anything; [`MemberGate`] is such a limiter, and it only
//! lets through peers in the [`MemberAllowlist`]: peers that passed the
//! group MAC check of a keyed group (a verified sync request, push, or PEX
//! request) on their current connection. Everyone else gets the relay's
//! `RESOURCE_LIMIT_EXCEEDED` refusal. A circuit's destination must hold a
//! reservation, so both ends of every circuit are proven members. Groups
//! without a passphrase have no membership proof and never get relay
//! service. Entries leave the allowlist on full disconnect.
//!
//! For reservations to carry an address, the relay needs external
//! addresses; a member relay therefore confirms its own global / LAN listen
//! addresses as external (it is meant for hosts with a reachable address:
//! a home desktop with a port forward, a server).
//!
//! **Client side** (always on, inert unless a member advertises the role):
//! a PEX answer with `member_relay: true` marks its sender as a member
//! relay. While we hold a direct connection to one, we listen on a circuit
//! through it (at most [`MAX_MEMBER_RELAY_SLOTS`]), so our identify / PEX
//! addresses include that circuit; other members dial it when no direct
//! path exists, and DCUtR then upgrades through the member exactly as it
//! does through the relay. Circuits through a connected member relay are
//! also dialable by the reconnect sweep.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use libp2p::core::transport::ListenerId;
use libp2p::{Multiaddr, PeerId, relay};

use super::EngineRunner;

/// Most member relays we hold a circuit reservation on at once.
pub(crate) const MAX_MEMBER_RELAY_SLOTS: usize = 1;

/// Peers allowed to use our member relay; shared with the relay behaviour's
/// limiters, which run inside the swarm.
#[derive(Clone, Default)]
pub(crate) struct MemberAllowlist(Arc<Mutex<HashSet<PeerId>>>);

impl MemberAllowlist {
    /// Bound on the set: group membership is small; anything beyond this is
    /// not admitted (fail closed).
    const MAX: usize = 1024;

    pub(crate) fn allow(&self, peer: PeerId) {
        if let Ok(mut s) = self.0.lock()
            && (s.len() < Self::MAX || s.contains(&peer))
        {
            s.insert(peer);
        }
    }

    pub(crate) fn revoke(&self, peer: &PeerId) {
        if let Ok(mut s) = self.0.lock() {
            s.remove(peer);
        }
    }

    pub(crate) fn contains(&self, peer: &PeerId) -> bool {
        self.0.lock().map(|s| s.contains(peer)).unwrap_or(false)
    }
}

/// Relay limiter admitting only allowlisted peers. Counts what it refuses
/// and admits (for diagnostics).
pub(crate) struct MemberGate {
    allow: MemberAllowlist,
    counters: Arc<crate::diagnostics::Counters>,
    circuits: bool,
}

impl relay::RateLimiter for MemberGate {
    fn try_next(&mut self, peer: PeerId, _addr: &Multiaddr, _now: std::time::Instant) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let ok = self.allow.contains(&peer);
        let c = &self.counters;
        match (self.circuits, ok) {
            (false, true) => c.member_relay_reservations_accepted.fetch_add(1, Relaxed),
            (true, true) => c.member_relay_circuits_accepted.fetch_add(1, Relaxed),
            (_, false) => c.member_relay_requests_denied.fetch_add(1, Relaxed),
        };
        if !ok {
            tracing::info!(
                "Member relay: refused {} from {peer} (not a verified group member)",
                if self.circuits {
                    "circuit"
                } else {
                    "reservation"
                }
            );
        }
        ok
    }
}

/// Relay server config for a member relay: libp2p's default per-peer / per-IP
/// rate limits and circuit caps (2 min, 128 KiB per circuit), far fewer
/// reservations and circuits than a dedicated relay, plus the member gate on
/// both reservations and circuit sources.
pub(crate) fn member_relay_config(
    allow: MemberAllowlist,
    counters: Arc<crate::diagnostics::Counters>,
) -> relay::Config {
    let mut cfg = relay::Config {
        max_reservations: 8,
        max_reservations_per_peer: 2,
        reservation_duration: Duration::from_secs(30 * 60),
        max_circuits: 8,
        max_circuits_per_peer: 2,
        ..Default::default()
    };
    cfg.reservation_rate_limiters.push(Box::new(MemberGate {
        allow: allow.clone(),
        counters: counters.clone(),
        circuits: false,
    }));
    cfg.circuit_src_rate_limiters.push(Box::new(MemberGate {
        allow,
        counters,
        circuits: true,
    }));
    cfg
}

impl EngineRunner {
    /// Whether this node serves as a member relay.
    pub(super) fn member_relay_serving(&self) -> bool {
        self.config.member_relay
    }

    /// `peer` proved membership of a keyed group: admit it to our member
    /// relay (no-op when the role is off).
    pub(super) fn member_relay_allow(&mut self, peer: PeerId) {
        if self.config.member_relay {
            self.member_allowlist.allow(peer);
        }
    }

    /// A member relay confirms its reachable listen addresses as external,
    /// so reservations carry an address (see the module docs).
    pub(super) fn member_relay_on_listen_addr(&mut self, addr: &Multiaddr) {
        if !self.config.member_relay || crate::peer_addrs::is_circuit_addr(addr) {
            return;
        }
        if matches!(
            crate::peer_addrs::addr_scope(addr),
            Some(crate::peer_addrs::AddrScope::Global | crate::peer_addrs::AddrScope::Lan)
        ) && super::uses_native_transport(addr, self.config.tcp_enabled)
        {
            self.swarm.add_external_address(addr.clone());
        }
    }

    /// `peer` told us (in a verified PEX answer) that it runs a member relay.
    pub(super) fn member_relay_candidate(&mut self, peer: PeerId) {
        if self.config.member_relay || self.infrastructure_peers.contains(&peer) {
            return;
        }
        if self.pex.member_relays.insert(peer) {
            tracing::info!("Member relay available: {peer}");
        }
        self.member_relay_try_listen(peer);
    }

    /// Listen on a circuit through `peer` if it is a known member relay, we
    /// hold a direct connection to it, and a slot is free.
    pub(super) fn member_relay_try_listen(&mut self, peer: PeerId) {
        if !self.pex.member_relays.contains(&peer)
            || self.pex.member_relay_listeners.contains_key(&peer)
            || self.pex.member_relay_listeners.len() >= MAX_MEMBER_RELAY_SLOTS
        {
            return;
        }
        let Some(direct) = self.pex.direct_endpoint(&peer) else {
            return;
        };
        let addr = direct
            .with(libp2p::multiaddr::Protocol::P2p(peer))
            .with(libp2p::multiaddr::Protocol::P2pCircuit);
        match self.swarm.listen_on(addr.clone()) {
            Ok(id) => {
                tracing::info!("Member relay: requesting a circuit reservation via {addr}");
                self.pex.member_relay_listeners.insert(peer, id);
            }
            Err(e) => tracing::debug!("Member relay listen via {peer} failed: {e}"),
        }
    }

    /// Reservation accepted by a member relay we requested one from.
    pub(super) fn on_member_relay_reservation(&mut self, relay_peer: PeerId) -> bool {
        if !self.pex.member_relay_listeners.contains_key(&relay_peer) {
            return false;
        }
        tracing::info!("Member relay {relay_peer} accepted our circuit reservation");
        self.diagnostics
            .member_relay_reservations_held
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        true
    }

    /// A circuit listener through a member relay closed. `true` if it was one.
    pub(super) fn on_member_relay_listener_closed(&mut self, listener: ListenerId) -> bool {
        let Some(relay_peer) = self
            .pex
            .member_relay_listeners
            .iter()
            .find(|(_, id)| **id == listener)
            .map(|(p, _)| *p)
        else {
            return false;
        };
        self.pex.member_relay_listeners.remove(&relay_peer);
        self.drop_circuit_external_addrs(&relay_peer);
        tracing::info!("Member relay {relay_peer}: circuit listener closed");
        true
    }

    /// Forget `peer` as a member relay user / provider (full disconnect).
    pub(super) fn member_relay_forget(&mut self, peer: &PeerId) {
        self.member_allowlist.revoke(peer);
        self.pex.member_relays.remove(peer);
        if let Some(id) = self.pex.member_relay_listeners.remove(peer) {
            self.swarm.remove_listener(id);
            self.drop_circuit_external_addrs(peer);
        }
    }

    fn drop_circuit_external_addrs(&mut self, relay_peer: &PeerId) {
        let stale: Vec<Multiaddr> = self
            .swarm
            .external_addresses()
            .filter(|a| crate::peer_addrs::circuit_relay_peer(a) == Some(*relay_peer))
            .cloned()
            .collect();
        for a in stale {
            self.swarm.remove_external_address(&a);
        }
    }

    /// Whether a circuit through `relay` can be dialed right now because
    /// `relay` is a member relay we are connected to.
    pub(super) fn is_connected_member_relay(&self, relay: &PeerId) -> bool {
        self.pex.member_relays.contains(relay) && self.swarm.is_connected(relay)
    }

    /// Dial, right away, circuits that go through a member relay we are
    /// connected to (the hint path only dials direct addresses at once).
    pub(super) fn dial_member_circuits(&mut self, peers: &[(PeerId, Vec<Multiaddr>)]) {
        for (pid, addrs) in peers {
            if self.swarm.is_connected(pid) || self.dialing_peers.contains(pid) {
                continue;
            }
            let circuits: Vec<Multiaddr> = addrs
                .iter()
                .filter(|a| {
                    crate::peer_addrs::circuit_relay_peer(a)
                        .is_some_and(|r| self.is_connected_member_relay(&r))
                })
                .cloned()
                .collect();
            if circuits.is_empty() {
                continue;
            }
            tracing::info!("Dialing {pid} through a member relay: {circuits:?}");
            let opts = libp2p::swarm::dial_opts::DialOpts::peer_id(*pid)
                .addresses(circuits)
                .build();
            if self.swarm.dial(opts).is_ok() {
                self.diagnostics
                    .peer_dial_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.dialing_peers.insert(*pid);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::relay::RateLimiter as _;

    #[test]
    fn gate_admits_only_allowlisted_peers() {
        let allow = MemberAllowlist::default();
        let counters = Arc::new(crate::diagnostics::Counters::default());
        let mut gate = MemberGate {
            allow: allow.clone(),
            counters: counters.clone(),
            circuits: false,
        };
        let member = PeerId::random();
        let stranger = PeerId::random();
        let addr: Multiaddr = "/ip4/1.2.3.4/udp/1/quic-v1".parse().unwrap();
        let now = std::time::Instant::now();
        assert!(!gate.try_next(member, &addr, now));
        allow.allow(member);
        assert!(gate.try_next(member, &addr, now));
        assert!(!gate.try_next(stranger, &addr, now));
        allow.revoke(&member);
        assert!(!gate.try_next(member, &addr, now));
        use std::sync::atomic::Ordering::Relaxed;
        assert_eq!(counters.member_relay_reservations_accepted.load(Relaxed), 1);
        assert_eq!(counters.member_relay_requests_denied.load(Relaxed), 3);
    }
}
