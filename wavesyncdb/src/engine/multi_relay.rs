//! Multi-homing: hold circuit reservations on several configured relays at
//! once.
//!
//! The primary relay keeps its full state machine (`RelayState`, mailbox,
//! `NotifyTopic`, managed-relay auth verdicts): nothing about it changes. On
//! top of it, up to `max_active_relays - 1` *secondary* relays taken from the
//! fallback list are each dialed, reserved on, announced to and registered
//! with for push wakes. That gives two properties the single-relay design
//! lacked:
//!
//! * **Split relays converge.** Two members whose primaries differ still
//!   meet, because each announces presence on (and accepts introductions
//!   from) every relay it holds.
//! * **Failover is immediate.** When the primary drops while a secondary
//!   holds a reservation, the secondary is promoted in place (it becomes the
//!   primary, the old primary becomes a secondary that is redialed in the
//!   background). Nothing waits for a dial or a reservation round trip.
//!
//! Every name a secondary sees is a rotating relay id (`relay_id`), exactly
//! as on the primary: presence under yesterday's and today's ids,
//! `PeerJoined` matched back to a group by id, push tokens for the whole
//! registration horizon (aged-out ids unregistered), re-sent on a day change.
//!
//! Deliberately NOT multi-homed in this round: the mailbox (appends and
//! drains go to the primary only, so the mailbox epoch/cursor semantics are
//! unchanged; a promotion moves the mailbox exactly like a fallback rotation
//! always did), `NotifyTopic` (sent to the primary; a sleeping member is
//! woken because it registered its push token on *every* relay it holds), and
//! rendezvous (a separate single configured server, not part of the relay
//! list).

use super::*;

/// Backoff before redialing a secondary relay after its `n`-th consecutive
/// dial failure (index `n - 1`, capped at the last entry). Capped well below
/// the primary's 40 s so a re-keyed or rebooted relay is picked up quickly.
const EXTRA_RELAY_BACKOFF_SECS: &[u64] = &[5, 10, 20, 30];

/// After this many consecutive dial failures a secondary slot is handed to
/// the next unused configured relay, if there is one.
const EXTRA_RELAY_FAILURES_BEFORE_SWAP: u32 = 3;

/// Connection state of one secondary relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExtraRelayState {
    Disconnected,
    Connected,
    Listening,
}

/// One secondary relay slot.
#[derive(Debug)]
pub(crate) struct ExtraRelay {
    pub(crate) addr: Multiaddr,
    pub(crate) peer_id: libp2p::PeerId,
    pub(crate) state: ExtraRelayState,
    pub(crate) dial_pending: bool,
    pub(crate) listen_pending: bool,
    pub(crate) listener: Option<libp2p::core::transport::ListenerId>,
    pub(crate) failures: u32,
    pub(crate) next_dial_at: tokio::time::Instant,
    /// Topics whose push token was sent to this relay on the current
    /// connection (fire-and-forget; cleared on disconnect or token change).
    pub(crate) push_registered: std::collections::HashSet<String>,
    /// Aged-out push ids already unregistered on the current connection.
    pub(crate) push_swept: std::collections::HashSet<String>,
}

impl ExtraRelay {
    fn new(addr: Multiaddr, peer_id: libp2p::PeerId) -> Self {
        Self {
            addr,
            peer_id,
            state: ExtraRelayState::Disconnected,
            dial_pending: false,
            listen_pending: false,
            listener: None,
            failures: 0,
            next_dial_at: tokio::time::Instant::now(),
            push_registered: std::collections::HashSet::new(),
            push_swept: std::collections::HashSet::new(),
        }
    }

    fn circuit_addr(&self) -> Multiaddr {
        self.addr
            .clone()
            .with(libp2p::multiaddr::Protocol::P2pCircuit)
    }

    pub(crate) fn status(&self) -> crate::network_status::RelayStatus {
        match self.state {
            ExtraRelayState::Disconnected => crate::network_status::RelayStatus::Connecting,
            ExtraRelayState::Connected => crate::network_status::RelayStatus::Connected,
            ExtraRelayState::Listening => crate::network_status::RelayStatus::Listening,
        }
    }
}

/// The trailing `/p2p/<id>` of a relay address, if pinned.
pub(crate) fn relay_addr_peer_id(addr: &Multiaddr) -> Option<libp2p::PeerId> {
    match addr.iter().last() {
        Some(libp2p::multiaddr::Protocol::P2p(pid)) => Some(pid),
        _ => None,
    }
}

/// Backoff after `failures` consecutive failed dials (`failures >= 1`).
pub(crate) fn extra_relay_backoff(failures: u32) -> Duration {
    let idx = (failures.max(1) - 1).min(EXTRA_RELAY_BACKOFF_SECS.len() as u32 - 1);
    Duration::from_secs(EXTRA_RELAY_BACKOFF_SECS[idx as usize])
}

/// Which configured fallbacks should occupy the `want` secondary slots,
/// given the current slots. Pure, so the selection rules are unit-tested:
///
/// * a fallback that is the primary's peer, unpinned (no `/p2p/`), or a
///   duplicate peer is never a slot;
/// * existing slots stay (stability: a connected secondary is never
///   reshuffled) unless they are no longer configured as fallbacks;
/// * empty slots are filled in fallback order.
pub(crate) fn select_extra_relays(
    fallbacks: &[Multiaddr],
    primary: Option<libp2p::PeerId>,
    current: &[Multiaddr],
    want: usize,
) -> Vec<Multiaddr> {
    let eligible = |a: &Multiaddr| relay_addr_peer_id(a).is_some_and(|p| Some(p) != primary);
    let mut out: Vec<Multiaddr> = Vec::new();
    let mut peers: std::collections::HashSet<libp2p::PeerId> = Default::default();
    for a in current {
        if out.len() >= want {
            break;
        }
        if fallbacks.contains(a)
            && eligible(a)
            && relay_addr_peer_id(a).is_some_and(|p| peers.insert(p))
        {
            out.push(a.clone());
        }
    }
    for a in fallbacks {
        if out.len() >= want {
            break;
        }
        if !out.contains(a) && eligible(a) && relay_addr_peer_id(a).is_some_and(|p| peers.insert(p))
        {
            out.push(a.clone());
        }
    }
    out
}

impl EngineRunner {
    /// Number of secondary slots wanted.
    fn wanted_extra_relays(&self) -> usize {
        if self.config.relay_server.is_none() {
            return 0;
        }
        self.config.max_active_relays.saturating_sub(1)
    }

    pub(super) fn extra_relay_index(&self, peer: &libp2p::PeerId) -> Option<usize> {
        self.extra_relays.iter().position(|e| e.peer_id == *peer)
    }

    /// Every relay we hold a connection to right now: the primary (when
    /// `Connected`/`Listening`) first, then connected secondaries.
    pub(super) fn connected_relay_peers(&self) -> Vec<libp2p::PeerId> {
        let mut out = Vec::new();
        if let RelayState::Connected { relay_peer_id, .. }
        | RelayState::Listening { relay_peer_id } = self.relay_state
        {
            out.push(relay_peer_id);
        }
        out.extend(
            self.extra_relays
                .iter()
                .filter(|e| e.state != ExtraRelayState::Disconnected)
                .map(|e| e.peer_id),
        );
        out
    }

    /// `true` iff `peer` is one of the configured relays (primary or any
    /// fallback). The identity is authenticated by the Noise handshake.
    pub(super) fn is_any_configured_relay(&self, peer: libp2p::PeerId) -> bool {
        self.config
            .relay_server
            .iter()
            .chain(self.config.relay_fallbacks.iter())
            .any(|a| relay_addr_peer_id(a) == Some(peer))
    }

    /// Bring the secondary slots in line with the configuration: drop slots
    /// that are no longer fallbacks (e.g. promoted to primary), hand a
    /// persistently failing slot to an unused relay, fill empty slots.
    pub(super) fn reconcile_extra_relays(&mut self) {
        let want = self.wanted_extra_relays();
        let primary = self
            .config
            .relay_server
            .as_ref()
            .and_then(relay_addr_peer_id);

        // A slot that keeps failing yields to an unused configured relay.
        let spare = self
            .config
            .relay_fallbacks
            .iter()
            .filter(|a| relay_addr_peer_id(a).is_some_and(|p| Some(p) != primary))
            .count()
            > want;
        if spare
            && let Some(pos) = self.extra_relays.iter().position(|e| {
                e.state == ExtraRelayState::Disconnected
                    && !e.dial_pending
                    && e.failures >= EXTRA_RELAY_FAILURES_BEFORE_SWAP
            })
        {
            let slot = self.extra_relays.remove(pos);
            tracing::info!(
                "Secondary relay {} failed {} dials in a row — trying another configured relay",
                slot.addr,
                slot.failures
            );
            if let Some(i) = self
                .config
                .relay_fallbacks
                .iter()
                .position(|a| *a == slot.addr)
            {
                let a = self.config.relay_fallbacks.remove(i);
                self.config.relay_fallbacks.push(a);
            }
        }

        let current: Vec<Multiaddr> = self.extra_relays.iter().map(|e| e.addr.clone()).collect();
        let selected = select_extra_relays(&self.config.relay_fallbacks, primary, &current, want);

        let mut kept = Vec::new();
        for slot in std::mem::take(&mut self.extra_relays) {
            if selected.contains(&slot.addr) {
                kept.push(slot);
            } else if slot.state != ExtraRelayState::Disconnected && Some(slot.peer_id) != primary {
                tracing::info!("Dropping secondary relay {}", slot.addr);
                let _ = self.swarm.disconnect_peer_id(slot.peer_id);
            }
        }
        for addr in selected {
            if kept.iter().any(|e| e.addr == addr) {
                continue;
            }
            let Some(pid) = relay_addr_peer_id(&addr) else {
                continue;
            };
            tracing::info!("Secondary relay slot: {addr}");
            self.infrastructure_peers.insert(pid);
            let mut slot = ExtraRelay::new(addr, pid);
            if self.swarm.is_connected(&pid) {
                // Already connected (e.g. the old primary that was just
                // demoted while its connection is still up).
                slot.state = ExtraRelayState::Connected;
            }
            kept.push(slot);
        }
        self.extra_relays = kept;
    }

    /// The 5 s maintenance tick: reconcile slots, (re)dial disconnected
    /// secondaries whose backoff elapsed, (re)request reservations, and keep
    /// push-token registration current on each.
    pub(super) fn maintain_extra_relays(&mut self) {
        self.reconcile_extra_relays();
        let now = tokio::time::Instant::now();
        for i in 0..self.extra_relays.len() {
            let (state, dial_pending, due) = {
                let e = &self.extra_relays[i];
                (e.state, e.dial_pending, now >= e.next_dial_at)
            };
            match state {
                ExtraRelayState::Disconnected if !dial_pending && due => {
                    self.dial_extra_relay(i);
                }
                ExtraRelayState::Connected => self.listen_on_extra_relay(i),
                _ => {}
            }
        }
        self.register_push_tokens_on_extra_relays();
        self.update_network_status();
    }

    fn dial_extra_relay(&mut self, i: usize) {
        let addr = self.extra_relays[i].addr.clone();
        match self.swarm.dial(addr.clone()) {
            Ok(()) => {
                tracing::info!("Dialing secondary relay {addr}");
                self.extra_relays[i].dial_pending = true;
            }
            Err(e) => {
                tracing::debug!("Secondary relay dial {addr} failed to start: {e}");
                let slot = &mut self.extra_relays[i];
                slot.failures += 1;
                slot.next_dial_at =
                    tokio::time::Instant::now() + extra_relay_backoff(slot.failures);
            }
        }
    }

    fn listen_on_extra_relay(&mut self, i: usize) {
        let slot = &self.extra_relays[i];
        if slot.listen_pending || slot.state != ExtraRelayState::Connected {
            return;
        }
        let circuit = slot.circuit_addr();
        match self.swarm.listen_on(circuit.clone()) {
            Ok(id) => {
                let slot = &mut self.extra_relays[i];
                slot.listen_pending = true;
                slot.listener = Some(id);
                self.diagnostics
                    .circuit_reservation_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!("Listening on secondary relay circuit: {circuit}");
            }
            Err(e) => tracing::warn!("listen_on(secondary circuit {circuit}) failed: {e}"),
        }
    }

    /// `ConnectionEstablished` for a secondary relay.
    pub(super) fn on_extra_relay_connected(&mut self, i: usize) {
        let pid = self.extra_relays[i].peer_id;
        self.extra_relays[i].dial_pending = false;
        if self.extra_relays[i].state != ExtraRelayState::Disconnected {
            // An extra connection to a relay we already hold.
            return;
        }
        tracing::info!("Connected to secondary relay {pid}");
        self.infrastructure_peers.insert(pid);
        {
            let slot = &mut self.extra_relays[i];
            slot.state = ExtraRelayState::Connected;
            slot.failures = 0;
        }
        self.listen_on_extra_relay(i);
        self.release_deferred_circuit_predials(pid);
        let my_circuit_addr = self.extra_relays[i]
            .circuit_addr()
            .with(libp2p::multiaddr::Protocol::P2p(self.local_peer_id));
        self.swarm.add_external_address(my_circuit_addr);
        self.register_push_tokens_on_extra_relays();
        self.update_network_status();
    }

    /// The last connection to a secondary relay closed.
    pub(super) fn on_extra_relay_disconnected(&mut self, i: usize) {
        let slot = &mut self.extra_relays[i];
        if slot.state == ExtraRelayState::Disconnected {
            return;
        }
        tracing::warn!("Lost connection to secondary relay {}", slot.peer_id);
        slot.state = ExtraRelayState::Disconnected;
        slot.listen_pending = false;
        slot.listener = None;
        slot.push_registered.clear();
        slot.next_dial_at = tokio::time::Instant::now() + extra_relay_backoff(1);
        let my_circuit_addr = slot
            .circuit_addr()
            .with(libp2p::multiaddr::Protocol::P2p(self.local_peer_id));
        self.swarm.remove_external_address(&my_circuit_addr);
        self.update_network_status();
    }

    /// A dial to a secondary relay failed (unreachable, or a different
    /// identity answered: a re-keyed relay fails here with a peer-id
    /// mismatch, and we keep backing off and retrying it).
    pub(super) fn on_extra_relay_dial_failed(&mut self, i: usize) {
        let slot = &mut self.extra_relays[i];
        slot.dial_pending = false;
        if slot.state != ExtraRelayState::Disconnected {
            return;
        }
        slot.failures += 1;
        let backoff = extra_relay_backoff(slot.failures);
        slot.next_dial_at = tokio::time::Instant::now() + backoff;
        tracing::info!(
            "Secondary relay {} dial failed ({} in a row), retrying in {backoff:?}",
            slot.addr,
            slot.failures
        );
    }

    /// The secondary relay accepted our reservation: announce presence there
    /// (introductions to members homed on that relay) and, if the primary is
    /// down, fail over to it right away.
    pub(super) fn on_extra_relay_reservation_accepted(&mut self, i: usize) {
        let pid = self.extra_relays[i].peer_id;
        {
            let slot = &mut self.extra_relays[i];
            slot.state = ExtraRelayState::Listening;
            slot.listen_pending = false;
        }
        tracing::info!("Secondary relay reservation accepted by {pid}");
        self.diagnostics
            .circuit_reservations_accepted
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.announce_presence_to_relay(pid);
        if !matches!(
            self.relay_state,
            RelayState::Connected { .. } | RelayState::Listening { .. }
        ) {
            self.promote_extra_relay();
        }
        self.update_network_status();
    }

    /// A circuit listener closed. Returns `true` if it belonged to a
    /// secondary relay (the caller then skips the primary's handling). The
    /// reservation is re-requested on the next maintenance tick, not here:
    /// a relay that refuses reservations would otherwise loop.
    pub(super) fn on_extra_relay_listener_closed(
        &mut self,
        listener_id: libp2p::core::transport::ListenerId,
    ) -> bool {
        let Some(slot) = self
            .extra_relays
            .iter_mut()
            .find(|e| e.listener == Some(listener_id))
        else {
            return false;
        };
        tracing::info!("Secondary relay {} circuit listener closed", slot.peer_id);
        slot.listener = None;
        slot.listen_pending = false;
        if slot.state == ExtraRelayState::Listening {
            slot.state = ExtraRelayState::Connected;
        }
        self.update_network_status();
        true
    }

    /// Fail over to a connected secondary: it becomes the primary in place
    /// (keeping its connection and reservation), and the old primary becomes
    /// a secondary that is redialed in the background. Returns `true` if a
    /// promotion happened. Only called while the primary is not connected.
    pub(super) fn promote_extra_relay(&mut self) -> bool {
        if matches!(
            self.relay_state,
            RelayState::Connected { .. } | RelayState::Listening { .. }
        ) {
            return false;
        }
        let pick = self
            .extra_relays
            .iter()
            .position(|e| e.state == ExtraRelayState::Listening)
            .or_else(|| {
                self.extra_relays
                    .iter()
                    .position(|e| e.state == ExtraRelayState::Connected)
            });
        let Some(i) = pick else {
            return false;
        };
        let slot = self.extra_relays.remove(i);
        tracing::info!(
            "Promoting secondary relay {} to primary (primary relay is down)",
            slot.addr
        );
        // Old primary → front of the fallbacks, so it takes the freed
        // secondary slot and is redialed in the background.
        if let Some(pos) = self
            .config
            .relay_fallbacks
            .iter()
            .position(|a| *a == slot.addr)
        {
            self.config.relay_fallbacks.remove(pos);
        }
        if let Some(old) = self.config.relay_server.replace(slot.addr.clone()) {
            self.config.relay_fallbacks.insert(0, old);
        }
        // Any in-flight dial was for the old primary; its outcome now lands
        // on the secondary slot (matched by peer id).
        self.relay_dial_pending = false;
        self.circuit_retry_count = 0;
        self.circuit_listen_pending = slot.listen_pending;
        let listening = slot.state == ExtraRelayState::Listening;
        self.relay_state = if listening {
            RelayState::Listening {
                relay_peer_id: slot.peer_id,
            }
        } else {
            RelayState::Connected {
                relay_peer_id: slot.peer_id,
                connected_at: tokio::time::Instant::now(),
            }
        };
        self.circuit_accepted_at = listening.then(tokio::time::Instant::now);
        // The secondary's registrations were fire-and-forget; re-register
        // through the primary's acked path.
        self.push_registered_topics.clear();
        self.push_pending_registrations.clear();
        self.diagnostics
            .relay_failovers
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.emit_network_event(crate::network_status::NetworkEvent::RelayStatusChanged(
            if listening {
                crate::network_status::RelayStatus::Listening
            } else {
                crate::network_status::RelayStatus::Connected
            },
        ));
        self.reconcile_extra_relays();
        self.maybe_register_push_token(slot.peer_id);
        if listening {
            self.start_mailbox_drains_all();
            self.start_mailbox_heals_all();
        } else {
            self.try_listen_on_circuit(false);
        }
        self.update_network_status();
        true
    }

    /// Push-token registration on every connected secondary, for every
    /// group push id (rotating relay ids over the registration horizon, as
    /// on the primary) not yet sent on that connection; aged-out ids sent
    /// on this connection are unregistered. Fire-and-forget: a lost
    /// registration is resent after the next reconnect of that relay.
    pub(super) fn register_push_tokens_on_extra_relays(&mut self) {
        let Some((platform, token)) = self.push_token.clone() else {
            return;
        };
        let push_platform = match platform.as_str() {
            "Fcm" => push_protocol::PushPlatform::Fcm,
            "Apns" => push_protocol::PushPlatform::Apns,
            _ => return,
        };
        let (topics, stale) = self.relay_push_ids();
        for i in 0..self.extra_relays.len() {
            if self.extra_relays[i].state == ExtraRelayState::Disconnected {
                continue;
            }
            let pid = self.extra_relays[i].peer_id;
            // Ids that aged out of the horizon since they were sent on this
            // connection, plus the group-wide stale window (rows left by an
            // earlier run). Swept once per connection.
            let sweep: Vec<String> = self.extra_relays[i]
                .push_registered
                .iter()
                .filter(|t| !topics.contains(t))
                .cloned()
                .chain(stale.iter().cloned())
                .collect();
            for topic in sweep {
                if !self.extra_relays[i].push_swept.insert(topic.clone()) {
                    continue;
                }
                self.extra_relays[i].push_registered.remove(&topic);
                let req = push_protocol::PushRequest::UnregisterToken {
                    topic,
                    token: token.clone(),
                };
                self.swarm.behaviour_mut().push.send_request(&pid, req);
            }
            for topic in &topics {
                if !self.extra_relays[i].push_registered.insert(topic.clone()) {
                    continue;
                }
                let req = push_protocol::PushRequest::RegisterToken {
                    topic: topic.clone(),
                    platform: push_platform.clone(),
                    token: token.clone(),
                };
                self.swarm.behaviour_mut().push.send_request(&pid, req);
                tracing::info!(
                    "Sent push token registration for topic {topic} to secondary relay {pid}"
                );
            }
        }
    }

    /// Ask every connected secondary to stop waking us for `topic`.
    pub(super) fn unregister_push_token_on_extra_relays(&mut self, topic: &str) {
        let Some((_, token)) = self.push_token.clone() else {
            return;
        };
        for i in 0..self.extra_relays.len() {
            if self.extra_relays[i].state == ExtraRelayState::Disconnected {
                continue;
            }
            let pid = self.extra_relays[i].peer_id;
            self.extra_relays[i].push_registered.remove(topic);
            let req = push_protocol::PushRequest::UnregisterToken {
                topic: topic.to_string(),
                token: token.clone(),
            };
            self.swarm.behaviour_mut().push.send_request(&pid, req);
        }
    }

    /// Announce presence on every connected secondary (join-group path).
    pub(super) fn announce_presence_on_extra_relays(&mut self) {
        let pids: Vec<libp2p::PeerId> = self
            .extra_relays
            .iter()
            .filter(|e| e.state == ExtraRelayState::Listening)
            .map(|e| e.peer_id)
            .collect();
        for pid in pids {
            self.announce_presence_to_relay(pid);
        }
    }

    /// Dial cached circuit addresses that go through `relay` (now
    /// connected). Circuits through other relays stay queued for theirs.
    pub(super) fn release_deferred_circuit_predials(&mut self, relay: libp2p::PeerId) {
        let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.deferred_circuit_predials)
            .into_iter()
            .partition(|a| crate::peer_addrs::circuit_relay_peer(a) == Some(relay));
        self.deferred_circuit_predials = later;
        for addr in now {
            match self.swarm.dial(addr.clone()) {
                Ok(()) => {
                    self.diagnostics
                        .cached_addr_dials
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.diagnostics
                        .peer_dial_attempts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(e) => {
                    tracing::debug!("deferred cached circuit pre-dial of {addr} failed: {e}")
                }
            }
        }
    }

    /// Direct (non-circuit) addresses we listen on or are externally
    /// reachable at, each with our `/p2p/` suffix. Browser (WebRTC-direct)
    /// listener addresses are included (they are dialable by browsers).
    pub(super) fn direct_listen_addrs(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for a in self
            .swarm
            .listeners()
            .chain(self.swarm.external_addresses())
        {
            if crate::peer_addrs::is_circuit_addr(a) || crate::peer_addrs::addr_scope(a).is_none() {
                continue;
            }
            let full = match a.iter().last() {
                Some(libp2p::multiaddr::Protocol::P2p(_)) => a.to_string(),
                _ => format!("{a}/p2p/{}", self.local_peer_id),
            };
            if !out.contains(&full) {
                out.push(full);
            }
        }
        out
    }

    /// Per-relay status for [`crate::network_status::NetworkStatus::relays`]:
    /// the primary first, then the secondaries.
    pub(super) fn relay_infos(&self) -> Vec<crate::network_status::RelayInfo> {
        let mut out = Vec::new();
        if let Some(addr) = &self.config.relay_server {
            let status = match &self.relay_state {
                RelayState::Disabled => crate::network_status::RelayStatus::Disabled,
                RelayState::Connecting { .. } => crate::network_status::RelayStatus::Connecting,
                RelayState::Connected { .. } => crate::network_status::RelayStatus::Connected,
                RelayState::Listening { .. } => crate::network_status::RelayStatus::Listening,
            };
            out.push(crate::network_status::RelayInfo {
                address: addr.to_string(),
                status,
                primary: true,
            });
        }
        for e in &self.extra_relays {
            out.push(crate::network_status::RelayInfo {
                address: e.addr.to_string(),
                status: e.status(),
                primary: false,
            });
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relay(n: u8) -> Multiaddr {
        let kp = libp2p::identity::Keypair::ed25519_from_bytes([n; 32]).unwrap();
        format!(
            "/ip4/10.0.0.{n}/udp/4001/quic-v1/p2p/{}",
            kp.public().to_peer_id()
        )
        .parse()
        .unwrap()
    }

    #[test]
    fn fills_slots_in_order() {
        let f = vec![relay(1), relay(2), relay(3)];
        assert_eq!(select_extra_relays(&f, None, &[], 1), vec![relay(1)]);
        assert_eq!(
            select_extra_relays(&f, None, &[], 2),
            vec![relay(1), relay(2)]
        );
        assert!(select_extra_relays(&f, None, &[], 0).is_empty());
    }

    #[test]
    fn keeps_existing_slot() {
        let f = vec![relay(1), relay(2), relay(3)];
        assert_eq!(
            select_extra_relays(&f, None, &[relay(3)], 1),
            vec![relay(3)]
        );
    }

    #[test]
    fn skips_primary_duplicates_and_unpinned() {
        let primary = relay_addr_peer_id(&relay(1));
        let unpinned: Multiaddr = "/ip4/10.0.0.9/udp/4001/quic-v1".parse().unwrap();
        let f = vec![relay(1), unpinned, relay(2), relay(2)];
        assert_eq!(select_extra_relays(&f, primary, &[], 3), vec![relay(2)]);
    }

    #[test]
    fn drops_slot_no_longer_configured() {
        let f = vec![relay(2)];
        assert_eq!(
            select_extra_relays(&f, None, &[relay(1)], 1),
            vec![relay(2)]
        );
    }

    #[test]
    fn backoff_caps() {
        assert_eq!(extra_relay_backoff(1), Duration::from_secs(5));
        assert_eq!(extra_relay_backoff(2), Duration::from_secs(10));
        assert_eq!(extra_relay_backoff(9), Duration::from_secs(30));
    }
}
