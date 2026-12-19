//! Relay, NAT traversal, rendezvous, and push notification handling.

use super::*;

/// Maximum number of rendezvous-discovered peers dialed concurrently.
/// Remaining peers are queued and drained as connections complete or fail.
const MAX_CONCURRENT_RENDEZVOUS_DIALS: usize = 5;

/// DCUtR retry schedule. Index = attempt count (1-based). Values are base
/// delays in seconds; actual delay adds ±25% jitter to break thundering
/// herds when many peers fail in lockstep after a network blip.
///
/// libp2p's measured DCUtR success rate (~70% across 4.4M attempts per
/// arxiv 2510.27500) is roughly 20pp below Tailscale's (~90%); one of
/// the known gaps is no retry on transient hole-punch failures (RTT
/// jitter trips the synchronized punch, especially on cellular). This
/// implements the simplest version of that — re-dial after a short
/// delay, up to a small cap.
pub(super) const DCUTR_RETRY_DELAYS_SECS: &[u64] = &[2, 8, 30];
pub(super) const DCUTR_MAX_ATTEMPTS: u32 = DCUTR_RETRY_DELAYS_SECS.len() as u32;

/// Per-peer DCUtR retry book-keeping. Created when a hole-punch attempt
/// fails; cleared on success (direct connection established) or on peer
/// disconnect.
#[derive(Debug, Clone)]
pub(crate) struct DcutrRetryState {
    /// 1-based — `attempts == 1` means "one failure, retry #1 pending."
    pub(super) attempts: u32,
    /// When the next dial should fire. `process_dcutr_retries` drains
    /// entries whose time has passed.
    pub(super) next_attempt: tokio::time::Instant,
}

impl DcutrRetryState {
    fn schedule(attempts: u32) -> Option<Self> {
        if attempts > DCUTR_MAX_ATTEMPTS {
            return None;
        }
        let base = DCUTR_RETRY_DELAYS_SECS[(attempts - 1) as usize];
        // ±25% jitter. Uses the OS RNG once per scheduling — cheap.
        let jitter_range = (base as f64) * 0.25;
        let jitter = (rand::random::<f64>() * 2.0 - 1.0) * jitter_range;
        let delay_secs = (base as f64) + jitter;
        let delay = std::time::Duration::from_secs_f64(delay_secs.max(0.5));
        Some(Self {
            attempts,
            next_attempt: tokio::time::Instant::now() + delay,
        })
    }
}

/// Presence ids (rendezvous namespaces, `AnnouncePresence` topics) of a set
/// of groups for day `now`. Pure, for unit tests: whatever relay receives
/// them — primary or secondary — sees only rotating relay ids.
pub(crate) fn presence_ids_for<'a>(
    groups: impl IntoIterator<Item = &'a crate::relay_id::RelayIds>,
    now: u64,
) -> Vec<String> {
    let mut out: Vec<String> = groups
        .into_iter()
        .flat_map(|ids| ids.presence_ids(now))
        .collect();
    out.dedup();
    out
}

/// `(wanted, stale)` push ids of a set of groups for day `now`: register
/// under `wanted`, unregister `stale` (aged out of the horizon). Pure, for
/// unit tests; used for the primary and every secondary relay.
pub(crate) fn push_ids_for<'a>(
    groups: impl IntoIterator<Item = &'a crate::relay_id::RelayIds> + Clone,
    now: u64,
) -> (Vec<String>, Vec<String>) {
    let wanted: Vec<String> = groups
        .clone()
        .into_iter()
        .flat_map(|ids| ids.push_ids(now))
        .collect();
    let stale: Vec<String> = groups
        .into_iter()
        .flat_map(|ids| ids.stale_push_ids(now))
        .filter(|id| !wanted.contains(id))
        .collect();
    (wanted, stale)
}

impl EngineRunner {
    pub(super) fn handle_relay_client(&mut self, event: relay::client::Event) {
        match event {
            // A member relay (M2 item 7): its own bookkeeping only.
            relay::client::Event::ReservationReqAccepted { relay_peer_id, .. }
                if self.on_member_relay_reservation(relay_peer_id) => {}
            relay::client::Event::ReservationReqAccepted { relay_peer_id, .. }
                if !is_primary_relay(self.config.relay_server.as_ref(), relay_peer_id)
                    && self.extra_relay_index(&relay_peer_id).is_some() =>
            {
                if let Some(i) = self.extra_relay_index(&relay_peer_id) {
                    self.on_extra_relay_reservation_accepted(i);
                }
            }
            relay::client::Event::ReservationReqAccepted { relay_peer_id, .. } => {
                tracing::info!("Relay reservation accepted by {relay_peer_id}");
                self.relay_state = RelayState::Listening { relay_peer_id };
                self.circuit_retry_count = 0;
                self.circuit_accepted_at = Some(tokio::time::Instant::now());
                self.diagnostics
                    .circuit_reservations_accepted
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                // Clear the in-flight flag — the relay accepted our request,
                // so the next legitimate caller (proactive renewal,
                // listener-closed re-listen) can issue a fresh one without
                // the helper short-circuiting.
                self.circuit_listen_pending = false;
                self.emit_network_event(crate::network_status::NetworkEvent::RelayStatusChanged(
                    crate::network_status::RelayStatus::Listening,
                ));
                self.update_network_status();
                // Announce only once we are reachable. Announcing from
                // `Connected` (as the relay-connect handler used to) makes
                // the relay fan out PeerJoined immediately, and receivers'
                // circuit dials toward us then race a reservation that
                // doesn't exist yet and fail as one-shots (N14). The
                // reconnect sweep still re-announces from `Connected` if
                // the reservation never lands, so a reservation-less relay
                // setup degrades to slower introductions, not none.
                self.announce_presence_to_relay(relay_peer_id);
                self.last_presence_announce = Some(tokio::time::Instant::now());
                // Reachable via the relay ⇒ drain the durable mailbox (the
                // wake path for changes written while we were offline) and
                // heal any append backlog from the outage.
                self.start_mailbox_drains_all();
                self.start_mailbox_heals_all();
            }
            _ => {
                tracing::info!("Relay client event (non-acceptance): {:?}", event);
            }
        }
    }

    pub(super) fn handle_dcutr(&mut self, event: dcutr::Event) {
        // Every event is one upgrade attempt that completed (Ok or Err).
        // Counting at event arrival keeps "attempted = succeeded + failed"
        // exact, which matters for the success-rate metric in
        // diagnostics consumers and netem benchmark assertions.
        self.diagnostics
            .dcutr_upgrades_attempted
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let peer = event.remote_peer_id;
        match event.result {
            Ok(_) => {
                self.diagnostics
                    .dcutr_upgrades_succeeded
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(
                    "DCUtR: direct connection upgrade succeeded with {peer} (sync now goes peer-to-peer, bypassing the relay)"
                );
            }
            Err(error) => {
                let current_attempts = self
                    .dcutr_retries
                    .get(&peer)
                    .map(|s| s.attempts)
                    .unwrap_or(0);
                let next_attempts = current_attempts + 1;
                match DcutrRetryState::schedule(next_attempts) {
                    Some(state) => {
                        tracing::info!(
                            "DCUtR: upgrade failed with {peer}: {error} \
                             (scheduling retry #{next_attempts}/{DCUTR_MAX_ATTEMPTS} \
                             in ~{:?})",
                            state
                                .next_attempt
                                .duration_since(tokio::time::Instant::now())
                        );
                        self.dcutr_retries.insert(peer, state);
                    }
                    None => {
                        tracing::info!(
                            "DCUtR: upgrade failed with {peer}: {error} \
                             (retry budget exhausted after {DCUTR_MAX_ATTEMPTS} attempts; \
                             sync stays on circuit-relay path)"
                        );
                        self.dcutr_retries.remove(&peer);
                    }
                }
            }
        }
    }

    /// Walk the DCUtR retry map and fire a dial for any peer whose
    /// `next_attempt` has elapsed. Called from the engine's periodic tick.
    ///
    /// Dialing the peer (without specifying an explicit address) triggers
    /// the libp2p DCUtR Behaviour to attempt another hole-punch through
    /// the existing circuit-relay connection — exactly what we want.
    pub(super) fn process_dcutr_retries(&mut self) {
        let now = tokio::time::Instant::now();
        let due: Vec<libp2p::PeerId> = self
            .dcutr_retries
            .iter()
            .filter(|(_, s)| s.next_attempt <= now)
            .map(|(peer, _)| *peer)
            .collect();
        for peer in due {
            tracing::info!("DCUtR: re-attempting direct upgrade with {peer}");
            // Mark the next slot in advance. If this dial also fails, the
            // dcutr event handler will overwrite with a fresh schedule
            // (or remove the entry if max attempts exceeded).
            if let Some(state) = self.dcutr_retries.get_mut(&peer) {
                let next_attempts = state.attempts + 1;
                match DcutrRetryState::schedule(next_attempts) {
                    Some(new) => *state = new,
                    None => {
                        self.dcutr_retries.remove(&peer);
                    }
                }
            }
            // Use DialOpts::peer_id so libp2p picks the peer's known
            // direct addresses (from identify); the relay path is
            // implicitly held open by the existing connection.
            let dial_opts = libp2p::swarm::dial_opts::DialOpts::peer_id(peer).build();
            if let Err(e) = self.swarm.dial(dial_opts) {
                tracing::debug!("DCUtR retry dial for {peer} failed to enqueue: {e}");
            }
        }
    }

    pub(super) fn handle_autonat(&mut self, event: autonat::v2::client::Event) {
        // AutoNAT completed — cancel the assumption timer (real result takes precedence)
        self.nat_assumption_deadline = None;
        match &event.result {
            Ok(()) => {
                tracing::info!(
                    "AutoNAT: address {} is reachable (tested by {})",
                    event.tested_addr,
                    event.server
                );
                let changed = self.nat_status != NatStatus::Public;
                self.nat_status = NatStatus::Public;
                if changed {
                    self.emit_network_event(crate::network_status::NetworkEvent::NatStatusChanged(
                        NatStatus::Public,
                    ));
                    self.update_network_status();
                }
            }
            Err(e) => {
                tracing::info!(
                    "AutoNAT: address {} is NOT reachable (tested by {}): {e}",
                    event.tested_addr,
                    event.server
                );
                let changed = self.nat_status != NatStatus::Private;
                self.nat_status = NatStatus::Private;
                if changed {
                    self.emit_network_event(crate::network_status::NetworkEvent::NatStatusChanged(
                        NatStatus::Private,
                    ));
                    self.update_network_status();
                }
                // Relay circuit is now requested eagerly on ConnectionEstablished,
                // so we no longer trigger it from AutoNAT. NAT status is still tracked
                // above for NetworkStatus reporting.
            }
        }
    }

    pub(super) fn handle_rendezvous(&mut self, event: rendezvous::client::Event) {
        match event {
            rendezvous::client::Event::Registered {
                rendezvous_node,
                ttl,
                namespace,
            } => {
                tracing::info!(
                    "Registered at rendezvous server {rendezvous_node} with namespace '{namespace}' (TTL: {ttl}s)"
                );
                // Mark the matching group's namespace as registered.
                let ns = namespace.to_string();
                let now = crate::relay_id::current_period();
                if let Some(g) = self
                    .groups
                    .values_mut()
                    .find(|g| g.relay_ids.match_id(&ns, now).is_some())
                {
                    g.rendezvous_registered = true;
                }
                self.emit_network_event(
                    crate::network_status::NetworkEvent::RendezvousStatusChanged {
                        registered: true,
                    },
                );
                self.update_network_status();
            }
            rendezvous::client::Event::RegisterFailed {
                rendezvous_node,
                namespace,
                error,
            } => {
                tracing::warn!(
                    "Rendezvous registration failed at {rendezvous_node} namespace '{namespace}': {error:?}"
                );
                let ns = namespace.to_string();
                let now = crate::relay_id::current_period();
                if let Some(g) = self
                    .groups
                    .values_mut()
                    .find(|g| g.relay_ids.match_id(&ns, now).is_some())
                {
                    g.rendezvous_registered = false;
                }
                self.emit_network_event(
                    crate::network_status::NetworkEvent::RendezvousStatusChanged {
                        registered: false,
                    },
                );
                self.update_network_status();
            }
            rendezvous::client::Event::Discovered {
                rendezvous_node,
                registrations,
                // Pagination cookie intentionally ignored: each `discover` is
                // issued with a fresh (None) cookie since the event doesn't
                // report which namespace it answered, so a stored cookie can't
                // be attributed to the right group (see `rendezvous_discover`).
                ..
            } => {
                tracing::info!(
                    "Discovered {} peers via rendezvous at {rendezvous_node}",
                    registrations.len()
                );

                // Collect one address per peer, skip ineligible
                let mut to_dial: Vec<(libp2p::PeerId, libp2p::Multiaddr)> = Vec::new();
                let mut seen = std::collections::HashSet::new();
                for registration in registrations {
                    let peer_id = registration.record.peer_id();
                    let rejected_by_all = !self.groups.is_empty()
                        && self.groups.values().all(|g| g.is_rejected(&peer_id));
                    if peer_id == self.local_peer_id
                        || self.dialing_peers.contains(&peer_id)
                        || rejected_by_all
                        || !seen.insert(peer_id)
                    {
                        continue;
                    }
                    if self.swarm.is_connected(&peer_id) {
                        let ready: Vec<String> = self
                            .groups
                            .iter()
                            .filter(|(_, g)| g.registry_is_ready)
                            .map(|(t, _)| t.clone())
                            .collect();
                        for t in ready {
                            self.initiate_sync_for_peer(peer_id, &t);
                        }
                        continue;
                    }
                    // Take first address for this peer
                    if let Some(addr) = registration.record.addresses().first() {
                        to_dial.push((peer_id, addr.clone()));
                    }
                }

                // Dial up to MAX immediately, queue the rest
                let immediate = to_dial.len().min(MAX_CONCURRENT_RENDEZVOUS_DIALS);
                for (peer_id, addr) in to_dial.drain(..immediate) {
                    tracing::info!("Rendezvous dialing peer {peer_id} at {addr}");
                    if let Err(e) = self.swarm.dial(addr) {
                        tracing::warn!("Failed to dial rendezvous peer {peer_id}: {e}");
                    } else {
                        self.dialing_peers.insert(peer_id);
                    }
                }
                if !to_dial.is_empty() {
                    tracing::info!(
                        "Queued {} rendezvous peers for rate-limited dialing",
                        to_dial.len()
                    );
                    self.pending_rendezvous_dials.extend(to_dial);
                }
            }
            rendezvous::client::Event::DiscoverFailed {
                rendezvous_node,
                namespace,
                error,
            } => {
                tracing::warn!(
                    "Rendezvous discovery failed at {rendezvous_node} namespace {namespace:?}: {error:?}"
                );
            }
            rendezvous::client::Event::Expired { peer } => {
                tracing::debug!("Rendezvous registration expired for peer {peer}");
            }
        }
    }

    /// Every group's current presence ids: its relay ids for yesterday and
    /// today (`relay_id::RelayIds::presence_ids`), so peers whose clocks sit
    /// on adjacent days still share one. Used as the rendezvous namespaces
    /// and as the `AnnouncePresence` topics on every relay held.
    pub(super) fn relay_presence_ids(&self) -> Vec<String> {
        presence_ids_for(
            self.groups.values().map(|g| &g.relay_ids),
            crate::relay_id::current_period(),
        )
    }

    /// Every group's push ids for the registration horizon, plus the
    /// aged-out ids that may still be registered from an earlier day or run
    /// (swept with `UnregisterToken` so they don't eat the relay's
    /// per-device registration cap).
    pub(super) fn relay_push_ids(&self) -> (Vec<String>, Vec<String>) {
        push_ids_for(
            self.groups.values().map(|g| &g.relay_ids),
            crate::relay_id::current_period(),
        )
    }

    /// Register every group's namespaces with the rendezvous server.
    pub(super) fn rendezvous_register(&mut self, server_peer_id: libp2p::PeerId) {
        let namespaces = self.relay_presence_ids();
        for ns_str in namespaces {
            let namespace = match rendezvous::Namespace::new(ns_str.clone()) {
                Ok(ns) => ns,
                Err(e) => {
                    tracing::error!("Invalid rendezvous namespace {ns_str}: {e:?}");
                    continue;
                }
            };
            match self.swarm.behaviour_mut().rendezvous.register(
                namespace,
                server_peer_id,
                None, // Let server assign default TTL (server MIN_TTL=7200s)
            ) {
                Ok(()) => {
                    tracing::info!(
                        "Sent rendezvous registration for '{ns_str}' to {server_peer_id}"
                    );
                }
                Err(e) => {
                    tracing::warn!("Failed to send rendezvous registration for '{ns_str}': {e}");
                }
            }
        }
    }

    /// Discover peers from the rendezvous server.
    pub(super) fn rendezvous_discover(&mut self) {
        let server_peer_id = match &self.config.rendezvous_server {
            Some(addr) => match addr.iter().last() {
                Some(libp2p::multiaddr::Protocol::P2p(peer_id)) => peer_id,
                _ => {
                    tracing::debug!("Rendezvous server address has no peer ID, skipping discover");
                    return;
                }
            },
            None => return,
        };

        if !self.swarm.is_connected(&server_peer_id) {
            tracing::debug!("Not connected to rendezvous server, skipping discover");
            return;
        }

        // Re-register if we have external addresses (avoids NoExternalAddresses error).
        // Handles TTL expiry and stale state after silent disconnects.
        if self.swarm.external_addresses().count() > 0 {
            self.rendezvous_register(server_peer_id);
        }

        // Discover each group's namespace with a fresh (None) cookie. libp2p
        // rendezvous cookies are namespace-scoped pagination markers, but the
        // `Discovered` event doesn't report which namespace it answered, so a
        // single shared cookie cannot be attributed back to the right group.
        // Reusing one namespace's cookie for another makes the server treat the
        // second request as already-paginated and return nothing — which
        // silently broke discovery for every secondary group. At our scale
        // (a handful of peers per namespace) re-fetching the full registration
        // list each tick is negligible, and it always returns the namespace's
        // current registrations.
        let namespaces = self.relay_presence_ids();
        for ns_str in namespaces {
            let namespace = match rendezvous::Namespace::new(ns_str.clone()) {
                Ok(ns) => ns,
                Err(e) => {
                    tracing::error!("Invalid rendezvous namespace {ns_str}: {e:?}");
                    continue;
                }
            };
            self.swarm.behaviour_mut().rendezvous.discover(
                Some(namespace),
                None,
                None,
                server_peer_id,
            );
        }
    }

    /// Attempt to reconnect to the relay server if disconnected.
    pub(super) fn maybe_reconnect_relay(&mut self) {
        // Snapshot the state up front so we can call `&mut self` helpers
        // (try_dial_relay, try_listen_on_circuit) without overlapping with
        // an immutable borrow of `self.relay_state`.
        enum Action {
            None,
            Connecting(u32),
            Stuck {
                relay_peer_id: libp2p::PeerId,
                stuck_for: Duration,
            },
        }
        let action = match &self.relay_state {
            RelayState::Connecting { retry_count } => Action::Connecting(*retry_count),
            RelayState::Connected {
                relay_peer_id,
                connected_at,
            } => Action::Stuck {
                relay_peer_id: *relay_peer_id,
                stuck_for: connected_at.elapsed(),
            },
            RelayState::Disabled | RelayState::Listening { .. } => Action::None,
        };

        match action {
            Action::Connecting(count) => {
                // Promote a live secondary relay before dialing anything: it
                // already holds a reservation, so failover is immediate.
                if self.promote_extra_relay() {
                    return;
                }
                let n_relays = 1 + self.config.relay_fallbacks.len();
                let step = relay_reconnect_step(count, n_relays, self.relay_dial_pending);
                if step.rotate {
                    self.rotate_to_next_relay();
                }
                if step.dial {
                    tracing::info!("Attempting relay reconnection (attempt {})", count + 1);
                    self.try_dial_relay();
                }
                self.relay_state = RelayState::Connecting {
                    retry_count: count + 1,
                };
            }
            Action::Stuck {
                relay_peer_id,
                stuck_for,
            } if stuck_for > Duration::from_secs(5) => {
                // Circuit reservation hasn't completed — retry if stuck for >5s.
                // The retry is also where the renewal storm originated: a stuck
                // Connected used to fire a fresh `listen_on(circuit)` per tick
                // even when an earlier request was still in flight. Routing
                // through `try_listen_on_circuit` makes it a no-op while the
                // first request is pending.
                self.circuit_retry_count += 1;
                if self.circuit_retry_count >= 3 {
                    tracing::warn!(
                        "Circuit reservation failed {} times, forcing full relay reconnect",
                        self.circuit_retry_count
                    );
                    self.circuit_retry_count = 0;
                    let _ = self.swarm.disconnect_peer_id(relay_peer_id);
                    // ConnectionClosed handler will reset to Connecting and
                    // trigger full reconnect
                } else {
                    tracing::info!(
                        "Relay stuck in Connected for >5s, retrying circuit reservation (attempt {})",
                        self.circuit_retry_count
                    );
                    self.try_listen_on_circuit(false);
                    // Reset connected_at to space out retries
                    self.relay_state = RelayState::Connected {
                        relay_peer_id,
                        connected_at: tokio::time::Instant::now(),
                    };
                }
            }
            Action::Stuck { .. } | Action::None => {
                // Either we just connected and haven't been stuck long enough,
                // or relay is Disabled / already Listening — nothing to do.
            }
        }
    }

    /// Rotate the primary relay with the next fallback. Called after the
    /// current relay has failed several consecutive dial attempts. Moves
    /// the failed primary to the back of the fallback list, so we come
    /// back to it after exhausting the others — useful when the original
    /// failure was a transient outage.
    pub(super) fn rotate_to_next_relay(&mut self) {
        if self.config.relay_fallbacks.is_empty() {
            return;
        }
        // Swap: old primary → back of fallbacks; first fallback → primary.
        let new_primary = self.config.relay_fallbacks.remove(0);
        let old_primary = self.config.relay_server.replace(new_primary);
        if let Some(addr) = old_primary {
            self.config.relay_fallbacks.push(addr);
        }
        if let Some(ref addr) = self.config.relay_server {
            tracing::info!("Rotated to next relay fallback: {addr}");
        }
    }

    /// Register the push token with the relay for every group topic that
    /// hasn't been registered yet on the current relay connection. Idempotent:
    /// topics already in `push_registered_topics` are skipped, so this is safe
    /// to call both on relay-connect and whenever a new group is joined.
    pub(super) fn maybe_register_push_token(&mut self, relay_peer_id: libp2p::PeerId) {
        if self.push_token.is_none() {
            // Fresh-install race: the OS may deliver the push token AFTER the
            // engine started (the token file appears once the platform service
            // writes it). Re-read here so registration succeeds mid-run
            // instead of waiting for the next app launch.
            #[cfg(all(feature = "push-sync", target_os = "ios"))]
            if let Some(token) = crate::push::read_apns_token_file(&self.database_url) {
                tracing::info!("APNs token file appeared mid-run — registering push token");
                self.push_token = Some(("Apns".to_string(), token));
            }
            #[cfg(all(feature = "push-sync", target_os = "android"))]
            if let Some(token) = crate::push::read_token_file(&self.database_url) {
                tracing::info!("FCM token file appeared mid-run — registering push token");
                self.push_token = Some(("Fcm".to_string(), token));
            }
        }
        if self.push_token.is_none() {
            if self.push_token_skip_logged {
                tracing::debug!("maybe_register_push_token skipped: no push_token set");
            } else {
                self.push_token_skip_logged = true;
                tracing::info!(
                    "maybe_register_push_token skipped: no push_token set — \
                     either the platform isn't mobile, push-sync feature is off, \
                     or the FCM/APNs token file wasn't written by the OS service \
                     in time. Retrying quietly; push registers as soon as the \
                     token file appears."
                );
            }
            return;
        }
        // Register every group's push ids for the horizon (relay ids rotate
        // daily and a sleeping phone cannot re-register at midnight, so the
        // token is registered ahead: `relay_id::RelayIds::push_ids`). Ids
        // already confirmed on this connection are skipped.
        let (wanted, stale) = self.relay_push_ids();
        // Aged-out ids, plus anything registered on this connection that is
        // no longer wanted: each swept once per engine lifetime.
        let stale: Vec<String> = stale
            .into_iter()
            .chain(
                self.push_registered_topics
                    .iter()
                    .filter(|t| !wanted.contains(t))
                    .cloned(),
            )
            .filter(|t| !wanted.contains(t) && !self.push_stale_swept.contains(t))
            .collect();
        for id in stale {
            self.unregister_push_token_for_topic(relay_peer_id, &id);
            self.push_stale_swept.insert(id);
        }
        for id in wanted {
            self.register_push_token_for_topic(relay_peer_id, &id);
        }
    }

    /// Send a `RegisterToken` for a single group topic if we hold a push token
    /// and the topic isn't already registered or mid-registration on the
    /// current relay connection. The topic is recorded in
    /// `push_registered_topics` only once the relay *acks* the request (see the
    /// push response handler); here we only track the in-flight request id in
    /// `push_pending_registrations`. This keeps repeated calls (relay-connect
    /// sweep, join-time registration, 5s reconcile) idempotent without
    /// optimistically marking a topic registered before delivery is confirmed —
    /// a `RegisterToken` that loses the race against a not-yet-ready relayed
    /// substream fails, the topic stays unregistered, and the reconcile retries.
    pub(super) fn register_push_token_for_topic(
        &mut self,
        relay_peer_id: libp2p::PeerId,
        topic: &str,
    ) {
        let (platform, token) = match &self.push_token {
            Some(pt) => pt.clone(),
            None => return,
        };
        // Skip if confirmed-registered or a request for this topic is already
        // in flight (don't pile on duplicates every reconcile tick).
        if self.push_registered_topics.contains(topic)
            || self.push_pending_registrations.values().any(|t| t == topic)
        {
            return;
        }
        let push_platform = match platform.as_str() {
            "Fcm" => push_protocol::PushPlatform::Fcm,
            "Apns" => push_protocol::PushPlatform::Apns,
            other => {
                tracing::warn!("Unknown push platform: {other}");
                return;
            }
        };

        let req = push_protocol::PushRequest::RegisterToken {
            topic: topic.to_string(),
            platform: push_platform,
            token,
        };
        let request_id = self
            .swarm
            .behaviour_mut()
            .push
            .send_request(&relay_peer_id, req);
        self.push_pending_registrations
            .insert(request_id, topic.to_string());
        tracing::info!("Sent push token registration for topic {topic} to relay {relay_peer_id}");
    }

    /// Tell the relay to stop waking this device for a topic we've left, and
    /// drop the topic from the registered set so a later re-join re-registers.
    pub(super) fn unregister_push_token_for_topic(
        &mut self,
        relay_peer_id: libp2p::PeerId,
        topic: &str,
    ) {
        let token = match &self.push_token {
            Some((_, token)) => token.clone(),
            None => return,
        };
        let req = push_protocol::PushRequest::UnregisterToken {
            topic: topic.to_string(),
            token,
        };
        self.swarm
            .behaviour_mut()
            .push
            .send_request(&relay_peer_id, req);
        self.push_registered_topics.remove(topic);
        // Drop any in-flight RegisterToken for this topic so a late ack can't
        // resurrect it into the registered set after we've left the group.
        self.push_pending_registrations.retain(|_, t| t != topic);
        self.update_network_status();
        tracing::info!("Sent push token unregistration for topic {topic} to relay {relay_peer_id}");
    }

    /// Announce this peer's presence to the relay so it can introduce us
    /// to other peers on the same topic. Called on every relay connect,
    /// regardless of whether push notifications are configured — this is
    /// how two foreground peers behind NAT discover each other without
    /// running a separate rendezvous server.
    pub(super) fn announce_presence_to_relay(&mut self, relay_peer_id: libp2p::PeerId) {
        // Announce presence under every group's relay ids (yesterday's and
        // today's — see `relay_id`) so the relay can introduce us to peers in
        // each of our groups, including peers whose clock is on the
        // neighbouring day. Primary and secondary relays alike.
        let topics = self.relay_presence_ids();
        for topic in topics {
            let req = push_protocol::PushRequest::AnnouncePresence { topic };
            self.swarm
                .behaviour_mut()
                .push
                .send_request(&relay_peer_id, req);
        }
        tracing::info!("Announced presence to relay {relay_peer_id} for all group topics");
    }

    /// Day rollover for the relay-facing ids (`relay_id`). Presence and
    /// rendezvous registrations live only as long as the relay connection /
    /// registration TTL, so on a new day they are re-sent under the new id
    /// (yesterday's stays valid through the overlap window) — to the primary
    /// and every secondary relay held. Push ids are re-registered on the
    /// same pass; mailbox appends and drains compute the day per call.
    pub(super) fn maybe_rotate_relay_ids(&mut self) {
        let now = crate::relay_id::current_period();
        if now == self.relay_period {
            return;
        }
        tracing::info!(
            from = self.relay_period,
            to = now,
            "relay-facing ids rotated (new day) — re-announcing"
        );
        self.relay_period = now;
        if let RelayState::Connected { relay_peer_id, .. }
        | RelayState::Listening { relay_peer_id } = self.relay_state
        {
            self.announce_presence_to_relay(relay_peer_id);
            self.last_presence_announce = Some(tokio::time::Instant::now());
            self.maybe_register_push_token(relay_peer_id);
        }
        self.announce_presence_on_extra_relays();
        self.register_push_tokens_on_extra_relays();
        if let Some(ref rv_addr) = self.config.rendezvous_server
            && let Some(libp2p::multiaddr::Protocol::P2p(rv_peer_id)) = rv_addr.iter().last()
            && self.swarm.is_connected(&rv_peer_id)
            && self.swarm.external_addresses().count() > 0
        {
            self.rendezvous_register(rv_peer_id);
        }
    }

    /// Dial a peer introduced by the relay (via PeerList response or
    /// PeerJoined request) using *all* of the addresses the relay supplied
    /// for that peer at once. libp2p races them and connects via whichever
    /// works first — important because the relay sends both direct addresses
    /// (often unreachable, since most peers are NAT'd) and a circuit-relay
    /// fallback. Dialing them one-at-a-time previously meant the direct
    /// address was tried first and the circuit address never got a turn.
    ///
    /// Skips self, infra peers, rejected peers, and peers we're already
    /// connected to or actively dialing.
    pub(super) fn dial_introduced_peer(&mut self, addr_strs: &[String]) {
        let addrs: Vec<libp2p::Multiaddr> = addr_strs
            .iter()
            .filter_map(|s| match s.parse::<libp2p::Multiaddr>() {
                Ok(a) => Some(a),
                Err(e) => {
                    tracing::warn!("Relay introduced unparseable address {s:?}: {e}");
                    None
                }
            })
            .collect();

        // Walk each multiaddr forward and keep the **last** `/p2p/<id>` —
        // for a circuit-relay address (`/.../p2p/<relay>/p2p-circuit/p2p/<dest>`)
        // the first /p2p/ is the relay, the last is the actual destination.
        // Picking the first means every circuit address is mis-attributed
        // to the relay we're already connected to, and the dial is
        // silently dropped by the "already connected" guard below.
        let peer_id = addrs.iter().find_map(|a| {
            let mut last = None;
            for p in a.iter() {
                if let libp2p::multiaddr::Protocol::P2p(pid) = p {
                    last = Some(pid);
                }
            }
            last
        });
        let Some(peer_id) = peer_id else {
            tracing::warn!("Relay introduced peer with no /p2p/ suffix on any address");
            return;
        };

        if peer_id == self.local_peer_id || self.infrastructure_peers.contains(&peer_id) {
            return;
        }

        // Remember this peer regardless of whether the dial below is
        // suppressed — the reconnect sweep retries from `wanted_peers`
        // once the suppressing condition (stale connection, in-flight
        // dial) clears. Introductions being one-shot events was the
        // core of N14: a suppressed dial partitioned the mesh until an
        // app restart. Fresh relay-vouched addresses replace the stored
        // set (the peer may have restarted with new ones).
        self.wanted_peers.insert(peer_id, addrs.clone());

        // An introduction is live, relay-vouched evidence the peer is
        // reachable NOW — backoff accumulated by earlier failed dials
        // (typically burned against a down relay, or pre-dial races) no
        // longer describes reality, so drop it. Storm-safe: PeerJoined
        // only fires when a peer actually (re-)announces, and announces
        // are reservation-gated and 20s-throttled — unlike the mDNS 5s
        // rediscovery loop the backoff exists to protect against.
        self.clear_dial_backoff(&peer_id);

        let rejected_by_all =
            !self.groups.is_empty() && self.groups.values().all(|g| g.is_rejected(&peer_id));
        let suppressed_by = if rejected_by_all {
            Some("rejected_by_all_groups")
        } else if self.swarm.is_connected(&peer_id) {
            Some("already_connected")
        } else if self.dialing_peers.contains(&peer_id) {
            Some("dial_in_flight")
        } else {
            None
        };
        if let Some(reason) = suppressed_by {
            // Not silent (this early-return hid N14 at every log level):
            // the sweep will retry, but the operator can see why the
            // introduction didn't dial right now.
            tracing::debug!(peer = %peer_id, reason, "introduction dial suppressed");
            return;
        }

        // Storm guard (#84 regression): if a direct path to this peer already
        // exists, never dial its circuit-relay address. The relay re-introduces
        // peers on every presence announce; without this each re-introduction
        // re-opens a circuit that the demotion logic immediately closes — an
        // establish→close→redial loop that exhausts the relay's per-peer circuit
        // cap. See `dialable_addrs_preferring_direct`.
        let addrs = dialable_addrs_preferring_direct(addrs, self.suppress_relay_dial(&peer_id));

        if addrs.is_empty() {
            tracing::debug!(
                "Skipping dial to {peer_id}: no non-circuit address while a direct path is preferred"
            );
            return;
        }

        tracing::info!(
            "Dialing relay-introduced peer {peer_id} with {} address(es): {addrs:?}",
            addrs.len()
        );
        let dial_opts = libp2p::swarm::dial_opts::DialOpts::peer_id(peer_id)
            .addresses(addrs.clone())
            .build();
        match self.swarm.dial(dial_opts) {
            Ok(()) => {
                self.diagnostics
                    .peer_dial_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.dialing_peers.insert(peer_id);
                if let Some(first) = addrs.into_iter().next() {
                    self.peers.entry(peer_id).or_insert(first);
                }
            }
            Err(e) => {
                tracing::warn!("Failed to dial relay-introduced peer {peer_id}: {e}");
            }
        }
    }

    /// Level-triggered reconnection (N14): retry wanted-but-disconnected
    /// peers and re-announce presence when a ready group has no sync
    /// peers. Runs on a 5s tick from the engine event loop.
    ///
    /// Every other reconnection mechanism is an edge-triggered one-shot
    /// (cached pre-dials at startup, PeerList on announce, PeerJoined on
    /// a newcomer's announce, mDNS on LAN only); when those race each
    /// other's failure bookkeeping the mesh stays partitioned until an
    /// app restart. This sweep is the level-triggered floor under all of
    /// them. Anti-storm: dials respect the quadratic per-peer dial
    /// backoff (a permanently-dead peer converges to ≤1 dial per 5
    /// minutes, same budget the #84 storm guard assumes) and the
    /// re-announce is throttled to 20s and conditioned on having zero
    /// connected sync peers.
    pub(super) fn sweep_wanted_peers(&mut self) {
        let candidates: Vec<(libp2p::PeerId, Vec<libp2p::Multiaddr>)> = self
            .wanted_peers
            .iter()
            .filter(|(pid, _)| {
                let rejected_by_all =
                    !self.groups.is_empty() && self.groups.values().all(|g| g.is_rejected(pid));
                !self.swarm.is_connected(pid)
                    && !self.dialing_peers.contains(pid)
                    && self.dial_backoff_ok(pid)
                    && !rejected_by_all
                    && !self.infrastructure_peers.contains(pid)
            })
            .map(|(pid, addrs)| (*pid, addrs.clone()))
            .collect();

        // A circuit address only works through a relay we are connected
        // to right now; otherwise it is a guaranteed failure (the dial is
        // canceled locally) — dialing it anyway inflates the peer's
        // backoff, which then DELAYS the real recovery once the relay
        // returns. Keep only circuits through the connected relay, and
        // dial direct addresses first (libp2p tries them in order).
        // Multi-homing: a circuit through ANY relay we hold is dialable.
        let connected_relays = self.connected_relay_peers();
        let tcp_enabled = self.config.tcp_enabled;

        for (pid, addrs) in candidates {
            let mut addrs = dialable_addrs_preferring_direct(addrs, self.suppress_relay_dial(&pid));
            addrs.retain(|a| {
                super::uses_native_transport(a, tcp_enabled)
                    && (!crate::peer_addrs::is_circuit_addr(a)
                        || crate::peer_addrs::circuit_relay_peer(a).is_some_and(|r| {
                            connected_relays.contains(&r) || self.is_connected_member_relay(&r)
                        }))
            });
            // Stable sort: direct before circuit, otherwise the stored
            // (ranked or relay-vouched) order is kept.
            addrs.sort_by_key(crate::peer_addrs::is_circuit_addr);
            addrs.dedup();
            if addrs.is_empty() {
                continue;
            }
            tracing::info!(
                "Reconnect sweep: dialing wanted peer {pid} with {} address(es)",
                addrs.len()
            );
            let dial_opts = libp2p::swarm::dial_opts::DialOpts::peer_id(pid)
                .addresses(addrs)
                .build();
            match self.swarm.dial(dial_opts) {
                Ok(()) => {
                    self.diagnostics
                        .peer_dial_attempts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.dialing_peers.insert(pid);
                }
                Err(e) => tracing::debug!("Reconnect sweep dial of {pid} failed: {e}"),
            }
        }

        // Re-announce when isolated: a ready group with zero connected
        // sync peers means our one-shot introductions are spent — ask the
        // relay to re-send PeerList (and re-advertise us via PeerJoined
        // to the others). Runs from `Connected` too, so a node whose
        // reservation never completes still gets introductions.
        let relay_pids = self.connected_relay_peers();
        let any_ready_group = self.groups.values().any(|g| g.registry_is_ready);
        let any_sync_peer_connected = self
            .swarm
            .connected_peers()
            .any(|p| !self.infrastructure_peers.contains(p));
        let throttle_ok = self
            .last_presence_announce
            .is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(20));
        if !relay_pids.is_empty() && any_ready_group && !any_sync_peer_connected && throttle_ok {
            tracing::info!("Reconnect sweep: no connected sync peers — re-announcing presence");
            for relay_pid in relay_pids {
                self.announce_presence_to_relay(relay_pid);
            }
            self.last_presence_announce = Some(tokio::time::Instant::now());
        }
    }

    /// Send a NotifyTopic request to the relay after pushing changesets to peers
    /// for the group identified by `effective_topic`. `visible` is computed
    /// sender-side per changeset — true only when the changeset touched a
    /// table with a registered `SyncNotify` policy — and tells the relay
    /// whether it may spend an unbudgeted ALERT-class APNs send (realtime
    /// banner) instead of today's silent background wake. Callers outside
    /// the local-changeset path (no changeset content to inspect) must pass
    /// `false`.
    pub(super) fn notify_relay_topic(&mut self, effective_topic: &str, visible: bool) {
        let relay_peer_id = match &self.relay_state {
            RelayState::Connected { relay_peer_id, .. }
            | RelayState::Listening { relay_peer_id } => *relay_peer_id,
            other => {
                tracing::info!(
                    "notify_relay_topic skipped: relay_state is {other:?} \
                     (expected Connected or Listening) — relay won't send FCM \
                     for this write"
                );
                return;
            }
        };

        let Some(g) = self.groups.get(effective_topic) else {
            return;
        };
        let req = push_protocol::PushRequest::NotifyTopic {
            // Today's relay id: every member registered its token for it
            // ahead of time (`push_ids` spans now-1 ..= now+horizon).
            topic: g.relay_ids.id(crate::relay_id::current_period()),
            sender_site_id: g
                .site_id
                .0
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            visible,
        };

        tracing::info!(
            "Sending NotifyTopic to relay {relay_peer_id} for topic {effective_topic} \
             (this should produce a 'NotifyTopic received' log on the relay)"
        );
        self.swarm
            .behaviour_mut()
            .push
            .send_request(&relay_peer_id, req);
    }

    /// Pop peers from the rendezvous dial queue until we hit the concurrency limit
    /// or the queue is empty. Called after each connection completes or fails.
    pub(super) fn drain_pending_rendezvous_dials(&mut self) {
        while self.dialing_peers.len() < MAX_CONCURRENT_RENDEZVOUS_DIALS {
            let Some((peer_id, addr)) = self.pending_rendezvous_dials.pop_front() else {
                break;
            };
            if self.swarm.is_connected(&peer_id) || self.dialing_peers.contains(&peer_id) {
                continue;
            }
            tracing::info!("Rendezvous dialing queued peer {peer_id} at {addr}");
            if let Err(e) = self.swarm.dial(addr) {
                tracing::warn!("Failed to dial queued rendezvous peer {peer_id}: {e}");
            } else {
                self.dialing_peers.insert(peer_id);
            }
        }
    }
}

/// `true` iff `peer` is the current primary relay's pinned identity.
fn is_primary_relay(relay_server: Option<&Multiaddr>, peer: libp2p::PeerId) -> bool {
    relay_server.and_then(super::multi_relay::relay_addr_peer_id) == Some(peer)
}

/// What one reconnect tick (5 s) does while the primary relay is
/// `Connecting`: whether to dial, and whether to rotate to the next
/// configured relay first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RelayReconnectStep {
    pub(super) rotate: bool,
    pub(super) dial: bool,
}

/// Whether tick `count` (0-based, counted since the primary entered
/// `Connecting`) is a dial slot. The gap between dials doubles after every
/// full pass over the `n_relays` configured relays: 1, 2, 4, then 8 ticks
/// (5 s, 10 s, 20 s, 40 s with the 5 s tick). With one relay that is the
/// plain 5/10/20/40 s backoff.
pub(super) fn is_relay_dial_slot(count: u32, n_relays: usize) -> bool {
    let n = n_relays.max(1) as u32;
    let mut tick = 0u32;
    let mut k = 0u32;
    while tick < count {
        tick = tick.saturating_add(1u32 << (k / n).min(3));
        k += 1;
    }
    tick == count
}

/// The reconnect plan for one tick.
///
/// Rotation happens *together with* a dial, never on its own: the earlier
/// schedule rotated every 4 ticks but dialed only every 8th, so with exactly
/// one fallback every dial landed on the primary and failover never
/// happened. Now every dial slot after the first moves to the next relay, so
/// consecutive dials walk the whole list. A slot whose previous dial is
/// still in flight is skipped entirely (no rotation either), so the
/// alternation holds even when dials outlive a tick.
pub(super) fn relay_reconnect_step(
    count: u32,
    n_relays: usize,
    dial_pending: bool,
) -> RelayReconnectStep {
    let slot = is_relay_dial_slot(count, n_relays) && !dial_pending;
    RelayReconnectStep {
        rotate: slot && count > 0 && n_relays > 1,
        dial: slot,
    }
}

#[cfg(test)]
mod reconnect_schedule_tests {
    use super::*;

    /// Simulate `ticks` reconnect ticks against `n` relays (index 0 is the
    /// primary); returns the relay index of every dial, in order.
    fn simulate(n: usize, ticks: u32) -> Vec<usize> {
        let mut current = 0usize;
        let mut dials = Vec::new();
        for count in 0..ticks {
            let step = relay_reconnect_step(count, n, false);
            if step.rotate {
                current = (current + 1) % n;
            }
            if step.dial {
                dials.push(current);
            }
        }
        dials
    }

    /// Regression (M2 Phase 0 finding): with exactly one fallback, every dial
    /// went to the dead primary. The second dial must go to the fallback, and
    /// dials must keep alternating.
    #[test]
    fn single_fallback_is_dialed() {
        let dials = simulate(2, 40);
        assert!(dials.len() >= 4, "too few dials: {dials:?}");
        assert_eq!(&dials[..4], &[0, 1, 0, 1], "dials: {dials:?}");
        assert!(dials.windows(2).all(|w| w[0] != w[1]), "dials: {dials:?}");
    }

    /// The fallback is reached within two ticks (10 s), not "never".
    #[test]
    fn fallback_reached_quickly() {
        let first_fallback_tick = (0..20u32)
            .scan(0usize, |cur, count| {
                let step = relay_reconnect_step(count, 2, false);
                if step.rotate {
                    *cur = (*cur + 1) % 2;
                }
                Some((count, step.dial && *cur == 1))
            })
            .find(|(_, hit)| *hit)
            .map(|(c, _)| c);
        assert_eq!(first_fallback_tick, Some(1));
    }

    #[test]
    fn every_relay_visited_with_three() {
        let dials = simulate(3, 60);
        for i in 0..3 {
            assert!(dials.contains(&i), "relay {i} never dialed: {dials:?}");
        }
    }

    /// One relay: the plain 5/10/20/40 s backoff (ticks 0, 1, 3, 7, 15, 23…).
    #[test]
    fn single_relay_backoff() {
        let slots: Vec<u32> = (0..40).filter(|c| is_relay_dial_slot(*c, 1)).collect();
        assert_eq!(slots, vec![0, 1, 3, 7, 15, 23, 31, 39]);
        assert!(simulate(1, 40).iter().all(|i| *i == 0));
    }

    /// A dial still in flight skips the slot without rotating.
    #[test]
    fn pending_dial_skips_without_rotation() {
        let step = relay_reconnect_step(1, 2, true);
        assert_eq!(
            step,
            RelayReconnectStep {
                rotate: false,
                dial: false
            }
        );
    }
}

#[cfg(test)]
mod relay_facing_id_tests {
    use super::{presence_ids_for, push_ids_for};
    use crate::auth::GroupKey;
    use crate::relay_id::{PUSH_HORIZON_DAYS, RELAY_ID_PREFIX, RelayIds};

    fn groups() -> Vec<(String, RelayIds)> {
        ["alpha", "beta"]
            .iter()
            .map(|t| {
                let key = GroupKey::from_passphrase("pw", t);
                let topic = key.derive_topic(t);
                let ids = RelayIds::new(Some(&key), &topic);
                (topic, ids)
            })
            .collect()
    }

    /// Everything the engine sends to a relay by name — presence (primary
    /// and every secondary: both call the same helper), rendezvous
    /// namespaces, push register/unregister ids — is a rotating relay id,
    /// never a group's effective topic.
    #[test]
    fn relays_only_ever_see_rotating_ids() {
        let gs = groups();
        let now = 20_000;
        let presence = presence_ids_for(gs.iter().map(|(_, i)| i), now);
        let (wanted, stale) = push_ids_for(gs.iter().map(|(_, i)| i), now);
        assert_eq!(presence.len(), 2 * gs.len());
        assert_eq!(
            wanted.len() as u64,
            gs.len() as u64 * (PUSH_HORIZON_DAYS + 2)
        );
        assert!(!stale.is_empty());
        for id in presence.iter().chain(&wanted).chain(&stale) {
            assert!(id.starts_with(RELAY_ID_PREFIX), "{id}");
            for (topic, _) in &gs {
                assert_ne!(id, topic);
                assert!(!id.contains(&topic["wavesync2-".len()..]));
            }
        }
        for (_, ids) in &gs {
            assert!(presence.contains(&ids.id(now)));
            assert!(presence.contains(&ids.id(now - 1)));
            assert!(!presence.contains(&ids.id(now - 2)));
        }
        assert!(stale.iter().all(|s| !wanted.contains(s)));
        // A day later, today's presence id is yesterday's: overlap.
        let tomorrow = presence_ids_for(gs.iter().map(|(_, i)| i), now + 1);
        assert!(presence.iter().any(|p| tomorrow.contains(p)));
        assert_ne!(presence, tomorrow);
    }
}
