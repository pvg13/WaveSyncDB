//! Peer discovery, sync initiation, and mDNS handling.

use super::*;

impl EngineRunner {
    pub(super) async fn sync_all_known_peers(&mut self) {
        // Refresh local_db_version from DB before syncing, in case spawned tasks
        // (apply_remote_changeset) have incremented it since we last checked.
        // Refresh each group's local_db_version from its cache.
        for g in self.groups.values_mut() {
            // Never lower it: the advertised version only moves forward.
            g.local_db_version = g
                .db_version_cache
                .load(std::sync::atomic::Ordering::Acquire)
                .max(g.local_db_version);
        }

        let peer_ids: Vec<libp2p::PeerId> = self
            .peers
            .keys()
            .filter(|p| !self.infrastructure_peers.contains(p))
            // Reconcile-capable peers (#82) are kept in sync by the digest +
            // bucket exchange instead, so skip the periodic version-vector for
            // them — otherwise the relay would carry a redundant whole-range
            // resend every tick. Peers not (yet) known reconcile-capable still
            // get the version-vector as the fallback / initial path.
            .filter(|p| !self.reconcile_capable.contains(p))
            .cloned()
            .collect();
        let topics: Vec<String> = self.groups.keys().cloned().collect();
        for topic in &topics {
            for peer_id in &peer_ids {
                self.initiate_sync_for_peer(*peer_id, topic);
            }
        }
    }

    /// Send a version-vector sync request to `peer_id` for the group identified
    /// by `effective_topic`. No-op if the group is gone, the peer is infra, or
    /// it's already pending/rejected for that group.
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(peer = %peer_id, topic = %short_topic(effective_topic))
    )]
    pub(super) fn initiate_sync_for_peer(
        &mut self,
        peer_id: libp2p::PeerId,
        effective_topic: &str,
    ) {
        if self.infrastructure_peers.contains(&peer_id) {
            return;
        }

        // Pull the group's scalars into locals so the group borrow ends before
        // we touch the swarm (borrow-split).
        let (my_db_version, their_last_db_version, site_id, topic, group_key) = {
            let Some(g) = self.groups.get(effective_topic) else {
                return;
            };
            // Skip only if a *recent* request is still in flight. A stale entry
            // (response presumably lost) no longer blocks a re-request.
            let fresh_pending = g
                .pending_sync_peers
                .get(&peer_id)
                .is_some_and(|sent| sent.elapsed() < crate::engine::PENDING_SYNC_STALE);
            if fresh_pending || g.is_rejected(&peer_id) {
                return;
            }
            (
                g.local_db_version,
                g.peer_db_versions.get(&peer_id).copied().unwrap_or(0),
                g.site_id,
                g.topic_name.clone(),
                g.group_key.clone(),
            )
        };

        tracing::info!(
            my_db_version,
            your_last_db_version = their_last_db_version,
            peer = %peer_id,
            topic = %short_topic(effective_topic),
            "requesting version vector sync"
        );

        let mut req = SyncRequest::VersionVector {
            my_db_version,
            your_last_db_version: their_last_db_version,
            site_id,
            topic,
            hmac: None,
        };

        if let Some(ref gk) = group_key {
            // Serialize with hmac: None, compute MAC, then set hmac
            if let Ok(bytes) = serde_json::to_vec(&req) {
                let tag = gk.mac(&bytes);
                if let SyncRequest::VersionVector { ref mut hmac, .. } = req {
                    *hmac = Some(tag);
                }
                // Unsigned mode never reaches this branch — see the
                // identity-announce sign site for the same caveat.
                self.record_wire_bytes(&peer_id, bytes.len() as u64, false);
            }
        }

        let _req_id = self
            .swarm
            .behaviour_mut()
            .snapshot
            .send_request(&peer_id, req);
        self.diagnostics
            .catchup_rounds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(g) = self.groups.get_mut(effective_topic) {
            g.pending_sync_peers
                .insert(peer_id, tokio::time::Instant::now());
        }
    }

    pub(super) fn handle_mdns(&mut self, event: mdns::Event) {
        match event {
            mdns::Event::Discovered(list) => {
                // mDNS often produces multiple addresses for the same peer-id
                // in one event (each network interface that responded). Count
                // each *peer* once, not each address.
                let mut counted_peers = std::collections::HashSet::new();
                for (peer_id, multiaddr) in list {
                    if counted_peers.insert(peer_id) {
                        self.diagnostics
                            .mdns_discoveries
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    // Never re-add peers rejected by EVERY local group (a peer
                    // rejected by one group may still be valid for another).
                    if !self.groups.is_empty()
                        && self.groups.values().all(|g| g.is_rejected(&peer_id))
                    {
                        continue;
                    }
                    // Skip dial and address update if already tracked and connected —
                    // avoids duplicate dials from multi-address mDNS discovery
                    // (TCP+QUIC × multiple IPs), but still allow sync initiation below
                    if self.peers.contains_key(&peer_id) && self.swarm.is_connected(&peer_id) {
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
                    tracing::info!("Discovered peer {peer_id} at {multiaddr}");
                    // A peer announced on the LAN via mDNS is reachable directly;
                    // mark it so we suppress relay-circuit dials to it (prefer the
                    // closer, more reliable LAN path — and avoid a circuit during
                    // the window before the direct connection establishes).
                    if addr_is_lan(&multiaddr) {
                        self.lan_peers.insert(peer_id);
                    }
                    // Dial if not currently connected (handles both new peers and reconnections
                    // after network disruption where the peer is still in self.peers but the
                    // TCP/QUIC connection is dead). The LAN path is deliberately NOT gated by
                    // `dialing_peers` or the dial backoff: mDNS reports several addresses per
                    // peer (TCP+QUIC × interfaces) and libp2p races them, so de-duping here
                    // would dial only the first (possibly unreachable) address and skip the
                    // rest. mDNS is also not a storm vector — the backoff that guards the
                    // relay/circuit paths is not needed for fast, local LAN reconnects.
                    if !self.swarm.is_connected(&peer_id) {
                        match self.swarm.dial(multiaddr.clone()) {
                            Ok(()) => {
                                self.diagnostics
                                    .peer_dial_attempts
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                            Err(e) => {
                                tracing::warn!("Failed to dial peer {peer_id}: {e}");
                            }
                        }
                    }
                    self.peers.insert(peer_id, multiaddr.clone());

                    self.emit_network_event(crate::network_status::NetworkEvent::PeerConnected(
                        crate::network_status::PeerInfo {
                            peer_id: crate::network_status::PeerId(peer_id.to_string()),
                            address: multiaddr.to_string(),
                            db_version: self
                                .default_group()
                                .peer_db_versions
                                .get(&peer_id)
                                .copied(),
                            is_bootstrap: self.bootstrap_peers.contains(&peer_id),
                            is_group_member: false,
                            app_id: None,
                            via_relay: self.peer_via_relay.get(&peer_id).copied().unwrap_or(false),
                            bytes_in: 0,
                            bytes_out: 0,
                            last_synced_at_ms: None,
                            last_converged_at_ms: None,
                            sync_rtt_ms: None,
                            unacked_pushes: 0,
                            oldest_unacked_push_age_ms: None,
                        },
                    ));
                    self.update_network_status();

                    // Register peer and update last_seen. The peer-address cache
                    // is node-level today; tracked in the default group's DB
                    // (making it truly node-level is a multi-group follow-up).
                    let db = self.default_group().db.clone();
                    let peer_str = peer_id.to_string();
                    tokio::spawn(async move {
                        let _ = peer_tracker::update_last_seen(&db, &peer_str).await;
                    });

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
                    }
                }
            }
            mdns::Event::Expired(list) => {
                for (peer_id, multiaddr) in list {
                    tracing::debug!("Expired peer {peer_id} at {multiaddr}");
                    self.peers.remove(&peer_id);
                    // No longer seen on the LAN — drop the LAN-preference marker
                    // so the relay path becomes available again if needed.
                    self.lan_peers.remove(&peer_id);
                    for g in self.groups.values_mut() {
                        g.pending_sync_peers.remove(&peer_id);
                        g.verified_peers.remove(&peer_id);
                    }
                    self.peer_identities.remove(&peer_id);
                    self.emit_network_event(crate::network_status::NetworkEvent::PeerDisconnected(
                        crate::network_status::PeerId(peer_id.to_string()),
                    ));
                    self.update_network_status();
                }
            }
        }
    }

    /// Dial peers named by connection hints (see [`crate::hints::PeerHints`]).
    ///
    /// Hints are untrusted: dialing only opens a Noise-authenticated
    /// connection, and the peer syncs nothing until it passes the group HMAC
    /// check like any other. Every hinted address goes into `wanted_peers`,
    /// so the reconnect sweep retries the peer with the usual per-peer
    /// backoff (and dials hinted circuits through any relay we hold); the
    /// direct addresses are also dialed right away.
    pub(super) fn dial_peer_hints(&mut self, peers: Vec<(libp2p::PeerId, Vec<libp2p::Multiaddr>)>) {
        const MAX_HINTED_ADDRS: usize = 12;
        let tcp_enabled = self.config.tcp_enabled;
        for (pid, addrs) in peers {
            if pid == self.local_peer_id || self.infrastructure_peers.contains(&pid) {
                continue;
            }
            let addrs: Vec<libp2p::Multiaddr> = addrs
                .into_iter()
                .filter(|a| super::uses_native_transport(a, tcp_enabled))
                .take(MAX_HINTED_ADDRS)
                .collect();
            if addrs.is_empty() {
                continue;
            }
            let wanted = self.wanted_peers.entry(pid).or_default();
            for a in &addrs {
                if !wanted.contains(a) {
                    wanted.push(a.clone());
                }
            }
            wanted.truncate(MAX_HINTED_ADDRS * 2);
            self.clear_dial_backoff(&pid);
            let direct: Vec<libp2p::Multiaddr> = addrs
                .into_iter()
                .filter(|a| !crate::peer_addrs::is_circuit_addr(a))
                .collect();
            if direct.is_empty()
                || self.swarm.is_connected(&pid)
                || self.dialing_peers.contains(&pid)
            {
                continue;
            }
            tracing::info!(
                "Dialing hinted peer {pid} with {} address(es): {direct:?}",
                direct.len()
            );
            let opts = libp2p::swarm::dial_opts::DialOpts::peer_id(pid)
                .addresses(direct)
                .build();
            match self.swarm.dial(opts) {
                Ok(()) => {
                    self.diagnostics
                        .peer_dial_attempts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.dialing_peers.insert(pid);
                }
                Err(e) => tracing::debug!("Hinted dial of {pid} failed to start: {e}"),
            }
        }
    }

    /// Pre-dial peers from the local address cache (#29). Called once at
    /// engine startup, after `listen_on` and bootstrap-peer dials, before
    /// the main event loop begins.
    ///
    /// **Why this matters.** Without the cache, cold-start sync waits for
    /// at least one of mDNS (~1s on LAN), rendezvous discovery (round-trip
    /// to the rendezvous server), or the relay's `AnnouncePresence` →
    /// `PeerList` round-trip — typically 1–10s on cellular. With the
    /// cache, the dial is in flight before the swarm even processes its
    /// first event. libp2p races the cached path against discovery and
    /// keeps whichever connection completes first; failures bump the
    /// per-row `fail_count` (recorded in `OutgoingConnectionError`) and
    /// drop out of the next start's load via `MAX_FAIL_COUNT`.
    ///
    /// Errors are intentionally swallowed at debug level: this is a
    /// best-effort optimisation, not part of the connectivity contract.
    pub(super) async fn predial_cached_addrs(&mut self) {
        // Tunables. Max age is 7 days (after a week of not seeing a
        // peer, its address is most likely stale anyway); fail cap is
        // 10 (matches a rough "circuit-breaker open" threshold used by
        // gRPC / Envoy for outlier detection).
        const MAX_AGE_SECS: u64 = 7 * 24 * 60 * 60;
        const MAX_FAIL_COUNT: u32 = 10;

        // The peer-address cache is node-level today; tracked in the default
        // group's DB (making it truly node-level is a multi-group follow-up).
        // Clone the handle so the group borrow ends before we touch the swarm.
        let db = self.default_group().db.clone();

        // Opportunistic GC. Cheap and only runs once per engine lifetime,
        // so we don't bother throttling it.
        if let Err(e) = crate::peer_addrs::gc(&db, MAX_AGE_SECS, MAX_FAIL_COUNT).await {
            tracing::debug!("peer_addrs::gc failed: {e}");
        }

        // Ranked per peer: direct addresses (global, then LAN, then
        // loopback) before circuits, never-failed before failed, bounded
        // per peer. See `peer_addrs::load_ranked`.
        let cached = match crate::peer_addrs::load_ranked(
            &db,
            MAX_AGE_SECS,
            MAX_FAIL_COUNT,
            crate::peer_addrs::MAX_ADDRS_PER_PEER,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!("peer_addrs::load_ranked failed: {e}");
                return;
            }
        };

        if cached.is_empty() {
            tracing::debug!("peer_addrs cache empty — no cold-start pre-dials");
            return;
        }

        // Relays a cached circuit may go through: the configured relay and
        // its fallbacks. A circuit via any other relay can't be dialed (we
        // never connect to that relay), so it is skipped.
        let known_relays: std::collections::HashSet<libp2p::PeerId> = self
            .config
            .relay_server
            .iter()
            .chain(self.config.relay_fallbacks.iter())
            .filter_map(|a| match a.iter().last() {
                Some(libp2p::multiaddr::Protocol::P2p(pid)) => Some(pid),
                _ => None,
            })
            .collect();

        tracing::info!(
            "Pre-dialing from {} cached peer address(es) of the previous session",
            cached.len()
        );
        // Budget for the address-only pre-dials below. Each one holds a slot
        // of the swarm's pending-outgoing limit (10) until it connects or its
        // handshake times out (~5s for a stale address), and a full limit
        // makes libp2p DENY every other dial meanwhile — mDNS discoveries and
        // relay introductions included. So only the best couple of direct
        // addresses per peer are pre-dialed here, with a global cap that
        // leaves headroom; every cached address still goes into
        // `wanted_peers`, whose reconnect sweep (first tick right after
        // startup) dials all of a peer's addresses in one pending slot.
        const MAX_PREDIALS: usize = 6;
        const MAX_PREDIALS_PER_PEER: usize = 2;
        let mut predials = 0usize;
        let mut per_peer: std::collections::HashMap<libp2p::PeerId, usize> =
            std::collections::HashMap::new();
        for entry in cached {
            let Ok(pid) = entry.peer_id.parse::<libp2p::PeerId>() else {
                continue;
            };
            // Skip relays (their dial goes through `try_dial_relay` and we
            // don't want a second uncoordinated path competing with the
            // reservation state machine) and ourselves.
            if known_relays.contains(&pid) || pid == self.local_peer_id {
                continue;
            }
            let addr = entry.multiaddr;
            if !super::uses_native_transport(&addr, self.config.tcp_enabled) {
                continue;
            }

            let relay = crate::peer_addrs::circuit_relay_peer(&addr);
            if crate::peer_addrs::is_circuit_addr(&addr)
                && !relay.is_some_and(|r| known_relays.contains(&r))
            {
                continue;
            }

            // Remember the peer for the reconnect sweep regardless of how
            // the pre-dial below goes — cached peers are topic members we
            // should keep trying to reach (N14). Ranked order is kept.
            self.wanted_peers.entry(pid).or_default().push(addr.clone());

            if relay.is_some() {
                // Hold circuit dials until the relay connection exists —
                // issued now they are CANCELED (not queued) by the relay
                // client, and the failure starts the dial backoff that
                // suppresses the introduction dial arriving right after
                // relay connect (N14).
                self.deferred_circuit_predials.push(addr);
                continue;
            }

            let n = per_peer.entry(pid).or_default();
            if predials >= MAX_PREDIALS || *n >= MAX_PREDIALS_PER_PEER {
                continue;
            }
            *n += 1;
            predials += 1;

            // Address-only dial (no peer id), as before: a failure carries no
            // peer id, so it does not start the peer's dial backoff, and it
            // does not occupy libp2p's per-peer "already dialing" slot, so a
            // relay introduction arriving meanwhile still dials at once.
            match self.swarm.dial(addr.clone()) {
                Ok(()) => {
                    self.diagnostics
                        .cached_addr_dials
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.diagnostics
                        .peer_dial_attempts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(e) => tracing::debug!("cached pre-dial of {addr} failed: {e}"),
            }
        }
    }

    /// Write the identify-reported listen addresses of `peer` to the address
    /// cache. Called once `peer` has proven membership of one of our groups
    /// (its sync request or push passed the group's checks), so an arbitrary
    /// peer that merely connects can't plant dial targets in the cache.
    /// Cheap when there is nothing pending (one map lookup), which is the
    /// common case: addresses are flushed once per identify exchange.
    ///
    /// The first proof on a connection also pushes our own identify info to
    /// the peer, once. The identify exchange at connect time races the
    /// listen-address flood of a just-started engine: libp2p caps identify
    /// streams per connection and drops the excess, so the peer may never
    /// have received our complete listen addresses. One push after the
    /// first sync round trip, when our addresses have settled, fixes that.
    pub(super) fn persist_learned_addrs(&mut self, peer: libp2p::PeerId) {
        if self.member_peers.insert(peer) {
            self.swarm.behaviour_mut().identify.push([peer]);
        }
        let Some(addrs) = self.learned_listen_addrs.remove(&peer) else {
            return;
        };
        let learned: Vec<(libp2p::Multiaddr, crate::peer_addrs::AddrKind)> = addrs
            .into_iter()
            .map(|a| {
                let kind = if crate::peer_addrs::is_circuit_addr(&a) {
                    crate::peer_addrs::AddrKind::Circuit
                } else {
                    crate::peer_addrs::AddrKind::Listen
                };
                (a, kind)
            })
            .collect();
        let db = self.default_group().db.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            if let Err(e) = crate::peer_addrs::record_learned(&db, &peer_str, &learned, false).await
            {
                tracing::debug!("peer_addrs::record_learned (identify) failed: {e}");
            }
        });
    }

    pub(super) fn trigger_rediscovery(&mut self) {
        if !self.mdns_enabled {
            tracing::debug!("mDNS rediscovery skipped: mDNS disabled at runtime");
            return;
        }
        tracing::info!("Triggering mDNS rediscovery");
        match mdns::tokio::Behaviour::new(self.config.mdns_config(), self.local_peer_id) {
            Ok(new_mdns) => {
                self.swarm.behaviour_mut().mdns =
                    libp2p::swarm::behaviour::toggle::Toggle::from(Some(new_mdns));
            }
            Err(e) => tracing::warn!("mDNS unavailable during rediscovery: {e}"),
        }
    }

    /// Toggle mDNS at runtime. Idempotent: a no-op when the requested
    /// state already matches `self.mdns_enabled`.
    ///
    /// When enabling, builds a fresh mDNS behaviour with the configured
    /// query interval / TTL and swaps it into the swarm — the next query
    /// goes out on the next mDNS tick.
    ///
    /// When disabling, replaces the mDNS slot with `Toggle::from(None)`.
    /// Existing mDNS-discovered peer connections are intentionally NOT
    /// torn down: they're already authenticated swarm peers and the
    /// rejection on disable would surprise apps that toggle mid-session
    /// to stop *future* announcements while keeping existing sync going.
    pub(super) fn set_mdns_enabled(&mut self, enabled: bool) {
        if self.mdns_enabled == enabled {
            return;
        }
        self.mdns_enabled = enabled;
        if enabled {
            tracing::info!("mDNS enabled at runtime — starting LAN announcements");
            match mdns::tokio::Behaviour::new(self.config.mdns_config(), self.local_peer_id) {
                Ok(new_mdns) => {
                    self.swarm.behaviour_mut().mdns =
                        libp2p::swarm::behaviour::toggle::Toggle::from(Some(new_mdns));
                }
                Err(e) => tracing::warn!("mDNS unavailable on enable: {e}"),
            }
        } else {
            tracing::info!("mDNS disabled at runtime — stopping LAN announcements");
            self.swarm.behaviour_mut().mdns = libp2p::swarm::behaviour::toggle::Toggle::from(None);
        }
    }
}
