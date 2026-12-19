//! Engine-wide diagnostics counters.
//!
//! Engine code increments [`Counters`] (via the `Arc<Counters>` shared with
//! `WaveSyncDbInner`); applications read [`Snapshot`]s via
//! [`WaveSyncDb::diagnostics`](crate::WaveSyncDb::diagnostics).
//!
//! ## Why this exists
//!
//! Network-level bug-hunting at the libp2p layer is hard without
//! quantitative state. Concretely: PR #25 was about a circuit-relay
//! reservation storm that produced 19+ `ReservationReqAccepted` events
//! within 1s of pairing, but with no in-engine signal we caught it only
//! by reading the relay log line by line. With these counters the same
//! bug becomes a single comparison: `circuit_reservation_attempts`
//! before vs. after a code change. See [issue #27] for the broader
//! rationale.
//!
//! ## Why atomic counters
//!
//! The engine task increments from one thread; UI / debug-panel /
//! Dioxus-hook readers run on others. Keeping the storage in
//! [`AtomicU64`] makes a snapshot a sequence of `Relaxed` loads — no
//! lock acquisition on the hot path — and removes the risk of a slow
//! reader blocking the engine event loop. The snapshot is a *consistent
//! enough* view for human/UI consumption (each counter is read
//! atomically; cross-counter consistency is not guaranteed and not
//! needed for the use case).
//!
//! ## What this is **not**
//!
//! * Not a Prometheus / OpenTelemetry exporter — counters live only in
//!   memory; an exporter is a follow-up if we ever ship a server-mode
//!   build (see issue #27 non-goals).
//! * Not retained across engine restarts; the snapshot reflects the
//!   current process's lifetime.
//! * [`PeerHealthStore`] tracks the per-peer substrate (bytes, sync/converge
//!   timestamps, catch-up RTT), wired at every HMAC sign/verify site plus the
//!   sync-applied / converged / PushAck call sites in the engine, and mirrored
//!   onto [`crate::network_status::PeerInfo`] in `update_network_status`.
//!
//! [issue #27]: https://github.com/pvg13/WaveSyncDB/issues/27

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use libp2p::PeerId;
use serde::{Deserialize, Serialize};

/// Upper bounds (inclusive, milliseconds) for the sync-RTT histogram
/// buckets. Each observation increments exactly ONE bucket — the smallest
/// threshold it is <= (overflow → the `+Inf` bucket, encoded as `u64::MAX`).
/// To get Prometheus-style cumulative 'le' counts, sum buckets 0..=i.
const RTT_BUCKETS_MS: [u64; 13] = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000];

/// `RTT_BUCKETS_MS` buckets plus one implicit `+Inf` overflow bucket.
const RTT_BUCKET_COUNT: usize = RTT_BUCKETS_MS.len() + 1;

/// Current unix-epoch time in milliseconds. Display/diagnostics only —
/// never an input to conflict resolution, which stays fully deterministic
/// on `(col_version, value_bytes, site_id)`.
pub(crate) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Atomic counters incremented by the engine task. Cloned via `Arc` between
/// the engine and the owning [`WaveSyncDb`](crate::WaveSyncDb).
#[derive(Default, Debug)]
pub(crate) struct Counters {
    /// `swarm.listen_on(<relay>/p2p-circuit)` calls that the engine
    /// actually issued (not the ones short-circuited by
    /// `try_listen_on_circuit`'s idempotency guard from PR #25).
    pub circuit_reservation_attempts: AtomicU64,
    /// `relay::client::Event::ReservationReqAccepted` events the engine
    /// observed, including renewals. Pre-PR-#25 a single pairing emitted
    /// 19+ of these in a 1s burst — a healthy run shows 1 + the
    /// proactive-renewal cadence.
    pub circuit_reservations_accepted: AtomicU64,

    /// `swarm.dial` calls the engine routed through `try_dial_relay`,
    /// `dial_introduced_peer`, mDNS dial, or rendezvous dial — counts
    /// *attempts*, not unique peers.
    pub peer_dial_attempts: AtomicU64,
    /// `SwarmEvent::ConnectionEstablished` events for non-infrastructure
    /// peers. The ratio of `peer_dial_successes / peer_dial_attempts` is
    /// the per-engine dial-success rate (under 50% on most NAT pairs is
    /// expected and acceptable; under 5% indicates a real problem).
    pub peer_dial_successes: AtomicU64,
    /// `SwarmEvent::OutgoingConnectionError` for non-infrastructure peers.
    /// Most of these are routine (transport not supported, peer behind
    /// symmetric NAT); a sustained spike is a discovery-layer bug.
    pub peer_dial_failures: AtomicU64,

    /// Distinct peer-id discoveries via the mDNS `Discovered` event.
    /// Counts peer-id arrivals, not address arrivals — multiple addresses
    /// for the same peer in one mDNS query increment this once.
    pub mdns_discoveries: AtomicU64,
    /// Peer introductions returned by the relay in a `PushResponse::PeerList`
    /// (i.e. peers that were on the topic when *we* announced presence).
    /// Pre-introduction-dedup the same peer could be counted N times per
    /// announce cycle if it had N addresses; post-fix this counts unique
    /// peer-ids.
    pub peerlist_introductions: AtomicU64,
    /// Peer introductions delivered via `PushRequest::PeerJoined`
    /// (i.e. someone joined the topic *after* we announced).
    pub peerjoined_introductions: AtomicU64,

    /// `swarm.dial` calls fired from the cached-peer-addresses cache at
    /// engine startup (see [`crate::peer_addrs`]). The success path is
    /// already counted in `peer_dial_successes` via `ConnectionEstablished`;
    /// this counter quantifies how much faster cold-start ought to be on
    /// runs with a warm cache.
    pub cached_addr_dials: AtomicU64,

    /// `dcutr::Event` arrivals — TERMINAL upgrade outcomes, not punch
    /// starts. Each event resolves to either a success (counted in
    /// [`Self::dcutr_upgrades_succeeded`]) or a failure; subtraction gives
    /// the failure count. Semantics pinned by the #110 investigation: the
    /// dcutr behaviour retries a failed punch dial internally (each retry
    /// gated on a slow QUIC dial timeout) and only emits its failure event
    /// after exhausting max attempts — so a short observation window over a
    /// punch-impossible NAT (symmetric) legitimately reads 0 here even
    /// while behaviour-level punch attempts are running. A zero is
    /// "no *resolved* upgrades", never proof that DCUtR didn't engage.
    pub dcutr_upgrades_attempted: AtomicU64,
    /// `dcutr::Event` with `Ok(_)` result — successful upgrades from
    /// circuit-relay to a direct peer-to-peer connection. After a
    /// successful upgrade, sync traffic flows direct and the relay stops
    /// being on the data path. The ratio
    /// `dcutr_upgrades_succeeded / dcutr_upgrades_attempted` tracks how
    /// often hole-punching wins under the network conditions the engine
    /// is actually facing — typically ~70% on mixed home / office NATs,
    /// ~10–30% on cellular (carrier-grade NAT defeats hole punching).
    pub dcutr_upgrades_succeeded: AtomicU64,

    /// `ConnectionEstablished` for a non-infrastructure peer whose remote
    /// address is a circuit-relay address (`/.../p2p-circuit/...`) — i.e. the
    /// connection (and any data over it) is being carried by the relay server,
    /// which costs relay bandwidth/infrastructure. A DCUtR upgrade later
    /// establishes a separate *direct* connection (counted in
    /// [`Self::direct_connections_established`]); comparing the two against
    /// [`Self::dcutr_upgrades_succeeded`] shows how much traffic the relay is
    /// actually carrying vs. how often peers move off it.
    pub relayed_connections_established: AtomicU64,
    /// `ConnectionEstablished` for a non-infrastructure peer over a direct
    /// (non-circuit) address — the relay is not on the data path for it.
    pub direct_connections_established: AtomicU64,

    /// Reconcile-digest exchanges (#82) that *proved* convergence — the peer
    /// returned a digest equal to ours, so the two databases are byte-identical
    /// for that group. This is the convergence signal the version-vector
    /// catch-up cannot provide (matching `db_version` is height, not equality).
    pub reconcile_converged: AtomicU64,
    /// Reconcile-digest exchanges that found a mismatch — the peers differ and
    /// the version-vector catch-up is relied on to transfer the diff.
    pub reconcile_diverged: AtomicU64,
    /// Fan-out pushes re-sent from the pending-push retry set (#81) — a local
    /// changeset that wasn't confirmed delivered by its initial real-time push
    /// and got redelivered on the short retry cadence. Steady state is 0; a
    /// rising count means real-time pushes are being dropped (slow/lossy peers).
    pub pending_pushes_redelivered: AtomicU64,
    /// Relay-carried (circuit) connections we proactively closed once a direct
    /// path to the same peer came up (#84 DERP demotion). Each increment is a
    /// peer whose steady-state data moved off the paid relay onto a direct
    /// connection. Read alongside `relayed_connections_established` to see how
    /// much relay traffic the demotion is shedding.
    pub relay_connections_demoted: AtomicU64,

    /// Wire bytes sent to peers over a circuit-relay connection. Counted at
    /// the HMAC-sign call sites, which already run `serde_json::to_vec` on
    /// every outbound message — `bytes.len()` there is the wire body size,
    /// so this is free (no extra serialization).
    pub relay_bytes_out: AtomicU64,
    /// Wire bytes received from peers over a circuit-relay connection.
    pub relay_bytes_in: AtomicU64,
    /// Wire bytes sent to peers over a direct (non-relay) connection.
    pub direct_bytes_out: AtomicU64,
    /// Wire bytes received from peers over a direct (non-relay) connection.
    pub direct_bytes_in: AtomicU64,

    /// Relay-mailbox entries drained (fetched, decrypted, applied) across all
    /// groups. The durability path's delivery counter — rises on wakes that
    /// caught up from the relay's store rather than from a live peer.
    pub mailbox_entries_drained: AtomicU64,
    /// Times a mailbox fetch proved the local cursor's continuation was gone
    /// (entries aged out / evicted, or the relay log was reset) and the
    /// engine fell back to a full version-vector reconcile for the group.
    /// Steady state is 0; a rising count means peers are offline longer than
    /// the relay's mailbox TTL (or the relay store was wiped).
    pub mailbox_gap_fallbacks: AtomicU64,
    /// Mailbox appends skipped by the ack-threshold dial (#107): every
    /// eligible peer acked the push inside the window, so the changeset was
    /// never sent to the relay. The dial's savings counter — with the dial
    /// on and a healthy overlapping fleet this should track the write rate
    /// while `relay_bytes_out` stays flat.
    pub mailbox_appends_skipped: AtomicU64,

    /// Catch-up (version-vector) rounds initiated: one per `VersionVector`
    /// request sent to a peer (#88). RBSR reconcile rounds are counted
    /// separately (`reconcile_converged`/`reconcile_diverged`); this is the
    /// plain VV catch-up cadence — discovery-triggered plus the periodic
    /// tick.
    pub catchup_rounds: AtomicU64,
    /// Catch-up responses whose changes were durably applied (#88): a
    /// `ChangesetResponse` that committed. The delivery half of
    /// `catchup_rounds` — a rising initiate count with a flat applied count
    /// means catch-up is asking but never landing (drops, HMAC failures, or
    /// nothing new to fetch).
    pub catchup_responses_applied: AtomicU64,
    /// Times a secondary relay was promoted to primary because the primary
    /// dropped while the secondary held a connection (multi-homing
    /// failover; see `with_max_active_relays`).
    pub relay_failovers: AtomicU64,
    /// AutoNAT v2 dial-back probes this node answered for other peers
    /// (only with `with_autonat_server(true)`).
    pub autonat_probes_served: AtomicU64,
    /// Peer-exchange requests this node answered for group members.
    pub pex_requests_served: AtomicU64,
    /// Addresses learned from other members over peer exchange (after
    /// validation).
    pub pex_addrs_learned: AtomicU64,
    /// Member relay (server side): reservations admitted for verified
    /// members.
    pub member_relay_reservations_accepted: AtomicU64,
    /// Member relay (server side): circuits admitted for verified members.
    pub member_relay_circuits_accepted: AtomicU64,
    /// Member relay (server side): reservation or circuit requests refused
    /// because the peer is not a verified group member.
    pub member_relay_requests_denied: AtomicU64,
    /// Member relay (client side): circuit reservations a member relay
    /// accepted for us.
    pub member_relay_reservations_held: AtomicU64,

    /// Per-bucket counts for catch-up (version-vector) round-trip latency.
    /// Each observation increments exactly ONE bucket — the smallest threshold
    /// it is <=. To get Prometheus-style cumulative 'le' counts, sum buckets 0..=i.
    /// See [`Counters::observe_sync_rtt`] and [`RTT_BUCKETS_MS`].
    pub sync_rtt_buckets: [AtomicU64; RTT_BUCKET_COUNT],
}

impl Counters {
    /// Record a catch-up (version-vector) round-trip time into the
    /// histogram. Linear scan over the 13 thresholds — cheap at this
    /// message rate and keeps the bucket boundaries readable as a flat
    /// array literal rather than a binary-search table.
    pub(crate) fn observe_sync_rtt(&self, ms: u64) {
        let idx = RTT_BUCKETS_MS
            .iter()
            .position(|&le| ms <= le)
            .unwrap_or(RTT_BUCKET_COUNT - 1);
        self.sync_rtt_buckets[idx].fetch_add(1, Ordering::Relaxed);
    }

    /// Render the bucket counters as `(le_ms, count)` pairs, `u64::MAX`
    /// marking the `+Inf` overflow bucket.
    fn sync_rtt_histogram(&self) -> Vec<(u64, u64)> {
        let mut hist: Vec<(u64, u64)> = RTT_BUCKETS_MS
            .iter()
            .zip(self.sync_rtt_buckets.iter())
            .map(|(&le, count)| (le, count.load(Ordering::Relaxed)))
            .collect();
        hist.push((
            u64::MAX,
            self.sync_rtt_buckets[RTT_BUCKET_COUNT - 1].load(Ordering::Relaxed),
        ));
        hist
    }

    /// Read every counter into a [`Snapshot`]. `Relaxed` ordering: each
    /// counter is read atomically but cross-counter consistency is not
    /// guaranteed (and not needed for human/UI consumption).
    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot {
            circuit_reservation_attempts: self.circuit_reservation_attempts.load(Ordering::Relaxed),
            circuit_reservations_accepted: self
                .circuit_reservations_accepted
                .load(Ordering::Relaxed),
            peer_dial_attempts: self.peer_dial_attempts.load(Ordering::Relaxed),
            peer_dial_successes: self.peer_dial_successes.load(Ordering::Relaxed),
            peer_dial_failures: self.peer_dial_failures.load(Ordering::Relaxed),
            mdns_discoveries: self.mdns_discoveries.load(Ordering::Relaxed),
            peerlist_introductions: self.peerlist_introductions.load(Ordering::Relaxed),
            peerjoined_introductions: self.peerjoined_introductions.load(Ordering::Relaxed),
            cached_addr_dials: self.cached_addr_dials.load(Ordering::Relaxed),
            dcutr_upgrades_attempted: self.dcutr_upgrades_attempted.load(Ordering::Relaxed),
            dcutr_upgrades_succeeded: self.dcutr_upgrades_succeeded.load(Ordering::Relaxed),
            relayed_connections_established: self
                .relayed_connections_established
                .load(Ordering::Relaxed),
            direct_connections_established: self
                .direct_connections_established
                .load(Ordering::Relaxed),
            reconcile_converged: self.reconcile_converged.load(Ordering::Relaxed),
            reconcile_diverged: self.reconcile_diverged.load(Ordering::Relaxed),
            pending_pushes_redelivered: self.pending_pushes_redelivered.load(Ordering::Relaxed),
            relay_connections_demoted: self.relay_connections_demoted.load(Ordering::Relaxed),
            relay_bytes_out: self.relay_bytes_out.load(Ordering::Relaxed),
            relay_bytes_in: self.relay_bytes_in.load(Ordering::Relaxed),
            direct_bytes_out: self.direct_bytes_out.load(Ordering::Relaxed),
            direct_bytes_in: self.direct_bytes_in.load(Ordering::Relaxed),
            mailbox_entries_drained: self.mailbox_entries_drained.load(Ordering::Relaxed),
            mailbox_gap_fallbacks: self.mailbox_gap_fallbacks.load(Ordering::Relaxed),
            mailbox_appends_skipped: self.mailbox_appends_skipped.load(Ordering::Relaxed),
            catchup_rounds: self.catchup_rounds.load(Ordering::Relaxed),
            catchup_responses_applied: self.catchup_responses_applied.load(Ordering::Relaxed),
            relay_failovers: self.relay_failovers.load(Ordering::Relaxed),
            autonat_probes_served: self.autonat_probes_served.load(Ordering::Relaxed),
            pex_requests_served: self.pex_requests_served.load(Ordering::Relaxed),
            pex_addrs_learned: self.pex_addrs_learned.load(Ordering::Relaxed),
            member_relay_reservations_accepted: self
                .member_relay_reservations_accepted
                .load(Ordering::Relaxed),
            member_relay_circuits_accepted: self
                .member_relay_circuits_accepted
                .load(Ordering::Relaxed),
            member_relay_requests_denied: self.member_relay_requests_denied.load(Ordering::Relaxed),
            member_relay_reservations_held: self
                .member_relay_reservations_held
                .load(Ordering::Relaxed),
            sync_rtt_histogram: self.sync_rtt_histogram(),
        }
    }
}

/// Read-only snapshot of the engine's diagnostics counters.
///
/// Obtained via [`WaveSyncDb::diagnostics`](crate::WaveSyncDb::diagnostics).
/// Each field is a monotonically-increasing count over the engine's
/// lifetime — to derive a rate, sample twice and divide by elapsed time.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Snapshot {
    pub circuit_reservation_attempts: u64,
    pub circuit_reservations_accepted: u64,
    pub peer_dial_attempts: u64,
    pub peer_dial_successes: u64,
    pub peer_dial_failures: u64,
    pub mdns_discoveries: u64,
    pub peerlist_introductions: u64,
    pub peerjoined_introductions: u64,
    pub cached_addr_dials: u64,
    pub dcutr_upgrades_attempted: u64,
    pub dcutr_upgrades_succeeded: u64,
    pub relayed_connections_established: u64,
    pub direct_connections_established: u64,
    pub reconcile_converged: u64,
    pub reconcile_diverged: u64,
    pub pending_pushes_redelivered: u64,
    pub relay_connections_demoted: u64,

    /// Cumulative bytes in each channel (relay vs. direct, sent vs. received).
    ///
    /// Counts HMAC-covered message bodies measured at sign/verify time — slightly
    /// under the actual wire size (framing and the MAC field itself are excluded),
    /// and small unit-variant acks (PushAck/IdentityAck) are not counted. Groups
    /// running without a passphrase sign nothing, so these stay near zero there and
    /// [`relay_traffic_ratio()`](Snapshot::relay_traffic_ratio) returns `None`.
    ///
    /// New fields default on deserialize so a snapshot serialized before
    /// they existed still parses (e.g. a persisted diagnostics dump, or an
    /// e2e client mid-upgrade).
    #[serde(default)]
    pub relay_bytes_out: u64,
    #[serde(default)]
    pub relay_bytes_in: u64,
    #[serde(default)]
    pub direct_bytes_out: u64,
    #[serde(default)]
    pub direct_bytes_in: u64,
    /// See [`Counters::mailbox_entries_drained`].
    #[serde(default)]
    pub mailbox_entries_drained: u64,
    /// See [`Counters::mailbox_gap_fallbacks`].
    #[serde(default)]
    pub mailbox_gap_fallbacks: u64,
    /// See [`Counters::mailbox_appends_skipped`].
    #[serde(default)]
    pub mailbox_appends_skipped: u64,
    /// See [`Counters::catchup_rounds`].
    #[serde(default)]
    pub catchup_rounds: u64,
    /// See [`Counters::catchup_responses_applied`].
    #[serde(default)]
    pub catchup_responses_applied: u64,
    /// See [`Counters::relay_failovers`].
    #[serde(default)]
    pub relay_failovers: u64,
    /// See [`Counters::autonat_probes_served`].
    #[serde(default)]
    pub autonat_probes_served: u64,
    /// See [`Counters::pex_requests_served`].
    #[serde(default)]
    pub pex_requests_served: u64,
    /// See [`Counters::pex_addrs_learned`].
    #[serde(default)]
    pub pex_addrs_learned: u64,
    /// See [`Counters::member_relay_reservations_accepted`].
    #[serde(default)]
    pub member_relay_reservations_accepted: u64,
    /// See [`Counters::member_relay_circuits_accepted`].
    #[serde(default)]
    pub member_relay_circuits_accepted: u64,
    /// See [`Counters::member_relay_requests_denied`].
    #[serde(default)]
    pub member_relay_requests_denied: u64,
    /// See [`Counters::member_relay_reservations_held`].
    #[serde(default)]
    pub member_relay_reservations_held: u64,
    /// Catch-up round-trip-time histogram as `(le_ms, count)` pairs,
    /// `u64::MAX` marking the `+Inf` overflow bucket. Each count is the number
    /// of observations in that bucket. To get Prometheus-style cumulative 'le'
    /// counts, sum the counts from index 0..=i. See [`RTT_BUCKETS_MS`].
    #[serde(default)]
    pub sync_rtt_histogram: Vec<(u64, u64)>,
}

impl Snapshot {
    /// Fraction of total (relay + direct) wire bytes that went over the
    /// circuit relay — the client-facing gauge for #84 DERP-demotion
    /// effectiveness. `None` when no traffic has been counted yet (avoids
    /// a misleading `0.0`, which would read as "all traffic is direct").
    pub fn relay_traffic_ratio(&self) -> Option<f64> {
        let relay = self.relay_bytes_in + self.relay_bytes_out;
        let direct = self.direct_bytes_in + self.direct_bytes_out;
        let total = relay + direct;
        if total == 0 {
            None
        } else {
            Some(relay as f64 / total as f64)
        }
    }
}

/// Per-peer health snapshot returned by [`PeerHealthStore::snapshot_for`].
/// Mirrored onto [`crate::network_status::PeerInfo`] in `update_network_status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PeerHealth {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub last_synced_at_ms: Option<u64>,
    pub last_converged_at_ms: Option<u64>,
    pub sync_rtt_ms: Option<u64>,
}

/// Per-peer health bookkeeping, shared via `Arc` between the engine loop
/// and spawned responder tasks. Several HMAC response-sign sites
/// (`sync_handler.rs`'s version-vector responder among them) run inside
/// `tokio::spawn` with no `&mut self` available, so this has to be a
/// cloneable shared handle rather than `EngineRunner`-private state.
///
/// A `std::sync::Mutex` (not `tokio::sync::Mutex`) is deliberate: every
/// critical section here is a couple of `HashMap` operations with no
/// `.await` inside it, so the lock is held for a bounded, tiny amount of
/// time and never across a suspension point.
#[derive(Debug, Default)]
pub(crate) struct PeerHealthStore(Mutex<HashMap<PeerId, PeerHealth>>);

impl PeerHealthStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Acquire the lock, recovering from poison if needed. This structure
    /// holds diagnostics only; a poisoned lock still contains structurally
    /// valid counters. Health reporting must degrade rather than panic
    /// the engine.
    fn guard(&self) -> std::sync::MutexGuard<'_, HashMap<PeerId, PeerHealth>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Read-only snapshot for one peer; `None` if nothing has been
    /// recorded for it yet (e.g. discovered but never synced).
    pub(crate) fn snapshot_for(&self, peer: &PeerId) -> Option<PeerHealth> {
        self.guard().get(peer).copied()
    }

    /// Record wire bytes transferred with `peer`. `inbound = true` adds to
    /// `bytes_in`, `false` to `bytes_out`. Called from every HMAC sign/verify
    /// site in the engine, alongside the matching `Counters` relay/direct
    /// bucket increment.
    pub(crate) fn record_bytes(&self, peer: &PeerId, n: u64, inbound: bool) {
        let mut guard = self.guard();
        let entry = guard.entry(*peer).or_default();
        if inbound {
            entry.bytes_in += n;
        } else {
            entry.bytes_out += n;
        }
    }

    /// Stamp `peer` as synced right now. Called from four triggers: a
    /// `ChangesetResponse` was applied (including the empty "already up to
    /// date" case), an inbound `Push` was applied, a reconcile-range (RBSR)
    /// apply completed, or a `PushAck` was received from this peer. The first
    /// three route through the shared remote-changeset consumer and are only
    /// stamped once the apply transaction actually commits — a rolled-back
    /// apply must never read as a successful sync.
    ///
    /// Catch-up RTT sampling (a separate measurement, see `record_rtt`) is
    /// peer-keyed rather than (peer, group)-keyed: when a `Response` arrives
    /// from a peer, every group's `pending_sync_peers` entry for that peer is
    /// drained, not just the responding group's. If the same peer had a
    /// catch-up request in flight in more than one group at once, the other
    /// group(s) lose their own RTT sample when their real response later
    /// arrives (nothing left to diff against) — a missed sample, not a
    /// double-counted one.
    pub(crate) fn stamp_synced(&self, peer: &PeerId) {
        let mut guard = self.guard();
        guard.entry(*peer).or_default().last_synced_at_ms = Some(unix_now_ms());
    }

    /// Stamp `peer` as converged right now (its reconcile digest matched
    /// ours — see `Counters::reconcile_converged`).
    pub(crate) fn stamp_converged(&self, peer: &PeerId) {
        let mut guard = self.guard();
        guard.entry(*peer).or_default().last_converged_at_ms = Some(unix_now_ms());
    }

    /// Record the latest catch-up round-trip time observed for `peer`.
    pub(crate) fn record_rtt(&self, peer: &PeerId, rtt_ms: u64) {
        let mut guard = self.guard();
        guard.entry(*peer).or_default().sync_rtt_ms = Some(rtt_ms);
    }

    /// Drop all bookkeeping for `peer`. Call on the final
    /// `PeerDisconnected` (not a transient reconnect) so the map doesn't
    /// grow unboundedly across a long-lived engine's peer churn.
    pub(crate) fn prune(&self, peer: &PeerId) {
        self.guard().remove(peer);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn snapshot_returns_zero_for_fresh_counters() {
        let c = Counters::default();
        // `Snapshot::default()` has an *empty* histogram Vec, but a fresh
        // `Counters` renders one zero-count entry per bucket (including
        // +Inf) — both are "zero traffic", just different shapes. Build
        // the populated-but-zero shape explicitly rather than comparing
        // against `Snapshot::default()`.
        let expected = Snapshot {
            sync_rtt_histogram: RTT_BUCKETS_MS
                .iter()
                .map(|&le| (le, 0))
                .chain(std::iter::once((u64::MAX, 0)))
                .collect(),
            ..Snapshot::default()
        };
        assert_eq!(c.snapshot(), expected);
    }

    #[test]
    fn snapshot_observes_increments_across_threads() {
        let c = Arc::new(Counters::default());
        let mut handles = Vec::new();
        for _ in 0..4 {
            let c = Arc::clone(&c);
            handles.push(std::thread::spawn(move || {
                for _ in 0..1_000 {
                    c.peer_dial_attempts.fetch_add(1, Ordering::Relaxed);
                    c.peer_dial_successes.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let snap = c.snapshot();
        assert_eq!(snap.peer_dial_attempts, 4_000);
        assert_eq!(snap.peer_dial_successes, 4_000);
        // Untouched counters stay zero.
        assert_eq!(snap.mdns_discoveries, 0);
    }

    #[test]
    fn observe_sync_rtt_first_bucket_boundary() {
        let c = Counters::default();
        c.observe_sync_rtt(1);
        let hist = c.snapshot().sync_rtt_histogram;
        assert_eq!(hist.len(), RTT_BUCKET_COUNT);
        assert_eq!(hist[0], (1, 1));
        // Every other bucket, including +Inf, stays untouched.
        assert!(hist[1..].iter().all(|&(_, count)| count == 0));
    }

    #[test]
    fn observe_sync_rtt_overflow_bucket_boundary() {
        let c = Counters::default();
        c.observe_sync_rtt(10_001);
        let hist = c.snapshot().sync_rtt_histogram;
        let (le, count) = *hist.last().unwrap();
        assert_eq!(le, u64::MAX);
        assert_eq!(count, 1);
        // Every finite bucket stays untouched.
        assert!(hist[..hist.len() - 1].iter().all(|&(_, count)| count == 0));
    }

    #[test]
    fn relay_traffic_ratio_none_when_no_traffic_counted() {
        let snap = Snapshot::default();
        assert_eq!(snap.relay_traffic_ratio(), None);
    }

    #[test]
    fn relay_traffic_ratio_computes_fraction() {
        let snap = Snapshot {
            relay_bytes_out: 30,
            direct_bytes_out: 70,
            ..Snapshot::default()
        };
        assert_eq!(snap.relay_traffic_ratio(), Some(0.3));
    }

    #[test]
    fn peer_health_store_roundtrip_and_prune() {
        let store = PeerHealthStore::new();
        let peer = PeerId::random();
        assert_eq!(store.snapshot_for(&peer), None);

        store.record_bytes(&peer, 100, true);
        store.record_bytes(&peer, 50, false);
        store.stamp_synced(&peer);
        store.stamp_converged(&peer);
        store.record_rtt(&peer, 42);

        let health = store.snapshot_for(&peer).expect("peer was recorded");
        assert_eq!(health.bytes_in, 100);
        assert_eq!(health.bytes_out, 50);
        assert!(health.last_synced_at_ms.is_some());
        assert!(health.last_converged_at_ms.is_some());
        assert_eq!(health.sync_rtt_ms, Some(42));

        store.prune(&peer);
        assert_eq!(store.snapshot_for(&peer), None);
    }
}
