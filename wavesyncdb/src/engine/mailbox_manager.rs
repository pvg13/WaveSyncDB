//! Relay-mailbox client: append-on-write, watermark healing, and
//! drain-on-wake.
//!
//! The relay's mailbox is a durable, end-to-end-encrypted, append-only
//! per-topic log (see `wire::mailbox_protocol` and `mailbox_seal`). This
//! module is the engine side of it:
//!
//! * **Append (fast path)** — every local changeset is sealed and appended to
//!   the relay in parallel with the peer fan-out. The relay acks only after
//!   fsync, so an acked write is durable even if every peer (including this
//!   one) goes offline the next instant. Appends are NEVER gated on version
//!   comparisons: local `db_version`s come from the connection-side write
//!   counter while remote applies stamp through the persistent meta counter,
//!   and the two interleave over the same numeric range — a fresh local
//!   write can carry a number lower than the newest applied-remote stamp, so
//!   "version already covered" reasoning silently drops appends (found the
//!   hard way in e2e bring-up).
//! * **Watermark + unacked set (outage healing)** — there is deliberately no
//!   queue of sealed envelopes: the durable state IS the shadow tables. Each
//!   group tracks the exact set of local-write versions whose append is not
//!   yet acked (`mailbox_unacked`, in-memory) plus a persisted watermark W
//!   with the invariant **W < every unacked version**. A healing delta built
//!   from `shadow::get_changes_since(W)` therefore always covers everything
//!   un-appended, no matter how long a relay outage lasted. W advances to
//!   the current version stamp only when nothing local is outstanding, which
//!   keeps heal deltas small without ever claiming coverage it doesn't have.
//!   One startup heal per group covers writes stranded by a previous session
//!   that died before its appends acked (the unacked set does not survive a
//!   restart; W does).
//! * **Drain (wake path)** — on relay reservation and on resume/push-wake,
//!   fetch entries after the locally persisted cursor, decrypt, apply via the
//!   normal remote-changeset path (idempotent + commutative CRDT), and
//!   advance the cursor only after the applies commit.
//! * **Gap fallback** — when the fetch response proves the cursor's
//!   continuation is gone (entries aged out / evicted, relay log reset via
//!   epoch mismatch, cursor beyond the newest seq), fall back to the
//!   version-vector reconcile for the group. Convergence never depends on
//!   the mailbox alone.
//! * **Tamper policy** — an entry that fails AEAD is never applied. The drain
//!   advances past it (a poison entry must not wedge the mailbox forever)
//!   AND triggers the same group reconcile, so whatever data the entry
//!   carried still converges via the authenticated sync path.
//!
//! Note on Rule "HMAC on every message path": the mailbox path substitutes
//! AEAD-open for HMAC-verify. AEAD subsumes the guarantee (authenticity under
//! a key derived from the same group root; failure ⇒ payload never applied).
//! Do not add a separate HMAC on top.

//!
//! ## Several hosts (M2 item 9)
//!
//! The relay is one mailbox host among possibly several: any connected peer
//! that advertises [`crate::mailbox_host::MAILBOX_HOST_MARKER`] in identify
//! serves the same protocol (an "anchor"). Every local write is appended to
//! every reachable host and every host is drained, so the mailbox survives
//! the relay being down or replaced. All client state that is about a log —
//! drain cursor + epoch, watermark W, unacked set, heal batch, startup heal —
//! is kept **per host** (`GroupState::mailbox_hosts`, keyed by the host's
//! PeerId, persisted in `_wavesync_mailbox_hosts`), so a host that was away,
//! or is new, re-heals from its own W instead of inheriting another host's
//! coverage. Only the #107 dial window is per group (it is about peer acks).
//!
//! * The legacy single-relay keys in `_wavesync_meta` migrate once to the
//!   first primary relay seen (`mailbox_hosts_migrated` flag), and the
//!   primary relay's state keeps being mirrored into them so an older binary
//!   opening the same database still finds a coherent cursor and W.
//! * A host that stops being reachable is *deactivated*: its in-memory
//!   unacked set is dropped and its startup heal re-armed. W stays persisted
//!   (≤ every unacked version, by the invariant), and every later local
//!   write rewinds a dormant host's W below itself, so the next startup heal
//!   from W covers everything the host missed.
//! * Duplicate deliveries (the same write drained from two hosts) are
//!   harmless: the per-column CRDT apply is idempotent. Each host's cursor
//!   advances only after its entries' applies commit (consume-once rule).
//!
//! ## Rotating logs (M2 item 12)
//!
//! No host ever sees the group's effective topic: every request names the
//! log by the group's relay id for a UTC day (`relay_id`). Each day is a
//! separate log on each host, with its own seq space and epoch, so drain
//! state is keyed by **host × day** (`MailboxHostState::days`, persisted in
//! `_wavesync_mailbox_host_days`). What stays per host only is everything
//! about *which local versions a host holds* — W, the unacked set, the heal
//! batch, the startup heal — because a drainer reads every day of its
//! lookback window, so it does not matter which day's log a version landed
//! in:
//!
//! * appends (fast path and heal chunks) go to today's id on every host;
//! * a drain session on one host walks that host's unfinished logs oldest
//!   first: the pre-rotation log under the effective topic (only if this
//!   device had drained it before — its cursor/epoch are the host row's
//!   own columns — and not yet finished), then every day of
//!   `now-MAILBOX_LOOKBACK_DAYS ..= now+1` not marked done. One fetch is in
//!   flight per host at a time; each page's cursor is persisted only after
//!   its applies commit (#104 unchanged). A day is marked done only after a
//!   clean drain once it has closed (two days past), so the steady state is
//!   three small fetches per host per drain;
//! * a host answering `Disabled` for the pre-rotation log (a member host
//!   that only knows relay ids) just finishes that log; for a day log it
//!   means the host does not hold the group, as before;
//! * the legacy single-relay keys still migrate to the primary relay's row
//!   (that IS the pre-rotation log's cursor on that relay), so a device
//!   upgrading from 0.10.x drains its old stable-topic log once and loses
//!   nothing appended before the upgrade; at the same moment it unregisters
//!   the push token row the old version registered under the topic.

use super::*;
use crate::mailbox_seal;
use crate::shadow::{MailboxHostRow, MailboxSlot};
use crate::wire::mailbox_protocol::{
    MailboxEntry, MailboxErrorKind, MailboxRequest, MailboxResponse, b64, fetch_gap_detected,
};
use libp2p::PeerId;

/// Fetch page bounds. 256 entries / 4 MiB per page keeps a single response
/// comfortably under the protocol's 16 MiB frame cap while letting a backlog
/// drain in few round-trips.
const DRAIN_PAGE_MAX_ENTRIES: u32 = 256;
const DRAIN_PAGE_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Target serialized size for one healing-delta chunk. Deliberately well
/// under the relay's default 4 MiB per-entry cap (which is operator-tunable
/// and not known client-side).
const HEAL_CHUNK_BYTES: usize = 1024 * 1024;

/// An in-flight fetch, keyed by its outbound request id.
pub(crate) struct MailboxFetchCtx {
    pub effective_topic: String,
    /// The mailbox host the fetch went to.
    pub host: PeerId,
    /// The drain session the fetch belongs to (`MailboxHostState::drain_session`).
    pub session: u64,
    /// The log being drained (must still be the host session's front slot).
    pub slot: MailboxSlot,
    /// The cursor the fetch was issued from (needed for the gap predicate).
    pub after_seq: u64,
}

/// The logs a drain session on one host walks, oldest first: the
/// pre-rotation log only if this device drained it before (an epoch is
/// known) and has not finished it, then every day of the drain window not
/// marked done. Pure, for unit tests.
pub(crate) fn plan_host_drain(h: &MailboxHostState, now: u64) -> VecDeque<MailboxSlot> {
    let mut out = VecDeque::new();
    if h.epoch.is_some() && !h.legacy_done {
        out.push_back(MailboxSlot::Legacy);
    }
    for p in crate::relay_id::RelayIds::drain_periods(now) {
        if !h.days.get(&p).is_some_and(|d| d.done) {
            out.push_back(MailboxSlot::Day(p));
        }
    }
    out
}

/// Member-host admission (own-groups mode): map a requested log name to one
/// of this node's groups — its mailbox key and the effective topic its
/// entries are sealed under. Only rotating relay ids are recognised (never
/// the topic itself), for the days around `now`: appends `now-1 ..= now+1`,
/// fetches the whole drain window widened by a day. Pure, for unit tests.
pub(crate) fn host_group_lookup<'a>(
    groups: impl IntoIterator<Item = (&'a crate::relay_id::RelayIds, &'a str, &'a GroupKey)>,
    log: &str,
    is_append: bool,
    now: u64,
) -> Option<([u8; 32], String)> {
    let periods = if is_append {
        crate::relay_id::RelayIds::host_append_periods(now)
    } else {
        crate::relay_id::RelayIds::host_fetch_periods(now)
    };
    groups.into_iter().find_map(|(ids, topic, key)| {
        ids.match_in(log, periods.clone())
            .map(|_| (key.mailbox_key(), topic.to_string()))
    })
}

/// An in-flight append, keyed by its outbound request id.
pub(crate) struct MailboxAppendCtx {
    pub effective_topic: String,
    /// The mailbox host the append went to.
    pub host: PeerId,
    /// Fast path: the local `db_version` this entry carries (removed from
    /// the host's unacked set on ack). `None` for healing-delta chunks, whose
    /// coverage is tracked on the host's `heal` batch instead.
    pub version: Option<u64>,
}

/// An active healing-delta batch for one host (see
/// [`MailboxHostState::heal`]). The host's watermark moves to `to` only when
/// every chunk is acked.
pub(crate) struct MailboxHeal {
    pub to: u64,
    /// Chunks still awaiting their ack.
    pub remaining: usize,
    /// The unacked local versions the delta covers — the snapshot of the
    /// host's unacked set taken when the delta was built. Versions
    /// dispatched AFTER the build are not in the delta and must stay unacked.
    pub covers: Vec<u64>,
}

/// One mailbox host's client state for one group.
#[derive(Default)]
pub(crate) struct MailboxHostState {
    /// Last seq of this host's pre-rotation log (under the effective topic)
    /// applied locally. Persisted only after the drained entries' applies
    /// commit.
    pub cursor: u64,
    /// The pre-rotation log's epoch the cursor belongs to (`None`: this
    /// device never drained that log on this host, so it never will). A
    /// mismatch on fetch = log reset = gap fallback.
    pub epoch: Option<u64>,
    /// The pre-rotation log is finished on this host.
    pub legacy_done: bool,
    /// Drain state of this host's per-day logs (cursor, epoch, done), keyed
    /// by UTC day. Same consume-once rule as `cursor`.
    pub days: std::collections::BTreeMap<u64, shadow::MailboxSlotState>,
    /// The in-flight drain session's remaining logs, front = being fetched.
    pub drain_slots: VecDeque<MailboxSlot>,
    /// Id of the current (or last) drain session on this host. A page or
    /// response from an older session (abandoned when the host connection
    /// dropped, then restarted) must never advance the new session's plan.
    pub drain_session: u64,
    /// Watermark W. Invariant: W is strictly below every version in
    /// `unacked`, so a healing delta built from `get_changes_since(W)`
    /// covers everything this host hasn't acked.
    pub acked_version: u64,
    /// Local-write versions whose append to this host is not acked yet.
    pub unacked: std::collections::BTreeSet<u64>,
    /// This activation's one-shot startup heal has run (or was unnecessary).
    /// Gates the watermark freshness advance.
    pub startup_healed: bool,
    pub drain_in_flight: bool,
    pub drain_applied: u64,
    pub heal: Option<MailboxHeal>,
    /// The host answered `Disabled` for this group's topic (no mailbox, or
    /// not hosting this topic). Skipped until it reconnects.
    pub refused: bool,
    /// Created in memory by a sync path; its full row isn't on disk yet.
    pub persist_pending: bool,
    /// Taken over from the legacy single-relay keys: writing the full row
    /// also records the migration.
    pub from_legacy: bool,
}

impl MailboxHostState {
    pub(crate) fn from_row(row: MailboxHostRow) -> Self {
        let legacy_done = row.slots.get(&MailboxSlot::Legacy).is_some_and(|s| s.done);
        let days = row
            .slots
            .iter()
            .filter_map(|(slot, st)| match slot {
                MailboxSlot::Day(d) => Some((*d, *st)),
                MailboxSlot::Legacy => None,
            })
            .collect();
        Self {
            cursor: row.cursor,
            epoch: row.epoch,
            acked_version: row.acked_version,
            legacy_done,
            days,
            ..Self::default()
        }
    }

    fn row(&self) -> MailboxHostRow {
        MailboxHostRow {
            cursor: self.cursor,
            epoch: self.epoch,
            acked_version: self.acked_version,
            slots: Default::default(),
        }
    }

    /// `(cursor, epoch)` of one of this host's logs.
    pub(crate) fn slot_state(&self, slot: MailboxSlot) -> (u64, Option<u64>) {
        match slot {
            MailboxSlot::Legacy => (self.cursor, self.epoch),
            MailboxSlot::Day(d) => self
                .days
                .get(&d)
                .map(|s| (s.cursor, s.epoch))
                .unwrap_or((0, None)),
        }
    }

    fn set_slot_state(&mut self, slot: MailboxSlot, cursor: u64, epoch: Option<u64>) {
        match slot {
            MailboxSlot::Legacy => {
                self.cursor = cursor;
                self.epoch = epoch;
            }
            MailboxSlot::Day(d) => {
                let st = self.days.entry(d).or_default();
                st.cursor = cursor;
                st.epoch = epoch;
            }
        }
    }

    fn mark_slot_done(&mut self, slot: MailboxSlot) {
        match slot {
            MailboxSlot::Legacy => self.legacy_done = true,
            MailboxSlot::Day(d) => self.days.entry(d).or_default().done = true,
        }
    }

    /// The host stopped being reachable: drop in-flight bookkeeping and
    /// re-arm the startup heal (W stays — it bounds what the heal covers).
    fn deactivate(&mut self) {
        self.unacked.clear();
        self.startup_healed = false;
        self.heal = None;
        self.drain_in_flight = false;
        self.drain_applied = 0;
        self.drain_slots.clear();
    }

    /// Leave the drain session without finishing it (the next drain starts
    /// again from the persisted cursors).
    fn abandon_drain(&mut self) {
        self.drain_in_flight = false;
        self.drain_slots.clear();
    }
}

/// What issuing the next fetch of a host's drain session did.
enum DrainStep {
    /// A fetch is in flight.
    Sent,
    /// Every log of the session is walked: finish the session.
    Exhausted,
    /// The host or group is gone; the session was dropped.
    Abandoned,
}

/// Apply persisted host rows to a group (startup / join). Hosts already in
/// memory win (cannot happen before `mailbox_hosts_loaded`, kept defensive).
pub(crate) fn apply_loaded_hosts(
    g: &mut GroupState,
    rows: Vec<(String, MailboxHostRow)>,
    migrated: bool,
) {
    for (host, row) in rows {
        match host.parse::<PeerId>() {
            Ok(pid) => {
                g.mailbox_hosts
                    .entry(pid)
                    .or_insert_with(|| MailboxHostState::from_row(row));
            }
            Err(_) => tracing::debug!("ignoring mailbox host row with invalid peer id"),
        }
    }
    if migrated {
        g.mailbox_legacy = None;
    }
    g.mailbox_hosts_loaded = true;
}

/// Messages sent from spawned mailbox tasks back to the engine loop.
pub(crate) enum MailboxTaskMsg {
    /// One drained page has been decrypted and applied; the host's cursor is
    /// persisted through `last_seq`.
    DrainPageDone {
        effective_topic: String,
        host: PeerId,
        session: u64,
        slot: MailboxSlot,
        last_seq: u64,
        epoch: u64,
        applied: u64,
        truncated: bool,
        /// At least one entry failed AEAD (tampered / non-member garbage).
        tampered: bool,
        /// The page stopped early without consuming the failing entry —
        /// either an apply failed to commit (DB error) or a changeset
        /// targeted a not-yet-registered table (#104). The cursor was NOT
        /// advanced past that entry; the next drain re-fetches it.
        apply_failed: bool,
    },
    /// A healing delta is sealed and ready to append (possibly chunked).
    HealReady {
        effective_topic: String,
        host: PeerId,
        from: u64,
        to: u64,
        covers: Vec<u64>,
        /// `(nonce_b64, ciphertext_b64)` per chunk. Empty = build failed;
        /// abandon and retry on a later tick.
        parts: Vec<(String, String)>,
    },
    /// `get_changes_since(W)` returned nothing although versions advanced —
    /// advance W directly so healing doesn't spin.
    HealEmpty {
        effective_topic: String,
        host: PeerId,
        to: u64,
        covers: Vec<u64>,
    },
    /// A joined group's persisted host rows finished loading.
    HostsLoaded {
        effective_topic: String,
        rows: Vec<(String, MailboxHostRow)>,
        migrated: bool,
    },
}

/// #107 dial helpers — pure so the state transitions are unit-testable.
///
/// Does this group's unacked backlog need a healing delta? Versions inside
/// their dial window are excluded: they are *waiting on acks*, not stranded,
/// and healing them early would re-serialize every deferred append through
/// the relay 3s after the write.
pub(super) fn heal_needed(
    unacked: &std::collections::BTreeSet<u64>,
    deferred: &std::collections::HashMap<u64, tokio::time::Instant>,
) -> bool {
    unacked.iter().any(|v| !deferred.contains_key(v))
}

/// Remove and return every deferred version whose dial window has expired.
pub(super) fn due_deferred(
    deferred: &mut std::collections::HashMap<u64, tokio::time::Instant>,
    now: tokio::time::Instant,
) -> Vec<u64> {
    let due: Vec<u64> = deferred
        .iter()
        .filter(|(_, deadline)| **deadline <= now)
        .map(|(v, _)| *v)
        .collect();
    for v in &due {
        deferred.remove(v);
    }
    due
}

/// Full peer-ack coverage arrived for `version`. If it was still inside its
/// dial window, settle it out of the window AND every host's unacked set —
/// the append is skipped for good (the data provably lives on the acking
/// replicas, and each host's watermark may now advance past it on the next
/// idle tick). Returns whether a skip actually happened (drives the
/// diagnostics counter).
pub(super) fn settle_covered(
    hosts: &mut std::collections::HashMap<libp2p::PeerId, MailboxHostState>,
    deferred: &mut std::collections::HashMap<u64, tokio::time::Instant>,
    version: u64,
) -> bool {
    if deferred.remove(&version).is_some() {
        for h in hosts.values_mut() {
            h.unacked.remove(&version);
        }
        true
    } else {
        false
    }
}

/// Greedy-pack `changes` into chunks of at most `max_bytes` serialized size
/// WITHOUT ever splitting one row's cells across chunks. Cells are grouped by
/// `(table, pk)` (first-appearance order) and whole rows are packed: a
/// receiver applies each sealed heal entry independently, so a chunk boundary
/// through a NEW row would deliver a partial insert — the split-insert
/// notification-loss window (#103). A single row larger than `max_bytes`
/// becomes its own oversized chunk (the relay's per-entry cap is
/// operator-tuned well above any realistic row).
fn chunk_rowwise(
    changes: Vec<crate::messages::ColumnChange>,
    max_bytes: usize,
) -> Vec<Vec<crate::messages::ColumnChange>> {
    let mut groups: Vec<Vec<crate::messages::ColumnChange>> = Vec::new();
    let mut index: std::collections::HashMap<(String, String), usize> =
        std::collections::HashMap::new();
    for c in changes {
        let key = (c.table.0.clone(), c.pk.0.clone());
        match index.get(&key) {
            Some(&i) => groups[i].push(c),
            None => {
                index.insert(key, groups.len());
                groups.push(vec![c]);
            }
        }
    }

    let mut chunks: Vec<Vec<crate::messages::ColumnChange>> = Vec::new();
    let mut chunk: Vec<crate::messages::ColumnChange> = Vec::new();
    let mut chunk_bytes = 0usize;
    for group in groups {
        let group_bytes: usize = group
            .iter()
            .map(|c| serde_json::to_vec(c).map(|v| v.len()).unwrap_or(0))
            .sum();
        if chunk_bytes + group_bytes > max_bytes && !chunk.is_empty() {
            chunks.push(std::mem::take(&mut chunk));
            chunk_bytes = 0;
        }
        chunk_bytes += group_bytes;
        chunk.extend(group);
    }
    if !chunk.is_empty() {
        chunks.push(chunk);
    }
    chunks
}

/// The watermark invariant, factored out for unit tests: W may sit at
/// `candidate` only if no unacked local version is ≤ it — a healing delta is
/// built from `get_changes_since(W)`, so any unacked version at or below W
/// would be silently excluded from healing forever.
fn effective_watermark(candidate: u64, unacked: &std::collections::BTreeSet<u64>) -> u64 {
    match unacked.first() {
        Some(&lowest) => candidate.min(lowest.saturating_sub(1)),
        None => candidate,
    }
}

/// Outcome of decrypting + applying one fetched mailbox page.
pub(crate) struct DrainPageOutcome {
    /// Entries whose changesets were applied (excludes own-site round-trips
    /// and tampered entries, which are consumed but apply nothing).
    pub applied: u64,
    /// At least one entry failed AEAD (tampered / non-member garbage).
    pub tampered: bool,
    /// The page stopped early without consuming the failing entry — either a
    /// DB-level apply failure or a changeset for a not-yet-registered table.
    /// The cursor was NOT advanced past that entry; the next drain retries.
    pub apply_failed: bool,
    /// The seq the cursor was persisted through (the caller max()es it into
    /// the in-memory cursor; unchanged cursor when nothing was consumed).
    pub last_seq: u64,
}

/// Where a drain page persists its cursor: the (host, day) row for a day
/// log; for the pre-rotation log the host's row, plus the legacy
/// single-relay keys when the host is the primary relay (so an older binary
/// opening this database sees a coherent cursor for the log it knows).
pub(crate) struct CursorSink<'a> {
    pub host: &'a str,
    pub slot: MailboxSlot,
    pub mirror_legacy: bool,
}

async fn persist_cursor(
    db: &DatabaseConnection,
    sink: &CursorSink<'_>,
    cursor: u64,
    epoch: u64,
) -> Result<(), sea_orm::DbErr> {
    match sink.slot {
        MailboxSlot::Day(d) => {
            shadow::set_mailbox_host_day_cursor(db, sink.host, d, cursor, epoch).await?;
        }
        MailboxSlot::Legacy => {
            shadow::set_mailbox_host_cursor(db, sink.host, cursor, epoch).await?;
            if sink.mirror_legacy {
                shadow::set_mailbox_cursor(db, cursor, epoch).await?;
            }
        }
    }
    Ok(())
}

/// Decrypt and apply one fetched mailbox page, persisting the cursor after
/// each consumed entry. Factored out of the drain task's spawn so the
/// per-entry consume/defer policy is unit-testable without a relay or swarm.
///
/// Consume policy per entry:
/// * AEAD/parse failure → consumed (a poison entry must not wedge the mailbox
///   forever; the caller triggers a group reconcile off `tampered`).
/// * own-site entry → consumed (round-tripped local write, nothing to apply).
/// * changeset touching an unregistered table → NOT consumed; the page stops
///   and a later drain (post-registration) retries. Consuming here is what
///   turned the join-time registration race into permanent data loss (#104).
/// * DB-level apply failure → NOT consumed; the page stops so the next drain
///   re-fetches the failing entry.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_drain_page(
    db: &DatabaseConnection,
    change_tx: &broadcast::Sender<ChangeNotification>,
    registry: &TableRegistry,
    db_version_cache: &std::sync::atomic::AtomicU64,
    notif_registry: &crate::registry::NotificationRegistry,
    notif_tx: &broadcast::Sender<crate::notify::Notification>,
    mailbox_key: &[u8; 32],
    topic_name: &str,
    local_site: crate::messages::NodeId,
    entries: &[MailboxEntry],
    epoch: u64,
    sink: &CursorSink<'_>,
) -> DrainPageOutcome {
    let mut applied = 0u64;
    let mut tampered = false;
    let mut apply_failed = false;
    let mut cursor = 0u64;
    for MailboxEntry {
        seq,
        nonce,
        ciphertext,
    } in entries
    {
        let opened = b64::decode(nonce)
            .and_then(|n| <[u8; mailbox_seal::NONCE_LEN]>::try_from(n).ok())
            .zip(b64::decode(ciphertext))
            .and_then(|(nonce, ct)| mailbox_seal::open(mailbox_key, topic_name, &nonce, &ct).ok())
            .and_then(|plain| serde_json::from_slice::<SyncChangeset>(&plain).ok());

        match opened {
            None => {
                // Tampered / non-member garbage / malformed. Never
                // applied; advance past it (the reconcile triggered
                // by the outcome recovers any real data it carried).
                tracing::warn!(
                    seq,
                    "mailbox entry failed authentication; skipping and falling back to reconcile"
                );
                tampered = true;
            }
            Some(changeset) if changeset.site_id == local_site => {
                // Our own entry, round-tripped. Nothing to apply.
            }
            Some(changeset) => {
                // Defer — never consume — an entry touching a table the app
                // hasn't registered (yet). `apply_remote_changeset` skips
                // unregistered tables but still commits the rest, so treating
                // its `committed` as "delivered" would advance the cursor past
                // data that was never applied — a transient join-time
                // registration race would become permanent, group-wide data
                // loss (#104). Not-delivered keeps the entry in the mailbox;
                // the drain retries after registration completes (drains are
                // also gated on `registry_is_ready`).
                if let Some(missing) = changeset
                    .changes
                    .iter()
                    .find(|c| registry.get(&c.table.0).is_none())
                {
                    tracing::warn!(
                        seq,
                        table = %missing.table.0,
                        "mailbox entry targets unregistered table; deferring drain without consuming the entry"
                    );
                    apply_failed = true;
                    break;
                }
                let notify_ctx = sync_handler::NotifyCtx {
                    registry: notif_registry,
                    tx: notif_tx,
                };
                let source = crate::messages::ChangeSource::Remote {
                    peer_site: changeset.site_id,
                };
                let committed = apply_remote_changeset(
                    db,
                    change_tx,
                    registry,
                    &changeset.changes,
                    Some(db_version_cache),
                    source,
                    Some(notify_ctx),
                )
                .await;
                if !committed {
                    // DB-level failure: stop WITHOUT advancing the
                    // cursor past this entry so the next drain
                    // retries it.
                    apply_failed = true;
                    break;
                }
                applied += 1;
            }
        }
        cursor = *seq;
        // Persist after the apply committed — crash between apply
        // and cursor write re-fetches (idempotent), never skips.
        if let Err(e) = persist_cursor(db, sink, cursor, epoch).await {
            tracing::warn!("failed to persist mailbox cursor: {e}");
            break;
        }
    }
    let last_seq = if cursor > 0 {
        cursor
    } else {
        entries
            .first()
            .map(|e| e.seq.saturating_sub(1))
            .unwrap_or(0)
    };
    DrainPageOutcome {
        applied,
        tampered,
        apply_failed,
        last_seq,
    }
}

impl EngineRunner {
    /// The primary relay, if connected — always a mailbox host (when the
    /// client mailbox is enabled).
    pub(super) fn mailbox_relay_peer(&self) -> Option<PeerId> {
        match self.relay_state {
            RelayState::Connected { relay_peer_id, .. }
            | RelayState::Listening { relay_peer_id } => Some(relay_peer_id),
            _ => None,
        }
    }

    /// Every mailbox host reachable right now: the primary relay plus each
    /// connected peer that advertised the host marker.
    pub(super) fn mailbox_active_hosts(&self) -> Vec<PeerId> {
        if !self.config.mailbox_enabled {
            return Vec::new();
        }
        let mut hosts: Vec<PeerId> = self.mailbox_relay_peer().into_iter().collect();
        for p in &self.mailbox_peer_hosts {
            if !hosts.contains(p) && self.swarm.is_connected(p) {
                hosts.push(*p);
            }
        }
        hosts
    }

    /// Make sure `host` has state in the group (sync: a new state is
    /// written to disk on the next async opportunity, `persist_pending`).
    /// False until the group's persisted host rows are loaded.
    fn ensure_mailbox_host(&mut self, effective_topic: &str, host: PeerId) -> bool {
        let primary = self.mailbox_relay_peer();
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return false;
        };
        if !g.mailbox_hosts_loaded {
            return false;
        }
        if g.mailbox_hosts.contains_key(&host) {
            return true;
        }
        let state = match (primary == Some(host), g.mailbox_legacy.take()) {
            (true, Some(meta)) => {
                tracing::info!(
                    topic = %short_topic(effective_topic),
                    %host,
                    "mailbox: migrating single-relay cursor/watermark to the primary relay"
                );
                MailboxHostState {
                    cursor: meta.cursor,
                    epoch: meta.epoch,
                    acked_version: meta.acked_version,
                    persist_pending: true,
                    from_legacy: true,
                    ..MailboxHostState::default()
                }
            }
            (_, legacy) => {
                g.mailbox_legacy = legacy;
                tracing::info!(
                    topic = %short_topic(effective_topic),
                    %host,
                    "mailbox: new host — it will be healed from scratch"
                );
                MailboxHostState {
                    persist_pending: true,
                    ..MailboxHostState::default()
                }
            }
        };
        g.mailbox_hosts.insert(host, state);
        true
    }

    /// Write a host's full row if it was created by a sync path. Inline
    /// (awaited on the loop) so it can never overwrite a newer watermark.
    async fn persist_mailbox_host_if_pending(&mut self, effective_topic: &str, host: PeerId) {
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return;
        };
        if !h.persist_pending {
            return;
        }
        let row = h.row();
        let from_legacy = h.from_legacy;
        let db = g.db.clone();
        match shadow::put_mailbox_host_row(&db, &host.to_string(), &row).await {
            Ok(()) => {
                if from_legacy && let Err(e) = shadow::set_mailbox_hosts_migrated(&db).await {
                    tracing::warn!("failed to record mailbox migration: {e}");
                    return;
                }
                if let Some(h) = self
                    .groups
                    .get_mut(effective_topic)
                    .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    h.persist_pending = false;
                    h.from_legacy = false;
                }
            }
            Err(e) => tracing::warn!("failed to persist mailbox host row: {e}"),
        }
    }

    /// Recompute one host's watermark toward `candidate` (or away from it,
    /// if an unacked version forces a rewind), persisting on change.
    async fn set_mailbox_watermark(&mut self, effective_topic: &str, host: PeerId, candidate: u64) {
        self.persist_mailbox_host_if_pending(effective_topic, host)
            .await;
        let mirror = self.mailbox_relay_peer() == Some(host);
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return;
        };
        let w = effective_watermark(candidate, &h.unacked);
        if w == h.acked_version {
            return;
        }
        h.acked_version = w;
        let db = g.db.clone();
        // Persisted inline (the loop already awaits DB work in its arms) so
        // watermark writes stay ordered — a spawned persist could race an
        // older value over a newer one.
        if let Err(e) = shadow::set_mailbox_host_acked_version(&db, &host.to_string(), w).await {
            tracing::warn!("failed to persist mailbox watermark: {e}");
        }
        if mirror && let Err(e) = shadow::set_mailbox_acked_version(&db, w).await {
            tracing::warn!("failed to persist legacy mailbox watermark: {e}");
        }
    }

    /// Keep the not-yet-migrated legacy watermark below a new local write,
    /// exactly as the single-relay client did on every write.
    async fn rewind_legacy_watermark(&mut self, effective_topic: &str, version: u64) {
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        let Some(meta) = g.mailbox_legacy.as_mut() else {
            return;
        };
        let w = meta.acked_version.min(version.saturating_sub(1));
        if w == meta.acked_version {
            return;
        }
        meta.acked_version = w;
        let db = g.db.clone();
        if let Err(e) = shadow::set_mailbox_acked_version(&db, w).await {
            tracing::warn!("failed to persist legacy mailbox watermark: {e}");
        }
    }

    /// Fast-path append: seal `changeset` and send it to every reachable
    /// mailbox host. Called from `handle_local_changeset` alongside the peer
    /// fan-out (in parallel — the fan-out never waits on a host round-trip).
    /// Hosts that are not reachable get their watermark rewound below the
    /// version so their next startup heal covers it.
    ///
    /// With the #107 dial configured and at least one eligible peer
    /// connected, the append is instead *deferred*: the version enters the
    /// group's dial window and either settles by full peer-ack coverage
    /// (append skipped — `note_mailbox_covered_by_acks`) or expires into a
    /// real append on the maintenance tick. The deferral decision uses acks
    /// and time ONLY — never version comparisons (see the module-doc
    /// landmine).
    pub(super) async fn maybe_append_to_mailbox(
        &mut self,
        effective_topic: &str,
        changeset: &SyncChangeset,
    ) {
        if !self.config.mailbox_enabled {
            return;
        }
        if self
            .groups
            .get(effective_topic)
            .is_none_or(|g| g.group_key.is_none())
        {
            // No passphrase → no key to seal with → no mailbox for this group.
            return;
        }
        let active = self.mailbox_active_hosts();
        for host in &active {
            self.ensure_mailbox_host(effective_topic, *host);
        }
        let dial = self.config.mailbox_append_after;
        let has_eligible_peers =
            dial.is_some() && !self.eligible_push_peers(effective_topic).is_empty();
        let version = changeset.db_version;
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        if !g.mailbox_hosts_loaded {
            g.mailbox_unloaded_min_write = Some(
                g.mailbox_unloaded_min_write
                    .map_or(version, |v| v.min(version)),
            );
        }
        // Restore the W < min(unacked) invariant on EVERY host BEFORE
        // anything can build a heal delta: local versions come from the
        // connection-side write counter and can sit below stamps the
        // remote-apply path already produced, so this new version may be at
        // or below a host's current W. Reachable hosts track the version as
        // unacked; unreachable ones are deactivated and only rewound.
        let mut rewinds: Vec<(PeerId, u64)> = Vec::new();
        for (pid, h) in g.mailbox_hosts.iter_mut() {
            if active.contains(pid) {
                h.unacked.insert(version);
                rewinds.push((*pid, h.acked_version));
            } else {
                if h.startup_healed || !h.unacked.is_empty() {
                    h.deactivate();
                }
                rewinds.push((*pid, h.acked_version.min(version.saturating_sub(1))));
            }
        }
        for (host, candidate) in rewinds {
            self.set_mailbox_watermark(effective_topic, host, candidate)
                .await;
        }
        self.rewind_legacy_watermark(effective_topic, version).await;

        if let Some(delay) = dial
            && has_eligible_peers
        {
            if let Some(g) = self.groups.get_mut(effective_topic) {
                g.mailbox_deferred
                    .insert(version, tokio::time::Instant::now() + delay);
                tracing::debug!(
                    topic = %short_topic(effective_topic),
                    version,
                    delay_ms = delay.as_millis() as u64,
                    "mailbox append deferred: waiting for peer acks (#107 dial)"
                );
            }
            return;
        }
        self.append_to_mailbox_now(effective_topic, changeset).await;
    }

    /// The unconditional send half of the append path: seal one changeset
    /// and send it to every reachable host still missing it (the version is
    /// in that host's unacked set). Re-dispatch after a dial-window expiry
    /// goes through here too.
    pub(super) async fn append_to_mailbox_now(
        &mut self,
        effective_topic: &str,
        changeset: &SyncChangeset,
    ) {
        let active = self.mailbox_active_hosts();
        let Some(g) = self.groups.get(effective_topic) else {
            return;
        };
        let Some(ref gk) = g.group_key else {
            return;
        };
        let version = changeset.db_version;
        let targets: Vec<PeerId> = active
            .into_iter()
            .filter(|h| {
                g.mailbox_hosts
                    .get(h)
                    .is_some_and(|s| !s.refused && s.unacked.contains(&version))
            })
            .collect();
        if targets.is_empty() {
            tracing::debug!(
                topic = %short_topic(effective_topic),
                version,
                "mailbox append deferred: no reachable host (healing will cover)"
            );
            return;
        }
        let mailbox_key = gk.mailbox_key();
        // AAD binds the stable effective topic (never sent); every host files
        // the entry under today's rotating relay id.
        let topic_name = g.topic_name.clone();
        let relay_log = g.relay_ids.id(crate::relay_id::current_period());

        let Ok(plaintext) = serde_json::to_vec(changeset) else {
            return;
        };
        let sealed = match mailbox_seal::seal(&mailbox_key, &topic_name, &plaintext) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(topic = %short_topic(effective_topic), "mailbox seal failed: {e}");
                return;
            }
        };
        let nonce = b64::encode(&sealed.nonce);
        let ciphertext = b64::encode(&sealed.ciphertext);
        for host in targets {
            let request = MailboxRequest::Append {
                topic: relay_log.clone(),
                nonce: nonce.clone(),
                ciphertext: ciphertext.clone(),
            };
            let request_id = self
                .swarm
                .behaviour_mut()
                .mailbox
                .send_request(&host, request);
            tracing::debug!(
                topic = %short_topic(effective_topic),
                version,
                %host,
                ?request_id,
                "mailbox append sent"
            );
            self.pending_mailbox_appends.insert(
                request_id,
                MailboxAppendCtx {
                    effective_topic: effective_topic.to_string(),
                    host,
                    version: Some(version),
                },
            );
        }
    }

    /// Full peer-ack coverage arrived for one of this group's local writes
    /// (`pending_pushes` just dropped it). If the version is still inside
    /// its #107 dial window, skip its append for good. Safe even when the
    /// eligible set shrank mid-window: this only runs off a real `PushAck`
    /// (or a reconcile-digest convergence proof), so at least one other
    /// replica provably holds the data.
    pub(super) fn note_mailbox_covered_by_acks(&mut self, effective_topic: &str, version: u64) {
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        if settle_covered(&mut g.mailbox_hosts, &mut g.mailbox_deferred, version) {
            self.diagnostics
                .mailbox_appends_skipped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::debug!(
                topic = %short_topic(effective_topic),
                version,
                "mailbox append skipped: covered by peer acks (#107 dial)"
            );
        }
    }

    /// Start a drain for every group on every reachable host. Called on
    /// relay reservation accepted, on a host peer appearing, and on
    /// resume/push-wake.
    pub(super) fn start_mailbox_drains_all(&mut self) {
        let topics: Vec<String> = self.groups.keys().cloned().collect();
        for topic in topics {
            self.start_mailbox_drain(&topic);
        }
    }

    /// Start a drain of one group on every reachable host.
    pub(super) fn start_mailbox_drain(&mut self, effective_topic: &str) {
        for host in self.mailbox_active_hosts() {
            self.start_host_drain(effective_topic, host);
        }
    }

    /// Issue the first fetch of a drain session for one group on one host.
    /// No-op when a drain is already in flight there (reservation-accepted
    /// and push-wake can land together — duplicate concurrent drains would
    /// double-apply and double-write the cursor for nothing).
    fn start_host_drain(&mut self, effective_topic: &str, host: PeerId) {
        if !self.config.mailbox_enabled || !self.ensure_mailbox_host(effective_topic, host) {
            return;
        }
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        // Never drain before the app has registered the group's schema: the
        // apply path rejects changesets for unregistered tables, and a drain
        // racing `register(...).sync()` at join time turned those transient
        // rejects into consumed-and-lost entries (#104). Readiness arrival
        // (GroupRegistryReady / the default group's Notify) re-kicks the
        // drain, so deferring here delays nothing once the schema lands.
        if !g.registry_is_ready {
            tracing::debug!(
                topic = %short_topic(effective_topic),
                "mailbox drain deferred: schema registry not ready"
            );
            return;
        }
        if g.group_key.is_none() {
            return;
        }
        let topic_name = g.topic_name.clone();
        let db = g.db.clone();
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return;
        };
        if h.drain_in_flight || h.refused {
            return;
        }
        let now = crate::relay_id::current_period();
        // Days that left every drain window are never fetched again: forget
        // them (memory now, disk off-loop — a stale row is harmless).
        let floor = *crate::relay_id::RelayIds::drain_periods(now).start();
        let before = h.days.len();
        h.days.retain(|d, _| *d >= floor);
        if h.days.len() != before {
            tokio::spawn(async move {
                if let Err(e) = shadow::prune_mailbox_host_days(&db, floor).await {
                    tracing::debug!("failed to prune old mailbox day rows: {e}");
                }
            });
        }
        h.drain_in_flight = true;
        h.drain_applied = 0;
        h.drain_session = h.drain_session.wrapping_add(1);
        h.drain_slots = plan_host_drain(h, now);
        let drains_legacy = h.drain_slots.front() == Some(&MailboxSlot::Legacy);
        tracing::debug!(
            topic = %short_topic(effective_topic),
            %host,
            logs = h.drain_slots.len(),
            "mailbox drain: starting"
        );
        // Upgrade cleanup, tied to the one-shot pre-rotation drain on the
        // primary relay (this device used the relay before ids rotated): drop
        // the push-token row the old version registered under the stable
        // topic, so it neither eats the relay's per-peer cap nor keeps a
        // long-lived group name in its token store. The relay sees the topic
        // once more here, as it does for the legacy fetch itself.
        if drains_legacy && self.mailbox_relay_peer() == Some(host) {
            self.unregister_push_token_for_topic(host, &topic_name);
        }
        if let DrainStep::Exhausted = self.issue_drain_fetch(effective_topic, host)
            && let Some(h) = self
                .groups
                .get_mut(effective_topic)
                .and_then(|g| g.mailbox_hosts.get_mut(&host))
        {
            // Cannot happen (tomorrow's log is never done); stay safe.
            h.abandon_drain();
        }
    }

    /// Send the fetch for the front log of a host's drain session.
    fn issue_drain_fetch(&mut self, effective_topic: &str, host: PeerId) -> DrainStep {
        let reachable = self.mailbox_active_hosts().contains(&host);
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return DrainStep::Abandoned;
        };
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return DrainStep::Abandoned;
        };
        if !h.drain_in_flight {
            // The session was dropped meanwhile (host lost, fetch failed).
            return DrainStep::Abandoned;
        }
        let Some(&slot) = h.drain_slots.front() else {
            return DrainStep::Exhausted;
        };
        if !reachable {
            // Host gone mid-session: the next drain restarts from the
            // persisted cursors.
            h.abandon_drain();
            return DrainStep::Abandoned;
        }
        let (after_seq, _) = h.slot_state(slot);
        let session = h.drain_session;
        let log = match slot {
            MailboxSlot::Legacy => g.topic_name.clone(),
            MailboxSlot::Day(d) => g.relay_ids.id(d),
        };
        let request = MailboxRequest::Fetch {
            topic: log,
            after_seq,
            max_entries: DRAIN_PAGE_MAX_ENTRIES,
            max_bytes: DRAIN_PAGE_MAX_BYTES,
        };
        tracing::debug!(
            topic = %short_topic(effective_topic),
            %host,
            ?slot,
            after_seq,
            "mailbox drain: fetching"
        );
        let request_id = self
            .swarm
            .behaviour_mut()
            .mailbox
            .send_request(&host, request);
        self.pending_mailbox_fetches.insert(
            request_id,
            MailboxFetchCtx {
                effective_topic: effective_topic.to_string(),
                host,
                session,
                slot,
                after_seq,
            },
        );
        DrainStep::Sent
    }

    /// Issue the session's next fetch, or finish the session when every log
    /// is walked.
    async fn continue_host_drain(&mut self, effective_topic: &str, host: PeerId) {
        if let DrainStep::Exhausted = self.issue_drain_fetch(effective_topic, host) {
            self.finish_mailbox_drain(effective_topic, host).await;
        }
    }

    /// The session's front log is fully drained (nothing past the cursor),
    /// or a pre-rotation log the host does not serve. Mark it done if it has
    /// closed (no honest peer appends to it any more), then move on.
    async fn complete_drain_slot(&mut self, effective_topic: &str, host: PeerId) {
        let now = crate::relay_id::current_period();
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        let db = g.db.clone();
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return;
        };
        if let Some(slot) = h.drain_slots.pop_front() {
            let closed = match slot {
                MailboxSlot::Legacy => true,
                MailboxSlot::Day(d) => crate::relay_id::RelayIds::period_is_closed(d, now),
            };
            if closed {
                h.mark_slot_done(slot);
                if let Err(e) =
                    shadow::set_mailbox_host_slot_done(&db, &host.to_string(), slot).await
                {
                    // Harmless: the log is simply fetched again next time.
                    tracing::debug!("failed to mark mailbox log done: {e}");
                }
            }
        }
        self.continue_host_drain(effective_topic, host).await;
    }

    /// Sync-context variant for the reservation-accepted / host-identified
    /// handlers (which cannot await): kick heals only; the freshness advance
    /// waits for the next maintenance tick.
    pub(super) fn start_mailbox_heals_all(&mut self) {
        if self.mailbox_active_hosts().is_empty() {
            return;
        }
        let topics: Vec<String> = self.groups.keys().cloned().collect();
        for topic in topics {
            self.maybe_heal_mailbox(&topic);
        }
    }

    /// A mailbox host became unreachable (relay or peer connection gone):
    /// requests on the dead connection never resolve, so drop them and
    /// deactivate the host's state in every group (the healing path covers
    /// its backlog after it comes back).
    pub(super) fn mailbox_host_lost(&mut self, host: PeerId) {
        self.pending_mailbox_appends
            .retain(|_, ctx| ctx.host != host);
        self.pending_mailbox_fetches
            .retain(|_, ctx| ctx.host != host);
        for g in self.groups.values_mut() {
            if let Some(h) = g.mailbox_hosts.get_mut(&host) {
                h.deactivate();
                h.refused = false;
            }
        }
    }

    /// Identify said `peer` hosts the mailbox. New hosts get a drain and a
    /// heal for every group right away.
    pub(super) fn on_mailbox_peer_host_identified(&mut self, peer: PeerId) {
        if !self.config.mailbox_enabled || !self.mailbox_peer_hosts.insert(peer) {
            return;
        }
        tracing::info!(%peer, "mailbox host peer connected; draining and healing to it");
        self.start_mailbox_drains_all();
        self.start_mailbox_heals_all();
    }

    /// Kick the healing path for every group and host that needs it, and
    /// advance idle hosts' watermark freshness. Cheap no-op in the steady
    /// state; called from the periodic redeliver tick and after drains
    /// complete. Also runs the host role's upkeep.
    pub(super) async fn mailbox_maintenance_tick(&mut self) {
        if let Some(h) = self.mailbox_host.as_mut() {
            h.maintenance();
        }
        if !self.config.mailbox_enabled {
            return;
        }
        // Rows created on sync paths reach the disk here at the latest.
        let pending: Vec<(String, PeerId)> = self
            .groups
            .iter()
            .flat_map(|(t, g)| {
                g.mailbox_hosts
                    .iter()
                    .filter(|(_, h)| h.persist_pending)
                    .map(|(p, _)| (t.clone(), *p))
                    .collect::<Vec<_>>()
            })
            .collect();
        for (topic, host) in pending {
            self.persist_mailbox_host_if_pending(&topic, host).await;
        }
        let active = self.mailbox_active_hosts();
        if active.is_empty() {
            return;
        }
        let topics: Vec<String> = self.groups.keys().cloned().collect();
        for topic in topics {
            for host in &active {
                self.ensure_mailbox_host(&topic, *host);
            }
            // #107 dial: expire dial windows first, so an un-acked deferred
            // version becomes a real append on this same tick rather than
            // being mistaken for heal backlog below.
            let now = tokio::time::Instant::now();
            let mut due_appends: Vec<SyncChangeset> = Vec::new();
            if let Some(g) = self.groups.get_mut(&topic) {
                for version in due_deferred(&mut g.mailbox_deferred, now) {
                    if let Some(p) = g.pending_pushes.get(&version) {
                        due_appends.push(p.changeset.clone());
                    } else {
                        // Changeset already evicted from pending_pushes
                        // (MAX_PENDING_PUSHES overflow). The version is
                        // still unacked, so the heal below now sees it (no
                        // longer deferred) and covers it from the shadow
                        // tables.
                        tracing::debug!(
                            topic = %short_topic(&topic),
                            version,
                            "dial window expired without a cached changeset; heal will cover"
                        );
                    }
                }
            }
            for changeset in due_appends {
                self.append_to_mailbox_now(&topic, &changeset).await;
            }
            self.maybe_heal_mailbox(&topic);
            // Freshness: with nothing outstanding, everything up to the
            // current stamp is covered (local writes acked; remote-origin
            // stamps are the origin peer's job) — advancing W keeps future
            // heal deltas small. Gated on the startup heal having run:
            // before it, W's lag is exactly what covers stranded writes.
            for host in &active {
                let advance = self.groups.get(&topic).and_then(|g| {
                    let h = g.mailbox_hosts.get(host)?;
                    let idle = h.startup_healed
                        && h.heal.is_none()
                        && h.unacked.is_empty()
                        && !self
                            .pending_mailbox_appends
                            .values()
                            .any(|ctx| ctx.effective_topic == topic && ctx.host == *host);
                    if !idle || g.group_key.is_none() {
                        return None;
                    }
                    let current = g
                        .db_version_cache
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .max(g.local_db_version);
                    (current > h.acked_version).then_some(current)
                });
                if let Some(current) = advance {
                    self.set_mailbox_watermark(&topic, *host, current).await;
                }
            }
        }
    }

    /// Spawn healing-delta builds for one group on every reachable host
    /// that needs one.
    fn maybe_heal_mailbox(&mut self, effective_topic: &str) {
        for host in self.mailbox_active_hosts() {
            if self.ensure_mailbox_host(effective_topic, host) {
                self.maybe_heal_host(effective_topic, host);
            }
        }
    }

    /// Spawn a healing-delta build for one group and host if it needs one:
    /// either the one-shot startup heal (covers whatever the host missed
    /// while unreachable, or a previous session's stranded writes) or
    /// unacked versions with no append in flight (failed appends).
    fn maybe_heal_host(&mut self, effective_topic: &str, host: PeerId) {
        let has_outstanding = self
            .pending_mailbox_appends
            .values()
            .any(|ctx| ctx.effective_topic == effective_topic && ctx.host == host);
        let Some(g) = self.groups.get_mut(effective_topic) else {
            return;
        };
        if g.group_key.is_none() || !g.registry_is_ready || has_outstanding {
            return;
        }
        let current = g
            .db_version_cache
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(g.local_db_version);
        let Some(h) = g.mailbox_hosts.get_mut(&host) else {
            return;
        };
        if h.heal.is_some() || h.refused {
            return;
        }
        let watermark = h.acked_version;
        let needs_startup_heal = !h.startup_healed && current > watermark;
        // #107 dial: versions inside their dial window are waiting on acks,
        // not stranded — healing them would re-append every deferred write
        // seconds after it happened and defeat the dial.
        let needs_unacked_heal = heal_needed(&h.unacked, &g.mailbox_deferred);
        if !needs_startup_heal && !needs_unacked_heal {
            // Nothing could be stranded: mark the startup pass done so the
            // freshness advance may engage.
            h.startup_healed = true;
            return;
        }

        let covers: Vec<u64> = h.unacked.iter().copied().collect();
        // Reserve the heal slot before spawning so a second tick can't spawn
        // a duplicate build while this one is reading the shadow tables.
        h.heal = Some(MailboxHeal {
            to: current,
            remaining: 0,
            covers: covers.clone(),
        });
        // A heal delta is built from get_changes_since(W), so its data spans
        // every unacked version INCLUDING any still-deferred ones (they sit
        // above W by the invariant). Fold them in: clear their windows so a
        // later expiry can't double-append what this delta already carries.
        // (Other hosts still hold them as unacked, non-deferred now, so
        // their own heals cover them.)
        g.mailbox_deferred.retain(|v, _| !covers.contains(v));
        let db = g.db.clone();
        let registry = g.registry.clone();
        let site_id = g.site_id;
        let topic = effective_topic.to_string();
        let topic_name = g.topic_name.clone();
        let mailbox_key = g.group_key.as_ref().map(|gk| gk.mailbox_key());
        let tx = self.mailbox_task_tx.clone();

        tokio::spawn(async move {
            let Some(mailbox_key) = mailbox_key else {
                return;
            };
            let changes = match shadow::get_changes_since(&db, &registry, watermark).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("mailbox heal: get_changes_since failed: {e}");
                    // Abandon via an empty HealReady.
                    let _ = tx
                        .send(MailboxTaskMsg::HealReady {
                            effective_topic: topic,
                            host,
                            from: watermark,
                            to: current,
                            covers,
                            parts: Vec::new(),
                        })
                        .await;
                    return;
                }
            };
            if changes.is_empty() {
                let _ = tx
                    .send(MailboxTaskMsg::HealEmpty {
                        effective_topic: topic,
                        host,
                        to: current,
                        covers,
                    })
                    .await;
                return;
            }

            // Greedy-chunk by serialized size so no single entry exceeds the
            // host's per-entry cap — but never split one row's cells across
            // chunks (`chunk_rowwise`): each sealed entry is applied
            // independently, and a partial NEW row in one entry loses its
            // insert notification to the split-insert window (#103).
            // Receivers dedup via the CRDT comparator, so chunks (and
            // heal/fast-path overlap) are safe.
            let mut parts: Vec<(String, String)> = Vec::new();
            let mut ok = true;
            for chunk in chunk_rowwise(changes, HEAL_CHUNK_BYTES) {
                let changeset = SyncChangeset {
                    site_id,
                    db_version: current,
                    changes: chunk,
                };
                let Ok(plain) = serde_json::to_vec(&changeset) else {
                    ok = false;
                    break;
                };
                match mailbox_seal::seal(&mailbox_key, &topic_name, &plain) {
                    Ok(sealed) => {
                        parts.push((b64::encode(&sealed.nonce), b64::encode(&sealed.ciphertext)));
                    }
                    Err(e) => {
                        tracing::warn!("mailbox heal: seal failed: {e}");
                        ok = false;
                        break;
                    }
                }
            }

            let _ = tx
                .send(MailboxTaskMsg::HealReady {
                    effective_topic: topic,
                    host,
                    from: watermark,
                    to: current,
                    covers,
                    parts: if ok { parts } else { Vec::new() },
                })
                .await;
        });
    }

    /// A fully-acked healing delta: everything in its coverage snapshot is
    /// durably at the host. Versions dispatched after the build stay
    /// unacked (they are not in the delta) and keep W rewound via the
    /// invariant.
    async fn complete_mailbox_heal(
        &mut self,
        effective_topic: &str,
        host: PeerId,
        to: u64,
        covers: &[u64],
    ) {
        if let Some(h) = self
            .groups
            .get_mut(effective_topic)
            .and_then(|g| g.mailbox_hosts.get_mut(&host))
        {
            for v in covers {
                h.unacked.remove(v);
            }
            h.heal = None;
            h.startup_healed = true;
        }
        self.set_mailbox_watermark(effective_topic, host, to).await;
    }

    /// Handle a mailbox request-response event from the swarm.
    pub(super) async fn handle_mailbox_event(
        &mut self,
        event: request_response::Event<MailboxRequest, MailboxResponse>,
    ) {
        match event {
            request_response::Event::Message {
                message:
                    request_response::Message::Response {
                        request_id,
                        response,
                    },
                ..
            } => {
                if let Some(ctx) = self.pending_mailbox_appends.remove(&request_id) {
                    self.handle_append_response(ctx, response).await;
                } else if let Some(ctx) = self.pending_mailbox_fetches.remove(&request_id) {
                    self.handle_fetch_response(ctx, response).await;
                }
            }
            request_response::Event::Message {
                message:
                    request_response::Message::Request {
                        request, channel, ..
                    },
                peer,
                connection_id,
            } => {
                let groups = &self.groups;
                let now = crate::relay_id::current_period();
                match self.mailbox_host.as_mut() {
                    // Host role: admit (rate gate, own-group check) and hand
                    // the store work to the host's workers; the response
                    // comes back on `mailbox_host_rx`.
                    Some(host) => host.handle_request(
                        peer,
                        connection_id,
                        request,
                        channel,
                        |log, is_append| {
                            host_group_lookup(
                                groups.values().filter_map(|g| {
                                    g.group_key
                                        .as_ref()
                                        .map(|k| (&g.relay_ids, g.topic_name.as_str(), k))
                                }),
                                log,
                                is_append,
                                now,
                            )
                        },
                    ),
                    // Not a host: drop it (the channel closes unanswered),
                    // as every client always has.
                    None => tracing::debug!("ignoring inbound mailbox request from {peer}"),
                }
            }
            request_response::Event::OutboundFailure {
                request_id, error, ..
            } => {
                if let Some(ctx) = self.pending_mailbox_appends.remove(&request_id) {
                    tracing::debug!(
                        topic = %short_topic(&ctx.effective_topic),
                        host = %ctx.host,
                        version = ctx.version,
                        "mailbox append failed: {error} (healing will cover)"
                    );
                    // Fast path: the version stays in the host's unacked set.
                    // Heal chunk: abandon the whole batch; the covers stay
                    // unacked and a later heal retries. Sibling-chunk acks
                    // find their batch gone and are ignored.
                    if ctx.version.is_none()
                        && let Some(h) = self
                            .groups
                            .get_mut(&ctx.effective_topic)
                            .and_then(|g| g.mailbox_hosts.get_mut(&ctx.host))
                    {
                        h.heal = None;
                    }
                } else if let Some(ctx) = self.pending_mailbox_fetches.remove(&request_id) {
                    tracing::debug!(
                        topic = %short_topic(&ctx.effective_topic),
                        host = %ctx.host,
                        slot = ?ctx.slot,
                        "mailbox fetch failed: {error}"
                    );
                    if let Some(h) = self
                        .groups
                        .get_mut(&ctx.effective_topic)
                        .and_then(|g| g.mailbox_hosts.get_mut(&ctx.host))
                    {
                        h.abandon_drain();
                    }
                }
            }
            _ => {}
        }
    }

    async fn handle_append_response(&mut self, ctx: MailboxAppendCtx, response: MailboxResponse) {
        let host = ctx.host;
        match response {
            MailboxResponse::Appended { seq, epoch: _ } => {
                tracing::debug!(
                    topic = %short_topic(&ctx.effective_topic),
                    %host,
                    seq,
                    version = ctx.version,
                    "mailbox append acked"
                );
                let active = self.mailbox_active_hosts().contains(&host);
                match ctx.version {
                    // Fast path: this exact local version is durable now.
                    Some(version) => {
                        let advance = self.groups.get_mut(&ctx.effective_topic).and_then(|g| {
                            let current = g
                                .db_version_cache
                                .load(std::sync::atomic::Ordering::Relaxed)
                                .max(g.local_db_version);
                            let h = g.mailbox_hosts.get_mut(&host)?;
                            h.unacked.remove(&version);
                            // With nothing outstanding, everything up to the
                            // current stamp is covered (see the maintenance
                            // tick for why this is sound only after the
                            // startup heal). A host that is no longer
                            // reachable missed later writes: never advance it.
                            (active && h.startup_healed && h.unacked.is_empty() && h.heal.is_none())
                                .then_some(current)
                        });
                        if let Some(current) = advance {
                            self.set_mailbox_watermark(&ctx.effective_topic, host, current)
                                .await;
                        }
                    }
                    // Heal chunk: count down the batch.
                    None => {
                        let done = match self
                            .groups
                            .get_mut(&ctx.effective_topic)
                            .and_then(|g| g.mailbox_hosts.get_mut(&host))
                            .and_then(|h| h.heal.as_mut())
                        {
                            Some(heal) => {
                                heal.remaining = heal.remaining.saturating_sub(1);
                                (heal.remaining == 0)
                                    .then(|| (heal.to, std::mem::take(&mut heal.covers)))
                            }
                            // Batch was abandoned (a sibling failed) — ignore.
                            None => None,
                        };
                        if let Some((to, covers)) = done {
                            self.complete_mailbox_heal(&ctx.effective_topic, host, to, &covers)
                                .await;
                        }
                    }
                }
            }
            MailboxResponse::Error { kind, message } => {
                tracing::warn!(
                    topic = %short_topic(&ctx.effective_topic),
                    %host,
                    ?kind,
                    "mailbox append rejected: {message}"
                );
                // Fast path: version stays unacked; healing retries later
                // (rate limits and quota rejections are exactly the cases
                // where backing off to the periodic tick is right).
                if let Some(h) = self
                    .groups
                    .get_mut(&ctx.effective_topic)
                    .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    if ctx.version.is_none() {
                        h.heal = None;
                    }
                    if kind == MailboxErrorKind::Disabled {
                        h.refused = true;
                    }
                }
            }
            other => {
                tracing::debug!("unexpected mailbox append response: {other:?}");
            }
        }
    }

    async fn handle_fetch_response(&mut self, ctx: MailboxFetchCtx, response: MailboxResponse) {
        let MailboxFetchCtx {
            effective_topic,
            host,
            session,
            slot,
            after_seq,
        } = ctx;
        let effective_topic = effective_topic.as_str();
        // The response must belong to the host session's front log; anything
        // else is a leftover of an abandoned session — drop it.
        let front_matches = self
            .groups
            .get(effective_topic)
            .and_then(|g| g.mailbox_hosts.get(&host))
            .is_some_and(|h| {
                h.drain_in_flight
                    && h.drain_session == session
                    && h.drain_slots.front() == Some(&slot)
            });
        if !front_matches {
            tracing::debug!(
                topic = %short_topic(effective_topic),
                %host,
                ?slot,
                "ignoring stale mailbox fetch response"
            );
            return;
        }
        let mirror = slot == MailboxSlot::Legacy && self.mailbox_relay_peer() == Some(host);
        let entries = match response {
            MailboxResponse::Entries {
                entries,
                latest_seq,
                first_retained_seq,
                epoch,
                truncated,
            } => {
                let stored_epoch = self
                    .groups
                    .get(effective_topic)
                    .and_then(|g| g.mailbox_hosts.get(&host))
                    .and_then(|h| h.slot_state(slot).1);
                if fetch_gap_detected(
                    after_seq,
                    stored_epoch,
                    first_retained_seq,
                    latest_seq,
                    epoch,
                ) {
                    tracing::warn!(
                        topic = %short_topic(effective_topic),
                        %host,
                        ?slot,
                        after_seq,
                        first_retained_seq,
                        latest_seq,
                        "mailbox gap detected (entries aged out or host log reset) — falling back to full reconcile"
                    );
                    self.diagnostics
                        .mailbox_gap_fallbacks
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    // Reset the cursor to the edge of what's retained and
                    // adopt the (possibly new) epoch, then reconcile: the
                    // retained window still drains below, the reconcile
                    // recovers the lost middle.
                    let new_cursor = first_retained_seq.saturating_sub(1);
                    if let Some(g) = self.groups.get_mut(effective_topic) {
                        if let Some(h) = g.mailbox_hosts.get_mut(&host) {
                            h.set_slot_state(slot, new_cursor, Some(epoch));
                        }
                        let db = g.db.clone();
                        let sink = CursorSink {
                            host: &host.to_string(),
                            slot,
                            mirror_legacy: mirror,
                        };
                        if let Err(e) = persist_cursor(&db, &sink, new_cursor, epoch).await {
                            tracing::warn!("failed to persist mailbox cursor: {e}");
                        }
                    }
                    self.trigger_group_reconcile(effective_topic).await;
                } else if stored_epoch.is_none()
                    && let Some(h) = self
                        .groups
                        .get_mut(effective_topic)
                        .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    // First-ever drain of this log: adopt the epoch
                    // (persisted with the cursor once a page applies).
                    let (cursor, _) = h.slot_state(slot);
                    h.set_slot_state(slot, cursor, Some(epoch));
                }

                if entries.is_empty() {
                    self.complete_drain_slot(effective_topic, host).await;
                    return;
                }
                (entries, epoch, truncated)
            }
            MailboxResponse::Error { kind, message } => {
                tracing::debug!(
                    topic = %short_topic(effective_topic),
                    %host,
                    ?kind,
                    ?slot,
                    "mailbox fetch rejected: {message}"
                );
                if kind == MailboxErrorKind::Disabled && slot == MailboxSlot::Legacy {
                    // A host that only knows relay ids (a member host) does
                    // not serve the pre-rotation log: nothing to finish there.
                    self.complete_drain_slot(effective_topic, host).await;
                    return;
                }
                if let Some(h) = self
                    .groups
                    .get_mut(effective_topic)
                    .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    h.abandon_drain();
                    if kind == MailboxErrorKind::Disabled {
                        h.refused = true;
                    }
                }
                return;
            }
            other => {
                tracing::debug!("unexpected mailbox fetch response: {other:?}");
                if let Some(h) = self
                    .groups
                    .get_mut(effective_topic)
                    .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    h.abandon_drain();
                }
                return;
            }
        };
        let (entries, epoch, truncated) = entries;

        // Decrypt + apply off-loop (Rule: never hold the swarm across DB
        // awaits). The task reports back via `mailbox_task_tx` so the loop
        // can page the next fetch / finish the drain.
        let Some(g) = self.groups.get(effective_topic) else {
            return;
        };
        let Some(mailbox_key) = g.group_key.as_ref().map(|gk| gk.mailbox_key()) else {
            return;
        };
        let db = g.db.clone();
        let change_tx = g.change_tx.clone();
        let registry = g.registry.clone();
        let cache = g.db_version_cache.clone();
        let notif_registry = g.notification_registry.clone();
        let notif_tx = g.notification_tx.clone();
        let topic_name = g.topic_name.clone();
        let local_site = g.site_id;
        let topic = effective_topic.to_string();
        let tx = self.mailbox_task_tx.clone();

        tokio::spawn(async move {
            let host_key = host.to_string();
            let outcome = apply_drain_page(
                &db,
                &change_tx,
                &registry,
                &cache,
                &notif_registry,
                &notif_tx,
                &mailbox_key,
                &topic_name,
                local_site,
                &entries,
                epoch,
                &CursorSink {
                    host: &host_key,
                    slot,
                    mirror_legacy: mirror,
                },
            )
            .await;
            let _ = tx
                .send(MailboxTaskMsg::DrainPageDone {
                    effective_topic: topic,
                    host,
                    session,
                    slot,
                    last_seq: outcome.last_seq,
                    epoch,
                    applied: outcome.applied,
                    truncated,
                    tampered: outcome.tampered,
                    apply_failed: outcome.apply_failed,
                })
                .await;
        });
    }

    /// Handle a message from a spawned mailbox task.
    pub(super) async fn handle_mailbox_task_msg(&mut self, msg: MailboxTaskMsg) {
        match msg {
            MailboxTaskMsg::DrainPageDone {
                effective_topic,
                host,
                session,
                slot,
                last_seq,
                epoch,
                applied,
                truncated,
                tampered,
                apply_failed,
            } => {
                let current = match self
                    .groups
                    .get_mut(&effective_topic)
                    .and_then(|g| g.mailbox_hosts.get_mut(&host))
                {
                    Some(h) => {
                        // The cursor was persisted by the page itself; keep
                        // memory in step whichever session it came from.
                        let (cursor, _) = h.slot_state(slot);
                        h.set_slot_state(slot, cursor.max(last_seq), Some(epoch));
                        let current = h.drain_in_flight && h.drain_session == session;
                        if current {
                            h.drain_applied += applied;
                        }
                        current
                    }
                    None => false,
                };
                if tampered {
                    self.trigger_group_reconcile(&effective_topic).await;
                }
                if !current {
                    // A page of a session that was abandoned while it was
                    // being applied (the host connection dropped; a new
                    // session may already be running). Its entries ARE
                    // applied: report them, so a push wake waiting for a
                    // drain sees them, but never touch the new session's plan.
                    if applied > 0 {
                        self.report_mailbox_drained(&effective_topic, host, applied);
                    }
                    return;
                }
                if apply_failed {
                    // Leave the session; the next wake retries from the
                    // persisted cursors.
                    if let Some(h) = self
                        .groups
                        .get_mut(&effective_topic)
                        .and_then(|g| g.mailbox_hosts.get_mut(&host))
                    {
                        h.abandon_drain();
                    }
                } else if truncated {
                    // Next page of the same log, from the advanced cursor.
                    self.continue_host_drain(&effective_topic, host).await;
                } else {
                    self.complete_drain_slot(&effective_topic, host).await;
                }
            }
            MailboxTaskMsg::HealReady {
                effective_topic,
                host,
                from,
                to,
                covers,
                parts,
            } => {
                let reachable = self.mailbox_active_hosts().contains(&host);
                let Some(g) = self.groups.get_mut(&effective_topic) else {
                    return;
                };
                // Heal chunks go to today's log, like the fast path.
                let relay_log = g.relay_ids.id(crate::relay_id::current_period());
                let Some(h) = g.mailbox_hosts.get_mut(&host) else {
                    return;
                };
                if parts.is_empty() || !reachable {
                    // Build/seal failure or host gone — abandon, retry on a
                    // later tick.
                    h.heal = None;
                    return;
                }
                h.heal = Some(MailboxHeal {
                    to,
                    remaining: parts.len(),
                    covers,
                });
                tracing::info!(
                    topic = %short_topic(&effective_topic),
                    %host,
                    from,
                    to,
                    parts = parts.len(),
                    "mailbox heal: appending delta for un-acked versions"
                );
                for (nonce, ciphertext) in parts {
                    let request = MailboxRequest::Append {
                        topic: relay_log.clone(),
                        nonce,
                        ciphertext,
                    };
                    let request_id = self
                        .swarm
                        .behaviour_mut()
                        .mailbox
                        .send_request(&host, request);
                    self.pending_mailbox_appends.insert(
                        request_id,
                        MailboxAppendCtx {
                            effective_topic: effective_topic.clone(),
                            host,
                            version: None,
                        },
                    );
                }
            }
            MailboxTaskMsg::HealEmpty {
                effective_topic,
                host,
                to,
                covers,
            } => {
                self.complete_mailbox_heal(&effective_topic, host, to, &covers)
                    .await;
            }
            MailboxTaskMsg::HostsLoaded {
                effective_topic,
                rows,
                migrated,
            } => {
                let rewind = match self.groups.get_mut(&effective_topic) {
                    Some(g) => {
                        apply_loaded_hosts(g, rows, migrated);
                        g.mailbox_unloaded_min_write.take()
                    }
                    None => return,
                };
                // Writes made before the rows loaded must still sit above
                // every loaded host's W.
                if let Some(v) = rewind {
                    let hosts: Vec<(PeerId, u64)> = self
                        .groups
                        .get(&effective_topic)
                        .map(|g| {
                            g.mailbox_hosts
                                .iter()
                                .map(|(p, h)| (*p, h.acked_version.min(v.saturating_sub(1))))
                                .collect()
                        })
                        .unwrap_or_default();
                    for (host, candidate) in hosts {
                        self.set_mailbox_watermark(&effective_topic, host, candidate)
                            .await;
                    }
                }
                self.start_mailbox_drain(&effective_topic);
                self.maybe_heal_mailbox(&effective_topic);
            }
        }
    }

    /// Final page applied: emit the completion event, release the session,
    /// and use the quiet moment to heal any append backlog.
    async fn finish_mailbox_drain(&mut self, effective_topic: &str, host: PeerId) {
        let applied = match self
            .groups
            .get_mut(effective_topic)
            .and_then(|g| g.mailbox_hosts.get_mut(&host))
        {
            Some(h) => {
                h.abandon_drain();
                std::mem::take(&mut h.drain_applied)
            }
            None => 0,
        };
        tracing::info!(
            topic = %short_topic(effective_topic),
            %host,
            entries = applied,
            "mailbox drain complete"
        );
        self.report_mailbox_drained(effective_topic, host, applied);
        if self.ensure_mailbox_host(effective_topic, host) {
            self.maybe_heal_host(effective_topic, host);
        }
    }

    /// Count drained entries and emit `MailboxDrained` for them.
    fn report_mailbox_drained(&mut self, effective_topic: &str, host: PeerId, applied: u64) {
        tracing::debug!(
            topic = %short_topic(effective_topic),
            %host,
            entries = applied,
            "mailbox entries drained"
        );
        self.diagnostics
            .mailbox_entries_drained
            .fetch_add(applied, std::sync::atomic::Ordering::Relaxed);
        if applied > 0
            && let Some((until, drained)) = self.drained_since_suspension.as_mut()
            && tokio::time::Instant::now() < *until
        {
            *drained.entry(effective_topic.to_string()).or_default() += applied;
        }
        self.emit_network_event(crate::network_status::NetworkEvent::MailboxDrained {
            topic: effective_topic.to_string(),
            entries: applied,
        });
    }

    /// Group-scoped equivalent of `EngineCommand::RequestFullSync`: clear the
    /// group's peer cursors so the next version-vector round asks from 0,
    /// then kick a sync pass. Used by the gap and tamper fallbacks — the
    /// paths where mailbox data was lost or unusable and correctness now
    /// rides on the reconcile.
    async fn trigger_group_reconcile(&mut self, effective_topic: &str) {
        if let Some(g) = self.groups.get_mut(effective_topic) {
            g.peer_db_versions.clear();
            g.peer_reported_versions.clear();
            g.pending_sync_peers.clear();
        }
        self.sync_all_known_peers().await;
    }
}

#[cfg(test)]
mod tests {
    use super::effective_watermark;
    use super::*;
    use crate::messages::{ColumnChange, NodeId};
    use crate::registry::{TableMeta, TableRegistry};
    use std::collections::BTreeSet;
    use std::sync::atomic::AtomicU64;

    const MAILBOX_KEY: [u8; 32] = [7u8; 32];
    const TOPIC: &str = "wavesync2-drain-test";
    const LOCAL_SITE: NodeId = NodeId([1u8; 16]);
    const REMOTE_SITE: NodeId = NodeId([2u8; 16]);

    /// #107: the dial must default OFF — always-append is the 0.9.0
    /// behavior and stays the default until field-proven.
    #[test]
    fn dial_defaults_to_none() {
        assert!(EngineConfig::default().mailbox_append_after.is_none());
    }

    /// #107 helper contracts. `deferred` is always a subset of `unacked`
    /// (the watermark invariant rides on unacked; deferred only marks
    /// which members are inside their dial window).
    #[test]
    fn dial_helpers() {
        use std::collections::HashMap;
        use tokio::time::Instant;

        // heal_needed: a backlog that is ALL deferred must not trigger the
        // unacked heal (the maintenance tick would otherwise append every
        // deferred version 3s after the write and defeat the dial).
        let now = Instant::now();
        let unacked: BTreeSet<u64> = [5, 7].into_iter().collect();
        let mut deferred: HashMap<u64, Instant> = HashMap::new();
        deferred.insert(5, now);
        deferred.insert(7, now);
        assert!(!heal_needed(&unacked, &deferred));
        // ...but one non-deferred unacked version (real outage backlog)
        // does need healing.
        deferred.remove(&7);
        assert!(heal_needed(&unacked, &deferred));
        // Empty unacked never needs the unacked heal.
        assert!(!heal_needed(&BTreeSet::new(), &HashMap::new()));

        // due_deferred: drains exactly the expired deadlines.
        let later = now + std::time::Duration::from_secs(60);
        let mut d: HashMap<u64, Instant> = HashMap::new();
        d.insert(1, now); // due
        d.insert(2, later); // not due
        let mut due = due_deferred(&mut d, now);
        due.sort_unstable();
        assert_eq!(due, vec![1]);
        assert!(d.contains_key(&2) && !d.contains_key(&1));

        // settle_covered: a fully-acked deferred version leaves the window
        // AND every host's unacked set (skip); a non-deferred version is
        // untouched (its append is in-flight or done — acks say nothing
        // about the hosts).
        let host_a = libp2p::PeerId::random();
        let host_b = libp2p::PeerId::random();
        let mut hosts: HashMap<libp2p::PeerId, MailboxHostState> = HashMap::new();
        for h in [host_a, host_b] {
            hosts.insert(
                h,
                MailboxHostState {
                    unacked: [3, 4].into_iter().collect(),
                    ..MailboxHostState::default()
                },
            );
        }
        let mut deferred: HashMap<u64, Instant> = HashMap::new();
        deferred.insert(3, later);
        assert!(settle_covered(&mut hosts, &mut deferred, 3));
        assert!(deferred.is_empty());
        assert!(hosts.values().all(|h| !h.unacked.contains(&3)));
        assert!(!settle_covered(&mut hosts, &mut deferred, 4));
        assert!(hosts.values().all(|h| h.unacked.contains(&4)));
    }

    /// #107: a deferred version must keep blocking the watermark freshness
    /// advance (it is in `mailbox_unacked`) while NOT triggering the
    /// unacked heal. This is the pair of predicates that together keep the
    /// dial safe: crash-coverage stays, early re-append doesn't happen.
    #[test]
    fn deferred_blocks_freshness_but_not_heal() {
        use std::collections::HashMap;
        let now = tokio::time::Instant::now();
        let unacked: BTreeSet<u64> = [9].into_iter().collect();
        let mut deferred = HashMap::new();
        deferred.insert(9, now + std::time::Duration::from_secs(30));
        // The freshness advance gate is `unacked.is_empty()` — still blocked.
        assert!(!unacked.is_empty());
        // The heal gate is heal_needed — not triggered.
        assert!(!heal_needed(&unacked, &deferred));
    }

    async fn drain_test_db() -> DatabaseConnection {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        shadow::create_meta_table(&db).await.unwrap();
        crate::capture::ensure_capture_tables(&db).await.unwrap();
        crate::peer_tracker::create_peer_versions_table(&db)
            .await
            .unwrap();
        db
    }

    /// Registers `tasks` (table + shadow + registry meta) the way a real
    /// schema registration would, so applies against it commit for real.
    async fn register_tasks_table(db: &DatabaseConnection, registry: &TableRegistry) {
        use sea_orm::ConnectionTrait;
        db.execute_unprepared("CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT)")
            .await
            .unwrap();
        shadow::create_shadow_table(db, "tasks").await.unwrap();
        registry.register(TableMeta {
            table_name: "tasks".to_string(),
            primary_key_column: "id".to_string(),
            columns: vec!["id".to_string(), "title".to_string()],
            delete_policy: crate::messages::DeletePolicy::default(),
        });
    }

    fn changeset_for(table: &str, site: NodeId) -> SyncChangeset {
        SyncChangeset {
            site_id: site,
            db_version: 1,
            changes: vec![ColumnChange {
                table: table.into(),
                pk: "row-1".into(),
                cid: "title".into(),
                val: Some(serde_json::json!("hello")),
                site_id: site,
                col_version: 1,
                cl: 1,
                seq: 0,
                db_version: 1,
                deleted_ts: None,
            }],
        }
    }

    fn sealed_entry(seq: u64, changeset: &SyncChangeset) -> MailboxEntry {
        let plain = serde_json::to_vec(changeset).unwrap();
        let sealed = mailbox_seal::seal(&MAILBOX_KEY, TOPIC, &plain).unwrap();
        MailboxEntry {
            seq,
            nonce: b64::encode(&sealed.nonce),
            ciphertext: b64::encode(&sealed.ciphertext),
        }
    }

    async fn run_page(
        db: &DatabaseConnection,
        registry: &TableRegistry,
        entries: &[MailboxEntry],
    ) -> DrainPageOutcome {
        let (change_tx, _) = broadcast::channel::<ChangeNotification>(16);
        let (notif_tx, _) = broadcast::channel::<crate::notify::Notification>(16);
        let notif_registry = crate::registry::NotificationRegistry::new();
        let cache = AtomicU64::new(0);
        apply_drain_page(
            db,
            &change_tx,
            registry,
            &cache,
            &notif_registry,
            &notif_tx,
            &MAILBOX_KEY,
            TOPIC,
            LOCAL_SITE,
            entries,
            3,
            &CursorSink {
                host: "relay",
                slot: MailboxSlot::Legacy,
                mirror_legacy: true,
            },
        )
        .await
    }

    /// Rotating logs: a page drained from one host's day log persists that
    /// (host, day) cursor only — other days, other hosts and the
    /// pre-rotation cursor are untouched (each log has its own seq space;
    /// mixing them would skip entries).
    #[tokio::test]
    async fn drain_persists_cursor_per_host_and_day() {
        let db = drain_test_db().await;
        let registry = TableRegistry::new();
        register_tasks_table(&db, &registry).await;
        let (change_tx, _) = broadcast::channel::<ChangeNotification>(16);
        let (notif_tx, _) = broadcast::channel::<crate::notify::Notification>(16);
        let notif_registry = crate::registry::NotificationRegistry::new();
        let cache = AtomicU64::new(0);
        let entries = vec![sealed_entry(4, &changeset_for("tasks", REMOTE_SITE))];
        let outcome = apply_drain_page(
            &db,
            &change_tx,
            &registry,
            &cache,
            &notif_registry,
            &notif_tx,
            &MAILBOX_KEY,
            TOPIC,
            LOCAL_SITE,
            &entries,
            9,
            &CursorSink {
                host: "anchor",
                slot: MailboxSlot::Day(500),
                // Ignored for day logs: the legacy keys belong to the
                // pre-rotation log.
                mirror_legacy: true,
            },
        )
        .await;
        assert_eq!(outcome.applied, 1);
        let (rows, _) = shadow::get_mailbox_host_rows(&db).await.unwrap();
        let anchor = &rows.iter().find(|(h, _)| h == "anchor").unwrap().1;
        assert_eq!(
            anchor.slots[&MailboxSlot::Day(500)],
            shadow::MailboxSlotState {
                cursor: 4,
                epoch: Some(9),
                done: false
            }
        );
        assert!(!anchor.slots.contains_key(&MailboxSlot::Day(501)));
        assert_eq!((anchor.cursor, anchor.epoch), (0, None));
        assert!(rows.iter().all(|(h, _)| h == "anchor"));
        assert_eq!(shadow::get_mailbox_meta(&db).await.unwrap().cursor, 0);

        // Loaded back into host state, the day cursor is what the next
        // fetch of that day starts from.
        let h = MailboxHostState::from_row(anchor.clone());
        assert_eq!(h.slot_state(MailboxSlot::Day(500)), (4, Some(9)));
        assert_eq!(h.slot_state(MailboxSlot::Day(501)), (0, None));
        assert_eq!(h.slot_state(MailboxSlot::Legacy), (0, None));
    }

    #[test]
    fn drain_plan_walks_unfinished_logs_oldest_first() {
        use crate::relay_id::MAILBOX_LOOKBACK_DAYS;
        let now = 1000;
        // Fresh host: every day of the window, no pre-rotation log.
        let mut h = MailboxHostState::default();
        let plan: Vec<MailboxSlot> = plan_host_drain(&h, now).into();
        assert_eq!(plan.len() as u64, MAILBOX_LOOKBACK_DAYS + 2);
        assert_eq!(plan[0], MailboxSlot::Day(now - MAILBOX_LOOKBACK_DAYS));
        assert_eq!(*plan.last().unwrap(), MailboxSlot::Day(now + 1));
        assert!(plan.windows(2).all(|w| w[0] < w[1]));

        // Finished days are skipped; a pre-rotation log this device drained
        // before (epoch known, e.g. migrated from the single-relay keys) is
        // walked first; a finished one is not.
        for p in (now - MAILBOX_LOOKBACK_DAYS)..=(now - 2) {
            h.days.insert(
                p,
                shadow::MailboxSlotState {
                    cursor: 3,
                    epoch: Some(1),
                    done: true,
                },
            );
        }
        h.cursor = 11;
        h.epoch = Some(5);
        let plan: Vec<MailboxSlot> = plan_host_drain(&h, now).into();
        assert_eq!(
            plan,
            vec![
                MailboxSlot::Legacy,
                MailboxSlot::Day(now - 1),
                MailboxSlot::Day(now),
                MailboxSlot::Day(now + 1)
            ]
        );
        assert_eq!(h.slot_state(MailboxSlot::Legacy), (11, Some(5)));
        h.legacy_done = true;
        assert!(!plan_host_drain(&h, now).contains(&MailboxSlot::Legacy));
        // No epoch = this device never drained the stable-topic log on this
        // host: nothing to finish, and fetching it would show the topic.
        h.legacy_done = false;
        h.epoch = None;
        assert!(!plan_host_drain(&h, now).contains(&MailboxSlot::Legacy));
        // Tomorrow is never closed, so a plan is never empty.
        assert!(!crate::relay_id::RelayIds::period_is_closed(now + 1, now));
        assert!(!crate::relay_id::RelayIds::period_is_closed(now - 1, now));
        assert!(crate::relay_id::RelayIds::period_is_closed(now - 2, now));
    }

    /// Member host (own-groups mode): a rotating relay id maps back to the
    /// host's own group for today and yesterday (appends) and the whole
    /// drain window (fetches); another group's id, the effective topic and
    /// ids too far from the host's clock are refused. The returned AAD is
    /// the effective topic, so a member's sealed entry stored under the
    /// relay id passes the host's decrypt-to-prove-membership check.
    #[tokio::test]
    async fn member_host_maps_rotating_ids_to_its_own_groups_only() {
        use crate::relay_id::{MAILBOX_LOOKBACK_DAYS, RelayIds};
        let mine = GroupKey::from_passphrase("pw-mine", "household");
        let mine_topic = mine.derive_topic("household");
        let mine_ids = RelayIds::new(Some(&mine), &mine_topic);
        let other = GroupKey::from_passphrase("pw-other", "household");
        let other_ids = RelayIds::new(Some(&other), &other.derive_topic("household"));
        let groups = || [(&mine_ids, mine_topic.as_str(), &mine)];
        let now = 20_000;

        for day in [now, now - 1, now + 1] {
            let got = host_group_lookup(groups(), &mine_ids.id(day), true, now)
                .unwrap_or_else(|| panic!("append under day {day} refused"));
            assert_eq!(got, (mine.mailbox_key(), mine_topic.clone()));
        }
        // Not a member of that group: refused for append and fetch.
        for day in [now, now - 1] {
            assert!(host_group_lookup(groups(), &other_ids.id(day), true, now).is_none());
            assert!(host_group_lookup(groups(), &other_ids.id(day), false, now).is_none());
        }
        // The stable topic is never a log name a host recognises.
        assert!(host_group_lookup(groups(), &mine_topic, true, now).is_none());
        assert!(host_group_lookup(groups(), &mine_topic, false, now).is_none());
        // An old day: no honest sender appends to it any more, but a member
        // coming back may still drain it.
        let old = mine_ids.id(now - 5);
        assert!(host_group_lookup(groups(), &old, true, now).is_none());
        assert!(host_group_lookup(groups(), &old, false, now).is_some());
        let oldest = mine_ids.id(now - MAILBOX_LOOKBACK_DAYS - 1);
        assert!(host_group_lookup(groups(), &oldest, false, now).is_some());
        assert!(
            host_group_lookup(
                groups(),
                &mine_ids.id(now - MAILBOX_LOOKBACK_DAYS - 2),
                false,
                now
            )
            .is_none()
        );
        assert!(host_group_lookup(groups(), &mine_ids.id(now + 3), false, now).is_none());

        // The full admission path: an entry a member sealed (AAD = effective
        // topic) and appended under yesterday's relay id is stored under that
        // id; the same entry sealed by a non-member is refused.
        let store = crate::mailbox_host::store::MailboxStore::open(
            ":memory:",
            crate::mailbox_host::store::MailboxLimits {
                ttl: std::time::Duration::from_secs(3600),
                max_entry_bytes: 1 << 20,
                max_topic_entries: 100,
                max_topic_bytes: 1 << 24,
                max_total_bytes: 1 << 26,
            },
        )
        .await
        .unwrap();
        let yesterday = mine_ids.id(now - 1);
        let job = |key: &[u8; 32], aad: &str| {
            let sealed = mailbox_seal::seal(key, aad, b"changeset").unwrap();
            crate::mailbox_host::HostJob::Append {
                topic: yesterday.clone(),
                nonce: b64::encode(&sealed.nonce),
                ciphertext: b64::encode(&sealed.ciphertext),
                verify: host_group_lookup(groups(), &yesterday, true, now),
            }
        };
        let ok = crate::mailbox_host::execute(&store, job(&mine.mailbox_key(), &mine_topic)).await;
        assert!(
            matches!(ok, MailboxResponse::Appended { seq: 1, .. }),
            "{ok:?}"
        );
        let other_topic = other.derive_topic("household");
        let bad =
            crate::mailbox_host::execute(&store, job(&other.mailbox_key(), &other_topic)).await;
        assert!(matches!(bad, MailboxResponse::Error { .. }), "{bad:?}");
        // Sealed with the right key but bound to the relay id instead of the
        // topic (a client that got the AAD wrong) does not verify either.
        let wrong_aad =
            crate::mailbox_host::execute(&store, job(&mine.mailbox_key(), &yesterday)).await;
        assert!(
            matches!(wrong_aad, MailboxResponse::Error { .. }),
            "{wrong_aad:?}"
        );
    }

    /// #104 REGRESSION — a drained entry whose changeset targets a table the
    /// app has not registered YET (join-time race: the drain won against
    /// `register(...).sync()`) must NOT be consumed. Advancing the cursor
    /// past it means the entry is never re-fetched and the data is silently
    /// lost group-wide once no live peer still holds the rows.
    #[tokio::test]
    async fn drain_defers_unregistered_table_entries_without_consuming() {
        let db = drain_test_db().await;
        let registry = TableRegistry::new(); // schema not registered yet

        let entries = vec![sealed_entry(5, &changeset_for("tasks", REMOTE_SITE))];
        let outcome = run_page(&db, &registry, &entries).await;

        assert!(
            outcome.apply_failed,
            "unregistered-table entry must end the page as not-delivered"
        );
        assert_eq!(outcome.applied, 0);
        let meta = shadow::get_mailbox_meta(&db).await.unwrap();
        assert_eq!(
            meta.cursor, 0,
            "cursor must not be persisted past an entry whose table isn't registered — \
             consuming it here is permanent data loss (#104)"
        );
    }

    /// Companion to the #104 test: once the table IS registered, the same
    /// entry applies and the cursor advances normally.
    #[tokio::test]
    async fn drain_applies_registered_table_entries_and_advances_cursor() {
        let db = drain_test_db().await;
        let registry = TableRegistry::new();
        register_tasks_table(&db, &registry).await;

        let entries = vec![sealed_entry(5, &changeset_for("tasks", REMOTE_SITE))];
        let outcome = run_page(&db, &registry, &entries).await;

        assert!(!outcome.apply_failed);
        assert_eq!(outcome.applied, 1);
        assert_eq!(outcome.last_seq, 5);
        let meta = shadow::get_mailbox_meta(&db).await.unwrap();
        assert_eq!(meta.cursor, 5);
    }

    /// Policy lock-in: a tampered entry is consumed (poison must not wedge
    /// the mailbox) and flagged so the caller falls back to reconcile.
    #[tokio::test]
    async fn drain_consumes_tampered_entries_and_flags_reconcile() {
        let db = drain_test_db().await;
        let registry = TableRegistry::new();

        let entries = vec![MailboxEntry {
            seq: 5,
            nonce: b64::encode(&[0u8; mailbox_seal::NONCE_LEN]),
            ciphertext: b64::encode(b"garbage"),
        }];
        let outcome = run_page(&db, &registry, &entries).await;

        assert!(outcome.tampered);
        assert!(!outcome.apply_failed);
        assert_eq!(outcome.applied, 0);
        let meta = shadow::get_mailbox_meta(&db).await.unwrap();
        assert_eq!(meta.cursor, 5, "poison entries are skipped, not retried");
    }

    /// Policy lock-in: our own round-tripped entry is consumed without
    /// applying — even when its table isn't registered (there is nothing to
    /// lose: the data is already local).
    #[tokio::test]
    async fn drain_consumes_own_site_entries_without_applying() {
        let db = drain_test_db().await;
        let registry = TableRegistry::new();

        let entries = vec![sealed_entry(5, &changeset_for("tasks", LOCAL_SITE))];
        let outcome = run_page(&db, &registry, &entries).await;

        assert!(!outcome.apply_failed);
        assert_eq!(outcome.applied, 0);
        let meta = shadow::get_mailbox_meta(&db).await.unwrap();
        assert_eq!(meta.cursor, 5);
    }

    // ── heal chunker row alignment (#103) ──

    fn cell(table: &str, pk: &str, cid: &str, seq: u32) -> ColumnChange {
        ColumnChange {
            table: table.into(),
            pk: pk.into(),
            cid: cid.into(),
            val: Some(serde_json::json!("v")),
            site_id: REMOTE_SITE,
            col_version: 1,
            cl: 1,
            seq,
            db_version: 1,
            deleted_ts: None,
        }
    }

    fn cell_bytes(c: &ColumnChange) -> usize {
        serde_json::to_vec(c).unwrap().len()
    }

    /// #103 — a heal chunk boundary must fall between rows, never through
    /// one: each sealed entry applies independently, so a split NEW row
    /// re-creates the partial-insert notification loss.
    #[test]
    fn heal_chunks_never_split_a_row() {
        // Interleave two rows' cells so naive per-cell packing would split
        // both, and size the budget so the two rows can't share a chunk.
        let changes = vec![
            cell("t", "a", "c1", 0),
            cell("t", "b", "c1", 1),
            cell("t", "a", "c2", 2),
            cell("t", "b", "c2", 3),
            cell("t", "a", "c3", 4),
        ];
        let row_a_bytes: usize = changes
            .iter()
            .filter(|c| c.pk.0 == "a")
            .map(cell_bytes)
            .sum();
        let chunks = super::chunk_rowwise(changes, row_a_bytes + 1);

        assert!(chunks.len() >= 2, "budget forces at least two chunks");
        for chunk in &chunks {
            for pk in ["a", "b"] {
                let n = chunk.iter().filter(|c| c.pk.0 == pk).count();
                assert!(
                    n == 0 || n == (if pk == "a" { 3 } else { 2 }),
                    "row {pk} must appear whole in one chunk or not at all, found {n} cells"
                );
            }
        }
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, 5, "no cell may be dropped");
    }

    /// A single row larger than the budget still ships — as its own
    /// oversized chunk, never split.
    #[test]
    fn heal_chunk_oversized_row_ships_whole() {
        let changes = vec![
            cell("t", "big", "c1", 0),
            cell("t", "big", "c2", 1),
            cell("t", "big", "c3", 2),
        ];
        let chunks = super::chunk_rowwise(changes, 1);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 3);
    }

    #[test]
    fn heal_chunks_pack_multiple_small_rows_together() {
        let changes = vec![
            cell("t", "a", "c1", 0),
            cell("t", "b", "c1", 1),
            cell("t", "c", "c1", 2),
        ];
        let chunks = super::chunk_rowwise(changes, usize::MAX);
        assert_eq!(chunks.len(), 1, "everything fits in one chunk");
        assert_eq!(chunks[0].len(), 3);
    }

    #[test]
    fn no_unacked_versions_lets_candidate_through() {
        let unacked = BTreeSet::new();
        assert_eq!(effective_watermark(7, &unacked), 7);
    }

    #[test]
    fn unacked_version_below_candidate_rewinds() {
        // A local write stamped 3 (connection-side counter) while the
        // remote-apply path already produced stamp 7: W must sit below 3 or
        // healing (`get_changes_since(W)`) would never pick the write up.
        let unacked = BTreeSet::from([3, 9]);
        assert_eq!(effective_watermark(7, &unacked), 2);
    }

    #[test]
    fn unacked_version_above_candidate_is_no_constraint() {
        let unacked = BTreeSet::from([9]);
        assert_eq!(effective_watermark(7, &unacked), 7);
    }

    #[test]
    fn unacked_version_zero_saturates() {
        let unacked = BTreeSet::from([0]);
        assert_eq!(effective_watermark(5, &unacked), 0);
    }
}
