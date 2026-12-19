//! Rotating relay-facing group identifiers.
//!
//! Everything a group shows to the relay — the rendezvous namespace, the
//! `AnnouncePresence` / `PeerJoined` topic, the mailbox log name and the push
//! `RegisterToken` / `NotifyTopic` topic — used to be the group's effective
//! topic (`wavesync2-<BLAKE3(user_topic, group_key)>`), a string that never
//! changes. A relay operator could therefore follow one group across its
//! whole lifetime: every mailbox entry, every wake, every presence
//! announcement filed under the same name.
//!
//! The relay now sees a **relay id** instead:
//!
//! ```text
//! rid(period) = "wavesync2-r" || hex(BLAKE3-keyed(rid_key, "wavesync-relay-id" || period_le64))
//! rid_key     = BLAKE3-derive_key("wavesyncdb-relay-id-v1", group_key)
//! period      = floor(unix_time / 86400)            (UTC day)
//! ```
//!
//! Ids for different days are unlinkable without the group key, so the
//! relay's stores, logs and metrics no longer carry a group name that lives
//! longer than a day. The peer↔peer protocol (topic field, HMAC) is untouched:
//! those messages travel inside end-to-end encrypted connections (Noise over
//! the relayed circuit) and were never relay-visible.
//!
//! "The relay" here means every piece of infrastructure a group talks to by
//! name: the primary relay AND every secondary relay held by multi-homing
//! (presence, `PeerJoined`, push tokens), the rendezvous server, and every
//! mailbox host — the relay, an open/blind anchor, or a member peer hosting
//! the mailbox. A member host maps a relay id back to one of its own groups
//! by computing that group's ids for the days around its own clock
//! (`RelayIds::host_append_periods` / `RelayIds::host_fetch_periods`), then
//! still requires the append to open under the group's mailbox key.
//! Mailbox sealing is unchanged: the AEAD's associated data is the stable
//! effective topic, which is never sent.
//!
//! The ids are opaque strings to the relay, so no relay change is needed. The
//! `wavesync2-` prefix is kept on purpose: the relay already shortens it in
//! logs and metric labels.
//!
//! ## Overlap windows (clock skew and the day boundary)
//!
//! Peers do not agree on the time to the second, so each role uses a window
//! of periods around its own `now`:
//!
//! | role | ids used |
//! |---|---|
//! | presence + rendezvous (register and discover) | `now-1`, `now` |
//! | mailbox append | `now` |
//! | mailbox drain (every host) | `now-MAILBOX_LOOKBACK_DAYS ..= now+1` (finished days skipped) |
//! | member mailbox host: accept append | `now-1 ..= now+1` |
//! | member mailbox host: accept fetch | `now-MAILBOX_LOOKBACK_DAYS-1 ..= now+2` |
//! | push token registration | `now-1 ..= now+PUSH_HORIZON_DAYS` |
//! | `NotifyTopic` | `now` |
//!
//! Two peers whose clocks fall on adjacent days still share an id for every
//! role. Push tokens are registered ahead of time because a sleeping phone
//! cannot wake up at midnight to re-register: a phone that is not woken for
//! more than `PUSH_HORIZON_DAYS` stops getting wakes until it next runs.
//!
//! ## What this does NOT hide
//!
//! The relay still sees libp2p peer ids, IP addresses and push tokens, all of
//! which are stable. An operator that correlates on those can still link one
//! device's ids across days. Rotation removes the stable *group* name from the
//! relay's view and from everything it stores; it is not anonymity.
//!
//! ## Compatibility
//!
//! A derivation change: peers that derive relay ids and peers that still use
//! the effective topic never meet through the relay (presence, rendezvous,
//! mailbox and push all miss). Upgrade every peer of a group together. LAN
//! (mDNS) and direct connections still work across versions because the
//! peer↔peer protocol is unchanged.

use std::sync::atomic::{AtomicI64, Ordering};

use crate::auth::GroupKey;

/// Length of one rotation period, in seconds (one UTC day).
pub const PERIOD_SECS: u64 = 86_400;

/// How many days ahead a push token is registered. Bounds how long a phone
/// can sleep (no wake at all) and still be woken by the next write. Each
/// group costs `PUSH_HORIZON_DAYS + 2` token rows at the relay, which caps a
/// device at `32 / 8 = 4` push-enabled groups per relay.
pub(crate) const PUSH_HORIZON_DAYS: u64 = 6;

/// How many past days a drain looks at. The relay's default mailbox TTL is
/// 7 days; one extra day covers a partly-elapsed first day and clock skew.
pub(crate) const MAILBOX_LOOKBACK_DAYS: u64 = 8;

/// Prefix of every relay id. Shares the effective topic's `wavesync2-`
/// prefix so existing relays shorten it in logs and metric labels.
pub const RELAY_ID_PREFIX: &str = "wavesync2-r";

/// Test-only day offset added to the wall-clock period.
static PERIOD_OFFSET_DAYS: AtomicI64 = AtomicI64::new(0);

/// Shift this process's notion of "today" by `days` (process-wide).
///
/// Test hook only: lets a test cross a rotation boundary without waiting for
/// midnight. Never call it in an application — peers whose periods disagree
/// by more than one day stop finding each other through the relay.
#[doc(hidden)]
pub fn set_period_offset_for_testing(days: i64) {
    PERIOD_OFFSET_DAYS.store(days, Ordering::SeqCst);
}

/// Current test offset in days (0 in production).
#[doc(hidden)]
pub fn period_offset_for_testing() -> i64 {
    PERIOD_OFFSET_DAYS.load(Ordering::SeqCst)
}

#[cfg(not(target_arch = "wasm32"))]
fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(target_arch = "wasm32")]
fn unix_now_secs() -> u64 {
    (js_sys::Date::now() / 1000.0) as u64
}

/// The current rotation period (UTC day number), including any test offset.
pub fn current_period() -> u64 {
    period_at(unix_now_secs(), PERIOD_OFFSET_DAYS.load(Ordering::SeqCst))
}

fn period_at(unix_secs: u64, offset_days: i64) -> u64 {
    ((unix_secs / PERIOD_SECS) as i64 + offset_days).max(0) as u64
}

/// Derives a group's relay ids. Cheap to clone; holds only the 32-byte
/// relay-id subkey (never the group key itself).
#[derive(Clone)]
pub struct RelayIds {
    key: [u8; 32],
}

impl std::fmt::Debug for RelayIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RelayIds(..)")
    }
}

impl RelayIds {
    /// Relay ids for a group. With a passphrase the subkey comes from the
    /// group key (domain-separated, so it reveals nothing about the key or
    /// the MAC key). Without one there is no secret: the subkey is derived
    /// from the effective topic, which still rotates the id but cannot stop
    /// anyone who knows the topic from computing it.
    pub fn new(group_key: Option<&GroupKey>, effective_topic: &str) -> Self {
        let key = match group_key {
            Some(gk) => gk.relay_id_key(),
            None => {
                let mut h = blake3::Hasher::new_derive_key("wavesyncdb-relay-id-open-v1");
                h.update(effective_topic.as_bytes());
                *h.finalize().as_bytes()
            }
        };
        Self { key }
    }

    /// The relay id for `period`.
    pub fn id(&self, period: u64) -> String {
        let mut h = blake3::Hasher::new_keyed(&self.key);
        h.update(b"wavesync-relay-id");
        h.update(&period.to_le_bytes());
        format!("{RELAY_ID_PREFIX}{}", h.finalize().to_hex())
    }

    /// Ids to announce presence / register and discover rendezvous under:
    /// yesterday's and today's. Two peers on adjacent days share one.
    pub(crate) fn presence_ids(&self, now: u64) -> Vec<String> {
        let mut out = Vec::with_capacity(2);
        if now > 0 {
            out.push(self.id(now - 1));
        }
        out.push(self.id(now));
        out
    }

    /// Ids a push token is registered under: `now-1 ..= now+PUSH_HORIZON_DAYS`.
    // Native engine only (the browser client has no push or mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn push_ids(&self, now: u64) -> Vec<String> {
        (now.saturating_sub(1)..=now + PUSH_HORIZON_DAYS)
            .map(|p| self.id(p))
            .collect()
    }

    /// Push ids that have aged out of [`Self::push_ids`] but may still be
    /// registered at the relay from an earlier run (the relay keeps token
    /// rows until told otherwise). Swept with `UnregisterToken` so stale rows
    /// do not eat the relay's per-peer registration cap.
    // Native engine only (the browser client has no push or mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn stale_push_ids(&self, now: u64) -> Vec<String> {
        let hi = now.saturating_sub(2);
        let lo = now.saturating_sub(2 + PUSH_HORIZON_DAYS + 1);
        if now < 2 {
            return Vec::new();
        }
        (lo..=hi).map(|p| self.id(p)).collect()
    }

    /// Periods a mailbox drain considers: `now-MAILBOX_LOOKBACK_DAYS ..= now+1`.
    // Native engine only (the browser client has no push or mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn drain_periods(now: u64) -> std::ops::RangeInclusive<u64> {
        now.saturating_sub(MAILBOX_LOOKBACK_DAYS)..=now + 1
    }

    /// Whether a drained day can be marked finished: no honest peer (clock
    /// within a day of ours) appends under it any more.
    // Native engine only (the browser client has no push or mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn period_is_closed(period: u64, now: u64) -> bool {
        period + 2 <= now
    }

    /// Periods a member mailbox host (own-groups mode) accepts an append
    /// for: `now-1 ..= now+1`. A sender appends under its own today, so this
    /// admits any sender whose clock is within a day of the host's.
    // Native engine only (the browser client hosts no mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn host_append_periods(now: u64) -> std::ops::RangeInclusive<u64> {
        now.saturating_sub(1)..=now + 1
    }

    /// Periods a member mailbox host accepts a fetch for: a client's whole
    /// drain window ([`Self::drain_periods`]) widened by one day on each
    /// side for clock skew, so an honest member is never refused one of its
    /// days (a refusal marks the host as not hosting the group).
    // Native engine only (the browser client hosts no mailbox).
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    pub(crate) fn host_fetch_periods(now: u64) -> std::ops::RangeInclusive<u64> {
        now.saturating_sub(MAILBOX_LOOKBACK_DAYS + 1)..=now + 2
    }

    /// If `candidate` is this group's id for a period in `periods`, return
    /// that period.
    pub(crate) fn match_in(
        &self,
        candidate: &str,
        periods: std::ops::RangeInclusive<u64>,
    ) -> Option<u64> {
        if !candidate.starts_with(RELAY_ID_PREFIX) {
            return None;
        }
        periods.into_iter().find(|&p| self.id(p) == candidate)
    }

    /// If `candidate` is one of this group's ids for a period near `now`
    /// (the widest window any role uses), return that period.
    pub fn match_id(&self, candidate: &str, now: u64) -> Option<u64> {
        let lo = now.saturating_sub(MAILBOX_LOOKBACK_DAYS + 1);
        let hi = now + PUSH_HORIZON_DAYS + 1;
        self.match_in(candidate, lo..=hi)
    }
}

/// The relay id of a group for one period: a convenience over [`RelayIds`].
pub fn relay_id(group_key: Option<&GroupKey>, effective_topic: &str, period: u64) -> String {
    RelayIds::new(group_key, effective_topic).id(period)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(pass: &str, topic: &str) -> GroupKey {
        GroupKey::from_passphrase(pass, topic)
    }

    #[test]
    fn stable_within_a_period_and_differs_across_periods() {
        let gk = key("pw", "t");
        let ids = RelayIds::new(Some(&gk), &gk.derive_topic("t"));
        assert_eq!(ids.id(20_000), ids.id(20_000));
        assert_ne!(ids.id(20_000), ids.id(20_001));
        // Independent derivations agree (deterministic across peers).
        let again = RelayIds::new(Some(&key("pw", "t")), &gk.derive_topic("t"));
        assert_eq!(ids.id(20_000), again.id(20_000));
    }

    #[test]
    fn differs_across_groups_and_never_equals_the_topic() {
        let a = key("pw-a", "t");
        let b = key("pw-b", "t");
        let ta = a.derive_topic("t");
        let tb = b.derive_topic("t");
        let ia = RelayIds::new(Some(&a), &ta);
        let ib = RelayIds::new(Some(&b), &tb);
        for p in [0u64, 1, 20_000, 20_001] {
            assert_ne!(ia.id(p), ib.id(p));
            assert_ne!(ia.id(p), ta);
            assert!(!ia.id(p).contains(&ta["wavesync2-".len()..]));
            assert!(ia.id(p).starts_with(RELAY_ID_PREFIX));
            assert_eq!(ia.id(p).len(), RELAY_ID_PREFIX.len() + 64);
        }
    }

    #[test]
    fn open_groups_rotate_too() {
        let ids = RelayIds::new(None, "plain-topic");
        assert_ne!(ids.id(5), ids.id(6));
        assert_ne!(ids.id(5), "plain-topic");
        // A keyed group with a colliding topic string still gets other ids.
        let gk = key("pw", "plain-topic");
        assert_ne!(RelayIds::new(Some(&gk), "plain-topic").id(5), ids.id(5));
    }

    #[test]
    fn adjacent_days_share_a_presence_id() {
        let gk = key("pw", "t");
        let ids = RelayIds::new(Some(&gk), "x");
        let a = ids.presence_ids(100);
        let b = ids.presence_ids(101);
        assert!(
            a.iter().any(|x| b.contains(x)),
            "one-day skew must still meet"
        );
        let c = ids.presence_ids(102);
        assert!(
            !a.iter().any(|x| c.contains(x)),
            "two days apart must not meet"
        );
    }

    #[test]
    fn notify_under_skewed_now_hits_a_registered_push_id() {
        let ids = RelayIds::new(None, "t");
        let registered = ids.push_ids(100);
        // Sender a day behind, on time, a day ahead, and up to the horizon.
        for sender_now in 99..=100 + PUSH_HORIZON_DAYS {
            assert!(registered.contains(&ids.id(sender_now)), "{sender_now}");
        }
        assert!(!registered.contains(&ids.id(98)));
        assert!(!registered.contains(&ids.id(101 + PUSH_HORIZON_DAYS)));
        assert_eq!(registered.len() as u64, PUSH_HORIZON_DAYS + 2);
    }

    #[test]
    fn stale_push_ids_never_overlap_live_ones() {
        let ids = RelayIds::new(None, "t");
        let live = ids.push_ids(100);
        let stale = ids.stale_push_ids(100);
        assert!(!stale.is_empty());
        assert!(stale.iter().all(|s| !live.contains(s)));
        // Yesterday's live window minus today's = exactly now-2, which is stale.
        let yesterday_live = ids.push_ids(99);
        for s in yesterday_live.iter().filter(|s| !live.contains(s)) {
            assert!(stale.contains(s));
        }
    }

    #[test]
    fn drain_window_covers_appends_from_skewed_senders() {
        // A sender a day ahead appends under now+1; a sender that wrote a
        // week ago appended under now-7.
        let w = RelayIds::drain_periods(100);
        assert!(w.contains(&101));
        assert!(w.contains(&93));
        assert!(w.contains(&92));
        assert!(!w.contains(&91));
        assert!(RelayIds::period_is_closed(98, 100));
        assert!(!RelayIds::period_is_closed(99, 100));
    }

    #[test]
    fn match_id_finds_the_period() {
        let ids = RelayIds::new(None, "t");
        assert_eq!(ids.match_id(&ids.id(100), 100), Some(100));
        assert_eq!(ids.match_id(&ids.id(99), 100), Some(99));
        assert_eq!(ids.match_id(&ids.id(103), 100), Some(103));
        assert_eq!(ids.match_id("t", 100), None);
        assert_eq!(ids.match_id(&ids.id(50), 100), None);
        let other = RelayIds::new(None, "u");
        assert_eq!(ids.match_id(&other.id(100), 100), None);
    }

    #[test]
    fn period_is_the_utc_day_plus_offset() {
        assert_eq!(period_at(0, 0), 0);
        assert_eq!(period_at(86_399, 0), 0);
        assert_eq!(period_at(86_400, 0), 1);
        assert_eq!(period_at(86_400 * 20_000 + 5, 3), 20_003);
        assert_eq!(period_at(86_400, -5), 0);
    }

    /// Pinned vector: the derivation is protocol-frozen (peers must agree).
    #[test]
    fn derivation_vector_is_pinned() {
        let ids = RelayIds::new(Some(&GroupKey::from_passphrase("pw", "t")), "ignored");
        assert_eq!(
            ids.id(20_000),
            "wavesync2-r074d5dc25ef3c48a141f6245fccd0a15d1dc4b433390354a7b0c494a3fbbee2d"
        );
    }
}
