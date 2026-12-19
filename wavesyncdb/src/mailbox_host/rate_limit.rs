//! Mailbox request admission: per-peer and per-source-IP token buckets.
//!
//! Verbatim copy of `wavesync_relay/src/rate_limit.rs`, used by the library's
//! mailbox host role. Keep the two in lockstep (the relay crate is built
//! standalone and cannot depend on this crate).
//!
//! Issue #123: the old limiter kept one in-memory bucket per connected
//! PeerId and dropped it when the peer's last connection closed, so a
//! client could disconnect, reconnect (or mint a fresh PeerId — free) and get
//! a full burst back every time. Combined with a count-only budget (120
//! appends/min of up to 4 MiB each) one client could fill the relay's global
//! mailbox quota for every tenant in minutes.
//!
//! What this module does instead:
//!
//! * **State outlives the connection.** Buckets are never dropped on
//!   disconnect. An entry is reclaimed by [`MailboxGate::gc`] only once every
//!   bucket in it has refilled to its burst — at that point it is
//!   indistinguishable from a brand-new bucket, so forgetting it gives
//!   nobody anything. That is the TTL: "time until full", per entry.
//! * **Keyed by PeerId AND source IP.** Every request is charged to the
//!   peer's key and, when the connection comes from a publicly routable
//!   address, to that address's key as well (IPv6 is keyed by its /64, the
//!   unit one host normally gets). The IP key's budget is `ip_multiplier` x
//!   the per-peer one, so a household or small NAT keeps working while fresh
//!   PeerIds from one source share a ceiling. Private, loopback, link-local
//!   and CGNAT-range sources are never IP-keyed: a TLS-terminating reverse
//!   proxy or Docker network in front of the WebSocket listener would
//!   otherwise put every browser peer into one bucket.
//! * **Bytes as well as count.** Appends spend from a count bucket and a
//!   byte bucket; both must have room, and a denied request spends nothing.
//! * **Fetch too (#125).** Fetches spend from their own count bucket under
//!   the same keys — a Fetch can read up to 8 MiB, and it used to be free.
//! * **Bounded.** At most `max_keys` entries. On overflow, refilled entries
//!   are reclaimed first, then the entry with the most headroom (the least
//!   throttled, i.e. the cheapest to forget) is dropped — never a throttled
//!   one, so a key flood cannot launder an exhausted bucket.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::time::Instant;

use libp2p::multiaddr::Protocol;
use libp2p::swarm::ConnectionId;
use libp2p::{Multiaddr, PeerId};

/// A token-bucket budget: refills at `per_min` tokens per minute up to
/// `burst` tokens.
/// Default bound on tracked rate-limit keys (peers + IPs). Each entry is a
/// few dozen bytes; 64k of them is a couple of MiB.
pub const MAX_TRACKED_KEYS: usize = 65_536;

#[derive(Debug, Clone, Copy)]
pub struct RateBudget {
    pub per_min: f64,
    pub burst: f64,
}

impl RateBudget {
    /// Burst equal to one minute's worth.
    pub fn per_min(per_min: f64) -> Self {
        Self {
            per_min,
            burst: per_min,
        }
    }

    fn scaled(self, k: f64) -> Self {
        Self {
            per_min: self.per_min * k,
            burst: self.burst * k,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GateConfig {
    /// Append count budget per peer.
    pub appends: RateBudget,
    /// Append byte budget (decoded nonce + ciphertext) per peer.
    pub append_bytes: RateBudget,
    /// Fetch count budget per peer.
    pub fetches: RateBudget,
    /// A public source IP's budget is this multiple of the per-peer one.
    /// 0 disables IP keying.
    pub ip_multiplier: u32,
    /// Upper bound on tracked keys (peers + IPs).
    pub max_keys: usize,
}

#[derive(Debug, Clone, Copy)]
struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(budget: RateBudget, now: Instant) -> Self {
        Self {
            tokens: budget.burst,
            last_refill: now,
        }
    }

    fn refill(&mut self, budget: RateBudget, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = self.last_refill.max(now);
        self.tokens = (self.tokens + elapsed * budget.per_min / 60.0).min(budget.burst);
    }

    fn is_full(&self, budget: RateBudget) -> bool {
        self.tokens >= budget.burst
    }

    /// Headroom as a fraction of the burst (1.0 = full).
    fn fill(&self, budget: RateBudget) -> f64 {
        if budget.burst <= 0.0 {
            1.0
        } else {
            self.tokens / budget.burst
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RateKey {
    Peer(PeerId),
    Ip(IpAddr),
}

/// All buckets for one key. Created full.
#[derive(Debug, Clone, Copy)]
struct KeyState {
    appends: TokenBucket,
    append_bytes: TokenBucket,
    fetches: TokenBucket,
}

/// The budgets that apply to one key (the IP ones are scaled).
#[derive(Debug, Clone, Copy)]
struct Budgets {
    appends: RateBudget,
    append_bytes: RateBudget,
    fetches: RateBudget,
}

impl KeyState {
    fn new(b: Budgets, now: Instant) -> Self {
        Self {
            appends: TokenBucket::new(b.appends, now),
            append_bytes: TokenBucket::new(b.append_bytes, now),
            fetches: TokenBucket::new(b.fetches, now),
        }
    }

    fn refill(&mut self, b: Budgets, now: Instant) {
        self.appends.refill(b.appends, now);
        self.append_bytes.refill(b.append_bytes, now);
        self.fetches.refill(b.fetches, now);
    }

    fn is_full(&self, b: Budgets) -> bool {
        self.appends.is_full(b.appends)
            && self.append_bytes.is_full(b.append_bytes)
            && self.fetches.is_full(b.fetches)
    }

    fn fill(&self, b: Budgets) -> f64 {
        self.appends
            .fill(b.appends)
            .min(self.append_bytes.fill(b.append_bytes))
            .min(self.fetches.fill(b.fetches))
    }
}

fn budgets_for(cfg: &GateConfig, key: &RateKey) -> Budgets {
    let k = match key {
        RateKey::Peer(_) => 1.0,
        RateKey::Ip(_) => cfg.ip_multiplier as f64,
    };
    Budgets {
        appends: cfg.appends.scaled(k),
        append_bytes: cfg.append_bytes.scaled(k),
        fetches: cfg.fetches.scaled(k),
    }
}

pub struct MailboxGate {
    cfg: GateConfig,
    keys: HashMap<RateKey, KeyState>,
    /// Public source IP (normalised) of each live connection.
    conn_ips: HashMap<ConnectionId, IpAddr>,
}

impl MailboxGate {
    pub fn new(cfg: GateConfig) -> Self {
        Self {
            cfg,
            keys: HashMap::new(),
            conn_ips: HashMap::new(),
        }
    }

    fn budgets(&self, key: &RateKey) -> Budgets {
        budgets_for(&self.cfg, key)
    }

    pub fn on_connection_established(
        &mut self,
        conn: ConnectionId,
        _peer: PeerId,
        remote: &Multiaddr,
    ) {
        if self.cfg.ip_multiplier == 0 {
            return;
        }
        if let Some(ip) = source_ip_key(remote) {
            self.conn_ips.insert(conn, ip);
        }
    }

    /// Forget the connection's address. Rate state is deliberately kept:
    /// dropping it here is exactly the #123 reconnect-refill hole.
    pub fn on_connection_closed(&mut self, conn: ConnectionId, _peer: PeerId, _remaining: u32) {
        self.conn_ips.remove(&conn);
    }

    fn keys_for(&self, peer: PeerId, conn: ConnectionId) -> ([RateKey; 2], usize) {
        match self.conn_ips.get(&conn) {
            Some(ip) => ([RateKey::Peer(peer), RateKey::Ip(*ip)], 2),
            None => ([RateKey::Peer(peer), RateKey::Peer(peer)], 1),
        }
    }

    /// Make sure every key has an entry (refilled to `now`), respecting the
    /// size bound.
    fn prepare(&mut self, keys: &[RateKey], now: Instant) {
        for key in keys {
            let b = self.budgets(key);
            if let Some(state) = self.keys.get_mut(key) {
                state.refill(b, now);
                continue;
            }
            if self.keys.len() >= self.cfg.max_keys {
                self.make_room(now, keys);
            }
            self.keys.insert(*key, KeyState::new(b, now));
        }
    }

    /// Admit one append of `bytes` (decoded nonce + ciphertext) from `peer`
    /// over `conn`. All-or-nothing across every key and bucket.
    pub fn admit_append(
        &mut self,
        peer: PeerId,
        conn: ConnectionId,
        bytes: u64,
        now: Instant,
    ) -> bool {
        let (keys, n) = self.keys_for(peer, conn);
        let keys = &keys[..n];
        self.prepare(keys, now);
        let bytes = bytes as f64;
        let ok = keys.iter().all(|k| {
            let s = &self.keys[k];
            s.appends.tokens >= 1.0 && s.append_bytes.tokens >= bytes
        });
        if ok {
            for k in keys {
                let s = self.keys.get_mut(k).expect("prepared above");
                s.appends.tokens -= 1.0;
                s.append_bytes.tokens -= bytes;
            }
        }
        ok
    }

    /// Admit one Fetch from `peer` over `conn`.
    /// Same keys and all-or-nothing rule as appends, own budget (#125).
    pub fn admit_fetch(&mut self, peer: PeerId, conn: ConnectionId, now: Instant) -> bool {
        let (keys, n) = self.keys_for(peer, conn);
        let keys = &keys[..n];
        self.prepare(keys, now);
        let ok = keys.iter().all(|k| self.keys[k].fetches.tokens >= 1.0);
        if ok {
            for k in keys {
                self.keys.get_mut(k).expect("prepared above").fetches.tokens -= 1.0;
            }
        }
        ok
    }

    /// Reclaim every entry whose buckets have all refilled to their burst.
    /// Run on the periodic maintenance tick (and on overflow).
    pub fn gc(&mut self, now: Instant) {
        let cfg = &self.cfg;
        self.keys.retain(|key, state| {
            let b = budgets_for(cfg, key);
            state.refill(b, now);
            !state.is_full(b)
        });
    }

    /// Free one slot: GC first; if every entry is still throttled, drop the
    /// one with the most headroom (never one of `protect`, the keys of the
    /// request being admitted).
    fn make_room(&mut self, now: Instant, protect: &[RateKey]) {
        self.gc(now);
        if self.keys.len() < self.cfg.max_keys {
            return;
        }
        let victim = self
            .keys
            .iter()
            .filter(|(k, _)| !protect.contains(k))
            .map(|(k, s)| (*k, s.fill(self.budgets(k))))
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .map(|(k, _)| k);
        if let Some(victim) = victim {
            self.keys.remove(&victim);
        }
    }

    #[cfg(test)]
    pub fn tracked_keys(&self) -> usize {
        self.keys.len()
    }
}

/// The rate-limit key for a connection's remote address: the source IP if
/// it is publicly routable (IPv6 truncated to its /64), else `None`.
/// Relayed (`/p2p-circuit`) addresses carry the relay's address, not the
/// client's, and are never keyed.
fn source_ip_key(remote: &Multiaddr) -> Option<IpAddr> {
    if remote.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
        return None;
    }
    let ip = match remote.iter().next()? {
        Protocol::Ip4(v4) => IpAddr::V4(v4),
        Protocol::Ip6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        _ => return None,
    };
    if !public_ip(ip) {
        return None;
    }
    Some(match ip {
        IpAddr::V6(v6) => {
            let s = v6.segments();
            IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
        }
        v4 => v4,
    })
}

/// `true` if `ip` is a publicly routable source address worth keying a
/// shared budget on.
fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            let cgnat = o[0] == 100 && (o[1] & 0xc0) == 64; // 100.64.0.0/10
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || cgnat)
        }
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            let unique_local = (first & 0xfe00) == 0xfc00; // fc00::/7
            let link_local = (first & 0xffc0) == 0xfe80; // fe80::/10
            !(v6.is_loopback() || v6.is_unspecified() || unique_local || link_local)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const MIB: f64 = 1024.0 * 1024.0;

    fn cfg() -> GateConfig {
        GateConfig {
            appends: RateBudget::per_min(10.0),
            append_bytes: RateBudget {
                per_min: 8.0 * MIB,
                burst: 8.0 * MIB,
            },
            fetches: RateBudget::per_min(5.0),
            ip_multiplier: 2,
            max_keys: 1000,
        }
    }

    fn addr(s: &str) -> libp2p::Multiaddr {
        s.parse().unwrap()
    }

    const PUBLIC: &str = "/ip4/203.0.113.7/tcp/4001";

    fn connect(gate: &mut MailboxGate, peer: PeerId, ip_addr: &str) -> ConnectionId {
        let conn = ConnectionId::new_unchecked(rand::random::<u32>() as usize);
        gate.on_connection_established(conn, peer, &addr(ip_addr));
        conn
    }

    /// #123: the append budget must survive a disconnect — reconnecting used
    /// to drop the bucket and hand the peer a fresh burst.
    #[test]
    fn reconnect_does_not_refill_append_bucket() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let peer = PeerId::random();
        let conn = connect(&mut gate, peer, PUBLIC);
        for _ in 0..10 {
            assert!(gate.admit_append(peer, conn, 100, now));
        }
        assert!(!gate.admit_append(peer, conn, 100, now));

        gate.on_connection_closed(conn, peer, 0);
        let conn = connect(&mut gate, peer, PUBLIC);
        assert!(
            !gate.admit_append(peer, conn, 100, now),
            "reconnect refilled the append bucket"
        );
    }

    /// #123: fresh PeerIds from one public IP share that IP's budget
    /// (`ip_multiplier` x the per-peer budget).
    #[test]
    fn fresh_peer_ids_from_one_ip_share_a_budget() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let mut admitted = 0;
        for _ in 0..10 {
            let peer = PeerId::random();
            let conn = connect(&mut gate, peer, PUBLIC);
            for _ in 0..10 {
                if gate.admit_append(peer, conn, 100, now) {
                    admitted += 1;
                }
            }
        }
        assert_eq!(admitted, 20, "IP budget = 2 x 10 appends");
    }

    /// Private / loopback sources (a TLS-terminating reverse proxy in front
    /// of the WebSocket listener, a Docker network) are never keyed — that
    /// would lump every browser peer into one budget.
    #[test]
    fn private_sources_are_not_ip_keyed() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        for src in [
            "/ip4/127.0.0.1/tcp/1",
            "/ip4/172.18.0.5/tcp/1",
            "/ip6/fd00::1/tcp/1",
        ] {
            for _ in 0..5 {
                let peer = PeerId::random();
                let conn = connect(&mut gate, peer, src);
                for _ in 0..10 {
                    assert!(gate.admit_append(peer, conn, 100, now), "{src}");
                }
            }
        }
    }

    /// #123: appends are also bounded by bytes, not only by count.
    #[test]
    fn byte_budget_is_enforced() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let peer = PeerId::random();
        let conn = connect(&mut gate, peer, PUBLIC);
        let four_mib = 4 * 1024 * 1024;
        assert!(gate.admit_append(peer, conn, four_mib, now));
        assert!(gate.admit_append(peer, conn, four_mib, now));
        assert!(
            !gate.admit_append(peer, conn, four_mib, now),
            "8 MiB/min byte budget exceeded"
        );
        // Small appends still fit in the count budget once bytes refill.
        let later = now + Duration::from_secs(60);
        assert!(gate.admit_append(peer, conn, four_mib, later));
    }

    /// A denied append must not consume from the other budgets (all or
    /// nothing): a byte-denied append leaves the count budget intact.
    #[test]
    fn denied_append_consumes_nothing() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let peer = PeerId::random();
        let conn = connect(&mut gate, peer, PUBLIC);
        for _ in 0..20 {
            assert!(!gate.admit_append(peer, conn, 9 * 1024 * 1024, now));
        }
        for _ in 0..10 {
            assert!(gate.admit_append(peer, conn, 1, now));
        }
    }

    /// Idle, fully refilled buckets are reclaimed by GC (their state is
    /// indistinguishable from a fresh bucket), throttled ones are kept.
    #[test]
    fn gc_reclaims_only_refilled_state() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let idle = PeerId::random();
        let busy = PeerId::random();
        let c1 = connect(&mut gate, idle, "/ip4/127.0.0.1/tcp/1");
        let c2 = connect(&mut gate, busy, "/ip4/127.0.0.1/tcp/2");
        assert!(gate.admit_append(idle, c1, 1, now));
        for _ in 0..10 {
            gate.admit_append(busy, c2, 1, now);
        }
        // 10s later (10 appends/min = one token per 6s): `idle` refilled its
        // one token, `busy` has only ~1.7 of its 10 back.
        let later = now + Duration::from_secs(10);
        gate.gc(later);
        assert_eq!(gate.tracked_keys(), 1);
        let admitted = (0..10)
            .filter(|_| gate.admit_append(busy, c2, 1, later))
            .count();
        assert_eq!(admitted, 1, "GC must not reset a throttled bucket");
    }

    /// The key map is bounded even under a flood of fresh PeerIds.
    #[test]
    fn key_map_is_bounded() {
        let mut gate = MailboxGate::new(GateConfig {
            max_keys: 50,
            ..cfg()
        });
        let now = Instant::now();
        for _ in 0..500 {
            let peer = PeerId::random();
            let conn = connect(&mut gate, peer, "/ip4/127.0.0.1/tcp/1");
            gate.admit_append(peer, conn, 1, now);
        }
        assert!(gate.tracked_keys() <= 50, "{}", gate.tracked_keys());
    }

    /// #125: Fetch is rate limited per peer (and per source IP), and that
    /// state also survives a reconnect.
    #[test]
    fn fetch_is_rate_limited_across_reconnects() {
        let mut gate = MailboxGate::new(cfg());
        let now = Instant::now();
        let peer = PeerId::random();
        let conn = connect(&mut gate, peer, PUBLIC);
        for _ in 0..5 {
            assert!(gate.admit_fetch(peer, conn, now));
        }
        assert!(!gate.admit_fetch(peer, conn, now));
        gate.on_connection_closed(conn, peer, 0);
        let conn = connect(&mut gate, peer, PUBLIC);
        assert!(!gate.admit_fetch(peer, conn, now));
        // Fetch and append budgets are independent.
        assert!(gate.admit_append(peer, conn, 1, now));
        // A fresh PeerId from the same IP draws on the IP's (2x) budget.
        let other = PeerId::random();
        let conn = connect(&mut gate, other, PUBLIC);
        let admitted = (0..10)
            .filter(|_| gate.admit_fetch(other, conn, now))
            .count();
        assert_eq!(admitted, 5, "IP budget 10, 5 already spent");
    }
}
