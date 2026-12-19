//! Successful-peer-address cache for fast cold-start dialing.
//!
//! Persists `(peer_id, multiaddr)` pairs the engine has talked to before
//! into `_wavesync_peer_addrs`, so the next process start can dial them
//! directly instead of waiting on the full mDNS / rendezvous /
//! relay-PeerList discovery cycle. Closes [issue #29].
//!
//! ## Why this exists
//!
//! Cold-start sync today: launch → dial relay → `AnnouncePresence` →
//! `PeerList` round-trip → dial each → first sync. On cellular this is
//! 5–30s. The peers we sync with are almost always the same ones we
//! synced with last time, so caching their addresses lets us start the
//! dial *in parallel with* discovery and finish typically <1s after
//! launch when the cache is fresh.
//!
//! Universal pattern in production P2P: Bitcoin `peers.dat`, Syncthing
//! `addressbook`, Tailscale `state.json`, Tor cached consensus. The
//! Syncthing team's published experience is that this single change is
//! worth more than every other discovery improvement combined for
//! day-2 user-perceived latency.
//!
//! ## What we cache (and what we don't)
//!
//! * **One row per `(peer_id, multiaddr)` pair, tagged by provenance**
//!   ([`AddrKind`]): an address we dialed successfully, a listen address
//!   the peer reported over identify (recorded only after the peer proved
//!   group membership), the source of an inbound connection, or a circuit
//!   through a named relay. Rows from before kinds existed read as
//!   `legacy`. At most [`MAX_ADDRS_PER_PEER`] per peer, best first
//!   ([`load_ranked`]): direct global, then LAN, then loopback, then
//!   circuits, which are dialed only through a relay we are connected to.
//!   The engine fires a peer's direct rows in parallel at startup and lets
//!   libp2p race them. Only *dialable* multiaddrs are stored — a bare
//!   `/p2p/<id>` remote address (as surfaced by some upgraded connections)
//!   is rejected at [`record_success`].
//! * **Stable listen ports.** A cached listen address is only useful if
//!   the peer still listens on that port after a restart, so the engine
//!   saves its bound ports ([`save_listen_port`]) and re-binds them next
//!   start. Together these let two peers that met before reconnect with
//!   no relay and no LAN discovery.
//! * **Last-success / last-attempt timestamps + consecutive-failure
//!   counter.** Enough to drive a recency filter and a future per-peer
//!   circuit breaker (#34) without retaining a full history.
//!   `fail_count` grows **per address**, and the engine only records a
//!   failure when the peer is simultaneously connected via another path
//!   — the one signal that distinguishes "this address is stale" from
//!   "the peer is asleep". A sleeping phone fails on ALL its addresses;
//!   counting that would erase its whole cache within ~10 push wakes
//!   (the normal mobile rhythm). Rows that never accumulate failures
//!   leave via the 7-day age GC instead.
//! * **No reputation / scoring beyond age and failure count.** Bitcoin's
//!   AddrMan tries / new buckets are overkill for our scale (typically
//!   under 20 peers per topic). If we ever get there, the schema is
//!   forward-compatible.
//! * **No infrastructure peers.** The engine's `infrastructure_peers`
//!   set (relay, rendezvous) writes go through different paths and the
//!   relay multiaddr is already in `EngineConfig::relay_server`.
//! * **No cross-process coordination.** Each engine instance owns its
//!   own SQLite; no shared cache between processes.
//!
//! [issue #29]: https://github.com/pvg13/WaveSyncDB/issues/29

use sea_orm::{ConnectionTrait, DbErr, ExecResult, FromQueryResult, Statement};

/// Create the `_wavesync_peer_addrs` table if it does not already exist.
///
/// Called once at engine startup, alongside `_wavesync_meta` and
/// `_wavesync_peer_versions`.
pub async fn create_peer_addrs_table(db: &impl ConnectionTrait) -> Result<ExecResult, DbErr> {
    db.execute_unprepared(
        "CREATE TABLE IF NOT EXISTS _wavesync_peer_addrs (
            peer_id     TEXT NOT NULL,
            multiaddr   TEXT NOT NULL,
            last_ok_at  INTEGER NOT NULL,
            last_try_at INTEGER NOT NULL,
            fail_count  INTEGER NOT NULL,
            kind        TEXT NOT NULL DEFAULT 'legacy',
            PRIMARY KEY (peer_id, multiaddr)
        )",
    )
    .await?;
    ensure_kind_column(db).await?;
    db.execute_unprepared(
        "CREATE INDEX IF NOT EXISTS _wavesync_peer_addrs_ok \
            ON _wavesync_peer_addrs(last_ok_at DESC)",
    )
    .await
}

/// A multiaddr worth caching: it must parse and contain at least one
/// non-`/p2p/` component (a transport we can dial later). Hole-punched /
/// upgraded connections can surface bare `/p2p/<id>` remote addresses;
/// caching those wastes a cold-start pre-dial on a guaranteed
/// "Unsupported resolved address" failure — and pre-dial failures are
/// exactly what start the dial backoff that suppresses introduction
/// dials (PROBLEMS N14).
pub fn is_dialable_multiaddr(addr: &str) -> bool {
    let Ok(ma) = addr.parse::<libp2p::Multiaddr>() else {
        return false;
    };
    ma.iter()
        .any(|p| !matches!(p, libp2p::multiaddr::Protocol::P2p(_)))
}

/// Record a successful connection / message exchange for `(peer_id, multiaddr)`.
///
/// Sets both `last_ok_at` and `last_try_at` to now, and resets the
/// consecutive-failure counter to 0. Insert if the row doesn't exist
/// (a peer/address pair we haven't seen before). Silently skips
/// addresses that could never be re-dialed (see
/// [`is_dialable_multiaddr`]).
pub async fn record_success(
    db: &impl ConnectionTrait,
    peer_id: &str,
    multiaddr: &str,
) -> Result<(), DbErr> {
    if !is_dialable_multiaddr(multiaddr) {
        tracing::debug!("peer_addrs: skipping non-dialable multiaddr {multiaddr}");
        return Ok(());
    }
    let now = now_secs();
    db.execute_raw(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "INSERT INTO _wavesync_peer_addrs (peer_id, multiaddr, last_ok_at, last_try_at, fail_count)
         VALUES ($1, $2, $3, $3, 0)
         ON CONFLICT(peer_id, multiaddr) DO UPDATE SET
            last_ok_at  = excluded.last_ok_at,
            last_try_at = excluded.last_try_at,
            fail_count  = 0",
        [peer_id.into(), multiaddr.into(), (now as i64).into()],
    ))
    .await?;
    Ok(())
}

/// Record a failed dial attempt for `(peer_id, multiaddr)`.
///
/// Updates `last_try_at` to now and increments `fail_count`. Does not
/// touch `last_ok_at` — the recency filter still treats a peer as
/// usable if it was seen recently and is now temporarily unreachable.
/// A no-op if the row doesn't exist (we only learn an address by
/// dialing it once; if the first dial fails, there's nothing to record).
pub async fn record_failure(
    db: &impl ConnectionTrait,
    peer_id: &str,
    multiaddr: &str,
) -> Result<ExecResult, DbErr> {
    let now = now_secs();
    db.execute_raw(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "UPDATE _wavesync_peer_addrs
            SET last_try_at = $3, fail_count = fail_count + 1
            WHERE peer_id = $1 AND multiaddr = $2",
        [peer_id.into(), multiaddr.into(), (now as i64).into()],
    ))
    .await
}

/// Load addresses we've successfully connected to within the last
/// `max_age_secs` seconds and have fewer than `max_fail_count`
/// consecutive failures.
///
/// Returned rows are sorted by `last_ok_at DESC` so the freshest entries
/// dial first. The caller fans them out via `swarm.dial(...)` and lets
/// libp2p race them; failures are recorded via [`record_failure`].
pub async fn load_recent(
    db: &impl ConnectionTrait,
    max_age_secs: u64,
    max_fail_count: u32,
) -> Result<Vec<CachedAddr>, DbErr> {
    let cutoff = now_secs().saturating_sub(max_age_secs);
    CachedAddr::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT peer_id, multiaddr, last_ok_at, last_try_at, fail_count
            FROM _wavesync_peer_addrs
            WHERE last_ok_at >= $1 AND fail_count < $2
            ORDER BY last_ok_at DESC",
        [(cutoff as i64).into(), (max_fail_count as i64).into()],
    ))
    .all(db)
    .await
}

/// Drop rows that have aged out (`last_ok_at` older than `max_age_secs`)
/// or have hit the failure cap. Called opportunistically at engine
/// startup to keep the table from growing without bound.
pub async fn gc(
    db: &impl ConnectionTrait,
    max_age_secs: u64,
    max_fail_count: u32,
) -> Result<ExecResult, DbErr> {
    let cutoff = now_secs().saturating_sub(max_age_secs);
    db.execute_raw(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "DELETE FROM _wavesync_peer_addrs
            WHERE last_ok_at < $1 OR fail_count >= $2",
        [(cutoff as i64).into(), (max_fail_count as i64).into()],
    ))
    .await
}

/// One row of the cache, surfaced to the engine for fan-out dialing.
#[derive(Debug, Clone, FromQueryResult)]
pub struct CachedAddr {
    pub peer_id: String,
    pub multiaddr: String,
    pub last_ok_at: i64,
    pub last_try_at: i64,
    pub fail_count: i64,
}

// ---------------------------------------------------------------------------
// Dialable-address cache (M2 "relay optional", Phase 1 item 1)
// ---------------------------------------------------------------------------
//
// The rows above were originally only the *remote endpoint* of each
// established connection. That is frequently not dialable later: a circuit
// through a relay that may be gone, or an inbound NAT mapping / ephemeral
// source port. Two peers that synced yesterday then could not find each other
// today without the relay. The cache now also learns each peer's
// identify-reported listen addresses and tags every row with where it came
// from ([`AddrKind`]), so the pre-dial and the reconnect sweep can try the
// addresses most likely to work first and only use a circuit through a relay
// we are actually connected to.

/// Maximum cached addresses kept per peer. Pruned on every insert, best first
/// (see [`load_ranked`] for the order), so a peer advertising many interfaces
/// (docker bridges, several IPv6 addresses) cannot grow the table or the
/// startup dial fan-out without bound.
pub const MAX_ADDRS_PER_PEER: usize = 8;

/// Where a cached address came from. Stored in the `kind` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AddrKind {
    /// We dialed this address and the connection succeeded: proven dialable.
    Dialed,
    /// The peer reported it as one of its listen addresses (identify).
    Listen,
    /// The address an inbound connection from the peer arrived from. With
    /// QUIC port reuse this is usually the peer's listening socket as seen
    /// through its NAT, so it is worth a try, but it is not proven.
    Observed,
    /// A circuit through a relay (`.../p2p/<relay>/p2p-circuit/p2p/<peer>`).
    /// Only dialable while we hold a connection to that relay.
    Circuit,
    /// A row written before kinds existed (the old remote-endpoint cache).
    Legacy,
    /// Handed to us by another group member over peer exchange: a
    /// second-hand claim, ranked below every address learned first-hand.
    Pex,
}

impl AddrKind {
    /// The value stored in the `kind` column.
    pub fn as_str(self) -> &'static str {
        match self {
            AddrKind::Dialed => "dialed",
            AddrKind::Listen => "listen",
            AddrKind::Observed => "observed",
            AddrKind::Circuit => "circuit",
            AddrKind::Legacy => "legacy",
            AddrKind::Pex => "pex",
        }
    }

    /// Parse a stored `kind` value; anything unknown reads as [`AddrKind::Legacy`].
    pub fn parse(s: &str) -> Self {
        match s {
            "dialed" => AddrKind::Dialed,
            "listen" => AddrKind::Listen,
            "observed" => AddrKind::Observed,
            "circuit" => AddrKind::Circuit,
            "pex" => AddrKind::Pex,
            _ => AddrKind::Legacy,
        }
    }

    /// Tie-break within one scope: proven before claimed before guessed.
    fn weight(self) -> u16 {
        match self {
            AddrKind::Dialed => 0,
            AddrKind::Listen => 1,
            AddrKind::Legacy => 2,
            AddrKind::Observed => 3,
            AddrKind::Pex => 4,
            AddrKind::Circuit => 0,
        }
    }
}

/// Network scope of an address, for ranking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AddrScope {
    /// Public IPv4, global IPv6, or a DNS name.
    Global,
    /// RFC 1918 / CGNAT IPv4, IPv6 unique-local.
    Lan,
    /// Loopback: only useful when the peer runs on this same host.
    Loopback,
}

/// Scope of `addr`'s first IP / DNS component, or `None` if it can never be a
/// useful dial target: unspecified, multicast, broadcast, link-local (an IPv6
/// link-local address without its zone is undialable), documentation ranges,
/// or no IP / DNS component at all.
pub fn addr_scope(addr: &libp2p::Multiaddr) -> Option<AddrScope> {
    use libp2p::multiaddr::Protocol;
    match addr.iter().next()? {
        Protocol::Ip4(ip) => {
            if ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_broadcast()
                || ip.is_link_local()
                || ip.is_documentation()
            {
                return None;
            }
            if ip.is_loopback() {
                return Some(AddrScope::Loopback);
            }
            let o = ip.octets();
            let cgnat = o[0] == 100 && (o[1] & 0xc0) == 64;
            if ip.is_private() || cgnat {
                return Some(AddrScope::Lan);
            }
            Some(AddrScope::Global)
        }
        Protocol::Ip6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return addr_scope(&libp2p::Multiaddr::empty().with(Protocol::Ip4(v4)));
            }
            let seg = ip.segments();
            if ip.is_unspecified() || ip.is_multicast() || (seg[0] & 0xffc0) == 0xfe80 {
                return None;
            }
            // 2001:db8::/32 documentation range.
            if seg[0] == 0x2001 && seg[1] == 0x0db8 {
                return None;
            }
            if ip.is_loopback() {
                return Some(AddrScope::Loopback);
            }
            if (seg[0] & 0xfe00) == 0xfc00 {
                return Some(AddrScope::Lan);
            }
            Some(AddrScope::Global)
        }
        Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_) | Protocol::Dnsaddr(_) => {
            Some(AddrScope::Global)
        }
        _ => None,
    }
}

/// Whether `addr` goes through a circuit relay.
pub fn is_circuit_addr(addr: &libp2p::Multiaddr) -> bool {
    addr.iter()
        .any(|p| matches!(p, libp2p::multiaddr::Protocol::P2pCircuit))
}

/// The relay a circuit address goes through: the `/p2p/<id>` immediately
/// before `/p2p-circuit`. `None` for a direct address or a malformed circuit.
pub fn circuit_relay_peer(addr: &libp2p::Multiaddr) -> Option<libp2p::PeerId> {
    use libp2p::multiaddr::Protocol;
    let mut last_p2p = None;
    for p in addr.iter() {
        match p {
            Protocol::P2p(pid) => last_p2p = Some(pid),
            Protocol::P2pCircuit => return last_p2p,
            _ => {}
        }
    }
    None
}

/// Whether `addr` is worth caching as a future dial target. Circuit addresses
/// qualify when they name their relay and the relay leg itself has a usable
/// scope. Loopback is kept only when `allow_loopback` (the peer was reached
/// over loopback, i.e. it runs on this host); on another host it would dial
/// ourselves or a stranger.
pub fn is_cacheable_addr(addr: &libp2p::Multiaddr, allow_loopback: bool) -> bool {
    if !is_dialable_multiaddr(&addr.to_string()) {
        return false;
    }
    if is_circuit_addr(addr) && circuit_relay_peer(addr).is_none() {
        return false;
    }
    match addr_scope(addr) {
        None => false,
        Some(AddrScope::Loopback) => allow_loopback,
        Some(_) => true,
    }
}

/// Dial priority of a cached address; lower is better. Direct addresses rank
/// by scope (global, then LAN, then loopback) and within a scope by kind
/// (dialed, listen, legacy, observed). Every circuit ranks after every direct
/// address: it costs relay bandwidth and only works while the relay is up.
pub fn addr_rank(addr: &libp2p::Multiaddr, kind: AddrKind) -> u16 {
    if kind == AddrKind::Circuit || is_circuit_addr(addr) {
        return 100;
    }
    let scope = match addr_scope(addr) {
        Some(AddrScope::Global) => 0,
        Some(AddrScope::Lan) => 10,
        Some(AddrScope::Loopback) => 20,
        None => 90,
    };
    scope + kind.weight()
}

/// Add the `kind` column to a table created before it existed. Idempotent;
/// old rows read as `legacy`. An older binary keeps working against the
/// migrated table: its INSERTs name their columns and get the default.
async fn ensure_kind_column(db: &impl ConnectionTrait) -> Result<(), DbErr> {
    #[derive(FromQueryResult)]
    struct Col {
        name: String,
    }
    let cols = Col::find_by_statement(Statement::from_string(
        sea_orm::DatabaseBackend::Sqlite,
        "PRAGMA table_info(_wavesync_peer_addrs)",
    ))
    .all(db)
    .await?;
    if cols.iter().any(|c| c.name == "kind") {
        return Ok(());
    }
    match db
        .execute_unprepared(
            "ALTER TABLE _wavesync_peer_addrs ADD COLUMN kind TEXT NOT NULL DEFAULT 'legacy'",
        )
        .await
    {
        Ok(_) => Ok(()),
        // Another connection migrated it between our check and our ALTER.
        Err(e) if e.to_string().contains("duplicate column") => Ok(()),
        Err(e) => Err(e),
    }
}

/// Record addresses learned for `peer_id`, then prune the peer to
/// [`MAX_ADDRS_PER_PEER`].
///
/// `proven` means a connection over these addresses just succeeded (resets
/// `fail_count`). Claimed addresses (identify listen addresses, observed
/// inbound sources) only refresh `last_ok_at`: a peer that keeps advertising
/// an address we cannot reach must not reset that address's failure count
/// on every reconnect, or it would never be evicted.
///
/// Callers filter with [`is_cacheable_addr`]; this function additionally
/// skips anything [`is_dialable_multiaddr`] rejects. A circuit address
/// without a trailing `/p2p/<peer>` gets one appended, since a circuit dial
/// needs its destination. When the same address is learned under two kinds,
/// the stronger one (dialed > listen/circuit > observed > legacy) is kept.
pub async fn record_learned(
    db: &impl ConnectionTrait,
    peer_id: &str,
    addrs: &[(libp2p::Multiaddr, AddrKind)],
    proven: bool,
) -> Result<(), DbErr> {
    if addrs.is_empty() {
        return Ok(());
    }
    let now = now_secs() as i64;
    let peer = peer_id.parse::<libp2p::PeerId>().ok();
    for (addr, kind) in addrs {
        let mut addr = addr.clone();
        if *kind == AddrKind::Circuit
            && let Some(peer) = peer
            && !matches!(
                addr.iter().last(),
                Some(libp2p::multiaddr::Protocol::P2p(_))
            )
        {
            addr.push(libp2p::multiaddr::Protocol::P2p(peer));
        }
        let addr_str = addr.to_string();
        if !is_dialable_multiaddr(&addr_str) {
            continue;
        }
        db.execute_raw(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Sqlite,
            "INSERT INTO _wavesync_peer_addrs
                (peer_id, multiaddr, last_ok_at, last_try_at, fail_count, kind)
             VALUES ($1, $2, $3, $3, 0, $4)
             ON CONFLICT(peer_id, multiaddr) DO UPDATE SET
                last_ok_at  = excluded.last_ok_at,
                last_try_at = CASE WHEN $5 THEN excluded.last_try_at ELSE last_try_at END,
                fail_count  = CASE WHEN $5 THEN 0 ELSE fail_count END,
                kind = CASE
                    WHEN (CASE excluded.kind WHEN 'dialed' THEN 0 WHEN 'listen' THEN 1
                          WHEN 'circuit' THEN 1 WHEN 'observed' THEN 2 WHEN 'pex' THEN 4
                          ELSE 3 END)
                       < (CASE kind WHEN 'dialed' THEN 0 WHEN 'listen' THEN 1
                          WHEN 'circuit' THEN 1 WHEN 'observed' THEN 2 WHEN 'pex' THEN 4
                          ELSE 3 END)
                    THEN excluded.kind ELSE kind END",
            [
                peer_id.into(),
                addr_str.into(),
                now.into(),
                kind.as_str().into(),
                proven.into(),
            ],
        ))
        .await?;
    }
    prune_peer(db, peer_id, MAX_ADDRS_PER_PEER).await
}

/// One cached address with its provenance and dial rank, as returned by
/// [`load_ranked`].
#[derive(Debug, Clone)]
pub struct RankedAddr {
    pub peer_id: String,
    pub multiaddr: libp2p::Multiaddr,
    pub kind: AddrKind,
    pub last_ok_at: i64,
    pub fail_count: i64,
    /// [`addr_rank`] of this address (lower dials first).
    pub rank: u16,
}

#[derive(Debug, FromQueryResult)]
struct KindRow {
    peer_id: String,
    multiaddr: String,
    last_ok_at: i64,
    fail_count: i64,
    kind: String,
}

fn rank_rows(rows: Vec<KindRow>) -> Vec<RankedAddr> {
    rows.into_iter()
        .filter_map(|r| {
            let multiaddr = r.multiaddr.parse::<libp2p::Multiaddr>().ok()?;
            let kind = AddrKind::parse(&r.kind);
            let rank = addr_rank(&multiaddr, kind);
            Some(RankedAddr {
                peer_id: r.peer_id,
                multiaddr,
                kind,
                last_ok_at: r.last_ok_at,
                fail_count: r.fail_count,
                rank,
            })
        })
        .collect()
}

/// Order of addresses within one peer: addresses that have never failed
/// first, then by rank, then most recently confirmed.
fn per_peer_order(a: &RankedAddr, b: &RankedAddr) -> std::cmp::Ordering {
    (a.fail_count > 0, a.rank, std::cmp::Reverse(a.last_ok_at)).cmp(&(
        b.fail_count > 0,
        b.rank,
        std::cmp::Reverse(b.last_ok_at),
    ))
}

/// Keep only the best `max` addresses of `peer_id` (order of [`load_ranked`]).
pub async fn prune_peer(db: &impl ConnectionTrait, peer_id: &str, max: usize) -> Result<(), DbErr> {
    let rows = KindRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT peer_id, multiaddr, last_ok_at, fail_count, kind
            FROM _wavesync_peer_addrs WHERE peer_id = $1",
        [peer_id.into()],
    ))
    .all(db)
    .await?;
    if rows.len() <= max {
        return Ok(());
    }
    // Unparseable rows can never be dialed: they go first.
    let (parseable, junk): (Vec<KindRow>, Vec<KindRow>) = rows
        .into_iter()
        .partition(|r| r.multiaddr.parse::<libp2p::Multiaddr>().is_ok());
    let mut ranked = rank_rows(parseable);
    ranked.sort_by(per_peer_order);
    let evict = junk.into_iter().map(|r| r.multiaddr).chain(
        ranked
            .into_iter()
            .skip(max)
            .map(|r| r.multiaddr.to_string()),
    );
    for addr in evict {
        db.execute_raw(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Sqlite,
            "DELETE FROM _wavesync_peer_addrs WHERE peer_id = $1 AND multiaddr = $2",
            [peer_id.into(), addr.into()],
        ))
        .await?;
    }
    Ok(())
}

/// Load the cache for dialing: rows confirmed within `max_age_secs` with fewer
/// than `max_fail_count` consecutive failures, at most `per_peer` per peer.
///
/// Peers come most-recently-confirmed first. Within a peer, addresses that
/// have never failed come first, then by [`addr_rank`] (global direct, LAN
/// direct, loopback, circuit), then most recently confirmed. Unparseable rows
/// are skipped.
pub async fn load_ranked(
    db: &impl ConnectionTrait,
    max_age_secs: u64,
    max_fail_count: u32,
    per_peer: usize,
) -> Result<Vec<RankedAddr>, DbErr> {
    let cutoff = now_secs().saturating_sub(max_age_secs);
    let rows = KindRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT peer_id, multiaddr, last_ok_at, fail_count, kind
            FROM _wavesync_peer_addrs
            WHERE last_ok_at >= $1 AND fail_count < $2",
        [(cutoff as i64).into(), (max_fail_count as i64).into()],
    ))
    .all(db)
    .await?;

    let mut by_peer: std::collections::HashMap<String, Vec<RankedAddr>> =
        std::collections::HashMap::new();
    for r in rank_rows(rows) {
        by_peer.entry(r.peer_id.clone()).or_default().push(r);
    }
    let mut peers: Vec<Vec<RankedAddr>> = by_peer
        .into_values()
        .map(|mut v| {
            v.sort_by(per_peer_order);
            v.truncate(per_peer);
            v
        })
        .collect();
    peers.sort_by_key(|v| {
        (
            std::cmp::Reverse(v.iter().map(|r| r.last_ok_at).max().unwrap_or(0)),
            v.first().map(|r| r.peer_id.clone()).unwrap_or_default(),
        )
    });
    Ok(peers.into_iter().flatten().collect())
}

/// `_wavesync_meta` key holding the last bound port of a listener family
/// (`quic4`, `quic6`, `tcp4`, `tcp6`).
fn listen_port_key(family: &str) -> String {
    format!("listen_port_{family}")
}

/// The port the engine last listened on for `family` (`quic4`, `quic6`,
/// `tcp4`, `tcp6`), if one was saved.
///
/// Re-binding the same port on the next start is what makes cached
/// addresses useful: an address learned yesterday names yesterday's port,
/// and a fresh random port every launch would make every cached direct
/// address stale as soon as the peer restarts.
pub async fn load_listen_port(
    db: &impl ConnectionTrait,
    family: &str,
) -> Result<Option<u16>, DbErr> {
    #[derive(FromQueryResult)]
    struct Row {
        value: Vec<u8>,
    }
    let row = Row::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT value FROM _wavesync_meta WHERE key = $1",
        [listen_port_key(family).into()],
    ))
    .one(db)
    .await?;
    Ok(row.and_then(|r| {
        let bytes: [u8; 2] = r.value.as_slice().try_into().ok()?;
        let port = u16::from_le_bytes(bytes);
        (port != 0).then_some(port)
    }))
}

/// Save the port the engine is listening on for `family`. See
/// [`load_listen_port`].
pub async fn save_listen_port(
    db: &impl ConnectionTrait,
    family: &str,
    port: u16,
) -> Result<(), DbErr> {
    db.execute_raw(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "INSERT OR REPLACE INTO _wavesync_meta (key, value) VALUES ($1, $2)",
        [
            listen_port_key(family).into(),
            port.to_le_bytes().to_vec().into(),
        ],
    ))
    .await?;
    Ok(())
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{Database, DatabaseConnection};

    async fn fresh_db() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        create_peer_addrs_table(&db).await.unwrap();
        db
    }

    #[tokio::test]
    async fn record_success_inserts_new_row_with_fail_count_zero() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();

        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].peer_id, "peer-A");
        assert_eq!(rows[0].fail_count, 0);
    }

    #[tokio::test]
    async fn record_failure_increments_fail_count_and_preserves_last_ok_at() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();
        let initial_ok_at = load_recent(&db, 3600, 100).await.unwrap()[0].last_ok_at;

        // Sleep one tick so the timestamp would otherwise change.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        record_failure(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();
        record_failure(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();

        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fail_count, 2);
        assert_eq!(
            rows[0].last_ok_at, initial_ok_at,
            "last_ok_at must NOT move on failure — it's the recency anchor"
        );
        assert!(
            rows[0].last_try_at > initial_ok_at,
            "last_try_at must move forward on failure"
        );
    }

    #[tokio::test]
    async fn record_success_after_failure_resets_fail_count() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();
        record_failure(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();
        record_failure(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();
        record_success(&db, "peer-A", "/ip4/1.2.3.4/udp/4001/quic-v1")
            .await
            .unwrap();

        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows[0].fail_count, 0);
    }

    #[tokio::test]
    async fn load_recent_filters_out_too_many_failures() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        // 5 consecutive failures
        for _ in 0..5 {
            record_failure(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        }

        // With max_fail_count = 5, peer-A is filtered out.
        let rows = load_recent(&db, 3600, 5).await.unwrap();
        assert!(rows.is_empty(), "fail_count >= max should be excluded");

        // With max_fail_count = 100, peer-A is included.
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[tokio::test]
    async fn record_success_skips_transport_less_addr() {
        let db = fresh_db().await;
        // A bare /p2p/<id> multiaddr has no transport component and can
        // never be dialed — caching it wastes a cold-start pre-dial on a
        // guaranteed "Unsupported resolved address" failure.
        record_success(
            &db,
            "12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC",
            "/p2p/12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC",
        )
        .await
        .unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert!(rows.is_empty(), "transport-less addr was cached: {rows:?}");
    }

    #[tokio::test]
    async fn record_success_skips_unparseable_addr() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "not a multiaddr")
            .await
            .unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert!(rows.is_empty(), "unparseable addr was cached: {rows:?}");
    }

    #[tokio::test]
    async fn record_success_keeps_circuit_and_direct_addrs() {
        let db = fresh_db().await;
        record_success(
            &db,
            "12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC",
            "/ip4/10.0.0.2/udp/4001/quic-v1/p2p/12D3KooWJdeCPk9kiQN1L19ESVcUrcEfC1d1pNnpkAyk8spniCiX/p2p-circuit/p2p/12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC",
        )
        .await
        .unwrap();
        record_success(
            &db,
            "12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC",
            "/ip4/10.0.0.3/udp/9999/quic-v1",
        )
        .await
        .unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 2, "both dialable addrs must be cached");
    }

    #[tokio::test]
    async fn record_failure_on_unknown_pair_is_noop() {
        // We learn addresses by succeeding first; record_failure on a row
        // that doesn't exist must not insert one (we'd be polluting the
        // cache with addresses we've never reached).
        let db = fresh_db().await;
        record_failure(&db, "peer-A", "/ip4/9.9.9.9").await.unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn gc_deletes_aged_out_rows() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        // Sleep 1s, then GC with max_age=0. Cutoff = now (T+1), row's
        // last_ok_at = T → row is strictly older than cutoff and gets
        // dropped. (Equality wouldn't drop, by design — see
        // `gc_keeps_fresh_rows`.)
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        gc(&db, 0, 100).await.unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert!(rows.is_empty(), "row past max_age should have been GC'd");
    }

    #[tokio::test]
    async fn gc_keeps_fresh_rows() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        gc(&db, 3600, 100).await.unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 1, "fresh row must survive GC");
    }

    #[tokio::test]
    async fn gc_drops_rows_at_or_above_fail_cap() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        for _ in 0..5 {
            record_failure(&db, "peer-A", "/ip4/1.2.3.4").await.unwrap();
        }
        gc(&db, 3600, 5).await.unwrap();
        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert!(rows.is_empty(), "row past fail cap should have been GC'd");
    }

    #[tokio::test]
    async fn load_recent_orders_by_last_ok_at_desc() {
        let db = fresh_db().await;
        record_success(&db, "peer-A", "/ip4/1.1.1.1").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        record_success(&db, "peer-B", "/ip4/2.2.2.2").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        record_success(&db, "peer-C", "/ip4/3.3.3.3").await.unwrap();

        let rows = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(rows.len(), 3);
        // Most-recent success first.
        assert_eq!(rows[0].peer_id, "peer-C");
        assert_eq!(rows[1].peer_id, "peer-B");
        assert_eq!(rows[2].peer_id, "peer-A");
    }

    fn ma(s: &str) -> libp2p::Multiaddr {
        s.parse().unwrap()
    }

    const RELAY: &str = "12D3KooWJdeCPk9kiQN1L19ESVcUrcEfC1d1pNnpkAyk8spniCiX";
    const PEER: &str = "12D3KooWQoYdYSkm4Ypb7TA9qVW4PFQNAHhN3FiHEaBpt7DxRWfC";

    #[test]
    fn scope_classifies_and_rejects_undialable() {
        use AddrScope::*;
        let cases: &[(&str, Option<AddrScope>)] = &[
            ("/ip4/8.8.8.8/udp/1/quic-v1", Some(Global)),
            ("/ip4/192.168.1.5/udp/1/quic-v1", Some(Lan)),
            ("/ip4/10.1.2.3/udp/1/quic-v1", Some(Lan)),
            ("/ip4/100.64.0.9/udp/1/quic-v1", Some(Lan)), // CGNAT
            ("/ip4/127.0.0.1/udp/1/quic-v1", Some(Loopback)),
            ("/ip4/0.0.0.0/udp/1/quic-v1", None),
            ("/ip4/169.254.1.1/udp/1/quic-v1", None),
            ("/ip4/224.0.0.251/udp/5353", None),
            ("/ip6/2606:4700::1111/udp/1/quic-v1", Some(Global)),
            ("/ip6/fd00::1/udp/1/quic-v1", Some(Lan)),
            ("/ip6/::1/udp/1/quic-v1", Some(Loopback)),
            ("/ip6/fe80::1/udp/1/quic-v1", None),
            ("/ip6/::/udp/1/quic-v1", None),
            ("/ip6/ff02::1/udp/1/quic-v1", None),
            ("/ip6/2001:db8::1/udp/1/quic-v1", None),
            ("/ip6/::ffff:192.168.0.1/udp/1/quic-v1", Some(Lan)),
            ("/dns4/relay.example.com/udp/1/quic-v1", Some(Global)),
        ];
        for (a, want) in cases {
            assert_eq!(addr_scope(&ma(a)), *want, "{a}");
        }
    }

    #[test]
    fn cacheable_gates_loopback_and_malformed_circuits() {
        assert!(!is_cacheable_addr(
            &ma("/ip4/127.0.0.1/udp/1/quic-v1"),
            false
        ));
        assert!(is_cacheable_addr(&ma("/ip4/127.0.0.1/udp/1/quic-v1"), true));
        assert!(!is_cacheable_addr(&ma("/ip6/fe80::1/udp/1/quic-v1"), true));
        assert!(!is_cacheable_addr(&ma(&format!("/p2p/{PEER}")), true));
        // Circuit with no relay id can't be dialed.
        assert!(!is_cacheable_addr(
            &ma("/ip4/8.8.8.8/udp/1/quic-v1/p2p-circuit"),
            true
        ));
        let circuit = ma(&format!(
            "/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit"
        ));
        assert!(is_cacheable_addr(&circuit, false));
        assert_eq!(circuit_relay_peer(&circuit), Some(RELAY.parse().unwrap()));
        assert_eq!(circuit_relay_peer(&ma("/ip4/8.8.8.8/udp/1/quic-v1")), None);
    }

    #[test]
    fn rank_prefers_direct_global_then_lan_then_loopback_then_circuit() {
        let global_v6 = addr_rank(&ma("/ip6/2606:4700::1/udp/1/quic-v1"), AddrKind::Listen);
        let global_v4_observed = addr_rank(&ma("/ip4/8.8.8.8/udp/1/quic-v1"), AddrKind::Observed);
        let lan = addr_rank(&ma("/ip4/192.168.1.5/udp/1/quic-v1"), AddrKind::Dialed);
        let lo = addr_rank(&ma("/ip4/127.0.0.1/udp/1/quic-v1"), AddrKind::Dialed);
        let circuit = addr_rank(
            &ma(&format!(
                "/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit"
            )),
            AddrKind::Circuit,
        );
        assert!(global_v6 < global_v4_observed);
        assert!(global_v4_observed < lan);
        assert!(lan < lo);
        assert!(lo < circuit);
        // A circuit stays a circuit even if mislabelled (legacy rows).
        assert_eq!(
            addr_rank(
                &ma(&format!(
                    "/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit"
                )),
                AddrKind::Legacy
            ),
            circuit
        );
    }

    #[tokio::test]
    async fn kind_column_migrates_legacy_table_idempotently() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        // The pre-M2 schema, with one row written by an old binary.
        db.execute_unprepared(
            "CREATE TABLE _wavesync_peer_addrs (
                peer_id TEXT NOT NULL, multiaddr TEXT NOT NULL,
                last_ok_at INTEGER NOT NULL, last_try_at INTEGER NOT NULL,
                fail_count INTEGER NOT NULL, PRIMARY KEY (peer_id, multiaddr))",
        )
        .await
        .unwrap();
        record_success(&db, PEER, "/ip4/8.8.8.8/udp/1/quic-v1")
            .await
            .unwrap();
        create_peer_addrs_table(&db).await.unwrap();
        create_peer_addrs_table(&db).await.unwrap(); // idempotent
        let rows = load_ranked(&db, 3600, 100, 8).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, AddrKind::Legacy);
        // The old write path (no `kind` in its column list) still works.
        record_success(&db, PEER, "/ip4/8.8.4.4/udp/1/quic-v1")
            .await
            .unwrap();
        assert_eq!(load_recent(&db, 3600, 100).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn record_learned_keeps_strongest_kind_and_only_proven_resets_failures() {
        let db = fresh_db().await;
        let a = ma("/ip4/8.8.8.8/udp/1/quic-v1");
        record_learned(&db, PEER, &[(a.clone(), AddrKind::Dialed)], true)
            .await
            .unwrap();
        record_failure(&db, PEER, &a.to_string()).await.unwrap();
        // Re-advertised via identify: kind stays `dialed`, failure count stays.
        record_learned(&db, PEER, &[(a.clone(), AddrKind::Listen)], false)
            .await
            .unwrap();
        let rows = load_ranked(&db, 3600, 100, 8).await.unwrap();
        assert_eq!(rows[0].kind, AddrKind::Dialed);
        assert_eq!(rows[0].fail_count, 1);
        // A proven connection resets it.
        record_learned(&db, PEER, &[(a.clone(), AddrKind::Dialed)], true)
            .await
            .unwrap();
        assert_eq!(
            load_ranked(&db, 3600, 100, 8).await.unwrap()[0].fail_count,
            0
        );
        // Observed then listen upgrades to listen.
        let b = ma("/ip4/9.9.9.9/udp/2/quic-v1");
        record_learned(&db, PEER, &[(b.clone(), AddrKind::Observed)], false)
            .await
            .unwrap();
        record_learned(&db, PEER, &[(b.clone(), AddrKind::Listen)], false)
            .await
            .unwrap();
        let rows = load_ranked(&db, 3600, 100, 8).await.unwrap();
        let rb = rows.iter().find(|r| r.multiaddr == b).unwrap();
        assert_eq!(rb.kind, AddrKind::Listen);
    }

    #[tokio::test]
    async fn record_learned_appends_destination_to_circuits() {
        let db = fresh_db().await;
        let c = ma(&format!(
            "/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit"
        ));
        record_learned(&db, PEER, &[(c, AddrKind::Circuit)], false)
            .await
            .unwrap();
        let rows = load_ranked(&db, 3600, 100, 8).await.unwrap();
        assert_eq!(
            rows[0].multiaddr.to_string(),
            format!("/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit/p2p/{PEER}")
        );
    }

    #[tokio::test]
    async fn per_peer_bound_evicts_worst_first_and_load_orders_direct_first() {
        let db = fresh_db().await;
        let circuit = ma(&format!(
            "/ip4/8.8.8.8/udp/1/quic-v1/p2p/{RELAY}/p2p-circuit/p2p/{PEER}"
        ));
        let mut learned = vec![(circuit.clone(), AddrKind::Circuit)];
        for i in 0..10u8 {
            learned.push((
                ma(&format!("/ip4/192.168.1.{i}/udp/1/quic-v1")),
                AddrKind::Listen,
            ));
        }
        let global = ma("/ip6/2606:4700::1/udp/1/quic-v1");
        learned.push((global.clone(), AddrKind::Listen));
        record_learned(&db, PEER, &learned, false).await.unwrap();
        // Another peer is unaffected by PEER's bound.
        record_learned(
            &db,
            RELAY,
            &[(ma("/ip4/1.1.1.1/udp/1/quic-v1"), AddrKind::Dialed)],
            true,
        )
        .await
        .unwrap();

        let all = load_recent(&db, 3600, 100).await.unwrap();
        assert_eq!(
            all.iter().filter(|r| r.peer_id == PEER).count(),
            MAX_ADDRS_PER_PEER
        );
        let rows: Vec<_> = load_ranked(&db, 3600, 100, 8)
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.peer_id == PEER)
            .collect();
        assert_eq!(rows[0].multiaddr, global, "global direct dials first");
        // The circuit ranks last, so it was the first to be evicted.
        assert!(rows.iter().all(|r| r.kind != AddrKind::Circuit));
        // load_ranked's own per-peer cap.
        let capped = load_ranked(&db, 3600, 100, 3).await.unwrap();
        assert_eq!(capped.iter().filter(|r| r.peer_id == PEER).count(), 3);
    }

    #[tokio::test]
    async fn failing_address_sorts_after_working_ones() {
        let db = fresh_db().await;
        let global = ma("/ip4/8.8.8.8/udp/1/quic-v1");
        let lan = ma("/ip4/192.168.1.9/udp/1/quic-v1");
        record_learned(
            &db,
            PEER,
            &[
                (global.clone(), AddrKind::Listen),
                (lan.clone(), AddrKind::Listen),
            ],
            false,
        )
        .await
        .unwrap();
        record_failure(&db, PEER, &global.to_string())
            .await
            .unwrap();
        let rows = load_ranked(&db, 3600, 100, 8).await.unwrap();
        assert_eq!(rows[0].multiaddr, lan);
        assert_eq!(rows[1].multiaddr, global);
    }

    #[tokio::test]
    async fn listen_port_roundtrip() {
        let db = fresh_db().await;
        crate::shadow::create_meta_table(&db).await.unwrap();
        assert_eq!(load_listen_port(&db, "quic4").await.unwrap(), None);
        save_listen_port(&db, "quic4", 40123).await.unwrap();
        save_listen_port(&db, "quic6", 40124).await.unwrap();
        assert_eq!(load_listen_port(&db, "quic4").await.unwrap(), Some(40123));
        assert_eq!(load_listen_port(&db, "quic6").await.unwrap(), Some(40124));
        save_listen_port(&db, "quic4", 40200).await.unwrap();
        assert_eq!(load_listen_port(&db, "quic4").await.unwrap(), Some(40200));
    }
}
