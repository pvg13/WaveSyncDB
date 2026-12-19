//! End-to-end test for the cached-peer-addresses cold-start cache (#29).
//!
//! Validates the user-visible promise: after pairing once, restarting a
//! peer's engine pre-dials the cached address before discovery has time
//! to fire. We don't assert exact reconnect timing (CI runners vary too
//! much) — the signal we look for is the [`cached_addr_dials`] counter
//! incrementing at startup, which proves:
//!
//! 1. The cache was populated during the first session
//!    (via `record_success` on `ConnectionEstablished`).
//! 2. The cache survived process / engine restart
//!    (it lives in `_wavesync_peer_addrs` on disk).
//! 3. The new engine actually dialed a cached address at startup
//!    (via `predial_cached_addrs`).
//!
//! Must run single-threaded: mDNS discovery is process-wide and parallel
//! tests cross-discover each other's peers, causing nondeterministic failures.
//!
//! Run with `cargo test -p wavesyncdb --test cached_peer_addrs -- --test-threads=1`.

// Native-only (real engine, SQLite, libp2p). `wasm-pack test` runs `cargo
// build --tests`, which builds every integration test binary in the crate
// regardless of which one is named to run — without this gate, this file's
// native-only imports would fail a wasm32 test build.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;
use uuid::Uuid;

use common::{assert_eventually, make_peer, mem_db};

#[tokio::test]
async fn cached_addresses_used_at_cold_start() {
    common::init_test_tracing();
    let topic = format!("test-cached-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    // Stable backing file for Bob — we'll close and reopen against it.
    let bob_db_url = mem_db("cached_bob");
    let alice_db_url = mem_db("cached_alice");

    // First pairing: bring both up, wait until they discover each
    // other and complete at least one successful peer dial — that's
    // the moment `record_success` writes the cached row.
    {
        let alice = make_peer(&alice_db_url, &topic, 200).await;
        let bob = make_peer(&bob_db_url, &topic, 201).await;

        assert_eventually("alice and bob connect via mDNS", timeout, || async {
            let a = alice.diagnostics();
            let b = bob.diagnostics();
            a.peer_dial_successes >= 1 && b.peer_dial_successes >= 1
        })
        .await;

        // Hold both alive briefly so the spawned record_success
        // tokio task has time to commit before Bob's drop.
        tokio::time::sleep(Duration::from_millis(500)).await;
        // alice and bob drop here — engines abort (via WaveSyncDbInner Drop).
    }

    // Give the OS a moment to release file handles / sockets so the
    // next mDNS / QUIC bind doesn't trip over the previous one.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Cold-start Bob against the same DB. The cached row from the
    // previous session must drive a startup pre-dial.
    let bob2 = make_peer(&bob_db_url, &topic, 201).await;

    assert_eventually(
        "bob's restart pre-dials the cached alice address",
        Duration::from_secs(5),
        || async { bob2.diagnostics().cached_addr_dials >= 1 },
    )
    .await;

    let snap = bob2.diagnostics();
    assert!(
        snap.cached_addr_dials >= 1,
        "expected cached_addr_dials >= 1 after restart with non-empty cache, got {}",
        snap.cached_addr_dials
    );
    // The pre-dial is *also* a peer_dial_attempt — sanity-check that
    // we didn't double-decrement or otherwise drift the metrics.
    assert!(
        snap.peer_dial_attempts >= snap.cached_addr_dials,
        "peer_dial_attempts ({}) must include cached_addr_dials ({})",
        snap.peer_dial_attempts,
        snap.cached_addr_dials
    );
}

/// A peer with mDNS OFF and no relay / rendezvous / bootstrap: its ONLY
/// way to find anyone is the on-disk address cache (cold-start pre-dial
/// plus the reconnect sweep over cached peers).
async fn make_isolated_peer(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = wavesyncdb::WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create isolated peer");
    peer.schema()
        .register(common::task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

async fn task_count(db: &wavesyncdb::WaveSyncDb) -> usize {
    use sea_orm::EntityTrait;
    common::task::Entity::find()
        .all(db)
        .await
        .map(|v| v.len())
        .unwrap_or(0)
}

async fn insert_task(db: &wavesyncdb::WaveSyncDb, id: &str) {
    use sea_orm::{ActiveModelTrait, Set};
    common::task::ActiveModel {
        id: Set(id.to_string()),
        title: Set(format!("task-{id}")),
        completed: Set(false),
    }
    .insert(db)
    .await
    .unwrap();
}

/// Wait until the listen ports `db_url`'s engine saved can be bound again.
/// Only needed because both "restarts" happen inside one test process: a
/// real restart exits the process and frees its sockets at once, but here
/// the old engine's QUIC sockets stay bound until its connections finish
/// closing, and the new engine would fall back to a random port.
async fn wait_saved_ports_free(db_url: &str) {
    use sea_orm::{ConnectionTrait, Statement};
    let raw = sea_orm::Database::connect(db_url).await.unwrap();
    let rows = raw
        .query_all_raw(Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT key, value FROM _wavesync_meta WHERE key LIKE 'listen_port_quic%'",
        ))
        .await
        .unwrap();
    raw.close().await.unwrap();
    let ports: Vec<(String, u16)> = rows
        .into_iter()
        .map(|r| {
            let key: String = r.try_get("", "key").unwrap();
            let v: Vec<u8> = r.try_get("", "value").unwrap();
            (key, u16::from_le_bytes([v[0], v[1]]))
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(40);
    for (key, port) in ports {
        let bind = if key.ends_with('6') {
            format!("[::]:{port}")
        } else {
            format!("0.0.0.0:{port}")
        };
        while std::net::UdpSocket::bind(&bind).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "saved port {bind} never freed"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// Meet once (mDNS), then restart BOTH peers with no discovery at all. They
/// must find each other again from the address cache alone — the "met
/// yesterday, relay down today" case.
///
/// Before M2 the cache held only each connection's remote endpoint, and
/// every engine bound a fresh random port on each start, so after both
/// peers restarted every cached address pointed at a port nobody listened
/// on any more: the peers never reconnected.
#[tokio::test]
async fn both_restart_reconnect_from_cache_without_discovery() {
    common::init_test_tracing();
    let topic = format!("test-addrcache-{}", Uuid::new_v4());
    let url_a = mem_db("addrcache_a");
    let url_b = mem_db("addrcache_b");

    {
        let a = make_peer(&url_a, &topic, 0).await;
        let b = make_peer(&url_b, &topic, 119).await;
        insert_task(&a, "before-restart").await;
        assert_eventually(
            "B receives A's first write",
            Duration::from_secs(20),
            || async { task_count(&b).await == 1 },
        )
        .await;
        // Let the spawned cache writes (identify + connection) commit.
        tokio::time::sleep(Duration::from_secs(1)).await;
        a.shutdown().await;
        b.shutdown().await;
    }
    wait_saved_ports_free(&url_a).await;
    wait_saved_ports_free(&url_b).await;

    let a = make_isolated_peer(&url_a, &topic, 0).await;
    let b = make_isolated_peer(&url_b, &topic, 119).await;
    insert_task(&a, "after-restart").await;
    assert_eventually(
        "B receives A's post-restart write with no discovery (cache only)",
        Duration::from_secs(30),
        || async { task_count(&b).await == 2 },
    )
    .await;
}

/// A free UDP port on `[::1]`, or `None` when this host has no IPv6
/// loopback (the IPv6 test then skips).
fn free_v6_udp_port() -> Option<u16> {
    let sock = std::net::UdpSocket::bind("[::1]:0").ok()?;
    Some(sock.local_addr().ok()?.port())
}

async fn cached_rows(db_url: &str) -> Vec<(String, String, String)> {
    use sea_orm::{ConnectionTrait, Statement};
    let raw = sea_orm::Database::connect(db_url).await.unwrap();
    let rows = raw
        .query_all_raw(Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT peer_id, multiaddr, kind FROM _wavesync_peer_addrs",
        ))
        .await
        .unwrap();
    let out = rows
        .into_iter()
        .map(|r| {
            (
                r.try_get::<String>("", "peer_id").unwrap(),
                r.try_get::<String>("", "multiaddr").unwrap(),
                r.try_get::<String>("", "kind").unwrap(),
            )
        })
        .collect();
    raw.close().await.unwrap();
    out
}

async fn delete_cached_rows_except_ip6(db_url: &str) {
    use sea_orm::ConnectionTrait;
    let raw = sea_orm::Database::connect(db_url).await.unwrap();
    raw.execute_unprepared("DELETE FROM _wavesync_peer_addrs WHERE multiaddr NOT LIKE '/ip6/%'")
        .await
        .unwrap();
    raw.close().await.unwrap();
}

async fn make_v6_peer(
    db_url: &str,
    topic: &str,
    seed: u8,
    port: Option<u16>,
    bootstrap: Option<&str>,
) -> wavesyncdb::WaveSyncDb {
    let mut b = wavesyncdb::WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_enabled(false)
        .with_ipv6(true)
        .with_sync_interval(Duration::from_secs(2));
    if let Some(p) = port {
        b = b.with_listen_port(p);
    }
    if let Some(addr) = bootstrap {
        b = b.with_bootstrap_peer(addr);
    }
    let peer = b.build().await.expect("Failed to create v6 peer");
    peer.schema()
        .register(common::task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

/// IPv6: the engine listens on `::` (QUIC), advertises its IPv6 listen
/// addresses over identify, and those are cached as direct addresses. After
/// both peers restart with every IPv4 cache row removed and no discovery at
/// all, they reconnect over IPv6 alone. Skips on hosts without `::1`.
#[tokio::test]
async fn ipv6_listen_addresses_are_cached_and_redialed() {
    common::init_test_tracing();
    let Some(port_b) = free_v6_udp_port() else {
        eprintln!("skipping: no IPv6 loopback on this host");
        return;
    };
    let topic = format!("test-addrcache-v6-{}", Uuid::new_v4());
    let url_a = mem_db("addrcache_v6_a");
    let url_b = mem_db("addrcache_v6_b");

    // First meeting: A bootstraps to B over [::1] (B on a fixed port).
    {
        let b = make_v6_peer(&url_b, &topic, 119, Some(port_b), None).await;
        // The engine publishes its peer id with the first status update,
        // which can land after `build()` returns; an empty id would make a
        // bootstrap address A can never dial.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let b_id = loop {
            let id = b.network_status().local_peer_id.0.clone();
            if !id.is_empty() {
                break id;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "B never published its peer id"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let boot = format!("/ip6/::1/udp/{port_b}/quic-v1/p2p/{b_id}");
        let a = make_v6_peer(&url_a, &topic, 0, None, Some(&boot)).await;
        insert_task(&a, "v6-before").await;
        assert_eventually(
            "B receives A's write over [::1]",
            Duration::from_secs(20),
            || async { task_count(&b).await == 1 },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        a.shutdown().await;
        b.shutdown().await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // B learned A's IPv6 listen address from identify (A was not the
    // listener of that connection, so this can only come from identify).
    let b_rows = cached_rows(&url_b).await;
    assert!(
        b_rows
            .iter()
            .any(|(_, addr, kind)| addr.starts_with("/ip6/::1/") && kind == "listen"),
        "B must cache A's advertised IPv6 listen address as kind=listen: {b_rows:?}"
    );

    wait_saved_ports_free(&url_a).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(40);
    while std::net::UdpSocket::bind(format!("[::]:{port_b}")).is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "B's fixed port never freed"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    delete_cached_rows_except_ip6(&url_a).await;
    delete_cached_rows_except_ip6(&url_b).await;

    let b = make_v6_peer(&url_b, &topic, 119, Some(port_b), None).await;
    let a = make_v6_peer(&url_a, &topic, 0, None, None).await;
    insert_task(&a, "v6-after").await;
    assert_eventually(
        "peers reconnect over IPv6 from the cache alone",
        Duration::from_secs(30),
        || async { task_count(&b).await == 2 },
    )
    .await;
}

/// With TCP enabled the engine now listens on TCP too, IPv4 and IPv6 (it
/// used to build the transport but never listen on it). Uses a fixed port
/// so the test can connect to it; the IPv6 half skips without `::1`.
#[tokio::test]
async fn tcp_enabled_listens_on_ipv4_and_ipv6() {
    common::init_test_tracing();
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let peer = wavesyncdb::WaveSyncDbBuilder::new(
        &mem_db("tcp_listen"),
        &format!("test-tcp-listen-{}", Uuid::new_v4()),
    )
    .with_node_id(common::make_node_id(0))
    .with_mdns_enabled(false)
    .with_tcp_enabled(true)
    .with_listen_port(port)
    .build()
    .await
    .expect("Failed to create TCP peer");

    assert_eventually(
        "TCP IPv4 listener accepts",
        Duration::from_secs(10),
        || async {
            tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
        },
    )
    .await;
    if std::net::UdpSocket::bind("[::1]:0").is_ok() {
        assert_eventually(
            "TCP IPv6 listener accepts",
            Duration::from_secs(10),
            || async { tokio::net::TcpStream::connect(("::1", port)).await.is_ok() },
        )
        .await;
    }
    peer.shutdown().await;
}
