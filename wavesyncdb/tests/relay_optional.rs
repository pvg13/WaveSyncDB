//! Relay-optional features (M2 Phase 1): connection hints for first contact
//! without any discovery, and the opt-in AutoNAT v2 server role.
//!
//! Every peer here runs with mDNS OFF, no relay, no rendezvous and no
//! bootstrap peer, and with no node-id seed (each database gets its own
//! random node id), so nothing in this file can collide with the seeded
//! peers of the other integration files. The only way two peers here meet
//! is through the hints under test.
//!
//! Run with `cargo test -p wavesyncdb --test relay_optional -- --test-threads=1`.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::{assert_eventually, mem_db};
use sea_orm::{ActiveModelTrait, EntityTrait, Set};
use uuid::Uuid;
use wavesyncdb::{PeerHints, WaveSyncDb, WaveSyncDbBuilder};

const TIMEOUT: Duration = Duration::from_secs(20);

fn isolated(db_url: &str, topic: &str, passphrase: &str) -> WaveSyncDbBuilder {
    WaveSyncDbBuilder::new(db_url, topic)
        .with_passphrase(passphrase)
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(2))
}

async fn finish(builder: WaveSyncDbBuilder) -> WaveSyncDb {
    let db = builder.build().await.expect("build peer");
    db.schema()
        .register(common::task::Entity)
        .sync()
        .await
        .expect("sync schema");
    db
}

/// Hints with at least one direct address (the engine reports its listen
/// addresses a moment after start).
async fn hints_of(db: &WaveSyncDb) -> PeerHints {
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        let h = db.connection_hints();
        if !h.addrs.is_empty() {
            return h;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no listen addresses in connection hints"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn insert(db: &WaveSyncDb, id: &str) {
    common::task::ActiveModel {
        id: Set(id.to_string()),
        title: Set(format!("task-{id}")),
        completed: Set(false),
    }
    .insert(db)
    .await
    .unwrap();
}

async fn has(db: &WaveSyncDb, id: &str) -> bool {
    common::task::Entity::find_by_id(id.to_string())
        .one(db)
        .await
        .ok()
        .flatten()
        .is_some()
}

/// A peer built with another peer's hints reaches it and syncs both ways,
/// with no discovery mechanism at all.
#[tokio::test]
async fn builder_hints_first_contact_without_discovery() {
    common::init_test_tracing();
    let topic = format!("m2-hints-{}", Uuid::new_v4());
    let alice = finish(isolated(&mem_db("hints_alice"), &topic, "pw")).await;
    let hints = hints_of(&alice).await;
    // Roundtrip through the compact string form, as an invite would.
    let invite = hints.to_string();
    let bob = finish(isolated(&mem_db("hints_bob"), &topic, "pw").with_peer_hints(&invite)).await;

    insert(&alice, "from-alice").await;
    assert_eventually("bob receives alice's write via hints", TIMEOUT, || {
        has(&bob, "from-alice")
    })
    .await;
    insert(&bob, "from-bob").await;
    assert_eventually("alice receives bob's write", TIMEOUT, || {
        has(&alice, "from-bob")
    })
    .await;
}

/// The runtime twin: hints handed to a running engine.
#[tokio::test]
async fn runtime_hints_first_contact() {
    common::init_test_tracing();
    let topic = format!("m2-hints-rt-{}", Uuid::new_v4());
    let alice = finish(isolated(&mem_db("hints_rt_alice"), &topic, "pw")).await;
    let bob = finish(isolated(&mem_db("hints_rt_bob"), &topic, "pw")).await;
    insert(&alice, "before-hints").await;

    let hints = hints_of(&alice).await;
    bob.add_peer_hints(&hints).await.expect("add hints");
    assert_eventually("bob catches up after add_peer_hints", TIMEOUT, || {
        has(&bob, "before-hints")
    })
    .await;
}

/// Hints are only addresses: a peer from another group (different
/// passphrase) that dials them connects but never receives data.
#[tokio::test]
async fn hints_do_not_bypass_group_auth() {
    common::init_test_tracing();
    let topic = format!("m2-hints-auth-{}", Uuid::new_v4());
    let alice = finish(isolated(&mem_db("hints_auth_alice"), &topic, "right")).await;
    insert(&alice, "secret").await;
    let hints = hints_of(&alice).await;
    let mallory =
        finish(isolated(&mem_db("hints_auth_mallory"), &topic, "wrong").with_peer_hints(&hints))
            .await;

    assert_eventually("mallory's hinted dial connects", TIMEOUT, || async {
        mallory.diagnostics().peer_dial_successes >= 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(
        !has(&mallory, "secret").await,
        "a peer outside the group must not receive data through hints"
    );
}

/// Garbage hints are skipped, not fatal.
#[tokio::test]
async fn invalid_hints_are_skipped() {
    common::init_test_tracing();
    let topic = format!("m2-hints-bad-{}", Uuid::new_v4());
    let db =
        finish(isolated(&mem_db("hints_bad"), &topic, "pw").with_peer_hints("not hints")).await;
    assert!(db.network_status().connected_peers.is_empty());
    assert!("not hints".parse::<PeerHints>().is_err());
}

/// With `with_autonat_server(true)` a peer answers another peer's AutoNAT
/// dial-back probe, so NAT detection no longer needs the relay.
#[tokio::test]
async fn autonat_server_answers_probes() {
    common::init_test_tracing();
    let topic = format!("m2-autonat-{}", Uuid::new_v4());
    let server =
        finish(isolated(&mem_db("autonat_server"), &topic, "pw").with_autonat_server(true)).await;
    let hints = hints_of(&server).await;
    let client =
        finish(isolated(&mem_db("autonat_client"), &topic, "pw").with_peer_hints(&hints)).await;

    assert_eventually(
        "the AutoNAT server answers a dial-back probe",
        Duration::from_secs(45),
        || async { server.diagnostics().autonat_probes_served >= 1 },
    )
    .await;
    assert_eventually(
        "the client learns its reachability from a peer, not a relay",
        Duration::from_secs(30),
        || async { client.network_status().nat_status == wavesyncdb::NatStatus::Public },
    )
    .await;
}

/// Off by default: two connected peers answer no probes.
#[tokio::test]
async fn autonat_server_off_by_default() {
    common::init_test_tracing();
    let topic = format!("m2-autonat-off-{}", Uuid::new_v4());
    let a = finish(isolated(&mem_db("autonat_off_a"), &topic, "pw")).await;
    let hints = hints_of(&a).await;
    let b = finish(isolated(&mem_db("autonat_off_b"), &topic, "pw").with_peer_hints(&hints)).await;
    insert(&a, "x").await;
    assert_eventually("peers connected and synced", TIMEOUT, || has(&b, "x")).await;
    // Several client probe intervals (5 s each).
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(a.diagnostics().autonat_probes_served, 0);
    assert_eq!(b.diagnostics().autonat_probes_served, 0);
    assert_eq!(
        b.network_status().nat_status,
        wavesyncdb::NatStatus::Unknown
    );
}
