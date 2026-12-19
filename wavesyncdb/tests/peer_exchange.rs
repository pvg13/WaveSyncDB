//! Peer exchange (M2 Phase 2 item 6): one surviving path into a group
//! rebuilds the mesh.
//!
//! Every peer here runs with mDNS OFF, no relay, no rendezvous and no
//! bootstrap peer, and with no node-id seed (each database gets its own
//! random node id) and unique topics, so nothing here can collide with the
//! seeded peers of the other integration files. Peers meet only through the
//! connection hints each test hands out, and through PEX.
//!
//! Run with `cargo test -p wavesyncdb --test peer_exchange -- --test-threads=1`.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::{assert_eventually, mem_db};
use sea_orm::{ActiveModelTrait, EntityTrait, Set};
use uuid::Uuid;
use wavesyncdb::{PeerHints, WaveSyncDb, WaveSyncDbBuilder};

const TIMEOUT: Duration = Duration::from_secs(30);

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

async fn peer_id(db: &WaveSyncDb) -> String {
    common::local_peer_id(db).await
}

fn connected_to(db: &WaveSyncDb, other: &str) -> bool {
    db.network_status()
        .connected_peers
        .iter()
        .any(|p| p.peer_id.0 == other)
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

/// A knows only B; B is connected to C. A learns C over PEX, connects to it
/// directly, and keeps syncing with C after B goes away.
#[tokio::test]
async fn pex_rebuilds_mesh_after_the_introducer_leaves() {
    common::init_test_tracing();
    let topic = format!("m2-pex-{}", Uuid::new_v4());
    let b = finish(isolated(&mem_db("pex_b"), &topic, "pw")).await;
    let b_hints = hints_of(&b).await;
    let c = finish(isolated(&mem_db("pex_c"), &topic, "pw").with_peer_hints(&b_hints)).await;
    insert(&c, "from-c").await;
    assert_eventually("B and C synced", TIMEOUT, || has(&b, "from-c")).await;

    let a = finish(isolated(&mem_db("pex_a"), &topic, "pw").with_peer_hints(&b_hints)).await;
    let c_id = peer_id(&c).await;
    let a_id = peer_id(&a).await;
    assert_eventually("A connects directly to C via PEX", TIMEOUT, || async {
        connected_to(&a, &c_id) && connected_to(&c, &a_id)
    })
    .await;
    assert!(a.diagnostics().pex_addrs_learned >= 1);
    assert!(b.diagnostics().pex_requests_served >= 1);

    drop(b);
    insert(&a, "from-a-after-b-left").await;
    assert_eventually("C receives A's write without B", TIMEOUT, || {
        has(&c, "from-a-after-b-left")
    })
    .await;
    insert(&c, "from-c-after-b-left").await;
    assert_eventually("A receives C's write without B", TIMEOUT, || {
        has(&a, "from-c-after-b-left")
    })
    .await;
}

/// A peer with the wrong passphrase that reaches a member gets no
/// addresses: its PEX requests name a topic the member does not hold.
#[tokio::test]
async fn pex_gives_nothing_to_a_wrong_passphrase_peer() {
    common::init_test_tracing();
    let topic = format!("m2-pex-auth-{}", Uuid::new_v4());
    let b = finish(isolated(&mem_db("pex_auth_b"), &topic, "right")).await;
    let b_hints = hints_of(&b).await;
    let c =
        finish(isolated(&mem_db("pex_auth_c"), &topic, "right").with_peer_hints(&b_hints)).await;
    insert(&c, "secret").await;
    assert_eventually("B and C synced", TIMEOUT, || has(&b, "secret")).await;

    let m =
        finish(isolated(&mem_db("pex_auth_m"), &topic, "wrong").with_peer_hints(&b_hints)).await;
    assert_eventually("mallory's hinted dial connects to B", TIMEOUT, || async {
        m.diagnostics().peer_dial_successes >= 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    let c_id = peer_id(&c).await;
    let m_id = peer_id(&m).await;
    assert_eq!(m.diagnostics().pex_addrs_learned, 0);
    assert!(!connected_to(&m, &c_id), "mallory must not learn C");
    assert!(!connected_to(&c, &m_id), "C must not learn mallory");
    assert!(!has(&m, "secret").await);
}

/// Scoping: B holds groups alpha and beta. A (alpha only) and C (beta only)
/// both reach B. Neither learns the other: an answer for a group lists only
/// that group's members.
#[tokio::test]
async fn pex_never_leaks_members_across_groups() {
    common::init_test_tracing();
    let alpha = format!("m2-pex-alpha-{}", Uuid::new_v4());
    let beta = format!("m2-pex-beta-{}", Uuid::new_v4());
    let b_alpha = finish(isolated(&mem_db("pex_mg_b"), &alpha, "pass-alpha")).await;
    let b_beta = b_alpha
        .node()
        .join_group(&beta, "pass-beta", None)
        .await
        .expect("join beta");
    b_beta
        .schema()
        .register(common::task::Entity)
        .sync()
        .await
        .unwrap();
    let b_hints = hints_of(&b_alpha).await;

    let c =
        finish(isolated(&mem_db("pex_mg_c"), &beta, "pass-beta").with_peer_hints(&b_hints)).await;
    insert(&c, "beta-row").await;
    assert_eventually("B and C synced on beta", TIMEOUT, || {
        has(&b_beta, "beta-row")
    })
    .await;

    let a =
        finish(isolated(&mem_db("pex_mg_a"), &alpha, "pass-alpha").with_peer_hints(&b_hints)).await;
    insert(&a, "alpha-row").await;
    assert_eventually("A and B synced on alpha", TIMEOUT, || {
        has(&b_alpha, "alpha-row")
    })
    .await;
    // Let A's PEX round trip with B (asked on first verification) complete,
    // and then some.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(
        b_alpha.diagnostics().pex_requests_served >= 1,
        "B answered A's PEX request"
    );
    let a_id = peer_id(&a).await;
    let c_id = peer_id(&c).await;
    assert_eq!(
        a.diagnostics().pex_addrs_learned,
        0,
        "A must learn no member of beta"
    );
    assert_eq!(
        c.diagnostics().pex_addrs_learned,
        0,
        "C must learn no member of alpha"
    );
    assert!(!connected_to(&a, &c_id) && !connected_to(&c, &a_id));
}

// ---------------------------------------------------------------------------
// Member relays (M2 Phase 2 item 7)
// ---------------------------------------------------------------------------

/// A member that runs `with_member_relay(true)` advertises the role over PEX;
/// the other members reserve a circuit through it, and it admits them.
#[tokio::test]
async fn member_relay_admits_group_members() {
    common::init_test_tracing();
    let topic = format!("m2-mrelay-{}", Uuid::new_v4());
    let m = finish(isolated(&mem_db("mrelay_m"), &topic, "pw").with_member_relay(true)).await;
    let m_hints = hints_of(&m).await;
    let b = finish(isolated(&mem_db("mrelay_b"), &topic, "pw").with_peer_hints(&m_hints)).await;
    assert_eventually(
        "B holds a circuit reservation on the member relay",
        TIMEOUT,
        || async { b.diagnostics().member_relay_reservations_held >= 1 },
    )
    .await;
    assert!(m.diagnostics().member_relay_reservations_accepted >= 1);
    assert_eq!(m.diagnostics().member_relay_requests_denied, 0);
}

/// The relay role is gated on group membership: a peer with the wrong
/// passphrase that uses the member as its relay is refused.
#[tokio::test]
async fn member_relay_refuses_non_members() {
    common::init_test_tracing();
    let topic = format!("m2-mrelay-deny-{}", Uuid::new_v4());
    let m =
        finish(isolated(&mem_db("mrelay_deny_m"), &topic, "right").with_member_relay(true)).await;
    let h = hints_of(&m).await;
    let m_addr = format!(
        "{}/p2p/{}",
        h.addrs[0].trim_end_matches(&format!("/p2p/{}", h.peer_id)),
        h.peer_id
    );
    let w = finish(isolated(&mem_db("mrelay_deny_w"), &topic, "wrong").with_relay_server(&m_addr))
        .await;
    assert_eventually(
        "the member relay refuses W's reservation",
        TIMEOUT,
        || async { m.diagnostics().member_relay_requests_denied >= 1 },
    )
    .await;
    assert_eq!(m.diagnostics().member_relay_reservations_accepted, 0);
    assert_eq!(w.diagnostics().member_relay_reservations_held, 0);
    assert!(!matches!(
        w.network_status().relay_status,
        wavesyncdb::RelayStatus::Listening
    ));
}

/// Off by default: no member advertises the role, nobody reserves.
#[tokio::test]
async fn member_relay_off_by_default() {
    common::init_test_tracing();
    let topic = format!("m2-mrelay-off-{}", Uuid::new_v4());
    let m = finish(isolated(&mem_db("mrelay_off_m"), &topic, "pw")).await;
    let m_hints = hints_of(&m).await;
    let b = finish(isolated(&mem_db("mrelay_off_b"), &topic, "pw").with_peer_hints(&m_hints)).await;
    insert(&m, "x").await;
    assert_eventually("peers synced", TIMEOUT, || has(&b, "x")).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(b.diagnostics().member_relay_reservations_held, 0);
    assert_eq!(m.diagnostics().member_relay_reservations_accepted, 0);
}
