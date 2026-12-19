//! Mailbox hosting off the relay (M2 item 9): an opt-in peer ("anchor")
//! serves the mailbox protocol, clients append to and drain from every
//! reachable host, and per-host watermarks re-heal a new host.
//!
//! No relay anywhere in this file: every peer runs with mDNS OFF, no relay,
//! no rendezvous, and no node-id seed (random node ids), and meets other
//! peers only through connection hints. The two group members never connect
//! to each other, so the only path between them is the anchor's mailbox.
//!
//! Run with `cargo test -p wavesyncdb --test mailbox_host -- --test-threads=1`.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::{assert_eventually, mem_db};
use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, Set};
use uuid::Uuid;
use wavesyncdb::mailbox_host::MailboxHostConfig;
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

/// A blind anchor: hosts the mailbox for any topic and belongs to none of
/// the test groups (its own topic is random).
async fn anchor(db_url: &str) -> WaveSyncDb {
    finish(
        isolated(db_url, &format!("anchor-{}", Uuid::new_v4()), "anchor-only")
            .with_mailbox_host_config(MailboxHostConfig::open()),
    )
    .await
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

/// Entries a host stores (read through a separate connection to its file).
async fn hosted_entries(db_url: &str) -> i64 {
    let Ok(conn) = sea_orm::Database::connect(db_url).await else {
        return 0;
    };
    let row = conn
        .query_one_raw(sea_orm::Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT COUNT(*) AS n FROM _wavesync_mbox_host_entries",
        ))
        .await;
    let n = match row {
        Ok(Some(r)) => r.try_get::<i64>("", "n").unwrap_or(0),
        _ => 0,
    };
    let _ = conn.close().await;
    n
}

/// Relay down (there is none), A and B never online together, anchor C up:
/// A's write reaches C's mailbox; A leaves; B comes online, drains C and
/// converges.
#[tokio::test]
async fn anchor_carries_writes_between_peers_that_never_meet() {
    common::init_test_tracing();
    let topic = format!("m2-mbox-host-{}", Uuid::new_v4());
    let c_url = mem_db("mbox_anchor_c");
    let c = anchor(&c_url).await;
    let c_hints = hints_of(&c).await;

    let a =
        finish(isolated(&mem_db("mbox_anchor_a"), &topic, "pw").with_peer_hints(&c_hints)).await;
    insert(&a, "while-b-offline").await;
    assert_eventually("A's write is stored on the anchor", TIMEOUT, || async {
        hosted_entries(&c_url).await >= 1
    })
    .await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let b =
        finish(isolated(&mem_db("mbox_anchor_b"), &topic, "pw").with_peer_hints(&c_hints)).await;
    assert_eventually("B drains A's write from the anchor", TIMEOUT, || {
        has(&b, "while-b-offline")
    })
    .await;
    drop(c);
}

/// "Relay replaced": the host A appended to vanishes, a new one appears.
/// A's per-host watermark for the new host starts at 0, so its startup heal
/// re-appends everything — B, who never saw the old host, still converges.
#[tokio::test]
async fn new_host_is_healed_after_old_host_vanishes() {
    common::init_test_tracing();
    let topic = format!("m2-mbox-replace-{}", Uuid::new_v4());
    let c1_url = mem_db("mbox_replace_c1");
    let c1 = anchor(&c1_url).await;
    let c1_hints = hints_of(&c1).await;

    let a =
        finish(isolated(&mem_db("mbox_replace_a"), &topic, "pw").with_peer_hints(&c1_hints)).await;
    insert(&a, "before-replacement").await;
    assert_eventually("A's write is stored on the old host", TIMEOUT, || async {
        hosted_entries(&c1_url).await >= 1
    })
    .await;
    drop(c1);

    let c2_url = mem_db("mbox_replace_c2");
    let c2 = anchor(&c2_url).await;
    let c2_hints = hints_of(&c2).await;
    a.add_peer_hints(&c2_hints).await.expect("add hints");
    assert_eventually(
        "A heals its earlier write into the new host",
        TIMEOUT,
        || async { hosted_entries(&c2_url).await >= 1 },
    )
    .await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let b =
        finish(isolated(&mem_db("mbox_replace_b"), &topic, "pw").with_peer_hints(&c2_hints)).await;
    assert_eventually("B drains the write from the new host", TIMEOUT, || {
        has(&b, "before-replacement")
    })
    .await;
    drop(c2);
}

/// The default host mode (`with_mailbox_host(true)`) serves only the host's
/// own groups and stores only appends sealed with the group key: a member's
/// write is stored, a non-member's (other passphrase) is refused.
#[tokio::test]
async fn own_group_host_stores_member_entries_only() {
    common::init_test_tracing();
    let topic = format!("m2-mbox-own-{}", Uuid::new_v4());
    let h_url = mem_db("mbox_own_host");
    let host = finish(isolated(&h_url, &topic, "pw").with_mailbox_host(true)).await;
    let h_hints = hints_of(&host).await;

    let outsider =
        finish(isolated(&mem_db("mbox_own_outsider"), &topic, "other").with_peer_hints(&h_hints))
            .await;
    insert(&outsider, "outsider-write").await;
    assert_eventually("the outsider connects to the host", TIMEOUT, || async {
        outsider.diagnostics().peer_dial_successes >= 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        hosted_entries(&h_url).await,
        0,
        "a non-member must not be able to store entries"
    );

    let member =
        finish(isolated(&mem_db("mbox_own_member"), &topic, "pw").with_peer_hints(&h_hints)).await;
    insert(&member, "member-write").await;
    assert_eventually("the member's write is stored", TIMEOUT, || async {
        hosted_entries(&h_url).await >= 1
    })
    .await;
    assert!(!has(&host, "outsider-write").await);
    drop((outsider, member, host));
}

/// Off by default: a plain peer never hosts (no host tables are created and
/// nothing is stored), so old behaviour is unchanged.
#[tokio::test]
async fn mailbox_host_off_by_default() {
    common::init_test_tracing();
    let topic = format!("m2-mbox-off-{}", Uuid::new_v4());
    let p_url = mem_db("mbox_off_plain");
    let plain = finish(isolated(&p_url, &topic, "pw")).await;
    let hints = hints_of(&plain).await;
    let writer =
        finish(isolated(&mem_db("mbox_off_writer"), &topic, "pw").with_peer_hints(&hints)).await;
    insert(&writer, "x").await;
    assert_eventually("peers connected and synced", TIMEOUT, || has(&plain, "x")).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(hosted_entries(&p_url).await, 0);
    drop((writer, plain));
}
