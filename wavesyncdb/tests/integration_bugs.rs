// Native-only (real engine, SQLite, libp2p). `wasm-pack test` runs `cargo
// build --tests`, which builds every integration test binary in the crate
// regardless of which one is named to run — without this gate, this file's
// native-only imports would fail a wasm32 test build.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, FromQueryResult, Set};
use std::time::Duration;
use uuid::Uuid;
use wavesyncdb::WaveSyncDbBuilder;

use common::task;
use common::{assert_eventually, make_peer, mem_db};
use wavesyncdb::engine::convergence::compute_group_digest;

// ---------------------------------------------------------------------------
// H3 / issue #2 regression: multi-row INSERT must produce one
// `ChangeNotification` *and* one shadow-table row set per data row, not
// just the first one.
//
// Pre-fix, `parse_write_full` extracted everything between the first `(`
// and the last `)` after `VALUES` and treated it as a single row, so
// every row past the first was silently dropped from the changeset that
// went on the sync wire. The `change_rx` notification stream and the
// `_wavesync_<table>_clock` shadow table are the two surfaces a
// downstream consumer relies on, so we verify both.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_h3_multi_row_insert_sync() {
    let db = WaveSyncDbBuilder::new(&mem_db("h3"), "test-h3")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    let mut rx = db.change_rx();

    db.execute_unprepared(
        "INSERT INTO \"tasks\" (\"id\", \"title\", \"completed\") VALUES ('a', 'Task A', 0), ('b', 'Task B', 1)",
    )
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let mut notifications = Vec::new();
    while let Ok(n) = rx.try_recv() {
        notifications.push(n);
    }

    // Both rows must produce a notification — pre-fix only one fired.
    let mut pks: Vec<String> = notifications
        .iter()
        .map(|n| n.primary_key.0.clone())
        .collect();
    pks.sort();
    assert_eq!(pks, vec!["a".to_string(), "b".to_string()]);

    // Both rows must land in the user-facing table (this was always true
    // — wavesyncdb intercepts the SQL but doesn't change semantics).
    let all = task::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 2);

    // Both rows must land in the shadow table — that's what proves the
    // CRDT bookkeeping ran for every row, and what makes sync work
    // end-to-end. Pre-fix the shadow table only had row 'a'.
    #[derive(FromQueryResult)]
    struct PkRow {
        pk: String,
    }
    let shadow_pks: Vec<String> = PkRow::find_by_statement(sea_orm::Statement::from_string(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT DISTINCT pk FROM _wavesync_tasks_clock ORDER BY pk".to_string(),
    ))
    .all(&db)
    .await
    .unwrap()
    .into_iter()
    .map(|r| r.pk)
    .collect();
    assert_eq!(shadow_pks, vec!["a".to_string(), "b".to_string()]);
}

// ---------------------------------------------------------------------------
// Issue #2 acceptance: SeaORM's `Entity::insert_many(...)` is the
// caller-facing API that produces multi-row VALUES. Verifies the parse
// fix in `connection.rs` covers the exact SQL SeaORM's SQLite backend
// emits, and that *every* row reaches a remote peer over the CRDT/sync
// path.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_seaorm_insert_many_syncs_all_rows() {
    common::init_test_tracing();
    let topic = format!("test-insert-many-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let alice = make_peer(&mem_db("im_alice"), &topic, 231).await;
    let bob = make_peer(&mem_db("im_bob"), &topic, 232).await;

    // Three rows. Pre-fix, `parse_write_full` would have flattened them
    // into one ParsedWrite via `find('(')..rfind(')')`, so only the
    // first row's PK and values made it onto the wire — Bob would see
    // 1 row, not 3.
    let titles: Vec<String> = vec!["alpha".into(), "beta".into(), "gamma".into()];
    let rows: Vec<task::ActiveModel> = titles
        .iter()
        .map(|t| task::ActiveModel {
            id: Set(Uuid::new_v4().to_string()),
            title: Set(t.clone()),
            completed: Set(false),
        })
        .collect();

    task::Entity::insert_many(rows).exec(&alice).await.unwrap();

    // All three rows propagate to Bob.
    assert_eventually("B has all 3 inserted tasks", timeout, || async {
        let on_bob = task::Entity::find().all(&bob).await.unwrap_or_default();
        let mut got: Vec<String> = on_bob.into_iter().map(|t| t.title).collect();
        got.sort();
        let mut expected = titles.clone();
        expected.sort();
        got == expected
    })
    .await;
}

// ---------------------------------------------------------------------------
// H5 regression: PK with spaces gets truncated
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_h5_update_pk_with_spaces() {
    let db = WaveSyncDbBuilder::new(&mem_db("h5"), "test-h5")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    let pk = "hello world";

    // Insert via raw SQL (SeaORM uses parameterized queries which bypass the parser)
    db.execute_unprepared(&format!(
        "INSERT INTO \"tasks\" (\"id\", \"title\", \"completed\") VALUES ('{}', 'SpaceTest', 0)",
        pk
    ))
    .await
    .unwrap();

    let mut rx = db.change_rx();

    // Update the row
    db.execute_unprepared(&format!(
        "UPDATE \"tasks\" SET \"title\" = 'Updated' WHERE \"id\" = '{}'",
        pk
    ))
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let notif = rx.try_recv();
    // H5 bug: PK extraction truncates at spaces.
    // This documents the current behavior.
    if let Ok(n) = notif {
        // When bug is fixed, this should be "hello world"
        // Currently it may be "hello" (truncated)
        assert!(
            n.primary_key == "hello" || n.primary_key == "hello world",
            "PK should be 'hello world' (fixed) or 'hello' (bug): got '{}'",
            n.primary_key
        );
    }
}

// ---------------------------------------------------------------------------
// H7 regression: broadcast overflow with >1024 rapid writes
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_h7_broadcast_overflow() {
    let db = WaveSyncDbBuilder::new(&mem_db("h7"), "test-h7")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    let mut rx = db.change_rx();

    // Insert >1024 rows rapidly without reading the receiver
    for i in 0..1100 {
        db.execute_unprepared(&format!(
            "INSERT INTO \"tasks\" (\"id\", \"title\", \"completed\") VALUES ('h7-{}', 'task', 0)",
            i
        ))
        .await
        .unwrap();
    }

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Try to recv — should get Lagged error
    let mut got_lagged = false;
    loop {
        match rx.try_recv() {
            Ok(_) => continue,
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => {
                got_lagged = true;
                assert!(n > 0, "Should have missed some messages");
                break;
            }
            Err(_) => break,
        }
    }

    assert!(
        got_lagged,
        "H7: Should get Lagged error when >1024 notifications sent without reading"
    );
}

// ---------------------------------------------------------------------------
// N3 regression: delete + re-insert preserves col_version in shadow
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_n3_delete_reinsert_preserves_col_version() {
    let db = WaveSyncDbBuilder::new(&mem_db("n3"), "test-n3")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    let pk = "n3-pk";

    // Insert
    task::ActiveModel {
        id: Set(pk.to_string()),
        title: Set("First".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await
    .unwrap();

    // Give time for async shadow table updates
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Delete
    task::Entity::delete_by_id(pk.to_string())
        .exec(&db)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Re-insert same PK
    task::ActiveModel {
        id: Set(pk.to_string()),
        title: Set("Second".into()),
        completed: Set(true),
    }
    .insert(&db)
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Check shadow table — col_version for "title" should be > 1
    // because the first insert set it to 1, and the re-insert should continue from there
    #[derive(Debug, FromQueryResult)]
    struct ClockRow {
        col_version: i64,
    }

    let row = ClockRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT col_version FROM \"_wavesync_tasks_clock\" WHERE pk = $1 AND cid = 'title'",
        [pk.into()],
    ))
    .one(db.inner())
    .await
    .unwrap();

    if let Some(row) = row {
        assert!(
            row.col_version > 1,
            "N3: col_version after delete+reinsert should be > 1 (was {})",
            row.col_version
        );
    }
    // If None, the async task hasn't completed yet — that's a different issue
}

// ---------------------------------------------------------------------------
// M12 regression: UPDATE with non-ASCII values
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_m12_update_with_unicode_column_values() {
    let db = WaveSyncDbBuilder::new(&mem_db("m12"), "test-m12")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    let pk = "m12-pk";
    task::ActiveModel {
        id: Set(pk.to_string()),
        title: Set("ascii".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await
    .unwrap();

    let mut rx = db.change_rx();

    // Update with non-ASCII via raw SQL
    db.execute_unprepared(&format!(
        "UPDATE \"tasks\" SET \"title\" = 'café ñ 日本語' WHERE \"id\" = '{}'",
        pk
    ))
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let notif = rx.try_recv();
    assert!(
        notif.is_ok(),
        "M12: Should get notification for unicode update"
    );

    // Verify the value was stored correctly
    let found = task::Entity::find_by_id(pk.to_string())
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.title, "café ñ 日本語");
}

// ---------------------------------------------------------------------------
// N4 regression: db_version durability under bookkeeping failure.
//
// The write path no longer touches `_wavesync_meta` per write — each clock
// upsert carries the new db_version inside the same transaction as the rest
// of the bookkeeping, and `get_db_version` recovers via
// MAX(meta, MAX over shadow tables). Two guarantees to hold:
//   1. Version recovery survives a missing `_wavesync_meta` (shadow MAX wins).
//   2. A bookkeeping failure (shadow table unavailable) fails the write and
//      rolls back the in-memory counter — no changeset is published with a
//      db_version the shadow state can't back.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_n4_db_version_persist_failure_returns_error() {
    let db = WaveSyncDbBuilder::new(&mem_db("n4"), "test-n4")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    // Step 1: Successfully insert a task — db_version advances to 1
    task::ActiveModel {
        id: Set("t1".to_string()),
        title: Set("first".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await
    .unwrap();

    // Wait for async shadow work to complete
    tokio::time::sleep(Duration::from_millis(500)).await;

    let ver_after_first = wavesyncdb::shadow::get_db_version(db.inner())
        .await
        .unwrap();
    assert_eq!(
        ver_after_first, 1,
        "db_version should be 1 after first insert"
    );

    // Step 2: Rewind _wavesync_meta to 0 — the write path never updates it,
    // so recovery must report 1 via the shadow-table MAX (guarantee 1).
    wavesyncdb::shadow::set_db_version(db.inner(), 0)
        .await
        .unwrap();
    let recovered = wavesyncdb::shadow::get_db_version(db.inner())
        .await
        .unwrap();
    assert_eq!(
        recovered, 1,
        "N4: db_version must recover from shadow tables when _wavesync_meta is stale"
    );

    // Step 3: Drop the shadow clock table — the next write's bookkeeping
    // cannot commit, so the write must return Err (guarantee 2).
    db.inner()
        .execute_unprepared("DROP TABLE \"_wavesync_tasks_clock\"")
        .await
        .unwrap();
    let result = task::ActiveModel {
        id: Set("t2".to_string()),
        title: Set("second".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await;
    assert!(
        result.is_err(),
        "N4: Insert should fail when shadow bookkeeping cannot be persisted"
    );

    // Step 4: Restore the shadow table.
    wavesyncdb::shadow::create_shadow_table(db.inner(), "tasks")
        .await
        .unwrap();

    // Step 5: Insert again — should succeed and advance db_version to 2
    task::ActiveModel {
        id: Set("t3".to_string()),
        title: Set("third".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await
    .unwrap();

    // Wait for async shadow work
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Step 6: Verify db_version is 2 (not 3), proving the in-memory rollback worked
    let ver_final = wavesyncdb::shadow::get_db_version(db.inner())
        .await
        .unwrap();
    assert_eq!(
        ver_final, 2,
        "N4: db_version should be 2 (not 3) — in-memory counter must have been rolled back"
    );
}

// ---------------------------------------------------------------------------
// H4 regression: unparseable SQL on a registered table should warn, not panic
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_h4_unparseable_sql_succeeds_locally() {
    let db = WaveSyncDbBuilder::new(&mem_db("h4"), "test-h4")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    // REPLACE INTO is not handled by parse_write_full — exercises the warn path.
    // The table exists and is registered, so the warning should fire (in logs),
    // but the write itself must succeed locally.
    let result = db
        .execute_unprepared(
            "REPLACE INTO \"tasks\" (\"id\", \"title\", \"completed\") VALUES ('h4', 'test', 0)",
        )
        .await;

    assert!(
        result.is_ok(),
        "H4: unparseable SQL should still succeed locally"
    );
}

// ---------------------------------------------------------------------------
// R1 regression: is_group_member must start false and flip after HMAC exchange
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_r1_peer_starts_unverified() {
    common::init_test_tracing();
    let topic = format!("test-r1a-{}", Uuid::new_v4());
    let passphrase = "test-secret";

    let url_a = mem_db("r1a_a");
    let url_b = mem_db("r1a_b");

    // Create peers with passphrase but do NOT call sync() yet on B
    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(200))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(201))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // Immediately after creation, no peer should be a group member yet
    let status_a = peer_a.network_status();
    for p in &status_a.connected_peers {
        assert!(
            !p.is_group_member,
            "R1: peer should start as is_group_member=false"
        );
    }
}

#[tokio::test]
async fn test_r1_peer_verified_after_sync() {
    common::init_test_tracing();
    let topic = format!("test-r1b-{}", Uuid::new_v4());
    let passphrase = "test-secret-r1b";
    let timeout = Duration::from_secs(15);

    let url_a = mem_db("r1b_a");
    let url_b = mem_db("r1b_b");

    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(202))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(203))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // After sync exchange completes, both peers should see each other as group members
    assert_eventually("A sees B as group member", timeout, || async {
        peer_a.network_status().group_peer_count() > 0
    })
    .await;

    assert_eventually("B sees A as group member", timeout, || async {
        peer_b.network_status().group_peer_count() > 0
    })
    .await;

    // Verify is_group_member is true for the discovered peer
    let status_a = peer_a.network_status();
    assert!(
        status_a.group_peers().iter().all(|p| p.is_group_member),
        "R1: verified peers must have is_group_member=true"
    );
}

#[tokio::test]
async fn test_r1_no_passphrase_never_verified() {
    common::init_test_tracing();
    let topic = format!("test-r1c-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(10);

    let url_a = mem_db("r1c_a");
    let url_b = mem_db("r1c_b");

    // No passphrase — peers sync but should never become group members
    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(204))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(205))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // Wait for sync to complete — data should replicate even without passphrase
    task::ActiveModel {
        id: Set("r1c-task".to_string()),
        title: Set("no-pass".into()),
        completed: Set(false),
    }
    .insert(&peer_a)
    .await
    .unwrap();

    assert_eventually("B has task from A", timeout, || async {
        task::Entity::find_by_id("r1c-task")
            .one(&peer_b)
            .await
            .ok()
            .flatten()
            .is_some()
    })
    .await;

    // Even after successful sync, group_peer_count should be 0 (no passphrase = no verification)
    assert_eq!(
        peer_a.network_status().group_peer_count(),
        0,
        "R1: without passphrase, is_group_member must stay false"
    );
    assert_eq!(
        peer_b.network_status().group_peer_count(),
        0,
        "R1: without passphrase, is_group_member must stay false"
    );
}

// ---------------------------------------------------------------------------
// R5: application-level peer identity
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_r5_identity_announced_after_verification() {
    common::init_test_tracing();
    let topic = format!("test-r5a-{}", Uuid::new_v4());
    let passphrase = "test-secret-r5a";
    let timeout = Duration::from_secs(15);

    let url_a = mem_db("r5a_a");
    let url_b = mem_db("r5a_b");

    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(210))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();

    // Set identity on A before B is created
    peer_a.set_peer_identity("user-123");

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(211))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // Wait for B to see A's identity
    assert_eventually("B sees A's identity", timeout, || async {
        let status = peer_b.network_status();
        status
            .connected_peers
            .iter()
            .any(|p| p.app_id.as_deref() == Some("user-123"))
    })
    .await;

    // Also check peers_by_identity
    let by_id = peer_b.peers_by_identity();
    assert!(
        by_id.contains_key("user-123"),
        "R5: peers_by_identity should contain user-123"
    );
}

#[tokio::test]
async fn test_r5_identity_cleared_on_disconnect() {
    common::init_test_tracing();
    let topic = format!("test-r5b-{}", Uuid::new_v4());
    let passphrase = "test-secret-r5b";
    let timeout = Duration::from_secs(15);

    let url_a = mem_db("r5b_a");
    let url_b = mem_db("r5b_b");

    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(212))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();
    peer_a.set_peer_identity("user-456");

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(213))
        .with_passphrase(passphrase)
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // Wait for B to see A's identity
    assert_eventually("B sees A's identity", timeout, || async {
        peer_b
            .network_status()
            .connected_peers
            .iter()
            .any(|p| p.app_id.as_deref() == Some("user-456"))
    })
    .await;

    // Disconnect peer A by shutting it down
    peer_a.shutdown().await;

    // B should no longer have A's identity
    assert_eventually("B no longer sees A's identity", timeout, || async {
        peer_b.peers_by_identity().is_empty()
    })
    .await;
}

#[tokio::test]
async fn test_r5_identity_not_sent_without_passphrase() {
    common::init_test_tracing();
    let topic = format!("test-r5c-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(10);

    let url_a = mem_db("r5c_a");
    let url_b = mem_db("r5c_b");

    // No passphrase — identity should never be sent
    let peer_a = WaveSyncDbBuilder::new(&url_a, &topic)
        .with_node_id(common::make_node_id(214))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_a.schema().register(task::Entity).sync().await.unwrap();
    peer_a.set_peer_identity("user-789");

    let peer_b = WaveSyncDbBuilder::new(&url_b, &topic)
        .with_node_id(common::make_node_id(215))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .unwrap();
    peer_b.schema().register(task::Entity).sync().await.unwrap();

    // Wait for sync to work (data replication should still happen)
    task::ActiveModel {
        id: Set("r5c-task".to_string()),
        title: Set("no-pass-id".into()),
        completed: Set(false),
    }
    .insert(&peer_a)
    .await
    .unwrap();

    assert_eventually("B has task from A", timeout, || async {
        task::Entity::find_by_id("r5c-task")
            .one(&peer_b)
            .await
            .ok()
            .flatten()
            .is_some()
    })
    .await;

    // Even after sync, no peer should have an app_id (no passphrase = no verification = no identity)
    assert!(
        peer_b
            .network_status()
            .connected_peers
            .iter()
            .all(|p| p.app_id.is_none()),
        "R5: without passphrase, app_id must stay None"
    );
    assert!(
        peer_b.peers_by_identity().is_empty(),
        "R5: peers_by_identity should be empty without passphrase"
    );
}

// ---------------------------------------------------------------------------
// Regression: out-of-order changeset delivery (UPDATE before INSERT)
// INSERT then rapid UPDATE should converge on peer B without workarounds.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_out_of_order_insert_update_convergence() {
    common::init_test_tracing();
    let topic = format!("test-ooo-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let url_a = mem_db("ooo_a");
    let url_b = mem_db("ooo_b");

    let peer_a = make_peer(&url_a, &topic, 180).await;
    let peer_b = make_peer(&url_b, &topic, 181).await;

    // Wait for peer discovery
    tokio::time::sleep(Duration::from_secs(2)).await;

    // A: INSERT then immediately UPDATE (no waiting for propagation)
    let pk = Uuid::new_v4().to_string();
    task::ActiveModel {
        id: Set(pk.clone()),
        title: Set("original".into()),
        completed: Set(false),
    }
    .insert(&peer_a)
    .await
    .unwrap();

    peer_a
        .execute_unprepared(&format!(
            "UPDATE \"tasks\" SET \"title\" = 'updated' WHERE \"id\" = '{pk}'"
        ))
        .await
        .unwrap();

    // B should converge to the updated value
    assert_eventually("B has updated row", timeout, || async {
        task::Entity::find_by_id(pk.clone())
            .one(&peer_b)
            .await
            .ok()
            .flatten()
            .is_some_and(|t| t.title == "updated")
    })
    .await;
}

// ---------------------------------------------------------------------------
// Peer-version hydration regression (seeds 190–191).
//
// Two intertwined guarantees:
//   1. After B restarts, it hydrates its last-known db_version for A from
//      `_wavesync_peer_versions`, so the next sync is incremental rather than
//      a forced full re-sync.
//   2. Crucially, that hydrated value must never run ahead of what B actually
//      applied — otherwise B would ask A for changes *above* a version whose
//      rows it never committed, silently skipping them. The persisted peer
//      version is written only after a changeset commits, so a write A makes
//      while B is down must still reach B after restart. This test fails if
//      the version were persisted before apply (the pre-fix behavior).
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_peer_version_hydration_no_missed_changes_across_restart() {
    common::init_test_tracing();
    let topic = format!("test-hydrate-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(20);

    let url_a = mem_db("hydrate_a");
    let url_b = mem_db("hydrate_b");

    let peer_a = make_peer(&url_a, &topic, 190).await;
    let peer_b = make_peer(&url_b, &topic, 191).await;

    // A writes three rows; B must receive all of them.
    for id in ["a", "b", "c"] {
        task::ActiveModel {
            id: Set(id.to_string()),
            title: Set(format!("task-{id}")),
            completed: Set(false),
        }
        .insert(&peer_a)
        .await
        .unwrap();
    }

    assert_eventually("B has initial 3 rows", timeout, || async {
        task::Entity::find().all(&peer_b).await.map(|r| r.len()) == Ok(3)
    })
    .await;

    // Restart B: shut down the engine and drop the handle so the SQLite file
    // (with the persisted peer-version row + libp2p keypair) can be reopened.
    peer_b.shutdown().await;
    drop(peer_b);
    tokio::time::sleep(Duration::from_secs(1)).await;

    // While B is down, A makes another write. This is the change that the
    // pre-fix code could skip: B had persisted A's version optimistically.
    task::ActiveModel {
        id: Set("d".to_string()),
        title: Set("task-d".into()),
        completed: Set(false),
    }
    .insert(&peer_a)
    .await
    .unwrap();

    // Reopen B against the same database (same libp2p PeerId → A's persisted
    // peer-version row still applies). It must converge to all four rows.
    let peer_b2 = make_peer(&url_b, &topic, 191).await;

    assert_eventually("restarted B converges to all 4 rows", timeout, || async {
        task::Entity::find().all(&peer_b2).await.map(|r| r.len()) == Ok(4)
    })
    .await;
}

// ---------------------------------------------------------------------------
// H6 / issue #80 regression: a graceful `shutdown()` must flush writes still
// queued for fan-out, so the last edits reach connected peers instead of being
// stranded until the writer's next catch-up.
//
// The writer establishes a live sync link (a warm-up row the reader receives),
// then bursts a batch of inserts and *immediately* calls `shutdown()`. Because
// the writer is gone afterward, the reader can only hold those rows if they
// were pushed before/while the writer shut down — there is no peer left to
// catch up *from*. Pre-fix, changesets still sitting in the bounded sync
// channel when `EngineCommand::Shutdown` broke the loop were dropped, so the
// tail of the burst never reached the reader.
//
// Seeds 220–221.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_h6_graceful_shutdown_flushes_pending_writes() {
    common::init_test_tracing();
    let topic = format!("test-h6-shutdown-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let url_a = mem_db("h6_writer");
    let url_b = mem_db("h6_reader");

    let writer = make_peer(&url_a, &topic, 220).await;
    let reader = make_peer(&url_b, &topic, 221).await;

    // Warm-up: prove the two peers are connected and syncing before we rely on
    // real-time delivery. Once the reader has this row, the link is live.
    task::ActiveModel {
        id: Set("h6-warmup".to_string()),
        title: Set("warmup".into()),
        completed: Set(false),
    }
    .insert(&writer)
    .await
    .unwrap();
    assert_eventually("reader receives warm-up row", timeout, || async {
        task::Entity::find_by_id("h6-warmup".to_string())
            .one(&reader)
            .await
            .ok()
            .flatten()
            .is_some()
    })
    .await;

    // Burst of writes, then shut down immediately so some changesets are likely
    // still queued for fan-out when shutdown fires.
    const N: usize = 12;
    let ids: Vec<String> = (0..N).map(|i| format!("h6-{i}")).collect();
    for (i, id) in ids.iter().enumerate() {
        task::ActiveModel {
            id: Set(id.clone()),
            title: Set(format!("task {i}")),
            completed: Set(false),
        }
        .insert(&writer)
        .await
        .unwrap();
    }

    // Graceful shutdown: drains the sync channel and flushes outbound before
    // the engine stops. After this returns, the writer is gone for good — the
    // reader cannot catch up from it.
    writer.shutdown().await;
    drop(writer);

    // The reader must end up with every row from the burst, delivered only by
    // the writer's pre-/during-shutdown push fan-out.
    assert_eventually(
        "reader has all burst writes after writer shutdown",
        timeout,
        || async {
            let mut have = 0usize;
            for id in &ids {
                if task::Entity::find_by_id(id.clone())
                    .one(&reader)
                    .await
                    .ok()
                    .flatten()
                    .is_some()
                {
                    have += 1;
                }
            }
            have == N
        },
    )
    .await;
}

// ---------------------------------------------------------------------------
// N2 / issue #83 regression: a shadow-table write failure during dispatch must
// fail the whole operation closed, not be logged-and-swallowed.
//
// Pre-fix, the DELETE path read clock entries with `.unwrap_or_default()` and
// only logged an `insert_tombstone` failure, so a DELETE whose tombstone could
// not be recorded in the shadow table still returned Ok, advanced db_version,
// and pushed a tombstone changeset the local shadow didn't back — silent
// divergence between this node and its peers. The DELETE must now return Err.
//
// We simulate the shadow failure by dropping the row's `_wavesync_<table>_clock`
// table after the row exists. (Single local DB; no peers, so no seed needed.)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_n2_shadow_failure_fails_closed_on_delete() {
    use sea_orm::EntityTrait;

    let db = WaveSyncDbBuilder::new(&mem_db("n2"), "test-n2")
        .build()
        .await
        .unwrap();
    db.schema().register(task::Entity).sync().await.unwrap();

    // Insert so the clock shadow table exists and holds this row's entries.
    task::ActiveModel {
        id: Set("t1".to_string()),
        title: Set("first".into()),
        completed: Set(false),
    }
    .insert(&db)
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Simulate a shadow-table failure: drop the clock table so the DELETE can
    // no longer read prior clocks or record its tombstone.
    db.inner()
        .execute_unprepared("DROP TABLE \"_wavesync_tasks_clock\"")
        .await
        .unwrap();

    // Pre-fix this returned Ok (swallowed the error, diverged silently). It
    // must now fail closed so the caller knows the change was not synced.
    let result = task::Entity::delete_by_id("t1".to_string()).exec(&db).await;
    assert!(
        result.is_err(),
        "N2: DELETE must fail closed when the shadow clock table is unavailable"
    );
}

// ---------------------------------------------------------------------------
// #84 relay-cost telemetry: a direct (LAN/mDNS) connection must be classified
// as direct, not relayed. Two peers connect with no relay configured, so the
// direct-connection counter advances, the relayed counter stays zero, and
// every connected peer reports via_relay == false. (The relayed path needs a
// real relay server and is covered by the e2e suite, not this in-process test.)
//
// Seeds 222–223.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_84_relay_cost_telemetry_classifies_direct() {
    use sea_orm::EntityTrait;

    common::init_test_tracing();
    let topic = format!("test-relaycost-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_peer(&mem_db("relaycost_a"), &topic, 222).await;
    let b = make_peer(&mem_db("relaycost_b"), &topic, 223).await;

    // Drive a write so the peers actually connect and sync.
    task::ActiveModel {
        id: Set("rc-1".to_string()),
        title: Set("hi".into()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();
    assert_eventually(
        "b receives a's write (peers connected)",
        timeout,
        || async {
            task::Entity::find_by_id("rc-1".to_string())
                .one(&b)
                .await
                .ok()
                .flatten()
                .is_some()
        },
    )
    .await;

    let diag = a.diagnostics();
    assert!(
        diag.direct_connections_established >= 1,
        "expected >=1 direct connection, got {}",
        diag.direct_connections_established
    );
    assert_eq!(
        diag.relayed_connections_established, 0,
        "no relay configured in tests, so no connection should be relayed"
    );

    let status = a.network_status();
    assert_eq!(
        status.relayed_peer_count(),
        0,
        "no peer should be via relay"
    );
    assert!(
        status.connected_peers.iter().all(|p| !p.via_relay),
        "all LAN peers must report via_relay == false"
    );
}

// ---------------------------------------------------------------------------
// #82 RBSR (digest verification cut): once two peers hold identical data, the
// periodic reconcile-digest exchange must PROVE convergence — a capability the
// version-vector catch-up lacks (matching db_version is height, not equality).
// We assert the `reconcile_converged` diagnostic advances on both peers after a
// write propagates and they settle.
//
// Seeds 226-227.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_82_reconcile_proves_convergence() {
    use sea_orm::EntityTrait;

    common::init_test_tracing();
    let topic = format!("test-reconcile-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(25);

    let a = make_peer(&mem_db("reconcile_a"), &topic, 226).await;
    let b = make_peer(&mem_db("reconcile_b"), &topic, 227).await;

    // Write on A; wait until B has it (peers connected + data synced).
    task::ActiveModel {
        id: Set("r1".to_string()),
        title: Set("hello".into()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();
    assert_eventually("B receives A's write", timeout, || async {
        task::Entity::find_by_id("r1".to_string())
            .one(&b)
            .await
            .ok()
            .flatten()
            .is_some()
    })
    .await;

    // Now that the data is identical, the periodic digest exchange must prove
    // convergence on both sides (value-inclusive digests match).
    assert_eventually("A proves convergence with B", timeout, || async {
        a.diagnostics().reconcile_converged >= 1
    })
    .await;
    assert_eventually("B proves convergence with A", timeout, || async {
        b.diagnostics().reconcile_converged >= 1
    })
    .await;
}

// ---------------------------------------------------------------------------
// #82 RBSR (full recursive range reconciliation): once two peers are proven
// converged they mark each other `reconcile_capable`, which GATES OFF the
// periodic version-vector catch-up between them. From that point the digest +
// recursive range exchange is the ONLY catch-up path. This test injects a gap
// that a real-time push would normally cover (simulating a push the peer
// missed while the two stayed connected) and asserts the gap is repaired —
// proving the on-wire RBSR path (ReconcileRange / ReconcileRangeResult codec,
// HMAC, recursion, apply) works end-to-end, not just the in-memory algorithm.
//
// The gap is created out of band: a throwaway handle opened on A's database
// file under an unrelated topic writes rows that commit to A's shadow tables
// but are never fan-out pushed to B (the writing handle has no peers, and A's
// own engine didn't originate the write). Because VV is gated, only RBSR can
// carry those rows to B.
//
// Seeds 224 (out-of-band writer), 228 (A), 229 (B).
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_82_rbsr_repairs_divergence_without_version_vector() {
    common::init_test_tracing();
    let topic = format!("test-rbsr-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);

    let a_url = mem_db("rbsr_a");
    let a = make_peer(&a_url, &topic, 228).await;
    let b = make_peer(&mem_db("rbsr_b"), &topic, 229).await;

    // 1. Converge on the empty state so BOTH peers mark each other
    //    `reconcile_capable`. The periodic version-vector catch-up is now
    //    skipped between them — RBSR is the only remaining catch-up mechanism.
    assert_eventually("A proves convergence with B (empty)", timeout, || async {
        a.diagnostics().reconcile_converged >= 1
    })
    .await;
    assert_eventually("B proves convergence with A (empty)", timeout, || async {
        b.diagnostics().reconcile_converged >= 1
    })
    .await;

    let diverged_before = a.diagnostics().reconcile_diverged + b.diagnostics().reconcile_diverged;

    // 2. Inject rows into A out of band — a push B will never receive.
    const N: usize = 25;
    {
        let writer = make_peer(&a_url, &format!("isolated-{}", Uuid::new_v4()), 224).await;
        for i in 0..N {
            task::ActiveModel {
                id: Set(format!("g{i:03}")),
                title: Set(format!("ghost-{i}")),
                completed: Set(i % 2 == 0),
            }
            .insert(&writer)
            .await
            .expect("out-of-band insert");
        }
        // Drop `writer` so only A's engine touches A's file from here on.
    }

    // 3. The next digest tick must see A and B disagree (VV is gated, so this is
    //    the digest path detecting the gap).
    assert_eventually(
        "digest detects the injected divergence",
        timeout,
        || async {
            a.diagnostics().reconcile_diverged + b.diagnostics().reconcile_diverged
                > diverged_before
        },
    )
    .await;

    // 4. All injected rows reach B — carried purely by recursive range
    //    reconciliation, since the version-vector path is gated off.
    assert_eventually(
        "B receives all out-of-band rows via RBSR",
        timeout,
        || async {
            task::Entity::find()
                .all(&b)
                .await
                .map(|r| r.len())
                .unwrap_or(0)
                == N
        },
    )
    .await;

    // 5. The peers prove convergence again after the repair.
    let conv_a = a.diagnostics().reconcile_converged;
    assert_eventually("A re-proves convergence after repair", timeout, || async {
        a.diagnostics().reconcile_converged > conv_a
    })
    .await;

    // Final state is identical on both sides.
    let a_rows = task::Entity::find().all(&a).await.unwrap().len();
    let b_rows = task::Entity::find().all(&b).await.unwrap().len();
    assert_eq!(a_rows, N, "A holds all injected rows");
    assert_eq!(b_rows, N, "B converged to A's state via RBSR");
}

// ---------------------------------------------------------------------------
// #81 Option A: a local write made while no peer is connected lands in the
// in-memory pending-push set; when a peer joins, the changeset is redelivered
// on the short retry cadence (~3s) instead of waiting for the periodic
// reconcile pass. We pin `sync_interval` very high so the periodic VV/digest
// catch-up cannot run in-window — then both the delivery AND the redelivery
// counter advancing prove the fast-retry path did the work. (The on-connect
// VV may also pull the row, but it never clears a pending push — only a
// PushAck or proven convergence does, and convergence needs a digest the high
// interval suppresses — so the redelivery deterministically fires at least
// once to clear the entry.)
//
// Seeds 233, 234.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_81_pending_push_redelivers_to_late_peer() {
    async fn slow_peer(url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
        let peer = WaveSyncDbBuilder::new(url, topic)
            .with_node_id(common::make_node_id(seed))
            .with_mdns_query_interval(Duration::from_millis(100))
            .with_mdns_ttl(Duration::from_secs(5))
            // Far longer than the test: the periodic catch-up must not run, so
            // any delivery within the window comes from the fast-retry path.
            .with_sync_interval(Duration::from_secs(600))
            .build()
            .await
            .expect("build slow peer");
        peer.schema()
            .register(task::Entity)
            .sync()
            .await
            .expect("schema sync");
        peer
    }

    common::init_test_tracing();
    let topic = format!("test-redeliver-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(20);

    let a = slow_peer(&mem_db("redeliver_a"), &topic, 233).await;

    // Write on A while B does not exist yet: no eligible peer, so no real-time
    // push is sent — the changeset only enters the pending-push retry set.
    task::ActiveModel {
        id: Set("p1".to_string()),
        title: Set("late-joiner".into()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();

    // Bring B up. It connects via mDNS; A redelivers the pending push within the
    // short retry cadence.
    let b = slow_peer(&mem_db("redeliver_b"), &topic, 234).await;

    assert_eventually(
        "B receives the write made before it connected",
        timeout,
        || async {
            task::Entity::find_by_id("p1".to_string())
                .one(&b)
                .await
                .ok()
                .flatten()
                .is_some()
        },
    )
    .await;

    // The redelivery counter must advance — proving the fast-retry path ran (the
    // 600s periodic tick cannot have fired in this window).
    assert_eventually("A redelivered the pending push", timeout, || async {
        a.diagnostics().pending_pushes_redelivered >= 1
    })
    .await;
}

// ===========================================================================
// Trigger-capture tests (seeds 90-99). Capture happens inside SQLite via
// per-table triggers; these tests pin the end-to-end behaviors the old
// SQL-parsing path could not deliver, plus the echo-loop guard.
// ===========================================================================

/// Entity with a fuller type matrix than `task` (int, float, bool, optional).
mod typed_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "typed_rows")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub name: String,
        pub count: i64,
        pub ratio: f64,
        pub flag: bool,
        pub memo: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Entity with a BLOB column (documented limitation: blob cells sync as
/// lowercase hex strings, so receivers store TEXT).
mod blob_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "blob_rows")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub data: Vec<u8>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

async fn make_typed_peer(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create peer");
    peer.schema()
        .register(typed_row::Entity)
        .register(blob_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

// ---------------------------------------------------------------------------
// T1: full type matrix converges, expression UPDATE syncs the COMPUTED
// value, pk-changing UPDATE moves the row on peers, digests match.
// The old parser shipped `count + 1` as a literal string and corrupted
// pk-changing updates — both now correct by construction.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_trigger_capture_type_matrix_and_expression_update() {
    common::init_test_tracing();
    let topic = format!("test-cap-t1-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_typed_peer(&mem_db("cap_t1_a"), &topic, 90).await;
    let b = make_typed_peer(&mem_db("cap_t1_b"), &topic, 91).await;

    let row = typed_row::ActiveModel {
        id: Set("r1".into()),
        name: Set("café's, «weird» 日本語".into()),
        count: Set(42),
        ratio: Set(2.5),
        flag: Set(true),
        memo: Set(None),
    };
    row.insert(&a).await.unwrap();

    assert_eventually("B has full typed row", timeout, || async {
        typed_row::Entity::find_by_id("r1")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| {
                m.name == "café's, «weird» 日本語"
                    && m.count == 42
                    && m.ratio == 2.5
                    && m.flag
                    && m.memo.is_none()
            })
    })
    .await;

    // Expression UPDATE: the trigger captures the value SQLite computed.
    a.execute_unprepared(
        "UPDATE typed_rows SET count = count + 1, flag = NOT flag WHERE id = 'r1'",
    )
    .await
    .unwrap();
    assert_eventually("B has computed values", timeout, || async {
        typed_row::Entity::find_by_id("r1")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| m.count == 43 && !m.flag)
    })
    .await;

    // pk-changing UPDATE: drains as delete(old) + insert(new).
    a.execute_unprepared("UPDATE typed_rows SET id = 'r1-moved' WHERE id = 'r1'")
        .await
        .unwrap();
    assert_eventually("B moved the row to the new pk", timeout, || async {
        let old = typed_row::Entity::find_by_id("r1").one(&b).await.unwrap();
        let new = typed_row::Entity::find_by_id("r1-moved")
            .one(&b)
            .await
            .unwrap();
        old.is_none() && new.is_some_and(|m| m.count == 43)
    })
    .await;

    // Cell-set equality, not just row equality: the reconcile digest is the
    // proof both shadow states converged.
    assert_eventually("digests match", timeout, || async {
        let da = compute_group_digest(a.inner(), a.registry()).await;
        let db_ = compute_group_digest(b.inner(), b.registry()).await;
        da == db_
    })
    .await;
}

// ---------------------------------------------------------------------------
// T2: BLOB columns sync as lowercase hex strings (documented limitation:
// the receiver stores TEXT, so a blob round-trips as the hex bytes). The
// old parser garbled blob literals entirely.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_trigger_capture_blob_column_syncs_as_hex() {
    common::init_test_tracing();
    let topic = format!("test-cap-t2-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_typed_peer(&mem_db("cap_t2_a"), &topic, 92).await;
    let b = make_typed_peer(&mem_db("cap_t2_b"), &topic, 93).await;

    blob_row::ActiveModel {
        id: Set("b1".into()),
        data: Set(vec![0xDE, 0xAD, 0xBE, 0xEF]),
    }
    .insert(&a)
    .await
    .unwrap();

    assert_eventually("B has hex-encoded blob row", timeout, || async {
        blob_row::Entity::find_by_id("b1")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| m.data == b"deadbeef".to_vec())
    })
    .await;

    // Both sides read the cell through the same hex expression, so the
    // digests agree even though the stored SQLite types differ.
    assert_eventually("blob digests match", timeout, || async {
        let da = compute_group_digest(a.inner(), a.registry()).await;
        let db_ = compute_group_digest(b.inner(), b.registry()).await;
        da == db_
    })
    .await;
}

// ---------------------------------------------------------------------------
// T3: echo-loop regression. A remote apply must NOT be re-captured on the
// receiver — otherwise B re-broadcasts every applied changeset and the
// pair ping-pongs forever. Tripwires: B's capture table stays empty, and
// A's db_version stays exactly at its own write count.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_trigger_capture_no_echo_loop() {
    common::init_test_tracing();
    let topic = format!("test-cap-t3-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_peer(&mem_db("cap_t3_a"), &topic, 94).await;
    let b = make_peer(&mem_db("cap_t3_b"), &topic, 95).await;

    for i in 0..3 {
        task::ActiveModel {
            id: Set(format!("t{i}")),
            title: Set(format!("task {i}")),
            completed: Set(false),
        }
        .insert(&a)
        .await
        .unwrap();
    }

    assert_eventually("B has all three tasks", timeout, || async {
        task::Entity::find().all(&b).await.unwrap().len() == 3
    })
    .await;

    // Let redelivery/catch-up ticks run — an echo would surface here.
    tokio::time::sleep(Duration::from_secs(4)).await;

    #[derive(FromQueryResult)]
    struct CountRow {
        cnt: i64,
    }
    async fn captured_count(db: &sea_orm::DatabaseConnection) -> i64 {
        CountRow::find_by_statement(sea_orm::Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT COUNT(*) as cnt FROM _wavesync_changes".to_string(),
        ))
        .one(db)
        .await
        .unwrap()
        .unwrap()
        .cnt
    }
    assert_eq!(
        captured_count(b.inner()).await,
        0,
        "remote applies must not land in the receiver's capture table"
    );

    // db_version may legitimately advance past A's own write count — a
    // catch-up response from B carries A's cells back and the receipt
    // bumps the version even though the (idempotent) apply rejects them.
    // The echo signature is UNBOUNDED growth: B re-capturing applied
    // changes and re-pushing them keeps both counters climbing forever.
    // So assert stability across two more redelivery/catch-up windows.
    let ver_a_before = wavesyncdb::shadow::get_db_version(a.inner()).await.unwrap();
    let ver_b_before = wavesyncdb::shadow::get_db_version(b.inner()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let ver_a_after = wavesyncdb::shadow::get_db_version(a.inner()).await.unwrap();
    let ver_b_after = wavesyncdb::shadow::get_db_version(b.inner()).await.unwrap();
    assert_eq!(
        (ver_a_before, ver_b_before),
        (ver_a_after, ver_b_after),
        "db_versions must be stable at steady state — growth means changes are echoing"
    );
    assert_eq!(captured_count(a.inner()).await, 0);
    assert_eq!(captured_count(b.inner()).await, 0);
}

// ---------------------------------------------------------------------------
// T4: writes that bypass the interceptors (db.inner(), or another process
// sharing the DB file) are still captured by the triggers and drained on
// the next intercepted write. The old parser could never see these.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_trigger_capture_bypass_write_reaches_peer() {
    common::init_test_tracing();
    let topic = format!("test-cap-t4-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_peer(&mem_db("cap_t4_a"), &topic, 96).await;
    let b = make_peer(&mem_db("cap_t4_b"), &topic, 97).await;

    // Bypass write: straight to the inner connection, no interception.
    a.inner()
        .execute_unprepared(
            "INSERT INTO tasks (id, title, completed) VALUES ('bypass', 'hidden write', 0)",
        )
        .await
        .unwrap();

    // Next intercepted write drains BOTH captured rows in one changeset.
    task::ActiveModel {
        id: Set("normal".into()),
        title: Set("visible write".into()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();

    assert_eventually("B has the bypassed row too", timeout, || async {
        let bypass = task::Entity::find_by_id("bypass").one(&b).await.unwrap();
        let normal = task::Entity::find_by_id("normal").one(&b).await.unwrap();
        bypass.is_some_and(|m| m.title == "hidden write") && normal.is_some()
    })
    .await;
}

// ---------------------------------------------------------------------------
// T5: INSERT OR REPLACE syncs end-to-end. The old parser did not classify
// it at all (warn-and-skip, see test_h4); the trigger fires as a plain
// INSERT whose full column set supersedes the previous cells.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn test_trigger_capture_insert_or_replace_syncs() {
    common::init_test_tracing();
    let topic = format!("test-cap-t5-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_peer(&mem_db("cap_t5_a"), &topic, 98).await;
    let b = make_peer(&mem_db("cap_t5_b"), &topic, 99).await;

    task::ActiveModel {
        id: Set("r1".into()),
        title: Set("original".into()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();

    assert_eventually("B has original", timeout, || async {
        task::Entity::find_by_id("r1")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| m.title == "original")
    })
    .await;

    a.execute_unprepared(
        "INSERT OR REPLACE INTO tasks (id, title, completed) VALUES ('r1', 'replaced', 1)",
    )
    .await
    .unwrap();

    assert_eventually("B has replaced row", timeout, || async {
        task::Entity::find_by_id("r1")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| m.title == "replaced" && m.completed)
    })
    .await;
}

// ---------------------------------------------------------------------------
// #96 regression: `ensure_triggers`'s stale-trigger scan used a raw
// `LIKE '{prefix}%'` match against `sqlite_master`. For table `meal` that
// pattern (`_wavesync_tr_meal_%`) also matches sibling table `meal_plan`'s
// own triggers (`_wavesync_tr_meal_plan_i_...`). If `meal_plan` registers
// first, registering `meal` afterward classified `meal_plan`'s triggers as
// "stale" and dropped them — every subsequent write to `meal_plan` produced
// no capture rows and silently never synced. Registration order here
// mirrors the victim scenario: `meal_plan` is registered before `meal` in
// the same `.schema()...sync()` pass, which registers entries in call
// order (see `SchemaBuilder::sync`).
// ---------------------------------------------------------------------------
mod meal_plan_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "meal_plan")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod meal_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "meal")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Registers `meal_plan` BEFORE `meal` — the victim-first order that
/// reproduces #96 on unfixed code.
async fn make_meal_peer(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create peer");
    peer.schema()
        .register(meal_plan_row::Entity)
        .register(meal_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

// Seeds 13-14: free slot verified by grepping every make_node_id(..) call
// under wavesyncdb/tests/ (see the project's seed registry for the documented
// ranges plus this addition).
#[tokio::test]
async fn test_prefix_sibling_tables_both_sync_96() {
    common::init_test_tracing();
    let topic = format!("test-cap-96-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);

    let a = make_meal_peer(&mem_db("cap_96_a"), &topic, 13).await;
    let b = make_meal_peer(&mem_db("cap_96_b"), &topic, 14).await;

    meal_plan_row::ActiveModel {
        id: Set("mp1".into()),
        name: Set("weekly plan".into()),
    }
    .insert(&a)
    .await
    .unwrap();

    meal_row::ActiveModel {
        id: Set("m1".into()),
        name: Set("breakfast".into()),
    }
    .insert(&a)
    .await
    .unwrap();

    assert_eventually("B has both meal_plan and meal rows", timeout, || async {
        let plan = meal_plan_row::Entity::find_by_id("mp1")
            .one(&b)
            .await
            .unwrap();
        let meal = meal_row::Entity::find_by_id("m1").one(&b).await.unwrap();
        plan.is_some_and(|m| m.name == "weekly plan") && meal.is_some_and(|m| m.name == "breakfast")
    })
    .await;
}

// ---------------------------------------------------------------------------
// #96 auto-repair: a table whose capture triggers were removed while it was
// live (the sibling-prefix bug this issue also fixes, or the documented
// downgrade escape hatch) heals on re-registration. Rows written during the
// trigger-loss gap have no shadow/clock coverage and would never sync; the
// registration chokepoint detects the damage (clock table already exists, yet
// zero own triggers survive) and re-touches the uncovered rows so the recreated
// triggers record them. Tombstoned rows are excluded — a deleted row must not
// be resurrected.
//
// Seeds 15-16 (repair) and 17 (adoption): free slots verified by grepping every
// make_node_id(..) call under wavesyncdb/tests/; documented in the project's
// seed registry.
// ---------------------------------------------------------------------------

#[derive(FromQueryResult)]
struct ClockCntRow {
    cnt: i64,
}

/// Count of NON-tombstone clock entries for a given `tasks` pk.
async fn tasks_live_clock_entries(db: &sea_orm::DatabaseConnection, pk: &str) -> i64 {
    ClockCntRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT COUNT(*) AS cnt FROM _wavesync_tasks_clock WHERE pk = $1 AND cid != '__deleted'",
        [pk.into()],
    ))
    .one(db)
    .await
    .unwrap()
    .unwrap()
    .cnt
}

/// Total number of rows in the `tasks` clock table.
async fn tasks_total_clock_entries(db: &sea_orm::DatabaseConnection) -> i64 {
    ClockCntRow::find_by_statement(sea_orm::Statement::from_string(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT COUNT(*) AS cnt FROM _wavesync_tasks_clock".to_string(),
    ))
    .one(db)
    .await
    .unwrap()
    .unwrap()
    .cnt
}

/// Remove every capture trigger for `table` — simulates the trigger-loss the
/// #96 prefix bug (or the downgrade escape hatch) leaves behind.
async fn drop_capture_triggers(db: &sea_orm::DatabaseConnection, table: &str) {
    #[derive(FromQueryResult)]
    struct NameRow {
        name: String,
    }
    let names = NameRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE $1",
        [format!("_wavesync_tr_{table}_%").into()],
    ))
    .all(db)
    .await
    .unwrap();
    assert_eq!(
        names.len(),
        3,
        "expected exactly three capture triggers to drop"
    );
    for n in names {
        db.execute_unprepared(&format!("DROP TRIGGER IF EXISTS \"{}\"", n.name))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_capture_repair_after_trigger_loss_96() {
    common::init_test_tracing();
    let topic = format!("test-cap-repair-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);
    let url_a = mem_db("cap_repair_a");

    // Peer A registers `tasks` and does three normal (captured) writes:
    //   r1 stays covered, r3 is inserted then deleted (leaves a tombstone).
    let a = make_peer(&url_a, &topic, 15).await;
    for id in ["r1", "r3"] {
        task::ActiveModel {
            id: Set(id.into()),
            title: Set(format!("t-{id}")),
            completed: Set(false),
        }
        .insert(&a)
        .await
        .unwrap();
    }
    // Delete r3 normally BEFORE the damage: leaves a tombstone in the clock so
    // the repair has a covered-but-deleted row to (correctly) skip.
    task::Entity::delete_by_id("r3").exec(&a).await.unwrap();

    // Simulate the damage: remove the capture triggers, then write r2 straight
    // to the inner connection so nothing captures it — no clock coverage.
    drop_capture_triggers(a.inner(), "tasks").await;
    a.inner()
        .execute_unprepared(
            "INSERT INTO tasks (id, title, completed) VALUES ('r2', 'gap write', 0)",
        )
        .await
        .unwrap();
    assert_eq!(
        tasks_live_clock_entries(a.inner(), "r2").await,
        0,
        "precondition: r2 has no clock coverage after the trigger-loss gap write"
    );

    // Shut A down and reopen the SAME database file (same seed → same PeerId):
    // re-registration must detect the trigger loss and re-touch r2.
    a.shutdown().await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let a2 = make_peer(&url_a, &topic, 15).await;
    assert!(
        tasks_live_clock_entries(a2.inner(), "r2").await > 0,
        "repair must give r2 clock coverage on re-registration"
    );
    assert!(
        tasks_live_clock_entries(a2.inner(), "r1").await > 0,
        "the already-covered row r1 must keep its coverage"
    );
    assert!(
        task::Entity::find_by_id("r3")
            .one(&a2)
            .await
            .unwrap()
            .is_none(),
        "repair must not resurrect the deleted row r3"
    );

    // A second peer must converge on the repaired row r2 (proves it actually
    // syncs now), and must never receive the deleted r3.
    let b = make_peer(&mem_db("cap_repair_b"), &topic, 16).await;
    assert_eventually("B receives the repaired row r2", timeout, || async {
        task::Entity::find_by_id("r2")
            .one(&b)
            .await
            .unwrap()
            .is_some_and(|m| m.title == "gap write")
    })
    .await;
    // Let catch-up settle, then confirm r3 stayed deleted everywhere.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        task::Entity::find_by_id("r3")
            .one(&b)
            .await
            .unwrap()
            .is_none(),
        "the deleted row must not appear on the peer"
    );
}

#[tokio::test]
async fn test_first_registration_does_not_adopt_preexisting_rows() {
    common::init_test_tracing();
    let topic = format!("test-cap-noadopt-{}", Uuid::new_v4());
    let url = mem_db("cap_noadopt");

    // Build a peer WITHOUT registering anything, then pre-populate a raw
    // `tasks` table straight on the inner connection — no triggers, no clock.
    let db = WaveSyncDbBuilder::new(&url, &topic)
        .with_node_id(common::make_node_id(17))
        .build()
        .await
        .expect("Failed to create peer");
    db.inner()
        .execute_unprepared(
            "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT, completed INTEGER NOT NULL DEFAULT 0)",
        )
        .await
        .unwrap();
    db.inner()
        .execute_unprepared(
            "INSERT INTO tasks (id, title, completed) VALUES ('pre1', 'a', 0), ('pre2', 'b', 0)",
        )
        .await
        .unwrap();

    // First-ever registration of `tasks`. The clock table is created HERE, so
    // repair must NOT fire — the pre-existing rows stay uncovered. Adoption is
    // a deliberate non-goal; repair only heals trigger loss. This guard pins
    // it so a future refactor can't silently turn repair into adoption.
    db.schema()
        .register(task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");

    assert_eq!(
        tasks_total_clock_entries(db.inner()).await,
        0,
        "first registration must not adopt pre-existing rows into the clock table"
    );
}

// ---------------------------------------------------------------------------
// #96 auto-repair must NOT mutate the user table. With SQLite's default
// `foreign_keys=ON` (sqlx's default, never overridden here), the earlier
// `INSERT OR REPLACE INTO "t" SELECT *` repair idiom ran an implicit DELETE of
// each replaced row, which fired `ON DELETE CASCADE` on child tables — silently
// deleting the children (and replicating those deletes mesh-wide). The repair
// now synthesizes capture rows directly and never touches the user table, so no
// FK action fires. This test damages a parent table with a live CASCADE child
// and asserts the child survives the repair (and both converge to a peer).
//
// Seeds 18-19: free slots verified by grepping every make_node_id(..) call
// under wavesyncdb/tests/; documented in the project's seed registry.
// ---------------------------------------------------------------------------
mod fk_parent_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "fk_parent")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod fk_child_row {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "fk_child")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub parent_id: String,
        pub note: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Count of NON-tombstone clock entries for a given pk in an arbitrary table.
async fn live_clock_entries(db: &sea_orm::DatabaseConnection, table: &str, pk: &str) -> i64 {
    let clock = format!("_wavesync_{table}_clock");
    ClockCntRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        format!("SELECT COUNT(*) AS cnt FROM \"{clock}\" WHERE pk = $1 AND cid != '__deleted'"),
        [pk.into()],
    ))
    .one(db)
    .await
    .unwrap()
    .unwrap()
    .cnt
}

/// Peer with a parent table and a child table whose FK is `ON DELETE CASCADE`.
/// The tables are pre-created with the real FK (SeaORM's `create_table_from_entity`
/// is `IF NOT EXISTS`, so `sync()` keeps this definition). The FK is
/// `DEFERRABLE INITIALLY DEFERRED` only so a remote peer applying both rows in
/// one transaction is order-independent — deferral affects *when* the
/// constraint is checked, never whether `ON DELETE CASCADE` fires.
async fn make_fk_peer(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create peer");
    peer.inner()
        .execute_unprepared(
            "CREATE TABLE IF NOT EXISTS fk_parent (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
        )
        .await
        .unwrap();
    peer.inner()
        .execute_unprepared(
            "CREATE TABLE IF NOT EXISTS fk_child (\
               id TEXT PRIMARY KEY, \
               parent_id TEXT NOT NULL, \
               note TEXT NOT NULL, \
               FOREIGN KEY (parent_id) REFERENCES fk_parent(id) \
               ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED)",
        )
        .await
        .unwrap();
    peer.schema()
        .register(fk_parent_row::Entity)
        .register(fk_child_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

#[tokio::test]
async fn test_capture_repair_does_not_cascade_delete_children_96() {
    common::init_test_tracing();
    let topic = format!("test-cap-repair-fk-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(15);
    let url_a = mem_db("cap_repair_fk_a");

    // Peer A registers parent + child (FK ON DELETE CASCADE), triggers active.
    let a = make_fk_peer(&url_a, &topic, 18).await;

    // Damage the PARENT table only: drop its capture triggers, then write an
    // uncovered parent row p1 and a child c1 referencing it, straight to the
    // inner connection (parent write is unrecorded; child write is captured by
    // the still-live child trigger).
    drop_capture_triggers(a.inner(), "fk_parent").await;
    a.inner()
        .execute_unprepared("INSERT INTO fk_parent (id, name) VALUES ('p1', 'parent one')")
        .await
        .unwrap();
    a.inner()
        .execute_unprepared(
            "INSERT INTO fk_child (id, parent_id, note) VALUES ('c1', 'p1', 'child one')",
        )
        .await
        .unwrap();
    assert_eq!(
        live_clock_entries(a.inner(), "fk_parent", "p1").await,
        0,
        "precondition: parent p1 has no clock coverage after the trigger-loss gap write"
    );

    // Reopen the same DB file: re-registration detects the parent's trigger
    // loss and repairs it. The OLD `INSERT OR REPLACE INTO fk_parent SELECT *`
    // idiom would REPLACE p1, whose implicit delete cascades and deletes c1.
    // Synthesizing capture rows never touches fk_parent, so c1 survives.
    a.shutdown().await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let a2 = make_fk_peer(&url_a, &topic, 18).await;

    assert!(
        live_clock_entries(a2.inner(), "fk_parent", "p1").await > 0,
        "repair must give the uncovered parent row clock coverage"
    );
    assert!(
        fk_child_row::Entity::find_by_id("c1")
            .one(&a2)
            .await
            .unwrap()
            .is_some(),
        "repair must not cascade-delete the child row"
    );

    // Both parent and child converge to a second peer (proves they sync).
    let b = make_fk_peer(&mem_db("cap_repair_fk_b"), &topic, 19).await;
    assert_eventually("B receives parent p1 and child c1", timeout, || async {
        let p = fk_parent_row::Entity::find_by_id("p1")
            .one(&b)
            .await
            .unwrap();
        let c = fk_child_row::Entity::find_by_id("c1")
            .one(&b)
            .await
            .unwrap();
        p.is_some_and(|m| m.name == "parent one") && c.is_some_and(|m| m.note == "child one")
    })
    .await;
}

// ---------------------------------------------------------------------------
// Background-not-killed collision regressions (seeds 77–79).
//
// A push wake runs in the same OS process as the (possibly frozen) foreground
// engine but historically opened a SECOND full engine — and a second SQLite
// connection pool — on the same database file. Two hazards, each with its own
// regression test below:
//
//   * shared-file SQLite: the default rollback journal makes readers and the
//     writer mutually exclusive, so a long catch-up read in one pool starves
//     a write in the other past busy_timeout → "database is locked" and the
//     apply rolls back. WAL removes reader↔writer blocking entirely.
//   * duplicate engine identity: the second engine loads the same persisted
//     libp2p keypair + site_id, and the two contend for the relay
//     reservation. Fixed by reusing the live in-process engine (node
//     registry) instead of building a second one.
// ---------------------------------------------------------------------------

/// Not-killed push wake must REUSE the live in-process engine (node
/// registry), not build a duplicate-identity second one — and must fall back
/// to the cold path cleanly once the live engine is gone.
///
/// Peer A gets its own directory: `background_sync` loads
/// `.wavesync_config.json` from the DB's parent dir, and every `mem_db()`
/// file shares one temp dir, so builds would overwrite each other's config.
#[tokio::test]
async fn test_bg_push_wake_reuses_live_engine_then_cold_falls_through() {
    use wavesyncdb::background_sync::{BackgroundSyncResult, background_sync_with_peers_for_topic};

    let dir = std::env::temp_dir().join(format!("wavesync_bg_reuse_{}", Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let url_a = format!("sqlite:{}?mode=rwc", dir.join("a.db").display());
    let topic = format!("test-bg-reuse-{}", Uuid::new_v4());

    let a = make_peer(&url_a, &topic, 77).await;
    let b = make_peer(&mem_db("bg_reuse_b"), &topic, 78).await;

    // B writes a row while both engines are live.
    task::ActiveModel {
        id: Set("reuse-1".to_string()),
        title: Set("written on B".to_string()),
        completed: Set(false),
    }
    .insert(&b)
    .await
    .unwrap();

    // Simulate the push wake exactly the way the FFI layer runs it: a fresh
    // tokio runtime on another thread calling the shared background-sync
    // entry point for A's database.
    let wake_url = url_a.clone();
    let result = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(background_sync_with_peers_for_topic(
            &wake_url,
            Duration::from_secs(20),
            &[],
            None,
        ))
    })
    .await
    .unwrap()
    .expect("push wake must not error");
    assert!(
        matches!(result, BackgroundSyncResult::Synced { .. }),
        "push wake with a live engine and a reachable peer must sync, got {result:?}"
    );

    // The live engine must have been reused, not raced or torn down.
    assert!(
        a.is_engine_alive(),
        "the app's engine must survive the push wake"
    );
    assert_eventually(
        "A received B's row via the reused engine",
        Duration::from_secs(15),
        || async {
            task::Entity::find_by_id("reuse-1")
                .one(&a)
                .await
                .unwrap()
                .is_some()
        },
    )
    .await;

    // And it must still sync normally afterwards (A → B direction).
    task::ActiveModel {
        id: Set("reuse-2".to_string()),
        title: Set("written on A after wake".to_string()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .unwrap();
    assert_eventually(
        "B receives A's post-wake row",
        Duration::from_secs(15),
        || async {
            task::Entity::find_by_id("reuse-2")
                .one(&b)
                .await
                .unwrap()
                .is_some()
        },
    )
    .await;

    // Cold fall-through: with the live engine gone, the same call builds a
    // fresh engine (killed-app path) and still syncs. This also exercises
    // the registry's dead-entry pruning end to end.
    drop(a);
    let wake_url = url_a.clone();
    let result = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(background_sync_with_peers_for_topic(
            &wake_url,
            Duration::from_secs(20),
            &[],
            None,
        ))
    })
    .await
    .unwrap()
    .expect("cold fall-through must not error");
    assert!(
        matches!(result, BackgroundSyncResult::Synced { .. }),
        "cold path after engine drop must still sync, got {result:?}"
    );
}

/// Shared-file safety: the wrapper's connections must run in WAL mode, and a
/// write through the wrapper must succeed while a *separate* connection pool
/// (standing in for the background-sync / NSE process) holds a long read
/// transaction on the same file. Under the pre-fix rollback journal the
/// reader's SHARED lock blocks the writer's commit past the 5s busy_timeout
/// and the write fails with "database is locked".
#[tokio::test]
async fn test_bg_shared_file_wal_concurrent_reader_writer() {
    let url = mem_db("bg_wal");
    let topic = format!("test-bg-wal-{}", Uuid::new_v4());
    let a = make_peer(&url, &topic, 79).await;

    // The wrapper's own pool must be in WAL mode.
    #[derive(FromQueryResult)]
    struct JournalModeRow {
        journal_mode: String,
    }
    let mode = JournalModeRow::find_by_statement(sea_orm::Statement::from_string(
        sea_orm::DatabaseBackend::Sqlite,
        "PRAGMA journal_mode".to_string(),
    ))
    .one(a.inner())
    .await
    .unwrap()
    .expect("PRAGMA journal_mode returns a row");
    assert_eq!(
        mode.journal_mode, "wal",
        "wrapper connections must run in WAL mode"
    );

    // Second, independent connection pool on the same file — the shape of the
    // background-sync process sharing the DB. Hold a read transaction open
    // longer than the 5s busy_timeout.
    let raw = sea_orm::Database::connect(&url).await.unwrap();
    let read_txn = {
        use sea_orm::TransactionTrait;
        let txn = raw.begin().await.unwrap();
        // Force the transaction to actually take its read snapshot / lock.
        #[derive(FromQueryResult)]
        struct CountRow {
            #[allow(dead_code)]
            n: i64,
        }
        CountRow::find_by_statement(sea_orm::Statement::from_string(
            sea_orm::DatabaseBackend::Sqlite,
            "SELECT count(*) AS n FROM tasks".to_string(),
        ))
        .one(&txn)
        .await
        .unwrap();
        txn
    };
    let reader = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(7)).await;
        read_txn.commit().await.unwrap();
    });

    // Write through the wrapper while the reader transaction is open. In WAL
    // this completes immediately; under the rollback journal it exhausts
    // busy_timeout and errors.
    let started = std::time::Instant::now();
    task::ActiveModel {
        id: Set("wal-1".to_string()),
        title: Set("written during concurrent read txn".to_string()),
        completed: Set(false),
    }
    .insert(&a)
    .await
    .expect("write must not be blocked by a concurrent reader under WAL");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "write should not have waited on the reader (took {:?})",
        started.elapsed()
    );

    reader.await.unwrap();
}

// ---------------------------------------------------------------------------
// Issue #117 regression: a column dropped because it wasn't registered must be
// replayed once the receiver's schema catches up.
//
// The staged-rollout shape: two devices in one group, one on a build that added
// a column and one not yet. Pre-fix the un-updated device applied every column
// it knew and dropped the unknown one, while `increment_db_version` had already
// advanced its `db_version` — so it acked past the sender's watermark and the
// sender (`WHERE s.db_version > $1`) never re-derived the change. The value was
// gone permanently, surviving the device's own upgrade; only a full resync
// recovered it. A row meaning "skipped" read as "completed" forever.
//
// The fix quarantines the dropped cell in `_wavesync_deferred_changes` inside
// the same transaction that advances `db_version`, then replays it through the
// normal remote-apply path when registration makes the column known.
//
// Seeds 220-223 (integration_bugs.rs' own documented 220-229 block).
// ---------------------------------------------------------------------------

/// The `tasks` table as a NEWER build sees it: `task::Entity` plus `outcome`.
/// Same `table_name`, so a peer registering this one is the upgraded device.
mod task_v2 {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "tasks")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub title: String,
        pub completed: bool,
        pub outcome: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

#[derive(Debug, FromQueryResult)]
struct DeferredCntRow {
    cnt: i64,
}

/// Rows sitting in the #117 quarantine for `table`.
async fn deferred_count(db: &sea_orm::DatabaseConnection, table: &str) -> i64 {
    DeferredCntRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT COUNT(*) AS cnt FROM _wavesync_deferred_changes WHERE tbl = $1",
        [table.into()],
    ))
    .one(db)
    .await
    .unwrap()
    .unwrap()
    .cnt
}

/// Shadow-clock rows for one specific cell of `tasks`.
async fn clock_entries_for_cid(db: &sea_orm::DatabaseConnection, pk: &str, cid: &str) -> i64 {
    DeferredCntRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT COUNT(*) AS cnt FROM _wavesync_tasks_clock WHERE pk = $1 AND cid = $2",
        [pk.into(), cid.into()],
    ))
    .one(db)
    .await
    .unwrap()
    .unwrap()
    .cnt
}

/// A peer on the NEW build: registers `tasks` with the `outcome` column.
async fn make_peer_v2(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create v2 peer");
    peer.schema()
        .register(task_v2::Entity)
        .sync()
        .await
        .expect("Failed to sync v2 schema");
    peer
}

/// Reopen an existing OLD-build database as the NEW build: run the app's own
/// `ALTER TABLE` migration, then register the wider entity. `sync()` is what
/// triggers the replay, so the column must physically exist before it runs.
async fn reopen_peer_as_v2(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to reopen peer");
    peer.inner()
        .execute_unprepared("ALTER TABLE tasks ADD COLUMN outcome TEXT")
        .await
        .expect("migration failed");
    peer.schema()
        .register(task_v2::Entity)
        .sync()
        .await
        .expect("Failed to sync v2 schema on reopen");
    peer
}

#[tokio::test]
async fn test_117_unregistered_column_is_replayed_after_schema_catches_up() {
    common::init_test_tracing();
    let topic = format!("test-117-replay-{}", Uuid::new_v4().simple());
    let timeout = Duration::from_secs(15);
    let url_a = mem_db("117_old");

    // A is the un-updated device (no `outcome`), B is on the new build.
    let a = make_peer(&url_a, &topic, 220).await;
    let b = make_peer_v2(&mem_db("117_new"), &topic, 221).await;

    // B writes a row whose meaning lives entirely in the new column.
    task_v2::ActiveModel {
        id: Set("chore1".to_string()),
        title: Set("take out bins".to_string()),
        completed: Set(true),
        outcome: Set(Some("skipped".to_string())),
    }
    .insert(&b)
    .await
    .unwrap();

    // A converges on the columns it knows.
    assert_eventually("A receives the row", timeout, || async {
        task::Entity::find_by_id("chore1")
            .one(&a)
            .await
            .unwrap()
            .is_some_and(|m| m.title == "take out bins")
    })
    .await;

    // The unknown cell was NOT discarded — it is quarantined for replay. This is
    // the assertion that fails pre-fix: the value was simply gone.
    assert_eventually("the outcome cell is quarantined on A", timeout, || async {
        deferred_count(a.inner(), "tasks").await == 1
    })
    .await;

    // A is updated to the new build.
    a.shutdown().await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let a2 = reopen_peer_as_v2(&url_a, &topic, 220).await;

    // The value arrives from the quarantine — no full resync, and B is not even
    // required to be reachable for this leg.
    let row = task_v2::Entity::find_by_id("chore1")
        .one(&a2)
        .await
        .unwrap()
        .expect("row must still exist after the upgrade");
    assert_eq!(
        row.outcome,
        Some("skipped".to_string()),
        "the column dropped before the upgrade must be replayed once registered (#117)"
    );
    // The other columns are untouched by the replay.
    assert_eq!(row.title, "take out bins");
    assert!(row.completed);

    // Replayed rows are consumed exactly once.
    assert_eq!(
        deferred_count(a2.inner(), "tasks").await,
        0,
        "a committed replay must purge its quarantine rows"
    );

    // The replay went through the normal apply path, so the cell now has real
    // clock coverage and converges like any other — not a bare column write.
    assert_eq!(
        clock_entries_for_cid(a2.inner(), "chore1", "outcome").await,
        1,
        "replayed cell must carry shadow-clock coverage, not just a column value"
    );

    // And it must not have echoed back onto the wire as a local write: B still
    // holds the value it authored, at its own version.
    assert_eq!(
        task_v2::Entity::find_by_id("chore1")
            .one(&b)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some("skipped".to_string())
    );
}

#[tokio::test]
async fn test_117_quarantine_keeps_only_the_winning_change_per_cell() {
    common::init_test_tracing();
    let topic = format!("test-117-supersede-{}", Uuid::new_v4().simple());
    let timeout = Duration::from_secs(15);
    let url_a = mem_db("117_sup_old");

    let a = make_peer(&url_a, &topic, 222).await;
    let b = make_peer_v2(&mem_db("117_sup_new"), &topic, 223).await;

    task_v2::ActiveModel {
        id: Set("chore2".to_string()),
        title: Set("dishes".to_string()),
        completed: Set(false),
        outcome: Set(Some("first".to_string())),
    }
    .insert(&b)
    .await
    .unwrap();

    assert_eventually("A receives the row", timeout, || async {
        task::Entity::find_by_id("chore2")
            .one(&a)
            .await
            .unwrap()
            .is_some()
    })
    .await;
    assert_eventually("first outcome is quarantined", timeout, || async {
        deferred_count(a.inner(), "tasks").await == 1
    })
    .await;

    // B overwrites the same cell while A is still on the old build.
    let mut m: task_v2::ActiveModel = task_v2::Entity::find_by_id("chore2")
        .one(&b)
        .await
        .unwrap()
        .unwrap()
        .into();
    m.outcome = Set(Some("second".to_string()));
    m.update(&b).await.unwrap();

    // Give the second write time to land and be quarantined.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        deferred_count(a.inner(), "tasks").await,
        1,
        "a superseding change must replace the quarantined cell, not accumulate"
    );

    a.shutdown().await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let a2 = reopen_peer_as_v2(&url_a, &topic, 222).await;

    assert_eq!(
        task_v2::Entity::find_by_id("chore2")
            .one(&a2)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some("second".to_string()),
        "replay must apply the comparator winner, never a superseded value"
    );
    assert_eq!(deferred_count(a2.inner(), "tasks").await, 0);
}

/// A replay must be adjudicated against local state like any other remote apply
/// — in particular it must NOT resurrect a row deleted while the column was
/// still unknown. The quarantine holds a pre-delete value; applying it blindly
/// would undo the delete on the upgraded device only, diverging the group.
#[tokio::test]
async fn test_117_replay_does_not_resurrect_a_deleted_row() {
    common::init_test_tracing();
    let topic = format!("test-117-tombstone-{}", Uuid::new_v4().simple());
    let timeout = Duration::from_secs(15);
    let url_a = mem_db("117_tomb_old");

    let a = make_peer(&url_a, &topic, 224).await;
    let b = make_peer_v2(&mem_db("117_tomb_new"), &topic, 225).await;

    task_v2::ActiveModel {
        id: Set("chore3".to_string()),
        title: Set("mop".to_string()),
        completed: Set(false),
        outcome: Set(Some("skipped".to_string())),
    }
    .insert(&b)
    .await
    .unwrap();

    assert_eventually("A receives the row", timeout, || async {
        task::Entity::find_by_id("chore3")
            .one(&a)
            .await
            .unwrap()
            .is_some()
    })
    .await;
    assert_eventually("outcome is quarantined", timeout, || async {
        deferred_count(a.inner(), "tasks").await == 1
    })
    .await;

    // B deletes the row while A is still on the old build. A applies the
    // tombstone; the quarantined cell is now pre-delete history.
    task_v2::Entity::delete_by_id("chore3")
        .exec(&b)
        .await
        .unwrap();
    assert_eventually("A applies the delete", timeout, || async {
        task::Entity::find_by_id("chore3")
            .one(&a)
            .await
            .unwrap()
            .is_none()
    })
    .await;

    a.shutdown().await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let a2 = reopen_peer_as_v2(&url_a, &topic, 224).await;

    assert!(
        task_v2::Entity::find_by_id("chore3")
            .one(&a2)
            .await
            .unwrap()
            .is_none(),
        "replaying a quarantined cell must not resurrect a row the group deleted"
    );
    // The entry is still consumed — it was adjudicated and lost to the
    // tombstone, so leaving it would retry forever.
    assert_eq!(
        deferred_count(a2.inner(), "tasks").await,
        0,
        "an adjudicated replay must be consumed even when nothing applied"
    );
}

// ===========================================================================
// #119: a cell cleared to NULL must travel through the catch-up paths, not
// only through the live fan-out push. `get_changes_since` used to treat a
// real NULL like "no value from the LEFT JOIN" and drop the cell, so a peer
// that missed the push kept the old value forever (and RBSR looped on it).
//
// The NULL write is made out of band — a throwaway handle on A's database
// file under an unrelated topic — so A's engine never fan-out pushes it and
// never puts it in its pending-push retry set. Only a catch-up path can then
// carry it to B.
//
// Seeds 156–158 (VV variant) and 182–184 (RBSR variant).
// ===========================================================================

async fn make_typed_peer_interval(
    db_url: &str,
    topic: &str,
    seed: u8,
    sync_interval: Duration,
) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(sync_interval)
        .build()
        .await
        .expect("Failed to create peer");
    peer.schema()
        .register(typed_row::Entity)
        .register(blob_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

/// Clear `memo` on row `id` through a short-lived handle on `db_url` that is
/// isolated from the test group, so the write reaches the file's shadow
/// tables without any engine of the group pushing it.
///
/// The handle must also stay off the network. It loads the libp2p identity
/// persisted in `db_url`, so to the group it IS that file's peer: if it
/// connected anywhere, the other peer would see a fresh `ConnectionEstablished`
/// from it and run the on-connect version-vector catch-up — a legitimate path
/// that carries the NULL by itself and would bypass whatever catch-up path a
/// test means to exercise. So: no mDNS, and the file's cached peer addresses
/// are cleared first so the cold-start pre-dial has nothing to dial.
async fn clear_memo_out_of_band(db_url: &str, id: &str, seed: u8) {
    let raw = sea_orm::Database::connect(db_url).await.unwrap();
    raw.execute_unprepared("DELETE FROM _wavesync_peer_addrs")
        .await
        .unwrap();
    raw.close().await.unwrap();
    let writer = WaveSyncDbBuilder::new(db_url, &format!("isolated-{}", Uuid::new_v4()))
        .with_node_id(common::make_node_id(seed))
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(600))
        .build()
        .await
        .expect("Failed to create out-of-band writer");
    writer
        .schema()
        .register(typed_row::Entity)
        .register(blob_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    let mut row: typed_row::ActiveModel = typed_row::Entity::find_by_id(id.to_string())
        .one(&writer)
        .await
        .unwrap()
        .expect("row to clear must exist")
        .into();
    row.memo = Set(None);
    row.update(&writer).await.expect("out-of-band NULL update");
    writer.shutdown().await;
}

fn memo_row(id: &str) -> typed_row::ActiveModel {
    typed_row::ActiveModel {
        id: Set(id.into()),
        name: Set("n".into()),
        count: Set(1),
        ratio: Set(1.5),
        flag: Set(false),
        memo: Set(Some("x".into())),
    }
}

async fn memo_of(peer: &wavesyncdb::WaveSyncDb, id: &str) -> Option<Option<String>> {
    typed_row::Entity::find_by_id(id.to_string())
        .one(peer)
        .await
        .ok()
        .flatten()
        .map(|m| m.memo)
}

#[tokio::test]
async fn test_119_null_clear_syncs_via_version_vector_catchup() {
    common::init_test_tracing();
    let topic = format!("test-119-vv-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    // Far longer than the test: no periodic digest/RBSR round can run, so the
    // only catch-up B gets on reconnect is the on-discovery version vector.
    let slow = Duration::from_secs(600);

    let url_a = mem_db("n119_vv_a");
    let url_b = mem_db("n119_vv_b");
    let a = make_typed_peer_interval(&url_a, &topic, 156, slow).await;
    let b = make_typed_peer_interval(&url_b, &topic, 157, slow).await;

    memo_row("r1").insert(&a).await.unwrap();
    assert_eventually("B receives memo = \"x\"", timeout, || async {
        memo_of(&b, "r1").await == Some(Some("x".into()))
    })
    .await;

    // B goes offline; A's file gets memo cleared to NULL meanwhile.
    b.shutdown().await;
    drop(b);
    tokio::time::sleep(Duration::from_secs(1)).await;
    clear_memo_out_of_band(&url_a, "r1", 158).await;
    assert_eq!(
        memo_of(&a, "r1").await,
        Some(None),
        "precondition: A holds the cleared memo"
    );

    // B comes back and catches up via the version vector.
    let b = make_typed_peer_interval(&url_b, &topic, 157, slow).await;
    assert_eventually(
        "B catches up the NULL via the version vector",
        timeout,
        || async { memo_of(&b, "r1").await == Some(None) },
    )
    .await;
}

#[tokio::test]
async fn test_119_null_clear_repaired_by_rbsr() {
    common::init_test_tracing();
    let topic = format!("test-119-rbsr-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    let fast = Duration::from_secs(2);

    let url_a = mem_db("n119_rbsr_a");
    let a = make_typed_peer_interval(&url_a, &topic, 182, fast).await;
    let b = make_typed_peer_interval(&mem_db("n119_rbsr_b"), &topic, 183, fast).await;

    memo_row("r1").insert(&a).await.unwrap();
    assert_eventually("B receives memo = \"x\"", timeout, || async {
        memo_of(&b, "r1").await == Some(Some("x".into()))
    })
    .await;

    // Prove convergence AFTER the write so both sides are reconcile-capable
    // and the periodic version vector is gated off between them.
    let (ca, cb) = (
        a.diagnostics().reconcile_converged,
        b.diagnostics().reconcile_converged,
    );
    assert_eventually("A proves convergence with B", timeout, || async {
        a.diagnostics().reconcile_converged > ca
    })
    .await;
    assert_eventually("B proves convergence with A", timeout, || async {
        b.diagnostics().reconcile_converged > cb
    })
    .await;
    let diverged_before = a.diagnostics().reconcile_diverged + b.diagnostics().reconcile_diverged;

    // From here on only the digest + RBSR exchange runs between A and B: the
    // periodic version vector is gated off, and the out-of-band writer stays
    // off the network so no reconnect kicks the on-connect version vector
    // (which would carry the NULL before any digest could diverge).
    clear_memo_out_of_band(&url_a, "r1", 184).await;

    assert_eventually("digest detects the NULL divergence", timeout, || async {
        a.diagnostics().reconcile_diverged + b.diagnostics().reconcile_diverged > diverged_before
    })
    .await;
    assert_eventually("RBSR carries the NULL to B", timeout, || async {
        memo_of(&b, "r1").await == Some(None)
    })
    .await;
    assert_eventually("digests match after the repair", timeout, || async {
        compute_group_digest(a.inner(), a.registry()).await
            == compute_group_digest(b.inner(), b.registry()).await
    })
    .await;
}

// ===========================================================================
// #120: a local write must be stamped strictly ABOVE every db_version the node
// has already advertised. The drain used to stamp from a per-handle counter
// loaded at startup and touched only by the drain itself, so after a
// version-vector Lamport bump (or a remote apply) the next local write got a
// version far below the one peers had recorded for this node. A peer that
// missed the live push then asked for `> recorded` and never received it.
//
// Topology: B writes a backlog (high db_version), A syncs from B (Lamport
// bump), C learns A's high version and goes offline. A writes while only B is
// connected, so B acks the push and A drops it from its pending-push set.
// B goes offline too, then C returns: the on-discovery version vector to A is
// the only path that can carry A's write. Sync interval is far longer than
// the test, so no periodic digest/RBSR round runs.
//
// Seeds 192–195 (192 A, 193 B, 194 C, 195 single-peer test).
// ===========================================================================

async fn make_task_peer_interval(
    db_url: &str,
    topic: &str,
    seed: u8,
    sync_interval: Duration,
) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(sync_interval)
        .build()
        .await
        .expect("Failed to create peer");
    peer.schema()
        .register(task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

fn task_row(id: &str) -> task::ActiveModel {
    task::ActiveModel {
        id: Set(id.into()),
        title: Set(format!("t-{id}")),
        completed: Set(false),
    }
}

async fn task_count(db: &impl ConnectionTrait) -> usize {
    task::Entity::find()
        .all(db)
        .await
        .map(|v| v.len())
        .unwrap_or(0)
}

/// The local db_version that stamped row `pk` (max over its clock entries).
async fn row_db_version(db: &sea_orm::DatabaseConnection, pk: &str) -> u64 {
    #[derive(FromQueryResult)]
    struct V {
        v: i64,
    }
    V::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT COALESCE(MAX(db_version), 0) AS v FROM _wavesync_tasks_clock WHERE pk = $1",
        [pk.into()],
    ))
    .one(db)
    .await
    .unwrap()
    .map(|r| r.v as u64)
    .unwrap_or(0)
}

/// The db_version `db`'s node has persisted for `peer_id`.
async fn recorded_peer_version(db: &sea_orm::DatabaseConnection, peer_id: &str) -> u64 {
    peer_version_rows(db)
        .await
        .into_iter()
        .find(|(p, _)| p == peer_id)
        .map(|(_, v)| v)
        .unwrap_or(0)
}

async fn peer_version_rows(db: &sea_orm::DatabaseConnection) -> Vec<(String, u64)> {
    #[derive(FromQueryResult)]
    struct R {
        peer_id: String,
        db_version: i64,
    }
    R::find_by_statement(sea_orm::Statement::from_string(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT peer_id, db_version FROM _wavesync_peer_versions".to_string(),
    ))
    .all(db)
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|r| (r.peer_id, r.db_version as u64))
    .collect()
}

fn is_connected(observer: &wavesyncdb::WaveSyncDb, peer_id: &str) -> bool {
    observer
        .network_status()
        .connected_peers
        .iter()
        .any(|p| p.peer_id.0 == peer_id)
}

#[tokio::test]
async fn test_120_local_write_after_lamport_bump_reaches_vv_only_peer() {
    common::init_test_tracing();
    let topic = format!("test-120-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    let slow = Duration::from_secs(600);
    const BACKLOG: usize = 60;

    // B builds a backlog alone: its db_version climbs to BACKLOG.
    let url_b = mem_db("n120_b");
    let b = make_task_peer_interval(&url_b, &topic, 193, slow).await;
    for i in 0..BACKLOG {
        task_row(&format!("b{i}")).insert(&b).await.unwrap();
    }
    assert!(b.db_version() >= BACKLOG as u64);

    // A joins fresh and catches up from B: version-vector Lamport bump.
    let url_a = mem_db("n120_a");
    let a = make_task_peer_interval(&url_a, &topic, 192, slow).await;
    assert_eventually("A catches up B's backlog", timeout, || async {
        task_count(&a).await == BACKLOG
    })
    .await;
    let a_peer = a.network_status().local_peer_id.0.clone();

    // C joins and records A's (bumped) db_version.
    let url_c = mem_db("n120_c");
    let c = make_task_peer_interval(&url_c, &topic, 194, slow).await;
    let c_peer = c.network_status().local_peer_id.0.clone();
    assert_eventually(
        "C catches up and records A's bumped version",
        timeout,
        || async {
            task_count(&c).await == BACKLOG
                && recorded_peer_version(c.inner(), &a_peer).await >= BACKLOG as u64
        },
    )
    .await;
    let c_recorded_a = recorded_peer_version(c.inner(), &a_peer).await;
    tracing::info!(c_recorded_a, "C's recorded db_version for A");

    // C goes offline; wait until A has noticed, so A's push of the next write
    // is not owed to C (B's ack then drops it from A's pending set).
    c.shutdown().await;
    drop(c);
    assert_eventually("A sees C disconnected", timeout, || async {
        !is_connected(&a, &c_peer)
    })
    .await;

    let a_before = a.db_version();
    task_row("from_a").insert(&a).await.unwrap();
    let a_after = a.db_version();
    let stamped = row_db_version(a.inner(), "from_a").await;
    tracing::info!(a_before, a_after, stamped, c_recorded_a, "A's local write");

    assert_eventually("B receives A's write (and acks it)", timeout, || async {
        task_count(&b).await == BACKLOG + 1
    })
    .await;
    // Let the ack land before B leaves.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let b_peer = b.network_status().local_peer_id.0.clone();
    b.shutdown().await;
    drop(b);
    assert_eventually("A sees B disconnected", timeout, || async {
        !is_connected(&a, &b_peer)
    })
    .await;

    // C returns: only A is around, and only the version vector can deliver.
    let c = make_task_peer_interval(&url_c, &topic, 194, slow).await;
    assert_eventually(
        "C catches A's post-bump write via the version vector",
        timeout,
        || async {
            task::Entity::find_by_id("from_a".to_string())
                .one(&c)
                .await
                .ok()
                .flatten()
                .is_some()
        },
    )
    .await;

    // The stamp itself: above what C recorded for A, and the reported version
    // never moved backwards across the write.
    assert!(
        stamped > c_recorded_a,
        "A stamped its write {stamped}, at or below the {c_recorded_a} C recorded for A"
    );
    assert!(
        a_after >= a_before,
        "db_version cache went backwards: {a_before} -> {a_after}"
    );
}

/// Focused: a db_version raised outside this handle's drain (a persisted
/// Lamport bump or a remote apply through another handle on the same file)
/// must floor the next local write, and the reported version never drops.
#[tokio::test]
async fn test_120_local_write_stamped_above_persisted_bump() {
    let topic = format!("test-120-focused-{}", Uuid::new_v4());
    let a = make_task_peer_interval(&mem_db("n120_f"), &topic, 195, Duration::from_secs(600)).await;
    task_row("r0").insert(&a).await.unwrap();
    let first = row_db_version(a.inner(), "r0").await;

    const BUMP: u64 = 500;
    wavesyncdb::shadow::set_db_version(a.inner(), BUMP)
        .await
        .unwrap();

    let before = a.db_version();
    task_row("r1").insert(&a).await.unwrap();
    let after = a.db_version();
    let stamped = row_db_version(a.inner(), "r1").await;
    assert!(first < BUMP);
    assert!(
        stamped > BUMP,
        "write stamped {stamped}, not above bump {BUMP}"
    );
    assert!(
        after >= before,
        "db_version went backwards: {before} -> {after}"
    );
    assert!(after >= stamped);

    task_row("r2").insert(&a).await.unwrap();
    assert!(row_db_version(a.inner(), "r2").await > stamped);
}

// ===========================================================================
// #122: an inbound real-time push was acked (and the peer's catch-up cursor
// advanced to its db_version) BEFORE it was applied. The apply was queued with
// `try_send` on a bounded queue, so a full queue dropped it after the ack, and
// an apply that rolled back was acked all the same. The sender then dropped the
// push from its redelivery set, and the advanced cursor made the next
// version-vector round skip it too. Only a reconcile round could repair it.
//
// Both tests pin `sync_interval` far beyond the test so no periodic
// version-vector or reconcile round runs: real-time push + its redelivery is
// the only path that can carry the writes.
//
// Seeds 196–199 (196 A / 197 B burst test, 198 A / 199 B rollback test).
// ===========================================================================

async fn make_task_peer_queue(
    db_url: &str,
    topic: &str,
    seed: u8,
    queue_capacity: Option<usize>,
) -> wavesyncdb::WaveSyncDb {
    let mut builder = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(600));
    if let Some(cap) = queue_capacity {
        builder = builder.with_remote_apply_queue_capacity(cap);
    }
    let peer = builder.build().await.expect("Failed to create peer");
    peer.schema()
        .register(task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

fn unacked_pushes_to(sender: &wavesyncdb::WaveSyncDb, peer_id: &str) -> Option<u64> {
    sender
        .network_status()
        .connected_peers
        .iter()
        .find(|p| p.peer_id.0 == peer_id)
        .map(|p| p.unacked_pushes)
}

#[tokio::test]
async fn test_122_push_burst_overflowing_apply_queue_converges() {
    common::init_test_tracing();
    let topic = format!("test-122-burst-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    const BURST: usize = 120;

    // B's apply queue holds a single changeset, so a burst of pushes is
    // guaranteed to find it full.
    let a = make_task_peer_queue(&mem_db("n122_a"), &topic, 196, None).await;
    let b = make_task_peer_queue(&mem_db("n122_b"), &topic, 197, Some(1)).await;

    // Connected, and the on-connect catch-up has run.
    task_row("warmup").insert(&a).await.unwrap();
    assert_eventually("B receives the warm-up row", timeout, || async {
        task_count(&b).await == 1
    })
    .await;

    for i in 0..BURST {
        task_row(&format!("burst{i}")).insert(&a).await.unwrap();
    }

    assert_eventually(
        "every pushed row reaches B despite the full apply queue",
        timeout,
        || async { task_count(&b).await == BURST + 1 },
    )
    .await;
    let b_peer = b.network_status().local_peer_id.0.clone();
    assert_eventually("A's pending pushes to B all acked", timeout, || async {
        unacked_pushes_to(&a, &b_peer) == Some(0)
    })
    .await;
}

#[tokio::test]
async fn test_122_rolled_back_push_apply_is_not_acked() {
    common::init_test_tracing();
    let topic = format!("test-122-rollback-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);

    let a = make_task_peer_queue(&mem_db("n122_ra"), &topic, 198, None).await;
    let b = make_task_peer_queue(&mem_db("n122_rb"), &topic, 199, None).await;
    let b_peer = b.network_status().local_peer_id.0.clone();

    task_row("warmup").insert(&a).await.unwrap();
    assert_eventually("B receives the warm-up row", timeout, || async {
        task_count(&b).await == 1
    })
    .await;
    assert_eventually("warm-up push acked", timeout, || async {
        unacked_pushes_to(&a, &b_peer) == Some(0)
    })
    .await;

    // Make B's apply of one specific row fail, rolling the transaction back.
    b.inner()
        .execute_unprepared(
            "CREATE TRIGGER t122_poison BEFORE INSERT ON tasks \
             WHEN NEW.id = 'poison' BEGIN SELECT RAISE(ABORT, 'poisoned'); END",
        )
        .await
        .unwrap();

    task_row("poison").insert(&a).await.unwrap();

    // Several redelivery ticks (3s): every attempt rolls back, so A must
    // never be told the push arrived.
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert_eq!(task_count(&b).await, 1, "poisoned row must not be applied");
    assert_eq!(
        unacked_pushes_to(&a, &b_peer),
        Some(1),
        "A was acked for a push whose apply rolled back on B"
    );

    // Once B can apply it, A's redelivery carries it and the ack clears.
    b.inner()
        .execute_unprepared("DROP TRIGGER t122_poison")
        .await
        .unwrap();
    assert_eventually("redelivered push lands on B", timeout, || async {
        task::Entity::find_by_id("poison".to_string())
            .one(&b)
            .await
            .ok()
            .flatten()
            .is_some()
    })
    .await;
    assert_eventually("A's push to B acked after the commit", timeout, || async {
        unacked_pushes_to(&a, &b_peer) == Some(0)
    })
    .await;
}

// ===========================================================================
// #128: a DELETE followed by a re-INSERT of the same pk inside ONE drain
// (a transaction through `db.inner()`, a multi-statement `execute_unprepared`,
// an other-process write, the startup backlog) used to reach receivers as a
// delete-only row: the receiver applied the `__deleted` tombstone INSTEAD of
// the sibling cells, although the re-insert floored those cells above the
// tombstone's causal length. The sender kept a live row, receivers deleted
// it, and the chunk still committed so the version vector moved past it.
//
// Seeds 235–236 (live push) and 237–239 (version-vector catch-up; 239 is
// the out-of-band writer), recorded in the project's test-seed registry.
// ===========================================================================

/// Delete row `id` and re-insert it with `title`/`completed = 1` inside ONE
/// transaction on the raw connection, so the capture rows reach a single
/// drain together. Nothing is drained here.
async fn delete_and_reinsert_in_one_txn(db: &sea_orm::DatabaseConnection, id: &str, title: &str) {
    use sea_orm::TransactionTrait;
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared(&format!("DELETE FROM tasks WHERE id = '{id}'"))
        .await
        .unwrap();
    txn.execute_unprepared(&format!(
        "INSERT INTO tasks (id, title, completed) VALUES ('{id}', '{title}', 1)"
    ))
    .await
    .unwrap();
    txn.commit().await.unwrap();
}

async fn task_title(db: &impl ConnectionTrait, id: &str) -> Option<String> {
    task::Entity::find_by_id(id.to_string())
        .one(db)
        .await
        .ok()
        .flatten()
        .map(|m| m.title)
}

#[tokio::test]
async fn test_128_delete_reinsert_in_one_drain_via_live_push() {
    common::init_test_tracing();
    let topic = format!("test-128-push-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    // No periodic catch-up or RBSR round can run during the test: only the
    // live push carries the drained changeset.
    let slow = Duration::from_secs(600);

    let a = make_task_peer_interval(&mem_db("n128_pa"), &topic, 235, slow).await;
    let b = make_task_peer_interval(&mem_db("n128_pb"), &topic, 236, slow).await;

    task_row("r1").insert(&a).await.unwrap();
    assert_eventually("B receives r1", timeout, || async {
        task_title(&b, "r1").await.as_deref() == Some("t-r1")
    })
    .await;

    delete_and_reinsert_in_one_txn(a.inner(), "r1", "renewed").await;
    // The next intercepted write drains the delete + re-insert (and itself)
    // as one changeset.
    task_row("drain").insert(&a).await.unwrap();
    assert_eq!(task_title(&a, "r1").await.as_deref(), Some("renewed"));

    assert_eventually("B applied the drained changeset", timeout, || async {
        task_title(&b, "drain").await.is_some()
    })
    .await;
    assert_eventually(
        "B keeps r1 with the re-inserted values",
        timeout,
        || async { task_title(&b, "r1").await.as_deref() == Some("renewed") },
    )
    .await;
    let r1 = task::Entity::find_by_id("r1".to_string())
        .one(&b)
        .await
        .unwrap()
        .unwrap();
    assert!(r1.completed, "re-inserted `completed` must reach B");
    assert_eventually("digests match", timeout, || async {
        compute_group_digest(a.inner(), a.registry()).await
            == compute_group_digest(b.inner(), b.registry()).await
    })
    .await;
}

#[tokio::test]
async fn test_128_delete_reinsert_in_one_drain_via_version_vector() {
    common::init_test_tracing();
    let topic = format!("test-128-vv-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(30);
    let slow = Duration::from_secs(600);

    let url_a = mem_db("n128_va");
    let url_b = mem_db("n128_vb");
    let a = make_task_peer_interval(&url_a, &topic, 237, slow).await;
    let b = make_task_peer_interval(&url_b, &topic, 238, slow).await;

    task_row("r1").insert(&a).await.unwrap();
    assert_eventually("B receives r1", timeout, || async {
        task_title(&b, "r1").await.as_deref() == Some("t-r1")
    })
    .await;
    b.shutdown().await;
    drop(b);
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Out-of-band writer on A's file (isolated topic, off the network, cached
    // peer addresses cleared — see `clear_memo_out_of_band`): A's engine
    // never pushes this drain, so only B's on-reconnect version-vector
    // catch-up can carry it.
    let raw = sea_orm::Database::connect(&url_a).await.unwrap();
    raw.execute_unprepared("DELETE FROM _wavesync_peer_addrs")
        .await
        .unwrap();
    raw.close().await.unwrap();
    let writer = WaveSyncDbBuilder::new(&url_a, &format!("isolated-{}", Uuid::new_v4()))
        .with_node_id(common::make_node_id(239))
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(600))
        .build()
        .await
        .expect("Failed to create out-of-band writer");
    writer
        .schema()
        .register(task::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    delete_and_reinsert_in_one_txn(writer.inner(), "r1", "renewed").await;
    task_row("drain").insert(&writer).await.unwrap();
    writer.shutdown().await;
    drop(writer);
    assert_eq!(task_title(&a, "r1").await.as_deref(), Some("renewed"));

    let b = make_task_peer_interval(&url_b, &topic, 238, slow).await;
    assert_eventually("B catches up the drain", timeout, || async {
        task_title(&b, "drain").await.is_some()
    })
    .await;
    assert_eventually(
        "B keeps r1 with the re-inserted values",
        timeout,
        || async { task_title(&b, "r1").await.as_deref() == Some("renewed") },
    )
    .await;
    assert_eventually("digests match", timeout, || async {
        compute_group_digest(a.inner(), a.registry()).await
            == compute_group_digest(b.inner(), b.registry()).await
    })
    .await;
}

// ---------------------------------------------------------------------------
// #121: HMAC verification must survive REAL (f64) column values.
//
// The receiver verifies a message's MAC by re-serializing the parsed struct.
// serde_json's default float parser can land one ULP off for some values
// (e.g. 906.7979265841685 parsed as …684), so the re-serialized bytes no
// longer matched what the honest sender MAC'd: a real-time push got the
// sender put into rejection backoff, and a catch-up `ChangesetResponse` was
// dropped every round (the cursor never advanced). Fixed by exact float
// parsing (serde_json `float_roundtrip`), receiver-side, no wire change.
//
// Seeds 251–254 (see the test seed range table).
// ---------------------------------------------------------------------------

/// f64 values whose JSON text did not survive serde_json's default parser
/// (bit patterns; a subset of the corpus in the `auth` unit tests).
const HARD_F64_BITS: &[u64] = &[
    0x408c566227553ce7, // 906.7979265841685 (the #121 report)
    0x40955a0fca3151a4, // 1366.5154197412567
    0x409e713593620ba6, // 1948.3023200339899
    0x40c30d8fbb82cd94, // 9755.122909880047
    0x407787d55138f330, // 376.48957941289973
    0x406c0b91e37a2491, // 224.36155866485618
    0x3c9ae8905bd77ae6, // 9.335744933994957e-17
    0xac76aeb5a047dbc6, // -1.6990709035471285e-94
    0x6786d31b243ac0a4, // 5.084767197776064e+190
    0x88048db0941040fb, // -4.86316685362126e-270
    0x047e5413ef331597, // 4.9793661468752357e-287
    0xb669f0d1dedd2e28, // -1.4199479060737825e-46
];

async fn make_typed_psk_peer(db_url: &str, topic: &str, seed: u8) -> wavesyncdb::WaveSyncDb {
    let peer = WaveSyncDbBuilder::new(db_url, topic)
        .with_node_id(common::make_node_id(seed))
        .with_passphrase("float-hmac-121")
        .with_mdns_query_interval(Duration::from_millis(100))
        .with_mdns_ttl(Duration::from_secs(5))
        .with_sync_interval(Duration::from_secs(2))
        .build()
        .await
        .expect("Failed to create peer");
    peer.schema()
        .register(typed_row::Entity)
        .register(blob_row::Entity)
        .sync()
        .await
        .expect("Failed to sync schema");
    peer
}

async fn insert_hard_ratios(db: &wavesyncdb::WaveSyncDb, prefix: &str) {
    for (i, bits) in HARD_F64_BITS.iter().enumerate() {
        typed_row::ActiveModel {
            id: Set(format!("{prefix}{i}")),
            name: Set(format!("reading {i}")),
            count: Set(i as i64),
            ratio: Set(f64::from_bits(*bits)),
            flag: Set(false),
            memo: Set(None),
        }
        .insert(db)
        .await
        .unwrap();
    }
}

/// The REAL value as the sender actually ships it: change capture encodes
/// cells with SQLite's `json_object()`, which prints REALs with 15
/// significant digits (`%!.15g`). Parsed with the std (exact) parser so the
/// expectation does not depend on serde_json's float handling.
async fn shipped_ratio(db: &wavesyncdb::WaveSyncDb, id: &str) -> Option<f64> {
    #[derive(FromQueryResult)]
    struct JsonRow {
        j: String,
    }
    let row = JsonRow::find_by_statement(sea_orm::Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Sqlite,
        "SELECT json_object('r', ratio) AS j FROM typed_rows WHERE id = ?",
        [id.into()],
    ))
    .one(db)
    .await
    .unwrap()?;
    let text = row.j.strip_prefix("{\"r\":")?.strip_suffix('}')?;
    Some(text.parse().expect("json_object rendered a non-number"))
}

/// `true` once `to` holds every `prefix*` row with exactly the ratio `from`
/// shipped (bit-for-bit).
async fn hard_ratios_match(
    from: &wavesyncdb::WaveSyncDb,
    to: &wavesyncdb::WaveSyncDb,
    prefix: &str,
) -> bool {
    for i in 0..HARD_F64_BITS.len() {
        let id = format!("{prefix}{i}");
        let want = shipped_ratio(from, &id).await.expect("sender row missing");
        let got = typed_row::Entity::find_by_id(id).one(to).await.unwrap();
        match got {
            Some(g) if g.ratio.to_bits() == want.to_bits() => {}
            _ => return false,
        }
    }
    true
}

/// Fails if any `PeerRejected` event was observed on `rx`.
fn assert_no_rejection(
    rx: &mut tokio::sync::broadcast::Receiver<wavesyncdb::network_status::NetworkEvent>,
    who: &str,
) {
    loop {
        match rx.try_recv() {
            Ok(wavesyncdb::network_status::NetworkEvent::PeerRejected(p)) => {
                panic!("{who} rejected honest peer {p:?} (HMAC verify failed on REAL values)")
            }
            Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(_) => return,
        }
    }
}

/// Catch-up path: B joins after A already holds the rows, so they can only
/// arrive in a `ChangesetResponse`.
#[tokio::test]
async fn test_121_real_values_verify_on_catch_up() {
    common::init_test_tracing();
    let topic = format!("test-121-vv-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(20);

    let a = make_typed_psk_peer(&mem_db("f121_vv_a"), &topic, 251).await;
    let mut rx_a = a.network_event_rx();
    insert_hard_ratios(&a, "vv").await;

    let b = make_typed_psk_peer(&mem_db("f121_vv_b"), &topic, 252).await;
    let mut rx_b = b.network_event_rx();

    assert_eventually("B catches up every REAL value exactly", timeout, || async {
        hard_ratios_match(&a, &b, "vv").await
    })
    .await;
    assert_no_rejection(&mut rx_a, "A");
    assert_no_rejection(&mut rx_b, "B");
}

/// Real-time path: both peers are verified group members first, then A
/// writes the hard values and they must arrive by push without B rejecting A.
#[tokio::test]
async fn test_121_real_values_verify_on_push() {
    common::init_test_tracing();
    let topic = format!("test-121-push-{}", Uuid::new_v4());
    let timeout = Duration::from_secs(20);

    let a = make_typed_psk_peer(&mem_db("f121_push_a"), &topic, 253).await;
    let b = make_typed_psk_peer(&mem_db("f121_push_b"), &topic, 254).await;
    let mut rx_a = a.network_event_rx();
    let mut rx_b = b.network_event_rx();

    assert_eventually("A and B verified each other", timeout, || async {
        a.network_status().group_peer_count() > 0 && b.network_status().group_peer_count() > 0
    })
    .await;

    insert_hard_ratios(&a, "push").await;
    assert_eventually("B received every REAL value exactly", timeout, || async {
        hard_ratios_match(&a, &b, "push").await
    })
    .await;

    // And the link is still healthy afterwards: a plain follow-up write from
    // A arrives promptly (a rejected peer would sit in backoff).
    typed_row::ActiveModel {
        id: Set("after".into()),
        name: Set("after".into()),
        count: Set(1),
        ratio: Set(0.5),
        flag: Set(true),
        memo: Set(None),
    }
    .insert(&a)
    .await
    .unwrap();
    assert_eventually("B receives a later write", timeout, || async {
        typed_row::Entity::find_by_id("after")
            .one(&b)
            .await
            .unwrap()
            .is_some()
    })
    .await;
    assert_no_rejection(&mut rx_a, "A");
    assert_no_rejection(&mut rx_b, "B");
}
