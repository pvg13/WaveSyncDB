//! End-to-end through the real `wavesync-anchor` binary: two group members
//! that are never online together and have no relay converge through the
//! anchor's mailbox, finding it only through the hints it writes.

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use sea_orm::{ActiveModelTrait, EntityTrait, Set};
use wavesyncdb::{WaveSyncDb, WaveSyncDbBuilder};

mod task {
    use sea_orm::entity::prelude::*;
    use wavesyncdb_derive::SyncEntity;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, SyncEntity)]
    #[sea_orm(table_name = "anchor_tasks")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

struct Anchor(Child);

impl Drop for Anchor {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn temp(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "wavesync_anchor_test_{name}_{}",
        uuid::Uuid::new_v4()
    ))
}

async fn peer(topic: &str, hints: &str) -> WaveSyncDb {
    let url = format!("sqlite:{}?mode=rwc", temp("peer.db").display());
    let db = WaveSyncDbBuilder::new(&url, topic)
        .with_passphrase("pw")
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(2))
        .with_peer_hints(hints)
        .build()
        .await
        .expect("build peer");
    db.schema().register(task::Entity).sync().await.unwrap();
    db
}

async fn has(db: &WaveSyncDb, id: &str) -> bool {
    task::Entity::find_by_id(id.to_string())
        .one(db)
        .await
        .ok()
        .flatten()
        .is_some()
}

#[tokio::test]
async fn anchor_binary_carries_a_write_between_peers_that_never_meet() {
    let hints_file = temp("hints.txt");
    let child = Command::new(env!("CARGO_BIN_EXE_wavesync-anchor"))
        .arg("--db")
        .arg(temp("anchor.db"))
        .arg("--mailbox-db")
        .arg(temp("mailbox.db"))
        .arg("--listen-port")
        .arg("0")
        .arg("--hints-file")
        .arg(&hints_file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn wavesync-anchor");
    let _anchor = Anchor(child);

    let deadline = Instant::now() + Duration::from_secs(30);
    let hints = loop {
        if let Ok(h) = std::fs::read_to_string(&hints_file)
            && !h.is_empty()
        {
            break h;
        }
        assert!(Instant::now() < deadline, "anchor never wrote its hints");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    let topic = format!("anchor-bin-{}", uuid::Uuid::new_v4());
    let a = peer(&topic, &hints).await;
    // Give A time to connect and identify the anchor, then write.
    tokio::time::sleep(Duration::from_secs(3)).await;
    task::ActiveModel {
        id: Set("x".into()),
        title: Set("written while B is offline".into()),
    }
    .insert(&a)
    .await
    .unwrap();
    // A's append is acked within a round trip; keep A up a little longer
    // than that, then take it offline for good.
    tokio::time::sleep(Duration::from_secs(5)).await;
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;

    let b = peer(&topic, &hints).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !has(&b, "x").await {
        assert!(
            Instant::now() < deadline,
            "B never drained A's write from the anchor"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
