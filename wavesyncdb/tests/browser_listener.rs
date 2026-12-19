//! Opt-in WebRTC-direct browser listener (`with_browser_listener`).
//!
//! Single-peer tests with mDNS off and no node-id seed (the node id is the
//! persisted default), so they can't cross-discover other test files' peers.
//! The browser side of the path is covered end-to-end by the browser e2e
//! harness (`tests-e2e/web`, scenarios E and F).
#![cfg(feature = "browser-listener")]

mod common;

use std::time::Duration;

use common::mem_db;
use wavesyncdb::{WaveSyncDb, WaveSyncDbBuilder};

const TOPIC: &str = "browser-listener-test";

async fn build(db_url: &str, listener: Option<u16>) -> WaveSyncDb {
    let mut b = WaveSyncDbBuilder::new(db_url, TOPIC)
        .with_mdns_enabled(false)
        .with_sync_interval(Duration::from_secs(2));
    if let Some(port) = listener {
        b = b.with_browser_listener(port);
    }
    b.build().await.expect("build peer")
}

async fn wait_for_browser_addrs(db: &WaveSyncDb) -> Vec<String> {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let addrs = db.network_status().browser_listen_addrs;
        if !addrs.is_empty() {
            return addrs;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "browser listener never reported an address"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn certhash(addr: &str) -> String {
    let parts: Vec<&str> = addr.split('/').collect();
    let i = parts
        .iter()
        .position(|p| *p == "certhash")
        .unwrap_or_else(|| panic!("no certhash in {addr}"));
    parts[i + 1].to_string()
}

/// The listener advertises full browser dial addresses, and the certhash
/// survives a restart on the same database (the certificate is persisted),
/// so addresses browsers cached stay valid.
#[tokio::test]
async fn browser_listener_addrs_and_stable_certhash() {
    let url = mem_db("browser_listener");

    let db = build(&url, Some(0)).await;
    let addrs = wait_for_browser_addrs(&db).await;
    let peer_id = db.network_status().local_peer_id.0;
    for a in &addrs {
        assert!(a.contains("/udp/"), "{a}");
        assert!(a.contains("/webrtc-direct/certhash/"), "{a}");
        assert!(a.ends_with(&format!("/p2p/{peer_id}")), "{a}");
    }
    assert!(
        addrs.iter().any(|a| a.starts_with("/ip4/127.0.0.1/")),
        "loopback interface missing from {addrs:?}"
    );
    let hash_before = certhash(&addrs[0]);
    drop(db);
    // Let the dropped engine release its sockets.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let db = build(&url, Some(0)).await;
    let addrs = wait_for_browser_addrs(&db).await;
    assert_eq!(
        certhash(&addrs[0]),
        hash_before,
        "certhash changed across restart: {addrs:?}"
    );
    assert_eq!(db.network_status().local_peer_id.0, peer_id);
}

/// Off by default: no listener, no browser addresses.
#[tokio::test]
async fn browser_listener_off_by_default() {
    let url = mem_db("browser_listener_off");
    let db = build(&url, None).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(db.network_status().browser_listen_addrs.is_empty());
}
