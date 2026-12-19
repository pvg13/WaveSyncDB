//! Rotating relay-facing group identifiers (M2 phase 5).
//!
//! The relay sees a per-day relay id for each group instead of the stable
//! effective topic (`wavesyncdb::relay_id`). These scenarios check the
//! things that can go wrong with that:
//!
//! * R1 — peers whose clocks sit on adjacent UTC days still meet through
//!   the relay (overlap window).
//! * R2 — peers two days apart do NOT meet through the relay (negative
//!   control: the ids really rotate), and do meet once one of them crosses
//!   the day boundary at runtime (re-announce on rollover).
//! * R3 — both-offline mailbox delivery across a day boundary: entries
//!   appended under two different days are both drained by a reader that
//!   wakes on a third day. Afterwards, the relay's logs, metrics and
//!   mailbox store never contain the group's effective topic.
//! * R4 — multi-homing: two peers on different primary relays, each holding
//!   the other's primary as a secondary, a day apart, still meet (presence
//!   on the secondary uses the relay ids); neither relay's logs ever
//!   contain the group topic.
//!
//! Days are simulated with the test peer's `RELAY_PERIOD_OFFSET_DAYS` /
//! `/relay_period_offset` hook (no wall-clock waits). Setup mirrors
//! `relay_mailbox.rs`: mDNS off, port-restricted-cone NAT, so the relay is
//! the only way the peers can find each other.
//!
//! ```bash
//! ./tests-e2e/build-images.sh
//! cargo test -p wavesyncdb-e2e --test relay_rotation -- --test-threads=1 --nocapture
//! ```

use std::time::Duration;

use anyhow::{Result, bail};
use wavesyncdb::auth::GroupKey;
use wavesyncdb_e2e::{NatProfile, RelaySlot, WaveSyncE2eHarness};

const CEILING: Duration = Duration::from_secs(120);
const PUSH_BUDGET: Duration = Duration::from_secs(20);
const APPENDS_OK: (&str, &str) = ("relay_mailbox_appends_total", "outcome=\"ok\"");

fn relay_only_harness(passphrase: &str) -> WaveSyncE2eHarness {
    WaveSyncE2eHarness::new()
        .with_passphrase(passphrase)
        .without_mdns()
        .add_peer_with_nat("alice", NatProfile::PortRestrictedConeAutoNATOk)
        .add_peer_with_nat("bob", NatProfile::PortRestrictedConeAutoNATOk)
}

/// R1 — bob's clock is a day ahead of alice's. They share one presence
/// id (alice's today = bob's yesterday) and must sync via the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_one_day_skew_still_meets_via_relay() -> Result<()> {
    let harness = relay_only_harness("relay-rotation-r1")
        .with_env_for("bob", "RELAY_PERIOD_OFFSET_DAYS", "1")
        .start()
        .await?;

    harness
        .peer("alice")
        .insert_task("r1-a", "from alice", false)
        .await?;
    harness
        .peer("bob")
        .wait_for_task("r1-a", "from alice", CEILING)
        .await?;
    harness
        .peer("bob")
        .insert_task("r1-b", "from bob", false)
        .await?;
    harness
        .peer("alice")
        .wait_for_task("r1-b", "from bob", CEILING)
        .await?;
    Ok(())
}

/// R2 — two days apart: no shared id, so no relay introduction. Then bob
/// crosses back to alice's day at runtime; his engine re-announces under
/// the new day's id and the two meet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r2_two_days_apart_do_not_meet_until_rollover() -> Result<()> {
    let harness = relay_only_harness("relay-rotation-r2")
        .with_env_for("bob", "RELAY_PERIOD_OFFSET_DAYS", "2")
        .start()
        .await?;

    harness
        .peer("alice")
        .insert_task("r2-a", "from alice", false)
        .await?;
    // Negative control: 40s is far beyond the ~1-5s relay-introduced
    // convergence measured for this NAT shape.
    if harness
        .peer("bob")
        .wait_for_task("r2-a", "from alice", Duration::from_secs(40))
        .await
        .is_ok()
    {
        bail!("peers two days apart met through the relay — ids are not rotating");
    }
    assert_eq!(harness.peer("bob").connected_peer_count().await?, 0);

    // Day boundary crossed at runtime (bob's clock "corrected").
    harness.peer("bob").set_relay_period_offset(0).await?;
    harness
        .peer("bob")
        .wait_for_task("r2-a", "from alice", CEILING)
        .await?;
    Ok(())
}

/// R3 — both offline across a day boundary, then a relay-visibility audit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r3_mailbox_across_day_boundary_and_relay_never_sees_topic() -> Result<()> {
    let pass = "relay-rotation-r3";
    let harness = relay_only_harness(pass)
        .with_relay_env("MAILBOX_DB", "/data/mailbox.db")
        .start()
        .await?;

    // Warm up both directions (cursors, caches).
    harness
        .peer("alice")
        .insert_task("seed-a", "from alice", false)
        .await?;
    harness
        .peer("bob")
        .wait_for_task("seed-a", "from alice", CEILING)
        .await?;
    harness
        .peer("bob")
        .insert_task("seed-b", "from bob", false)
        .await?;
    harness
        .peer("alice")
        .wait_for_task("seed-b", "from bob", CEILING)
        .await?;

    // Reader goes dark.
    harness.peer("bob").pause().await?;
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Day d: first write, appended under d's relay id.
    let before = harness.relay_metric_value(APPENDS_OK.0, APPENDS_OK.1).await;
    harness
        .peer("alice")
        .insert_task("r3-day0", "written on day 0", false)
        .await?;
    harness
        .wait_for_relay_metric(
            APPENDS_OK.0,
            APPENDS_OK.1,
            before + 1.0,
            Duration::from_secs(15),
        )
        .await?;

    // Midnight: day d+1, second write lands in another relay log.
    harness.peer("alice").set_relay_period_offset(1).await?;
    let before = harness.relay_metric_value(APPENDS_OK.0, APPENDS_OK.1).await;
    harness
        .peer("alice")
        .insert_task("r3-day1", "written on day 1", false)
        .await?;
    harness
        .wait_for_relay_metric(
            APPENDS_OK.0,
            APPENDS_OK.1,
            before + 1.0,
            Duration::from_secs(15),
        )
        .await?;
    harness.peer("alice").pause().await?;

    // Reader wakes on day d+2 into a world with no reachable peer: both
    // rows must come from the mailbox (two different day logs).
    harness.peer("bob").unpause().await?;
    harness.peer("bob").set_relay_period_offset(2).await?;
    let outcome = harness.peer("bob").push_wake(PUSH_BUDGET).await?;
    assert_eq!(
        outcome.result, "synced",
        "wake must succeed from the mailbox alone: {outcome:?}"
    );
    for (id, title) in [
        ("r3-day0", "written on day 0"),
        ("r3-day1", "written on day 1"),
    ] {
        harness
            .peer("bob")
            .wait_for_task(id, title, Duration::from_secs(30))
            .await?;
    }
    let diags = harness.peer("bob").diagnostics().await?;
    assert!(
        diags.mailbox_entries_drained >= 2,
        "both rows must have arrived via the mailbox drain, got {diags:?}"
    );
    harness.peer("alice").unpause().await?;

    // Relay-visibility audit. The effective topic as the old scheme showed
    // it to the relay, and the shortened form the relay uses in logs and
    // metric labels.
    let key = GroupKey::from_passphrase(pass, &harness.topic);
    let topic = key.derive_topic(&harness.topic);
    let short = &topic[.."wavesync2-".len() + 10];

    let logs = harness.relay_logs().await?;
    let metrics = harness.relay_metrics_text().await?;
    let store = harness.relay_read_files("/data/mailbox.db*").await?;
    let store = String::from_utf8_lossy(&store);
    // Positive controls: each source does carry relay ids.
    assert!(
        logs.contains("wavesync2-r"),
        "relay logs carry no relay id at all — the scan below proves nothing"
    );
    assert!(
        metrics.contains("wavesync2-r"),
        "relay metrics carry no relay id at all"
    );
    assert!(
        store.contains("wavesync2-r"),
        "mailbox store carries no relay id at all"
    );
    assert!(!logs.contains(short), "relay logs contain the group topic");
    assert!(
        !metrics.contains(short),
        "relay metrics contain the group topic"
    );
    assert!(
        !store.contains(&topic),
        "mailbox store contains the group topic"
    );
    assert!(
        !store.contains(short),
        "mailbox store contains the group topic"
    );
    Ok(())
}

/// R4 — split relays (alice: relay0 primary + relay1 secondary; bob: the
/// reverse), bob a day ahead. They can only meet through a SECONDARY relay
/// introduction, so this fails unless secondaries see the same rotating
/// presence ids as primaries. Then both relays' logs are audited.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r4_secondary_relays_see_only_relay_ids() -> Result<()> {
    let pass = "relay-rotation-r4";
    let harness = WaveSyncE2eHarness::new()
        .with_passphrase(pass)
        .without_mdns()
        .with_extra_relays(1)
        .add_peer_with_relays(
            "alice",
            NatProfile::PortRestrictedConeAutoNATOk,
            vec![RelaySlot::Relay(0), RelaySlot::Relay(1)],
        )
        .add_peer_with_relays(
            "bob",
            NatProfile::PortRestrictedConeAutoNATOk,
            vec![RelaySlot::Relay(1), RelaySlot::Relay(0)],
        )
        .with_env_for("bob", "RELAY_PERIOD_OFFSET_DAYS", "1")
        .start()
        .await?;

    harness
        .peer("alice")
        .insert_task("r4-a", "from alice", false)
        .await?;
    harness
        .peer("bob")
        .wait_for_task("r4-a", "from alice", CEILING)
        .await?;
    harness
        .peer("bob")
        .insert_task("r4-b", "from bob", false)
        .await?;
    harness
        .peer("alice")
        .wait_for_task("r4-b", "from bob", CEILING)
        .await?;

    let key = GroupKey::from_passphrase(pass, &harness.topic);
    let topic = key.derive_topic(&harness.topic);
    let short = &topic[.."wavesync2-".len() + 10];
    for i in 0..2 {
        let logs = harness.relay_logs_of(i).await?;
        assert!(
            logs.contains("wavesync2-r"),
            "relay {i} logs carry no relay id at all — the scan below proves nothing"
        );
        assert!(
            !logs.contains(short),
            "relay {i} logs contain the group topic"
        );
    }
    Ok(())
}
