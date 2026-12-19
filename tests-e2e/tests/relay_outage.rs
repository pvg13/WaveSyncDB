//! Relay as a single point of failure (M2 phase 0).
//!
//! The relay should be an accelerator, not the thing sync stands on. These
//! scenarios measure what happens to two (or three) group members when the
//! relay dies, is redeployed with a new key, or when members end up on
//! different relays. Each scenario asserts the DESIRED outcome; the ones
//! that fail today are `#[ignore]`d with the M2 phase item expected to fix
//! them, so the default suite stays green while `--include-ignored` records
//! the baseline.
//!
//! Every scenario runs `without_mdns()`: the peers share one Docker bridge,
//! and LAN discovery would otherwise reconnect them and mask the result.
//!
//! Each scenario prints a per-phase table and appends it to
//! `$CARGO_TARGET_TMPDIR/relay_outage_baseline.md`;
//! `zz_relay_outage_baseline_report` (sorted last) prints the combined
//! table and clears the file.
//!
//! ```bash
//! ./tests-e2e/build-images.sh
//! cargo test -p wavesyncdb-e2e --test relay_outage -- \
//!     --include-ignored --test-threads=1 --nocapture
//! ```

use std::fmt::Write as _;
use std::time::Duration;

use anyhow::Result;
use wavesyncdb_e2e::{NatProfile, RelaySlot, RunningHarness, WaveSyncE2eHarness};

/// How long the initial (relay-assisted) sync may take before the scenario
/// is considered broken setup rather than a measurement.
const SETUP: Duration = Duration::from_secs(90);

/// The KPI window: a write made while the relay is unavailable must reach
/// the other member within this long.
const WINDOW: Duration = Duration::from_secs(60);

/// Window for scenarios that need a relay failover first (fallback rotation
/// waits for several failed dials of the primary before switching).
const FAILOVER_WINDOW: Duration = Duration::from_secs(90);

/// Peer HTTP readiness timeout after a container restart.
const HTTP_READY: Duration = Duration::from_secs(45);

fn report_path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("relay_outage_baseline.md")
}

/// Per-scenario result table. Phases are all measured even if an earlier one
/// failed, so the baseline shows the whole picture; `finish` asserts.
struct Report {
    scenario: &'static str,
    rows: Vec<(String, bool, String, String)>,
}

impl Report {
    fn new(scenario: &'static str) -> Self {
        Self {
            scenario,
            rows: Vec::new(),
        }
    }

    fn record(&mut self, phase: &str, outcome: Result<Duration>, note: impl Into<String>) {
        let (ok, time) = match &outcome {
            Ok(d) => (true, format!("{} ms", d.as_millis())),
            Err(e) => {
                eprintln!("[relay_outage] {} / {phase}: {e:#}", self.scenario);
                (false, "timeout".to_string())
            }
        };
        self.rows.push((phase.to_string(), ok, time, note.into()));
    }

    fn finish(self) {
        let mut table = String::new();
        for (phase, ok, time, note) in &self.rows {
            let _ = writeln!(
                table,
                "| {} | {} | {} | {} | {} |",
                self.scenario,
                phase,
                if *ok { "PASS" } else { "FAIL" },
                time,
                note
            );
        }
        println!("\n[relay_outage] {}\n{table}", self.scenario);
        use std::io::Write as _;
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(report_path())
        {
            let _ = f.write_all(table.as_bytes());
        }
        let failed: Vec<&str> = self
            .rows
            .iter()
            .filter(|r| !r.1)
            .map(|r| r.0.as_str())
            .collect();
        assert!(
            failed.is_empty(),
            "{}: phases did not reach the desired outcome: {failed:?}",
            self.scenario
        );
    }
}

/// Write on `from`, time until `to` sees it.
async fn deliver(
    h: &RunningHarness,
    from: &str,
    to: &str,
    id: &str,
    window: Duration,
) -> Result<Duration> {
    let title = format!("{id} from {from}");
    h.peer(from).insert_task(id, &title, false).await?;
    h.peer(to).wait_for_task_timed(id, &title, window).await
}

/// Both directions once through whatever path the harness offers (normally
/// the relay), then a settle so address caches, peer versions, identify and
/// any DCUtR upgrade are in place — the realistic "they synced yesterday"
/// steady state. Panics on failure: that is broken setup, not a baseline.
async fn warm_up(h: &RunningHarness, a: &str, b: &str) {
    deliver(h, a, b, "seed-a", SETUP)
        .await
        .unwrap_or_else(|e| panic!("setup: {a}→{b} never synced through the relay: {e:#}"));
    deliver(h, b, a, "seed-b", SETUP)
        .await
        .unwrap_or_else(|e| panic!("setup: {b}→{a} never synced through the relay: {e:#}"));
    tokio::time::sleep(Duration::from_secs(8)).await;
}

/// One-line connection summary for the report notes.
async fn conn_note(h: &RunningHarness, name: &str) -> String {
    match h.peer(name).diagnostics().await {
        Ok(d) => format!(
            "{name}: direct={} relayed={} cached_dials={} relay={}",
            d.direct_connections_established,
            d.relayed_connections_established,
            d.cached_addr_dials,
            h.peer(name)
                .relay_status()
                .await
                .unwrap_or_else(|_| "?".into())
                .split_whitespace()
                .next()
                .unwrap_or("?")
        ),
        Err(_) => format!("{name}: diag unavailable"),
    }
}

/// Scenario 1: members that synced through the relay; relay SIGKILLed.
///
/// * `relay killed, live session`: a write right after the kill must arrive.
/// * `both restarted, relay down`: both apps closed and reopened (engine
///   restart, same DB) with the relay still dead; a write must arrive.
///
/// `third` adds an always-on public member (a home desktop) that stays up
/// throughout — the symmetric-NAT KPI is "resync whenever any third member
/// is reachable", since two symmetric-NAT peers alone have no physical path.
async fn outage_after_sync(scenario: &'static str, nat: NatProfile, third: bool) {
    let mut b = WaveSyncE2eHarness::new()
        .with_passphrase(format!("{scenario}-pass"))
        .without_mdns()
        .add_peer_with_nat("alice", nat)
        .add_peer_with_nat("bob", nat);
    if third {
        b = b.add_peer_with_nat("carol", NatProfile::Open);
    }
    let mut h = b.start().await.expect("harness start");
    let mut report = Report::new(scenario);

    warm_up(&h, "alice", "bob").await;
    if third {
        deliver(&h, "carol", "alice", "seed-c", SETUP)
            .await
            .expect("setup: carol never synced");
    }
    let before = conn_note(&h, "alice").await;

    h.kill_relay().await.expect("kill relay");
    let r = deliver(&h, "alice", "bob", "after-kill", WINDOW).await;
    report.record(
        "relay killed, live session",
        r,
        format!("before kill: {before}"),
    );

    let ip_a = h.peer_ip("alice").await.ok();
    let ip_b = h.peer_ip("bob").await.ok();
    h.restart_peers_and_wait(&["alice", "bob"], HTTP_READY)
        .await
        .expect("restart peers");
    let same_ips = ip_a == h.peer_ip("alice").await.ok() && ip_b == h.peer_ip("bob").await.ok();
    let r = deliver(&h, "alice", "bob", "after-restart", WINDOW).await;
    let note = format!(
        "same IPs={same_ips}; {}; {}",
        conn_note(&h, "alice").await,
        conn_note(&h, "bob").await
    );
    report.record("both restarted, relay down", r, note);
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: restarted peers redial stale cached addresses (the QUIC listen port is ephemeral and changes every start; the cache stores the remote endpoint) — expected to pass after Phase 1 item 1 (cache dialable addresses + a stable listen port)"]
async fn outage_after_sync_open() {
    outage_after_sync("outage_after_sync_open", NatProfile::Open, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: restarted peers redial stale cached addresses (ephemeral listen port, remote-endpoint cache), so the simultaneous redial never punches the cones — expected to pass after Phase 1 item 1 (cache dialable addresses + a stable listen port)"]
async fn outage_after_sync_cone() {
    outage_after_sync(
        "outage_after_sync_cone",
        NatProfile::PortRestrictedConeAutoNATOk,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outage_after_sync_symmetric() {
    outage_after_sync(
        "outage_after_sync_symmetric",
        NatProfile::SymmetricNat,
        true,
    )
    .await;
}

/// Scenario 2: the relay dies, then bob (cone NAT, e.g. a phone) comes back
/// on a NEW IP — it switched networks — while the relay is still down.
///
/// Alice is a reachable member (Open: public IP / port-forwarded desktop).
/// With BOTH members behind cone NATs this is physically impossible without
/// some rendezvous (neither can learn the other's new address, and each NAT
/// drops the other's unsolicited packets), so the desired outcome is
/// defined against a reachable member: bob redials alice's known address.
async fn outage_ip_change_impl() {
    let mut h = WaveSyncE2eHarness::new()
        .with_passphrase("outage-ip-change")
        .without_mdns()
        .add_peer_with_nat("alice", NatProfile::Open)
        .add_peer_with_nat("bob", NatProfile::PortRestrictedConeAutoNATOk)
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("outage_ip_change");

    warm_up(&h, "alice", "bob").await;
    let before = conn_note(&h, "bob").await;
    h.kill_relay().await.expect("kill relay");

    let (old_ip, new_ip) = h
        .move_peer_to_new_ip("bob", HTTP_READY)
        .await
        .expect("move bob to a new IP");
    let note = format!("bob {old_ip} → {new_ip}; before: {before}");

    let r = deliver(&h, "alice", "bob", "after-move-a", WINDOW).await;
    report.record("alice→bob after bob's IP change", r, note);
    let r = deliver(&h, "bob", "alice", "after-move-b", WINDOW).await;
    report.record(
        "bob→alice after bob's IP change",
        r,
        conn_note(&h, "bob").await,
    );
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outage_ip_change() {
    outage_ip_change_impl().await;
}

/// Scenario 3a: the relay is redeployed with a NEW identity key at the same
/// host name, while both apps are closed. The peers' config still pins the
/// old PeerId (no fallback). Desired: they still sync on reopen (they met
/// before; the relay is only an accelerator).
async fn relay_replaced_pinned_impl() {
    let mut h = WaveSyncE2eHarness::new()
        .with_passphrase("relay-replaced-pinned")
        .without_mdns()
        .with_nat(NatProfile::PortRestrictedConeAutoNATOk)
        .add_peer("alice")
        .add_peer("bob")
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("relay_replaced_pinned");

    warm_up(&h, "alice", "bob").await;
    h.replace_relay_identity().await.expect("replace relay");
    h.restart_peers_and_wait(&["alice", "bob"], HTTP_READY)
        .await
        .expect("restart peers");

    let r = deliver(&h, "alice", "bob", "after-replace", WINDOW).await;
    let note = format!(
        "{}; {}",
        conn_note(&h, "alice").await,
        conn_note(&h, "bob").await
    );
    report.record("reopen after relay key change (old key pinned)", r, note);
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: with the pinned relay key dead, restarted peers only have stale cached addresses (ephemeral listen port) — expected to pass after Phase 1 item 1 (cache dialable addresses + a stable listen port)"]
async fn relay_replaced_pinned() {
    relay_replaced_pinned_impl().await;
}

/// Scenario 3b: same redeploy, but the new key was provisioned in advance
/// as a fallback (`with_relay_fallbacks`). Symmetric NAT on both peers, so
/// the relay is the ONLY path: passing means failover to the new key works.
async fn relay_replaced_fallback_impl() {
    let mut h = WaveSyncE2eHarness::new()
        .with_passphrase("relay-replaced-fallback")
        .without_mdns()
        .add_peer_with_relays(
            "alice",
            NatProfile::SymmetricNat,
            vec![RelaySlot::Relay(0), RelaySlot::PrimaryReplacement],
        )
        .add_peer_with_relays(
            "bob",
            NatProfile::SymmetricNat,
            vec![RelaySlot::Relay(0), RelaySlot::PrimaryReplacement],
        )
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("relay_replaced_fallback");

    warm_up(&h, "alice", "bob").await;
    h.replace_relay_identity().await.expect("replace relay");

    let r = deliver(&h, "alice", "bob", "after-replace", FAILOVER_WINDOW).await;
    let note = format!(
        "{}; {}",
        conn_note(&h, "alice").await,
        conn_note(&h, "bob").await
    );
    report.record("live session, new key as fallback", r, note);
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: fallback rotation never dials a single fallback (rotation every 4 retries aliases with the every-8-retries dial cadence, so every dial lands on the dead primary) — expected to pass after Phase 1 item 3 (multi-homing)"]
async fn relay_replaced_fallback() {
    relay_replaced_fallback_impl().await;
}

/// Scenario 4: two relays; alice uses relay0 (fallback relay1), bob uses
/// relay1 (fallback relay0). Both relays are up the whole time.
///
/// * `split, both relays up`: desired — they converge (multi-homing).
/// * `bob's primary killed`: bob should fail over to relay0, where alice is;
///   measures today's fallback rotation.
async fn split_relays_impl() {
    let h = WaveSyncE2eHarness::new()
        .with_passphrase("split-relays")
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
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("split_relays");

    // Give both peers time to reserve on their primaries first.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let r = deliver(&h, "alice", "bob", "split-a", WINDOW).await;
    report.record(
        "split, both relays up",
        r,
        format!(
            "{}; {}",
            conn_note(&h, "alice").await,
            conn_note(&h, "bob").await
        ),
    );

    h.kill_extra_relay(1).await.expect("kill relay1");
    let r = deliver(&h, "bob", "alice", "failover-b", FAILOVER_WINDOW).await;
    report.record(
        "bob's primary killed (failover to relay0)",
        r,
        conn_note(&h, "bob").await,
    );
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: members on different relays never meet, and failover never reaches a single fallback — expected to pass after Phase 1 item 3 (multi-homing)"]
async fn split_relays() {
    split_relays_impl().await;
}

/// Scenario 5: two members that have never met, relay down from the start,
/// not on a LAN (mDNS off), both on reachable addresses (no NAT). Desired:
/// first contact still works (e.g. from addresses carried in the invite).
async fn first_contact_relay_down_impl() {
    let h = WaveSyncE2eHarness::new()
        .with_passphrase("first-contact")
        .without_mdns()
        .with_relay_down_at_start()
        .add_peer("alice")
        .add_peer("bob")
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("first_contact_relay_down");
    let r = deliver(&h, "alice", "bob", "first", WINDOW).await;
    report.record(
        "never met, relay down, no LAN",
        r,
        conn_note(&h, "alice").await,
    );
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "M2: with no relay and no LAN there is no way to learn a never-met peer's address — expected to pass after Phase 1 item 4 (invite-carried addresses; the test must then pass the invite)"]
async fn first_contact_relay_down() {
    first_contact_relay_down_impl().await;
}

/// Prints every row the scenarios above appended (libtest runs tests in name
/// order with `--test-threads=1`, so this one runs last) and clears the file.
#[test]
fn zz_relay_outage_baseline_report() {
    let path = report_path();
    let rows = std::fs::read_to_string(&path).unwrap_or_default();
    println!("\n=== relay outage baseline ===");
    println!("| scenario | phase | result | time | notes |");
    println!("|---|---|---|---|---|");
    if rows.is_empty() {
        println!("| (no scenario ran in this process) | | | | |");
    } else {
        print!("{rows}");
    }
    let _ = std::fs::remove_file(path);
}
