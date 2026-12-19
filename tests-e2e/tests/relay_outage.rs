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
            "{name}: direct={} relayed={} cached_dials={} relay={} relays={} failovers={}",
            d.direct_connections_established,
            d.relayed_connections_established,
            d.cached_addr_dials,
            h.peer(name)
                .relay_status()
                .await
                .unwrap_or_else(|_| "?".into())
                .split_whitespace()
                .next()
                .unwrap_or("?"),
            h.peer(name)
                .relay_states()
                .await
                .map(|v| v.join("/"))
                .unwrap_or_else(|_| "?".into()),
            d.relay_failovers,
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
async fn outage_after_sync_open() {
    outage_after_sync("outage_after_sync_open", NatProfile::Open, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
async fn split_relays() {
    split_relays_impl().await;
}

/// Scenario 5: two members that have never met, relay down from the start,
/// not on a LAN (mDNS off), both on reachable addresses (no NAT). Desired:
/// first contact still works from the addresses carried in the invite:
/// bob is handed alice's `connection_hints()` (as an app does after
/// scanning alice's invite) and dials her directly.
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
    // Let alice's engine report its listen addresses first.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let hints = h
        .peer("alice")
        .connection_hints()
        .await
        .expect("alice's connection hints");
    h.peer("bob")
        .add_peer_hints(&hints)
        .await
        .expect("hand alice's hints to bob");
    let r = deliver(&h, "alice", "bob", "first", WINDOW).await;
    report.record(
        "never met, relay down, no LAN",
        r,
        conn_note(&h, "alice").await,
    );
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_contact_relay_down() {
    first_contact_relay_down_impl().await;
}

/// Poll until `name` holds a connection to the peer `other_id`; returns the
/// time it took and the address of that connection.
async fn wait_connected(
    h: &RunningHarness,
    name: &str,
    other_id: &str,
    window: Duration,
) -> Result<(Duration, String)> {
    let start = std::time::Instant::now();
    loop {
        if let Ok(peers) = h.peer(name).connected_peers().await
            && let Some(p) = peers.iter().find(|p| p.peer_id == other_id)
        {
            return Ok((start.elapsed(), p.address.clone()));
        }
        if start.elapsed() > window {
            anyhow::bail!("{name} never connected to {other_id}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Scenario 6 (M2 item 6, peer exchange): three members, relay down from
/// the start, no LAN discovery. carol (no NAT: a desktop with a reachable
/// address) is the only member alice (cone NAT) and bob (no NAT) know —
/// each got carol's invite hints. alice and bob have never met and were
/// told nothing about each other.
///
/// * `introduced by PEX`: carol's peer-exchange answer introduces them;
///   they connect directly.
/// * `carol stopped`: writes still flow between alice and bob, so the
///   connection is theirs, not a path through carol.
async fn pex_introduces_strangers_impl() {
    let h = WaveSyncE2eHarness::new()
        .with_passphrase("pex-strangers")
        .without_mdns()
        .with_relay_down_at_start()
        .add_peer("carol")
        .add_peer_with_nat("alice", NatProfile::PortRestrictedConeAutoNATOk)
        .add_peer("bob")
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("pex_introduces_strangers");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let hints = h
        .peer("carol")
        .connection_hints()
        .await
        .expect("carol's connection hints");
    for p in ["alice", "bob"] {
        h.peer(p)
            .add_peer_hints(&hints)
            .await
            .expect("hand carol's hints");
    }
    let bob_id = h.peer("bob").local_peer_id().await.expect("bob's id");
    let r = wait_connected(&h, "alice", &bob_id, WINDOW).await;
    let note = match &r {
        Ok((_, addr)) => format!("alice↔bob over {addr}"),
        Err(_) => String::new(),
    };
    report.record(
        "introduced by PEX (relay down, never met)",
        r.map(|(d, _)| d),
        format!(
            "{note}; {}; carol: pex_served={}",
            conn_note(&h, "alice").await,
            h.peer("carol")
                .diagnostics()
                .await
                .map(|d| d.pex_requests_served)
                .unwrap_or(0)
        ),
    );

    h.peer("carol").stop().await.expect("stop carol");
    let r = deliver(&h, "alice", "bob", "pex-a", WINDOW).await;
    report.record("carol stopped: alice→bob", r, String::new());
    let r = deliver(&h, "bob", "alice", "pex-b", WINDOW).await;
    report.record("carol stopped: bob→alice", r, String::new());
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pex_introduces_strangers() {
    pex_introduces_strangers_impl().await;
}

/// Scenario 7 (M2 item 7, member relays): alice behind a symmetric NAT and
/// bob behind a cone NAT have no direct path (hole punching needs at least
/// one endpoint-independent mapping); carol (no NAT, a home desktop) runs
/// `with_member_relay(true)`. They sync through the relay first, and both
/// reserve a circuit on carol after carol's PEX answer advertises the role.
///
/// * `relay killed`: alice and bob reconnect to each other through carol's
///   circuit (carol admits the circuit only because both proved group
///   membership) and keep syncing; DCUtR attempts the upgrade through carol.
///
/// Feature off is `outage_after_sync_symmetric` (same shape, carol without
/// the role): there alice and bob only sync transitively through carol.
async fn member_relay_bridges_nats_impl() {
    let h = WaveSyncE2eHarness::new()
        .with_passphrase("member-relay")
        .without_mdns()
        .add_peer_with_nat("alice", NatProfile::SymmetricNat)
        .add_peer_with_nat("bob", NatProfile::PortRestrictedConeAutoNATOk)
        .add_peer("carol")
        .with_env_for("carol", "MEMBER_RELAY", "true")
        .start()
        .await
        .expect("harness start");
    let mut report = Report::new("member_relay_bridges_nats");

    warm_up(&h, "alice", "bob").await;
    deliver(&h, "carol", "alice", "seed-c", SETUP)
        .await
        .expect("setup: carol never synced");
    let start = std::time::Instant::now();
    let r: Result<Duration> = async {
        loop {
            let a = h.peer("alice").diagnostics().await?;
            let b = h.peer("bob").diagnostics().await?;
            if a.member_relay_reservations_held >= 1 && b.member_relay_reservations_held >= 1 {
                return Ok(start.elapsed());
            }
            if start.elapsed() > WINDOW {
                anyhow::bail!("alice/bob never reserved on carol");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    .await;
    report.record(
        "alice + bob reserve on member relay carol",
        r,
        format!(
            "carol: reservations_accepted={}",
            h.peer("carol")
                .diagnostics()
                .await
                .map(|d| d.member_relay_reservations_accepted)
                .unwrap_or(0)
        ),
    );

    h.kill_relay().await.expect("kill relay");
    let bob_id = h.peer("bob").local_peer_id().await.expect("bob's id");
    let start = std::time::Instant::now();
    let r: Result<Duration> = async {
        loop {
            let circuits = h
                .peer("carol")
                .diagnostics()
                .await?
                .member_relay_circuits_accepted;
            let connected = h
                .peer("alice")
                .connected_peers()
                .await?
                .iter()
                .any(|p| p.peer_id == bob_id);
            if circuits >= 1 && connected {
                return Ok(start.elapsed());
            }
            if start.elapsed() > WINDOW {
                anyhow::bail!(
                    "no circuit through carol (circuits={circuits}, connected={connected})"
                );
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    .await;
    let note = match (
        h.peer("alice").diagnostics().await,
        h.peer("bob").diagnostics().await,
    ) {
        (Ok(a), Ok(b)) => format!(
            "bob as seen by alice: {}; dcutr attempted/succeeded alice={}/{} bob={}/{}",
            h.peer("alice")
                .connected_peers()
                .await
                .ok()
                .and_then(|v| v.into_iter().find(|p| p.peer_id == bob_id))
                .map(|p| p.address)
                .unwrap_or_default(),
            a.dcutr_upgrades_attempted,
            a.dcutr_upgrades_succeeded,
            b.dcutr_upgrades_attempted,
            b.dcutr_upgrades_succeeded
        ),
        _ => String::new(),
    };
    report.record("relay killed: alice↔bob via carol's circuit", r, note);

    // The killed relay's connection lingers until QUIC's idle timeout
    // (~30 s), so being connected right after the kill proves little. Past
    // that, a symmetric↔cone pair with no DCUtR success can only still be
    // connected through carol.
    tokio::time::sleep(Duration::from_secs(40)).await;
    let still = h
        .peer("alice")
        .connected_peers()
        .await
        .map(|v| v.iter().any(|p| p.peer_id == bob_id))
        .unwrap_or(false);
    let r = if still {
        Ok(Duration::ZERO)
    } else {
        Err(anyhow::anyhow!(
            "alice lost bob once the dead relay's connection timed out"
        ))
    };
    report.record(
        "40 s later (dead relay connection gone): still connected",
        r,
        conn_note(&h, "alice").await,
    );
    let r = deliver(&h, "alice", "bob", "mr-a", WINDOW).await;
    report.record("relay killed: alice→bob", r, conn_note(&h, "alice").await);
    let r = deliver(&h, "bob", "alice", "mr-b", WINDOW).await;
    report.record("relay killed: bob→alice", r, conn_note(&h, "bob").await);
    report.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_relay_bridges_nats() {
    member_relay_bridges_nats_impl().await;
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
