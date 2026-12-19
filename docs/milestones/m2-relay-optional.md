# M2 — Relay optional

> Draft plan (2026-12-19). Follows M1 ("Minimize relay dependence"), which only
> measured and reduced relay *bytes*. M2 targets relay *dependence*: the relay
> becomes an accelerator and a phone wake-up service, not the thing sync
> stands on.

## Problem (verified in code, 2026-12-19)

With the relay down, only LAN peers (mDNS) and already-open direct connections
keep syncing. Everything else stops:

| Relay provides | Without it today |
|---|---|
| Introductions (AnnouncePresence → PeerList / PeerJoined) | No off-LAN discovery. `PeerJoined` is accepted only from the current relay. |
| Circuit relay v2 + DCUtR | CGNAT / symmetric-NAT peers (relay ratio 1.000 per M1) lose sync. DCUtR needs a relayed connection to upgrade. |
| AutoNAT server | No NAT detection (the client is AutoNAT client-only). |
| Mailbox (both-offline durability) | Only reconcile, which needs both peers online together. |
| Push wake (FCM/APNs) | Sleeping phones are never woken. |
| Browser connectivity | Browsers are fully isolated: websocket to the relay is their only transport. |

Other structural facts:
- **Address cache.** `_wavesync_peer_addrs` stores the connection's *remote endpoint*. That is a circuit address through the relay, or an inbound NAT mapping. Both are usually useless once the relay is gone, so two peers that synced yesterday usually can't find each other today if the relay is down.
- **Single relay.** One relay is active at a time; `relay_fallbacks` is round-robin failover. Peers that land on different relays never meet (presence and mailbox are per relay). The relay's PeerId is pinned in every device's config.
- **Peers never help each other.** No relay behaviour, no AutoNAT server, no peer exchange, no forwarding of changes. Every client is a leaf; the relay is the only hub.
- **What the relay operator can see:** group topics, membership, addresses, write timing and size. It can partition a group by withholding introductions. It cannot read data (mailbox sealed, sync HMAC'd).

## Objective and principles

1. **Peers that have met keep syncing without the relay**, on every network class where any direct or peer-assisted path exists.
2. **Any group member can do what the relay does for its own group**:
   - introduce;
   - relay a circuit;
   - answer AutoNAT;
   - hold mailbox entries.

   It does this opt-in and capability-gated: desktops and servers yes, phones no by default.
3. **Relays are interchangeable and plural.** Multi-homing instead of failover, no hand-pinned single relay, and a self-hostable relay is a first-class option.
4. **The relay learns less.** It handles only what needs a public rendezvous point or platform credentials.
5. **Honest limit:** waking a sleeping phone needs FCM/APNs and therefore some server holding credentials. M2 makes that server replaceable (and optionally UnifiedPush on Android), not absent.

## KPIs (new e2e scenarios, measured before and after)

| KPI | Scenario | Target |
|---|---|---|
| Relay-down survival | two peers that synced before, relay killed, then writes; per NAT class (LAN, cone, symmetric) and with an IP change | cone + public: resync ≤ 60 s; symmetric: resync whenever any third member is reachable |
| Relay-free first contact | new device joins from an invite with the relay down | works on LAN, public IP, or via a member peer-relay |
| Split-relay convergence | members on different relays | converge (today: never meet) |
| Relay bytes / device-day | Grafana (from M1) | further down vs v0.10.1 |
| Browser direct ratio | browser ↔ native e2e | > 0 (was 0: always relayed; 1.0 with the Phase 4 browser listener, see item 11) |

## Phases

### Phase 0: measure the single point of failure (no product change)
- New e2e scenarios in `tests-e2e`:
  - `relay_outage`: kill the relay mid-run, across the NAT shapes and an IP-change variant;
  - `relay_replaced`: new relay key;
  - `split_relays`.
- Record the baseline in this doc. This is the M2 equivalent of M1's P0, and it decides the order of Phase 2.

**Done (2026-12-19) — as built.** `tests-e2e/tests/relay_outage.rs` holds seven
scenarios. Each one asserts the *desired* outcome, and the ones that fail today
are `#[ignore]`d with the phase item expected to fix them. All of them run
`without_mdns()`. Each prints a per-phase table, and `zz_relay_outage_baseline_report`
prints all the tables together. Run them with
`cargo test -p wavesyncdb-e2e --test relay_outage -- --include-ignored --test-threads=1 --nocapture`.

The harness gained these controls:
- SIGKILL a relay (`kill_relay`, `kill_extra_relay`);
- redeploy the primary relay under a new key on the same host (`replace_relay_identity`);
- extra relays (`with_extra_relays`) and per-peer relay lists (`add_peer_with_relays` → `RELAY_ADDR` + `RELAY_FALLBACKS`);
- relay dead before peers boot (`with_relay_down_at_start`);
- restart peers on the same DB with their IPs pinned (`restart_peers_and_wait`);
- move a peer to a new IP (`move_peer_to_new_ip`).

Without the pinning, Docker hands a restarted peer whatever address is free, often the killed relay's, so a plain restart would silently become an IP change.

Baseline: two full runs, identical pass/fail both times. Times are from the second run. "Cone" is `PortRestrictedConeAutoNATOk`. "Window" is 60 s, or 90 s for the failover phases.

| Scenario | Phase | Today | Time | Notes |
|---|---|---|---|---|
| `outage_after_sync_open` | relay killed, live session | PASS | 52 ms | existing direct connection survives |
| | both restarted, relay down | **FAIL** | — | same IPs; both peers dial their cached address and get no connection |
| `outage_after_sync_cone` | relay killed, live session | PASS | 52 ms | DCUtR or cross-dial had already gone direct |
| | both restarted, relay down | **FAIL** | — | same as open |
| `outage_after_sync_symmetric` (+ always-on public member carol) | relay killed, live session | PASS | 1.3 s (13.8 s in run 1) | A→carol→B: B's catch-up with carol carries A's change |
| | both restarted, relay down | PASS | 2.3 s | both redial carol's cached address (carol did not restart, so its port is unchanged) |
| `outage_ip_change` (alice public, bob cone; bob changes IP while the relay is down) | alice→bob | PASS | 10.3 s | bob redials alice's cached address |
| | bob→alice | PASS | 52 ms | |
| `relay_replaced_pinned` (cone, relay re-keyed while both apps closed, old key pinned) | reopen, write | **FAIL** | — | no relay; cached addresses are stale |
| `relay_replaced_fallback` (symmetric, new key pre-configured as fallback) | live session | **FAIL** | 90 s | both stuck in `Connecting`: never failed over |
| `split_relays` (cone; A: relay0→relay1, B: relay1→relay0) | split, both relays up | **FAIL** | 60 s | both `Listening` on their own relay; they never meet |
| | B's primary killed | **FAIL** | 90 s | B stuck in `Connecting`: never failed over to relay0 |
| `first_contact_relay_down` (no NAT, never met) | first write | **FAIL** | 60 s | expected: no source for the address |

What the baseline says:
1. **Live sessions survive a relay death on every NAT class** when a direct path existed (cone, open) or a reachable third member exists (symmetric). The relay is not on the data path once peers are connected.
2. **The weak point is the restart.** Two peers that restart while the relay is down never find each other again, even on open, same-IP addresses. The engine listens on `/udp/0`, so the QUIC port changes on every start and every cached address is stale. Phase 1 item 1 must therefore also **persist and reuse the listen port**. Caching listen addresses instead of remote endpoints is not enough on its own. The passing scenarios all had one side that did not restart (carol) or did not change its port (alice in `outage_ip_change`).
3. **Relay fallback is broken with exactly one fallback.** This is a bug, not just a missing feature. `maybe_reconnect_relay` rotates after every 4 failed ticks, but once the retry count is at least 3 it dials only every 8th tick. Every dial therefore lands after an even number of rotations, which is always the primary. `relay_replaced_fallback` and the failover phase of `split_relays` both stayed in `Connecting` for 90 s. The fix is tiny (rotate on the dial cadence, or rotate *after* a failed dial), but Phase 0 makes no product change. Fix it in Phase 1 item 3, or earlier as a patch.
4. Transitive delivery through an always-on member already works through catch-up. Phase 2 item 8 (gossip) speeds this up (1.3–13.8 s today, bounded by the 2 s catch-up interval and connection setup), and is not a prerequisite for it.

Order implied for Phase 1: item 1 with a stable listen port (fixes 3 of the 6 failing scenarios), then item 3 plus the rotation fix (2 more), then item 4 (first contact; the test must then pass the invite addresses).

**Baseline after Phase 1 items 1–5 (2026-12-19).** After items 1–2 alone (rebaseline on merge): 6 of 9 pass; `outage_after_sync_open`, `outage_after_sync_cone` (restart phases) and `relay_replaced_pinned` lost their `#[ignore]`. After items 3–5: **all 9 pass, none ignored** (`cargo test -p wavesyncdb-e2e --test relay_outage -- --include-ignored --test-threads=1`, 213 s). The report notes now also show each peer's relay slots (`*` = primary) and `relay_failovers`.

| Scenario | Phase | v0.10.1 | After items 1–2 | After items 3–5 | Notes (last run) |
|---|---|---|---|---|---|
| `outage_after_sync_open` | relay killed, live session | PASS 52 ms | PASS 52 ms | PASS 52 ms | |
| | both restarted, relay down | FAIL | PASS 52 ms | PASS 52 ms | cached listen address, stable port |
| `outage_after_sync_cone` | relay killed, live session | PASS 52 ms | PASS 52 ms | PASS 51 ms | |
| | both restarted, relay down | FAIL | PASS 52 ms | PASS 51 ms | |
| `outage_after_sync_symmetric` | relay killed, live session | PASS 1.3 s | PASS 1.8 s | PASS 15.8 s | via carol; timing varies run to run (13.8 s in the Phase 0 run 1) |
| | both restarted, relay down | PASS 2.3 s | PASS 18.3 s | PASS 2.3 s | |
| `outage_ip_change` | alice→bob | PASS 10.3 s | PASS 11.8 s | PASS 12.3 s | |
| | bob→alice | PASS 52 ms | PASS 52 ms | PASS 52 ms | |
| `relay_replaced_pinned` | reopen, write | FAIL | PASS 56 ms | PASS 52 ms | |
| `relay_replaced_fallback` | live session | FAIL (90 s) | FAIL (90 s) | **PASS 30.4 s** | alice: secondary promoted (`failovers=1`); bob: kept syncing through the secondary while its dead primary was not yet detected |
| `split_relays` | split, both relays up | FAIL (60 s) | FAIL (60 s) | **PASS 52 ms** | both hold `*Listening/Listening`; met through either relay and went direct |
| | B's primary killed | FAIL (90 s) | FAIL (90 s) | **PASS 52 ms** | |
| `first_contact_relay_down` | first write | FAIL (60 s) | FAIL (60 s) | **PASS 52 ms** | bob given alice's `connection_hints()` |

`relay_replaced_fallback` takes ~30 s: the replacement key fails with a peer-id mismatch while the old relay still runs on that address, so its secondary slot sits at the 30 s backoff cap when the swap happens.

### Phase 1: quick wins (no wire change, additive config; ships as 0.11.x minor)
1. **Cache dialable addresses.** Store each peer's identify-reported *listen* addresses and its observed external addresses, tagged by kind (direct / via relay X), instead of the remote endpoint.
   - Pre-dial direct addresses first. Keep circuit addresses per relay.
   - Directly fixes "met yesterday, relay down today" for public, UPnP and IPv6 peers.
   - **Done (as built).** `_wavesync_peer_addrs` gained a `kind` column (idempotent `ALTER`, old rows read as `legacy`; older binaries keep writing to it). Rows are `dialed` (we connected to it), `listen` (identify, written only after the peer passed a group check: a verified sync request or push), `observed` (source of an inbound connection) or `circuit` (via a named relay). At most 8 per peer, ranked global → LAN → loopback → circuit, never-failed first. Startup pre-dials the best 2 direct addresses per peer (6 in total: more filled the swarm's 10 pending-dial slots and made libp2p deny mDNS and introduction dials, found by `test_network_partition_merge`). The reconnect sweep dials every cached address, and circuits only through the relay we are connected to. Each peer also gets one identify push after its first group check, because libp2p drops identify streams beyond 10 per connection during a fresh engine's listen-address flood. **Stable listen ports** were necessary, not optional: every start bound `/udp/0`, so after both peers restarted every cached address was stale, whatever its kind. Ports are now saved in `_wavesync_meta` and re-bound next start, falling back to a random port that is *not* saved. `with_listen_port(u16)` fixes the port; `with_stable_listen_port(false)` opts out. Measured: `both_restart_reconnect_from_cache_without_discovery` (both peers restart, no relay, no mDNS, no bootstrap) failed on v0.10.1 (30 s timeout, all dials to stale ports) and now passes; the whole test, first meeting included, takes about 3 s. Browser pre-dial (`web_engine.rs`) is unchanged: it is still gated on `relay_connected`, because browsers have no transport except websocket to the relay (Phase 4).
2. **IPv6 first.** Make sure the engine listens on and advertises global IPv6. Most mobile carriers hand out IPv6, which bypasses CGNAT entirely.
   - Measure on the #108/#109 device days.
   - This may be the single biggest relay-ratio reducer for cellular.
   - **Done (as built).** Checked: QUIC already listened on `/ip6/::/udp/…` (default `ipv6 = true`; failure non-fatal) and identify already advertised every interface address, global IPv6 included. Added: cached IPv6 addresses rank as direct (global v6 = top rank; ULA = LAN; link-local is dropped because it is undialable without a zone). With `with_tcp_enabled(true)` the engine now listens on TCP v4 and v6; before, it had no TCP listener at all. The v6 listen port is stable too (saved separately). The engine also handles the listen-address burst (≤ 250 ms, normally ~1 ms) before dialing sync peers: the identify push per new address overflowed libp2p's 10-streams-per-connection limit and dropped the initial identify exchange, so a peer could miss all of our addresses (the IPv6 test failed intermittently on this before the fix; 5 of 5 runs passed with 0 dropped identify streams after). Measured locally on `::1` only: this host has no global IPv6, so the carrier measurement remains for the #108/#109 device days.
3. **Multi-homing.**
   - Hold reservations on up to N configured relays at once (default 2).
   - Announce presence on all of them.
   - Accept `PeerJoined` and PeerList from any configured relay.
   - Kills split-relay and removes the single point of failure.
   - **Done (as built).** First the Phase 0 bug: the reconnect loop now rotates *together with* a dial (`relay_reconnect_step`), so consecutive dials walk the relay list (primary, fallback, primary, …); the backoff grows after each full pass (5/10/20/40 s with the 5 s tick). With the old schedule every dial of a one-fallback config landed on the primary (dials at ticks 0, 8, 16…, rotations at 3, 7, 11…; an even number of rotations before each dial); unit tests pin the new walk. Then multi-homing (`engine/multi_relay.rs`): `with_max_active_relays(n)`, default 2 when a fallback is configured. The primary keeps its whole state machine; up to `n − 1` fallbacks are held as *secondary* slots, each dialed (backoff 5→30 s), reserved on (`listen_on` circuit, listener id tracked so a secondary's listener closing never touches the primary), announced to (`AnnouncePresence` on reservation), registered with for push wakes (fire-and-forget per connection) and advertised (circuit external address). `PeerJoined` is accepted from any relay we hold, and the reconnect sweep dials circuits through any of them and re-announces on all. When the primary drops (or is `Connecting` on a tick) and a secondary is up, the secondary is **promoted in place**: no dial, no reservation round trip; the old primary becomes a secondary redialed in the background (`Snapshot::relay_failovers`). A secondary failing 3 dials in a row yields its slot to an unused configured relay. Kept single, documented: the **mailbox** (appends and drains on the primary; a promotion moves it exactly like a fallback rotation always did, so epoch/cursor semantics are unchanged — Phase 3), **`NotifyTopic`** (primary only; sleeping members are still woken because they registered their token on every relay they hold), and **rendezvous** (its own single configured server). Managed-relay auth challenges are answered for any configured relay; only the primary's verdict can fail the engine. `NetworkStatus::relays` (`RelayInfo`) lists every relay; `relay_status` stays the primary's. **Relay replacement:** a re-keyed relay fails the dial with a peer-id mismatch; the engine keeps backing off and retrying it and falls through to the other relays (measured below). **TOFU (`with_relay_tofu`) not built:** accepting an unpinned relay address would mean trusting whatever answers first and persisting it, and the managed-relay auth (API key + signature) is only sent to a pinned identity (#118); provisioning the new key as a fallback (or multi-homing on two relays) already covers the replacement case without weakening that. Revisit with Phase 5's separable gateway.
4. **Invite-carried addresses.** The join invite (QR/link) carries the inviter's PeerId, its direct addresses and its relay list. First contact can then go straight to the inviter, with no relay on LAN or public IP. This needs a REQUESTS.md check for the Mediterranea invite API.
   - **Done (as built).** REQUESTS.md has no invite API (the library has no invite concept; apps build invites from topic + passphrase), so this is an additive building block: `PeerHints` (`wavesyncdb::hints`), a compact base64url string of a versioned JSON `{v, p: peer id, a: direct addrs, r: relays}` (unknown fields ignored; decode capped at 4 KiB / 8 addrs / 4 relays). `WaveSyncDb::connection_hints()` builds it from `NetworkStatus` (new `listen_addrs`): ≤ 6 direct addresses ranked global → LAN → loopback, ≤ 2 browser-listener addresses, the relays we hold reservations on. `with_peer_hints(..)` (builder) and `add_peer_hints(&hints)` (runtime, `EngineCommand::DialPeerHints`) dial the direct addresses at once and put every hinted address into `wanted_peers`, so the reconnect sweep keeps retrying with the usual backoff and dials hinted circuits through any relay we hold. Hinted relays are never adopted as relays. Hints are untrusted addresses: Noise authenticates the peer id and nothing syncs before the group HMAC check (`hints_do_not_bypass_group_auth`: a wrong-passphrase peer dials the hints, connects, and receives nothing). Once synced, the peer's listen addresses enter the item-1 cache, so the hint is needed only once. Browser: `WebSyncClient::dial_peer_hints(&str)` dials the WebRTC-direct addresses. `first_contact_relay_down` now hands bob alice's hints over the test peer's HTTP API (`GET/POST /hints`) and passes.
5. **AutoNAT server on capable peers** (opt-in `with_autonat_server()`, default on for desktop). NAT detection then no longer needs the relay.
   - **Done (as built), off by default on every platform.** `with_autonat_server(true)` installs libp2p's AutoNAT v2 server in a new `Toggle` field of the behaviour, right after the swarm is built and before any connection exists; off, the toggle stays empty and the swarm is unchanged. Probes answered are counted (`Snapshot::autonat_probes_served`). Kept opt-in rather than "default on for desktop": the library cannot tell a desktop from a laptop on battery, and each probe costs a dial; apps enable it on their desktop/server builds. Measured (`relay_optional.rs`): a client with only a server peer (no relay) gets its dial-back and reports `NatStatus::Public`; with the role off, two connected peers answer 0 probes and stay `Unknown`.

### Phase 2: peers help each other (new additive protocols, old peers unaffected)
6. **Peer exchange** `/wavesync/pex/1.0.0`.
   - A group member shares the addresses of the other members it is connected to.
   - Answers are HMAC'd with the group key, like the sync messages, and are only accepted from group members.
   - Dialing still goes through Noise, so poisoned addresses can't impersonate anyone.
   - Effect: one surviving path into the group (LAN, cached address, any relay) rebuilds the whole mesh.
   - **Done (as built, 2026-12-19).** `engine/pex.rs` + `engine/pex_protocol.rs`. A peer is asked once when it first passes a group check on a connection (verified sync request, push, or verified PEX request), again at +10 s and +30 s, then every ~60 s (jittered, ≤ 8 asks per group per round). The follow-ups matter: two members that reach the same introducer a few seconds apart learn each other within ~10 s and cross-dial, which is what opens two filtering NATs for each other (with only a 60 s refresh the first dial dies on the other's NAT long before the second one). Requests and answers carry the topic and a group-key MAC over a body that names the requester (no replay on another connection); unknown topic → silent ignore, MAC failure → `reject_peer_for_group`. An answer for group G lists only peers that passed G's checks on their current connection (identify listen addresses + the connection endpoint, which for an inbound QUIC connection is the peer's NAT mapping), ≤ 16 × 8, one answer per (peer, group) per 5 s. Received addresses are validated like identify addresses, cached as the new `pex` kind (ranked below every first-hand kind), dialed through the hint path (non-connected peers) or merged into `wanted_peers` (connected peers, so the reconnect sweep has them when today's path dies). Groups without a passphrase: answered only to peers that already passed the topic check. Measured: `tests/peer_exchange.rs` (A knows only B, B knows C; A connects to C via PEX and keeps syncing after B is dropped; fails with PEX disabled), wrong passphrase learns nothing, no cross-group leak. e2e `relay_outage::pex_introduces_strangers` (relay down from the start, mDNS off, cone alice + open bob given only carol's invite hints): introduced and connected **directly in 0.25–14.4 s** (two runs; the slow case waits for the +10 s follow-up ask), then both directions deliver in 52 ms with carol stopped.
7. **Member relays.** Capable peers (desktop or server, opt-in) run a libp2p relay server restricted to their own group's members:
   - access is gated by proof of group membership;
   - strict circuit limits.

   DCUtR then upgrades through the member, exactly as through the relay today, so a symmetric-NAT phone keeps syncing via a home desktop when the relay is down. This also realises #31 in its general form: choose relays by capability, and a public peer holds no reservation.

   **Done (as built, 2026-12-19).** `engine/member_relay.rs`. `with_member_relay(true)` installs `relay::Behaviour` in a new `Toggle` (empty otherwise) right after the swarm is built. libp2p's relay server has no auth hook, but it consults its reservation and circuit-source *rate limiters* with the requesting peer id before accepting anything; `MemberGate` is such a limiter and admits only peers in an allowlist filled when a peer passes a keyed group's MAC check on its current connection (sync request, push, PEX request) and emptied on full disconnect. Refusals are the relay's `RESOURCE_LIMIT_EXCEEDED`; a circuit destination must hold a reservation, so both ends of every circuit are proven members. Unkeyed groups get no relay service. Limits: 8 reservations (2/peer, 30 min), 8 circuits (2/peer), libp2p's per-circuit caps (2 min, 128 KiB; the reconnect sweep re-establishes a circuit that hits them) plus libp2p's default per-peer / per-IP rate limiters. A member relay confirms its own global/LAN listen addresses as external, because a reservation without an address is useless (`NoAddressesInReservation`); the role is for reachable hosts. Client side (always present, inert until a member advertises the role): a verified PEX answer with `member_relay: true` marks the sender; while we hold a *direct* connection to it we `listen_on` a circuit through it (1 slot, own listener bookkeeping — never touches the primary relay state machine or multi-homing slots), the circuit address goes out via identify/PEX, and the sweep and PEX dial circuits through connected member relays. Measured: `tests/peer_exchange.rs` — member reserves on a member relay; a wrong-passphrase peer that configures the member as its relay is refused (`member_relay_requests_denied ≥ 1`, never `Listening`); off by default nobody reserves. e2e `relay_outage::member_relay_bridges_nats` (alice symmetric NAT, bob port-restricted cone, carol open with the role, real relay killed after warm-up): both reserved on carol; carol admitted a circuit and alice↔bob were connected 13.6–15.4 s after the kill (two runs); 40 s later, with the dead relay's connection timed out (relay `Connecting`) and no DCUtR success, they were still connected — only carol's circuit can carry that — and writes went both ways in 52 ms. DCUtR was attempted through carol (1–2 per side, 0 successes; expected: symmetric ↔ port-restricted cannot hole-punch). Full `relay_outage --include-ignored`: 11/11 pass, none ignored. Pre-existing, not from this work: `relay_mailbox::m2_relay_restart_mid_flight` fails 3/3 on f8e842b (push wake `timed_out`) and 2/4 on this branch. Feature off = `outage_after_sync_symmetric` (unchanged, transitive delivery only). Not built: automatic member relay selection by capability (#31's "public peer holds no reservation" — clients still hold the configured relay's reservation), more than one member-relay slot.
8. **#87 gossip re-dissemination.** A member forwards changes it received to connected members that lack them, version-vector aware and with storm limits. This gives multi-hop delivery without a full mesh and without the relay fan-out.
   - **Not started (2026-12-19).** Lower priority after items 6 and 7: PEX turns a partial mesh into a full one within ~10–60 s, and a member relay bridges the NAT pairs that cannot connect directly, so the multi-hop case this item targets now only lasts until the mesh rebuilds. Catch-up already delivers transitively (`outage_after_sync_symmetric`). Next step when picked up: forward only changesets applied from a remote push, to members whose last acked `db_version` is behind, with a per-peer rate cap.

### Phase 3: durability without the relay
9. **Mailbox server mode in the library.** Any opt-in peer (an "anchor": home desktop, NAS, small VPS) can host the mailbox protocol as a blind store; entries stay sealed.
   - Clients append to every reachable mailbox host: the relay and any anchors.
   - Clients drain from any of them. The mailbox epoch and cursor become per-host, so moving to a new relay re-heals instead of losing entries.
10. **`wavesync_anchor` binary / docker image.** A headless group member or blind mailbox anyone can run. It can be the household's always-on node, and it makes "run your own infrastructure" a one-liner. Hosting the relay itself is documented the same way.

**Item 9: done (2026-12-19). As built.**

- **Server side in the library** (`wavesyncdb::mailbox_host`, native only). The relay's store (`mailbox_store.rs`) and #123/#125 rate gate (`rate_limit.rs`) are *copied* into the library, tables renamed to `_wavesync_mbox_host_topics` / `_wavesync_mbox_host_entries`. Extraction into a shared crate was rejected: the relay crate is built standalone (Dokploy uses the crate directory as build context, so it cannot reach a sibling path crate) and must not pull in SeaORM and the engine. This is the same lockstep-copy pattern the wire codec already uses; the relay's store tests run against the copy too. Store work runs on background workers (appends serialized in admission order, fetches bounded to 4), never on the swarm loop. By default the tables sit in the node's own database. `MailboxHostConfig::db_path` uses a separate WAL + `synchronous=FULL` file instead, as the relay does.
- **Opt-in**: `with_mailbox_host(true)` / `with_mailbox_host_config(..)`. Off by default; nothing auto-enables it.
  - **Own-groups mode (default).** Only the topics of this node's groups are served (`Disabled` otherwise). An append is stored only if it opens (AEAD) under that group's mailbox key. That is the group-membership proof for this path: a non-member can neither fill nor read the store.
  - **`MailboxHostConfig::open()`**: a blind host for any topic, quota-only. This is the relay's trust model, and the anchor uses it.
- **Advertisement.** Every engine already lists `/wavesync/mailbox/1.0.0` in identify (its request-response behaviour is `Full`, and old clients silently drop inbound requests). So "supports the protocol" cannot identify a host. A host also lists `/wavesync/mailbox-host/1.0.0` as an inbound-only protocol. That marker is never negotiated. The mailbox behaviour is rebuilt with it before the swarm dials or listens, so `behaviour.rs` is untouched.
- **Client: per-host state.** `GroupState::mailbox_hosts: PeerId → MailboxHostState` holds the cursor, epoch, watermark W, unacked set, heal batch, startup-heal flag and refused flag. The rows persist in `_wavesync_mailbox_hosts`. The #107 dial window stays per group.
  - **Active hosts**: the primary relay, plus every connected peer that advertised the marker.
  - **Appends**: one seal is sent to each active host that still lacks the version. Drains and heals run per host.
  - **Leaving.** A host that becomes unreachable (relay disconnect, the host peer's last connection closes, or a demoted primary) is *deactivated*: unacked is cleared and the startup heal re-armed. Every later local write rewinds a dormant host's W below itself. So when the host comes back, or a host appears for the first time (W = 0), its startup heal from W re-appends everything it missed. Under the old single watermark, a replaced relay never received writes the old relay had acked.
  - **Migration.** The legacy `_wavesync_meta` keys migrate once to the first primary relay (`mailbox_hosts_migrated` flag). The primary's cursor and W are still mirrored into the legacy keys, so an older binary on the same database stays coherent.
  - **Consume-once (#104).** Cursors advance only after the applies commit. The apply path and the unregistered-table deferral are unchanged.
  - **Duplicates.** The same write drained from two hosts is a CRDT no-op.
- **Kept single:** `NotifyTopic`/push wake (primary relay) and secondary relays (not mailbox hosts; a promoted secondary becomes one, with its own state).
- **Measured** (`wavesyncdb/tests/mailbox_host.rs`; no relay, mDNS off, peers meet only through hints; 4 tests in 17 s):
  - `anchor_carries_writes_between_peers_that_never_meet`: A writes, the anchor stores it, A leaves; B starts later, drains the anchor and converges.
  - `new_host_is_healed_after_old_host_vanishes` (the "relay replaced" case): A's write is on host C1; C1 dies; C2 appears; A heals the write into C2 from C2's W = 0; A leaves; B drains C2.
  - `own_group_host_stores_member_entries_only`: an outsider (other passphrase) stores 0 entries; a member's write is stored.
  - `mailbox_host_off_by_default`.
- **Compatibility (docker e2e, images rebuilt from this tree):** `relay_mailbox` 6/6 (both-offline durability, relay restart mid-flight, ciphertext-only, TTL gap → reconcile, #107 dial steady state and offline fallback) through the per-host client against the unchanged relay; `relay_outage` 9/9 with `--include-ignored` (201.6 s); `dcutr_validation` 3/3. The relay crate is untouched, so old clients are unaffected by construction. A new client's single-relay keys migrate on first contact with the primary relay; `relay_mailbox` exercises that path from fresh databases.

**Item 10: done (2026-12-19), blind mode. As built.**

The new workspace crate `wavesync_anchor` (binary `wavesync-anchor`) is a headless WaveSyncDB node that runs:
- an open mailbox host (separate fsync-per-append file in Docker);
- the AutoNAT v2 server (`--autonat-server`, default on);
- optional relay reservations (`RELAY_ADDR`, `RELAY_FALLBACKS`).

Its own group is private: a fixed topic with a fresh random passphrase per start, so no app peer can join it. It never syncs or acknowledges app data, and its client mailbox is off. It prints `ANCHOR_HINTS=<hints>` and writes them to `ANCHOR_HINTS_FILE`. Clients add them with `with_peer_hints` or `add_peer_hints`; the address cache keeps the anchor after first contact.

**Full-member mode is not built.** A member needs the app's table schema; without it, it would `PushAck` writes it drops as unregistered, and the #107 dial would then skip mailbox appends on the strength of those acks. The member-relay role (Phase 2 item 7) lives on another branch and is not wired in yet. Add it to the anchor once it merges.

Run it:

```sh
docker build -t wavesync-anchor -f wavesync_anchor/Dockerfile .   # from the repo root
docker run -d --name anchor -p 4101:4101/udp -v anchor-data:/data \
  -e RELAY_ADDR=/dns4/relay.example.com/udp/4001/quic-v1/p2p/12D3Koo... \
  wavesync-anchor
docker exec anchor cat /data/hints.txt    # give this to clients
# or without Docker: cargo run -p wavesync_anchor -- --db anchor.db --listen-port 4101
```

Hosting the relay itself works the same way: `wavesync_relay/Dockerfile` with `EXTERNAL_ADDRESS` and `MAILBOX_DB` (see `wavesync-relay --help` and the comments in that Dockerfile).

Measured: `wavesync_anchor/tests/anchor_bin.rs` spawns the real binary with a separate mailbox file and reads its hints file. Two members that are never online together converge through it in 15 s (the test includes fixed 3 s and 5 s waits).

### Phase 4: browsers
11. **Browser ↔ native direct.**
    - Native peers listen on WebRTC-direct (or WebTransport where available), so browsers dial them without a circuit.
    - Browser ↔ browser uses WebRTC, with the relay (or a member relay) only for signaling.
    - The browser cache pre-dial stops being gated on `relay_connected`.

**Item 11 browser ↔ native: done (2026-12-19). As built.**

Feasibility with libp2p 0.56 (no libp2p upgrade):
- **WebRTC-direct works.** The last native release on the libp2p-core 0.43 line is `libp2p-webrtc 0.9.0-alpha.1` (webrtc-rs 0.12). The browser side, `libp2p-webrtc-websys 0.4`, is the `webrtc-websys` feature of libp2p 0.56. `libp2p-webrtc 0.10` needs core 0.44 (the libp2p 0.57 line).
- **One blocker, patched.** webrtc-dtls 0.11 picks the client's *first* elliptic curve. Chrome 154 lists the hybrid X25519MLKEM768 group first, so every handshake failed with "invalid named curve". `vendor/webrtc-dtls` is 0.11.0 plus the one-line upstream fix from 0.12.0, wired in with `[patch.crates-io]`. A patch only applies in the workspace that declares it, so an app that enables `browser-listener` has to copy the patch line. The libp2p upgrade (#116) removes this.
- **WebSocket** (`libp2p::websocket`, ws only) works only for pages served over http or localhost. A browser on an https page needs wss with a CA-valid certificate, which a home desktop doesn't have. Not built.
- **WebTransport** has no native server in rust-libp2p (only `webtransport-websys`, the browser client). Confirmed; not an option.

What was built:
- Native, opt-in: the `browser-listener` cargo feature plus `WaveSyncDbBuilder::with_browser_listener(port)`.
  - Listens on `/ip4/0.0.0.0/udp/<port>/webrtc-direct` (and `[::]` when IPv6 is on).
  - The DTLS certificate is persisted in `_wavesync_meta` (`webrtc_certificate_pem`), so the certhash is stable across restarts. It is regenerated within a day of expiry.
  - The address goes out through identify, so the relay's PeerList carries it (old relays too: they forward identify listen addresses verbatim). It also appears in `NetworkStatus::browser_listen_addrs`.
  - The transport is listen-only: natives never dial WebRTC, so native ↔ native and DCUtR keep their connection slots. With the feature off, the swarm gets an empty `OptionalTransport`, so default builds behave exactly as before.
- Browser:
  - WebRTC-websys transport added to the swarm.
  - Direct addresses from identify, PeerList, the IndexedDB cache and the new `WebSyncClient::dial_peer` go into a bounded direct book (64 peers × 4 addresses). Each peer gets one racing dial, so at most one direct connection per peer.
  - Once a direct connection is up, the relay circuit to that peer is closed.
  - Lost peers are redialed on a 2 s → 30 s backoff. With the relay down, nothing else can reconnect them.
  - Cached direct addresses are no longer gated on `relay_connected`. Circuit ones still are, since they need the relay.
  - `WebSyncStatus::direct_peer_ids` is new.
  - `connected_peer_ids` now drops a peer only when its last connection closes.
- No wire, protocol-id, key or topic change. The same HMAC'd sync protocols run over the new transport.

Measured, browser e2e (`tests-e2e/web/serve_and_test.mjs`, local Chrome 154):
- Scenarios A–D still pass. They run with the listener **off**, so they keep covering the relay-circuit path and the feature-off configuration.
- E (relay up, native listener on): the browser reaches the native peer directly and a write round-trips while direct, in 2.3 s.
- F1 (relay killed, page reloaded): the cached direct address reconnects and syncs.
- F2 (relay down, fresh store given the native's address via `dial_peer`): the native seed row arrives and a write round-trips.
- F1 + F2 together take 3.7–4.6 s.
- **Browser direct ratio KPI: 1.0** where the native peer is reachable (it was 0).

Found on the way:
- A browser that opened two direct connections, then reloaded, was refused by the native peer. Its two stale connections still held both per-peer slots (`max_established_per_peer = 2`). Hence one dial per peer and closing extra direct connections.

Not done:
- Browser ↔ browser over WebRTC with relay signaling.
- Native peers behind NAT: the listener needs a reachable UDP port, the same as any direct path. Those browsers keep using the circuit.

### Phase 5: less for the relay to know (derivation change, so a coordinated release)
12. **Rotating rendezvous / presence / mailbox identifiers**, e.g. H(topic ‖ epoch-day) with overlap windows. The relay can no longer link a group across days.
    - This is a derivation change: a MINOR bump plus an "upgrade all peers together" note.
    - Batch it with any other wire change.
13. **Separable push gateway.** Split token registration and notify from the relay role:
    - several gateways per group;
    - UnifiedPush option on Android (self-hostable);
    - the gateway learns only "wake token X", not group membership.

**Item 12: built on `m2` (2026-12-19) — as built.**
> **BREAKING — upgrade all peers together.** New and old peers never meet
> through any relay, rendezvous server or mailbox host (different ids, no
> error). LAN/mDNS, direct connections, PEX and member relays still work
> across versions: the peer↔peer protocol is unchanged. No relay change
> (ids are opaque strings to it). Ships as a MINOR.

New module `wavesyncdb::relay_id`. The relay-facing id of a group for UTC day `d` is `"wavesync2-r" + hex(BLAKE3-keyed(K, "wavesync-relay-id" || d_le64))`, `K = BLAKE3-derive_key("wavesyncdb-relay-id-v1", group_key)` (open groups derive `K` from the effective topic). It replaces the effective topic everywhere infrastructure saw it, on the primary relay and on every secondary relay held by multi-homing: rendezvous register/discover and presence (`AnnouncePresence`; `PeerJoined` is matched back to any held group by id) use `d-1` and `d`; push tokens are registered for `d-1 ..= d+6` (aged-out ids unregistered, on secondaries too; at most 4 push-enabled groups per device per relay because of the relay's 32-rows-per-peer cap); `NotifyTopic` uses `d`. A day change re-announces and re-registers on every relay held on the next 5 s relay tick (native) or 30 s tick (browser).

Mailbox × hosts × days: appends (fast path and heal chunks) go to `d`'s id on every host. Drain state is keyed by host **and** day (`_wavesync_mailbox_host_days`): one drain session per host walks that host's unfinished logs oldest first, every day of `d-8 ..= d+1` not marked done, one fetch in flight; a day is marked done only after a clean drain once `d >= day+2`, so the steady state is three small fetches per host per drain. Per-page cursors are persisted only after the applies commit and unregistered-table entries are never consumed (#104 rules unchanged). Watermark W, the unacked set, heal batches and the startup heal stay per host only: they track which local versions a host holds, and a drainer reads every day of its window, so the day a version landed in does not matter; appends are never gated on version coverage. Member hosts (own-groups mode) map a requested id back to one of their groups by computing that group's ids around their own clock (appends `d-1 ..= d+1`, fetches `d-9 ..= d+2`) and still store an append only if it opens under the group's mailbox key, with the stable effective topic as AEAD associated data (sealing unchanged). Open/blind hosts (`wavesync_anchor`) are unchanged. Legacy migration: the 0.10.x single-relay cursor still migrates to the primary relay's host row, which is now the cursor of the pre-rotation log under the effective topic; that log is drained once (only where an epoch is known) and its push-token row is unregistered at the same moment; a host that answers `Disabled` for it (a member host) simply finishes it. PEX and member-relay gating are unchanged (peer-to-peer, group-MAC'd).

Not hidden: peer ids, IP addresses and push tokens are stable, so an operator correlating on those can still link a device's days (needs the push-gateway split, item 13, and per-day relay-facing peer ids). The relay creates one empty mailbox head row per group per day it is fetched; its metric labels are capped at 256 per process, so rotating ids fold into `other` sooner.

Measured (2026-12-19): e2e `relay_rotation` 4/4 — R1 peers one day apart still meet through the relay (the `d-1`/`d` presence overlap); R2 two days apart do not meet until the lagging clock rolls over; R3 a mailbox entry appended on one day drains on the next and the relay's logs never contain the topic; R4 split relays (each peer's primary is the other's secondary) sync both ways and neither relay's logs contain the topic. Unit: a member host accepts today's and yesterday's ids for its own group and refuses another group's id and a wrong AAD; no relay-facing call (presence, rendezvous, push, notify) ever carries the topic; per-host × per-day cursors persist and prune. Regression suites unchanged: `relay_mailbox` 6/6, `relay_outage --include-ignored` 11/11, `dcutr_validation` 3/3, WAN two-peer / two-group / partition recovery, browser e2e. Found on the way: rotation made the post-unfreeze mailbox drain longer, which exposed a race in `relay_mailbox::m2_relay_restart_mid_flight` (0/4 on this branch, 3/4 on `m2`) — the engine's own drain finished before the push wake subscribed. Fixed: drain sessions carry an id, and a push wake replays entries drained since the last suspension gap (6/6 after).

**Item 13: not started.** Depends on deciding the gateway trust model (UnifiedPush on Android, APNs needs a key holder).

## Order and sizing

| Phase | Size | Risk | Ships as |
|---|---|---|---|
| 0 measure | S | none | test-only |
| 1 quick wins | M | low (additive) | 0.11.0 |
| 2 peers help | L | medium (new protocols; peer-relay security) | 0.12.0 |
| 3 durability | M–L | medium | 0.12.x / relay 0.6 |
| 4 browsers | L | medium (libp2p webrtc maturity in wasm) | later |
| 5 metadata | M | high (coordinated upgrade) | batch with next wire change |

Phases 1 and 2 deliver most of "relay down ≠ no sync". Phase 3 delivers "no data lost while the relay is gone". Phases 4 and 5 close the browser and trust gaps.

## Risks
- **Battery and data on phones.** Never auto-enable member-relay, AutoNAT-server or mailbox-host roles on mobile.
- **Peer-relay abuse.** Relay only for HMAC-proven group members, with tight limits. Reuse the #123 rate-limit work.
- **PEX address poisoning.** Group-HMAC'd, membership-gated, Noise on dial, and a bounded number of addresses per peer.
- **Complexity on sensitive paths** (`engine/behaviour.rs`, `connection.rs`). Each item gets its own e2e scenario before merge.
- **libp2p 0.56 → newer** (#116) may be needed for the webrtc/wasm work. Do it as a separate step first.

## Decisions needed
- Is there an always-on device in the target deployments (Mediterranea household desktop, NAS)? That decides how much Phase 3 buys.
- Opt-in or opt-out for member-relay and AutoNAT-server roles on desktop builds?
- Browser priority: Phase 4 before or after Phase 3?
- Invite format change in Mediterranea (Phase 1 item 4): acceptable?
