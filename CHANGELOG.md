# Changelog

## Unreleased

## v0.11.0 — 19/12/2026

Crate versions: `wavesyncdb` 0.11.0, `wavesync_relay` 0.5.0, `wavesync_anchor`
0.1.0 (new), `wavesyncdb_derive` 0.3.1 (unchanged).

Milestone M2, "relay optional": peers that have met keep syncing when the
relay is down, replaced or split; members introduce each other (PEX), can
relay for each other and host the encrypted mailbox; browsers connect
directly to native peers; and relay-facing identifiers rotate daily. Every new
role is opt-in. 0.10.1 was prepared but never published; its fixes ship
here (see the v0.10.1 section below). Deploy relay 0.5.0 first, then upgrade
every peer together.

Apps enabling the native `browser-listener` feature must copy the root
`[patch.crates-io]` entry for `webrtc-dtls` (vendored 0.11.0 with the upstream
0.12 named-curve fix) until upstream publishes it.

> **BREAKING — upgrade all peers together.** Relay-facing group identifiers
> now rotate daily (below). A peer with this change and a peer without it
> never meet through any relay, rendezvous server or mailbox host: no
> introductions, no shared rendezvous namespace, no shared mailbox log, no
> push wakes between them — and there is no error, they just stay apart.
> LAN (mDNS), direct connections, PEX and member relays still work across
> versions because the peer-to-peer protocol is unchanged. Needs a MINOR
> bump. No relay change: any relay that serves 0.10.x serves this.

### Changed

- **No infrastructure can link a group across days any more (M2 phase 5,
  item 12).** Relays, the rendezvous server and mailbox hosts used to see
  each group's stable effective topic as the rendezvous namespace, the
  presence (`AnnouncePresence` / `PeerJoined`) topic, the mailbox log name
  and the push `RegisterToken` / `NotifyTopic` topic. They now see a per-day
  relay id, `"wavesync2-r" + hex(BLAKE3-keyed(K, "wavesync-relay-id" ||
  utc_day))` with `K` derived from the group key (new module
  `wavesyncdb::relay_id`). This covers the primary relay and every
  secondary relay held by multi-homing (presence, `PeerJoined`, push
  tokens), and every mailbox host: the relay, open/blind anchors
  (`wavesync_anchor`) and member peers hosting the mailbox. Overlap windows
  absorb clock skew and the day boundary: presence and rendezvous use
  yesterday's and today's ids (re-announced on every relay after
  midnight); the mailbox appends under today's id on every host and drains
  every unfinished day of the last 8 days on every host, with one cursor
  per host and day (new table `_wavesync_mailbox_host_days`); push tokens
  are registered for yesterday through six days ahead on every relay held,
  so a phone that sleeps up to six days still gets woken (each push-enabled
  group now costs 8 of a relay's 32 token rows per device, so at most 4
  push-enabled groups per device; aged-out ids are unregistered). A member
  mailbox host (own-groups mode) recognises its own groups' ids for the
  days around its clock (appends: yesterday to tomorrow; fetches: the
  drain window plus a day) and still stores an append only if it decrypts
  under the group's mailbox key. Mailbox sealing is unchanged (the AEAD
  still binds the stable effective topic, which is never sent).
  Peer-to-peer messages (topic field, HMAC, PEX, member-relay checks) are
  unchanged. On upgrade, a device that had used the relay mailbox drains
  its old stable-topic log once (its single-relay cursor still migrates to
  the primary relay), so entries appended before the upgrade are not lost,
  and drops its old stable-topic push-token row at the same moment. Not
  hidden: hosts still see stable peer ids, IP addresses and push tokens,
  which can be correlated across days.

### Added

- `wavesyncdb::relay_id`: `RelayIds`, `relay_id()`, `current_period()`,
  `PERIOD_SECS`, `RELAY_ID_PREFIX`, and the hidden test hook
  `set_period_offset_for_testing()` (simulate another UTC day).
- e2e (`tests-e2e/tests/relay_rotation.rs`): one-day skew still meets via
  the relay; two days apart does not until a runtime day change; both-offline
  mailbox delivery across a day boundary; the relay's logs, metrics and
  mailbox store never contain the group topic; split relays a day apart
  meet through a secondary relay, whose logs never contain the topic
  either. The test peer takes `RELAY_PERIOD_OFFSET_DAYS` and
  `POST /relay_period_offset`; the harness gained `relay_logs`,
  `relay_logs_of` and `set_relay_period_offset`.

- **Member relays: `with_member_relay(true)` (M2 Phase 2 item 7).** Off by
  default and never switched on automatically. The node runs a libp2p
  circuit relay v2 server for verified members of its own
  passphrase-protected groups only: the relay's reservation and
  circuit-source limiters admit only peers that passed a group MAC check on
  their current connection; everyone else is refused. Limits: 8
  reservations (2 per peer), 8 circuits (2 per peer), libp2p's per-circuit
  caps (2 min, 128 KiB) and request rate limits. The role is advertised in
  PEX answers; members holding a direct connection to a member relay
  reserve a circuit through it (one slot), advertise it via identify / PEX,
  and dial each other through it when no direct path exists, so two
  members with no direct path (symmetric NAT + cone NAT) keep syncing
  through a home desktop when the relay is down. DCUtR attempts the upgrade
  through the member as through the relay. A member relay confirms its own
  global / LAN listen addresses as external (reservations must name an
  address). New diagnostics: `member_relay_reservations_accepted`,
  `member_relay_circuits_accepted`, `member_relay_requests_denied`,
  `member_relay_reservations_held`. With the role off nowhere, nothing
  changes.
- **Peer exchange `/wavesync/pex/1.0.0` (M2 Phase 2 item 6).** A group
  member asks the members it is connected to for the addresses of the
  other members THEY are connected to: once when a peer first passes the
  group check on a connection, at +10 s and +30 s, and every ~60 s
  (jittered). One surviving path into the group (a LAN neighbour, a cached
  address, any relay, an invite) now rebuilds the whole mesh without the
  relay's introductions. Requests and answers carry the group topic and a
  MAC with the group key (over a message that names the requester, so
  neither can be replayed elsewhere); an unknown topic is silently ignored
  and a MAC failure rejects the peer for that group with the usual backoff.
  Answers for a group list only that group's members on their current
  connection (never across groups) and are bounded (16 peers × 8
  addresses, one answer per peer and group per 5 s). Received addresses
  are untrusted hints: validated like identify addresses, cached with the
  new `pex` kind (`AddrKind::Pex`, ranked below every first-hand address),
  then dialed through Noise; nothing syncs before the group check passes.
  New diagnostics: `pex_requests_served`, `pex_addrs_learned`. Additive
  protocol: older peers do not negotiate it and are unaffected.
- **Mailbox hosting off the relay (M2 item 9).** Any opt-in peer can now
  serve the mailbox (`/wavesync/mailbox/1.0.0`, unchanged) the way the
  relay does, so a write made while every other member is offline survives
  even when the relay is down or replaced.
  - `WaveSyncDbBuilder::with_mailbox_host(bool)` (off by default; never
    enable it on phones) hosts the mailbox for this node's own groups and
    stores an append only if it decrypts under the group's mailbox key.
    `with_mailbox_host_config(MailboxHostConfig)` sets limits, a separate
    fsync-per-append SQLite file, or `MailboxHostConfig::open()`: a blind
    host for any topic (relay trust model). New public module
    `wavesyncdb::mailbox_host` (`MailboxHostConfig`, `MAILBOX_HOST_MARKER`).
  - The relay's caps and rate limits (#123/#125) apply unchanged: per-peer
    and per-public-IP budgets for appends (count and bytes) and fetches,
    per-entry, per-topic and global byte caps with oldest-first eviction,
    a 7-day TTL. Entries live in `_wavesync_mbox_host_*` tables (internal,
    never synced).
  - Hosts advertise `/wavesync/mailbox-host/1.0.0` (inbound only) in
    identify. Clients append every write to every reachable host (the
    primary relay plus connected host peers) and drain all of them. Drain
    cursor, epoch and the append watermark are now kept per host
    (`_wavesync_mailbox_hosts`), so a new or returning host is re-healed
    from its own watermark instead of silently missing writes. The legacy
    single-relay cursor migrates to the primary relay once and keeps being
    mirrored for older binaries. No wire change; old relays and old clients
    are unaffected.
- **`wavesync_anchor`: headless always-on node (M2 item 10).** A new
  binary (`wavesync-anchor`, Docker image `wavesync_anchor/Dockerfile`,
  built from the repo root) that runs a blind mailbox host plus an AutoNAT
  server, optionally holding relay reservations, and prints / writes its
  connection hints for clients (`with_peer_hints`). Full group-member mode
  is not offered (it would need the app's schema).

- **Peers that met before reconnect without the relay or LAN discovery
  (M2).** The peer-address cache (`_wavesync_peer_addrs`) used to hold only
  each connection's remote endpoint: a circuit through the relay, or an
  inbound source address. And every start bound a new random port, so once
  both peers had restarted, every cached address was stale. Two peers that
  synced yesterday could not find each other today with the relay down.
  Now:
  - the cache also learns each peer's identify-reported listen addresses,
    once the peer has proven group membership (a verified sync request or
    push). Each row is tagged `dialed` / `listen` / `observed` / `circuit`
    (old rows read as `legacy`), with at most 8 per peer;
  - the startup pre-dial and the reconnect sweep dial direct addresses
    first (global, then LAN), and circuits only through the relay we are
    connected to;
  - the engine re-binds the listen ports of its previous run (saved in
    `_wavesync_meta`) and falls back to a random port if they are taken.

  New builder options: `with_stable_listen_port(bool)` (default `true`) and
  `with_listen_port(u16)` (a fixed port for hosts with a firewall rule or
  port forward). New `peer_addrs` API: `AddrKind`, `AddrScope`,
  `RankedAddr`, `record_learned`, `load_ranked`, `prune_peer`,
  `addr_scope`, `addr_rank`, `is_cacheable_addr`, `is_circuit_addr`,
  `circuit_relay_peer`, `load_listen_port`, `save_listen_port`,
  `MAX_ADDRS_PER_PEER`. No wire change. The table gains a `kind` column
  (added idempotently; older binaries keep working on a migrated
  database).
- **IPv6 and TCP listeners (M2).** QUIC already listened on IPv6 (`::`)
  by default and advertised global IPv6 addresses over identify; those are
  now cached and ranked as direct addresses. A test covers reconnecting
  over IPv6 alone from the cache. With `with_tcp_enabled(true)` the engine
  now also *listens* on TCP, IPv4 and IPv6 (before, it built the TCP
  transport but never listened, so TCP could only dial out). An IPv6 or TCP
  listen failure is logged and never fails startup.
- **Multi-homing: reservations on several relays at once (M2).** New
  `WaveSyncDbBuilder::with_max_active_relays(n)`. With fallbacks configured
  the default is now 2: the node dials the primary and the first fallback
  together, listens on a circuit, announces presence and registers its push
  token on each, and accepts peer introductions (`PeerJoined`, `PeerList`)
  from either. Members whose primaries differ now meet, and when the
  primary drops a secondary that already holds a reservation is promoted at
  once (`Snapshot::relay_failovers` counts it). The mailbox and write
  notifications still use the primary only. `NetworkStatus::relays` (new,
  `RelayInfo`) lists every relay with its state; `relay_status` stays the
  primary's. `with_max_active_relays(1)` restores the single-relay
  behaviour. No wire change; old relays need nothing (each relay just sees
  one more reservation per multi-homed peer).
- **Connection hints for invites (M2).** New `PeerHints` (`wavesyncdb::hints`):
  a compact base64url string with a peer's id, its best direct addresses
  (and browser-listener address) and its relays.
  `WaveSyncDb::connection_hints()` produces one for this node; apps put it
  in their invite. `WaveSyncDbBuilder::with_peer_hints(..)` pre-dials such a
  peer at startup, and `WaveSyncDb::add_peer_hints(&hints)` does so at
  runtime, so a new device reaches the inviter with the relay down and no
  LAN. Hints are untrusted addresses: connections are Noise-authenticated
  and nothing syncs before the group HMAC check; decoding is size-capped.
  The browser client gained `WebSyncClient::dial_peer_hints(&str)` (dials
  the WebRTC-direct addresses). New `NetworkStatus::listen_addrs` and
  `EngineCommand::DialPeerHints`.
- **Opt-in AutoNAT v2 server (M2).** `with_autonat_server(true)` lets other
  peers test their reachability against this one, so NAT detection no
  longer depends on the relay. Off by default (it costs a dial per probe;
  meant for desktops and servers). `Snapshot::autonat_probes_served` counts
  answered probes.

### Fixed

- **Peers sometimes never learned each other's listen addresses.** A just
  started engine that connected before its listeners had reported every
  interface address sent one identify push per address. That overflowed
  libp2p's limit of 10 identify streams per connection and could drop the
  initial identify exchange. The engine now handles the listen-address
  burst (normally about 1 ms, at most 250 ms) before dialing sync peers.
- **Relay failover never reached a single fallback.** The reconnect loop
  rotated to the next relay every 4 ticks but, once backed off, dialed only
  every 8th tick, so with exactly one fallback every dial went to the dead
  primary. Rotation now happens together with a dial: consecutive dials
  walk the relay list (primary, fallback, primary, …), with the backoff
  growing after each full pass (5, 10, 20, then 40 s).
- **A push wake could report `TimedOut` although the mailbox had already
  delivered its data.** After a suspension the engine reconnects to the
  relay and drains the mailbox on its own; when that finished before the
  push wake started listening, the wake never saw `MailboxDrained`. The push
  wake now replays the entries drained since the last suspension gap (so
  `MailboxDrained` may report the same entries twice), and a page from an
  abandoned drain session no longer advances the next session.

- e2e (`tests-e2e/tests/relay_outage.rs`): relay single-point-of-failure
  scenarios: relay killed after sync (open, cone and symmetric NAT), relay
  killed plus an IP change, relay redeployed with a new identity key (pinned,
  and with the new key as a fallback), members split across two relays, and
  first contact with the relay down. Each asserts the desired outcome; those
  that fail today are ignored with the milestone item expected to fix them.
  The harness can now kill relays, replace the relay's identity, start extra
  relays, give peers relay fallback lists, and move a peer to a new IP.
- **Browsers connect to native peers directly, without the relay (M2
  Phase 4).** New opt-in `browser-listener` cargo feature and
  `WaveSyncDbBuilder::with_browser_listener(port)`: a desktop/server node also
  listens on WebRTC-direct (`/udp/<port>/webrtc-direct`). The address, with
  its `/certhash/`, is advertised through identify and the relay's peer list,
  and is reported in `NetworkStatus::browser_listen_addrs`. The DTLS
  certificate is persisted in `_wavesync_meta`, so the certhash survives
  restarts. The browser client gained the WebRTC transport: it dials a
  native peer's direct address as soon as it learns it (identify, relay peer
  list, or cache), then closes the relay circuit. Cached direct addresses
  are dialed at page load without waiting for the relay, so a page whose
  relay is down still syncs with the native peers it met before. New
  `WebSyncClient::dial_peer(addr)` connects to a known address (invite,
  bootstrap) with no relay at all, and `WebSyncStatus::direct_peer_ids`
  lists peers reached over a direct connection. Same sync protocols and HMAC
  checks; no wire, protocol-id or derivation change. Native nodes never dial
  WebRTC (the transport is listen-only), so native ↔ native is unchanged.
  Off by default; old peers and relays need nothing.

### Fixed

- Browser client: a peer that held two connections (for example a relay circuit and a
  direct one) could be dropped from `connected_peer_ids` when either one closed;
  it now stays connected until its last connection closes.

## v0.10.1 — 19/12/2026 (not published; included in v0.11.0)

Crate versions: `wavesyncdb` 0.10.1, `wavesync_relay` 0.5.0,
`wavesyncdb_derive` 0.3.1 (unchanged).

Sync-correctness and hardening release. No wire-protocol, key/topic-derivation
or on-disk-format change: 0.9.x, 0.10.0 and 0.10.1 peers sync with each other,
and peers can be upgraded one at a time. Relay 0.5.0 serves every 0.9.x/0.10.x
client; deploy it first, as usual. Relay operators: the mailbox metrics changed
(see "Security (relay)"), and the bundled Grafana dashboard is updated to match.

Mixed-fleet notes: the fixes are receiver-side, so a peer still on 0.10.0 keeps
the old behaviour until it is upgraded (for example, it still rejects some
REAL values (#121) and still skips NULL cells in catch-up (#119)). Until every
peer is upgraded, reconcile between old and new peers may re-run on rows
holding NULLs; this is extra traffic, not divergence.

### Fixed

- **A peer can no longer make us reserve a whole frame's worth of memory
  by sending only a length prefix (#129).** The sync, push, mailbox and
  auth codecs (and the relay's copies) allocated the size announced by the
  unauthenticated 4-byte prefix before any payload arrived: up to 64 MiB per
  stream for sync frames. Frames are now read incrementally, so memory grows
  only with bytes that actually arrive. Same framing and limits; no wire
  change.

- **Honest peers are no longer rejected for some REAL (float) values
  (#121).** A receiver checks a message's HMAC by re-serializing the message
  it parsed. serde_json's default float parser can land one ULP off (e.g.
  `906.7979265841685` parsed as `…684`), so the re-serialized bytes differed
  from what the sender signed: a push put the sender into rejection backoff,
  and a catch-up response carrying the value was dropped every round. Floats
  are now parsed exactly (serde_json `float_roundtrip`), so verification
  sees the signed bytes again. No wire change, and the fix is on the
  receiving side: upgraded peers accept these values from 0.10.0 senders
  too, while a not-yet-upgraded receiver keeps rejecting them until it is
  upgraded.

- **A push no longer moves the browser engine's catch-up cursor past
  changes it hasn't seen (#122).** Every incoming push set the sender's
  catch-up cursor to the push's version. The sender's earlier versions can
  hold changes it never pushes (for example, writes it received from a third
  peer), so the next catch-up skipped them, and the browser engine never runs
  the reconcile pass that could repair that. A push now advances the cursor
  only when it directly follows it, as on native; otherwise the next
  catch-up moves the cursor.

- **The browser engine acks a push only after it commits (#122).** Like the
  native engine before #122, the web client sent `PushAck` even when applying
  the push failed (nothing persisted). The sender then dropped the push from
  its redelivery set. A failed apply now leaves the push un-acked, so the
  sender redelivers it.

- **A new column's value is kept even when it arrives for a row deleted
  here (#129, follow-up to #117).** During a staged rollout, a cell for a
  column this build doesn't know yet was dropped instead of quarantined if
  the row was locally deleted: the delete check only looked at known
  columns. When that cell belonged to a re-insert whose other cells arrived
  separately, the row came back without it, permanently. Such cells are now
  quarantined as well; on upgrade they replay through the normal path, where
  a cell the delete really dominates is still discarded.

- **Synced row values are no longer written to the log at INFO (#129).**
  Every inbound sync request was logged with its full contents, so pushed
  changesets (row values included) landed in logcat / os_log. The INFO line
  now carries only the message kind and sizes; the full payload is logged at
  TRACE. A non-ASCII topic from a peer could also panic the native engine's
  topic shortener used in log fields; it now cuts on a character boundary.

- **A failed clock read no longer lets stale remote data overwrite newer
  local data (#129).** When reading a row's local clock failed during a
  remote apply (I/O error, corruption), the native engine treated it as "no
  local state": a stale delete removed a newer row, and a stale cell
  overwrote a newer value, and the apply committed. The error now rolls the
  apply back; the sender gets no ack and no cursor moves, so the changes are
  re-delivered.

- **HMAC verification can no longer fail open (#129).** The native engine
  verified a message's tag only if re-serializing it succeeded; on a
  serialization error it skipped the check and applied the message. Every
  verify site now goes through one helper that treats a serialization error
  as a failed verification and drops the message. (Not reachable with
  today's message types; the browser engine already failed closed.)

- **A malformed reconcile range no longer crashes the engine (#127).** A
  reconciliation entry whose lower bound sorted after its upper bound made
  the receiver slice its cell list backwards and panic — on the web this
  aborted the whole sync module. Such entries are now dropped (with a
  warning) and the rest of the message is still processed.

- **A row deleted and re-inserted in one drain no longer disappears on
  receivers (#128).** When one drain held a DELETE and a re-INSERT of the
  same primary key (a transaction through `db.inner()`, a multi-statement
  `execute_unprepared`, another process's writes, the startup backlog),
  receivers applied the delete instead of the re-inserted cells, although
  those cells were stamped above the delete's causal length. Receivers (native
  and browser alike) now apply the tombstone first and then adjudicate the
  cells against it, exactly as if the two had arrived separately: the row is
  recreated and reported as an Update (or an Insert if the receiver never held
  it), never as a lone Delete. Senders also stop shipping a tombstone that
  the same drain revives, so receivers still on 0.10.0 apply the row
  correctly too.

- **A field cleared to NULL now syncs through catch-up and reconcile (#119).**
  `get_changes_since` dropped every cell whose value was NULL, not only the
  cells of rows that no longer exist. A peer that missed the live push kept
  the old value forever, and RBSR re-sent the stale cell on every tick. The
  query now tells an absent row apart from a NULL cell, so NULL cells reach
  the version-vector catch-up, the convergence digest and RBSR — matching
  the browser engine, which already included them.
- **Web and native now break NULL-vs-value ties the same way (#126).** The
  browser engine encoded a received NULL as empty bytes in the conflict
  tiebreak, while native (and the browser's own local NULLs) used `null`.
  At equal `col_version` the two targets picked different winners and never
  converged. Every tiebreak and fingerprint site now goes through one
  canonical encoding (`conflict::value_tiebreak_bytes`), byte-identical to
  what native already used, so existing native ordering is unchanged.
- **A local write is always stamped above every db_version already
  advertised (#120).** The local-write path stamped from its own counter,
  which ignored version-vector Lamport bumps and remote applies. After a
  catch-up from a peer far ahead, the next local write got a version far
  below the one other peers had recorded for this node, and a peer that
  missed the live push never received it through catch-up. The next version
  is now allocated inside the write transaction from the maximum of the
  in-memory counter, the shared cache and the persisted counter, and is
  persisted in that transaction. The shared cache only moves forward, and a
  late Lamport persist can no longer lower the stored counter.
- **A real-time push is acked only after it commits (#122).** The receiver
  sent `PushAck` and raised its catch-up cursor for the sender before the
  push was applied. When the 32-slot apply queue was full the push was
  dropped after the ack, and an apply that rolled back was acked too. The
  sender then stopped redelivering it, and the next version-vector round
  skipped it. The ack now comes from the apply loop once the transaction has
  committed; a full queue or a rollback leaves the request unanswered, so the
  sender's redelivery retries it. The push path raises the in-memory cursor
  only when the push's version directly follows it, so the cursor never
  claims versions this node doesn't hold.

No wire-protocol or on-disk-format change.

### Security (relay, `wavesync_relay` 0.5.0)

MINOR bump: new configuration knobs and changed metric labels. The relay's
frame readers also got the #129 incremental-read fix above.

- **Rendezvous no longer enumerates group topics (#124).** The stock
  libp2p-rendezvous server answers a `Discover` without a namespace with the
  registrations of every namespace, and on this relay a namespace is the
  group's derived topic — the string the mailbox and push handlers treat as
  a capability. One anonymous request listed every active group. The relay
  now runs its own copy of the rendezvous server (same wire format, protocol
  id `/rendezvous/1.0.0`, limits and TTLs) that answers a namespace-less
  `Discover` with `E_INVALID_NAMESPACE`. `wavesyncdb` clients always discover
  by namespace and are unaffected.
- **One client can no longer exhaust the global mailbox quota (#123).**
  Append rate state now survives disconnects (it used to be dropped when the
  peer's last connection closed, so reconnecting refilled it) and is keyed by
  PeerId *and* public source IP (IPv6 per /64), so minting fresh PeerIds no
  longer mints fresh budget. Appends are budgeted in bytes as well as count.
  When the global cap is reached, the relay evicts the oldest entries of the
  topic using the most bytes instead of refusing every tenant's appends;
  readers of the evicted topic see the usual gap → reconcile signal. New
  knobs: `MAILBOX_APPEND_BYTES_PER_MIN` (default 8 MiB),
  `MAILBOX_APPEND_BYTES_BURST` (default 128 MiB),
  `MAILBOX_IP_BUDGET_MULTIPLIER` (default 4; 0 = PeerId only).
  `MAILBOX_MAX_ENTRY_BYTES` stays at 4 MiB: clients send whole changesets and
  whole rows, so a lower cap would reject entries accepted today.
- **Mailbox Fetch is rate limited and no longer runs on the event loop;
  metric topic labels are bounded (#125).** Fetch (up to 8 MiB read per
  request) had no rate limit and, like Append, awaited SQLite inside the
  relay's single swarm loop, so one client looping Fetch stalled
  reservations, circuits, identify and rendezvous for everyone. Fetches now
  spend a per-peer / per-IP budget (new `MAILBOX_FETCHES_PER_MIN`, default
  120) and are refused with the existing `RateLimited` error; store work runs
  on background workers (appends on one worker, in arrival order, so seq
  assignment is unchanged) and answers flow back through a channel. A full
  append queue answers `RateLimited` too. Metrics: each relay process now
  labels at most 256 distinct topics, later ones fold into `topic="other"`
  (rendezvous registrations, push notifies, mailbox fetches, circuits);
  `relay_mailbox_appends_total` drops its `topic` label (outcome only, new
  outcome `busy`); new counter `relay_mailbox_fetches_rate_limited_total`.
  The Grafana dashboard is updated to match.

## v0.10.0 — 18/12/2026

Crate versions: `wavesyncdb` 0.10.0, `wavesyncdb_derive` 0.3.1 (unchanged),
`wavesync_relay` 0.4.0 (unchanged).

Security and data-loss release. No wire-protocol, key/topic-derivation or
on-disk-format change: 0.9.x and 0.10.x peers sync with each other, and
relay 0.4.0 serves both.

### Breaking
- **iOS Dioxus apps must enable the new `dioxus-ios-lifecycle` feature (#113).**
  The UIKit lifecycle observers (and the `objc2` / `objc2-foundation` /
  `objc2-ui-kit` / `block2` deps) moved out of `dioxus` into this additive
  feature, because UIKit's `UIApplication` symbols are illegal in app
  extensions and a Notification Service Extension built with `-force_load`
  pulled them in. Without the feature, iOS builds compile a warn-noop
  listener: `use_auto_lifecycle` and auto-resume (the #111/#112 fast-recovery
  path) silently stop firing. Enable it on the **app** target only, never in
  an extension's dependency tree.

### Security
- **The managed-relay auth handshake is answered only for the configured
  relay (#118).** `AuthChallenge` was answered for *any* connected peer with
  the managed-relay API key plus a signature over the requester's nonce, so a
  LAN peer (mDNS), a bootstrap peer or anyone dialing in through a circuit
  could harvest the key. `AuthResult` was likewise accepted from any peer, so
  a forged rejection could make the engine emit `EngineFailed`. Both handlers
  now require the peer to be the trailing `/p2p/<id>` of the active
  `relay_server` (authenticated by Noise) and drop everything else without a
  response. A relay address with no pinned peer id matches nobody.
- **Dependency advisories.** `Cargo.lock` bumps `quinn-proto` 0.11.19
  (RUSTSEC-2026-0185, remote memory exhaustion via out-of-order stream
  reassembly), `rustls-webpki` 0.103.17 (RUSTSEC-2026-0098/0099/0104) and
  `crossbeam-epoch` 0.9.21 (RUSTSEC-2026-0204). This affects the relay
  binary and anything built from this workspace; downstream apps should run
  `cargo update -p quinn-proto -p rustls-webpki` themselves. The
  `hickory-proto` advisories need a libp2p upgrade (#116).

### Fixed
- **A column dropped as unregistered is quarantined and replayed instead of
  lost forever (#117).** During a staged rollout, a `ColumnChange` for a
  column the receiver had not registered yet was dropped after the chunk's
  `db_version` had already advanced, so the sender never re-derived it, even
  after the receiver upgraded. The cell now goes into
  `_wavesync_deferred_changes` inside the same transaction that advances
  `db_version`, and is replayed through the normal remote-apply path when
  `register_table` / `SchemaBuilder::sync()` makes the column known. A local
  edit with a higher clock still wins. **Deploy order:** ship this release to
  every peer *before* any app release that adds a column, because the
  quarantine runs on the receiver.
- **`use_synced_table` / `use_synced_row` could serve a stale snapshot indefinitely after a
  write (#115).** The process-wide table cache the hooks paint from is written only by a *live*
  driver, so a write that landed while no driver for that table was mounted — the common "editor
  screen saves and navigates away on success" shape, or a background-sync process sharing the DB
  file — left it holding the pre-write snapshot with nothing to correct it. Every later mount
  took the cache hit and republished that stale list *without ever querying*, so the row stayed
  invisible until the app was resumed or restarted (a resume bypasses the cache, which is why
  backgrounding the app "fixed" it). The write itself always persisted, making this look exactly
  like a lost write. The cache is now a **first-paint hint only**: the drivers still publish it
  immediately for instant re-navigation, then always query and publish the verified snapshot —
  so a start with a warm cache publishes twice, and a hit can no longer outlive its own
  correctness. A failed initial query falls back to the hint rather than blanking a populated
  list. The browser hook (`use_synced_table_client`) had the identical shape over IndexedDB and
  got the same treatment.
- **Fast resume after Doze / long suspension (#111).** Resume now uses the
  suspension-gap detector to force a full reconnect after a frozen process,
  and a resume after 60s or more in the background sends `NetworkTransition`
  instead of `Resume`. Measured held-Doze recovery on a Pixel 10 Pro went
  from about 22s to 2.9s.
- **Android detects default-network changes while foregrounded (#112).** A
  WiFi→cellular switch with no lifecycle edge used to wait on the dead-socket
  path (about 36s). The lifecycle poller now watches the default network
  handle and sends `NetworkTransition` behind a 3s flap guard (2.9s measured).
- **Inbound relay-circuit connections are classified as relayed.** They were
  classified as direct, so the relay-cost meters undercounted, circuit
  redials were suppressed, and demotion could close a peer's only working
  circuit.

### Added
- **`WaveSyncDbBuilder::with_mailbox_append_after(Duration)` (#107).** An
  opt-in ack-threshold dial for the relay mailbox: the fast-path append is
  deferred for the window and skipped when every peer has acked, so
  steady-state LAN/direct groups stop appending every write to the relay.
  Default off (unchanged behaviour). New counter `mailbox_appends_skipped`.
- **Per-peer delivery-backlog diagnostics (#88).** `PeerInfo` gains
  `unacked_pushes` and `oldest_unacked_push_age_ms`; diagnostics gain
  `catchup_rounds` and `catchup_responses_applied`. All serde-default
  additive.
- **iOS NSE fallback text (#92).** When composition yields no content, the
  Notification Service Extension template reads the app-written
  `.wavesync_notification_fallback.json` (matched to the user's locale)
  before falling back to the APNs placeholder. Not yet verified on a device.
- **`WAVESYNC_M1_DIAG=1`** makes the engine log a connectivity
  classification line about every 30s, for field diagnostics.

## v0.9.0 — 20/07/2026

### Fixed
- **Capture trigger stale-scan could drop a sibling table's triggers, silently stopping its
  sync (#96).** `ensure_triggers`'s cleanup pass matched existing triggers with a `LIKE
  '_wavesync_tr_{table}_%'` prefix scan, which also matches a different table whose name starts
  with the same prefix plus `_` (e.g. registering `meal` could classify `meal_plan`'s own
  triggers as stale and drop them) — every subsequent write to the victim table then produced no
  capture rows at all, with no error anywhere. Which table lost coverage depended only on
  build-time `inventory` registration order. Fixed with an exact-shape predicate
  (`is_own_trigger`) that only ever matches a table's own trigger names, never a sibling's; the
  drop set can now only shrink, never grow. `register_table` also detects the resulting damage
  signature (shadow clock present, zero own triggers survived) on a table's next registration and
  repairs it by synthesizing capture rows for every row with no clock coverage — tombstones and
  already-covered rows are left untouched, and the user table itself is never mutated (an earlier
  `INSERT OR REPLACE`-based repair was rejected because it cascades `ON DELETE` actions onto
  child rows under `foreign_keys=ON`). The same repair also self-heals the documented
  `DROP TRIGGER` downgrade escape hatch. Known limitation: only a *complete* trigger loss is
  detected/repaired — a row updated (not inserted) during the gap keeps a stale-but-present clock
  entry and isn't recovered.
- **Browser peers advertise `/wavesync/snapshot/4.0.0` again (shared wire codecs; web<->native
  sync over the network was broken since the 4.0.0 cutover).** The wasm32 browser engine kept
  a hand-copied snapshot/push codec that still hardcoded the old `3.0.0` protocol id, so a
  browser peer and a native peer shared no common libp2p stream protocol and negotiation
  failed outright — silently, since browser↔browser and native↔native sync each worked fine on
  their own. Both engines now import one codec definition from a new target-independent
  `wavesyncdb::wire` module, so the id string cannot drift apart again.

### Changed
- **Logging emits `tracing` natively (#69).** `wavesyncdb` and `wavesync_relay` now emit
  `tracing` events directly instead of going through the `log` facade (~500 call sites migrated).
  The `log` bridge is preserved (`tracing = { features = ["log"] }`), so existing `env_logger` /
  `android_logger` consumers keep working with zero changes, and `RUST_LOG` filtering semantics
  are unchanged. Structured spans are new visibility for `tracing` subscribers only — plain `log`
  consumers see the same messages as before, without span context.
  **Breaking:** `recommended_log_filters()` returns a `&'static str` `EnvFilter`/`RUST_LOG`
  directive string instead of `Vec<(&str, log::LevelFilter)>` tuples. Migration: pass it to
  `EnvFilter::new(format!("info,{}", wavesyncdb::recommended_log_filters()))` or
  `env_logger::Env::default().default_filter_or(...)`. See `REQUESTS.md` Breaking Changes.

### Added
- **Structured spans on sync entry points.** `#[tracing::instrument]` spans cover the local
  write path (`handle_local_changeset`), catch-up (`handle_version_vector_request`,
  reconcile handlers), real-time push (`handle_push_request`, `apply_remote_changeset`), and
  `initiate_sync_for_peer` / `drain_and_dispatch`, carrying `peer`, `topic`, `db_version` /
  `my_db_version` / `your_last_db_version`, `n_changes`, and `committed` fields as applicable;
  HMAC-reject events carry a `reason` field. All spans `skip_all` — changesets and DB handles
  are never `Debug`-formatted into span fields. Relay-side spans cover rendezvous, circuit, and
  push-registration paths.
- **Relay Prometheus `/metrics` endpoint.** The relay exposes an OpenMetrics HTTP endpoint
  on `METRICS_ADDR` (default loopback `127.0.0.1:9464`, configurable to `0.0.0.0:9464` for
  remote scrape). Metrics include: circuit reservation time per topic (billing meter for
  relay-mediated sync sessions; per-circuit bytes unavailable from libp2p — global
  per-transport bytes exposed instead), reservation / rendezvous / push notification counters,
  and libp2p bandwidth families (aggregate + per-protocol/direction).
- **Tombstone retention (#41).** Deleted rows' tombstones are now aged out
  after a retention window (default 7 days;
  `WaveSyncDbBuilder::with_tombstone_retention` / `without_tombstone_gc`),
  bounding shadow-table growth, new-peer onboarding payloads, and digest
  work by *current data* instead of all-time deletes. The deleter's
  wall-clock stamp travels on the wire (`ColumnChange::deleted_ts`), so
  every replica ages a tombstone from the same instant: expired tombstones
  vanish from catch-up, digests, RBSR, and conflict resolution
  simultaneously on all peers, keeping reconcile digests equal no matter
  when each peer physically garbage-collects. The setting is persisted in
  the database so background-sync processes follow the same rule; the web
  engine mirrors it (`WebSyncConfig::tombstone_retention_secs`).
  **Documented tradeoff:** a peer offline longer than the retention window
  can resurrect rows deleted in its absence — tune the window to the data.
- **Relay push-wake coalescing (#76).** The relay now suppresses redundant
  per-device wake pushes within a configurable window of a device's last
  wake: a burst of writes to the same topic costs one push, not one per
  write. Platform-aware — `--apns-coalesce-secs`/`APNS_COALESCE_SECS`
  (default `900`, 15 min: APNs allows only a handful of silent pushes per
  device per day) and `--fcm-coalesce-secs`/`FCM_COALESCE_SECS` (default
  `0`, disabled: FCM has no comparable daily cap and the existing
  topic-keyed send debounce already smooths bursts). Composes with, doesn't
  replace, the existing debounce. A suppressed send is not a delivery
  failure — push is a best-effort wake hint and the next catch-up sync
  delivers the data regardless; suppressed sends are logged and counted
  under a new `relay_pushes_sent_total{outcome="coalesced"}` label. Retried
  sends stay exempt (already-committed).
- **iOS QUIC bind A/B toggle (experimental, #73).**
  `WaveSyncDbBuilder::with_ios_unspecified_quic_bind(bool)` (default
  `false`) plus a runtime env override, `WAVESYNC_IOS_UNSPECIFIED_QUIC=1`
  (settable from an Xcode scheme without a rebuild), switch iOS from its
  concrete-interface QUIC bind to the unspecified-address bind every other
  platform already uses, and disable the associated interface-watch tick.
  Exists purely to produce an on-device verdict between the two bind
  strategies — see `docs/ios-device-protocol-2026-07.md`. No-op on
  non-iOS platforms; zero behavior change at the default.
- **`WaveSyncPushHandler.backgroundSyncTimeoutSecs` (iOS, #79).** The
  background-sync deadline passed to the Rust FFI on a push wake is now a
  host-app-tunable `public static var` (default `25`, unchanged) instead of
  a buried literal. Rust's internal `background_sync` timers
  (`fallback_after`, `completion_grace`) now scale to whatever timeout is
  passed in, so a shorter grant still leaves room for the fallback/linger
  windows to complete before the hard deadline — identical values to before
  at the default 25s.
- **iOS deployment templates and docs (#75).**
  `wavesyncdb/src/ios/{Entitlements,Info}.template.plist` — a relay-only
  entitlements/Info.plist starting point (APNs background wake only, no
  local-network/Bonjour/multicast keys, each omission commented with its
  rationale) — plus `website/content/docs/17-ios-deployment.md` (entitlements
  matrix, `.p8` APNs setup against the relay's `APNS_KEY_ID`/`APNS_TEAM_ID`/
  `APNS_BUNDLE_ID`/`APNS_SANDBOX` config, and the coalescing/timeout knobs
  above) and `docs/ios-device-protocol-2026-07.md` (the on-device
  measurement checklist for #73/#74/#77/#79).
- **Alert-class relay pushes + Notification Service Extension support (#78).**
  A changeset that touches a `SyncNotify`-visible table now wakes iOS peers
  with an unbudgeted APNs ALERT-class push instead of the budgeted silent
  one — real-time delivery for user-relevant changes, not throttled by the
  daily silent-push cap. **Zero user data crosses the relay for this:** the
  only new wire field is `NotifyTopic.visible: bool`, a metadata flag
  computed sender-side from the changeset's table names — no row content,
  no app-supplied text. The alert's title comes exclusively from the relay
  operator's `APNS_ALERT_TITLE` env var (default `"Nueva actividad"`), the
  same placeholder for every alert on that deployment; the real
  per-notification text is composed entirely on-device, after the normal
  end-to-end-encrypted sync completes, and never touches the relay. Per-device
  anti-spam guard is `ALERT_COALESCE_SECS` (default 30s, independent of the
  silent class's `APNS_COALESCE_SECS`), and `apns-collapse-id` keeps a burst
  of alerts for one topic to a single Notification Center entry.
  Complementary iOS library support (`wavesyncdb`, iOS targets only):
  an on-disk group-key cache (`.wavesync_group_keys.json`,
  `WaveSyncDbBuilder::with_group_key_cache`, default on) lets a Notification
  Service Extension load an already-derived 32-byte group key instead of
  running the Argon2id KDF, whose ~19 MiB footprint the NSE's ~24 MB memory
  cap can't afford. **This is a structural guarantee, not a convention:**
  when the NSE's sync path sets `key_cache_load_only`, the code branch that
  would call `GroupKey::from_passphrase` is unreachable — a cache miss
  returns `GroupKeyLoadOnlyMiss` instead of falling back to deriving, so the
  KDF cannot run inside the extension under any code path. A new FFI entry
  point, `wavesync_nse_handle_push`, runs a budget-scoped one-shot sync and
  returns the latest captured `SyncNotify` notification's title/body (or
  `None` on timeout / cache miss / nothing notify-worthy), and a
  `WaveSyncNotificationService.swift` template + `wavesync_app_group_container`
  helper let an app share its database with the extension via an iOS App
  Group. The NSE's failure mode is always safe: if it can't finish (killed,
  cold key cache, no App Group), the operator's placeholder banner is shown
  as-is and the data still syncs on the next catch-up — the extension is
  purely a content upgrade, never a sync dependency.
- **Web relay auto-reconnect (#30).** The browser engine no longer stops
  syncing for the rest of the page's lifetime after its first relay
  disconnect: it now redials with exponential backoff (1s, capped at 30s,
  ±25% jitter per attempt), one dial in flight at a time, and resets fully
  on a successful reconnect. The attempt counter is exposed as
  `WebSyncStatus.relay_reconnect_attempts` (lives on the web status type,
  not `diagnostics::Counters`, which is native-gated).
- **Web physical tombstone GC.** Aged tombstones were already excluded from
  every web sync/reconcile surface but were never physically deleted, so
  the browser's `__deleted` rows grew without bound. `ShadowStore` gained
  `gc_aged_tombstones` (implemented for `MemoryStore` and the IndexedDB
  `BrowserStore`; no-op for `EphemeralStore`) built on the same
  target-independent `gc_aged_tombstones_core` free function the native
  side shares, so eligibility matches the exclusion logic exactly. The
  browser engine runs a reap pass over IndexedDB at startup, honoring
  `WebSyncConfig::tombstone_retention_secs` / the new
  `WebSyncConfig::without_tombstone_gc()` escape hatch. A post-GC
  digest-equality test (`web_native_convergence.rs`) confirms native and
  web stores still converge to the same digest after each side collects on
  its own schedule.
- **Web HMAC rejection backoff (mirrors Rule 2.8).** The browser engine now
  shares the native engine's rejection module: a peer that fails a group's
  HMAC for a topic we hold is rejected for that group with the same
  time-boxed exponential backoff (30s → 60s → … capped at 1h), skipped for
  dial/sync/fan-out while the window is open, and re-admitted on a later
  successful verify. Traffic on a topic that matches none of our groups is
  still silently ignored, never rejected — unchanged from before.
- **Browser e2e CI (puppeteer vs in-repo relay + native peer) and
  wasm-bindgen-test coverage for the IndexedDB store.**
- **Web multi-group sync (#93).** A browser `WebSyncClient` can now join and
  serve more than one sync group over its single swarm, mirroring the
  native `WaveSyncNode::join_group` model: `join_group(user_topic,
  passphrase, kind)` / `join_group_with_key(user_topic, key, kind)` /
  `leave_group(handle)` / `default_group()` / `group(user_topic)` return a
  `WebGroupHandle` — a per-group scope for submitting writes, subscribing to
  changes, and reading its own IndexedDB-backed store, independent of every
  other joined group. Each group gets its own IndexedDB database (no shared
  table namespace across groups), and entity registration on wasm is now
  scope-aware: `#[wavesync(scope = ...)]` (carried on the target-independent
  `SyncEntityDescriptor` the derive macro now emits) decides which groups an
  entity's rows replicate to, the same as on native. Joined groups persist
  their derived key across a reload and rejoin automatically without
  re-prompting for the passphrase (surfaced via `WebSyncStatus.joined_topics`,
  default group first). Idempotent per `user_topic`: a repeat join returns
  the live handle instead of re-deriving.
- **`WebSyncClient::force_resync()`.** Fire-and-forget "resync now" UI
  affordance: requests a full version-vector catch-up
  (`your_last_db_version: 0`, Rule 2.5) from every connected peer across
  every joined group, nudges relay re-announce, and kicks an immediate relay
  reconnect attempt if the link is currently down. Bandwidth-expensive by
  design; safe because CRDT apply is idempotent and persisted per-peer
  cursors are only ever advanced, never cleared.
- **`GroupKey::from_raw` is now public (#94, partial).** Wraps an
  already-derived (or otherwise sufficiently random) 32-byte key without
  running Argon2id — the raw-key half of #94's browser main-thread KDF
  stall. Pairs with the new `GroupKey::to_bytes()` accessor, which is what
  lets a joined group's derived key be persisted (e.g. for the reload
  auto-rejoin above) and rebuilt later via `from_raw` with no re-derivation.
  The main-thread stall itself (deriving fresh from a passphrase still blocks
  the calling thread for seconds on wasm) remains open — `from_raw` /
  `join_group_with_key` only help when the key was derived off-thread.

### Changed
- **Sync protocol 4.0.0.** The `deleted_ts` field is covered by message
  HMACs, making 3.0.0 peers incompatible (pre-1.0 hard bump; all peers of
  a group upgrade together, older peers log a protocol mismatch at
  identify time).

### Security
- **Argon2id passphrase derivation (breaking).** The group key is now
  derived exclusively with Argon2id (19 MiB, 2 passes, salted with the user
  topic) instead of a single fast BLAKE3 call. Each offline guess costs
  ~100 ms + 19 MiB instead of nanoseconds, closing the dictionary-attack
  vector against observers of the cleartext derived topic — including the
  relay operator. The salt makes precomputed tables useless across
  deployments. Breaking: `GroupKey::from_passphrase(passphrase, user_topic)`
  gains the salt parameter, and upgraded passphrase groups derive new
  `wavesync2-` topics — all peers of a group must run the same version
  (pre-1.0, no deployed users; older peers are silently ignored, never
  rejected). One-time derivation cost: ~100 ms native, a few seconds in
  the browser.

### Changed
- **Trigger-driven change capture.** Write capture no longer parses SQL text.
  Every registered table gets `AFTER INSERT/UPDATE/DELETE` triggers recording
  row changes into a permanent `_wavesync_changes` table, drained after each
  intercepted statement into the existing shadow bookkeeping (one
  transaction, drained rows purged in the same transaction). What this fixes
  by construction: expression UPDATEs (`SET count = count + 1`) sync the
  computed value instead of the literal expression text; `REPLACE INTO`,
  CTEs, and multi-statement scripts are captured correctly; BLOB columns
  sync (as lowercase hex strings — receivers store TEXT, a documented
  limitation); writes made via `db.inner()` or by a separate process sharing
  the database file (iOS background sync) are captured and drained on the
  next write or startup; a failed bookkeeping pass is retryable instead of
  dropped. Remote applies suppress capture inside the apply transaction so
  applied changesets are never re-broadcast.
- **Unified value encoding.** Push, catch-up, and conflict-tiebreak reads now
  all produce SQLite `json_object()` spelling (booleans as `0`/`1`), closing
  a documented sender/receiver byte asymmetry in tie-breaking. Dioxus model
  reconstruction decodes leniently (`0`/`1` ↔ `bool`), so in-place UI
  updates keep working across the spelling change. Mixed-version meshes
  interoperate; no protocol identifier bump.
- **`register_table` is now `async` and returns `Result`** — it installs the
  capture triggers itself, so manually registered tables (custom delete
  policies) sync correctly. Callers add `.await?`.
- The catch-up path no longer fails outright on tables containing BLOB
  columns ("JSON cannot hold BLOB values").

### Added
- **`use_synced_table_loaded` / `use_synced_row_loaded`.** Loading-aware
  Dioxus hooks that distinguish "still loading" from "loaded and empty/absent"
  — outer `None` only until the initial query resolves, `Some(..)` from then
  on (including on a failed initial query, which still counts as loaded).
  For one-shot hydration latches that must not fire on a mid-load empty read.
- **`WaveSyncDbBuilder::with_change_channel_capacity`.** Configures the
  per-group `ChangeNotification` broadcast channel capacity (default 1024,
  floor 16) for bursty writers whose subscribers need to keep per-row deltas
  instead of falling back to a debounced full-table reload.
- **Per-peer sync health on `PeerInfo`.** Each connected peer's entry gains
  `bytes_in`/`bytes_out` (relay + direct combined), `last_synced_at_ms`,
  `last_converged_at_ms`, and `sync_rtt_ms`. Timestamps are Unix epoch
  milliseconds sampled at the point a peer's data was applied or its
  reconcile digest matched ours; RTT is the last catch-up (version-vector)
  round trip. Never used as input to conflict resolution — display/health
  only. All fields are `#[serde(default)]`, so older serialized snapshots
  keep deserializing.
- **Client relay-traffic gauge (#84, client half).** `diagnostics::Snapshot`
  gains `relay_bytes_in`/`relay_bytes_out` and
  `direct_bytes_in`/`direct_bytes_out` totals, plus
  `Snapshot::relay_traffic_ratio()` (`None` until any traffic has moved,
  otherwise relay-bytes / total-bytes). Also adds a 14-bucket sync-RTT
  histogram (`sync_rtt_histogram`; bucket upper bounds
  `[1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]` ms plus an
  implicit `+Inf` bucket). Byte counting rides the wire bytes already
  computed at the existing HMAC sign/verify sites — no new serialization,
  no new wire traffic.
- `wavesyncdb::diagnostics` is now `#[cfg(not(target_arch = "wasm32"))]`.
  It had no wasm consumer and was compiled there as dead code; wasm builds
  no longer pull it in.

### Fixed
- **Peer version cursor no longer advances on an uncommitted apply.** A
  remote changeset that rolled back mid-apply (e.g. a transaction error)
  used to still persist the sender's `db_version` cursor, which told future
  catch-ups the range had already been applied — silently losing it forever.
  The cursor is now only recorded once the apply transaction actually
  commits; an uncommitted apply leaves it untouched so the peer re-sends the
  same range next time.
- **Engine-swap zombie/leak in Dioxus hooks.** After `InitDb::reset()` +
  re-init, a mounted `use_synced_table`/`use_synced_row` used to keep the old
  engine's `WaveSyncDb` clone alive in its driver task, pinning the dead
  engine's SQLite file open and silently going stale — no crash, no error,
  just a signal that stopped updating. Effects are now generation-reactive
  (driven by `use_wavesync_generation()`) so a reset cancels the stale driver
  task and respawns it against the new instance. As belt-and-braces, the
  drivers' `RecvError::Closed` arms also re-subscribe once before giving up,
  in case a future refactor weakens the task's hold on `db`.

## v0.8.0 — 03/07/2026

Crate versions: `wavesyncdb` 0.8.0, `wavesyncdb_derive` 0.3.0,
`wavesync_relay` 0.3.0.

Consolidation release: merges the July hardening wave — security audit fixes,
SQL-parsing correctness, fail-closed remote apply, edit-vs-delete convergence,
network hardening, iOS cold-sync groundwork, and protocol-version negotiation.

### Security
- **Constant-time MAC verification.** Message authentication now compares
  digests in constant time; the previous comparison was an early-exit `==`.
- **Relay abuse limits.** `NotifyTopic` now requires the sender to be
  registered on the topic it wakes; push tokens get a per-token daily wake
  budget and a per-peer registration cap; inbound connections are capped.
- **Argon2id key derivation (foundation).** `GroupKey::from_passphrase_v2`
  derives keys via Argon2id salted with the user topic, with a dual v1/v2
  `GroupKeySet` for a future transition window. Not yet wired into the engine
  topic derivation — the wire format is unchanged in this release.
- The on-disk config file is written with mode 600 on Unix, and secret
  environment values are no longer partially logged.
- Trust-model limits (replay tolerance via CRDT idempotence, self-asserted
  site_id, relay membership visibility) are now documented in `auth.rs`.

### Fixed
- **Quoted / range-operator WHERE parsing.** Primary-key extraction now
  handles quoted values containing spaces and rejects range operators
  (`>=`, `<=`, `<>`, `!=`) instead of misparsing them as equality — both were
  silent-divergence vectors for UPDATE/DELETE.
- **Unicode UPDATE parsing.** Column extraction uses byte-length-preserving
  ASCII uppercasing; non-ASCII SQL no longer risks misaligned slices.
- **Escaped-quote value splitting.** Values ending in SQL-escaped quotes
  (`'it'''`) no longer desynchronize the value splitter.
- **Remote apply is fail-closed.** A shadow-write failure while applying a
  remote changeset rolls back the whole chunk and leaves the peer cursor
  unmoved, so the change is re-requested instead of silently skipped.
  Oversized payload lengths are rejected explicitly (`u32::try_from` guard),
  and a poisoned network-status lock recovers instead of propagating.
- **Edit-vs-delete convergence (N8).** After a concurrent edit-vs-delete
  conflict, both engines now clear a provably-lost tombstone (and native drops
  residue clock entries on resurrection), local re-inserts outrank stale
  tombstones under DeleteWins, and a one-time startup sweep
  (`heal_lost_tombstones`) repairs rows stuck in the pre-fix state. The
  reconcile digest for such pairs now converges instead of churning forever.
- **Stale sync-request recovery.** In-flight catch-up requests are re-issued
  after 10s instead of hanging until reconnect; on connect, catch-up runs for
  all shared groups; pushes only fan out to currently-connected peers (#38).

### Added
- **Sync-protocol version ladder (#85).** The snapshot protocol is advertised
  as a newest-first ladder with per-stream negotiation; peers sharing no rung
  log an explicit protocol-mismatch warning at identify time instead of
  failing silently. See REQUESTS.md for the breaking-change process.
- **iOS background-sync groundwork.** Explicit `UIBackgroundModes` in the
  example Info.plist, malformed-JSON logging in the FFI layer, and a
  production entitlements checklist (`docs/ios-background-sync-checklist.md`).

### Internal
- Clippy/rustfmt alignment with current stable; `resume_trigger` is gated
  behind the `dioxus` feature.
- `test_n4` rewritten for the single-transaction bookkeeping architecture:
  asserts stale-meta version recovery via the shadow MAX and fail-closed
  writes when shadow bookkeeping cannot commit.

## v0.7.1 — 03/06/2026

Crate versions: `wavesyncdb` 0.7.1, `wavesyncdb_derive` 0.3.0,
`wavesync_relay` 0.2.2.

Connectivity hardening and bug fixes. Headline: fixes a circuit-relay storm in
which a client could open a fresh relay circuit to the same peer every ~300 ms
until the relay's per-peer circuit cap was exhausted (`ResourceLimitExceeded`),
stalling sync even for two foreground devices on the same Wi-Fi.

### Fixed
- **Circuit-relay storm.** When a direct path to a peer already exists, the
  relay's repeated re-introduction of that peer's circuit address is no longer
  re-dialed. The DERP-style demotion (#84) closed a redundant relay connection,
  but the re-dial guard only checked `is_connected` — which flickers false the
  instant a connection closes — so each re-introduction re-opened a circuit that
  was immediately closed again, piling up accepted-but-unreleased circuits on
  the relay. The decision is now keyed on a stable "direct path preferred"
  marker that survives the flicker, and circuit addresses are filtered out of
  introduced address sets for directly-reached peers.
- **Out-of-group push redelivery loop (multi-group).** A peer that receives a
  push for a group it isn't a member of now answers with `PushAck` instead of
  dropping the response channel. Dropping it made the sender treat the push as
  un-acked and redeliver it every few seconds forever — a permanent
  battery/bandwidth drain for any two peers with asymmetric group membership.
- **`SyncNotify` dropped notifications for rows with bool columns**; the full
  row is reconstructed so RBSR-delivered changes notify correctly.
- **iOS:** bind QUIC to the device's default-route interface rather than every
  interface, fixing WAN sync from a loopback-bound listener.

### Changed
- **Per-peer dial backoff** (go-libp2p style: `5s + n²`, capped at 5 min, reset
  on any successful connection) on the relay-introduced and `OutboundFailure`
  redial paths; a **deterministic single-closer** for relay demotion; and an
  **anti-thrash dwell** before a relay connection is closed once a direct path
  appears, so a flaky DCUtR upgrade doesn't force an immediate re-reservation.
- **Prefer LAN:** peers discovered on the local network via mDNS suppress
  relay-circuit dials entirely (the LAN path is closer and more reliable).
- App resume / network transition now clears stale dial backoff and LAN-
  preference markers so reconnects aren't throttled or mis-classified.
- **QUIC idle timeout raised 10 s → 30 s** (client + relay) to tolerate
  transient mobile/Wi-Fi blips without tearing the connection down.
- **Android:** hold a foreground multicast lock so mDNS finds LAN peers.
- **Relay:** per-peer caps tuned to generous-but-sane headroom now that the
  client-side churn is fixed — `max_circuits_per_peer` default 32,
  `max_reservations_per_peer` default 16. Effective relay limits are logged at
  startup. **Redeploy the relay with these lower caps only after clients
  carrying the storm fix are rolled out** (an un-patched client hits the cap
  sooner).

## v0.7.0 — 03/06/2026

Crate versions: `wavesyncdb` 0.7.0, `wavesyncdb_derive` 0.3.0,
`wavesync_relay` 0.2.1.

### iOS cold-sync + unified `push-sync` feature

iOS APNs integration now matches Android's zero-setup experience. A Swift
Package (`WaveSyncPush`) bundled via `manganis` installs its AppDelegate
hooks at image-load time through an ObjC `+load` method, so consumer apps
need no AppDelegate wiring. Cold-start pushes (app launched by silent
APNs) are handled by inspecting `UIApplicationLaunchOptionsRemoteNotificationKey`
and re-dispatching into the same handler path as foreground pushes.

#### Added
- `wavesyncdb/src/ios/Sources/WaveSyncPushObjC/` — ObjC target with
  `WaveSyncAppDelegateProxy` (`+load` entry point, selector installation,
  launch-options scan) and `WaveSyncCompletionWrapper` (safe ObjC→Swift
  completion-block bridging).
- `wavesyncdb/src/ios/Sources/WaveSyncPush/WaveSyncTokenStore.swift`,
  `WaveSyncPushBridge.swift`, `WaveSyncPushHandler.swift` — Swift helpers
  that own the APNs token path, parse push payloads, and call Rust's
  `wavesync_background_sync_with_peers` C FFI.
- `wavesyncdb/src/push.rs::notify_ios_token_dir` — Rust-side bridge that
  hands Swift the database directory so the token file lands next to
  the SQLite DB.
- `findDatabaseUrl()` now searches `Application Support/` (Dioxus apps)
  before `Documents/` (legacy / custom path users).
- APNs token file written with `NSFileProtectionCompleteUntilFirstUserAuthentication`
  so background-launched pushes can read it before first unlock after reboot.
- `extract_db_path` tests covering iOS Application-Support URLs, Android
  app-data URLs, relative paths, and malformed inputs.

#### Changed
- **Feature flags:** `android-fcm` and `ios-push` collapse into a single
  `push-sync` feature. `push-sync = ["mobile-ffi", "dep:manganis"]`.
  Platform-specific code remains gated by `#[cfg(target_os = "...")]`.
  Update `wavesyncdb = { features = [..., "push-sync"] }` and drop the
  two old flags.
- `use_auto_push(db)` is now a deprecated no-op — push registration is
  automatic on both platforms. Remove the call at your leisure; it will
  be dropped in the release after next.
- `wavesyncdb/src/dioxus/push/` deleted — its ObjC-runtime injection
  logic lived in a layer that the Swift Package now replaces cleanly.

#### Removed
- `wavesyncdb/src/dioxus/push/ios.rs` — Rust-side ObjC `class_addMethod`
  manipulation.
- `wavesyncdb/src/ios/Sources/WaveSyncPush/WaveSyncTokenWriter.swift` —
  hex-encoding logic absorbed into `WaveSyncPushHandler.writeDeviceToken`.
- `wavesyncdb/src/ios/Integration/` — stray directory outside the Swift
  Package tree.
- `templates/ios/WaveSyncNotificationHandler.swift` — the automatic path
  is the only supported one now; manual wire-up is available via a future
  opt-in feature if users need it.
- Accidentally-committed `.wavesync_config.json` at repo root; added to
  `.gitignore`.

### Sync architecture rework (column-level CRDTs)

Replaced the row-level LWW + HLC + `_wavesync_log` + Merkle-tree + snapshot
architecture (see v0.3.0) with per-column CRDTs, shadow tables, and
version-vector sync.

#### Added
- Per-column Lamport clocks (`col_version`) with deterministic conflict
  resolution (`col_version → value_bytes → site_id`; no wall-clock).
- Shadow tables (`_wavesync_{table}_clock`, `(pk, cid)` PK, `INSERT OR REPLACE`).
- `db_version` monotonic counter + per-peer `_wavesync_peer_versions`; one-round
  version-vector catch-up (`/wavesync/snapshot/3.0.0`) plus real-time push
  fan-out (`/wavesync/push/1.0.0`).
- Cached working peer addresses (`_wavesync_peer_addrs`) pre-dialed at startup.

#### Removed
- HLC (`uhlc`), `_wavesync_log`, Merkle tree, snapshot protocol, and compaction.

### Multi-group sync + entity scope

#### Added
- `WaveSyncNode::join_group(user_topic, passphrase, kind)` / `leave_group` —
  one node serves N groups over one swarm, each backed by its own database.
- `#[wavesync(scope = private | all | groups(...))]` to control which groups an
  entity replicates to.
- Per-(group, peer) topic/HMAC rejection (`rejected_peers` on `GroupState`).

### Sync notifications

#### Added
- `#[derive(SyncNotify)]` + per-table `on_sync` policy and the
  `use_sync_notifications` Dioxus hook; `ChangeSource` distinguishes local vs
  remote writes (notifications fire only for incoming remote changes).

### Browser / WASM target

#### Added
- `web` feature: a wasm32 sync engine (WebSocket transport) with IndexedDB
  persistence, interoperable with native peers over the shared snapshot protocol.

### Background sync (FCM / APNs)

#### Added
- Targeted, multi-group background wake: the push payload's topic selects which
  group(s) to rejoin and catch up; incremental version-vector sync on wake.

### Sync reliability hardening

#### Added
- **Convergence verification + RBSR (#82).** Recursive range-based set
  reconciliation over the shadow tables: peers exchange a value-inclusive
  digest that *proves* whether they hold identical data (the version-vector
  catch-up only compares height, not equality), then reconcile the symmetric
  difference by recursively splitting mismatching key ranges and transferring
  only the differing cells. Additive on the wire — older / web peers that
  can't decode it fall back to the version-vector catch-up. The periodic
  version-vector resend is skipped for peers proven converged.
- **Fast-path push redelivery (#81).** Un-acked real-time pushes are retried
  on a short cadence so a dropped push reaches a still-connected peer in
  seconds instead of waiting for the next reconcile pass. In-memory and
  idempotent; durability is already guaranteed by the shadow tables + RBSR.
  New `pending_pushes_redelivered` diagnostics counter.
- **Relay-cost telemetry + DERP demotion (#84).** Connections are classified
  direct vs relayed (`PeerInfo.via_relay`, `relayed_connections_established` /
  `direct_connections_established` counters). Once a direct path to a peer
  comes up (DCUtR hole-punch, or a naturally-formed direct connection), the
  relay-carried connection to that peer is closed so steady-state data leaves
  the paid relay — it reverts to wake/fallback only. New
  `relay_connections_demoted` counter; in-flight requests on a closed relay
  connection self-heal via push redelivery (#81) + reconcile.

#### Fixed
- **#80** — writes queued at `shutdown()` are now drained and flushed to peers
  before the engine stops, instead of waiting for a peer's next catch-up.
- **#83** — shadow-table write failures fail closed (roll back rather than
  advance `db_version` on a half-written change), and `ChangeNotification`
  fires only after the shadow transaction commits.
- **#85** — incompatible-protocol peers are surfaced
  (`NetworkEvent::PeerProtocolMismatch`) instead of silently never syncing.
- **#86** — per-(group, peer) topic/HMAC rejection is time-boxed with
  exponential backoff (30s→1h) and cleared on a later successful verify,
  instead of being permanent (which needed an engine restart to recover).

### Fixed
- **#72** — iOS QUIC listener bound to loopback made all WAN dials fail with
  `EADDRNOTAVAIL`; now binds to concrete routable interface addresses (via
  `if-addrs`) and re-listens on network change.
- **#71** — multi-group rendezvous discovery reused the default group's
  pagination cookie for every namespace, so secondary-group peers were never
  discovered over WAN; each namespace is now discovered with a fresh cookie.

## v0.3.0 — 25/02/2026

### Architecture rewrite: SeaORM connection wrapper

Replaced the custom `CrudModel`/`SyncedModel` trait system (sqlx-based) with a
transparent SeaORM connection wrapper. Applications now use standard SeaORM
entities and operations — sync happens automatically under the hood.

#### Added
- `WaveSyncDb` — implements SeaORM `ConnectionTrait`, intercepts writes and dispatches sync operations
- `WaveSyncDbBuilder` — one-call setup: `WaveSyncDbBuilder::new(url, topic).build().await`
- `SchemaBuilder` — fluent API for registering entities (`.register()`, `.register_local()`, `.sync()`)
- `#[derive(SyncEntity)]` — proc macro for auto-discovery via `db.get_schema_registry()`
- `TableRegistry` — tracks which tables participate in sync
- LWW conflict resolution with hybrid logical clocks (`uhlc` crate)
- Persistent `_wavesync_log` table for operation history and incremental sync
- Full sync protocol types (`SyncRequest`, `SyncResponse`, `TableSnapshot`) — WIP
- NAT traversal behaviours (relay, dcutr, autonat) integrated into the P2P engine
- Dioxus hooks: `use_synced_table`, `use_synced_row`, `launch()`, `use_db()`
- Comprehensive documentation: crate-level docs, module docs, doc comments on all public types

#### Changed
- Replaced `sqlx` with `sea-orm 2.0.0-rc` (features: `sqlx-sqlite`, `runtime-tokio`, `macros`)
- Replaced custom `CrudModel`/`SyncedModel` traits with standard `DeriveEntityModel`
- P2P engine now receives operations via mpsc channel instead of static TX
- Conflict resolution changed from single-writer-per-object (SWPO) to Last-Write-Wins (LWW)

#### Removed
- `wavesyncdb/src/crud.rs` — old `CrudModel` trait
- `wavesyncdb/src/sync.rs` — old `SyncedModel` trait
- `wavesyncdb/src/instrument.rs` — Diesel instrumentation layer
- `wavesyncdb/src/error.rs` — custom error types (now uses `sea_orm::DbErr`)
- `wavesyncdb_derive/tests/` — old derive macro tests (replaced by integration tests)
- `examples/p2p/src/model.rs` — old model with `CrudModel` derive

---

### 12/02/2026
- Added dioxus signals

### 10/02/2026
- Fixed some derive erros
- Tested p2p example: The data does not correctly sync :(

### 09/02/2026
- Changed the format from instrumenting an existing database connection to implementing basic Crud operations to simplify development and add custom features
- Added the `Crud` trait to implement basic CRUD operations
- Added the `Synced` traid to implement the syncronization features on top of crud
- Changed the SyncEngine to use an static TX channel and the new Crud trait to handle syncronization
- Replaced `diesel` for `sqlx` as the main sql database connection
- Added the `Operation` enum as the main synced message to sync and execute the network operations safetly (I hope to protect better against sql injections)
- Started to sketch the derive trait to easily implement the `Crud` and `Synced` traits
