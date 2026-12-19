# RELEASING.md — Release Policy

> When a release is warranted, how versions bump, and the compatibility state
> of every axis that can silently break a fleet. Update the matrix in §4 as
> part of every release. This file is force-added (`git add -f RELEASING.md`)
> because the repo gitignores `**/*.md`.

---

## 1. When to release

A release is warranted when **any** of these fires:

- **Milestone complete.** A phase or issue-cluster lands and the full suite is
  green. The milestone's content decides the bump size (§2), not the other way
  around.
- **Consumer pull.** A consuming app (Mediterranea) or the deployed relay
  needs something already merged to dev. Cut whatever is green, even
  mid-milestone.
- **Severity override.** A data-loss or security fix **forces** a release as
  soon as it is verified — it never waits for a batch.
- **Staleness prompt.** dev sitting more than ~4 weeks or ~50 commits ahead of
  the last tag is not itself a trigger, but it is a prompt to ask whether a
  milestone is actually done.

Never release: with a red or unverified-flaky suite, with unmerged feature
branches you intend to include, or on calendar pressure alone.

## 2. Version rules

All crates use pre-1.0 Cargo semver: `0.X.Y` — **X breaking, Y compatible**
(Cargo's resolver already treats 0.x minor bumps as breaking, so the numbers
mean what tooling thinks they mean). Crates version **independently**: bump
only what changed.

### wavesyncdb (embedded library)

**MINOR (`0.X`)** when any compatibility axis breaks:

| Axis | Example | Failure mode if fleets mix |
|---|---|---|
| Wire protocol | snapshot 3.0.0 → 4.0.0 | peers on different versions silently never sync |
| Key/topic derivation | Argon2id cutover, `wavesync2-` prefix | different key/topic ⇒ peers silently never pair |
| On-disk format | shadow schema, capture tables, meta-key semantics | old binary on new DB corrupts state or stalls sync |
| Public API | signatures, trait contracts, new variants in exhaustive-matched enums (`NetworkEvent`) | downstream compile breaks |
| Behavior contracts | `register_table` as sole shadow creator, WAL on managed connections | documented invariants consumers build on |

**PATCH (`0.x.Y`)** for everything else: compatible fixes, additive API,
internal changes.

**Mandatory banner:** a MINOR that touches the wire-protocol or derivation
axes must carry **"upgrade all peers together"** at the top of its notes —
mixed fleets do not error, they silently never pair/sync.

### wavesync_relay (deployed service)

**MINOR** for new or removed client-facing protocol handlers, or
ops-breaking changes (env-var renames, metric renames, storage migrations).
**PATCH** otherwise.

**Standing invariant — relay backward tolerance:** a new relay serves old
clients, and clients degrade gracefully (never break) against an old relay
(e.g. mailbox `UnsupportedProtocols` ⇒ reconcile-only delivery). A change
that would violate this needs explicit fleet coordination in the notes, not
just a bump.

### wavesyncdb_derive (proc-macro)

Moves **only** when its generated-code contract changes. **MINOR** if
generated code starts requiring new library items (bump the library's derive
dep floor in the same release); **PATCH** for additive emissions and fixes.

## 3. Release procedure

1. Full check suite green: `cargo fmt --check`; clippy `-D warnings` (default
   **and** `--features dioxus,push-sync`); lib + relay + derive tests; all
   integration suites `--test-threads=1`; `notifications`;
   `integration_dioxus --features dioxus`. Re-run known QUIC-timeout flakes in
   isolation before accepting them as flakes.
2. Bump only the crates that changed, plus dep refs (root workspace dep,
   `wavesyncdb`'s derive dep floor). Rebuild to refresh `Cargo.lock`.
3. Write notes **breaking-first**, then highlights. The notes live in the
   `chore(release): vX.Y.Z` commit body.
4. Annotated tag `vX.Y.Z` (one-line summary + the same notes).
5. Push: `git push origin dev --tags`.
6. GitHub Release from the tag: `gh release create vX.Y.Z --verify-tag
   --title "vX.Y.Z — <one-liner>" --notes-from-tag` (or paste the commit
   body).
7. **Deploy order:** relay first (Dokploy), then all clients together
   (Mediterranea rev bump — protocol/derivation changes make stragglers
   silently unpairable), then the web bundle rebuild.
8. Update the compatibility matrix (§4) and, if any rule here changed, the
   contributor guidelines' release section.

## 4. Compatibility matrix

Current axis values (update every release that moves one):

| Axis | Value | Since |
|---|---|---|
| Snapshot protocol | `/wavesync/snapshot/4.0.0` | 0.9.0 |
| Push protocol | `/wavesync/push/1.0.0` | 0.8.0 |
| Mailbox protocol | `/wavesync/mailbox/1.0.0` | 0.9.0 |
| Topic derivation | BLAKE3(user_topic + group_key), prefix `wavesync2-` | 0.9.0 |
| Relay-facing ids (rendezvous, presence, mailbox log, push tokens) | daily `wavesync2-r` + keyed BLAKE3 of the UTC day (`relay_id`) | 0.11.0 |
| Peer exchange protocol | `/wavesync/pex/1.0.0` (additive, group-MAC'd) | 0.11.0 |
| Group KDF | Argon2id 19 MiB, t=2, salt = user topic | 0.9.0 |
| Tombstone retention default | 7 days, wire-carried `deleted_ts` | 0.9.0 |
| SQLite mode (managed connections) | WAL, busy_timeout 5s, synchronous=NORMAL | 0.9.0 |

Client ↔ relay:

| | relay 0.3.x | relay 0.4.x | relay 0.5.x |
|---|---|---|---|
| **lib 0.8.x** | full (no mailbox anywhere) | full (mailbox unused by client) | full (mailbox unused by client) |
| **lib 0.9.x** | **degraded**: mailbox unsupported ⇒ reconcile-only both-offline delivery | full | full |
| **lib 0.10.x** | **degraded**: mailbox unsupported ⇒ reconcile-only both-offline delivery | full | full |
| **lib 0.11.x** | **degraded**: mailbox unsupported ⇒ reconcile-only both-offline delivery | full (no relay change needed) | full |

Client ↔ client: **0.8.x and 0.9.x peers never pair** (snapshot protocol +
KDF/topic both changed). All peers of a group must be on the same minor.
**0.9.x and 0.10.x peers pair and sync**: 0.10.0 moved no wire,
derivation or on-disk axis (its MINOR is for the `dioxus-ios-lifecycle`
feature split). Upgrade every peer before shipping an app release that adds
a column, though: the #117 unregistered-column quarantine runs on the
receiver, so a 0.9.x receiver still loses those cells.
0.10.1 moved no axis either; its fixes are receiver-side, so they take effect
peer by peer as each one upgrades (0.10.1 was never published; it ships inside 0.11.0).
**0.10.x and 0.11.x peers never meet through any relay, rendezvous server or
mailbox host** (relay-facing ids rotate daily since 0.11.0): no introductions,
no shared mailbox log, no push wakes between them, and no error. They still
sync over LAN and direct connections (snapshot/push protocols unchanged).
Upgrade every peer of a group together. Push: at most 4 push-enabled groups
per device per relay (8 of the relay's 32 token rows per group).
`wavesync_anchor` 0.1.x speaks the same mailbox protocol as the relay and is
blind to ids, so any anchor version serves 0.11.x clients.

## 5. History

| Version | Date | One-liner |
|---|---|---|
| v0.11.0 | 2026-12-19 | M2 relay optional: address cache + stable ports, IPv6/TCP, multi-relay failover, invite hints, PEX, member relays, mailbox hosts, `wavesync_anchor` 0.1.0, WebRTC-direct browsers, daily-rotating relay ids (BREAKING: upgrade all peers together); includes unpublished 0.10.1 |
| v0.10.1 | 2026-12-19 (not published) | sync correctness + hardening: NULL sync (#119/#126), db_version stamping (#120), REAL-value HMAC (#121), ack-after-commit (#122), delete+reinsert (#128), #127/#129; relay 0.5.0 abuse fixes (#123–#125) |
| v0.10.0 | 2026-12-18 | security + data-loss: relay-auth key leak (#118), unregistered-column quarantine (#117), dioxus-ios-lifecycle split |
| v0.9.0 | 2026-07-20 | trigger capture, Argon2id keys, protocol 4.0.0, relay mailbox, web multi-group, iOS push round |
| v0.8.0 | 2026-07-03 | consolidation release: July hardening wave |
