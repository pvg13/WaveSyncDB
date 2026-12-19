//! Mailbox hosting by a library peer (M2 item 9).
//!
//! The relay's durable store-and-forward mailbox (`/wavesync/mailbox/1.0.0`)
//! can also be served by any opt-in peer — an "anchor": a home desktop, a
//! NAS, a small VPS, or the headless `wavesync_anchor` binary. Clients
//! append every local write to every reachable host and drain from all of
//! them (per-host cursors and watermarks, see `engine::mailbox_manager`), so
//! durability no longer depends on one relay being up.
//!
//! Same wire protocol and semantics as the relay: the host assigns per-topic
//! sequence numbers and an epoch, stores only sealed entries (it cannot read
//! them without the group key), and enforces the relay's #123/#125 caps:
//! per-peer and per-public-IP token buckets for appends (count + bytes) and
//! fetches, per-entry / per-topic / global byte caps with oldest-first
//! eviction, a TTL. Store work runs off the swarm loop on background
//! workers (appends serialized in admission order, fetches bounded).
//!
//! Advertisement: a hosting node lists [`MAILBOX_HOST_MARKER`] (inbound
//! only) in its identify protocols. Every engine already lists
//! `/wavesync/mailbox/1.0.0` (the request-response behaviour is `Full`), and
//! older engines drop inbound mailbox requests, so the plain protocol id
//! cannot tell a host from a client. The marker is never negotiated; the
//! requests themselves still use `/wavesync/mailbox/1.0.0`.
//!
//! Access modes ([`MailboxHostConfig::open`]):
//! * **Own groups (default, `open = false`)**: only the logs of groups this
//!   node belongs to are served, and an append must open (AEAD) under that
//!   group's mailbox key before it is stored — the mailbox path's form of
//!   the group-membership proof every other message path checks with HMAC.
//!   A non-member can neither fill the store nor read it. Logs are named by
//!   the group's rotating relay id (`relay_id`), never by its topic: the
//!   host recognises its groups' ids for the days around its own clock and
//!   opens appends with the stable effective topic as associated data.
//! * **Open / blind (`open = true`)**: any topic, quota-shaped admission only,
//!   exactly the relay's trust model (the host holds no key). Meant for
//!   anchors serving groups they are not members of.

pub(crate) mod rate_limit;
pub(crate) mod store;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use libp2p::swarm::ConnectionId;
use libp2p::{PeerId, StreamProtocol, request_response};
use tokio::sync::{Semaphore, mpsc};

use crate::mailbox_seal;
use crate::wire::mailbox_protocol::{
    MailboxEntry, MailboxErrorKind, MailboxRequest, MailboxResponse, b64,
};
use rate_limit::{GateConfig, MailboxGate, RateBudget};
use store::{AppendError, MailboxLimits, MailboxStore};

/// Identify-only marker advertised by a node that hosts the mailbox. Never
/// negotiated for requests (inbound-only, clients never send on it).
pub const MAILBOX_HOST_MARKER: StreamProtocol = StreamProtocol::new("/wavesync/mailbox-host/1.0.0");

/// Configuration of the opt-in mailbox host role. Defaults mirror the
/// relay's (`wavesync-relay --help`), except the global cap (256 MiB instead
/// of 1 GiB: a library host is usually someone's desktop).
#[derive(Debug, Clone)]
pub struct MailboxHostConfig {
    /// Serve any topic (blind, quota-shaped like the relay) instead of only
    /// this node's own groups with AEAD-verified appends. Default `false`.
    pub open: bool,
    /// Store entries in this SQLite file (WAL + `synchronous=FULL`: an
    /// append is acked only once fsynced). `None` (default): tables
    /// prefixed `_wavesync_mbox_host_` in the node's own database, with that
    /// database's durability settings.
    pub db_path: Option<PathBuf>,
    /// Entries older than this are deleted (default 7 days).
    pub ttl: Duration,
    /// Max size of one sealed entry (default 4 MiB).
    pub max_entry_bytes: u64,
    /// Per-topic entry cap; oldest evicted first (default 10 000).
    pub max_topic_entries: u64,
    /// Per-topic byte cap; oldest evicted first (default 64 MiB).
    pub max_topic_bytes: u64,
    /// Global byte cap; the largest topic is evicted first (default 256 MiB).
    pub max_total_bytes: u64,
    /// Appends per minute per peer (default 120, burst one minute).
    pub appends_per_min: u32,
    /// Append bytes per minute per peer (default 8 MiB).
    pub append_bytes_per_min: u64,
    /// Append byte burst per peer (default 128 MiB: covers a heal burst).
    pub append_bytes_burst: u64,
    /// Fetches per minute per peer (default 120).
    pub fetches_per_min: u32,
    /// A public source IP's budget, as a multiple of the per-peer one
    /// (default 4; 0 disables IP keying).
    pub ip_budget_multiplier: u32,
}

impl Default for MailboxHostConfig {
    fn default() -> Self {
        Self {
            open: false,
            db_path: None,
            ttl: Duration::from_secs(7 * 24 * 3600),
            max_entry_bytes: 4 * 1024 * 1024,
            max_topic_entries: 10_000,
            max_topic_bytes: 64 * 1024 * 1024,
            max_total_bytes: 256 * 1024 * 1024,
            appends_per_min: 120,
            append_bytes_per_min: 8 * 1024 * 1024,
            append_bytes_burst: 128 * 1024 * 1024,
            fetches_per_min: 120,
            ip_budget_multiplier: 4,
        }
    }
}

impl MailboxHostConfig {
    /// Blind host for any topic (anchor mode): see [`Self::open`].
    pub fn open() -> Self {
        Self {
            open: true,
            ..Self::default()
        }
    }
}

/// Reply token: the libp2p response channel, answered on the swarm loop.
pub(crate) type Reply = request_response::ResponseChannel<MailboxResponse>;

/// Store work admitted by the loop.
#[derive(Debug)]
pub(crate) enum HostJob {
    Append {
        topic: String,
        nonce: String,
        ciphertext: String,
        /// Own-groups mode: the group's mailbox key the entry must open
        /// under, and the AEAD associated data (the group's stable effective
        /// topic — the request names the log by its rotating relay id).
        verify: Option<([u8; 32], String)>,
    },
    Fetch {
        topic: String,
        after_seq: u64,
        max_entries: u32,
        max_bytes: u64,
    },
}

/// Appends waiting for the append worker; a full queue answers RateLimited.
const APPEND_QUEUE: usize = 256;
/// Concurrent fetches against the store.
const FETCH_CONCURRENCY: usize = 4;

fn error(kind: MailboxErrorKind, message: &str) -> MailboxResponse {
    MailboxResponse::Error {
        kind,
        message: message.into(),
    }
}

/// The running host role: admission state (loop-owned) plus the workers.
pub(crate) struct MailboxHostRuntime {
    open: bool,
    gate: MailboxGate,
    store: Arc<MailboxStore>,
    appends: mpsc::Sender<(Reply, HostJob)>,
    fetch_slots: Arc<Semaphore>,
    results: mpsc::UnboundedSender<(Reply, MailboxResponse)>,
    last_gc: Instant,
}

/// Cadence of the host's TTL purge and rate-bucket reclaim.
const GC_INTERVAL: Duration = Duration::from_secs(60);

impl MailboxHostRuntime {
    /// Open the store and spawn the append worker. `pool` is the node's own
    /// database, used when `cfg.db_path` is `None`. Returns the runtime and
    /// the receiver the swarm loop polls for finished responses.
    pub(crate) async fn start(
        cfg: &MailboxHostConfig,
        pool: sea_orm::sqlx::SqlitePool,
    ) -> Result<(Self, mpsc::UnboundedReceiver<(Reply, MailboxResponse)>), String> {
        let limits = MailboxLimits {
            ttl: cfg.ttl,
            max_entry_bytes: cfg.max_entry_bytes,
            max_topic_entries: cfg.max_topic_entries,
            max_topic_bytes: cfg.max_topic_bytes,
            max_total_bytes: cfg.max_total_bytes,
        };
        let store = match &cfg.db_path {
            Some(path) => MailboxStore::open(&path.to_string_lossy(), limits).await,
            None => MailboxStore::from_pool(pool, limits).await,
        }
        .map_err(|e| e.to_string())?;
        let store = Arc::new(store);
        let gate = MailboxGate::new(GateConfig {
            appends: RateBudget::per_min(cfg.appends_per_min as f64),
            append_bytes: RateBudget {
                per_min: cfg.append_bytes_per_min as f64,
                burst: cfg.append_bytes_burst.max(cfg.max_entry_bytes) as f64,
            },
            fetches: RateBudget::per_min(cfg.fetches_per_min as f64),
            ip_multiplier: cfg.ip_budget_multiplier,
            max_keys: rate_limit::MAX_TRACKED_KEYS,
        });
        let (results, results_rx) = mpsc::unbounded_channel();
        let (appends, mut queue) = mpsc::channel::<(Reply, HostJob)>(APPEND_QUEUE);
        {
            let store = store.clone();
            let results = results.clone();
            tokio::spawn(async move {
                // One at a time, in admission order (seq order == ack order).
                while let Some((reply, job)) = queue.recv().await {
                    let response = execute(&store, job).await;
                    if results.send((reply, response)).is_err() {
                        return;
                    }
                }
            });
        }
        Ok((
            Self {
                open: cfg.open,
                gate,
                store,
                appends,
                fetch_slots: Arc::new(Semaphore::new(FETCH_CONCURRENCY)),
                results,
                last_gc: Instant::now(),
            },
            results_rx,
        ))
    }

    pub(crate) fn on_connection_established(
        &mut self,
        conn: ConnectionId,
        peer: PeerId,
        remote: &libp2p::Multiaddr,
    ) {
        self.gate.on_connection_established(conn, peer, remote);
    }

    pub(crate) fn on_connection_closed(&mut self, conn: ConnectionId, peer: PeerId) {
        self.gate.on_connection_closed(conn, peer, 0);
    }

    /// Periodic upkeep: reclaim refilled rate buckets, age out entries.
    pub(crate) fn maintenance(&mut self) {
        let now = Instant::now();
        if now.duration_since(self.last_gc) < GC_INTERVAL {
            return;
        }
        self.last_gc = now;
        self.gate.gc(now);
        let store = self.store.clone();
        tokio::spawn(async move {
            match store.gc(unix_now_secs()).await {
                Ok(0) => {}
                Ok(n) => tracing::debug!(purged = n, "mailbox host: TTL purge"),
                Err(e) => tracing::warn!("mailbox host: TTL purge failed: {e}"),
            }
            if let Ok((entries, bytes)) = store.stats().await {
                tracing::debug!(entries, bytes, "mailbox host: stored");
            }
        });
    }

    /// Admit and queue one inbound request. `group_key(topic, is_append)`
    /// maps a requested log name (a rotating relay id) to a group this node
    /// belongs to: its mailbox key and the effective topic the entries are
    /// sealed under. Appends and fetches accept different day windows (see
    /// `relay_id::RelayIds::host_append_periods`). Rejections are answered
    /// through the same results channel, so the loop has one send path.
    pub(crate) fn handle_request(
        &mut self,
        peer: PeerId,
        conn: ConnectionId,
        request: MailboxRequest,
        reply: Reply,
        group_key: impl Fn(&str, bool) -> Option<([u8; 32], String)>,
    ) {
        let job = match self.admit(peer, conn, request, group_key) {
            Ok(job) => job,
            Err(response) => {
                let _ = self.results.send((reply, response));
                return;
            }
        };
        match job {
            HostJob::Append { .. } => {
                if let Err(e) = self.appends.try_send((reply, job)) {
                    let (reply, _) = match e {
                        mpsc::error::TrySendError::Full(x)
                        | mpsc::error::TrySendError::Closed(x) => x,
                    };
                    let _ = self.results.send((
                        reply,
                        error(MailboxErrorKind::RateLimited, "host busy, retry later"),
                    ));
                }
            }
            HostJob::Fetch { .. } => {
                let store = self.store.clone();
                let slots = self.fetch_slots.clone();
                let results = self.results.clone();
                tokio::spawn(async move {
                    let _slot = slots.acquire_owned().await;
                    let response = execute(&store, job).await;
                    let _ = results.send((reply, response));
                });
            }
        }
    }

    fn admit(
        &mut self,
        peer: PeerId,
        conn: ConnectionId,
        request: MailboxRequest,
        group_key: impl Fn(&str, bool) -> Option<([u8; 32], String)>,
    ) -> Result<HostJob, MailboxResponse> {
        let (topic, is_append) = match &request {
            MailboxRequest::Append { topic, .. } => (topic, true),
            MailboxRequest::Fetch { topic, .. } => (topic, false),
        };
        let verify = if self.open {
            None
        } else {
            match group_key(topic, is_append) {
                Some(k) => Some(k),
                None => {
                    return Err(error(
                        MailboxErrorKind::Disabled,
                        "topic not hosted by this peer",
                    ));
                }
            }
        };
        let now = Instant::now();
        match request {
            MailboxRequest::Append {
                topic,
                nonce,
                ciphertext,
            } => {
                let bytes = ((nonce.len() + ciphertext.len()) * 3 / 4) as u64;
                if !self.gate.admit_append(peer, conn, bytes, now) {
                    return Err(error(
                        MailboxErrorKind::RateLimited,
                        "append rate limit exceeded",
                    ));
                }
                Ok(HostJob::Append {
                    topic,
                    nonce,
                    ciphertext,
                    verify,
                })
            }
            MailboxRequest::Fetch {
                topic,
                after_seq,
                max_entries,
                max_bytes,
            } => {
                if !self.gate.admit_fetch(peer, conn, now) {
                    return Err(error(
                        MailboxErrorKind::RateLimited,
                        "fetch rate limit exceeded",
                    ));
                }
                Ok(HostJob::Fetch {
                    topic,
                    after_seq,
                    max_entries,
                    max_bytes,
                })
            }
        }
    }
}

fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Run one admitted job against the store (same answers as the relay's
/// `mailbox_service::execute`).
pub(crate) async fn execute(store: &MailboxStore, job: HostJob) -> MailboxResponse {
    match job {
        HostJob::Append {
            topic,
            nonce,
            ciphertext,
            verify,
        } => {
            let (Some(nonce), Some(ciphertext)) = (b64::decode(&nonce), b64::decode(&ciphertext))
            else {
                return error(MailboxErrorKind::Internal, "invalid base64 payload");
            };
            if let Some((key, aad_topic)) = verify {
                let authentic = <[u8; mailbox_seal::NONCE_LEN]>::try_from(nonce.as_slice())
                    .ok()
                    .is_some_and(|n| mailbox_seal::open(&key, &aad_topic, &n, &ciphertext).is_ok());
                if !authentic {
                    tracing::debug!("mailbox host: refused an append that fails group AEAD");
                    return error(
                        MailboxErrorKind::Internal,
                        "entry failed group authentication",
                    );
                }
            }
            match store
                .append(&topic, &nonce, &ciphertext, unix_now_secs())
                .await
            {
                Ok(appended) => {
                    if appended.evicted > 0 {
                        tracing::debug!(
                            evicted = appended.evicted,
                            "mailbox host: evicted oldest entries to stay under caps"
                        );
                    }
                    MailboxResponse::Appended {
                        seq: appended.seq,
                        epoch: appended.epoch,
                    }
                }
                Err(AppendError::TooLarge) => error(
                    MailboxErrorKind::TooLarge,
                    "entry exceeds per-entry size cap",
                ),
                Err(AppendError::QuotaExceeded) => error(
                    MailboxErrorKind::QuotaExceeded,
                    "mailbox storage quota exhausted",
                ),
                Err(AppendError::Db(e)) => {
                    tracing::error!("mailbox host append failed: {e}");
                    error(MailboxErrorKind::Internal, "storage failure")
                }
            }
        }
        HostJob::Fetch {
            topic,
            after_seq,
            max_entries,
            max_bytes,
        } => {
            let max_entries = max_entries.min(512);
            let max_bytes = max_bytes.min(8 * 1024 * 1024);
            match store.fetch(&topic, after_seq, max_entries, max_bytes).await {
                Ok(fetched) => MailboxResponse::Entries {
                    entries: fetched
                        .entries
                        .into_iter()
                        .map(|e| MailboxEntry {
                            seq: e.seq,
                            nonce: b64::encode(&e.nonce),
                            ciphertext: b64::encode(&e.ciphertext),
                        })
                        .collect(),
                    latest_seq: fetched.latest_seq,
                    first_retained_seq: fetched.first_retained_seq,
                    epoch: fetched.epoch,
                    truncated: fetched.truncated,
                },
                Err(e) => {
                    tracing::error!("mailbox host fetch failed: {e}");
                    error(MailboxErrorKind::Internal, "storage failure")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn mem_store() -> MailboxStore {
        MailboxStore::open(
            ":memory:",
            MailboxLimits {
                ttl: Duration::from_secs(3600),
                max_entry_bytes: 1024 * 1024,
                max_topic_entries: 100,
                max_topic_bytes: 1 << 24,
                max_total_bytes: 1 << 26,
            },
        )
        .await
        .unwrap()
    }

    fn append_job(topic: &str, key: &[u8; 32], verify: Option<[u8; 32]>) -> HostJob {
        let sealed = mailbox_seal::seal(key, topic, b"changeset").unwrap();
        HostJob::Append {
            topic: topic.into(),
            nonce: b64::encode(&sealed.nonce),
            ciphertext: b64::encode(&sealed.ciphertext),
            verify: verify.map(|k| (k, topic.to_string())),
        }
    }

    /// Own-groups mode stores an entry only if it opens under the group's
    /// mailbox key: a non-member (wrong key) cannot fill the store.
    #[tokio::test]
    async fn own_group_mode_verifies_appends() {
        let store = mem_store().await;
        let key = [3u8; 32];
        let ok = execute(&store, append_job("t", &key, Some(key))).await;
        assert!(matches!(ok, MailboxResponse::Appended { seq: 1, .. }));

        let bad = execute(&store, append_job("t", &[9u8; 32], Some(key))).await;
        assert!(matches!(
            bad,
            MailboxResponse::Error {
                kind: MailboxErrorKind::Internal,
                ..
            }
        ));
        // Entry sealed for another topic (AAD mismatch) is refused too.
        let sealed = mailbox_seal::seal(&key, "other", b"x").unwrap();
        let moved = execute(
            &store,
            HostJob::Append {
                topic: "t".into(),
                nonce: b64::encode(&sealed.nonce),
                ciphertext: b64::encode(&sealed.ciphertext),
                verify: Some((key, "t".into())),
            },
        )
        .await;
        assert!(matches!(moved, MailboxResponse::Error { .. }));

        // Blind mode (no verify key) stores whatever it gets.
        let blind = execute(&store, append_job("t", &[9u8; 32], None)).await;
        assert!(matches!(blind, MailboxResponse::Appended { seq: 2, .. }));

        match execute(
            &store,
            HostJob::Fetch {
                topic: "t".into(),
                after_seq: 0,
                max_entries: 10,
                max_bytes: 1 << 20,
            },
        )
        .await
        {
            MailboxResponse::Entries {
                entries,
                latest_seq,
                ..
            } => {
                assert_eq!(entries.len(), 2);
                assert_eq!(latest_seq, 2);
            }
            other => panic!("expected Entries, got {other:?}"),
        }
    }

    /// The host tables carry the internal prefix (never captured / synced).
    #[tokio::test]
    async fn host_tables_are_internal() {
        let store = mem_store().await;
        execute(&store, append_job("t", &[1u8; 32], None)).await;
        let names: Vec<String> = sea_orm::sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
        )
        .fetch_all(store.pool_for_tests())
        .await
        .unwrap();
        assert!(!names.is_empty());
        assert!(
            names.iter().all(|n| n.starts_with("_wavesync_mbox_host_")),
            "{names:?}"
        );
    }

    /// Own-groups mode refuses topics this node is not a member of, before
    /// charging any rate budget.
    #[tokio::test]
    async fn own_group_mode_refuses_foreign_topics() {
        let pool = sea_orm::sqlx::SqlitePool::connect("sqlite::memory:")
            .await
            .unwrap();
        let (mut rt, _rx) = MailboxHostRuntime::start(&MailboxHostConfig::default(), pool)
            .await
            .unwrap();
        let req = MailboxRequest::Fetch {
            topic: "foreign".into(),
            after_seq: 0,
            max_entries: 1,
            max_bytes: 1,
        };
        let r = rt.admit(
            PeerId::random(),
            ConnectionId::new_unchecked(1),
            req,
            |_, _| None,
        );
        assert!(matches!(
            r,
            Err(MailboxResponse::Error {
                kind: MailboxErrorKind::Disabled,
                ..
            })
        ));
    }
}
