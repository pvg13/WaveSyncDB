//! Mailbox request handling, split between the swarm event loop and
//! background workers (#125).
//!
//! The swarm loop is single-threaded and drives everything else the relay
//! does (reservations, circuits, identify, rendezvous). Mailbox requests used
//! to be served inline — `.await`ing SQLite inside the loop — so one client
//! looping `Fetch` (up to 8 MiB read + base64 per request, and Fetch had no
//! rate limit) stalled the relay for every user.
//!
//! Now the loop only does the cheap, stateful part synchronously
//! ([`admit`]: is the mailbox enabled, does the peer have rate budget) and
//! hands the store work to [`MailboxWorkers`], which answer through a channel
//! the loop polls. libp2p's `ResponseChannel` can only be answered from the
//! loop (it needs `&mut Swarm`), so the worker carries it as an opaque reply
//! token and gives it back with the response.
//!
//! Ordering: appends run on ONE worker, strictly in the order the loop
//! admitted them — the same order the old inline handler committed them in,
//! so seq assignment is unchanged. Fetches are read-only (WAL snapshot reads)
//! and run concurrently, bounded by a semaphore.

use std::sync::Arc;
use std::time::Instant;

use libp2p::PeerId;
use libp2p::swarm::ConnectionId;
use tokio::sync::{Semaphore, mpsc};

use crate::mailbox_protocol::{self, MailboxErrorKind, MailboxRequest, MailboxResponse, b64};
use crate::mailbox_store::{AppendError, MailboxStore};
use crate::metrics::RelayMetrics;
use crate::rate_limit::MailboxGate;
use crate::{short_topic, unix_now_secs};

/// Appends waiting for the append worker. A full queue answers
/// `RateLimited` immediately rather than growing without bound.
const APPEND_QUEUE: usize = 1024;
/// Concurrent fetches against the store (= the store's pool size).
const FETCH_CONCURRENCY: usize = 4;

/// Store work admitted by the loop.
#[derive(Debug)]
pub enum MailboxJob {
    Append {
        topic: String,
        nonce: String,
        ciphertext: String,
    },
    Fetch {
        topic: String,
        after_seq: u64,
        max_entries: u32,
        max_bytes: u64,
    },
}

fn rate_limited(message: &str) -> MailboxResponse {
    MailboxResponse::Error {
        kind: MailboxErrorKind::RateLimited,
        message: message.into(),
    }
}

/// Loop-side admission: synchronous, no I/O. `Err` is the response to send
/// right away; `Ok` is store work for [`MailboxWorkers::submit`].
///
/// The relay treats topics as opaque strings and payloads as opaque blobs —
/// it cannot verify group membership (it holds no group key) and never
/// inspects entry contents. Authorization is quota-shaped, not
/// identity-shaped: rate budgets per peer and per source IP, plus the
/// store's per-topic and global caps.
pub fn admit(
    request: MailboxRequest,
    enabled: bool,
    peer: PeerId,
    conn: ConnectionId,
    gate: &mut MailboxGate,
    metrics: &RelayMetrics,
    now: Instant,
) -> Result<MailboxJob, MailboxResponse> {
    if !enabled {
        return Err(MailboxResponse::Error {
            kind: MailboxErrorKind::Disabled,
            message: "mailbox not configured on this relay".into(),
        });
    }
    match request {
        MailboxRequest::Append {
            topic,
            nonce,
            ciphertext,
        } => {
            // Charged on the base64 length (decoded size, to within two
            // bytes) so the decision needs no decode.
            let bytes = ((nonce.len() + ciphertext.len()) * 3 / 4) as u64;
            if !gate.admit_append(peer, conn, bytes, now) {
                metrics.mailbox_append("rate_limited", 0, 0);
                return Err(rate_limited("append rate limit exceeded"));
            }
            Ok(MailboxJob::Append {
                topic,
                nonce,
                ciphertext,
            })
        }
        MailboxRequest::Fetch {
            topic,
            after_seq,
            max_entries,
            max_bytes,
        } => {
            if !gate.admit_fetch(peer, conn, now) {
                metrics.mailbox_fetch_rate_limited();
                return Err(rate_limited("fetch rate limit exceeded"));
            }
            Ok(MailboxJob::Fetch {
                topic,
                after_seq,
                max_entries,
                max_bytes,
            })
        }
    }
}

/// Run one admitted job against the store.
pub async fn execute(
    store: &MailboxStore,
    job: MailboxJob,
    metrics: &RelayMetrics,
) -> MailboxResponse {
    match job {
        MailboxJob::Append {
            topic,
            nonce,
            ciphertext,
        } => {
            let (Some(nonce), Some(ciphertext)) = (b64::decode(&nonce), b64::decode(&ciphertext))
            else {
                metrics.mailbox_append("error", 0, 0);
                return MailboxResponse::Error {
                    kind: MailboxErrorKind::Internal,
                    message: "invalid base64 payload".into(),
                };
            };

            match store
                .append(&topic, &nonce, &ciphertext, unix_now_secs())
                .await
            {
                Ok(appended) => {
                    let bytes = (nonce.len() + ciphertext.len()) as u64;
                    metrics.mailbox_append("ok", bytes, appended.evicted);
                    if let Ok((entries, total)) = store.stats().await {
                        metrics.set_mailbox_stored(entries as i64, total as i64);
                    }
                    tracing::debug!(
                        topic = %short_topic(&topic),
                        seq = appended.seq,
                        evicted = appended.evicted,
                        "Mailbox: appended entry"
                    );
                    MailboxResponse::Appended {
                        seq: appended.seq,
                        epoch: appended.epoch,
                    }
                }
                Err(AppendError::TooLarge) => {
                    metrics.mailbox_append("too_large", 0, 0);
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::TooLarge,
                        message: "entry exceeds per-entry size cap".into(),
                    }
                }
                Err(AppendError::QuotaExceeded) => {
                    metrics.mailbox_append("quota_exceeded", 0, 0);
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::QuotaExceeded,
                        message: "mailbox storage quota exhausted".into(),
                    }
                }
                Err(AppendError::Db(e)) => {
                    metrics.mailbox_append("error", 0, 0);
                    tracing::error!("Mailbox append failed: {e}");
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::Internal,
                        message: "storage failure".into(),
                    }
                }
            }
        }
        MailboxJob::Fetch {
            topic,
            after_seq,
            max_entries,
            max_bytes,
        } => {
            // Bound the page the caller can demand; the frame cap is 16 MiB.
            let max_entries = max_entries.min(512);
            let max_bytes = max_bytes.min(8 * 1024 * 1024);
            match store.fetch(&topic, after_seq, max_entries, max_bytes).await {
                Ok(fetched) => {
                    metrics.mailbox_fetch(&topic, fetched.entries.len() as u64);
                    tracing::debug!(
                        topic = %short_topic(&topic),
                        after_seq,
                        returned = fetched.entries.len(),
                        truncated = fetched.truncated,
                        "Mailbox: served fetch"
                    );
                    MailboxResponse::Entries {
                        entries: fetched
                            .entries
                            .into_iter()
                            .map(|e| mailbox_protocol::MailboxEntry {
                                seq: e.seq,
                                nonce: b64::encode(&e.nonce),
                                ciphertext: b64::encode(&e.ciphertext),
                            })
                            .collect(),
                        latest_seq: fetched.latest_seq,
                        first_retained_seq: fetched.first_retained_seq,
                        epoch: fetched.epoch,
                        truncated: fetched.truncated,
                    }
                }
                Err(e) => {
                    tracing::error!("Mailbox fetch failed: {e}");
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::Internal,
                        message: "storage failure".into(),
                    }
                }
            }
        }
    }
}

/// Background executors for admitted jobs. `T` is the reply token — the
/// libp2p `ResponseChannel` in production — handed back untouched with the
/// response on the `results` channel the swarm loop polls.
pub struct MailboxWorkers<T> {
    store: Arc<MailboxStore>,
    metrics: RelayMetrics,
    appends: mpsc::Sender<(T, MailboxJob)>,
    fetch_slots: Arc<Semaphore>,
    results: mpsc::UnboundedSender<(T, MailboxResponse)>,
}

impl<T: Send + 'static> MailboxWorkers<T> {
    /// Spawn the append worker. Must be called inside a tokio runtime.
    pub fn spawn(
        store: Arc<MailboxStore>,
        metrics: RelayMetrics,
        results: mpsc::UnboundedSender<(T, MailboxResponse)>,
    ) -> Self {
        let (appends, mut queue) = mpsc::channel::<(T, MailboxJob)>(APPEND_QUEUE);
        {
            let store = store.clone();
            let metrics = metrics.clone();
            let results = results.clone();
            tokio::spawn(async move {
                // One at a time, in admission order.
                while let Some((reply, job)) = queue.recv().await {
                    let response = execute(&store, job, &metrics).await;
                    if results.send((reply, response)).is_err() {
                        return; // loop gone: shutting down
                    }
                }
            });
        }
        Self {
            store,
            metrics,
            appends,
            fetch_slots: Arc::new(Semaphore::new(FETCH_CONCURRENCY)),
            results,
        }
    }

    /// Queue `job`. Never blocks: an append that finds the queue full comes
    /// straight back as `Err((reply, RateLimited))` for the loop to send.
    pub fn submit(&self, reply: T, job: MailboxJob) -> Result<(), (T, MailboxResponse)> {
        match job {
            MailboxJob::Append { .. } => match self.appends.try_send((reply, job)) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full((reply, _)))
                | Err(mpsc::error::TrySendError::Closed((reply, _))) => {
                    self.metrics.mailbox_append("busy", 0, 0);
                    Err((reply, rate_limited("relay busy, retry later")))
                }
            },
            MailboxJob::Fetch { .. } => {
                let store = self.store.clone();
                let metrics = self.metrics.clone();
                let slots = self.fetch_slots.clone();
                let results = self.results.clone();
                tokio::spawn(async move {
                    let _slot = slots.acquire_owned().await;
                    let response = execute(&store, job, &metrics).await;
                    let _ = results.send((reply, response));
                });
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mailbox_store::MailboxLimits;
    use crate::rate_limit::{GateConfig, RateBudget};
    use std::time::Duration;

    fn gate(fetches_per_min: f64) -> MailboxGate {
        MailboxGate::new(GateConfig {
            appends: RateBudget::per_min(1000.0),
            append_bytes: RateBudget::per_min(1e9),
            fetches: RateBudget::per_min(fetches_per_min),
            ip_multiplier: 4,
            max_keys: 1000,
        })
    }

    fn metrics() -> RelayMetrics {
        RelayMetrics::new(&mut prometheus_client::registry::Registry::default())
    }

    fn fetch(topic: &str) -> MailboxRequest {
        MailboxRequest::Fetch {
            topic: topic.into(),
            after_seq: 0,
            max_entries: 10,
            max_bytes: 1024,
        }
    }

    async fn store() -> Arc<MailboxStore> {
        Arc::new(
            MailboxStore::open(
                ":memory:",
                MailboxLimits {
                    ttl: Duration::from_secs(3600),
                    max_entry_bytes: 1024 * 1024,
                    max_topic_entries: 10_000,
                    max_topic_bytes: 64 * 1024 * 1024,
                    max_total_bytes: 1024 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        )
    }

    /// #125: Fetch is rate limited, answered with the same
    /// `Error { kind: RateLimited }` shape appends have always used (the
    /// client already treats it as "back off, retry on the next drain").
    #[test]
    fn rate_limited_fetch_gets_rate_limited_error() {
        let mut gate = gate(3.0);
        let m = metrics();
        let peer = PeerId::random();
        let conn = ConnectionId::new_unchecked(1);
        let now = Instant::now();
        for _ in 0..3 {
            assert!(matches!(
                admit(fetch("t"), true, peer, conn, &mut gate, &m, now),
                Ok(MailboxJob::Fetch { .. })
            ));
        }
        match admit(fetch("t"), true, peer, conn, &mut gate, &m, now) {
            Err(MailboxResponse::Error {
                kind: MailboxErrorKind::RateLimited,
                ..
            }) => {}
            other => panic!("expected RateLimited, got {other:?}"),
        }
    }

    #[test]
    fn disabled_mailbox_short_circuits() {
        let mut gate = gate(3.0);
        let r = admit(
            fetch("t"),
            false,
            PeerId::random(),
            ConnectionId::new_unchecked(1),
            &mut gate,
            &metrics(),
            Instant::now(),
        );
        assert!(matches!(
            r,
            Err(MailboxResponse::Error {
                kind: MailboxErrorKind::Disabled,
                ..
            })
        ));
    }

    /// Appends complete in admission order (seq order == submit order), and
    /// every reply token comes back exactly once.
    #[tokio::test]
    async fn workers_answer_every_job_and_keep_append_order() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let workers = MailboxWorkers::<u32>::spawn(store().await, metrics(), tx);
        for i in 0..50u32 {
            let job = MailboxJob::Append {
                topic: "t".into(),
                nonce: b64::encode(&[0u8; 24]),
                ciphertext: b64::encode(format!("ct-{i}").as_bytes()),
            };
            workers.submit(i, job).unwrap();
            if i % 10 == 0 {
                workers
                    .submit(
                        1000 + i,
                        MailboxJob::Fetch {
                            topic: "t".into(),
                            after_seq: 0,
                            max_entries: 10,
                            max_bytes: 1 << 20,
                        },
                    )
                    .unwrap();
            }
        }
        let mut appended = Vec::new();
        let mut fetches = 0;
        while appended.len() < 50 || fetches < 5 {
            let (token, resp) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match resp {
                MailboxResponse::Appended { seq, .. } => appended.push((token, seq)),
                MailboxResponse::Entries { .. } => fetches += 1,
                other => panic!("unexpected {other:?}"),
            }
        }
        for (token, seq) in appended {
            assert_eq!(
                seq,
                token as u64 + 1,
                "append order must be admission order"
            );
        }
    }
}
