//! Browser/wasm32 P2P engine — minimal real-time changeset fan-out with
//! optional IndexedDB-backed persistence.
//!
//! This is a parallel, browser-only sibling to [`crate::engine`]. It shares
//! the same wire format ([`SyncRequest::Push`] / [`SyncResponse::PushAck`],
//! length-prefixed serde_json) via the shared `crate::wire` codecs (single
//! definition for both targets) so a browser peer can talk to a native peer
//! without protocol changes.
//!
//! ## Two flavours
//!
//! - [`WebSyncClient::connect`] — ephemeral. Identity, db_version, and
//!   shadow state live in memory only. A reload starts fresh and looks
//!   like a brand-new peer to the network.
//! - [`WebSyncClient::connect_persistent`] — IndexedDB-backed. Identity is
//!   restored on every reload (same `PeerId`), `db_version` is monotonic
//!   across reloads, and incoming changes are conflict-resolved against
//!   the persisted shadow table and only the winners are surfaced. This
//!   is what enables real local-first apps.
//!
//! ## What persistence covers
//!
//! - **Identity** — a single ed25519 keypair is generated on first load
//!   and persisted in the `meta` IndexedDB store. Subsequent reloads
//!   restore it and present the same `PeerId` to the network.
//! - **Local CRDT state** — every successful local write or accepted
//!   remote change is written to the `shadow` store, keyed by
//!   `(table, pk, cid)`. Conflict resolution on the next incoming change
//!   sees the persisted state.
//! - **Local db_version** — incremented on every local write and persisted
//!   so version-vector catch-up (when added) starts from the right place.
//!
//! ## What persistence does NOT cover
//!
//! - **Application data.** The browser app owns its own data store
//!   (IndexedDB rows, in-memory state, etc.). The engine emits resolved
//!   `ColumnChange` events via [`WebSyncClient::subscribe_resolved`]; the
//!   app applies them.
//!
//! ## Deletes
//!
//! [`WebSyncClient::submit_local_delete`] writes a `__deleted` tombstone
//! with native-parity causal-length semantics; incoming deletes are
//! resolved through the same `should_apply_delete` + `DeletePolicy` logic
//! the native engine uses (configure per-table policies via the
//! `*_with_config` constructors so they match the native registry).

use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::StreamExt;
use gloo_timers::future::IntervalStream;
use libp2p::{
    Multiaddr, PeerId as LibPeerId, Swarm, SwarmBuilder, identify, identity, noise, ping,
    request_response,
    swarm::{ConnectionId, NetworkBehaviour, SwarmEvent},
    yamux,
};
use tokio::sync::{Mutex, Notify, broadcast, mpsc, oneshot, watch};

use crate::auth::GroupKey;
use crate::messages::{ColumnChange, NodeId, SyncChangeset};
use crate::protocol::{SyncRequest, SyncResponse};
use crate::web_entity::BrowserEntity;
use crate::web_store::{BrowserStore, JoinedGroupRecord, group_store_name};
use crate::web_sync_core::{
    EphemeralStore, WebSyncConfig, apply_remote_changeset_core, changes_since_core,
    compute_store_digest, merge_config, reconcile_range_step, scoped_web_config,
    submit_local_delete_core, submit_local_write_core,
};

use crate::wire::push_protocol::{PUSH_PROTOCOL, PushCodec, PushRequest, PushResponse};
use crate::wire::snapshot_protocol::{SNAPSHOT_PROTOCOLS, SnapshotCodec};

/// Errors surfaced from the browser sync client.
#[derive(Debug, thiserror::Error)]
pub enum WebSyncError {
    #[error("multiaddr parse failed: {0}")]
    InvalidMultiaddr(String),
    #[error("swarm setup failed: {0}")]
    Setup(String),
    #[error("dial failed: {0}")]
    Dial(String),
    #[error("client task is not running")]
    NotRunning,
    #[error("storage error: {0}")]
    Store(String),
    #[error("identity decode failed: {0}")]
    Identity(String),
    /// A topic-scoped write (`submit_local_write` / `submit_local_delete`)
    /// targeted a group this client hasn't joined. Returned instead of the
    /// misleading `NotRunning` so callers can distinguish "engine dead" from
    /// "you routed a write to a group you left / never joined".
    #[error("no such joined group for this topic")]
    GroupNotJoined,
    /// [`WebSyncClient::leave_group`] was called on the default group. The
    /// default group is the client's primary sync scope and is torn down
    /// only when the client itself is dropped — it cannot be left.
    #[error("the default group cannot be left")]
    DefaultGroup,
    /// A multi-group operation ([`WebSyncClient::join_group`] et al.) was
    /// invoked on a transport that cannot host more than one group. Loopback
    /// is a single-pair in-process demo transport with no swarm, no relay,
    /// and no peer discovery, so it can only ever run the one default group.
    #[error("multi-group is not supported on this transport")]
    Unsupported,
}

#[derive(NetworkBehaviour)]
struct WebBehaviour {
    snapshot: request_response::Behaviour<SnapshotCodec>,
    push: request_response::Behaviour<PushCodec>,
    relay_client: libp2p::relay::client::Behaviour,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
}

enum Command {
    /// Caller-built changeset — fan-out as-is. Used by apps that want to
    /// build their own `SyncChangeset` (e.g. tombstones). `topic` is the
    /// EFFECTIVE (derived) topic selecting the target group.
    Publish {
        changeset: SyncChangeset,
        topic: String,
    },
    /// High-level local write — engine bumps `db_version` and per-column
    /// `col_version`, persists to shadow, then broadcasts. The new
    /// `db_version` is delivered back via `ack`. `topic` is the EFFECTIVE
    /// (derived) topic selecting the target group.
    SubmitLocal {
        table: String,
        pk: String,
        columns: Vec<(String, serde_json::Value)>,
        topic: String,
        ack: oneshot::Sender<Result<u64, WebSyncError>>,
    },
    /// High-level local row deletion — engine writes a `__deleted`
    /// tombstone (native-parity causal length), persists, then broadcasts.
    /// `topic` is the EFFECTIVE (derived) topic selecting the target group.
    SubmitLocalDelete {
        table: String,
        pk: String,
        topic: String,
        ack: oneshot::Sender<Result<u64, WebSyncError>>,
    },
    /// Register a fully-prepared additional sync group on the shared swarm
    /// (multi-group #93). The [`WebGroupInit`] is built entirely
    /// constructor-side (key derived, store opened, `site_id`/`db_version`
    /// loaded, channels created) so the engine only has to insert it into
    /// its `groups` map, trigger a late-join announce when the relay is
    /// already up, and spawn the group's tombstone GC sweep. `ack` reports
    /// success (idempotent: a re-join of an already-present effective topic
    /// acks `Ok`). Boxed because `WebGroupInit` is large relative to the
    /// other command variants.
    JoinGroup(Box<WebGroupInit>, oneshot::Sender<Result<(), WebSyncError>>),
    /// Remove a previously-joined group from the shared swarm. Refuses the
    /// default group (`Err(WebSyncError::DefaultGroup)`); the group's
    /// IndexedDB data is left intact so a later re-join restores it.
    LeaveGroup {
        effective_topic: String,
        ack: oneshot::Sender<Result<(), WebSyncError>>,
    },
    /// Manual "resync now" UI affordance (#93 companion ask). No payload —
    /// applies to every joined group. Fire-and-forget, like `Publish`: there
    /// is nothing meaningful to ack (the actual data arrives asynchronously
    /// as `ChangesetResponse`/`Push` traffic and is applied through the
    /// normal CRDT path).
    ForceResync,
    /// Dial a peer at an explicit multiaddr (bootstrap / invite-carried
    /// address). Fire-and-forget; see [`WebSyncClient::dial_peer`].
    DialPeer(Multiaddr),
}

/// Browser-side sync client.
///
/// Cheap to clone — internally a pair of channel senders. All clones share
/// the same underlying swarm task, which runs forever via
/// [`wasm_bindgen_futures::spawn_local`] until the last clone is dropped.
#[derive(Clone)]
pub struct WebSyncClient {
    cmd_tx: mpsc::UnboundedSender<Command>,
    /// Effective (derived) topic of the default group. Stamped onto every
    /// command so the engine routes topic-less client calls to the right
    /// group. Set once at construction; the public client API is unchanged.
    default_topic: String,
    /// User-facing topic of the default group (pre key-derivation). Held so
    /// [`Self::default_group`] can surface it and so a `join_group` for the
    /// default topic short-circuits to the default handle.
    default_user_topic: String,
    /// IndexedDB base store name, when this client is persistent. Joined
    /// groups open their own store at `group_store_name(store_name, topic)`;
    /// ephemeral clients carry `None` and give joined groups no store.
    store_name: Option<String>,
    /// `true` for loopback clients — the single-pair demo transport can host
    /// only the default group, so `join_group*` fail fast with
    /// [`WebSyncError::Unsupported`].
    loopback: bool,
    /// Registry of joined (non-default) groups, keyed by **user topic**, for
    /// idempotent joins: a repeat `join_group` with the same user topic
    /// returns the live handle without re-running the KDF. `Rc<RefCell<…>>`
    /// (not `Arc`) because the browser engine is single-threaded and the
    /// client is already `!Send` via its `Box<dyn Any>` table cache.
    group_registry: std::rc::Rc<std::cell::RefCell<HashMap<String, WebGroupHandle>>>,
    inbound_tx: broadcast::Sender<SyncChangeset>,
    resolved_tx: broadcast::Sender<ColumnChange>,
    /// `None` for ephemeral clients — keeps the public type uniform.
    store: Option<Arc<BrowserStore>>,
    /// Live snapshot of "what does the engine see right now" — peer
    /// list, relay-connected flag. The engine task pushes a fresh
    /// snapshot on every connection lifecycle event. UIs subscribe via
    /// [`Self::subscribe_status`]. `watch` (not `broadcast`) because
    /// the latest value is what matters; subscribers that fall behind
    /// just get the most recent value next time they read.
    status_rx: watch::Receiver<WebSyncStatus>,
    table_cache: Arc<std::sync::RwLock<HashMap<TypeId, Box<dyn Any>>>>,
}

/// Live debug snapshot exposed by [`WebSyncClient::subscribe_status`].
///
/// ## Readiness model
///
/// There are **two independent readiness states** here, and UIs that
/// conflate them will appear hung on cold start:
///
/// - `local_ready`: the IndexedDB store is open and the persisted
///   identity (keypair, site_id, db_version) has been restored. Once
///   `true`, [`BrowserStore::list_table_rows`] returns the same data the
///   previous session committed — the UI can render its main content.
///   This is `true` from the moment the [`WebSyncClient`] handle exists,
///   because the constructors await IndexedDB before returning.
/// - `relay_connected` / `connected_peer_ids`: peer-discovery state.
///   These can take **5–30 seconds** on a cold cellular start (relay
///   dial → AnnouncePresence → PeerList → dial each peer). Showing a
///   spinner gated on these values blocks the UI on a network round-trip
///   the user doesn't need to see local data.
///
/// **Recommended UI pattern**: render local content as soon as
/// `local_ready` is `true` (or equivalently, as soon as you hold a
/// `WebSyncClient`). Show a small "syncing" indicator gated on
/// `relay_connected` / `connected_peer_ids` next to the data, not
/// blocking it.
///
/// Each field updates on its own rhythm:
/// - `connected_peer_ids` and `relay_connected` change on every
///   `ConnectionEstablished` / `ConnectionClosed` swarm event.
/// - `local_peer_id` is set once at startup.
/// - `relay_peer_id` is set once at startup if the client was built
///   via `connect_via_relay`.
/// - `local_ready` is `true` from the first emitted snapshot.
/// - `relay_reconnect_attempts` increments each time the auto-reconnect
///   loop schedules a relay redial.
#[derive(Debug, Clone, Default)]
pub struct WebSyncStatus {
    /// `true` once the IndexedDB store is open and persistent identity
    /// is restored. UIs should render local content as soon as this is
    /// `true` — do not gate rendering on peer connectivity.
    pub local_ready: bool,
    pub local_peer_id: String,
    pub relay_peer_id: Option<String>,
    pub relay_connected: bool,
    /// Cumulative relay redial attempts made by the auto-reconnect loop
    /// this page-lifetime. Increments on each scheduled redial; a stable
    /// value + `relay_connected == true` means the link is healthy.
    pub relay_reconnect_attempts: u32,
    pub connected_peer_ids: Vec<String>,
    /// Subset of `connected_peer_ids` reached over at least one **direct**
    /// connection (not a relay circuit) — e.g. WebRTC-direct to a native
    /// peer that runs a browser listener. A peer listed here keeps syncing
    /// if the relay goes away.
    pub direct_peer_ids: Vec<String>,
    /// User-facing topics this client currently holds a group for, **default
    /// group first**. Grows on [`WebSyncClient::join_group`] and shrinks on
    /// [`WebSyncClient::leave_group`]. UIs can render a group switcher from
    /// this without tracking joins themselves.
    pub joined_topics: Vec<String>,
}

impl WebSyncClient {
    /// Build an **ephemeral** client and dial `peer_multiaddr` over WebSocket.
    ///
    /// Identity, `db_version`, and shadow state live in memory only.
    /// Reload = fresh peer. Use [`Self::connect_persistent`] if you want
    /// a stable `PeerId` and CRDT continuity across reloads.
    pub fn connect(
        peer_multiaddr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
    ) -> Result<Self, WebSyncError> {
        Self::connect_with_config(
            peer_multiaddr,
            user_topic,
            passphrase,
            WebSyncConfig::default(),
        )
    }

    /// [`Self::connect`] with explicit per-table sync configuration
    /// (delete policies, PK columns). See [`WebSyncConfig`].
    pub fn connect_with_config(
        peer_multiaddr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        config: WebSyncConfig,
    ) -> Result<Self, WebSyncError> {
        let keypair = identity::Keypair::generate_ed25519();
        let site_id = NodeId(rand_site_id());
        Self::start(
            peer_multiaddr,
            user_topic,
            passphrase,
            config,
            keypair,
            site_id,
            0,
            None,
            None,       // ephemeral — no base store name for joined groups
            None,       // not relay-mediated discovery
            Vec::new(), // ephemeral — no persistent peer-addr cache
            Vec::new(), // ephemeral — no default store, nothing to rejoin
        )
    }

    /// Build a **persistent** client. Restores or initializes IndexedDB
    /// state in `wavesync-<store_name>`.
    ///
    /// Async because the IndexedDB open + read transactions are async.
    /// On first call, generates a fresh keypair and `site_id`, persists
    /// them, and starts at `db_version=0`. On subsequent calls (same
    /// `store_name`), restores the persisted identity so the network sees
    /// the same `PeerId` as before.
    pub async fn connect_persistent(
        peer_multiaddr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
    ) -> Result<Self, WebSyncError> {
        Self::connect_persistent_with_config(
            peer_multiaddr,
            user_topic,
            passphrase,
            store_name,
            WebSyncConfig::default(),
        )
        .await
    }

    /// [`Self::connect_persistent`] with explicit per-table sync
    /// configuration (delete policies, PK columns). See [`WebSyncConfig`].
    pub async fn connect_persistent_with_config(
        peer_multiaddr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
        config: WebSyncConfig,
    ) -> Result<Self, WebSyncError> {
        let store = BrowserStore::open(store_name)
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        let keypair = match store
            .get_keypair()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(bytes) => identity::Keypair::from_protobuf_encoding(&bytes)
                .map_err(|e| WebSyncError::Identity(e.to_string()))?,
            None => {
                let kp = identity::Keypair::generate_ed25519();
                let bytes = kp
                    .to_protobuf_encoding()
                    .map_err(|e| WebSyncError::Identity(e.to_string()))?;
                store
                    .put_keypair(&bytes)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                kp
            }
        };

        let site_id = match store
            .get_site_id()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(id) => id,
            None => {
                let id = NodeId(rand_site_id());
                store
                    .put_site_id(&id)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                id
            }
        };

        let db_version = store
            .get_db_version()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        // Auto-rejoin (#93 persistence): restore any groups joined in a
        // previous session before `store` is wrapped in the `Arc` below.
        // Best-effort per record — see `load_rejoin_inits`.
        let rejoin_inits = load_rejoin_inits(&store, store_name).await;

        Self::start(
            peer_multiaddr,
            user_topic,
            passphrase,
            config,
            keypair,
            site_id,
            db_version,
            Some(Arc::new(store)),
            Some(store_name.to_string()),
            None, // not relay-mediated discovery
            // Single-peer dial: caller already gave us the exact target
            // multiaddr, so the cache wouldn't add anything. The cache
            // is for relay-mediated topologies where we don't know the
            // peer set ahead of time.
            Vec::new(),
            rejoin_inits,
        )
    }

    /// Build a persistent client that connects through a relay for
    /// peer discovery — the WhatsApp-Web-style topology.
    ///
    /// `relay_addr` must be a fully-qualified multiaddr including the
    /// `/p2p/<relay-peer-id>` suffix, e.g.
    /// `/ip4/127.0.0.1/tcp/4002/ws/p2p/12D3KooW…`. The client:
    ///
    /// 1. Dials the relay over WebSocket.
    /// 2. On connection establish, sends `PushRequest::AnnouncePresence
    ///    { topic }`. The relay responds with `PushResponse::PeerList`
    ///    of circuit-relay multiaddrs for every other peer on the same
    ///    topic. The client dials each.
    /// 3. Stays subscribed to inbound `PushRequest::PeerJoined` from
    ///    the relay so newly-arriving peers get dialed too.
    /// 4. Sync flows over the discovered peer connections (direct or
    ///    circuit-relayed depending on what's reachable).
    ///
    /// Identity (keypair + site_id + db_version) is persisted to
    /// IndexedDB at `wavesync-<store_name>` exactly like
    /// [`Self::connect_persistent`].
    ///
    /// Note on browser security: when the demo is served over HTTPS,
    /// browsers block plain `ws://` connections (mixed-content). The
    /// `relay_addr` must use `wss://` (terminated at a reverse proxy)
    /// or the demo must be served over HTTP for development.
    ///
    /// ## Cold-start UI guidance
    ///
    /// This function returns **as soon as IndexedDB is open and identity
    /// is restored** — typically <100 ms. The relay dial is fire-and-
    /// forget, and peer discovery (announce → PeerList → dial each peer)
    /// can take 5–30 seconds on cellular before the first sync peer
    /// appears. **Do not gate UI rendering on
    /// [`WebSyncStatus::relay_connected`] or
    /// [`WebSyncStatus::connected_peer_ids`]** — show local data the
    /// moment this function returns. Once you hold a [`WebSyncClient`],
    /// the IndexedDB store is queryable. See [`WebSyncStatus`] for the
    /// recommended readiness model.
    pub async fn connect_via_relay(
        relay_addr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
    ) -> Result<Self, WebSyncError> {
        Self::connect_via_relay_with_config(
            relay_addr,
            user_topic,
            passphrase,
            store_name,
            WebSyncConfig::default(),
        )
        .await
    }

    /// [`Self::connect_via_relay`] with explicit per-table sync
    /// configuration (delete policies, PK columns). See [`WebSyncConfig`].
    pub async fn connect_via_relay_with_config(
        relay_addr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
        config: WebSyncConfig,
    ) -> Result<Self, WebSyncError> {
        // Parse the relay multiaddr early so we fail fast on malformed
        // input, and extract the peer-id so the engine can recognize
        // "this connection is to the relay" later.
        let parsed: Multiaddr = relay_addr
            .parse()
            .map_err(|e: libp2p::multiaddr::Error| WebSyncError::InvalidMultiaddr(e.to_string()))?;
        let relay_peer_id = peer_id_from_multiaddr(&parsed).ok_or_else(|| {
            WebSyncError::InvalidMultiaddr("relay multiaddr must end in /p2p/<peer-id>".into())
        })?;

        let store = BrowserStore::open(store_name)
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        let keypair = match store
            .get_keypair()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(bytes) => identity::Keypair::from_protobuf_encoding(&bytes)
                .map_err(|e| WebSyncError::Identity(e.to_string()))?,
            None => {
                let kp = identity::Keypair::generate_ed25519();
                let bytes = kp
                    .to_protobuf_encoding()
                    .map_err(|e| WebSyncError::Identity(e.to_string()))?;
                store
                    .put_keypair(&bytes)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                kp
            }
        };

        let site_id = match store
            .get_site_id()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(id) => id,
            None => {
                let id = NodeId(rand_site_id());
                store
                    .put_site_id(&id)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                id
            }
        };

        let db_version = store
            .get_db_version()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        // Cache tunables match `peer_addrs.rs` on native: 7-day window
        // (a peer not seen in a week is most likely gone), fail-count
        // cap of 10 (matches gRPC/Envoy outlier-detection thresholds).
        // GC + load are best-effort — the cache is a startup optimisation,
        // not part of the connectivity contract, so any error here is
        // logged and swallowed.
        const MAX_AGE_SECS: u64 = 7 * 24 * 60 * 60;
        const MAX_FAIL_COUNT: u32 = 10;
        if let Err(e) = store.gc_peer_addresses(MAX_AGE_SECS, MAX_FAIL_COUNT).await {
            tracing::debug!("WebSyncClient: peer_addrs gc failed: {e}");
        }
        let cached_peer_addrs = match store
            .load_recent_peer_addresses(MAX_AGE_SECS, MAX_FAIL_COUNT)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!("WebSyncClient: peer_addrs load failed: {e}");
                Vec::new()
            }
        };
        if !cached_peer_addrs.is_empty() {
            tracing::info!(
                "WebSyncClient: loaded {} cached peer address(es) from previous session",
                cached_peer_addrs.len()
            );
        }

        // Auto-rejoin (#93 persistence): restore any groups joined in a
        // previous session before `store` is wrapped in the `Arc` below.
        // Best-effort per record — see `load_rejoin_inits`.
        let rejoin_inits = load_rejoin_inits(&store, store_name).await;

        Self::start(
            relay_addr,
            user_topic,
            passphrase,
            config,
            keypair,
            site_id,
            db_version,
            Some(Arc::new(store)),
            Some(store_name.to_string()),
            Some(relay_peer_id),
            cached_peer_addrs,
            rejoin_inits,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start(
        peer_multiaddr: &str,
        user_topic: &str,
        passphrase: Option<&str>,
        config: WebSyncConfig,
        keypair: identity::Keypair,
        site_id: NodeId,
        db_version: u64,
        store: Option<Arc<BrowserStore>>,
        // IndexedDB base name for persistent clients, so joined groups can
        // open their own per-group store; `None` for ephemeral clients.
        store_name: Option<String>,
        // When `Some`, treat the dialed multiaddr as a relay rather
        // than a sync peer: send AnnouncePresence on connect, accept
        // PeerJoined inbounds from this peer-id only, and exclude this
        // peer from snapshot-Push fan-out. `None` keeps the legacy
        // single-peer-dial behavior used by `connect_persistent` and
        // `connect`.
        relay_peer_id: Option<LibPeerId>,
        // Pre-loaded peer-address cache (`connect_via_relay` only —
        // empty for the other constructors). Dialed by `run_swarm` as
        // soon as the relay is reachable so circuit-relay catch-up can
        // start before the AnnouncePresence/PeerList round-trip
        // completes.
        cached_peer_addrs: Vec<crate::web_store::CachedPeerAddr>,
        // Groups restored from a previous session's persisted joins
        // (`load_rejoin_inits`, called by the two persistent constructors
        // before this function). Empty for ephemeral clients (no default
        // store to load from) and for the plain `connect`/`connect_with_config`
        // path. Seeded into the engine's `groups` map and the client's
        // `group_registry` alongside the default group, before `run_swarm`
        // starts — so the first relay-connect announce drain covers them too.
        rejoin_inits: Vec<WebGroupInit>,
    ) -> Result<Self, WebSyncError> {
        let group_key = passphrase.map(|p| GroupKey::from_passphrase(p, user_topic));
        let effective_topic = group_key
            .as_ref()
            .map(|gk| gk.derive_topic(user_topic))
            .unwrap_or_else(|| user_topic.to_string());

        let target: Multiaddr = peer_multiaddr
            .parse()
            .map_err(|e: libp2p::multiaddr::Error| WebSyncError::InvalidMultiaddr(e.to_string()))?;

        let local_peer_id = keypair.public().to_peer_id();

        // `with_other_transport`'s closure must return either a bare
        // Transport or a `Result<T, Box<dyn Error + Send + Sync>>` — the
        // two `TryIntoTransport` impls in libp2p 0.56. Anything else
        // (incl. our own error type) compile-fails with a confusing
        // `Result<...>: Transport not satisfied` error. Box noise errors
        // explicitly to land in the documented happy path.
        // The `.with_relay_client(...)` step after `with_other_transport`
        // wraps our base WebSocket transport with libp2p's circuit-relay
        // client. After that, `swarm.dial(/p2p/<relay>/p2p-circuit/p2p/<peer>)`
        // is routable — the relay-client transport handles the inner hop.
        // Without this step those dials fail with an unrouted-address
        // error. The `with_behaviour` closure now receives `(key,
        // relay_client)` so the produced `relay_client::Behaviour` is
        // wired into our `WebBehaviour`.
        let mut swarm = SwarmBuilder::with_existing_identity(keypair)
            .with_wasm_bindgen()
            .with_other_transport(|key| {
                use libp2p::Transport;
                use libp2p::core::upgrade::Version;
                let ws = libp2p::websocket_websys::Transport::default();
                let auth = noise::Config::new(key)
                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    ws.upgrade(Version::V1)
                        .authenticate(auth)
                        .multiplex(yamux::Config::default()),
                )
            })
            .map_err(|e| WebSyncError::Setup(format!("transport: {e}")))?
            // WebRTC-direct: dials a native peer's browser listener
            // (`/udp/…/webrtc-direct/certhash/…`) without any relay. The
            // transport authenticates with Noise itself and verifies the
            // certhash, so it yields `(PeerId, muxer)` directly.
            .with_other_transport(|key| {
                libp2p::webrtc_websys::Transport::new(libp2p::webrtc_websys::Config::new(key))
            })
            .map_err(|e| WebSyncError::Setup(format!("webrtc transport: {e}")))?
            .with_relay_client(noise::Config::new, yamux::Config::default)
            .map_err(|e| WebSyncError::Setup(format!("relay client: {e}")))?
            .with_behaviour(|key, relay_client| WebBehaviour {
                snapshot: request_response::Behaviour::new(
                    // Advertise the whole ladder (newest first), mirroring
                    // native (engine/behaviour.rs) so request-response
                    // negotiates the best common rung with each peer.
                    SNAPSHOT_PROTOCOLS
                        .iter()
                        .map(|p| (p.clone(), request_response::ProtocolSupport::Full)),
                    // Match the native side (engine/behaviour.rs): a
                    // catch-up `ChangesetResponse` against a peer with
                    // months of history can take well over the default
                    // 10s, especially over a circuit relay. 30s matches
                    // what the native swarm uses and keeps the two
                    // sides symmetric. Issue #59 sub-bug 2.
                    request_response::Config::default()
                        .with_request_timeout(Duration::from_secs(30)),
                ),
                push: request_response::Behaviour::new(
                    [(PUSH_PROTOCOL, request_response::ProtocolSupport::Full)],
                    request_response::Config::default(),
                ),
                relay_client,
                identify: identify::Behaviour::new(identify::Config::new(
                    crate::wire::IDENTIFY_PROTOCOL_VERSION.to_string(),
                    key.public(),
                )),
                ping: ping::Behaviour::default(),
            })
            .map_err(|e| WebSyncError::Setup(format!("behaviour: {e}")))?
            // Default in libp2p 0.55+ is 10 seconds — far too short for a
            // relay connection that may be idle between announces while no
            // peers exist on the topic. The browser would close the relay
            // connection 10s after the AnnouncePresence round-trip,
            // re-dial, repeat. Match the relay's 5-minute default so the
            // connection stays up across quiet periods. Ping
            // (`ping::Behaviour::default()` interval = 15s) keeps it
            // measurably alive within that window.
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(300)))
            .build();

        swarm
            .dial(target.clone())
            .map_err(|e| WebSyncError::Dial(e.to_string()))?;

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (inbound_tx, _) = broadcast::channel(64);
        let (resolved_tx, _) = broadcast::channel(256);

        // Auto-rejoin (#93 persistence): turn each restored `WebGroupInit`
        // into both the engine-side `WebGroupState` (pre-seeded into
        // `run_swarm`'s `groups` map below, alongside the default group —
        // NOT sent as a `Command::JoinGroup`, since the swarm task hasn't
        // been spawned yet) and the client-side `WebGroupHandle` (seeded
        // into `group_registry` so a later `join_group`/`join_group_with_key`
        // call for the same user_topic is a registry hit, returning the
        // live handle instead of re-deriving or re-registering). Building
        // both from the one `WebGroupInit` here — rather than replaying
        // `Command::JoinGroup` after spawn — means the very first
        // relay-connect announce drain (which walks `announced == false`
        // groups) already covers every rejoined group, with no separate
        // late-join path to keep in sync.
        let mut extra_groups: Vec<WebGroupState> = Vec::with_capacity(rejoin_inits.len());
        let mut extra_registry: HashMap<String, WebGroupHandle> =
            HashMap::with_capacity(rejoin_inits.len());
        for init in rejoin_inits {
            let WebGroupInit {
                user_topic: g_user_topic,
                topic: g_topic,
                kind: g_kind,
                group_key: g_group_key,
                config: g_config,
                store: g_store,
                site_id: g_site_id,
                db_version: g_db_version,
                inbound_tx: g_inbound_tx,
                resolved_tx: g_resolved_tx,
            } = init;
            let handle = WebGroupHandle {
                user_topic: g_user_topic.clone(),
                effective_topic: g_topic.clone(),
                kind: g_kind.clone(),
                inbound_tx: g_inbound_tx.clone(),
                resolved_tx: g_resolved_tx.clone(),
                store: g_store.clone(),
                cmd_tx: cmd_tx.clone(),
                table_cache: Arc::new(std::sync::RwLock::new(HashMap::new())),
            };
            extra_registry.insert(g_user_topic.clone(), handle);
            extra_groups.push(WebGroupState {
                user_topic: g_user_topic,
                topic: g_topic,
                kind: g_kind,
                group_key: g_group_key,
                config: g_config,
                store: g_store,
                site_id: g_site_id,
                db_version: Arc::new(Mutex::new(g_db_version)),
                inbound_tx: g_inbound_tx,
                resolved_tx: g_resolved_tx,
                rejected_peers: HashMap::new(),
                // Not yet announced this connection — covered by the same
                // loop-head drain that announces the default group.
                announced: false,
            });
        }
        if !extra_groups.is_empty() {
            tracing::info!(
                "WebSyncClient: auto-rejoined {} group(s) from a previous session",
                extra_groups.len()
            );
        }

        let (status_tx, status_rx) = watch::channel(WebSyncStatus {
            // True from the first snapshot: by the time `start()` is
            // called, the constructors above have already opened
            // IndexedDB and restored identity. UIs that subscribe before
            // any peer event still see `local_ready = true` immediately.
            local_ready: true,
            local_peer_id: local_peer_id.to_string(),
            relay_peer_id: relay_peer_id.map(|p| p.to_string()),
            relay_connected: false,
            relay_reconnect_attempts: 0,
            connected_peer_ids: Vec::new(),
            direct_peer_ids: Vec::new(),
            // The default group is present from construction; join/leave
            // grow and shrink this list. Auto-rejoined groups are included
            // from the first snapshot — default first, matching the
            // documented "default group first" ordering.
            joined_topics: std::iter::once(user_topic.to_string())
                .chain(extra_groups.iter().map(|g| g.user_topic.clone()))
                .collect(),
        });

        tracing::info!(
            "WebSyncClient: peer {local_peer_id}, dialing {target}, topic={effective_topic}, persistent={}",
            store.is_some()
        );

        // Single funnel point for both persistent constructors
        // (`connect_persistent_with_config` and `connect_via_relay_with_config`
        // both call through here) — `store` is `Some` only for those, `None`
        // for the ephemeral `connect`/`connect_with_config` path. Clone the
        // config now, before it's moved into `EngineState` below, so the
        // startup GC sweep has its own copy.
        let gc_config = config.clone();

        // The one default group. `run_swarm` keys it in its `groups` map by
        // its effective topic; `EngineState.default_topic` holds that key.
        let default_group = WebGroupState {
            user_topic: user_topic.to_string(),
            topic: effective_topic.clone(),
            kind: None,
            group_key,
            config,
            store: store.clone(),
            site_id,
            db_version: Arc::new(Mutex::new(db_version)),
            inbound_tx: inbound_tx.clone(),
            resolved_tx: resolved_tx.clone(),
            rejected_peers: HashMap::new(),
            announced: false,
        };

        let state = EngineState {
            // When a relay peer-id is set, the multiaddr we just dialed
            // (`target`) *is* the relay — remember it so the reconnect
            // loop has a redial target. `None` for the single-peer
            // constructors, which get no auto-reconnect machinery.
            relay_addr: relay_peer_id.as_ref().map(|_| target.clone()),
            relay_peer_id,
            cached_peer_addrs,
            status_tx,
            default_topic: effective_topic.clone(),
        };

        wasm_bindgen_futures::spawn_local(run_swarm(
            swarm,
            cmd_rx,
            state,
            default_group,
            extra_groups,
        ));

        // Physically collect aged tombstones off the startup path. Exclusion
        // already hides them from every sync surface; this only reclaims
        // IndexedDB storage, so a failure costs nothing but bytes. Runs once
        // here (not per-constructor) since both persistent constructors
        // funnel through this single `start()`; ephemeral clients have no
        // `store` and get nothing.
        if let Some(gc_store) = store.clone() {
            wasm_bindgen_futures::spawn_local(async move {
                let now = crate::web_store::now_secs();
                match crate::web_sync_core::gc_aged_tombstones_core(&gc_config, &*gc_store, now)
                    .await
                {
                    Ok(0) => {}
                    Ok(n) => {
                        tracing::info!("WebSyncClient: tombstone GC reaped {n} aged tombstone(s)")
                    }
                    Err(e) => {
                        tracing::warn!("WebSyncClient: tombstone GC failed (non-fatal): {e}")
                    }
                }
            });
        }

        Ok(Self {
            cmd_tx,
            default_topic: effective_topic,
            default_user_topic: user_topic.to_string(),
            store_name,
            loopback: false,
            group_registry: std::rc::Rc::new(std::cell::RefCell::new(extra_registry)),
            inbound_tx,
            resolved_tx,
            store,
            status_rx,
            table_cache: Arc::new(std::sync::RwLock::new(HashMap::new())),
        })
    }

    /// Broadcast a caller-built changeset to all currently connected peers.
    ///
    /// This is the low-level escape hatch for apps that want to construct
    /// `SyncChangeset` themselves (e.g. for tombstones / deletes). For
    /// regular inserts and updates use [`Self::submit_local_write`].
    pub fn publish(&self, changeset: SyncChangeset) -> Result<(), WebSyncError> {
        self.cmd_tx
            .send(Command::Publish {
                changeset,
                topic: self.default_topic.clone(),
            })
            .map_err(|_| WebSyncError::NotRunning)
    }

    /// Manually request a full catch-up resync of every joined group right
    /// now, instead of waiting for the next periodic version-vector tick or
    /// peer-discovery event. This is **bandwidth-expensive**: it asks every
    /// currently connected peer (per group) for a `VersionVector` catch-up
    /// with `your_last_db_version: 0`, i.e. "give me everything you have"
    /// (Rule 2.5) — not just the delta since the last-seen cursor. Applying
    /// already-seen changes again is a no-op (CRDT apply is idempotent), so
    /// over-fetching is safe; the persisted per-peer cursors are never
    /// cleared, only re-advanced by the responses that come back.
    ///
    /// Also nudges relay re-announce (all groups) and, if the relay link is
    /// currently down, an immediate reconnect attempt.
    ///
    /// Fire-and-forget, like [`Self::publish`]: this is a UI "resync now"
    /// recovery affordance (#93 companion ask), not a request with a
    /// meaningful synchronous result — the actual data lands asynchronously
    /// through the normal sync paths. Silently does nothing if the engine
    /// task is gone.
    pub fn force_resync(&self) {
        let _ = self.cmd_tx.send(Command::ForceResync);
    }

    /// Dial a peer directly at `multiaddr`, without waiting for the relay
    /// to introduce it.
    ///
    /// Meant for addresses the app learned out of band: an invite link, a
    /// bootstrap list, or a native node's
    /// `NetworkStatus::browser_listen_addrs` (a native peer built with
    /// `with_browser_listener`, address shape
    /// `/ip4/…/udp/…/webrtc-direct/certhash/…/p2p/<peer-id>`). It works
    /// with the relay down. The address must end in `/p2p/<peer-id>`: the
    /// connection is authenticated against that id (Noise), and the
    /// regular per-group HMAC checks apply to everything synced over it.
    /// A successful connection is cached like any other, so the next page
    /// load redials it on its own.
    ///
    /// Returns [`WebSyncError::InvalidMultiaddr`] for an unparsable address
    /// or one without a trailing peer id. Dial failures are asynchronous
    /// and only logged.
    pub fn dial_peer(&self, multiaddr: &str) -> Result<(), WebSyncError> {
        let addr: Multiaddr = multiaddr
            .parse()
            .map_err(|e: libp2p::multiaddr::Error| WebSyncError::InvalidMultiaddr(e.to_string()))?;
        if peer_id_from_multiaddr(&addr).is_none() {
            return Err(WebSyncError::InvalidMultiaddr(
                "address must end in /p2p/<peer-id>".into(),
            ));
        }
        let _ = self.cmd_tx.send(Command::DialPeer(addr));
        Ok(())
    }

    /// Dial a native peer from its connection hints (the compact string a
    /// native node's `WaveSyncDb::connection_hints()` produces, e.g. carried
    /// in an invite). Every browser-dialable (WebRTC-direct) address in the
    /// hints is handed to [`Self::dial_peer`]; the other kinds (QUIC, TCP)
    /// cannot be dialed from a browser and are ignored. Returns how many
    /// addresses were dialed (0 when the native peer runs no browser
    /// listener). Same trust model as `dial_peer`: addresses only, the
    /// connection is Noise-authenticated and nothing syncs before the group
    /// HMAC check.
    pub fn dial_peer_hints(&self, hints: &str) -> Result<usize, WebSyncError> {
        let hints: crate::hints::PeerHints =
            hints.parse().map_err(|e: crate::hints::PeerHintsError| {
                WebSyncError::InvalidMultiaddr(e.to_string())
            })?;
        let mut dialed = 0;
        for addr in hints.dial_addrs() {
            if addr_is_browser_direct(&addr) {
                self.dial_peer(&addr.to_string())?;
                dialed += 1;
            }
        }
        Ok(dialed)
    }

    /// High-level local write.
    ///
    /// Looks up the current shadow entry for each `(table, pk, column)`,
    /// bumps `col_version`, persists the new shadow row, increments
    /// `db_version`, and broadcasts the resulting `SyncChangeset` to all
    /// connected peers. Returns the new `db_version`.
    ///
    /// Persistent clients durably commit the new shadow rows and
    /// `db_version` to IndexedDB before the broadcast — a peer that
    /// receives this changeset and later sends back catch-up traffic
    /// will see consistent state. Ephemeral clients keep all of this in
    /// memory.
    pub async fn submit_local_write(
        &self,
        table: &str,
        pk: &str,
        columns: Vec<(String, serde_json::Value)>,
    ) -> Result<u64, WebSyncError> {
        self.default_group()
            .submit_local_write(table, pk, columns)
            .await
    }

    /// High-level local row deletion.
    ///
    /// Writes a `__deleted` tombstone whose causal length is one above the
    /// row's max `col_version` (so it beats every prior column write),
    /// persists it atomically with the `db_version` bump, and broadcasts
    /// the tombstone changeset to all connected peers. Receiving peers —
    /// native or browser — resolve it through their delete policy
    /// (`DeleteWins` by default; see
    /// [`WebTableConfig`](crate::web_sync_core::WebTableConfig)).
    ///
    /// Returns the new `db_version`.
    pub async fn submit_local_delete(&self, table: &str, pk: &str) -> Result<u64, WebSyncError> {
        self.default_group().submit_local_delete(table, pk).await
    }

    /// Type-safe wrapper around [`Self::submit_local_write`].
    ///
    /// Apps implement [`BrowserEntity`] for their domain types and call
    /// `client.submit(&task).await` instead of building the column bag
    /// by hand. This is the path the reactive
    /// [`use_synced_table`](crate::dioxus::use_synced_table) hook takes
    /// internally; using it consistently means local edits flow through
    /// the same channel remote ones do, so reactive subscribers don't
    /// need a special optimistic-update path.
    pub async fn submit<E: BrowserEntity>(
        &self,
        table: &str,
        entity: &E,
    ) -> Result<u64, WebSyncError> {
        self.default_group().submit(table, entity).await
    }

    /// Subscribe to **raw** incoming changesets from peers.
    ///
    /// Each received message arrives whole, **before** local conflict
    /// resolution. Useful if the app wants to inspect the wire format
    /// directly or implement its own resolution. Most apps want
    /// [`Self::subscribe_resolved`] instead.
    pub fn subscribe(&self) -> broadcast::Receiver<SyncChangeset> {
        self.inbound_tx.subscribe()
    }

    /// Subscribe to per-column changes the engine has committed to its
    /// shadow store.
    ///
    /// Fires for **both** local writes (echoed after `submit_local_write`
    /// persists) and remote pushes (after they win conflict resolution).
    /// Reactive UIs can drive themselves entirely off this single stream
    /// without needing to special-case the optimistic-update path.
    /// Apps that genuinely want only-remote events can filter by
    /// `site_id != my_site_id`.
    pub fn subscribe_resolved(&self) -> broadcast::Receiver<ColumnChange> {
        self.resolved_tx.subscribe()
    }

    /// `true` if this client is backed by IndexedDB persistence.
    pub fn is_persistent(&self) -> bool {
        self.store.is_some()
    }

    /// Access the underlying [`BrowserStore`] for direct reads.
    ///
    /// `None` when the client was constructed via [`Self::connect`]
    /// (ephemeral). The store is what application UIs use to materialize
    /// initial state on mount via `list_table_rows`. This is the **default
    /// group's** store; per-group stores are reached via
    /// [`WebGroupHandle::store`].
    pub fn store(&self) -> Option<Arc<BrowserStore>> {
        self.store.clone()
    }

    /// Read a cached value from the **default group's** per-handle
    /// [`TypeId`] cache (delegates to [`WebGroupHandle::get_table_cache`]).
    pub fn get_table_cache<T: Clone + 'static>(&self) -> Option<T> {
        self.default_group().get_table_cache::<T>()
    }

    /// Store a value in the **default group's** per-handle [`TypeId`] cache
    /// (delegates to [`WebGroupHandle::set_table_cache`]).
    pub fn set_table_cache<T: 'static>(&self, data: T) {
        self.default_group().set_table_cache(data)
    }

    /// Handle to the default group — the group this client was constructed
    /// with. Cheap: clones a handful of `Arc`s / channel senders. The
    /// returned handle aliases the same channels, store, and per-handle
    /// table cache the client's own delegating methods use, so writes and
    /// subscriptions through it are indistinguishable from the client's.
    pub fn default_group(&self) -> WebGroupHandle {
        WebGroupHandle {
            user_topic: self.default_user_topic.clone(),
            effective_topic: self.default_topic.clone(),
            kind: None,
            inbound_tx: self.inbound_tx.clone(),
            resolved_tx: self.resolved_tx.clone(),
            store: self.store.clone(),
            cmd_tx: self.cmd_tx.clone(),
            table_cache: self.table_cache.clone(),
        }
    }

    /// Handle to an already-joined non-default group by its user topic, or
    /// `None` if this client has no such group.
    ///
    /// Returns a live handle for any group present in the registry — one this
    /// session joined via [`Self::join_group`]/[`Self::join_group_with_key`],
    /// **or one auto-rejoined from a previous session's persisted joins** on
    /// construction (#93 persistence). This is the accessor an app uses after a
    /// reload to reach a group that resumed syncing automatically, without
    /// re-supplying its passphrase (and without paying the Argon2id stretch a
    /// fresh `join_group` fast-paths past anyway). The default group is reached
    /// via [`Self::default_group`], not here.
    pub fn group(&self, user_topic: &str) -> Option<WebGroupHandle> {
        self.group_registry.borrow().get(user_topic).cloned()
    }

    /// Join an additional sync group by passphrase (multi-group #93).
    ///
    /// Derives the group key with Argon2id (**slow** — seconds on wasm; run
    /// off the interaction hot path), opens the group's own IndexedDB store
    /// when this client is persistent, and registers the group on the shared
    /// swarm. Idempotent per `user_topic`: a repeat join returns the live
    /// handle without re-deriving. When the relay is already connected the
    /// engine announces the new group immediately.
    ///
    /// Returns [`WebSyncError::Unsupported`] on loopback clients — the
    /// single-pair demo transport has no swarm and can host only the default
    /// group.
    pub async fn join_group(
        &self,
        user_topic: &str,
        passphrase: &str,
        kind: Option<&str>,
    ) -> Result<WebGroupHandle, WebSyncError> {
        self.join_group_inner(user_topic, GroupKeyMaterial::Passphrase(passphrase), kind)
            .await
    }

    /// Join an additional sync group with a pre-derived 32-byte group key
    /// (multi-group #93), skipping the Argon2id stretch. Use when the key
    /// was derived off-thread (e.g. a Web Worker running the KDF) to avoid
    /// blocking the main thread. Same idempotency, store, and transport
    /// rules as [`Self::join_group`].
    pub async fn join_group_with_key(
        &self,
        user_topic: &str,
        key: &[u8; 32],
        kind: Option<&str>,
    ) -> Result<WebGroupHandle, WebSyncError> {
        self.join_group_inner(user_topic, GroupKeyMaterial::Raw(key), kind)
            .await
    }

    async fn join_group_inner(
        &self,
        user_topic: &str,
        material: GroupKeyMaterial<'_>,
        kind: Option<&str>,
    ) -> Result<WebGroupHandle, WebSyncError> {
        // Loopback can't host a second group — fail before the KDF so the
        // caller pays nothing.
        if self.loopback {
            return Err(WebSyncError::Unsupported);
        }
        // Joining the default topic just aliases the default handle — no
        // engine command, no second store.
        if user_topic == self.default_user_topic {
            return Ok(self.default_group());
        }
        // Idempotent: return the live handle for an already-joined topic
        // without re-running the multi-second KDF.
        if let Some(existing) = self.group_registry.borrow().get(user_topic).cloned() {
            return Ok(existing);
        }

        // Derive the group key (slow for the passphrase path) and effective
        // topic. This runs off the registry fast-path above.
        let group_key = match material {
            GroupKeyMaterial::Passphrase(p) => GroupKey::from_passphrase(p, user_topic),
            GroupKeyMaterial::Raw(k) => GroupKey::from_raw(*k),
        };
        let effective_topic = group_key.derive_topic(user_topic);

        // Per-group scoped config: inventory-derived base (non-default scope)
        // with no explicit overrides layered on top.
        let config = merge_config(WebSyncConfig::default(), scoped_web_config(false, kind));

        // Open the group's own store when this client is persistent, and
        // load/init its identity exactly like `start()` does for the default
        // group. Ephemeral clients get no store (`None`).
        let (store, site_id, db_version): (Option<Arc<BrowserStore>>, NodeId, u64) =
            match &self.store_name {
                Some(base) => {
                    let db_name = group_store_name(base, &effective_topic);
                    let store = BrowserStore::open(&db_name)
                        .await
                        .map_err(|e| WebSyncError::Store(e.to_string()))?;
                    let site_id = match store
                        .get_site_id()
                        .await
                        .map_err(|e| WebSyncError::Store(e.to_string()))?
                    {
                        Some(id) => id,
                        None => {
                            let id = NodeId(rand_site_id());
                            store
                                .put_site_id(&id)
                                .await
                                .map_err(|e| WebSyncError::Store(e.to_string()))?;
                            id
                        }
                    };
                    let db_version = store
                        .get_db_version()
                        .await
                        .map_err(|e| WebSyncError::Store(e.to_string()))?;
                    (Some(Arc::new(store)), site_id, db_version)
                }
                None => (None, NodeId(rand_site_id()), 0),
            };

        // Channels the engine and the returned handle SHARE — the handle
        // holds these exact senders so its subscribers see the group's
        // traffic.
        let (inbound_tx, _) = broadcast::channel(64);
        let (resolved_tx, _) = broadcast::channel(256);

        // Captured before `group_key` moves into `init` below — this is the
        // only value the join-persistence record needs out of the key.
        let derived_key = group_key.to_bytes();

        let init = WebGroupInit {
            user_topic: user_topic.to_string(),
            topic: effective_topic.clone(),
            kind: kind.map(|k| k.to_string()),
            group_key: Some(group_key),
            config,
            store: store.clone(),
            site_id,
            db_version,
            inbound_tx: inbound_tx.clone(),
            resolved_tx: resolved_tx.clone(),
        };

        let (ack_tx, ack_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::JoinGroup(Box::new(init), ack_tx))
            .map_err(|_| WebSyncError::NotRunning)?;
        ack_rx.await.map_err(|_| WebSyncError::NotRunning)??;

        // Persist the join to the DEFAULT store (not the group's own store)
        // so a reload's rejoin scan (`start()`) can find it before it opens
        // any group store. Best-effort: the join has already succeeded from
        // the engine's perspective by this point, so a store failure here
        // costs only "this group won't auto-rejoin next load" (the app can
        // still `join_group` again with the passphrase), never the join
        // itself. Ephemeral clients (`self.store == None`) persist nothing,
        // which is the correct no-op — there is nothing to reload.
        if let Some(default_store) = &self.store {
            let record = JoinedGroupRecord {
                user_topic: user_topic.to_string(),
                effective_topic: effective_topic.clone(),
                derived_key,
                kind: kind.map(|k| k.to_string()),
            };
            if let Err(e) = default_store.record_joined_group(&record).await {
                tracing::warn!(
                    user_topic = %user_topic,
                    "WebSyncClient: failed to persist joined group (won't auto-rejoin on reload): {e}"
                );
            }
        }

        let handle = WebGroupHandle {
            user_topic: user_topic.to_string(),
            effective_topic,
            kind: kind.map(|k| k.to_string()),
            inbound_tx,
            resolved_tx,
            store,
            cmd_tx: self.cmd_tx.clone(),
            table_cache: Arc::new(std::sync::RwLock::new(HashMap::new())),
        };
        // Register under the USER topic for idempotent re-joins.
        self.group_registry
            .borrow_mut()
            .insert(user_topic.to_string(), handle.clone());
        Ok(handle)
    }

    /// Leave a previously-joined group (multi-group #93). The engine drops
    /// the group from its `groups` map (no more fan-out / catch-up / apply
    /// for its topic) and the client forgets the handle. The group's
    /// IndexedDB data is preserved, so a later [`Self::join_group`] with the
    /// same passphrase restores it.
    ///
    /// Returns [`WebSyncError::DefaultGroup`] if `handle` is the default
    /// group — the default group is torn down only with the client itself.
    pub async fn leave_group(&self, handle: &WebGroupHandle) -> Result<(), WebSyncError> {
        if handle.effective_topic == self.default_topic {
            return Err(WebSyncError::DefaultGroup);
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::LeaveGroup {
                effective_topic: handle.effective_topic.clone(),
                ack: ack_tx,
            })
            .map_err(|_| WebSyncError::NotRunning)?;
        ack_rx.await.map_err(|_| WebSyncError::NotRunning)??;
        // Mirror the join-time persistence: remove the record from the
        // DEFAULT store so a future reload doesn't try to auto-rejoin a
        // group this client explicitly left. Best-effort — the leave has
        // already succeeded engine-side, so a store failure here is a
        // stale-record cleanup gap, not a leave failure.
        if let Some(default_store) = &self.store {
            if let Err(e) = default_store.remove_joined_group(&handle.user_topic).await {
                tracing::warn!(
                    user_topic = %handle.user_topic,
                    "WebSyncClient: failed to remove persisted joined-group record: {e}"
                );
            }
        }
        self.group_registry.borrow_mut().remove(&handle.user_topic);
        Ok(())
    }

    /// Connect via an in-process loopback channel. **Demo/test path only.**
    ///
    /// Two clients constructed with [`LoopbackPair::new`] and crossed
    /// channel ends exchange `SyncRequest::Push` envelopes directly,
    /// bypassing libp2p entirely. All the engine logic that matters —
    /// HMAC, topic check, conflict resolution against the persisted
    /// shadow, broadcast of resolved changes — still runs. What's
    /// skipped is the network: no swarm, no transport, no peer ID.
    ///
    /// This exists so the website can ship a self-contained demo that
    /// shows two independent peers with their own IndexedDB stores
    /// syncing in real time without the user needing to run a relay.
    /// Production apps should use [`Self::connect_persistent`] or
    /// [`Self::connect`].
    pub async fn connect_loopback(
        end: LoopbackEnd,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
    ) -> Result<Self, WebSyncError> {
        Self::connect_loopback_with_config(
            end,
            user_topic,
            passphrase,
            store_name,
            WebSyncConfig::default(),
        )
        .await
    }

    /// [`Self::connect_loopback`] with explicit per-table sync
    /// configuration (delete policies, PK columns). See [`WebSyncConfig`].
    pub async fn connect_loopback_with_config(
        end: LoopbackEnd,
        user_topic: &str,
        passphrase: Option<&str>,
        store_name: &str,
        config: WebSyncConfig,
    ) -> Result<Self, WebSyncError> {
        let store = BrowserStore::open(store_name)
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        // Same identity-restore logic as connect_persistent. The
        // loopback transport doesn't need the libp2p keypair (no peer
        // negotiation), but persisting one keeps `site_id` stable across
        // reloads and means swapping a loopback client for a real
        // network one later wouldn't change identity.
        let _kp = match store
            .get_keypair()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(bytes) => identity::Keypair::from_protobuf_encoding(&bytes)
                .map_err(|e| WebSyncError::Identity(e.to_string()))?,
            None => {
                let kp = identity::Keypair::generate_ed25519();
                let bytes = kp
                    .to_protobuf_encoding()
                    .map_err(|e| WebSyncError::Identity(e.to_string()))?;
                store
                    .put_keypair(&bytes)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                kp
            }
        };

        let site_id = match store
            .get_site_id()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?
        {
            Some(id) => id,
            None => {
                let id = NodeId(rand_site_id());
                store
                    .put_site_id(&id)
                    .await
                    .map_err(|e| WebSyncError::Store(e.to_string()))?;
                id
            }
        };

        let db_version = store
            .get_db_version()
            .await
            .map_err(|e| WebSyncError::Store(e.to_string()))?;

        let group_key = passphrase.map(|p| GroupKey::from_passphrase(p, user_topic));
        let effective_topic = group_key
            .as_ref()
            .map(|gk| gk.derive_topic(user_topic))
            .unwrap_or_else(|| user_topic.to_string());

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (inbound_tx, _) = broadcast::channel(64);
        let (resolved_tx, _) = broadcast::channel(256);
        let (status_tx, status_rx) = watch::channel(WebSyncStatus {
            local_ready: true,
            local_peer_id: format!("loopback-{:02x?}", &site_id.0[..4]),
            relay_peer_id: None,
            relay_connected: false,
            relay_reconnect_attempts: 0,
            connected_peer_ids: Vec::new(),
            direct_peer_ids: Vec::new(),
            joined_topics: vec![user_topic.to_string()],
        });

        tracing::info!(
            "WebSyncClient (loopback): site_id={:02x?}, topic={effective_topic}, store={store_name}",
            &site_id.0[..4]
        );

        // This path opens its own BrowserStore and never calls `start()`
        // (no swarm — loopback demo transport), so it needs its own copy
        // of the startup GC sweep. Clone the config before it moves into
        // `EngineState` below.
        let gc_config = config.clone();

        let store_arc = Arc::new(store);
        // Loopback runs a single group directly (no `groups` map — one peer,
        // one topic). The slimmed `EngineState` only carries the status_tx
        // sender alive for the task's lifetime here.
        let group = WebGroupState {
            user_topic: user_topic.to_string(),
            topic: effective_topic.clone(),
            kind: None,
            group_key,
            config,
            store: Some(store_arc.clone()),
            site_id,
            db_version: Arc::new(Mutex::new(db_version)),
            inbound_tx: inbound_tx.clone(),
            resolved_tx: resolved_tx.clone(),
            rejected_peers: HashMap::new(),
            announced: false,
        };
        let state = EngineState {
            relay_peer_id: None, // loopback transport has no notion of a relay
            relay_addr: None,    // no relay → no auto-reconnect loop
            cached_peer_addrs: Vec::new(),
            status_tx,
            default_topic: effective_topic.clone(),
        };

        wasm_bindgen_futures::spawn_local(run_loopback(end, cmd_rx, group, state));

        // Physically collect aged tombstones off the startup path. Exclusion
        // already hides them from every sync surface; this only reclaims
        // IndexedDB storage, so a failure costs nothing but bytes. See the
        // matching sweep in `start()` for the real (non-loopback) paths.
        {
            let gc_store = store_arc.clone();
            wasm_bindgen_futures::spawn_local(async move {
                let now = crate::web_store::now_secs();
                match crate::web_sync_core::gc_aged_tombstones_core(&gc_config, &*gc_store, now)
                    .await
                {
                    Ok(0) => {}
                    Ok(n) => {
                        tracing::info!("WebSyncClient: tombstone GC reaped {n} aged tombstone(s)")
                    }
                    Err(e) => {
                        tracing::warn!("WebSyncClient: tombstone GC failed (non-fatal): {e}")
                    }
                }
            });
        }

        Ok(Self {
            cmd_tx,
            default_topic: effective_topic,
            default_user_topic: user_topic.to_string(),
            store_name: Some(store_name.to_string()),
            loopback: true,
            group_registry: std::rc::Rc::new(std::cell::RefCell::new(HashMap::new())),
            inbound_tx,
            resolved_tx,
            store: Some(store_arc),
            status_rx,
            table_cache: Arc::new(std::sync::RwLock::new(HashMap::new())),
        })
    }

    /// Live-updating debug status: connected peer ids, relay
    /// connection flag. Subscribers see the most recent snapshot
    /// immediately and a fresh snapshot on every connection
    /// lifecycle event. UIs typically use a Dioxus
    /// `Signal<WebSyncStatus>` driven by this receiver.
    pub fn subscribe_status(&self) -> watch::Receiver<WebSyncStatus> {
        self.status_rx.clone()
    }
}

/// Which flavour of key material a join was given — a passphrase to stretch
/// with Argon2id, or an already-derived 32-byte key to wrap verbatim.
/// Internal glue so `join_group` / `join_group_with_key` share one body.
enum GroupKeyMaterial<'a> {
    Passphrase(&'a str),
    Raw(&'a [u8; 32]),
}

/// Fully-prepared blueprint for a new group, built entirely client-side and
/// handed to the engine via [`Command::JoinGroup`]. Everything expensive or
/// async (KDF, IndexedDB open, identity load) is already done, so the engine
/// only inserts a [`WebGroupState`] built from these fields — it never awaits
/// a store open inside the swarm loop.
pub struct WebGroupInit {
    user_topic: String,
    /// Effective (derived) wire topic == key in the engine's `groups` map.
    topic: String,
    kind: Option<String>,
    group_key: Option<GroupKey>,
    config: WebSyncConfig,
    store: Option<Arc<BrowserStore>>,
    site_id: NodeId,
    db_version: u64,
    inbound_tx: broadcast::Sender<SyncChangeset>,
    resolved_tx: broadcast::Sender<ColumnChange>,
}

/// Load every persisted joined-group record from the DEFAULT store and
/// rebuild a [`WebGroupInit`] for each, so a reload can auto-rejoin without
/// the user re-entering a passphrase or the app re-running the KDF.
///
/// Per-record failures (this group's store failing to open, a corrupted
/// record) are logged with `tracing::warn!` and that record is skipped —
/// never fatal to client startup or to any other group's rejoin. Called only
/// from the two persistent constructors, before `start()`; ephemeral clients
/// have no default store and never reach this function.
async fn load_rejoin_inits(default_store: &BrowserStore, store_name: &str) -> Vec<WebGroupInit> {
    let records = match default_store.load_joined_groups().await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(
                "WebSyncClient: failed to load joined-group records (auto-rejoin skipped): {e}"
            );
            return Vec::new();
        }
    };
    let mut inits = Vec::with_capacity(records.len());
    for rec in records {
        let user_topic = rec.user_topic.clone();
        match build_rejoin_init(rec, store_name).await {
            Ok(init) => inits.push(init),
            Err(e) => tracing::warn!(
                user_topic = %user_topic,
                "WebSyncClient: auto-rejoin failed for group (skipped): {e}"
            ),
        }
    }
    inits
}

/// Rebuild one group's [`WebGroupInit`] from its persisted record.
///
/// Mirrors `join_group_with_key`'s non-default-group setup exactly —
/// `GroupKey::from_raw` (never re-derives via Argon2id), the same scoped
/// config, and the same group-store-open + site_id/db_version-load sequence
/// — so a rejoined group is indistinguishable engine-side from one joined
/// fresh this session.
async fn build_rejoin_init(
    rec: JoinedGroupRecord,
    store_name: &str,
) -> Result<WebGroupInit, WebSyncError> {
    let group_key = GroupKey::from_raw(rec.derived_key);
    let effective_topic = group_key.derive_topic(&rec.user_topic);
    // Defense in depth: a hand-edited or corrupted record whose stored
    // `effective_topic` no longer agrees with what the key derives would
    // otherwise rejoin the group under the wrong wire topic. Refuse rather
    // than silently sync under a mismatched topic.
    if effective_topic != rec.effective_topic {
        return Err(WebSyncError::Store(format!(
            "joined-group record topic mismatch for user_topic={}",
            rec.user_topic
        )));
    }
    let config = merge_config(
        WebSyncConfig::default(),
        scoped_web_config(false, rec.kind.as_deref()),
    );
    let db_name = group_store_name(store_name, &effective_topic);
    let group_store = BrowserStore::open(&db_name)
        .await
        .map_err(|e| WebSyncError::Store(e.to_string()))?;
    let site_id = match group_store
        .get_site_id()
        .await
        .map_err(|e| WebSyncError::Store(e.to_string()))?
    {
        Some(id) => id,
        None => {
            let id = NodeId(rand_site_id());
            group_store
                .put_site_id(&id)
                .await
                .map_err(|e| WebSyncError::Store(e.to_string()))?;
            id
        }
    };
    let db_version = group_store
        .get_db_version()
        .await
        .map_err(|e| WebSyncError::Store(e.to_string()))?;
    let (inbound_tx, _) = broadcast::channel(64);
    let (resolved_tx, _) = broadcast::channel(256);
    Ok(WebGroupInit {
        user_topic: rec.user_topic,
        topic: effective_topic,
        kind: rec.kind,
        group_key: Some(group_key),
        config,
        store: Some(Arc::new(group_store)),
        site_id,
        db_version,
        inbound_tx,
        resolved_tx,
    })
}

/// Handle to one sync group on a [`WebSyncClient`] (multi-group #93).
///
/// Cheap to clone — a bundle of channel senders, `Arc`s, and topic strings.
/// Obtained from [`WebSyncClient::join_group`] / [`WebSyncClient::default_group`].
/// Writes through a handle are routed to that group's effective topic; the
/// client's own top-level `submit_local_write` / `subscribe` / `store` etc.
/// are thin delegations to the default group's handle, so a single-group app
/// never has to touch this type.
#[derive(Clone)]
pub struct WebGroupHandle {
    user_topic: String,
    effective_topic: String,
    kind: Option<String>,
    inbound_tx: broadcast::Sender<SyncChangeset>,
    resolved_tx: broadcast::Sender<ColumnChange>,
    store: Option<Arc<BrowserStore>>,
    /// The owning client's command channel. Handle writes stamp this group's
    /// effective topic so the engine routes them to the right group.
    cmd_tx: mpsc::UnboundedSender<Command>,
    /// Per-group [`TypeId`] cache. The default group's handle aliases the
    /// client's cache (so client-level accessors and `default_group()` see
    /// the same entries); joined groups get their own.
    table_cache: Arc<std::sync::RwLock<HashMap<TypeId, Box<dyn Any>>>>,
}

impl WebGroupHandle {
    /// The user-facing topic string passed to `join_group` (pre KDF).
    pub fn user_topic(&self) -> &str {
        &self.user_topic
    }

    /// The effective (derived) wire topic this group syncs under.
    pub fn effective_topic(&self) -> &str {
        &self.effective_topic
    }

    /// The scope marker this group was joined with (`None` for the default
    /// / private scope).
    pub fn kind(&self) -> Option<&str> {
        self.kind.as_deref()
    }

    /// High-level local write into this group. Same semantics as
    /// [`WebSyncClient::submit_local_write`], scoped to this group's topic.
    pub async fn submit_local_write(
        &self,
        table: &str,
        pk: &str,
        columns: Vec<(String, serde_json::Value)>,
    ) -> Result<u64, WebSyncError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::SubmitLocal {
                table: table.to_string(),
                pk: pk.to_string(),
                columns,
                topic: self.effective_topic.clone(),
                ack: tx,
            })
            .map_err(|_| WebSyncError::NotRunning)?;
        rx.await.map_err(|_| WebSyncError::NotRunning)?
    }

    /// Local row deletion into this group. Same semantics as
    /// [`WebSyncClient::submit_local_delete`], scoped to this group's topic.
    pub async fn submit_local_delete(&self, table: &str, pk: &str) -> Result<u64, WebSyncError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::SubmitLocalDelete {
                table: table.to_string(),
                pk: pk.to_string(),
                topic: self.effective_topic.clone(),
                ack: tx,
            })
            .map_err(|_| WebSyncError::NotRunning)?;
        rx.await.map_err(|_| WebSyncError::NotRunning)?
    }

    /// Type-safe wrapper around [`Self::submit_local_write`] for a
    /// [`BrowserEntity`], scoped to this group.
    pub async fn submit<E: BrowserEntity>(
        &self,
        table: &str,
        entity: &E,
    ) -> Result<u64, WebSyncError> {
        let pk = entity.pk();
        let columns = entity.to_columns();
        self.submit_local_write(table, &pk, columns).await
    }

    /// Broadcast a caller-built changeset to this group's peers. Fire-and-
    /// forget: if the engine task is gone the changeset is silently dropped
    /// (mirrors the client's low-level publish semantics).
    pub fn publish(&self, changeset: SyncChangeset) {
        let _ = self.cmd_tx.send(Command::Publish {
            changeset,
            topic: self.effective_topic.clone(),
        });
    }

    /// Subscribe to **raw** incoming changesets for this group (before
    /// conflict resolution).
    pub fn subscribe(&self) -> broadcast::Receiver<SyncChangeset> {
        self.inbound_tx.subscribe()
    }

    /// Subscribe to per-column changes this group has committed to its
    /// shadow store (local echoes + remote winners).
    pub fn subscribe_resolved(&self) -> broadcast::Receiver<ColumnChange> {
        self.resolved_tx.subscribe()
    }

    /// This group's [`BrowserStore`], or `None` for an ephemeral client.
    pub fn store(&self) -> Option<Arc<BrowserStore>> {
        self.store.clone()
    }

    /// Read a value from this group's per-handle [`TypeId`] cache.
    ///
    /// **A hit is a first-paint hint, not an answer.** The cache is written
    /// only by a live hook subscriber, so it goes stale — permanently — for
    /// any write that lands while nothing is subscribed for that table (an
    /// editor route that navigates away on save). Callers must always follow
    /// a hit with the real store read and publish that result; serving the
    /// hit alone reads as a lost write.
    pub fn get_table_cache<T: Clone + 'static>(&self) -> Option<T> {
        self.table_cache
            .read()
            .unwrap()
            .get(&TypeId::of::<T>())
            .and_then(|b| b.downcast_ref::<T>())
            .cloned()
    }

    /// Store a value in this group's per-handle [`TypeId`] cache.
    pub fn set_table_cache<T: 'static>(&self, data: T) {
        self.table_cache
            .write()
            .unwrap()
            .insert(TypeId::of::<T>(), Box::new(data));
    }
}

/// One end of an in-process loopback transport. See
/// [`LoopbackPair::new`] / [`WebSyncClient::connect_loopback`].
pub struct LoopbackEnd {
    out_tx: mpsc::UnboundedSender<SyncRequest>,
    in_rx: mpsc::UnboundedReceiver<SyncRequest>,
    link: LoopbackLink,
}

impl LoopbackEnd {
    /// Cloneable handle for toggling this side's online state from
    /// outside the engine task.
    pub fn link(&self) -> LoopbackLink {
        self.link.clone()
    }
}

/// External handle for an [`LoopbackEnd`]'s online state.
///
/// Cheap to clone — internally an `Arc<AtomicBool>` and an
/// `Arc<Notify>`. Calling [`Self::set_online`] toggles message delivery
/// for that side: while offline, the engine task buffers both
/// outgoing and incoming `SyncRequest`s. Going back online drains
/// both buffers in order, which is what makes "edit while disconnected,
/// reconnect, see it sync" work for free in the demo.
#[derive(Clone)]
pub struct LoopbackLink {
    online: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl LoopbackLink {
    fn new() -> Self {
        Self {
            online: Arc::new(AtomicBool::new(true)),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Whether this side is currently delivering messages.
    pub fn is_online(&self) -> bool {
        self.online.load(Ordering::Relaxed)
    }

    /// Toggle online state. Wakes the engine task so any backlog drains
    /// (when going online) or so subsequent traffic starts buffering
    /// (when going offline).
    pub fn set_online(&self, online: bool) {
        self.online.store(online, Ordering::Relaxed);
        self.notify.notify_one();
    }
}

/// A pair of [`LoopbackEnd`]s wired together. Pass `pair.a` to one
/// client and `pair.b` to the other, and they will sync via in-process
/// channels. Grab `pair.a.link()` / `pair.b.link()` *before* moving
/// each end into [`WebSyncClient::connect_loopback`] if you want to
/// toggle either side offline later.
pub struct LoopbackPair {
    pub a: LoopbackEnd,
    pub b: LoopbackEnd,
}

impl Default for LoopbackPair {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopbackPair {
    /// Create a fresh pair of crossed channels. Each end starts in the
    /// online state.
    pub fn new() -> Self {
        let (a_to_b, b_in) = mpsc::unbounded_channel::<SyncRequest>();
        let (b_to_a, a_in) = mpsc::unbounded_channel::<SyncRequest>();
        Self {
            a: LoopbackEnd {
                out_tx: a_to_b,
                in_rx: a_in,
                link: LoopbackLink::new(),
            },
            b: LoopbackEnd {
                out_tx: b_to_a,
                in_rx: b_in,
                link: LoopbackLink::new(),
            },
        }
    }
}

/// Per-group engine state. Each sync group (identified by its effective
/// topic) owns its identity, CRDT store, subscriber channels, and
/// HMAC-rejection backoff map. In the current single-group build exactly
/// one of these exists — the default group — but the engine dispatches
/// inbound traffic by topic through a `HashMap<String, WebGroupState>`
/// so multiple groups can share one swarm later without touching the
/// message paths.
struct WebGroupState {
    /// The user-facing topic string passed to the constructor (before key
    /// derivation). Surfaced in `WebSyncStatus.joined_topics`.
    user_topic: String,
    /// Effective (derived) topic — `BLAKE3(user_topic + group_key)` when a
    /// passphrase is set, else the raw `user_topic`. This is the wire
    /// topic and the key this group is stored under in the `groups` map.
    topic: String,
    /// Group scope marker (issue #62 scope filtering); `None` for the
    /// default group. Logged at join and carried for future scope reads.
    kind: Option<String>,
    group_key: Option<GroupKey>,
    /// Per-table delete policies + PK column names. Defaults are correct
    /// for tables that only ever insert/update; tables with deletes (or
    /// reconcile digests against native peers) must be configured via the
    /// `*_with_config` constructors to match the native registry.
    config: WebSyncConfig,
    store: Option<Arc<BrowserStore>>,
    site_id: NodeId,
    db_version: Arc<Mutex<u64>>,
    inbound_tx: broadcast::Sender<SyncChangeset>,
    resolved_tx: broadcast::Sender<ColumnChange>,
    /// Peers rejected for a bad/missing HMAC on THIS group's topic,
    /// skipped while their backoff window is open (Rule 2.8). Scope is
    /// per-(group, peer): a rejection in one group never touches another,
    /// and an unknown topic is silently ignored long before this map is
    /// consulted (never reject an unknown topic).
    rejected_peers: HashMap<LibPeerId, crate::rejection::RejectionState<f64>>,
    /// Whether this group has sent its `AnnouncePresence` on the current
    /// relay connection. Reset to `false` on relay `ConnectionClosed`, so
    /// a reconnect re-announces every group.
    announced: bool,
}

struct EngineState {
    /// Pre-loaded cache of recently-working peer multiaddrs from
    /// IndexedDB. `run_swarm` dials these as soon as the relay is
    /// reachable (circuit-relay addrs need the relay first), in
    /// parallel with the AnnouncePresence → PeerList round-trip — so
    /// reload-day-2 sees data sync ~1–10s sooner on cellular than
    /// reload-day-1. Empty for clients that bypass relay-mediated
    /// discovery (`connect`, `connect_persistent`, `connect_loopback`).
    cached_peer_addrs: Vec<crate::web_store::CachedPeerAddr>,
    /// PeerId of the relay we dialed via `connect_via_relay`. Used to:
    /// (1) trigger an `AnnouncePresence` when this specific peer
    /// connects, (2) skip the relay when fan-outing snapshot Push
    /// messages — it's not a sync peer, and (3) validate inbound
    /// `PushRequest::PeerJoined` (only the relay is allowed to announce
    /// peer joins, otherwise any peer could trick us into dialing
    /// arbitrary addresses). `None` for `connect`/`connect_persistent`/
    /// `connect_loopback` clients that aren't using relay-mediated
    /// discovery.
    relay_peer_id: Option<LibPeerId>,
    /// The relay multiaddr we originally dialed (`connect_via_relay`).
    /// Redial target for the auto-reconnect backoff loop; `None` for
    /// non-relay clients (no reconnect machinery runs).
    relay_addr: Option<Multiaddr>,
    /// Watch channel sender for live debug status. Engine pushes a
    /// fresh `WebSyncStatus` after every connection lifecycle event and
    /// whenever the auto-reconnect loop schedules a relay redial; UIs
    /// read it via [`WebSyncClient::subscribe_status`].
    status_tx: watch::Sender<WebSyncStatus>,
    /// Effective topic of the default group — the `groups` map key used to
    /// route topic-less legacy paths (peer-address bookkeeping uses the
    /// default group's store) and to keep the default group first in
    /// `joined_topics` / refuse `leave_group` on it.
    default_topic: String,
}

/// Resolve the group that owns `topic` (the effective/derived topic
/// carried on the wire). `None` means we hold no such group — the caller
/// MUST silently ignore the message (Rule 2.8: never reject an unknown
/// topic; it may belong to a group another peer holds, and it never
/// touches `rejected_peers`).
fn group_for_topic<'a>(
    groups: &'a mut HashMap<String, WebGroupState>,
    topic: &str,
) -> Option<&'a mut WebGroupState> {
    groups.get_mut(topic)
}

/// Recompute the watch-channel snapshot from the current connected
/// set + relay-known state. Cheap (a clone of a small Vec); called on
/// every `ConnectionEstablished`/`ConnectionClosed` so UIs see peer
/// list changes within one event loop tick.
///
/// `relay_connected` is tracked separately because the relay peer-id
/// is *not* inserted into `connected` (the relay isn't a sync peer
/// and shouldn't see snapshot fan-out) — so we can't derive its
/// connection state from the set.
fn push_status(
    state: &EngineState,
    connected: &HashSet<LibPeerId>,
    conn_paths: &ConnPaths,
    relay_connected: bool,
) {
    let connected_peer_ids = connected.iter().map(|p| p.to_string()).collect();
    let direct_peer_ids = connected
        .iter()
        .filter(|p| has_direct(conn_paths, p))
        .map(|p| p.to_string())
        .collect();
    // Snapshot the immutable fields (local + relay peer ids) into owned
    // values *before* calling `send_replace`. Inlining `borrow()` into
    // the `send_replace` argument list keeps the read-guard alive across
    // the write attempt, which races against the watch's internal lock.
    // Snapshot all immutable / carry-forward fields before send_replace
    // — holding the read guard across the write attempt races with the
    // watch's internal lock (see send_replace docs).
    let (local_peer_id, relay_peer_id, local_ready, relay_reconnect_attempts, joined_topics) = {
        let snap = state.status_tx.borrow();
        (
            snap.local_peer_id.clone(),
            snap.relay_peer_id.clone(),
            snap.local_ready,
            snap.relay_reconnect_attempts,
            snap.joined_topics.clone(),
        )
    };
    // `send_replace` doesn't error on no-subscribers (unlike
    // `broadcast::send`'s SendError) and it overwrites the latest
    // value, which is exactly what watch consumers want.
    state.status_tx.send_replace(WebSyncStatus {
        // Carried forward from the previous snapshot. Once true at
        // construction it stays true for the lifetime of the client.
        local_ready,
        local_peer_id,
        relay_peer_id,
        relay_connected,
        // Carried forward — only `bump_reconnect_attempts` advances it.
        relay_reconnect_attempts,
        connected_peer_ids,
        direct_peer_ids,
        // Carried forward — only join/leave (`update_joined_topics`) moves it.
        joined_topics,
    });
}

/// Increment the page-lifetime relay-redial counter on the status
/// snapshot, carrying every other field forward. Called each time the
/// reconnect loop schedules a redial (see `schedule_relay_reconnect`).
/// Kept separate from `push_status` because a redial schedule doesn't
/// change the connected-peer set — only this one counter moves.
fn bump_reconnect_attempts(state: &EngineState) {
    let mut next = state.status_tx.borrow().clone();
    next.relay_reconnect_attempts = next.relay_reconnect_attempts.saturating_add(1);
    state.status_tx.send_replace(next);
}

/// Recompute `WebSyncStatus.joined_topics` from the live `groups` map,
/// default group first, and publish it (every other status field carried
/// forward). Called on join/leave — the only two events that change group
/// membership. Kept separate from `push_status` because a connection event
/// never changes the joined set, and `push_status` has no `groups` handle.
fn update_joined_topics(state: &EngineState, groups: &HashMap<String, WebGroupState>) {
    let mut topics: Vec<String> = Vec::with_capacity(groups.len());
    // Default first (deterministic ordering the UI can rely on).
    if let Some(def) = groups.get(&state.default_topic) {
        topics.push(def.user_topic.clone());
    }
    for (topic, group) in groups.iter() {
        if topic != &state.default_topic {
            topics.push(group.user_topic.clone());
        }
    }
    let mut next = state.status_tx.borrow().clone();
    next.joined_topics = topics;
    state.status_tx.send_replace(next);
}

/// Spawn the one-shot startup tombstone GC sweep for a group's store,
/// mirroring the block in `start()`. Aged tombstones are already excluded
/// from every sync surface; this only reclaims IndexedDB bytes, so any
/// failure is logged and swallowed. No-op for stores-less (ephemeral)
/// groups.
fn spawn_group_gc_sweep(store: Option<Arc<BrowserStore>>, config: WebSyncConfig) {
    if let Some(gc_store) = store {
        wasm_bindgen_futures::spawn_local(async move {
            let now = crate::web_store::now_secs();
            match crate::web_sync_core::gc_aged_tombstones_core(&config, &*gc_store, now).await {
                Ok(0) => {}
                Ok(n) => {
                    tracing::info!("WebSyncClient: tombstone GC reaped {n} aged tombstone(s)")
                }
                Err(e) => tracing::warn!("WebSyncClient: tombstone GC failed (non-fatal): {e}"),
            }
        });
    }
}

/// Arm the reconnect timer with exponential backoff + jitter: 1s, 2s,
/// 4s, … capped at 30s, ±25% jitter. Increments both the local backoff
/// exponent (`attempts`) and the status counter so a healthy link shows
/// a stable value. `Math::random` is fine here — jitter only needs to
/// de-correlate reconnect storms across tabs, not cryptographic strength.
fn schedule_relay_reconnect(
    state: &EngineState,
    timer: &mut Option<std::pin::Pin<Box<gloo_timers::future::TimeoutFuture>>>,
    attempts: &mut u32,
) {
    *attempts = attempts.saturating_add(1);
    bump_reconnect_attempts(state);
    // 1000 * 2^(attempts-1), exponent capped at 5 (2^5 = 32) and the
    // whole delay capped at 30s.
    let base_ms = 1_000u64
        .saturating_mul(1u64 << attempts.saturating_sub(1).min(5))
        .min(30_000);
    let jitter = 0.75 + 0.5 * js_sys::Math::random(); // 0.75..1.25
    let delay_ms = (base_ms as f64 * jitter) as u32;
    tracing::info!("WebSyncClient: relay reconnect scheduled in {delay_ms}ms (attempt {attempts})");
    *timer = Some(Box::pin(gloo_timers::future::TimeoutFuture::new(delay_ms)));
}

/// `force_resync`'s relay nudge: arm the reconnect timer for the very next
/// loop tick (0ms) instead of going through [`schedule_relay_reconnect`]'s
/// exponential backoff. Deliberately does NOT touch `attempts` or the
/// status counter — this is a manual one-off nudge, not a backoff step, so
/// it must not perturb the backoff sequence a real disconnect is already
/// running. Still funnels through the same `relay_dial_pending` guard at
/// fire time (the `reconnect_timer` arm in `run_swarm`'s event loop), so a
/// dial already in flight is unaffected — this only ever makes the next
/// check happen sooner, never bypasses it.
fn arm_immediate_relay_reconnect(
    timer: &mut Option<std::pin::Pin<Box<gloo_timers::future::TimeoutFuture>>>,
) {
    tracing::info!("WebSyncClient: force_resync nudging relay reconnect");
    *timer = Some(Box::pin(gloo_timers::future::TimeoutFuture::new(0)));
}

/// Loopback variant of [`run_swarm`]. No libp2p — `SyncRequest`s flow
/// through the `LoopbackEnd` channels directly. Used by the website
/// demo to show two independent engines syncing inside a single page.
///
/// Honors the [`LoopbackLink`] online flag. While offline:
/// - outgoing requests (from local writes) buffer in `pending_out`
/// - incoming requests (the peer can still write to the channel; we just
///   don't deliver them) buffer in `pending_in`
///
/// On the online → offline transition there's nothing to do beyond
/// flipping the flag. On offline → online, both buffers drain in FIFO
/// order: outgoing first (so the peer sees the local edits), then
/// incoming (so we see the peer's edits). The order doesn't actually
/// matter for convergence — CRDT resolution is order-independent — but
/// "show my own writes hitting the peer first" is the more intuitive
/// demo behavior.
/// Stable key under which each loopback engine records "what's the
/// highest db_version I've seen from my counterpart." Loopback always
/// has exactly one peer per pair, so we don't bother keying by site_id
/// (which would require knowing the peer's site_id ahead of time).
const LOOPBACK_PEER_KEY: &str = "loopback-peer";

async fn run_loopback(
    mut end: LoopbackEnd,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    group: WebGroupState,
    // Slimmed engine state — loopback has no swarm, no relay, no peer
    // discovery, so nothing here is read. Held only to keep the status
    // watch sender alive for the task's lifetime.
    _state: EngineState,
) {
    let mut pending_out: VecDeque<SyncRequest> = VecDeque::new();
    let link = end.link.clone();
    // Force a catch-up on the very first iteration: even though the link
    // starts in the "online" state, our peer_versions store may have
    // entries from a previous session — or the peer may have made local
    // edits before we ran. Treating the first iteration as an offline →
    // online transition pulls in anything we missed.
    let mut was_online = false;
    let mut sync_interval = IntervalStream::new(30_000);

    loop {
        let now_online = link.is_online();
        if now_online && !was_online {
            // offline → online transition (or initial connect). Drain any
            // local edits we made while disconnected, then ask the peer
            // for everything they have past our last seen db_version.
            // This is the version-vector catch-up — same protocol shape
            // as the native engine, just routed via the loopback channel
            // here. On a real network the same VersionVector request goes
            // out via libp2p request-response.
            while let Some(req) = pending_out.pop_front() {
                if end.out_tx.send(req).is_err() {
                    tracing::info!("WebSyncClient (loopback): peer dropped while draining outbox");
                    return;
                }
            }
            send_version_vector(&group, &end.out_tx, None).await;
        }
        was_online = now_online;

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(Command::Publish { changeset, .. }) => {
                        let req = build_push_request(&group.topic, group.group_key.as_ref(), changeset);
                        if link.is_online() {
                            let _ = end.out_tx.send(req);
                        } else {
                            pending_out.push_back(req);
                        }
                    }
                    Some(Command::SubmitLocal { table, pk, columns, ack, .. }) => {
                        let result = handle_submit_local_loopback(
                            &group,
                            &mut end,
                            &link,
                            &mut pending_out,
                            table,
                            pk,
                            columns,
                        )
                        .await;
                        let _ = ack.send(result);
                    }
                    Some(Command::SubmitLocalDelete { table, pk, ack, .. }) => {
                        let result = match submit_local_delete_inner(&group, &table, &pk).await {
                            Ok(changeset) => {
                                let dv = changeset.db_version;
                                let req = build_push_request(
                                    &group.topic,
                                    group.group_key.as_ref(),
                                    changeset,
                                );
                                if link.is_online() {
                                    let _ = end.out_tx.send(req);
                                } else {
                                    pending_out.push_back(req);
                                }
                                Ok(dv)
                            }
                            Err(e) => Err(e),
                        };
                        let _ = ack.send(result);
                    }
                    Some(Command::JoinGroup(_, ack)) => {
                        // Loopback hosts only the default group. The client
                        // rejects join_group before sending, so this is a
                        // defensive fail-closed for the shared command enum.
                        let _ = ack.send(Err(WebSyncError::Unsupported));
                    }
                    Some(Command::LeaveGroup { ack, .. }) => {
                        let _ = ack.send(Err(WebSyncError::Unsupported));
                    }
                    Some(Command::DialPeer(addr)) => {
                        // No swarm on the loopback path — nothing to dial.
                        tracing::debug!("WebSyncClient (loopback): ignoring dial_peer({addr})");
                    }
                    Some(Command::ForceResync) => {
                        // Loopback has no swarm/relay/peer-discovery, and the
                        // single-pair link already re-syncs via the same
                        // `send_version_vector` path on every online
                        // transition and every 30s tick — so a manual
                        // "resync now" just fires that same request early,
                        // same as the swarm path's per-peer VV send. If the
                        // link is offline there's no one to ask; the request
                        // is dropped (documented no-op) and the normal
                        // online-transition catch-up covers it once the demo
                        // link is toggled back on.
                        if link.is_online() {
                            send_version_vector(&group, &end.out_tx, Some(0)).await;
                        } else {
                            tracing::debug!(
                                "WebSyncClient (loopback): force_resync requested while offline, no-op until reconnect"
                            );
                        }
                    }
                    None => {
                        tracing::info!("WebSyncClient (loopback): command channel closed");
                        return;
                    }
                }
            }
            incoming = end.in_rx.recv() => {
                match incoming {
                    Some(req) => {
                        if link.is_online() {
                            handle_loopback_request(req, &group, &end.out_tx).await;
                        } else {
                            // Honest to a real network: messages destined
                            // for an offline peer are dropped on the floor.
                            // The version-vector catch-up on reconnect
                            // (above) is what recovers them.
                            tracing::debug!("loopback: dropping incoming while offline");
                        }
                    }
                    None => {
                        tracing::info!("WebSyncClient (loopback): peer channel closed");
                        return;
                    }
                }
            }
            _ = sync_interval.next() => {
                if link.is_online() {
                    send_version_vector(&group, &end.out_tx, None).await;
                }
            }
            _ = link.notify.notified() => {
                // Online flag may have flipped — top of loop handles
                // the catch-up trigger when we come back online. Spurious
                // notifies cost an extra select tick; harmless.
            }
        }
    }
}

/// Send a `VersionVector` request over the loopback transport, using the
/// last `db_version` we recorded from our peer. The peer responds via
/// [`handle_loopback_request`] with a `Push` containing every shadow
/// change strictly newer than that.
///
/// `since_override`: when `Some(v)`, use `v` as `your_last_db_version`
/// instead of reading the persisted peer cursor — used by `force_resync`
/// to request `Some(0)` ("give me everything", Rule 2.5) without touching
/// the persisted cursor itself (it only re-advances from the response).
async fn send_version_vector(
    group: &WebGroupState,
    out_tx: &mpsc::UnboundedSender<SyncRequest>,
    since_override: Option<u64>,
) {
    let store = match &group.store {
        Some(s) => s,
        None => return, // ephemeral clients don't track peer versions
    };
    let last_seen = match since_override {
        Some(v) => v,
        None => match store.get_peer_version(LOOPBACK_PEER_KEY).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("loopback: peer_version read failed: {e}");
                0
            }
        },
    };
    let my_db_version = *group.db_version.lock().await;
    let mut req = SyncRequest::VersionVector {
        my_db_version,
        your_last_db_version: last_seen,
        site_id: group.site_id,
        topic: group.topic.clone(),
        hmac: None,
    };
    if let Some(gk) = &group.group_key {
        if let Ok(bytes) = serde_json::to_vec(&req) {
            let tag = gk.mac(&bytes);
            if let SyncRequest::VersionVector { ref mut hmac, .. } = req {
                *hmac = Some(tag);
            }
        }
    }
    tracing::debug!(
        "loopback: requesting catch-up since db_version={last_seen} (we are at {my_db_version})"
    );
    let _ = out_tx.send(req);
}

/// Send a `VersionVector` request over the swarm transport to a freshly
/// connected peer, asking for every shadow change strictly newer than the
/// last `db_version` we recorded from this peer. Mirrors
/// [`send_version_vector`] (the loopback variant) but routes via the
/// `snapshot` request-response behavior.
///
/// **Why this exists:** without this trigger, a fresh `WebSyncClient`
/// joining a relay-mediated mesh receives only *future* writes — any
/// historical state on the peer never lands in IndexedDB, because the
/// real-time `Push` request-response path only forwards new writes, not
/// history. The `peer_versions` store persists the per-peer cursor;
/// `get_peer_version` seeds `your_last_db_version` so reconnects request
/// only the delta (0 = first contact = full sync).
///
/// HMAC: when a passphrase is configured, the `VersionVector` request
/// MUST carry an HMAC tag (HMAC verification is mandatory on ALL message
/// paths, the catch-up path included). Peers drop unauthenticated
/// `VersionVector` requests silently.
///
/// `db_version=0` semantics (Rule 2.5): if the new peer hasn't been
/// seen before, `get_peer_version` returns 0 and the peer replies with
/// the full history. This is the new-peer onboarding signal — do not
/// change it.
///
/// `since_override`: when `Some(v)`, use `v` as `your_last_db_version`
/// instead of reading the persisted per-peer cursor — used by
/// `force_resync` to send `Some(0)` (full catch-up) on demand without
/// clearing the persisted cursor itself (the response re-advances it).
async fn send_version_vector_swarm(
    peer: LibPeerId,
    group: &WebGroupState,
    swarm: &mut Swarm<WebBehaviour>,
    since_override: Option<u64>,
) {
    let store = match &group.store {
        Some(s) => s,
        None => return, // ephemeral clients don't track peer versions
    };
    let peer_key = peer.to_string();
    let last_seen = match since_override {
        Some(v) => v,
        None => match store.get_peer_version(&peer_key).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("swarm: peer_version read for {peer_key} failed: {e}");
                0
            }
        },
    };
    let my_db_version = *group.db_version.lock().await;
    let mut req = SyncRequest::VersionVector {
        my_db_version,
        your_last_db_version: last_seen,
        site_id: group.site_id,
        topic: group.topic.clone(),
        hmac: None,
    };
    if let Some(gk) = &group.group_key {
        if let Ok(bytes) = serde_json::to_vec(&req) {
            let tag = gk.mac(&bytes);
            if let SyncRequest::VersionVector { ref mut hmac, .. } = req {
                *hmac = Some(tag);
            }
        }
    }
    tracing::debug!(
        "swarm: requesting catch-up from {peer} since db_version={last_seen} (we are at {my_db_version})"
    );
    let _ = swarm.behaviour_mut().snapshot.send_request(&peer, req);
}

async fn handle_submit_local_loopback(
    group: &WebGroupState,
    end: &mut LoopbackEnd,
    link: &LoopbackLink,
    pending_out: &mut VecDeque<SyncRequest>,
    table: String,
    pk: String,
    columns: Vec<(String, serde_json::Value)>,
) -> Result<u64, WebSyncError> {
    // Mirrors handle_submit_local — same shared core, the only difference
    // is the out-of-engine transport: a channel send instead of
    // swarm.send_request.
    let changeset = submit_local_inner(group, &table, &pk, columns).await?;
    let new_db_version = changeset.db_version;

    let req = build_push_request(&group.topic, group.group_key.as_ref(), changeset);
    if link.is_online() {
        let _ = end.out_tx.send(req);
    } else {
        // Offline: shadow + db_version are already durably persisted to
        // IndexedDB above, so the local write is "real". Buffer the
        // outbound changeset in pending_out — the run loop drains it
        // when the link transitions back to online.
        pending_out.push_back(req);
    }
    Ok(new_db_version)
}

/// Loopback equivalent of [`handle_snapshot_event`] for incoming
/// `SyncRequest`s.
///
/// In loopback there's no separate response channel — the libp2p
/// `request_response` round-trip is collapsed onto the same one-way
/// channel by sending catch-up data back as an unsolicited
/// [`SyncRequest::Push`]. The receiving side can't tell whether a Push
/// is real-time fan-out or catch-up reply, but it doesn't need to: the
/// merge logic is identical either way, courtesy of CRDT.
async fn handle_loopback_request(
    req: SyncRequest,
    group: &WebGroupState,
    out_tx: &mpsc::UnboundedSender<SyncRequest>,
) {
    match req {
        SyncRequest::Push {
            changeset,
            topic,
            hmac,
        } => {
            if topic != group.topic {
                tracing::debug!("loopback: dropping Push — topic mismatch");
                return;
            }
            if let Some(gk) = &group.group_key {
                let verify = SyncRequest::Push {
                    changeset: changeset.clone(),
                    topic: topic.clone(),
                    hmac: None,
                };
                let bytes = match serde_json::to_vec(&verify) {
                    Ok(b) => b,
                    Err(_) => return,
                };
                let tag = match hmac {
                    Some(t) => t,
                    None => {
                        tracing::debug!("loopback: dropping Push — missing HMAC");
                        return;
                    }
                };
                if !gk.verify(&bytes, &tag) {
                    tracing::debug!("loopback: dropping Push — bad HMAC");
                    return;
                }
            }
            // The Lamport max-bump happens inside the apply (committed
            // atomically with the data) — no separate persist here.
            let _ = group.inbound_tx.send(changeset.clone());
            apply_remote_changeset_loopback(group, LOOPBACK_PEER_KEY, &changeset).await;
        }
        SyncRequest::VersionVector {
            my_db_version: peer_db_version,
            your_last_db_version: since,
            site_id: peer_site,
            topic,
            hmac,
        } => {
            if topic != group.topic {
                tracing::debug!("loopback: dropping VersionVector — topic mismatch");
                return;
            }
            if let Some(gk) = &group.group_key {
                let verify = SyncRequest::VersionVector {
                    my_db_version: peer_db_version,
                    your_last_db_version: since,
                    site_id: peer_site,
                    topic: topic.clone(),
                    hmac: None,
                };
                let bytes = match serde_json::to_vec(&verify) {
                    Ok(b) => b,
                    Err(_) => return,
                };
                let tag = match hmac {
                    Some(t) => t,
                    None => {
                        tracing::debug!("loopback: dropping VersionVector — missing HMAC");
                        return;
                    }
                };
                if !gk.verify(&bytes, &tag) {
                    tracing::debug!("loopback: dropping VersionVector — bad HMAC");
                    return;
                }
            }

            // Build catch-up changeset from local shadow (tombstoned rows
            // expose only their tombstone, mirroring native's JOIN view).
            let store = match &group.store {
                Some(s) => s,
                None => return, // ephemeral clients have nothing to send
            };
            let changes = match changes_since_core(
                store.as_ref(),
                &group.config,
                since,
                crate::web_store::now_secs(),
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("loopback: catch-up scan failed: {e}");
                    return;
                }
            };
            tracing::debug!(
                "loopback: VersionVector since={since} → returning {} changes",
                changes.len()
            );
            if !changes.is_empty() {
                let my_db_version = *group.db_version.lock().await;
                let changeset = SyncChangeset {
                    site_id: group.site_id,
                    db_version: my_db_version,
                    changes,
                };
                let push = build_push_request(&group.topic, group.group_key.as_ref(), changeset);
                let _ = out_tx.send(push);
            }
        }
        SyncRequest::IdentityAnnounce { .. } => {
            // Identity announce is a presence signal in the native
            // engine; loopback has no concept of presence beyond the
            // online flag, so we ignore.
        }
        SyncRequest::ReconcileDigest { .. } | SyncRequest::ReconcileRange { .. } => {
            // Reconciliation (#82) is handled on the real-network path
            // (`handle_snapshot_event`); the loopback transport collapses
            // request-response onto a one-way channel, has no native peer
            // on the other end, and stays converged via the version-vector.
        }
    }
}

/// Loopback alias for [`apply_remote_changeset_inner`] (loopback peers are
/// identified by a string key, not a `libp2p::PeerId`).
async fn apply_remote_changeset_loopback(
    group: &WebGroupState,
    peer: &str,
    changeset: &SyncChangeset,
) {
    let _ = apply_remote_changeset_inner(group, Some(peer), changeset).await;
}

/// Apply an incoming changeset through the shared sync core
/// (`web_sync_core::apply_remote_changeset_core` — the same code paths the
/// native-run parity tests exercise):
///
/// 1. Bump the local Lamport `db_version` once for the batch.
/// 2. Conflict-resolve every change and commit the winners, the new
///    `db_version`, and the peer's catch-up cursor in ONE atomic
///    IndexedDB transaction.
/// 3. Only after that commit, surface the winners on `resolved_tx`
///    (notify-after-commit).
///
/// **Fail-closed:** on a store error nothing was persisted — nothing is
/// broadcast, the in-memory counter rolls back, and the peer cursor stays
/// put, so the same data is re-requested by the next catch-up instead of
/// being silently lost.
/// `peer_key: None` applies the data WITHOUT advancing any peer's catch-up
/// cursor — used for reconcile-transferred cells, whose changeset carries
/// the originator's clocks rather than the sending peer's `db_version`.
///
/// Returns `true` only if the changes committed (an ephemeral client has
/// nothing to commit, so its successful apply counts). A caller that acks
/// the sender must gate the ack on this (#122).
async fn apply_remote_changeset_inner(
    group: &WebGroupState,
    peer_key: Option<&str>,
    changeset: &SyncChangeset,
) -> bool {
    // Lamport receive rule: jump to max(local, remote), then one step for
    // this apply event. The new value is persisted inside the SAME atomic
    // batch as the data (previously the max-bump was a separate
    // transaction — one more partial-persistence window).
    let (prev_db_version, next_db_version) = {
        let mut dv = group.db_version.lock().await;
        let prev = *dv;
        *dv = prev.max(changeset.db_version) + 1;
        (prev, *dv)
    };

    let result = match &group.store {
        Some(store) => {
            apply_remote_changeset_core(
                store.as_ref(),
                &group.config,
                changeset,
                next_db_version,
                peer_key,
                crate::web_store::now_secs(),
            )
            .await
        }
        // Ephemeral: empty local state, every change applies, nothing
        // persists — same surface behavior as before persistence existed.
        None => {
            apply_remote_changeset_core(
                &EphemeralStore,
                &group.config,
                changeset,
                next_db_version,
                None,
                crate::web_store::now_secs(),
            )
            .await
        }
    };

    match result {
        Ok(applied) => {
            for change in applied {
                let _ = group.resolved_tx.send(change);
            }
            true
        }
        Err(e) => {
            tracing::warn!(
                "WebSyncClient: changeset apply failed — nothing persisted, \
                 peer cursor unchanged, will re-request on next catch-up: {e}"
            );
            let mut dv = group.db_version.lock().await;
            if *dv == next_db_version {
                *dv = prev_db_version;
            }
            false
        }
    }
}

async fn run_swarm(
    mut swarm: Swarm<WebBehaviour>,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    state: EngineState,
    default_group: WebGroupState,
    // Groups restored from a previous session's persisted joins
    // (auto-rejoin, #93 persistence). Pre-seeded into `groups` here —
    // before the event loop starts — rather than replayed as
    // `Command::JoinGroup`s, so the very first relay-connect announce
    // drain (which walks every `announced == false` group) already
    // covers them. Empty for ephemeral clients and fresh persistent
    // clients with no prior joins.
    extra_groups: Vec<WebGroupState>,
) {
    // All sync groups sharing this swarm, keyed by effective (derived)
    // topic — the wire topic carried on every message. Exactly one entry
    // (the default group) in the single-group build; multi-group clients
    // add one entry per joined/rejoined group. Inbound dispatch resolves
    // the owning group by topic via `group_for_topic`. Per-group HMAC
    // rejection lives inside each `WebGroupState.rejected_peers`.
    let mut groups: HashMap<String, WebGroupState> = HashMap::new();
    groups.insert(default_group.topic.clone(), default_group);
    for group in extra_groups {
        groups.insert(group.topic.clone(), group);
    }

    let mut connected: HashSet<LibPeerId> = HashSet::new();
    // The relay peer-id is *not* inserted into `connected` (it isn't
    // a sync peer), so we track its link state on the side. The UI
    // status panel reads this through `WebSyncStatus.relay_connected`.
    let mut relay_connected = false;
    // Relay auto-reconnect (#30): a relay disconnect (idle timeout, wifi
    // blip, server restart) previously left the engine offline for the
    // page's lifetime. Exponential backoff 1s → 30s cap, ±25% jitter,
    // single in-flight dial, counter reset on ConnectionEstablished.
    // Only armed for relay clients (`state.relay_addr.is_some()`).
    let mut relay_dial_pending = false;
    let mut relay_reconnect_attempts: u32 = 0;
    let mut reconnect_timer: Option<std::pin::Pin<Box<gloo_timers::future::TimeoutFuture>>> = None;
    // Peers (currently only the relay) we want to send `AnnouncePresence`
    // to but couldn't synchronously inside the `ConnectionEstablished`
    // handler — see the comment in `handle_event` for the reentrancy
    // reason. Drained on every loop iteration before re-polling.
    let mut pending_announces: Vec<LibPeerId> = Vec::new();
    // Sync peers we want to ping with a `VersionVector` catch-up
    // request as soon as they connect. Deferred for the same
    // wasm_bindgen_futures executor-reentrancy reason as the relay
    // announce queue above. Drained right after `pending_announces`.
    // See issue #57.
    let mut pending_version_vectors: Vec<LibPeerId> = Vec::new();
    // One-shot guard for cached-peer pre-dials: gets flipped on the
    // first relay `ConnectionEstablished`. We dial cached addresses
    // there (not at startup) because they're typically circuit-relay
    // multiaddrs that can't route until the relay leg is alive — the
    // dials would otherwise fail-fast and bump fail_count for working
    // entries.
    let mut cached_predial_done = false;
    let mut sync_interval = IntervalStream::new(30_000);
    // Rotation period the relay-facing ids were last announced for
    // (`relay_id`). On a new day every group re-announces under the new id.
    let mut relay_period = crate::relay_id::current_period();
    // Per-peer live connections and whether each is a relay circuit.
    let mut conn_paths: ConnPaths = HashMap::new();
    // Redundant relay circuits to close once a direct connection to the same
    // peer is up. Deferred to the loop head (not closed inside the event
    // handler) for the same executor-reentrancy reason as the queues above.
    let mut pending_closes: Vec<ConnectionId> = Vec::new();
    // Peers whose identify-reported direct addresses we already dialed on
    // their current connection (cleared on full disconnect), so identify
    // pushes don't re-trigger dials.
    let mut direct_dial_tried: HashSet<LibPeerId> = HashSet::new();

    // Direct cached addresses (a native peer's WebRTC-direct browser
    // listener) need no relay: they go into the direct book, whose redial
    // tick (first run immediately) dials them right away, so a page whose
    // relay is down still reaches the peers it met before. Circuit
    // addresses wait for the relay (below).
    let mut direct_book = DirectBook::default();
    {
        let local_pid = *swarm.local_peer_id();
        let mut per_peer: HashMap<LibPeerId, Vec<Multiaddr>> = HashMap::new();
        for entry in &state.cached_peer_addrs {
            let Ok(addr) = entry.multiaddr.parse::<Multiaddr>() else {
                continue;
            };
            let Some(target) = peer_id_from_multiaddr(&addr) else {
                continue;
            };
            if target == local_pid || Some(target) == state.relay_peer_id {
                continue;
            }
            per_peer.entry(target).or_default().push(addr);
        }
        for (peer, addrs) in per_peer {
            direct_book.remember(peer, &direct_candidates(peer, addrs.iter()));
        }
        if !direct_book.addrs.is_empty() {
            tracing::info!(
                "WebSyncClient: {} peer(s) with cached direct addresses",
                direct_book.addrs.len()
            );
        }
    }
    let mut direct_tick = IntervalStream::new(DIRECT_RETRY_BASE_MS as u32);
    let mut direct_tick_due_now = true;

    loop {
        for id in pending_closes.drain(..) {
            // `false` = already gone; nothing to do.
            let _ = swarm.close_connection(id);
        }
        if direct_tick_due_now {
            direct_tick_due_now = false;
            for (peer, addrs) in direct_book.due(&connected, js_sys::Date::now()) {
                dial_direct(&mut swarm, peer, addrs);
            }
        }
        // Announce every not-yet-announced group to the relay the moment
        // it connects (relay peer-ids arrive via `pending_announces`).
        // One `AnnouncePresence` per group; the flag dedups within a
        // connection and is reset to `false` on relay `ConnectionClosed`
        // so a reconnect re-announces all groups. Deferred (not sent from
        // inside the connection handler) to avoid the wasm_bindgen_futures
        // executor-reentrancy hazard.
        for peer in pending_announces.drain(..) {
            for group in groups.values_mut() {
                if group.announced {
                    continue;
                }
                tracing::info!(
                    "WebSyncClient: sending deferred AnnouncePresence to {peer} (topic={})",
                    group.topic
                );
                // The relay sees only the group's rotating relay ids
                // (yesterday's and today's), never the effective topic.
                let ids = crate::relay_id::RelayIds::new(group.group_key.as_ref(), &group.topic);
                for topic in ids.presence_ids(crate::relay_id::current_period()) {
                    let req = PushRequest::AnnouncePresence { topic };
                    let _ = swarm.behaviour_mut().push.send_request(&peer, req);
                }
                group.announced = true;
            }
        }
        for peer in pending_version_vectors.drain(..).collect::<Vec<_>>() {
            // One catch-up VersionVector per (group, peer). We
            // collect-then-iterate so the borrow of
            // `pending_version_vectors` is released before
            // `send_version_vector_swarm` takes &mut swarm. Skip groups
            // that have this peer in an active HMAC-rejection window.
            for group in groups.values() {
                if is_rejected(&group.rejected_peers, &peer) {
                    continue;
                }
                send_version_vector_swarm(peer, group, &mut swarm, None).await;
            }
        }

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(Command::Publish { changeset, topic }) => {
                        if let Some(group) = group_for_topic(&mut groups, &topic) {
                            let req = build_push_request(&group.topic, group.group_key.as_ref(), changeset);
                            for peer in connected.iter().copied().collect::<Vec<_>>() {
                                if is_rejected(&group.rejected_peers, &peer) {
                                    continue;
                                }
                                swarm.behaviour_mut().snapshot.send_request(&peer, req.clone());
                            }
                        } else {
                            tracing::debug!("WebSyncClient: Publish for unknown topic {topic}, ignoring");
                        }
                    }
                    Some(Command::SubmitLocal { table, pk, columns, topic, ack }) => {
                        let result = match group_for_topic(&mut groups, &topic) {
                            Some(group) => handle_submit_local(group, &mut swarm, &connected, table, pk, columns).await,
                            None => Err(WebSyncError::GroupNotJoined),
                        };
                        let _ = ack.send(result);
                    }
                    Some(Command::SubmitLocalDelete { table, pk, topic, ack }) => {
                        let result = match group_for_topic(&mut groups, &topic) {
                            Some(group) => handle_submit_local_delete(group, &mut swarm, &connected, table, pk).await,
                            None => Err(WebSyncError::GroupNotJoined),
                        };
                        let _ = ack.send(result);
                    }
                    Some(Command::JoinGroup(init, ack)) => {
                        // Idempotent: an already-present effective topic just
                        // acks Ok (the client returns its live handle).
                        if groups.contains_key(&init.topic) {
                            let _ = ack.send(Ok(()));
                        } else {
                            let WebGroupInit {
                                user_topic,
                                topic,
                                kind,
                                group_key,
                                config,
                                store,
                                site_id,
                                db_version,
                                inbound_tx,
                                resolved_tx,
                            } = *init;
                            let gc_store = store.clone();
                            let gc_config = config.clone();
                            let group = WebGroupState {
                                user_topic,
                                topic: topic.clone(),
                                kind,
                                group_key,
                                config,
                                store,
                                site_id,
                                db_version: Arc::new(Mutex::new(db_version)),
                                inbound_tx,
                                resolved_tx,
                                rejected_peers: HashMap::new(),
                                // Not yet announced on the current relay
                                // connection — the drain below (or the next
                                // relay reconnect) sends its AnnouncePresence.
                                announced: false,
                            };
                            groups.insert(topic.clone(), group);
                            tracing::info!(
                                topic = %topic,
                                kind = ?groups.get(&topic).and_then(|g| g.kind.as_deref()),
                                "WebSyncClient: joined group"
                            );
                            // Late-join announce: if the relay is already
                            // connected, queue it so the loop-head drain sends
                            // AnnouncePresence for this (announced=false) group.
                            // Existing groups stay announced=true and are
                            // skipped, so only the new group announces.
                            if relay_connected && let Some(relay) = state.relay_peer_id {
                                pending_announces.push(relay);
                            }
                            // Reclaim aged tombstone bytes for the new store,
                            // mirroring the constructor's startup sweep.
                            spawn_group_gc_sweep(gc_store, gc_config);
                            update_joined_topics(&state, &groups);
                            let _ = ack.send(Ok(()));
                        }
                    }
                    Some(Command::LeaveGroup { effective_topic, ack }) => {
                        if effective_topic == state.default_topic {
                            // The default group is torn down only with the
                            // client — refuse to leave it.
                            let _ = ack.send(Err(WebSyncError::DefaultGroup));
                        } else {
                            groups.remove(&effective_topic);
                            tracing::info!(
                                topic = %effective_topic,
                                "WebSyncClient: left group"
                            );
                            update_joined_topics(&state, &groups);
                            let _ = ack.send(Ok(()));
                        }
                    }
                    Some(Command::ForceResync) => {
                        tracing::info!("WebSyncClient: force_resync requested");
                        // 1. Every group re-announces on the next relay
                        // connection drain (mirrors the JoinGroup late-join
                        // trigger above): flip every group back to
                        // `announced = false`, then queue the relay peer
                        // once so the loop-head drain re-sends
                        // AnnouncePresence for every topic.
                        for group in groups.values_mut() {
                            group.announced = false;
                        }
                        if relay_connected && let Some(relay) = state.relay_peer_id {
                            pending_announces.push(relay);
                        }
                        // 2. Ask every connected, non-rejected peer for a
                        // full catch-up per group: `your_last_db_version: 0`
                        // is the "give me everything" signal (Rule 2.5).
                        // This does not clear the persisted per-peer
                        // cursor — the `ChangesetResponse` that comes back
                        // re-advances it, and re-applying already-seen
                        // changes is a safe no-op (CRDT idempotence).
                        for peer in connected.iter().copied().collect::<Vec<_>>() {
                            for group in groups.values() {
                                if is_rejected(&group.rejected_peers, &peer) {
                                    continue;
                                }
                                send_version_vector_swarm(peer, group, &mut swarm, Some(0)).await;
                            }
                        }
                        // 3. Nudge a stalled relay link. Arms the reconnect
                        // timer for the next tick instead of dialing
                        // directly, so the existing `relay_dial_pending`
                        // guard (the arm that fires on `reconnect_timer`
                        // below) still decides whether a dial actually
                        // happens — a dial already in flight is
                        // unaffected, just a wasted timer tick.
                        if !relay_connected && state.relay_addr.is_some() {
                            arm_immediate_relay_reconnect(&mut reconnect_timer);
                        }
                    }
                    Some(Command::DialPeer(addr)) => {
                        // Validated by `dial_peer`: ends in /p2p/<id>.
                        if let Some(peer) = peer_id_from_multiaddr(&addr) {
                            tracing::info!("WebSyncClient: dial_peer({addr})");
                            if addr_is_browser_direct(&addr) {
                                // Remembered, so the peer is redialed after
                                // a disconnect even with no relay around.
                                direct_book.remember(peer, std::slice::from_ref(&addr));
                                direct_book.connected(&peer);
                            }
                            dial_direct(&mut swarm, peer, vec![addr]);
                        }
                    }
                    None => {
                        tracing::info!("WebSyncClient: command channel closed, exiting");
                        return;
                    }
                }
            }
            _ = direct_tick.next() => {
                direct_tick_due_now = true;
            }
            _ = sync_interval.next() => {
                let now_period = crate::relay_id::current_period();
                if now_period != relay_period {
                    // New UTC day: re-announce every group under the new
                    // day's relay id.
                    relay_period = now_period;
                    for group in groups.values_mut() {
                        group.announced = false;
                    }
                    if relay_connected && let Some(relay) = state.relay_peer_id {
                        pending_announces.push(relay);
                    }
                }
                for peer in connected.iter().copied().collect::<Vec<_>>() {
                    for group in groups.values() {
                        if is_rejected(&group.rejected_peers, &peer) {
                            continue;
                        }
                        send_version_vector_swarm(peer, group, &mut swarm, None).await;
                    }
                }
            }
            // Relay backoff timer fired: dial the relay if we're still
            // disconnected and no dial is already in flight. The guard
            // disables this arm (so `.unwrap()` never runs on `None`)
            // whenever no timer is armed.
            _ = async { reconnect_timer.as_mut().unwrap().await }, if reconnect_timer.is_some() => {
                reconnect_timer = None;
                if !relay_connected
                    && !relay_dial_pending
                    && let Some(addr) = state.relay_addr.clone()
                {
                    relay_dial_pending = true;
                    tracing::info!(
                        "WebSyncClient: redialing relay (attempt {relay_reconnect_attempts})"
                    );
                    if let Err(e) = swarm.dial(addr) {
                        tracing::warn!(
                            "WebSyncClient: relay redial failed synchronously: {e}"
                        );
                        relay_dial_pending = false;
                        schedule_relay_reconnect(
                            &state,
                            &mut reconnect_timer,
                            &mut relay_reconnect_attempts,
                        );
                    }
                }
            }
            event = swarm.select_next_some() => {
                handle_event(
                    event,
                    &mut connected,
                    &mut conn_paths,
                    &mut pending_closes,
                    &mut direct_dial_tried,
                    &mut direct_book,
                    &mut relay_connected,
                    &mut relay_dial_pending,
                    &mut relay_reconnect_attempts,
                    &mut reconnect_timer,
                    &mut pending_announces,
                    &mut pending_version_vectors,
                    &mut groups,
                    &state,
                    &mut swarm,
                ).await;

                // Pre-dial cached peer addrs the first time the relay
                // becomes reachable. Skip the relay's own peer-id and
                // our own. Synchronous dials are fire-and-forget; we
                // record the attempt so any sync failure that
                // immediately follows can decrement the entry's
                // fail_count rather than letting a stale cache rot
                // forever.
                if relay_connected && !cached_predial_done {
                    cached_predial_done = true;
                    let local_pid = *swarm.local_peer_id();
                    let mut dialed = 0usize;
                    for entry in &state.cached_peer_addrs {
                        let addr: Multiaddr = match entry.multiaddr.parse() {
                            Ok(a) => a,
                            Err(_) => continue,
                        };
                        let target = match peer_id_from_multiaddr(&addr) {
                            Some(p) => p,
                            None => continue,
                        };
                        if target == local_pid || Some(target) == state.relay_peer_id {
                            continue;
                        }
                        if connected.contains(&target) {
                            continue;
                        }
                        // Direct addresses were already dialed at startup.
                        if !addr_is_circuit(&addr) {
                            continue;
                        }
                        match swarm.dial(addr.clone()) {
                            Ok(()) => dialed += 1,
                            Err(e) => tracing::debug!(
                                "WebSyncClient: cached pre-dial of {addr} failed sync: {e}"
                            ),
                        }
                    }
                    if dialed > 0 {
                        tracing::info!(
                            "WebSyncClient: pre-dialed {dialed} cached peer address(es)"
                        );
                    }
                }
            }
        }
    }
}

/// Record a local write through the shared sync core: one Lamport step,
/// all column shadow rows + `db_version` committed in ONE atomic batch,
/// winners echoed on `resolved_tx` only after the commit. Fail-closed: a
/// store error persists nothing, broadcasts nothing, rolls the in-memory
/// counter back, and surfaces the error to the caller.
async fn submit_local_inner(
    group: &WebGroupState,
    table: &str,
    pk: &str,
    columns: Vec<(String, serde_json::Value)>,
) -> Result<SyncChangeset, WebSyncError> {
    // Bump db_version once for the whole batch — matches native semantics
    // (every local write is exactly one `db_version` step).
    let next_db_version = {
        let mut dv = group.db_version.lock().await;
        *dv += 1;
        *dv
    };

    let written = match &group.store {
        Some(store) => {
            submit_local_write_core(
                store.as_ref(),
                &group.config,
                &group.site_id,
                table,
                pk,
                columns,
                next_db_version,
                crate::web_store::now_secs(),
            )
            .await
        }
        None => {
            submit_local_write_core(
                &EphemeralStore,
                &group.config,
                &group.site_id,
                table,
                pk,
                columns,
                next_db_version,
                crate::web_store::now_secs(),
            )
            .await
        }
    };
    let changes = match written {
        Ok(c) => c,
        Err(e) => {
            let mut dv = group.db_version.lock().await;
            if *dv == next_db_version {
                *dv -= 1;
            }
            return Err(WebSyncError::Store(e.to_string()));
        }
    };

    // Echo local writes on resolved_tx so reactive subscribers update
    // for local edits the same way they do for remote ones. The batch is
    // already durably committed; this is purely a wake-up for listeners.
    for ch in &changes {
        let _ = group.resolved_tx.send(ch.clone());
    }

    Ok(SyncChangeset {
        site_id: group.site_id,
        db_version: next_db_version,
        changes,
    })
}

/// Local row deletion through the shared sync core — same atomic /
/// fail-closed shape as [`submit_local_inner`], producing the single
/// `__deleted` tombstone change.
async fn submit_local_delete_inner(
    group: &WebGroupState,
    table: &str,
    pk: &str,
) -> Result<SyncChangeset, WebSyncError> {
    let next_db_version = {
        let mut dv = group.db_version.lock().await;
        *dv += 1;
        *dv
    };

    let written = match &group.store {
        Some(store) => {
            submit_local_delete_core(
                store.as_ref(),
                &group.config,
                &group.site_id,
                table,
                pk,
                next_db_version,
                crate::web_store::now_secs(),
            )
            .await
        }
        None => {
            submit_local_delete_core(
                &EphemeralStore,
                &group.config,
                &group.site_id,
                table,
                pk,
                next_db_version,
                crate::web_store::now_secs(),
            )
            .await
        }
    };
    let changes = match written {
        Ok(c) => c,
        Err(e) => {
            let mut dv = group.db_version.lock().await;
            if *dv == next_db_version {
                *dv -= 1;
            }
            return Err(WebSyncError::Store(e.to_string()));
        }
    };

    for ch in &changes {
        let _ = group.resolved_tx.send(ch.clone());
    }

    Ok(SyncChangeset {
        site_id: group.site_id,
        db_version: next_db_version,
        changes,
    })
}

async fn handle_submit_local(
    group: &WebGroupState,
    swarm: &mut Swarm<WebBehaviour>,
    connected: &HashSet<LibPeerId>,
    table: String,
    pk: String,
    columns: Vec<(String, serde_json::Value)>,
) -> Result<u64, WebSyncError> {
    let changeset = submit_local_inner(group, &table, &pk, columns).await?;
    Ok(fan_out_push(group, swarm, connected, changeset))
}

async fn handle_submit_local_delete(
    group: &WebGroupState,
    swarm: &mut Swarm<WebBehaviour>,
    connected: &HashSet<LibPeerId>,
    table: String,
    pk: String,
) -> Result<u64, WebSyncError> {
    let changeset = submit_local_delete_inner(group, &table, &pk).await?;
    Ok(fan_out_push(group, swarm, connected, changeset))
}

/// Broadcast an already-committed changeset to every connected sync peer,
/// skipping peers currently in an HMAC-rejection backoff window (Rule 2.8;
/// mirrors native's fan-out filter in `engine/mod.rs`). Returns its
/// `db_version` for the submit ack.
fn fan_out_push(
    group: &WebGroupState,
    swarm: &mut Swarm<WebBehaviour>,
    connected: &HashSet<LibPeerId>,
    changeset: SyncChangeset,
) -> u64 {
    let new_db_version = changeset.db_version;
    let req = build_push_request(&group.topic, group.group_key.as_ref(), changeset);
    let peers: Vec<LibPeerId> = connected
        .iter()
        .copied()
        .filter(|p| !is_rejected(&group.rejected_peers, p))
        .collect();
    tracing::info!(
        "WebSyncClient: pushing changeset (db_v={new_db_version}) to {} peer(s): {:?}",
        peers.len(),
        peers.iter().map(|p| p.to_string()).collect::<Vec<_>>()
    );
    for peer in &peers {
        let id = swarm
            .behaviour_mut()
            .snapshot
            .send_request(peer, req.clone());
        tracing::debug!("WebSyncClient: send_request → peer {peer} req_id={id:?}");
    }
    new_db_version
}

/// True while `peer`'s HMAC-rejection backoff window (Rule 2.8) is open.
/// Callers must skip dialing / sync / fan-out to it until the window
/// expires — an expired entry returns `false` (one re-evaluation), and a
/// peer never inserted here (never failed HMAC for a topic we hold) is
/// never treated as rejected.
fn is_rejected(
    rejected: &HashMap<LibPeerId, crate::rejection::RejectionState<f64>>,
    peer: &LibPeerId,
) -> bool {
    rejected
        .get(peer)
        .is_some_and(|r| r.is_active(js_sys::Date::now()))
}

/// Record a bad/missing-HMAC failure for a topic we hold, applying
/// exponential backoff (Rule 2.8) before the caller returns early. A
/// later successful verify removes the entry — recovery, not permanent
/// rejection — see the `rejected_peers.remove` calls after each passing
/// `gk.verify`. Never called for a topic-mismatch drop (silent-ignore
/// happens above this, in each request's topic check).
fn record_hmac_rejection(
    rejected_peers: &mut HashMap<LibPeerId, crate::rejection::RejectionState<f64>>,
    peer: LibPeerId,
    reason: &'static str,
) {
    let attempts = rejected_peers.get(&peer).map(|r| r.attempts).unwrap_or(0) + 1;
    let dur_ms = crate::rejection::rejection_backoff(attempts).as_millis() as f64;
    rejected_peers.insert(
        peer,
        crate::rejection::RejectionState {
            attempts,
            until: js_sys::Date::now() + dur_ms,
        },
    );
    tracing::warn!(
        peer = %peer,
        reason,
        attempts,
        "WebSyncClient: rejecting peer (backoff)"
    );
}

#[allow(clippy::too_many_arguments)]
async fn handle_event(
    event: SwarmEvent<WebBehaviourEvent>,
    connected: &mut HashSet<LibPeerId>,
    conn_paths: &mut ConnPaths,
    pending_closes: &mut Vec<ConnectionId>,
    direct_dial_tried: &mut HashSet<LibPeerId>,
    direct_book: &mut DirectBook,
    relay_connected: &mut bool,
    // Relay auto-reconnect state (#30) — see `run_swarm` locals.
    relay_dial_pending: &mut bool,
    relay_reconnect_attempts: &mut u32,
    reconnect_timer: &mut Option<std::pin::Pin<Box<gloo_timers::future::TimeoutFuture>>>,
    pending_announces: &mut Vec<LibPeerId>,
    pending_version_vectors: &mut Vec<LibPeerId>,
    groups: &mut HashMap<String, WebGroupState>,
    state: &EngineState,
    swarm: &mut Swarm<WebBehaviour>,
) {
    // Peer-address bookkeeping (record success/failure) is a swarm-wide
    // concern, but the store lives per-group — use the default group's
    // store, matching the single-group behavior before this refactor.
    let default_store = groups
        .get(&state.default_topic)
        .and_then(|g| g.store.clone());
    match event {
        SwarmEvent::ConnectionEstablished {
            peer_id,
            endpoint,
            connection_id,
            ..
        } => {
            if Some(peer_id) == state.relay_peer_id {
                // Connected to the relay — register our topic and ask
                // for the current peer list. We deliberately do NOT add
                // it to `connected`: the relay isn't a sync peer and
                // shouldn't see snapshot Push fan-out.
                //
                // Defer the actual `send_request` to the next select
                // iteration. Calling it synchronously here triggers a
                // wasm_bindgen_futures executor reentrancy panic
                // ("RefCell already borrowed" in singlethread.rs:142):
                // the request_response substream open path can wake a
                // task whose poll re-enters `Inner::run` while we still
                // hold the outer borrow from `swarm.select_next_some()`.
                tracing::info!("WebSyncClient: connected to relay {peer_id}, queuing announce");
                tracing::debug!(
                    "WebSyncClient: relay connection endpoint = {} ({})",
                    if endpoint.is_dialer() {
                        "dialer"
                    } else {
                        "listener"
                    },
                    endpoint.get_remote_address()
                );
                *relay_connected = true;
                // Relay link is healthy again: clear the in-flight dial
                // guard, reset the backoff exponent, and disarm any
                // pending timer. Resync is already handled below — the
                // deferred `pending_announces.push` re-announces our
                // topic (the relay's PeerList response re-dials peers),
                // and each reconnecting peer's `ConnectionEstablished`
                // queues a `pending_version_vectors` catch-up. The
                // status counter is intentionally NOT reset: it's a
                // cumulative page-lifetime health signal.
                *relay_dial_pending = false;
                *relay_reconnect_attempts = 0;
                *reconnect_timer = None;
                pending_announces.push(peer_id);
            } else {
                connected.insert(peer_id);
                let relayed = addr_is_circuit(endpoint.get_remote_address());
                let peer_conns = conn_paths.entry(peer_id).or_default();
                peer_conns.insert(connection_id, relayed);
                // Prefer the direct path: once a direct connection to this
                // peer exists, close its relay circuit(s) so data stops
                // flowing through the relay. Request-response would
                // otherwise spread requests over both connections.
                // Also keep a single direct connection: a second one would
                // take the native peer's last per-peer connection slot.
                if !relayed {
                    let older_direct = peer_conns.iter().any(|(id, r)| !*r && *id != connection_id);
                    if older_direct {
                        pending_closes.push(connection_id);
                    }
                }
                if peer_conns.values().any(|r| !r) {
                    for (id, r) in peer_conns.iter() {
                        if *r {
                            pending_closes.push(*id);
                        }
                    }
                }
                direct_book.connected(&peer_id);
                if !relayed && endpoint.is_dialer() {
                    let addr = with_peer_suffix(endpoint.get_remote_address(), peer_id);
                    direct_book.remember(peer_id, std::slice::from_ref(&addr));
                }
                tracing::info!(
                    "WebSyncClient: connected to peer {peer_id} via {} (connected count={})",
                    if relayed {
                        "relay circuit"
                    } else {
                        "direct path"
                    },
                    connected.len()
                );
                tracing::debug!(
                    "WebSyncClient: peer connection endpoint = {} ({})",
                    if endpoint.is_dialer() {
                        "dialer"
                    } else {
                        "listener"
                    },
                    endpoint.get_remote_address()
                );
                // Persist this (peer_id, multiaddr) so the next cold
                // start can pre-dial it as soon as the relay is
                // reachable. Mirrors the native side's record_success
                // call in `engine/mod.rs` on `ConnectionEstablished`.
                if let Some(store) = default_store.clone() {
                    let peer_str = peer_id.to_string();
                    let addr_str = endpoint.get_remote_address().to_string();
                    wasm_bindgen_futures::spawn_local(async move {
                        if let Err(e) = store
                            .record_peer_address_success(&peer_str, &addr_str)
                            .await
                        {
                            tracing::debug!("WebSyncClient: peer_addrs record_success failed: {e}");
                        }
                    });
                }
                // Defer the version-vector catch-up `send_request` to
                // the next loop iteration. Same wasm_bindgen_futures
                // executor-reentrancy hazard as the relay announce
                // path. Without this trigger every browser tab would
                // permanently miss any history the peer already had
                // — see issue #57.
                pending_version_vectors.push(peer_id);
            }
            push_status(state, connected, conn_paths, *relay_connected);
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            cause,
            connection_id,
            num_established,
            ..
        } => {
            if Some(peer_id) == state.relay_peer_id {
                tracing::info!(
                    "WebSyncClient: disconnected from relay {peer_id} (cause={cause:?})"
                );
                *relay_connected = false;
                // Every group must re-announce on the next relay
                // connection — clear the per-group announced flags so the
                // reconnect's `pending_announces` drain re-sends them.
                for group in groups.values_mut() {
                    group.announced = false;
                }
                // Kick off the backoff redial loop. Only relay clients
                // have a `relay_addr`; single-peer/loopback clients skip
                // this and stay on their existing (dial-once) behavior.
                if state.relay_addr.is_some() {
                    schedule_relay_reconnect(state, reconnect_timer, relay_reconnect_attempts);
                }
            } else {
                if let Some(peer_conns) = conn_paths.get_mut(&peer_id) {
                    peer_conns.remove(&connection_id);
                }
                // A peer stays connected while any of its connections is up
                // (e.g. the relay circuit closed after a direct one opened).
                if num_established == 0 {
                    connected.remove(&peer_id);
                    conn_paths.remove(&peer_id);
                    direct_dial_tried.remove(&peer_id);
                }
                tracing::info!(
                    "WebSyncClient: connection to peer {peer_id} closed ({num_established} left, connected count={}, cause={cause:?})",
                    connected.len()
                );
            }
            push_status(state, connected, conn_paths, *relay_connected);
        }
        SwarmEvent::OutgoingConnectionError { error, peer_id, .. } => {
            tracing::warn!("WebSyncClient: dial failure ({peer_id:?}): {error}");
            // Bump fail_count on this peer's cached addresses ONLY when
            // the peer is simultaneously connected via another path —
            // the one signal that distinguishes "this address is stale"
            // from "the peer is asleep". A sleeping peer fails on ALL
            // its addresses; counting that erases its whole cache within
            // ~10 reconnect cycles (the native N14 poisoning bug — this
            // mirrors native's gated `OutgoingConnectionError` handler).
            // Skip when the peer was the relay (relay reconnects have
            // their own state machine) or unknown.
            // Also skip failed *direct* attempts (WebRTC-direct to a native
            // listener the browser can't reach, e.g. behind NAT): they fail
            // while the circuit works on every page load, and counting them
            // would age the working circuit entries out of the cache.
            let direct_attempt_only = matches!(
                &error,
                libp2p::swarm::DialError::Transport(errs)
                    if !errs.is_empty() && errs.iter().all(|(a, _)| addr_is_browser_direct(a))
            );
            if let (Some(store), Some(pid)) = (default_store.clone(), peer_id)
                && Some(pid) != state.relay_peer_id
                && connected.contains(&pid)
                && !direct_attempt_only
            {
                let peer_str = pid.to_string();
                wasm_bindgen_futures::spawn_local(async move {
                    if let Err(e) = store.record_peer_address_failure_for_peer(&peer_str).await {
                        tracing::debug!("WebSyncClient: peer_addrs record_failure failed: {e}");
                    }
                });
            }
            // A failed relay redial: release the in-flight guard and back
            // off before the next attempt (grows the delay so a down relay
            // isn't hammered). The peer-addr bookkeeping above deliberately
            // skips the relay — the relay has its own reconnect state.
            if peer_id == state.relay_peer_id && state.relay_addr.is_some() {
                *relay_dial_pending = false;
                schedule_relay_reconnect(state, reconnect_timer, relay_reconnect_attempts);
            }
        }
        SwarmEvent::Behaviour(WebBehaviourEvent::Snapshot(ev)) => {
            handle_snapshot_event(ev, groups, swarm).await;
        }
        SwarmEvent::Behaviour(WebBehaviourEvent::Push(ev)) => {
            handle_push_event(ev, groups, state, swarm);
        }
        SwarmEvent::Behaviour(WebBehaviourEvent::Ping(_)) => {}
        SwarmEvent::Behaviour(WebBehaviourEvent::Identify(identify::Event::Received {
            peer_id,
            info,
            ..
        })) => {
            // A sync peer we only reach through the relay told us its listen
            // addresses. If it runs a browser listener (WebRTC-direct with a
            // certhash), dial that directly; the circuit is closed once the
            // direct connection is up. Identify runs inside the
            // Noise-authenticated connection to `peer_id`, and the dial is
            // pinned to that id, so a bogus address can only fail.
            if Some(peer_id) != state.relay_peer_id
                && connected.contains(&peer_id)
                && !has_direct(conn_paths, &peer_id)
                && direct_dial_tried.insert(peer_id)
            {
                let addrs = direct_candidates(peer_id, info.listen_addrs.iter());
                direct_book.remember(peer_id, &addrs);
                dial_direct(swarm, peer_id, addrs);
            }
        }
        SwarmEvent::Behaviour(WebBehaviourEvent::Identify(_)) => {}
        SwarmEvent::Behaviour(WebBehaviourEvent::RelayClient(_)) => {}
        _ => {}
    }
}

/// Handle inbound and outbound `push` request_response events.
///
/// Two cases that matter:
/// - **`Response`** to our own outbound `AnnouncePresence`: a
///   `PushResponse::PeerList` carrying multiaddrs. We dial each one;
///   they're already fully-qualified circuit-relay multiaddrs (the
///   relay's `build_peer_addrs` adds `/p2p/<relay>/p2p-circuit/p2p/<peer>`
///   suffix).
/// - **`Request`** of `PushRequest::PeerJoined`: the relay telling us
///   a new peer joined our topic. **Critical security check**: we
///   only accept this from `state.relay_peer_id` — otherwise any
///   connected peer could trick us into dialing arbitrary addresses.
fn handle_push_event(
    event: request_response::Event<PushRequest, PushResponse>,
    groups: &HashMap<String, WebGroupState>,
    state: &EngineState,
    swarm: &mut Swarm<WebBehaviour>,
) {
    use request_response::{Event, Message};
    match event {
        Event::Message {
            peer,
            message: Message::Request {
                request, channel, ..
            },
            ..
        } => match request {
            PushRequest::PeerJoined { topic, peer_addrs } => {
                if Some(peer) != state.relay_peer_id {
                    tracing::debug!(
                        "WebSyncClient: dropping PeerJoined from non-relay peer {peer}"
                    );
                    let _ = swarm.behaviour_mut().push.send_response(
                        channel,
                        PushResponse::Error {
                            message: "not authorized".into(),
                        },
                    );
                    return;
                }
                let now = crate::relay_id::current_period();
                if !groups.values().any(|g| {
                    crate::relay_id::RelayIds::new(g.group_key.as_ref(), &g.topic)
                        .match_id(&topic, now)
                        .is_some()
                }) {
                    tracing::debug!(
                        "WebSyncClient: dropping PeerJoined — no local group for topic {topic}"
                    );
                    let _ = swarm
                        .behaviour_mut()
                        .push
                        .send_response(channel, PushResponse::Ok);
                    return;
                }
                tracing::info!(
                    "WebSyncClient: relay introduced new peer with {} addrs",
                    peer_addrs.len()
                );
                for addr_str in peer_addrs {
                    match addr_str.parse::<Multiaddr>() {
                        Ok(addr) => {
                            if let Err(e) = swarm.dial(addr.clone()) {
                                tracing::debug!(
                                    "WebSyncClient: dial of introduced peer {addr} failed: {e}"
                                );
                            }
                        }
                        Err(e) => tracing::debug!(
                            "WebSyncClient: invalid PeerJoined multiaddr {addr_str:?}: {e}"
                        ),
                    }
                }
                let _ = swarm
                    .behaviour_mut()
                    .push
                    .send_response(channel, PushResponse::Ok);
            }
            // Other PushRequest variants (RegisterToken, NotifyTopic,
            // etc.) are FCM-side concerns the browser doesn't speak.
            // Acknowledge generically.
            _ => {
                let _ = swarm
                    .behaviour_mut()
                    .push
                    .send_response(channel, PushResponse::Ok);
            }
        },
        Event::Message {
            peer,
            message: Message::Response { response, .. },
            ..
        } => match response {
            PushResponse::PeerList { peers } => {
                tracing::info!(
                    "WebSyncClient: relay {peer} returned {} known peers",
                    peers.len()
                );
                // Pick exactly ONE multiaddr per destination peer so we
                // don't kick off multiple parallel dials that libp2p
                // then immediately tears down via
                // `max_established_per_peer = 1`. Without this the
                // engine churns through connect→close→reconnect cycles
                // on every PeerList round-trip — the user-visible
                // symptom is that Add fires (`pushing changeset to N
                // peer(s)`) racing the only stable connection, and
                // most writes land on the floor.
                //
                // Preference order, highest first:
                //   1. /ws|/wss/.../p2p-circuit/...  — works directly:
                //      same outer transport as our existing relay
                //      connection, so the relay-client multiplexes the
                //      circuit substream onto the live WS conn.
                //   2. /tcp|/udp/.../p2p-circuit/... — also works
                //      because relay-client can reuse the existing
                //      relay conn regardless of the outer's transport
                //      hint, but kept second since it's slightly less
                //      direct and we want to bias toward the address
                //      that matches our actual transport stack.
                //   3. /ws|/wss/...                   — direct WS to
                //      another browser peer (rare, but valid).
                //   4. anything else                  — direct QUIC,
                //      TCP, etc. The browser has none of these so the
                //      dial fails fast; only useful as a last-resort
                //      placeholder so the dedup map has *something* to
                //      remember the peer-id we already considered.
                fn score_addr(addr: &Multiaddr) -> u8 {
                    use libp2p::multiaddr::Protocol;
                    let mut has_ws = false;
                    let mut has_circuit = false;
                    for p in addr.iter() {
                        match p {
                            Protocol::Ws(_) | Protocol::Wss(_) => has_ws = true,
                            Protocol::P2pCircuit => has_circuit = true,
                            _ => {}
                        }
                    }
                    match (has_ws, has_circuit) {
                        (true, true) => 4,
                        (false, true) => 3,
                        (true, false) => 2,
                        (false, false) => 1,
                    }
                }

                let mut best_per_peer: std::collections::HashMap<LibPeerId, Multiaddr> =
                    std::collections::HashMap::new();
                let mut direct_seen: Vec<Multiaddr> = Vec::new();
                for addr_str in peers {
                    let addr: Multiaddr = match addr_str.parse() {
                        Ok(a) => a,
                        Err(e) => {
                            tracing::debug!(
                                "WebSyncClient: invalid PeerList multiaddr {addr_str:?}: {e}"
                            );
                            continue;
                        }
                    };
                    let target_peer = match peer_id_from_multiaddr(&addr) {
                        Some(p) => p,
                        None => continue,
                    };
                    if target_peer == *swarm.local_peer_id()
                        || Some(target_peer) == state.relay_peer_id
                    {
                        continue;
                    }
                    if addr_is_browser_direct(&addr) {
                        direct_seen.push(addr.clone());
                    }
                    let new_score = score_addr(&addr);
                    best_per_peer
                        .entry(target_peer)
                        .and_modify(|cur| {
                            if score_addr(cur) < new_score {
                                *cur = addr.clone();
                            }
                        })
                        .or_insert(addr);
                }

                // Direct (browser-dialable) addresses of each listed peer are
                // dialed alongside the chosen circuit: whichever connects
                // first syncs, and a direct connection retires the circuit.
                let mut direct_per_peer: HashMap<LibPeerId, Vec<Multiaddr>> = HashMap::new();
                for addr in best_per_peer.values().chain(direct_seen.iter()) {
                    if addr_is_browser_direct(addr)
                        && let Some(p) = peer_id_from_multiaddr(addr)
                    {
                        let list = direct_per_peer.entry(p).or_default();
                        if !list.contains(addr) {
                            list.push(addr.clone());
                        }
                    }
                }
                for (target, addrs) in &direct_per_peer {
                    dial_direct(swarm, *target, direct_candidates(*target, addrs.iter()));
                }
                for (target, addr) in &best_per_peer {
                    if addr_is_browser_direct(addr) {
                        continue; // dialed above
                    }
                    tracing::debug!("WebSyncClient: dial(PeerList) → {addr} (peer {target})");
                    if let Err(e) = swarm.dial(addr.clone()) {
                        tracing::warn!(
                            "WebSyncClient: dial(PeerList) of {addr} returned Err synchronously: {e}"
                        );
                    }
                }
            }
            PushResponse::Error { message } => {
                tracing::warn!("WebSyncClient: push error from {peer}: {message}");
            }
            PushResponse::Ok => {}
        },
        Event::OutboundFailure { peer, error, .. } => {
            tracing::warn!("WebSyncClient: push outbound to {peer} failed: {error}");
        }
        Event::InboundFailure { peer, error, .. } => {
            tracing::warn!("WebSyncClient: push inbound from {peer} failed: {error}");
        }
        Event::ResponseSent { .. } => {}
    }
}

/// Live connections per sync peer: `ConnectionId → is_relayed`. A peer can
/// hold a relay circuit and a direct (WebRTC-direct) connection at the same
/// time while the direct one comes up; the circuit is then closed (see
/// `handle_event`). Drives `WebSyncStatus::direct_peer_ids`.
type ConnPaths = HashMap<LibPeerId, HashMap<ConnectionId, bool>>;

/// How many direct addresses of one peer we dial from a single hint
/// (identify listen addrs, PeerList, cache). Bounds the work a peer's
/// self-reported address list can trigger.
const MAX_DIRECT_DIALS_PER_PEER: usize = 4;

/// `true` when `addr` routes through a relay circuit.
fn addr_is_circuit(addr: &Multiaddr) -> bool {
    addr.iter()
        .any(|p| matches!(p, libp2p::multiaddr::Protocol::P2pCircuit))
}

/// `true` for an address the browser can dial *directly*: WebRTC-direct
/// with a certhash (a native peer's browser listener) or a WebSocket, and
/// not through a circuit.
fn addr_is_browser_direct(addr: &Multiaddr) -> bool {
    use libp2p::multiaddr::Protocol;
    if addr_is_circuit(addr) {
        return false;
    }
    let webrtc = addr.iter().any(|p| matches!(p, Protocol::WebRTCDirect))
        && addr.iter().any(|p| matches!(p, Protocol::Certhash(_)));
    let ws = addr
        .iter()
        .any(|p| matches!(p, Protocol::Ws(_) | Protocol::Wss(_)));
    webrtc || ws
}

/// `true` when `peer` has at least one non-circuit connection.
fn has_direct(conn_paths: &ConnPaths, peer: &LibPeerId) -> bool {
    conn_paths
        .get(peer)
        .is_some_and(|c| c.values().any(|relayed| !relayed))
}

/// Append `/p2p/<peer>` unless `addr` already ends with it.
fn with_peer_suffix(addr: &Multiaddr, peer: LibPeerId) -> Multiaddr {
    use libp2p::multiaddr::Protocol;
    match addr.iter().last() {
        Some(Protocol::P2p(p)) if p == peer => addr.clone(),
        Some(Protocol::P2p(_)) => addr.clone(),
        _ => addr.clone().with(Protocol::P2p(peer)),
    }
}

/// Browser-dialable direct addresses of `peer` from `addrs` (identify
/// listen addrs, PeerList entries, cache), each carrying the `/p2p/<peer>`
/// suffix, deduplicated, at most [`MAX_DIRECT_DIALS_PER_PEER`].
fn direct_candidates<'a>(
    peer: LibPeerId,
    addrs: impl IntoIterator<Item = &'a Multiaddr>,
) -> Vec<Multiaddr> {
    let mut out: Vec<Multiaddr> = Vec::new();
    for addr in addrs.into_iter().filter(|a| addr_is_browser_direct(a)) {
        if out.len() >= MAX_DIRECT_DIALS_PER_PEER {
            break;
        }
        let full = with_peer_suffix(addr, peer);
        if peer_id_from_multiaddr(&full) == Some(peer) && !out.contains(&full) {
            out.push(full);
        }
    }
    out
}

/// Dial `peer` once over the given direct addresses. One dial with several
/// addresses races them and keeps only the first that connects, so this
/// opens at most one direct connection (native peers allow two connections
/// per peer, and a stale one from a reloaded page may still hold a slot).
/// `Always`: the peer may already be reachable through a relay circuit,
/// and the point is to add the direct path. Returns `true` if a dial
/// started.
fn dial_direct(swarm: &mut Swarm<WebBehaviour>, peer: LibPeerId, addrs: Vec<Multiaddr>) -> bool {
    use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
    if addrs.is_empty() {
        return false;
    }
    tracing::info!("WebSyncClient: dialing {peer} directly via {addrs:?}");
    let opts = DialOpts::peer_id(peer)
        .addresses(addrs)
        .condition(PeerCondition::Always)
        .build();
    match swarm.dial(opts) {
        Ok(()) => true,
        Err(e) => {
            tracing::debug!("WebSyncClient: direct dial of {peer} failed: {e}");
            false
        }
    }
}

/// Direct addresses the browser knows per peer (cache, `dial_peer`,
/// identify, PeerList), and the redial backoff for peers it has lost. This
/// is the only way back to a peer while the relay is down: there is no
/// relay to re-introduce it.
#[derive(Default)]
struct DirectBook {
    addrs: HashMap<LibPeerId, Vec<Multiaddr>>,
    /// Peer → (consecutive redials, next redial due, `Date.now()` ms).
    retry: HashMap<LibPeerId, (u32, f64)>,
}

/// Peers tracked by [`DirectBook`]; bounds what peers' self-reported
/// addresses can make the browser remember.
const MAX_DIRECT_BOOK_PEERS: usize = 64;
/// Direct redial backoff: 2 s doubling to a 30 s cap.
const DIRECT_RETRY_BASE_MS: f64 = 2_000.0;
const DIRECT_RETRY_MAX_MS: f64 = 30_000.0;

impl DirectBook {
    fn remember(&mut self, peer: LibPeerId, addrs: &[Multiaddr]) {
        if addrs.is_empty() {
            return;
        }
        if !self.addrs.contains_key(&peer) && self.addrs.len() >= MAX_DIRECT_BOOK_PEERS {
            return;
        }
        let list = self.addrs.entry(peer).or_default();
        for a in addrs {
            if !list.contains(a) {
                list.insert(0, a.clone());
            }
        }
        list.truncate(MAX_DIRECT_DIALS_PER_PEER);
    }

    /// A connection to `peer` is up: reset its backoff.
    fn connected(&mut self, peer: &LibPeerId) {
        self.retry.remove(peer);
    }

    /// Peers not in `connected` whose redial is due; advances their backoff.
    fn due(
        &mut self,
        connected: &HashSet<LibPeerId>,
        now: f64,
    ) -> Vec<(LibPeerId, Vec<Multiaddr>)> {
        let mut out = Vec::new();
        for (peer, addrs) in &self.addrs {
            if connected.contains(peer) {
                continue;
            }
            let (fails, next) = self.retry.get(peer).copied().unwrap_or((0, 0.0));
            if now < next {
                continue;
            }
            let delay =
                (DIRECT_RETRY_BASE_MS * 2f64.powi(fails.min(8) as i32)).min(DIRECT_RETRY_MAX_MS);
            self.retry
                .insert(*peer, (fails.saturating_add(1), now + delay));
            out.push((*peer, addrs.clone()));
        }
        out
    }
}

/// Extract the destination peer-id from a multiaddr.
///
/// We always want the **last** `/p2p/<id>` component, never the first.
/// For a direct multiaddr (`/ip4/.../tcp/.../p2p/<peer>`) there's only
/// one and it's the destination either way. For a circuit-relay
/// multiaddr (`/ip4/.../tcp/.../p2p/<relay>/p2p-circuit/p2p/<peer>`)
/// the FIRST `/p2p/` is the relay and the LAST is the actual target —
/// returning the first means treating every circuit address as if its
/// destination were the relay, which makes our "skip relay" filter
/// drop every circuit dial we get from the relay's PeerList. That
/// turned web→peer push into a no-op (db_v bumps fan out to 0
/// peers): the relay returned 9 addresses, the only ones that survived
/// the filter were the 3 direct QUIC ones, the browser has no QUIC
/// transport, all three failed with "Multiaddr is not supported", and
/// the engine never opened a connection to the destination peer.
fn peer_id_from_multiaddr(addr: &Multiaddr) -> Option<LibPeerId> {
    // `Multiaddr::iter()` is forward-only, so we walk it once and keep
    // the last `/p2p/<id>` we see.
    let mut last = None;
    for p in addr.iter() {
        if let libp2p::multiaddr::Protocol::P2p(id) = p {
            last = Some(id);
        }
    }
    last
}

async fn handle_snapshot_event(
    event: request_response::Event<SyncRequest, SyncResponse>,
    groups: &mut HashMap<String, WebGroupState>,
    swarm: &mut Swarm<WebBehaviour>,
) {
    use request_response::{Event, Message};
    match event {
        Event::Message {
            peer,
            message: Message::Request {
                request, channel, ..
            },
            ..
        } => {
            // Dispatch is per-message-topic: each variant resolves the
            // owning group first. An unknown topic is silently ignored
            // (Rule 2.8 — never reject; it may belong to another peer's
            // group). The active-rejection cheap-drop and HMAC-rejection
            // bookkeeping run against THAT group's `rejected_peers`.
            match request {
                SyncRequest::Push {
                    changeset,
                    topic,
                    hmac,
                } => {
                    let Some(group) = group_for_topic(groups, &topic) else {
                        tracing::debug!(
                            "WebSyncClient: dropping Push from {peer} — unknown topic, ignoring"
                        );
                        return;
                    };
                    if is_rejected(&group.rejected_peers, &peer) {
                        tracing::debug!(
                            "WebSyncClient: dropping Push from {peer} — active rejection backoff"
                        );
                        return;
                    }
                    if let Some(gk) = &group.group_key {
                        let verify = SyncRequest::Push {
                            changeset: changeset.clone(),
                            topic: topic.clone(),
                            hmac: None,
                        };
                        let bytes = match serde_json::to_vec(&verify) {
                            Ok(b) => b,
                            Err(_) => return,
                        };
                        let tag = match hmac {
                            Some(t) => t,
                            None => {
                                tracing::debug!(
                                    "WebSyncClient: dropping Push from {peer} — missing HMAC"
                                );
                                record_hmac_rejection(
                                    &mut group.rejected_peers,
                                    peer,
                                    "hmac_verify_failed",
                                );
                                return;
                            }
                        };
                        if !gk.verify(&bytes, &tag) {
                            tracing::debug!("WebSyncClient: dropping Push from {peer} — bad HMAC");
                            record_hmac_rejection(
                                &mut group.rejected_peers,
                                peer,
                                "hmac_verify_failed",
                            );
                            return;
                        }
                        group.rejected_peers.remove(&peer);
                    }

                    let _ = group.inbound_tx.send(changeset.clone());
                    // Ack only a committed apply (#122, mirroring native). On a
                    // failed apply the channel is dropped unanswered: the
                    // sender sees an outbound failure, keeps the push in its
                    // redelivery set and resends it — an ack here would make
                    // it forget a push that never landed.
                    // The push moves the sender's persisted catch-up cursor
                    // only when it directly follows it (see
                    // `push_advances_cursor`); otherwise the data is applied
                    // and the cursor is left for the next catch-up to move.
                    let peer_key = peer.to_string();
                    let cursor_key = match &group.store {
                        Some(store) => match store.get_peer_version(&peer_key).await {
                            Ok(cursor) => crate::web_sync_core::push_advances_cursor(
                                cursor,
                                changeset.db_version,
                            )
                            .then_some(peer_key.as_str()),
                            Err(e) => {
                                tracing::warn!(
                                    "WebSyncClient: peer_version read for {peer_key} failed: {e}"
                                );
                                None
                            }
                        },
                        None => None,
                    };
                    if apply_remote_changeset_inner(group, cursor_key, &changeset).await {
                        let _ = swarm
                            .behaviour_mut()
                            .snapshot
                            .send_response(channel, SyncResponse::PushAck);
                    } else {
                        tracing::warn!(
                            "WebSyncClient: push from {peer} (db_v={}) did not commit; \
                             leaving it un-acked so the sender redelivers it",
                            changeset.db_version
                        );
                        drop(channel);
                    }
                }
                // Real-network VersionVector handler. Verify HMAC + topic,
                // scan persisted shadow for changes the peer hasn't seen,
                // and respond with a `ChangesetResponse`. Mirrors the
                // loopback handler's logic — same store, same query — just
                // routed through libp2p's request_response instead of
                // re-using the Push channel.
                SyncRequest::VersionVector {
                    my_db_version: peer_db_version,
                    your_last_db_version: since,
                    site_id: peer_site,
                    topic: req_topic,
                    hmac,
                } => {
                    let Some(group) = group_for_topic(groups, &req_topic) else {
                        tracing::debug!(
                            "WebSyncClient: dropping VersionVector from {peer} — unknown topic, ignoring"
                        );
                        return;
                    };
                    if is_rejected(&group.rejected_peers, &peer) {
                        tracing::debug!(
                            "WebSyncClient: dropping VersionVector from {peer} — active rejection backoff"
                        );
                        return;
                    }
                    if let Some(gk) = &group.group_key {
                        let verify = SyncRequest::VersionVector {
                            my_db_version: peer_db_version,
                            your_last_db_version: since,
                            site_id: peer_site,
                            topic: req_topic.clone(),
                            hmac: None,
                        };
                        let bytes = match serde_json::to_vec(&verify) {
                            Ok(b) => b,
                            Err(_) => return,
                        };
                        let tag = match hmac {
                            Some(t) => t,
                            None => {
                                tracing::debug!(
                                    "WebSyncClient: dropping VersionVector from {peer} — missing HMAC"
                                );
                                record_hmac_rejection(
                                    &mut group.rejected_peers,
                                    peer,
                                    "hmac_verify_failed",
                                );
                                return;
                            }
                        };
                        if !gk.verify(&bytes, &tag) {
                            tracing::debug!(
                                "WebSyncClient: dropping VersionVector from {peer} — bad HMAC"
                            );
                            record_hmac_rejection(
                                &mut group.rejected_peers,
                                peer,
                                "hmac_verify_failed",
                            );
                            return;
                        }
                        group.rejected_peers.remove(&peer);
                    }

                    // Tombstoned rows expose only their tombstone — same view a
                    // native peer's user-table JOIN produces.
                    let changes: Vec<ColumnChange> = match &group.store {
                        Some(store) => match changes_since_core(
                            store.as_ref(),
                            &group.config,
                            since,
                            crate::web_store::now_secs(),
                        )
                        .await
                        {
                            Ok(c) => c,
                            Err(e) => {
                                tracing::warn!("WebSyncClient: catch-up scan failed: {e}");
                                Vec::new()
                            }
                        },
                        None => Vec::new(),
                    };
                    let my_db_version = *group.db_version.lock().await;
                    let mut resp = SyncResponse::ChangesetResponse {
                        changes,
                        my_db_version,
                        your_last_db_version: peer_db_version,
                        site_id: group.site_id,
                        topic: group.topic.clone(),
                        hmac: None,
                    };
                    if let Some(gk) = &group.group_key {
                        let unsigned = match &resp {
                            SyncResponse::ChangesetResponse {
                                changes,
                                my_db_version,
                                your_last_db_version,
                                site_id,
                                topic,
                                ..
                            } => SyncResponse::ChangesetResponse {
                                changes: changes.clone(),
                                my_db_version: *my_db_version,
                                your_last_db_version: *your_last_db_version,
                                site_id: *site_id,
                                topic: topic.clone(),
                                hmac: None,
                            },
                            _ => resp.clone(),
                        };
                        if let Ok(bytes) = serde_json::to_vec(&unsigned) {
                            let tag = gk.mac(&bytes);
                            if let SyncResponse::ChangesetResponse { ref mut hmac, .. } = resp {
                                *hmac = Some(tag);
                            }
                        }
                    }
                    let _ = swarm.behaviour_mut().snapshot.send_response(channel, resp);
                }
                SyncRequest::IdentityAnnounce { .. } => {
                    let _ = swarm
                        .behaviour_mut()
                        .snapshot
                        .send_response(channel, SyncResponse::IdentityAck);
                }
                SyncRequest::ReconcileDigest {
                    digest: remote_digest,
                    topic: req_topic,
                    hmac,
                } => {
                    // Convergence-digest exchange (#82). The digest is computed
                    // by the SAME shared fingerprint code the native engine
                    // uses (`crate::reconcile`), so converged here means
                    // *proven identical* with the native peer — which then
                    // marks this client reconcile-capable and stops both the
                    // periodic digest chatter and the redundant version-vector.
                    let Some(group) = group_for_topic(groups, &req_topic) else {
                        tracing::debug!(
                            "WebSyncClient: dropping ReconcileDigest from {peer} — unknown topic, ignoring"
                        );
                        return;
                    };
                    if is_rejected(&group.rejected_peers, &peer) {
                        tracing::debug!(
                            "WebSyncClient: dropping ReconcileDigest from {peer} — active rejection backoff"
                        );
                        return;
                    }
                    if let Some(gk) = &group.group_key {
                        let verify = SyncRequest::ReconcileDigest {
                            digest: remote_digest,
                            topic: req_topic.clone(),
                            hmac: None,
                        };
                        let bytes = match serde_json::to_vec(&verify) {
                            Ok(b) => b,
                            Err(_) => return,
                        };
                        let tag = match hmac {
                            Some(t) => t,
                            None => {
                                tracing::debug!(
                                    "WebSyncClient: dropping ReconcileDigest from {peer} — missing HMAC"
                                );
                                record_hmac_rejection(
                                    &mut group.rejected_peers,
                                    peer,
                                    "hmac_verify_failed",
                                );
                                return;
                            }
                        };
                        if !gk.verify(&bytes, &tag) {
                            tracing::debug!(
                                "WebSyncClient: dropping ReconcileDigest from {peer} — bad HMAC"
                            );
                            record_hmac_rejection(
                                &mut group.rejected_peers,
                                peer,
                                "hmac_verify_failed",
                            );
                            return;
                        }
                        group.rejected_peers.remove(&peer);
                    }

                    let local_digest = match &group.store {
                        Some(store) => {
                            match compute_store_digest(
                                store.as_ref(),
                                &group.config,
                                crate::web_store::now_secs(),
                            )
                            .await
                            {
                                Ok(d) => d,
                                Err(e) => {
                                    tracing::warn!("WebSyncClient: digest computation failed: {e}");
                                    return;
                                }
                            }
                        }
                        None => compute_store_digest(
                            &EphemeralStore,
                            &group.config,
                            crate::web_store::now_secs(),
                        )
                        .await
                        .unwrap_or([0u8; 32]),
                    };
                    let converged = local_digest == remote_digest;
                    tracing::debug!(
                        "WebSyncClient: ReconcileDigest from {peer} → converged={converged}"
                    );
                    let mut resp = SyncResponse::ReconcileResult {
                        converged,
                        digest: local_digest,
                        topic: group.topic.clone(),
                        hmac: None,
                    };
                    if let Some(gk) = &group.group_key
                        && let Ok(bytes) = serde_json::to_vec(&resp)
                    {
                        let tag = gk.mac(&bytes);
                        if let SyncResponse::ReconcileResult { ref mut hmac, .. } = resp {
                            *hmac = Some(tag);
                        }
                    }
                    let _ = swarm.behaviour_mut().snapshot.send_response(channel, resp);
                }
                SyncRequest::ReconcileRange {
                    entries,
                    site_id: remote_site,
                    topic: req_topic,
                    hmac,
                } => {
                    // Recursive range reconciliation (#82): drop converged
                    // ranges, split/itemize mismatching ones, apply cells the
                    // peer transferred — all via the shared `reconcile` core.
                    let Some(group) = group_for_topic(groups, &req_topic) else {
                        tracing::debug!(
                            "WebSyncClient: dropping ReconcileRange from {peer} — unknown topic, ignoring"
                        );
                        return;
                    };
                    if is_rejected(&group.rejected_peers, &peer) {
                        tracing::debug!(
                            "WebSyncClient: dropping ReconcileRange from {peer} — active rejection backoff"
                        );
                        return;
                    }
                    if let Some(gk) = &group.group_key {
                        let verify = SyncRequest::ReconcileRange {
                            entries: entries.clone(),
                            site_id: remote_site,
                            topic: req_topic.clone(),
                            hmac: None,
                        };
                        let bytes = match serde_json::to_vec(&verify) {
                            Ok(b) => b,
                            Err(_) => return,
                        };
                        let tag = match hmac {
                            Some(t) => t,
                            None => {
                                tracing::debug!(
                                    "WebSyncClient: dropping ReconcileRange from {peer} — missing HMAC"
                                );
                                record_hmac_rejection(
                                    &mut group.rejected_peers,
                                    peer,
                                    "hmac_verify_failed",
                                );
                                return;
                            }
                        };
                        if !gk.verify(&bytes, &tag) {
                            tracing::debug!(
                                "WebSyncClient: dropping ReconcileRange from {peer} — bad HMAC"
                            );
                            record_hmac_rejection(
                                &mut group.rejected_peers,
                                peer,
                                "hmac_verify_failed",
                            );
                            return;
                        }
                        group.rejected_peers.remove(&peer);
                    }

                    let step = match &group.store {
                        Some(store) => {
                            reconcile_range_step(
                                store.as_ref(),
                                &group.config,
                                &entries,
                                crate::web_store::now_secs(),
                            )
                            .await
                        }
                        None => {
                            reconcile_range_step(
                                &EphemeralStore,
                                &group.config,
                                &entries,
                                crate::web_store::now_secs(),
                            )
                            .await
                        }
                    };
                    let (reply, to_apply) = match step {
                        Ok(r) => r,
                        Err(e) => {
                            tracing::warn!("WebSyncClient: reconcile range step failed: {e}");
                            return;
                        }
                    };
                    if !to_apply.is_empty() {
                        // Reconcile transfers carry the originator's clocks —
                        // apply through the normal conflict path WITHOUT
                        // advancing the peer's catch-up cursor.
                        let cs = SyncChangeset {
                            site_id: remote_site,
                            db_version: 0,
                            changes: to_apply,
                        };
                        apply_remote_changeset_inner(group, None, &cs).await;
                    }
                    let mut resp = SyncResponse::ReconcileRangeResult {
                        entries: reply,
                        site_id: group.site_id,
                        topic: group.topic.clone(),
                        hmac: None,
                    };
                    if let Some(gk) = &group.group_key
                        && let Ok(bytes) = serde_json::to_vec(&resp)
                    {
                        let tag = gk.mac(&bytes);
                        if let SyncResponse::ReconcileRangeResult { ref mut hmac, .. } = resp {
                            *hmac = Some(tag);
                        }
                    }
                    let _ = swarm.behaviour_mut().snapshot.send_response(channel, resp);
                }
            }
        }
        // Real-network counterpart of the loopback ChangesetResponse
        // path. Without this, the catch-up data ships from the peer
        // and lands in the swarm event loop only to be dropped — see
        // issue #59. Mirrors the native engine's
        // `handle_changeset_response` (`engine/sync_handler.rs`):
        // verify topic, verify HMAC (against bytes that include the
        // actual `your_last_db_version`, not a placeholder — the
        // sender computed the tag over the real value), reconstruct a
        // SyncChangeset so the existing apply path is reused, and
        // call `apply_remote_changeset`. That function persists each
        // winning change, broadcasts on `resolved_tx`, and updates
        // `peer_versions[peer]` — no separate `set_peer_version` call
        // is needed here.
        Event::Message {
            peer,
            message: Message::Response { response, .. },
            ..
        } => match response {
            SyncResponse::ChangesetResponse {
                changes,
                my_db_version,
                your_last_db_version,
                site_id: peer_site_id,
                topic: peer_topic,
                hmac,
            } => {
                let Some(group) = group_for_topic(groups, &peer_topic) else {
                    tracing::debug!(
                        "WebSyncClient: dropping ChangesetResponse from {peer} — unknown topic, ignoring"
                    );
                    return;
                };
                if is_rejected(&group.rejected_peers, &peer) {
                    tracing::debug!(
                        "WebSyncClient: dropping ChangesetResponse from {peer} — active rejection backoff"
                    );
                    return;
                }
                if let Some(gk) = &group.group_key {
                    let verify = SyncResponse::ChangesetResponse {
                        changes: changes.clone(),
                        my_db_version,
                        your_last_db_version,
                        site_id: peer_site_id,
                        topic: peer_topic.clone(),
                        hmac: None,
                    };
                    let bytes = match serde_json::to_vec(&verify) {
                        Ok(b) => b,
                        Err(_) => return,
                    };
                    let tag = match hmac {
                        Some(t) => t,
                        None => {
                            tracing::debug!(
                                "WebSyncClient: dropping ChangesetResponse from {peer} — missing HMAC"
                            );
                            record_hmac_rejection(
                                &mut group.rejected_peers,
                                peer,
                                "hmac_verify_failed",
                            );
                            return;
                        }
                    };
                    if !gk.verify(&bytes, &tag) {
                        tracing::debug!(
                            "WebSyncClient: dropping ChangesetResponse from {peer} — bad HMAC"
                        );
                        record_hmac_rejection(
                            &mut group.rejected_peers,
                            peer,
                            "hmac_verify_failed",
                        );
                        return;
                    }
                    group.rejected_peers.remove(&peer);
                }
                tracing::info!(
                    "WebSyncClient: received ChangesetResponse from {peer} with {} changes (their db_version={my_db_version})",
                    changes.len()
                );
                // The Lamport max-bump against the peer's db_version
                // happens inside the apply, committed atomically with the
                // data (mirrors native sync_handler.rs:118-136 semantics).
                let changeset = SyncChangeset {
                    site_id: peer_site_id,
                    db_version: my_db_version,
                    changes,
                };
                let _ = group.inbound_tx.send(changeset.clone());
                // A failed apply already left the cursor in place (it is
                // persisted in the same batch), so the next catch-up
                // re-requests this range; nothing else to undo here.
                let _ = apply_remote_changeset(group, &peer, &changeset).await;
            }
            SyncResponse::PushAck
            | SyncResponse::IdentityAck
            | SyncResponse::ReconcileResult { .. }
            | SyncResponse::ReconcileRangeResult { .. } => {
                // Acknowledgements / reconcile results — nothing to apply here.
                // (Web never initiates reconcile, so these are not expected, but
                // it's harmless to ignore them.)
            }
        },
        Event::OutboundFailure { peer, error, .. } => {
            tracing::warn!("WebSyncClient: outbound to {peer} failed: {error}");
        }
        Event::InboundFailure { peer, error, .. } => {
            tracing::warn!("WebSyncClient: inbound from {peer} failed: {error}");
        }
        Event::ResponseSent { .. } => {}
    }
}

/// Conflict-resolve every column change against persisted shadow state.
/// Winners are persisted and emitted on `resolved_tx`. Losers are dropped.
///
/// Mirrors the native engine's `apply_remote_changeset` minus the table
/// data side — browser apps own that and apply via `subscribe_resolved`.
/// On ephemeral clients (no store), every change is treated as a winner
/// and emitted unchanged, since there is no local state to compare.
/// Swarm alias for [`apply_remote_changeset_inner`].
/// Returns whether the apply committed; see [`apply_remote_changeset_inner`].
async fn apply_remote_changeset(
    group: &WebGroupState,
    peer: &LibPeerId,
    changeset: &SyncChangeset,
) -> bool {
    apply_remote_changeset_inner(group, Some(&peer.to_string()), changeset).await
}

fn build_push_request(
    topic: &str,
    group_key: Option<&GroupKey>,
    changeset: SyncChangeset,
) -> SyncRequest {
    let mut req = SyncRequest::Push {
        changeset,
        topic: topic.to_string(),
        hmac: None,
    };
    if let Some(gk) = group_key {
        // Serialize with hmac=None, MAC the canonical bytes, then attach.
        // Mirrors the native engine — keeps the verification path identical.
        if let Ok(bytes) = serde_json::to_vec(&req) {
            let tag = gk.mac(&bytes);
            if let SyncRequest::Push { ref mut hmac, .. } = req {
                *hmac = Some(tag);
            }
        }
    }
    req
}

/// Generate 16 cryptographically random bytes for a fresh `site_id`.
///
/// The browser provides this via `crypto.getRandomValues`; getrandom 0.2
/// (with the `js` feature) and 0.3 (with `wasm_js` feature + cfg) both
/// route to it.
fn rand_site_id() -> [u8; 16] {
    let mut buf = [0u8; 16];
    getrandom::getrandom(&mut buf).expect("crypto.getRandomValues failed");
    buf
}
