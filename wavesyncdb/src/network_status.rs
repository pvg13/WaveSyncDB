//! Network status types exposed to application developers.
//!
//! These types provide a snapshot of the P2P engine's internal state without
//! leaking any libp2p types. The engine is the sole writer of [`NetworkStatus`];
//! consumers get read-only snapshots via [`WaveSyncDb::network_status()`](crate::WaveSyncDb::network_status).

use serde::{Deserialize, Serialize};
use std::fmt;

/// Opaque peer identifier (wraps libp2p PeerId string).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PeerId(pub String);

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Information about a connected peer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    /// Opaque peer identifier.
    pub peer_id: PeerId,
    /// Multiaddr as a string.
    pub address: String,
    /// Last-known db_version from this peer (`None` if no sync yet).
    pub db_version: Option<u64>,
    /// Whether this peer was configured as a bootstrap peer.
    pub is_bootstrap: bool,
    /// Whether this peer is a group member (same topic/passphrase).
    /// Starts `false` and flips to `true` after a successful HMAC-verified exchange.
    pub is_group_member: bool,
    /// Application-defined identity announced by this peer (ephemeral, session-scoped).
    pub app_id: Option<String>,
    /// Whether the current connection to this peer is carried by the relay
    /// server (a circuit-relay path) rather than a direct one. `true` means the
    /// relay is on the data path for this peer (it costs relay bandwidth);
    /// `false` means a direct path is in use. Flips to `false` once a DCUtR
    /// hole-punch upgrades the connection to direct.
    pub via_relay: bool,
    /// Wire bytes received from this peer over its lifetime in the engine's
    /// per-peer health store (relay + direct combined). `#[serde(default)]` so
    /// a snapshot captured before this field existed still deserializes.
    /// HMAC-covered message bodies; see [`diagnostics::Snapshot`] byte totals for
    /// what is and isn't counted.
    #[serde(default)]
    pub bytes_in: u64,
    /// Wire bytes sent to this peer over its lifetime in the health store.
    /// HMAC-covered message bodies; see [`diagnostics::Snapshot`] byte totals for
    /// what is and isn't counted.
    #[serde(default)]
    pub bytes_out: u64,
    /// Most recent time this peer's data was applied. See
    /// [`crate::diagnostics::PeerHealthStore::stamp_synced`] for the
    /// authoritative list of triggers — do not duplicate it here, it has
    /// drifted before. `None` if nothing has synced with this peer yet.
    #[serde(default)]
    pub last_synced_at_ms: Option<u64>,
    /// Most recent time a reconcile digest (#82) proved this peer's database
    /// byte-identical to ours. `None` if never proven convergent.
    #[serde(default)]
    pub last_converged_at_ms: Option<u64>,
    /// Round-trip time (milliseconds) of the last catch-up (version-vector)
    /// exchange with this peer. `None` if no round trip has completed yet.
    #[serde(default)]
    pub sync_rtt_ms: Option<u64>,
    /// Local changesets awaiting this peer's delivery confirmation (#88):
    /// pending pushes across all shared groups it has not acked and is not
    /// proven converged past. Steady state is 0; a value that grows while
    /// the peer stays connected means confirmed delivery to it has silently
    /// stalled (the reconcile backstop still converges it eventually).
    #[serde(default)]
    pub unacked_pushes: u64,
    /// Age (milliseconds) of the oldest changeset in `unacked_pushes` — the
    /// per-peer "acked-cursor age" (#88). `None` when nothing is awaiting
    /// this peer's ack.
    #[serde(default)]
    pub oldest_unacked_push_age_ms: Option<u64>,
}

/// Relay connection status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RelayStatus {
    /// No relay server configured.
    Disabled,
    /// Connecting to relay server.
    Connecting,
    /// TCP/QUIC connection established with relay peer.
    Connected,
    /// Listening on a relay circuit (reservation accepted).
    Listening,
}

/// NAT detection status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NatStatus {
    /// NAT status not yet determined.
    Unknown,
    /// Public address detected.
    Public,
    /// Behind NAT.
    Private,
}

/// Snapshot of the full network state.
///
/// Obtained via [`WaveSyncDb::network_status()`](crate::WaveSyncDb::network_status).
/// The engine is the sole writer; reads are cheap (RwLock).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkStatus {
    /// This node's peer ID.
    pub local_peer_id: PeerId,
    /// All currently connected peers.
    pub connected_peers: Vec<PeerInfo>,
    /// The sync topic (effective, after PSK derivation).
    pub topic: String,
    /// Relay connection status.
    pub relay_status: RelayStatus,
    /// Detected NAT status.
    pub nat_status: NatStatus,
    /// Whether we have an active rendezvous registration.
    pub rendezvous_registered: bool,
    /// Whether push token has been registered with the relay.
    pub push_registered: bool,
    /// Current local db_version.
    pub local_db_version: u64,
    /// Whether the schema registry is ready.
    pub registry_ready: bool,
    /// Full dial addresses (`…/webrtc-direct/certhash/…/p2p/<id>`) of the
    /// opt-in browser listener, one per bound interface. Empty unless the
    /// node was built with `with_browser_listener` (feature
    /// `browser-listener`). Hand these to browser peers (invite, bootstrap)
    /// so they can connect without a relay.
    #[serde(default)]
    pub browser_listen_addrs: Vec<String>,
    /// Every relay the engine is using or trying to use: the primary first
    /// (its state is also [`Self::relay_status`]), then the secondary relays
    /// it holds reservations on with `with_max_active_relays` (multi-homing).
    /// Empty when no relay is configured.
    #[serde(default)]
    pub relays: Vec<RelayInfo>,
    /// This node's direct (non-circuit) addresses: the concrete addresses it
    /// listens on plus any confirmed external ones (UPnP, AutoNAT), each
    /// ending in `/p2p/<local peer id>`. Not ranked; see
    /// [`WaveSyncDb::connection_hints`](crate::WaveSyncDb::connection_hints)
    /// for a ranked, shareable form.
    #[serde(default)]
    pub listen_addrs: Vec<String>,
}

/// State of one configured relay (see [`NetworkStatus::relays`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayInfo {
    /// The relay's multiaddr as configured (with its `/p2p/` id).
    pub address: String,
    /// Connection state. A secondary that is not connected reports
    /// `Connecting` (it is redialed with backoff).
    pub status: RelayStatus,
    /// `true` for the primary relay: the one used for the mailbox and for
    /// write notifications (push wakes).
    pub primary: bool,
}

impl NetworkStatus {
    /// Returns only peers that are group members (same topic/passphrase).
    pub fn group_peers(&self) -> Vec<&PeerInfo> {
        self.connected_peers
            .iter()
            .filter(|p| p.is_group_member)
            .collect()
    }

    /// Number of group peers.
    pub fn group_peer_count(&self) -> usize {
        self.connected_peers
            .iter()
            .filter(|p| p.is_group_member)
            .count()
    }

    /// Total number of connected peers (including non-group).
    pub fn connected_peer_count(&self) -> usize {
        self.connected_peers.len()
    }

    /// Number of currently-connected peers whose path is carried by the relay
    /// (no direct connection). A non-zero value means the relay is on the data
    /// path — the "closer-peer-first" goal wants this to trend to zero as DCUtR
    /// upgrades connections to direct.
    pub fn relayed_peer_count(&self) -> usize {
        self.connected_peers.iter().filter(|p| p.via_relay).count()
    }
}

impl Default for NetworkStatus {
    fn default() -> Self {
        Self {
            local_peer_id: PeerId(String::new()),
            connected_peers: Vec::new(),
            topic: String::new(),
            relay_status: RelayStatus::Disabled,
            nat_status: NatStatus::Unknown,
            rendezvous_registered: false,
            push_registered: false,
            local_db_version: 0,
            registry_ready: false,
            browser_listen_addrs: Vec::new(),
            relays: Vec::new(),
            listen_addrs: Vec::new(),
        }
    }
}

/// Events emitted when network state changes.
///
/// Subscribe via [`WaveSyncDb::network_event_rx()`](crate::WaveSyncDb::network_event_rx).
#[derive(Debug, Clone)]
pub enum NetworkEvent {
    /// A new peer connected.
    PeerConnected(PeerInfo),
    /// A peer disconnected.
    PeerDisconnected(PeerId),
    /// A peer was rejected (topic/passphrase mismatch).
    PeerRejected(PeerId),
    /// A peer was verified via successful HMAC exchange.
    PeerVerified(PeerId),
    /// A peer announced its application-level identity.
    PeerIdentityReceived { peer_id: PeerId, app_id: String },
    /// Relay connection status changed.
    RelayStatusChanged(RelayStatus),
    /// NAT detection status changed.
    NatStatusChanged(NatStatus),
    /// Rendezvous registration status changed.
    RendezvousStatusChanged { registered: bool },
    /// Version vector sync completed with a peer.
    PeerSynced { peer_id: PeerId, db_version: u64 },
    /// A relay-mailbox drain for `topic` completed: every retained entry
    /// after the local cursor was fetched, decrypted, and applied (`entries`
    /// = how many). Fired after the cursor persists. This is a completion
    /// signal in its own right — in the both-peers-offline scenario no
    /// `PeerSynced` can ever fire (there is no reachable peer), yet the
    /// woken device already holds every change the writer durably appended.
    /// A push wake shortly after a process suspension also replays the
    /// counts of entries drained since that suspension (the engine may have
    /// drained them before the wake's caller subscribed), so the same
    /// entries can be reported twice.
    MailboxDrained { topic: String, entries: u64 },
    /// A reconcile-digest exchange (#82) *proved* this peer holds data identical
    /// to ours for the given group — full convergence, not just matching
    /// `db_version` height. The signal an app/operator can trust to say "this
    /// peer is fully in sync".
    PeerConverged { peer_id: PeerId, topic: String },
    /// A connected peer does not speak our sync protocol version — its
    /// request-response substream negotiation reported the protocol
    /// unsupported. The peer is reachable at the transport level but runs an
    /// incompatible WaveSyncDB build, so no data will sync with it until the
    /// versions match. Surfaced (rather than failing silently) so a stalled
    /// rolling upgrade is diagnosable. `our_protocol` is the local snapshot
    /// protocol id the peer rejected.
    PeerProtocolMismatch {
        peer_id: PeerId,
        our_protocol: String,
    },
    /// Local persistent state is loaded — the database is queryable
    /// independently of any peer connectivity. Fired **before**
    /// [`Self::EngineStarted`] so subscribers that only care about
    /// "can I read my data now?" don't have to wait for swarm setup.
    ///
    /// This is the symmetric native counterpart of
    /// `WebSyncStatus.local_ready` in browser builds — UIs that
    /// subscribe to network events should render local content on this
    /// signal rather than gating on the first `PeerConnected` /
    /// `PeerSynced`.
    LocalDataReady,
    /// Engine has started and initial network status is available.
    EngineStarted,
    /// Engine failed with an error or panic.
    EngineFailed { reason: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_id_display() {
        let id = PeerId("12D3KooWTest".to_string());
        assert_eq!(format!("{id}"), "12D3KooWTest");
    }

    #[test]
    fn test_network_status_default() {
        let status = NetworkStatus::default();
        assert_eq!(status.connected_peer_count(), 0);
        assert_eq!(status.group_peer_count(), 0);
        assert!(status.group_peers().is_empty());
        assert_eq!(status.relay_status, RelayStatus::Disabled);
        assert_eq!(status.nat_status, NatStatus::Unknown);
    }

    #[test]
    fn test_group_peer_filtering() {
        let status = NetworkStatus {
            connected_peers: vec![
                PeerInfo {
                    peer_id: PeerId("a".into()),
                    address: "/ip4/1.2.3.4".into(),
                    db_version: Some(5),
                    is_bootstrap: false,
                    is_group_member: true,
                    app_id: None,
                    via_relay: false,
                    bytes_in: 0,
                    bytes_out: 0,
                    last_synced_at_ms: None,
                    last_converged_at_ms: None,
                    sync_rtt_ms: None,
                    unacked_pushes: 0,
                    oldest_unacked_push_age_ms: None,
                },
                PeerInfo {
                    peer_id: PeerId("b".into()),
                    address: "/ip4/5.6.7.8".into(),
                    db_version: None,
                    is_bootstrap: false,
                    is_group_member: false,
                    app_id: None,
                    via_relay: false,
                    bytes_in: 0,
                    bytes_out: 0,
                    last_synced_at_ms: None,
                    last_converged_at_ms: None,
                    sync_rtt_ms: None,
                    unacked_pushes: 0,
                    oldest_unacked_push_age_ms: None,
                },
                PeerInfo {
                    peer_id: PeerId("c".into()),
                    address: "/ip4/9.10.11.12".into(),
                    db_version: Some(10),
                    is_bootstrap: true,
                    is_group_member: true,
                    app_id: None,
                    via_relay: false,
                    bytes_in: 0,
                    bytes_out: 0,
                    last_synced_at_ms: None,
                    last_converged_at_ms: None,
                    sync_rtt_ms: None,
                    unacked_pushes: 0,
                    oldest_unacked_push_age_ms: None,
                },
            ],
            ..Default::default()
        };
        assert_eq!(status.connected_peer_count(), 3);
        assert_eq!(status.group_peer_count(), 2);
        let group = status.group_peers();
        assert_eq!(group.len(), 2);
        assert_eq!(group[0].peer_id, PeerId("a".into()));
        assert_eq!(group[1].peer_id, PeerId("c".into()));
    }

    #[test]
    fn test_peer_id_serde_roundtrip() {
        let id = PeerId("12D3KooWTest".to_string());
        let json = serde_json::to_string(&id).unwrap();
        let back: PeerId = serde_json::from_str(&json).unwrap();
        assert_eq!(id, back);
    }

    #[test]
    fn test_network_status_serde_roundtrip() {
        let status = NetworkStatus {
            local_peer_id: PeerId("local".into()),
            connected_peers: vec![PeerInfo {
                peer_id: PeerId("remote".into()),
                address: "/ip4/1.2.3.4/tcp/1234".into(),
                db_version: Some(42),
                is_bootstrap: false,
                is_group_member: true,
                app_id: None,
                via_relay: false,
                bytes_in: 0,
                bytes_out: 0,
                last_synced_at_ms: None,
                last_converged_at_ms: None,
                sync_rtt_ms: None,
                unacked_pushes: 0,
                oldest_unacked_push_age_ms: None,
            }],
            topic: "my-topic".into(),
            relay_status: RelayStatus::Connected,
            nat_status: NatStatus::Private,
            rendezvous_registered: true,
            push_registered: false,
            local_db_version: 100,
            registry_ready: true,
            browser_listen_addrs: Vec::new(),
            relays: Vec::new(),
            listen_addrs: Vec::new(),
        };
        let json = serde_json::to_string(&status).unwrap();
        let back: NetworkStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(back.local_peer_id, status.local_peer_id);
        assert_eq!(back.connected_peer_count(), 1);
        assert_eq!(back.relay_status, RelayStatus::Connected);
        assert_eq!(back.nat_status, NatStatus::Private);
    }

    #[test]
    fn test_relay_status_variants() {
        assert_ne!(RelayStatus::Disabled, RelayStatus::Connecting);
        assert_ne!(RelayStatus::Connected, RelayStatus::Listening);
    }

    #[test]
    fn test_nat_status_variants() {
        assert_ne!(NatStatus::Unknown, NatStatus::Public);
        assert_ne!(NatStatus::Public, NatStatus::Private);
    }
}
