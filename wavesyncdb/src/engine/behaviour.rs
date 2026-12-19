use std::time::Duration;

use libp2p::{
    autonat, connection_limits, dcutr, identify, mdns, ping, relay, rendezvous, request_response,
    swarm::behaviour::toggle::Toggle, upnp,
};
use libp2p_swarm_derive::NetworkBehaviour;

use super::auth_protocol::{
    AUTH_CHALLENGE_PROTOCOL, AUTH_RESULT_PROTOCOL, AuthChallengeCodec, AuthResultCodec,
};
use super::mailbox_protocol::{MAILBOX_PROTOCOL, MailboxCodec};
use super::pex_protocol::{PEX_PROTOCOL, PexCodec};
use super::push_protocol::{PUSH_PROTOCOL, PushCodec};
use super::snapshot_protocol::{SNAPSHOT_PROTOCOLS, SnapshotCodec};

// The derive matches on every field's ToSwarm event. `connection_limits`
// emits `Infallible`, so newer compilers (seen on 1.100) flag that generated
// arm as unreachable, and CI's `-D warnings` turns that into an error. An
// `allow` on the struct does not reach the generated impl, so the struct
// lives alone in this module and the allow covers exactly the derive output.
#[allow(unreachable_code)]
mod derived {
    use super::*;

    #[derive(NetworkBehaviour)]
    pub struct WaveSyncBehaviour {
        pub connection_limits: connection_limits::Behaviour,
        pub ping: ping::Behaviour,
        pub identify: identify::Behaviour,
        pub mdns: Toggle<mdns::tokio::Behaviour>,
        pub snapshot: request_response::Behaviour<SnapshotCodec>,
        pub push: request_response::Behaviour<PushCodec>,
        /// Relay-mailbox protocol (durable encrypted store-and-forward). Spoken
        /// only with the relay; a relay without the protocol fails the request
        /// with `UnsupportedProtocols`, handled gracefully.
        pub mailbox: request_response::Behaviour<MailboxCodec>,
        pub relay_client: relay::client::Behaviour,
        pub dcutr: dcutr::Behaviour,
        pub autonat: autonat::v2::client::Behaviour,
        pub rendezvous: rendezvous::client::Behaviour,
        pub auth: request_response::Behaviour<AuthChallengeCodec>,
        pub auth_result: request_response::Behaviour<AuthResultCodec>,
        /// UPnP / NAT-PMP port mapping. Asks the local gateway to forward
        /// our QUIC port so other peers can dial us directly without
        /// hole-punching. Free win on residential routers; silently no-ops
        /// on networks without UPnP/PCP support (CGNAT, enterprise, etc.).
        /// Disabled in tests via `Toggle::from(None)`.
        pub upnp: Toggle<upnp::tokio::Behaviour>,
        /// Opt-in AutoNAT v2 server (`with_autonat_server`): lets other
        /// peers test their reachability against us instead of only against
        /// the relay. Empty by default; installed right after the swarm is
        /// built, before any connection exists.
        pub autonat_server: Toggle<autonat::v2::server::Behaviour>,
        /// Peer exchange among group members (`/wavesync/pex/1.0.0`, see
        /// `engine::pex`). Additive: peers without it never negotiate it.
        pub pex: request_response::Behaviour<PexCodec>,
        /// Opt-in member relay (`with_member_relay`): a circuit relay v2
        /// server restricted to verified members of our groups. Empty by
        /// default; installed right after the swarm is built, before any
        /// connection exists. See `engine::member_relay`.
        pub relay_server: Toggle<relay::Behaviour>,
    }
}
pub use derived::{WaveSyncBehaviour, WaveSyncBehaviourEvent};

impl WaveSyncBehaviour {
    pub fn new(
        key: &libp2p::identity::Keypair,
        relay_client: relay::client::Behaviour,
        mdns_config: Option<mdns::Config>,
        keep_alive_interval: Duration,
    ) -> Self {
        let identify_behaviour = identify::Behaviour::new(
            identify::Config::new(
                crate::wire::IDENTIFY_PROTOCOL_VERSION.to_string(),
                key.public(),
            )
            // Push identify updates to peers when our listen addresses
            // change (network switch, AutoNAT confirms a new external,
            // circuit-relay reservation succeeds). Without this, the
            // relay's `peer_addresses` snapshot for this peer is whatever
            // identify happened to send at first connection — and stays
            // stale until reconnect. With it on, network changes propagate
            // within seconds, so FCM payloads always contain the peer's
            // current reachable set.
            .with_push_listen_addr_updates(true),
        );

        let ping_behaviour =
            ping::Behaviour::new(ping::Config::new().with_interval(keep_alive_interval));

        let peer_id = key.public().to_peer_id();

        // mDNS is disabled when `mdns_config` is `None`. This is the
        // builder-level / runtime opt-out path: apps that handle peer
        // discovery another way (e.g. a private rendezvous server) and
        // don't want to broadcast their presence on every LAN they touch
        // can pass `None` here. When `Some(_)`, behave as before — failure
        // to construct still falls back to `None` so the engine keeps
        // running on platforms without mDNS support.
        let mdns_behaviour = match mdns_config {
            Some(cfg) => match mdns::tokio::Behaviour::new(cfg, peer_id) {
                Ok(mdns) => Toggle::from(Some(mdns)),
                Err(e) => {
                    tracing::warn!("mDNS unavailable: {e}");
                    Toggle::from(None)
                }
            },
            None => Toggle::from(None),
        };

        let dcutr_behaviour = dcutr::Behaviour::new(peer_id);

        // UPnP/NAT-PMP port mapping. The libp2p behaviour queries the
        // default gateway via SSDP (UPnP) and adds any successfully-mapped
        // port to the swarm's external addresses, which Identify then
        // propagates to peers. Failure to find a gateway or map a port is
        // silent — UPnP doesn't help CGNAT (the carrier's gateway isn't
        // ours to control) but does help the home-network case where
        // residential routers happily forward an inbound UDP port.
        let upnp_behaviour = Toggle::from(Some(upnp::tokio::Behaviour::default()));

        let autonat_behaviour = autonat::v2::client::Behaviour::default();

        let rendezvous_behaviour = rendezvous::client::Behaviour::new(key.clone());

        let snapshot_behaviour = request_response::Behaviour::new(
            // Advertise the whole ladder (newest first) so request-response
            // negotiates the best common rung with each peer.
            SNAPSHOT_PROTOCOLS
                .iter()
                .map(|p| (p.clone(), request_response::ProtocolSupport::Full)),
            request_response::Config::default().with_request_timeout(Duration::from_secs(30)),
        );

        let push_behaviour = request_response::Behaviour::new(
            [(PUSH_PROTOCOL, request_response::ProtocolSupport::Full)],
            request_response::Config::default(),
        );

        let mailbox_behaviour = request_response::Behaviour::new(
            [(MAILBOX_PROTOCOL, request_response::ProtocolSupport::Full)],
            request_response::Config::default(),
        );

        let auth_behaviour = request_response::Behaviour::new(
            [(
                AUTH_CHALLENGE_PROTOCOL,
                request_response::ProtocolSupport::Full,
            )],
            request_response::Config::default(),
        );

        let auth_result_behaviour = request_response::Behaviour::new(
            [(
                AUTH_RESULT_PROTOCOL,
                request_response::ProtocolSupport::Full,
            )],
            request_response::Config::default(),
        );

        // Up to 2 simultaneous connections per peer.
        //
        // Why 2: DCUtR upgrades by dialing a *direct* connection to the same
        // peer while the circuit-relay one is still alive, then migrating
        // traffic to the direct connection and closing the relay one. With
        // max=1, libp2p's connection_limits behaviour rejects the upgrade
        // dial — DCUtR can never complete and sync is permanently stuck on
        // the relay path.
        //
        // Why this is safe now (it wasn't with TCP+QUIC enabled): when both
        // TCP and QUIC were active, every relay dial succeeded twice
        // (once per protocol), giving us two relay connections that
        // confused the relay-client behaviour and broke circuit-relay dials
        // with "Response from behaviour was canceled: oneshot canceled" on
        // cellular. With QUIC-only there's exactly one connection per peer,
        // so the second slot is reserved for a DCUtR-upgraded direct
        // connection without contention.
        let conn_limits = connection_limits::ConnectionLimits::default()
            .with_max_established_per_peer(Some(2))
            .with_max_pending_outgoing(Some(10));

        Self {
            connection_limits: connection_limits::Behaviour::new(conn_limits),
            ping: ping_behaviour,
            identify: identify_behaviour,
            mdns: mdns_behaviour,
            snapshot: snapshot_behaviour,
            push: push_behaviour,
            mailbox: mailbox_behaviour,
            relay_client,
            dcutr: dcutr_behaviour,
            autonat: autonat_behaviour,
            rendezvous: rendezvous_behaviour,
            auth: auth_behaviour,
            auth_result: auth_result_behaviour,
            upnp: upnp_behaviour,
            autonat_server: Toggle::from(None),
            relay_server: Toggle::from(None),
            pex: request_response::Behaviour::new(
                [(PEX_PROTOCOL, request_response::ProtocolSupport::Full)],
                request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
            ),
        }
    }
}
