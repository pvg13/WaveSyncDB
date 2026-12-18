//! Regression tests for #118: the managed-relay auth handshake must only be
//! answered for the configured relay.
//!
//! The auth challenge protocol is registered with `ProtocolSupport::Full`, so
//! any peer that can open a stream to us (mDNS on the LAN, a bootstrap peer,
//! anyone dialing in through a relay circuit) can send an `AuthChallenge`.
//! Answering it hands out the managed-relay API key in plaintext plus our
//! signature over a nonce the requester picked. These tests drive a real
//! engine with a bare libp2p peer speaking only the auth protocol.

use std::time::Duration;

use libp2p::futures::StreamExt;
use libp2p::request_response::{self, OutboundFailure, ProtocolSupport};
use libp2p::swarm::SwarmEvent;
use libp2p::{Multiaddr, PeerId, Swarm, SwarmBuilder};

use super::auth_protocol::{AUTH_CHALLENGE_PROTOCOL, AuthChallenge, AuthChallengeCodec};
use crate::{WaveSyncDb, WaveSyncDbBuilder};

const API_KEY: &str = "wsc_test_secret_118";

type AuthBehaviour = request_response::Behaviour<AuthChallengeCodec>;

/// A bare peer that speaks only the auth challenge protocol, listening on
/// loopback QUIC. Returns the swarm and its full `/p2p/`-suffixed address.
async fn auth_peer() -> (Swarm<AuthBehaviour>, Multiaddr) {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_quic()
        .with_behaviour(|_| {
            request_response::Behaviour::with_codec(
                AuthChallengeCodec,
                [(AUTH_CHALLENGE_PROTOCOL, ProtocolSupport::Full)],
                request_response::Config::default(),
            )
        })
        .expect("behaviour")
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(30)))
        .build();
    swarm
        .listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap())
        .expect("listen");
    let addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
            break address;
        }
    };
    let peer_id = *swarm.local_peer_id();
    (swarm, addr.with_p2p(peer_id).unwrap())
}

async fn engine(relay_addr: &Multiaddr, bootstrap: Option<&Multiaddr>) -> WaveSyncDb {
    let path = std::env::temp_dir().join(format!(
        "wavesync_auth_guard_{}.db",
        uuid::Uuid::new_v4().simple()
    ));
    let mut b = WaveSyncDbBuilder::new(
        &format!("sqlite:{}?mode=rwc", path.display()),
        "auth-guard-118",
    )
    .with_mdns_enabled(false)
    .managed_relay(&relay_addr.to_string(), API_KEY);
    if let Some(addr) = bootstrap {
        b = b.with_bootstrap_peer(&addr.to_string());
    }
    b.build().await.expect("build engine")
}

/// What a challenger got back for one `AuthChallenge`.
#[derive(Debug)]
enum Outcome {
    /// The engine answered — carries the leaked API key.
    Answered(String),
    /// The engine refused (stream closed without a response).
    Refused(OutboundFailure),
}

/// Wait for the engine to connect to `swarm`, send it one challenge, and
/// report what came back.
async fn challenge_engine(swarm: &mut Swarm<AuthBehaviour>) -> Outcome {
    let mut sent_to: Option<PeerId> = None;
    loop {
        match swarm.select_next_some().await {
            SwarmEvent::ConnectionEstablished { peer_id, .. } if sent_to.is_none() => {
                swarm
                    .behaviour_mut()
                    .send_request(&peer_id, AuthChallenge { nonce: [7u8; 32] });
                sent_to = Some(peer_id);
            }
            SwarmEvent::Behaviour(request_response::Event::Message {
                message: request_response::Message::Response { response, .. },
                ..
            }) => return Outcome::Answered(response.api_key),
            SwarmEvent::Behaviour(request_response::Event::OutboundFailure { error, .. }) => {
                return Outcome::Refused(error);
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn auth_challenge_from_non_relay_peer_is_not_answered() {
    // The configured relay is a different, unreachable identity: the
    // challenger is just some peer the engine happens to be connected to.
    let relay_id = PeerId::random();
    let relay_addr: Multiaddr = format!("/ip4/127.0.0.1/udp/9/quic-v1/p2p/{relay_id}")
        .parse()
        .unwrap();

    let (mut attacker, attacker_addr) = auth_peer().await;
    let _db = engine(&relay_addr, Some(&attacker_addr)).await;

    let outcome = tokio::time::timeout(Duration::from_secs(20), challenge_engine(&mut attacker))
        .await
        .expect("engine never connected or never closed the challenge stream");

    match outcome {
        Outcome::Answered(key) => {
            panic!("non-relay peer received an auth response (api_key leaked: {key:?})")
        }
        Outcome::Refused(_) => {}
    }
}

#[tokio::test]
async fn auth_challenge_from_configured_relay_is_answered() {
    // Positive control: the same challenger, now configured as the relay,
    // must still get the key — the guard must not break managed-relay auth.
    let (mut relay, relay_addr) = auth_peer().await;
    let _db = engine(&relay_addr, None).await;

    let outcome = tokio::time::timeout(Duration::from_secs(20), challenge_engine(&mut relay))
        .await
        .expect("engine never connected to the configured relay");

    match outcome {
        Outcome::Answered(key) => assert_eq!(key, API_KEY),
        Outcome::Refused(e) => panic!("configured relay was refused: {e:?}"),
    }
}

#[test]
fn is_configured_relay_matches_only_the_relay_identity() {
    let relay_id = PeerId::random();
    let other = PeerId::random();
    let addr: Multiaddr = format!("/dns4/relay.example/tcp/4001/p2p/{relay_id}")
        .parse()
        .unwrap();
    assert!(super::is_configured_relay(Some(&addr), relay_id));
    assert!(!super::is_configured_relay(Some(&addr), other));
    // No relay configured, or one without a pinned identity: nobody qualifies.
    assert!(!super::is_configured_relay(None, relay_id));
    let unpinned: Multiaddr = "/dns4/relay.example/tcp/4001".parse().unwrap();
    assert!(!super::is_configured_relay(Some(&unpinned), relay_id));
}
