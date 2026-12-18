use std::time::Duration;

use libp2p::{
    Multiaddr, PeerId, Swarm, SwarmBuilder, futures::StreamExt, noise, rendezvous,
    swarm::SwarmEvent, tcp, yamux,
};

/// Built exactly as `main.rs` builds the relay's rendezvous behaviour.
fn server_behaviour() -> super::Behaviour {
    super::Behaviour::new(super::Config::default().with_min_ttl(120))
}

fn client_swarm() -> Swarm<rendezvous::client::Behaviour> {
    SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|key| rendezvous::client::Behaviour::new(key.clone()))
        .unwrap()
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build()
}

/// Spawn the rendezvous server on loopback; returns its peer id + addr.
async fn spawn_server() -> (PeerId, Multiaddr) {
    let mut server = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|_| server_behaviour())
        .unwrap()
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    server
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    let addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
            break address;
        }
    };
    let id = *server.local_peer_id();
    tokio::spawn(async move {
        loop {
            server.select_next_some().await;
        }
    });
    (id, addr)
}

async fn connect(
    swarm: &mut Swarm<rendezvous::client::Behaviour>,
    server: PeerId,
    addr: &Multiaddr,
) {
    swarm.dial(addr.clone()).unwrap();
    loop {
        if let SwarmEvent::ConnectionEstablished { peer_id, .. } = swarm.select_next_some().await
            && peer_id == server
        {
            return;
        }
    }
}

/// Register `client` under `ns` and wait for the server's ack.
async fn register(
    client: &mut Swarm<rendezvous::client::Behaviour>,
    server: PeerId,
    addr: &Multiaddr,
    ns: &str,
) {
    client.add_external_address("/ip4/127.0.0.1/tcp/45678".parse().unwrap());
    connect(client, server, addr).await;
    client
        .behaviour_mut()
        .register(rendezvous::Namespace::new(ns.into()).unwrap(), server, None)
        .unwrap();
    loop {
        match client.select_next_some().await {
            SwarmEvent::Behaviour(rendezvous::client::Event::Registered { .. }) => return,
            SwarmEvent::Behaviour(rendezvous::client::Event::RegisterFailed { error, .. }) => {
                panic!("registration failed: {error:?}")
            }
            _ => {}
        }
    }
}

/// Issue one Discover and return the namespaces it yielded (Err = the
/// server's error code).
async fn discover(
    client: &mut Swarm<rendezvous::client::Behaviour>,
    server: PeerId,
    ns: Option<&str>,
) -> Result<Vec<String>, rendezvous::ErrorCode> {
    client.behaviour_mut().discover(
        ns.map(|n| rendezvous::Namespace::new(n.into()).unwrap()),
        None,
        None,
        server,
    );
    loop {
        match client.select_next_some().await {
            SwarmEvent::Behaviour(rendezvous::client::Event::Discovered {
                registrations, ..
            }) => {
                return Ok(registrations
                    .iter()
                    .map(|r| r.namespace.to_string())
                    .collect());
            }
            SwarmEvent::Behaviour(rendezvous::client::Event::DiscoverFailed { error, .. }) => {
                return Err(error);
            }
            _ => {}
        }
    }
}

/// Issue #124: a namespace-less Discover must not enumerate other groups'
/// rendezvous namespaces (= their derived topics), while a namespaced
/// Discover — the only form real clients send — keeps working.
#[tokio::test]
async fn namespaceless_discover_does_not_enumerate_topics() {
    let secret_ns = format!("wavesync2-{}", "ab".repeat(32));
    let (server, addr) = spawn_server().await;

    let other_ns = format!("wavesync2-{}", "cd".repeat(32));
    let mut member = client_swarm();
    let mut other_member = client_swarm();
    let mut stranger = client_swarm();
    let test = async {
        register(&mut member, server, &addr, &secret_ns).await;
        register(&mut other_member, server, &addr, &other_ns).await;
        // Keep the members' swarms polled so their connections stay healthy.
        for mut m in [member, other_member] {
            tokio::spawn(async move {
                loop {
                    m.select_next_some().await;
                }
            });
        }

        connect(&mut stranger, server, &addr).await;
        let all = discover(&mut stranger, server, None).await;
        let leaked = all
            .as_ref()
            .map(|v| v.contains(&secret_ns))
            .unwrap_or(false);
        assert!(
            !leaked,
            "namespace-less Discover enumerated a group's topic: {all:?}"
        );
        assert_eq!(all, Err(rendezvous::ErrorCode::InvalidNamespace));

        // Legit form still works, and stays scoped to its own namespace: a
        // member of the group (who knows the namespace) discovers exactly
        // that group's registration — through the stock libp2p client, which
        // also pins wire compatibility with real clients.
        let named = discover(&mut stranger, server, Some(&secret_ns)).await;
        assert_eq!(named, Ok(vec![secret_ns.clone()]));
        let named = discover(&mut stranger, server, Some(&other_ns)).await;
        assert_eq!(named, Ok(vec![other_ns.clone()]));
    };
    tokio::time::timeout(Duration::from_secs(20), test)
        .await
        .expect("test timed out");
}
