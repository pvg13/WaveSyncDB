//! Rendezvous server (`/rendezvous/1.0.0`) that refuses to enumerate
//! namespaces.
//!
//! # Why this is not `libp2p::rendezvous::server::Behaviour`
//!
//! The stock server answers a `Discover` that carries **no namespace** with
//! the registrations of *every* namespace (libp2p-rendezvous 0.17.1,
//! `Registrations::get`: `None => Some(registration_id)`). On this relay the
//! rendezvous namespace IS the group's derived topic (`wavesync2-<hex>`) —
//! the same string the mailbox and push handlers key on — and those handlers
//! treat it as a capability: you can only name a group's mailbox or push set
//! if you could derive its topic from the group key. A single namespace-less
//! Discover handed that capability for every active group to any anonymous
//! client (issue #124).
//!
//! The stock behaviour answers the request inside its own `poll` before the
//! swarm ever sees an event, and its request type, codec and handler events
//! are all crate-private, so neither wrapping the behaviour nor intercepting
//! its events can stop the reply. This module is therefore a copy of the
//! upstream server, adapted from libp2p-rendezvous 0.17.1 (`src/server.rs`,
//! Copyright 2021 COMIT Network, MIT — see `codec.rs` for the full notice),
//! with exactly one behavioural change: a `Discover` without a namespace is
//! answered `E_INVALID_NAMESPACE` and never consults the registration table.
//!
//! Real clients are unaffected: `wavesyncdb` only ever discovers with
//! `Some(namespace)` (`engine/relay_manager.rs::rendezvous_discover`), and the
//! wire format, protocol id, limits and TTL semantics are byte-for-byte the
//! upstream ones.

mod codec;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    iter,
    task::{Context, Poll, ready},
    time::Duration,
};

use bimap::BiMap;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use hashlink::LruCache;
use libp2p::{
    Multiaddr, PeerId, StreamProtocol,
    core::{Endpoint, transport::PortUse},
    rendezvous::{Cookie, ErrorCode, MAX_TTL, MIN_TTL, Namespace, Registration, Ttl},
    request_response::{self, ProtocolSupport},
    swarm::{
        ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent,
        THandlerOutEvent, ToSwarm,
    },
};

use codec::{Codec, Message, NewRegistration};

const PROTOCOL_IDENT: StreamProtocol = StreamProtocol::new("/rendezvous/1.0.0");

/// Default maximum active registrations per peer (upstream value).
const MAX_REGISTRATION_PEER: usize = 32;
/// Default maximum active registrations in total (upstream value).
const MAX_REGISTRATIONS_TOTAL: usize = 10_000;
/// Default size of the cache that stores client cookies (upstream value).
const COOKIES_CACHE_SIZE: usize = 10_000;

pub struct Behaviour {
    inner: request_response::Behaviour<Codec>,
    registrations: Registrations,
}

pub struct Config {
    min_ttl: Ttl,
    max_ttl: Ttl,
    max_registrations_per_peer: usize,
    max_registrations_total: usize,
    max_cookies: usize,
}

impl Config {
    pub fn with_min_ttl(mut self, min_ttl: Ttl) -> Self {
        self.min_ttl = min_ttl;
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_ttl: MIN_TTL,
            max_ttl: MAX_TTL,
            max_registrations_per_peer: MAX_REGISTRATION_PEER,
            max_registrations_total: MAX_REGISTRATIONS_TOTAL,
            max_cookies: COOKIES_CACHE_SIZE,
        }
    }
}

impl Behaviour {
    pub fn new(config: Config) -> Self {
        Self {
            inner: request_response::Behaviour::with_codec(
                Codec::default(),
                iter::once((PROTOCOL_IDENT, ProtocolSupport::Inbound)),
                request_response::Config::default(),
            ),
            registrations: Registrations::with_config(config),
        }
    }
}

/// Same shape as `libp2p::rendezvous::server::Event`.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum Event {
    /// We successfully served a discover request from a peer.
    DiscoverServed {
        enquirer: PeerId,
        registrations: Vec<Registration>,
    },
    /// We failed to serve a discover request for a peer. A namespace-less
    /// Discover lands here with `ErrorCode::InvalidNamespace`.
    DiscoverNotServed { enquirer: PeerId, error: ErrorCode },
    /// A peer successfully registered with us.
    PeerRegistered {
        peer: PeerId,
        registration: Registration,
    },
    /// We declined a registration from a peer.
    PeerNotRegistered {
        peer: PeerId,
        namespace: Namespace,
        error: ErrorCode,
    },
    /// A peer successfully unregistered with us.
    PeerUnregistered { peer: PeerId, namespace: Namespace },
    /// A registration from a peer expired.
    RegistrationExpired(Registration),
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler =
        <request_response::Behaviour<Codec> as NetworkBehaviour>::ConnectionHandler;

    type ToSwarm = Event;

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.inner.handle_established_inbound_connection(
            connection_id,
            peer,
            local_addr,
            remote_addr,
        )
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        role_override: Endpoint,
        port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.inner.handle_established_outbound_connection(
            connection_id,
            peer,
            addr,
            role_override,
            port_use,
        )
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        self.inner
            .on_connection_handler_event(peer_id, connection, event);
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Poll::Ready(ExpiredRegistration(registration)) = self.registrations.poll(cx) {
            return Poll::Ready(ToSwarm::GenerateEvent(Event::RegistrationExpired(
                registration,
            )));
        }

        loop {
            let Poll::Ready(to_swarm) = self.inner.poll(cx) else {
                return Poll::Pending;
            };
            match to_swarm {
                ToSwarm::GenerateEvent(request_response::Event::Message {
                    peer: peer_id,
                    message:
                        request_response::Message::Request {
                            request, channel, ..
                        },
                    ..
                }) => {
                    if let Some((event, response)) =
                        handle_request(peer_id, request, &mut self.registrations)
                    {
                        if let Some(resp) = response
                            && let Err(resp) = self.inner.send_response(channel, resp)
                        {
                            tracing::debug!(
                                %peer_id,
                                "Failed to send rendezvous response, peer disconnected {resp:?}"
                            );
                        }
                        return Poll::Ready(ToSwarm::GenerateEvent(event));
                    }
                }
                ToSwarm::GenerateEvent(request_response::Event::InboundFailure {
                    peer,
                    request_id,
                    error,
                    ..
                }) => {
                    tracing::debug!(
                        %peer,
                        request = %request_id,
                        "Rendezvous inbound request failed: {error}"
                    );
                }
                ToSwarm::GenerateEvent(request_response::Event::ResponseSent { .. })
                | ToSwarm::GenerateEvent(request_response::Event::Message {
                    message: request_response::Message::Response { .. },
                    ..
                })
                | ToSwarm::GenerateEvent(request_response::Event::OutboundFailure { .. }) => {}
                other => {
                    return Poll::Ready(
                        other.map_out(|_| unreachable!("GenerateEvent variants handled above")),
                    );
                }
            }
        }
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        self.inner.on_swarm_event(event);
    }
}

fn handle_request(
    peer_id: PeerId,
    message: Message,
    registrations: &mut Registrations,
) -> Option<(Event, Option<Message>)> {
    match message {
        Message::Register(registration) => {
            if registration.record.peer_id() != peer_id {
                let error = ErrorCode::NotAuthorized;
                let event = Event::PeerNotRegistered {
                    peer: peer_id,
                    namespace: registration.namespace,
                    error,
                };
                return Some((event, Some(Message::RegisterResponse(Err(error)))));
            }

            let namespace = registration.namespace.clone();

            let checked_limit = registrations
                .is_allowed(peer_id)
                .then_some(())
                .ok_or(ErrorCode::Unavailable);

            match checked_limit.and_then(|_| {
                registrations
                    .add(registration)
                    .map_err(|_| ErrorCode::InvalidTtl)
            }) {
                Ok(registration) => {
                    let response = Message::RegisterResponse(Ok(registration.ttl));
                    let event = Event::PeerRegistered {
                        peer: peer_id,
                        registration,
                    };
                    Some((event, Some(response)))
                }
                Err(error) => {
                    let response = Message::RegisterResponse(Err(error));
                    let event = Event::PeerNotRegistered {
                        peer: peer_id,
                        namespace,
                        error,
                    };
                    Some((event, Some(response)))
                }
            }
        }
        Message::Unregister(namespace) => {
            registrations.remove(namespace.clone(), peer_id);
            let event = Event::PeerUnregistered {
                peer: peer_id,
                namespace,
            };
            Some((event, None))
        }
        // The one deliberate divergence from upstream (issue #124): a
        // namespace is the group's derived topic, so "discover everything"
        // would enumerate every group on the relay. Refuse it outright.
        Message::Discover {
            namespace: None, ..
        } => {
            let error = ErrorCode::InvalidNamespace;
            Some((
                Event::DiscoverNotServed {
                    enquirer: peer_id,
                    error,
                },
                Some(Message::DiscoverResponse(Err(error))),
            ))
        }
        Message::Discover {
            namespace: Some(namespace),
            cookie,
            limit,
        } => match registrations.get(namespace, cookie, limit) {
            Ok((registrations, cookie)) => {
                let discovered = registrations.cloned().collect::<Vec<_>>();
                let response = Message::DiscoverResponse(Ok((discovered.clone(), cookie)));
                let event = Event::DiscoverServed {
                    enquirer: peer_id,
                    registrations: discovered,
                };
                Some((event, Some(response)))
            }
            Err(CookieNamespaceMismatch) => {
                let error = ErrorCode::InvalidCookie;
                let response = Message::DiscoverResponse(Err(error));
                let event = Event::DiscoverNotServed {
                    enquirer: peer_id,
                    error,
                };
                Some((event, Some(response)))
            }
        },
        Message::RegisterResponse(_) => None,
        Message::DiscoverResponse(_) => None,
    }
}

#[derive(Debug, Eq, PartialEq, Hash, Copy, Clone)]
struct RegistrationId(u64);

impl RegistrationId {
    fn new() -> Self {
        Self(rand::random())
    }
}

#[derive(Debug, PartialEq)]
struct ExpiredRegistration(Registration);

struct Registrations {
    config: Config,
    registrations_for_peer: BiMap<(PeerId, Namespace), RegistrationId>,
    registrations: HashMap<RegistrationId, Registration>,
    cookies: LruCache<Cookie, HashSet<RegistrationId>>,
    next_expiry: FuturesUnordered<BoxFuture<'static, RegistrationId>>,
}

#[derive(Debug)]
struct TtlOutOfRange;

#[derive(Debug, Eq, PartialEq)]
struct CookieNamespaceMismatch;

impl Registrations {
    fn with_config(config: Config) -> Self {
        Self {
            registrations_for_peer: Default::default(),
            registrations: Default::default(),
            cookies: LruCache::new(config.max_cookies),
            config,
            next_expiry: FuturesUnordered::from_iter(vec![futures::future::pending().boxed()]),
        }
    }

    fn add(&mut self, new_registration: NewRegistration) -> Result<Registration, TtlOutOfRange> {
        let ttl = new_registration.effective_ttl();
        if ttl > self.config.max_ttl || ttl < self.config.min_ttl {
            return Err(TtlOutOfRange);
        }

        let namespace = new_registration.namespace;
        let registration_id = RegistrationId::new();

        if let Some(old_registration) = self
            .registrations_for_peer
            .get_by_left(&(new_registration.record.peer_id(), namespace.clone()))
        {
            self.registrations.remove(old_registration);
        }

        self.registrations_for_peer.insert(
            (new_registration.record.peer_id(), namespace.clone()),
            registration_id,
        );

        let registration = Registration {
            namespace,
            record: new_registration.record,
            ttl,
        };
        self.registrations
            .insert(registration_id, registration.clone());

        let next_expiry = tokio::time::sleep(Duration::from_secs(ttl))
            .map(move |_| registration_id)
            .boxed();
        self.next_expiry.push(next_expiry);

        Ok(registration)
    }

    fn remove(&mut self, namespace: Namespace, peer_id: PeerId) {
        if let Some((_, reggo_to_remove)) = self
            .registrations_for_peer
            .remove_by_left(&(peer_id, namespace))
        {
            self.registrations.remove(&reggo_to_remove);
        }
    }

    /// Namespaced lookup only — there is deliberately no "all namespaces"
    /// form (see the module docs).
    fn get(
        &mut self,
        discover_namespace: Namespace,
        cookie: Option<Cookie>,
        limit: Option<u64>,
    ) -> Result<(impl Iterator<Item = &Registration> + '_, Cookie), CookieNamespaceMismatch> {
        // A cookie minted for a different namespace is rejected (upstream
        // semantics). A namespace-less cookie is accepted as upstream does;
        // this server never mints one, so it can only resume a page set it
        // doesn't recognise, i.e. it acts as a fresh first page.
        if let Some(cookie_namespace) = cookie.as_ref().and_then(|c| c.namespace())
            && *cookie_namespace != discover_namespace
        {
            return Err(CookieNamespaceMismatch);
        }

        let mut reggos_of_last_discover = cookie
            .and_then(|cookie| self.cookies.get(&cookie))
            .cloned()
            .unwrap_or_default();

        let ids = self
            .registrations_for_peer
            .iter()
            .filter_map(|((_, namespace), registration_id)| {
                (*namespace == discover_namespace
                    && !reggos_of_last_discover.contains(registration_id))
                .then_some(registration_id)
            })
            .take(limit.unwrap_or(u64::MAX) as usize)
            .cloned()
            .collect::<Vec<_>>();

        reggos_of_last_discover.extend(&ids);

        let new_cookie = Cookie::for_namespace(discover_namespace);
        self.cookies
            .insert(new_cookie.clone(), reggos_of_last_discover);

        let regs = &self.registrations;
        let registrations = ids
            .into_iter()
            .map(move |id| regs.get(&id).expect("bad internal data structure"));

        Ok((registrations, new_cookie))
    }

    /// Per-peer and total registration limits.
    fn is_allowed(&self, peer_id: PeerId) -> bool {
        if self
            .registrations_for_peer
            .left_values()
            .filter(|(p, _)| p == &peer_id)
            .count()
            >= self.config.max_registrations_per_peer
        {
            return false;
        }
        self.registrations_for_peer.len() < self.config.max_registrations_total
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ExpiredRegistration> {
        loop {
            let expired_registration = ready!(self.next_expiry.poll_next_unpin(cx)).expect(
                "This stream should never finish because it is initialised with a pending future",
            );

            self.cookies.retain(|_, registrations| {
                registrations.remove(&expired_registration);
                !registrations.is_empty()
            });

            self.registrations_for_peer
                .remove_by_right(&expired_registration);
            if let Some(registration) = self.registrations.remove(&expired_registration) {
                return Poll::Ready(ExpiredRegistration(registration));
            }
        }
    }
}
