// Wire codec for the rendezvous protocol (`/rendezvous/1.0.0`).
//
// Adapted from libp2p-rendezvous 0.17.1 (`src/codec.rs`), which is
// Copyright 2021 COMIT Network and distributed under the MIT license:
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.
//
// The wire format is byte-for-byte the upstream one (same generated protobuf,
// same 1 MiB frame cap, same cookie encoding) — the stock rendezvous client
// in `wavesyncdb` talks to this server unchanged. Only the public types the
// upstream crate re-exports (`Namespace`, `Cookie`, `Registration`,
// `ErrorCode`, `Ttl`) are reused; the message enum and codec are private
// upstream, so they are reproduced here.

use std::io;

use asynchronous_codec::{BytesMut, Decoder, Encoder, FramedRead, FramedWrite};
use futures::{AsyncRead, AsyncWrite, SinkExt, StreamExt};
use libp2p::StreamProtocol;
use libp2p::core::{PeerRecord, SignedEnvelope};
use libp2p::rendezvous::{Cookie, DEFAULT_TTL, ErrorCode, Namespace, Registration, Ttl};
use quick_protobuf_codec::Codec as ProtobufCodec;

const MAX_MESSAGE_LEN_BYTES: usize = 1024 * 1024;

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    Register(NewRegistration),
    RegisterResponse(Result<Ttl, ErrorCode>),
    Unregister(Namespace),
    Discover {
        namespace: Option<Namespace>,
        cookie: Option<Cookie>,
        limit: Option<u64>,
    },
    DiscoverResponse(Result<(Vec<Registration>, Cookie), ErrorCode>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewRegistration {
    pub namespace: Namespace,
    pub record: PeerRecord,
    pub ttl: Option<u64>,
}

impl NewRegistration {
    pub fn effective_ttl(&self) -> Ttl {
        self.ttl.unwrap_or(DEFAULT_TTL)
    }
}

/// Any failure to turn a wire message into a [`Message`]. Surfaced to the
/// request-response layer as `io::ErrorKind::InvalidInput`, exactly like
/// upstream (which closes the stream without a response).
#[derive(Debug)]
pub struct ConversionError(&'static str);

impl std::fmt::Display for ConversionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ConversionError {}

fn conv<E>(what: &'static str) -> impl FnOnce(E) -> ConversionError {
    move |_| ConversionError(what)
}

fn namespace(ns: Option<String>) -> Result<Namespace, ConversionError> {
    Namespace::new(ns.ok_or(ConversionError("missing namespace"))?)
        .map_err(conv("namespace too long"))
}

fn optional_namespace(ns: Option<String>) -> Result<Option<Namespace>, ConversionError> {
    ns.map(|n| Namespace::new(n).map_err(conv("namespace too long")))
        .transpose()
}

fn peer_record(bytes: &[u8]) -> Result<PeerRecord, ConversionError> {
    let envelope =
        SignedEnvelope::from_protobuf_encoding(bytes).map_err(conv("bad signed envelope"))?;
    PeerRecord::from_signed_envelope(envelope).map_err(conv("bad signed peer record"))
}

#[derive(Clone, Default)]
pub struct Codec {}

impl Encoder for Codec {
    type Item<'a> = Message;
    type Error = io::Error;

    fn encode(&mut self, item: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let mut pb: ProtobufCodec<proto::Message> = ProtobufCodec::new(MAX_MESSAGE_LEN_BYTES);
        pb.encode(proto::Message::from(item), dst)
            .map_err(io::Error::from)
    }
}

impl Decoder for Codec {
    type Item = Message;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let mut pb: ProtobufCodec<proto::Message> = ProtobufCodec::new(MAX_MESSAGE_LEN_BYTES);
        let Some(message) = pb.decode(src).map_err(io::Error::from)? else {
            return Ok(None);
        };
        Message::try_from(message)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
    }
}

#[async_trait::async_trait]
impl libp2p::request_response::Codec for Codec {
    type Protocol = StreamProtocol;
    type Request = Message;
    type Response = Message;

    async fn read_request<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        FramedRead::new(io, self.clone())
            .next()
            .await
            .ok_or(io::ErrorKind::UnexpectedEof)?
    }

    async fn read_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        FramedRead::new(io, self.clone())
            .next()
            .await
            .ok_or(io::ErrorKind::UnexpectedEof)?
    }

    async fn write_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        FramedWrite::new(io, self.clone()).send(req).await
    }

    async fn write_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        FramedWrite::new(io, self.clone()).send(res).await
    }
}

fn status(error: ErrorCode) -> proto::ResponseStatus {
    use proto::ResponseStatus::*;
    match error {
        ErrorCode::InvalidNamespace => E_INVALID_NAMESPACE,
        ErrorCode::InvalidSignedPeerRecord => E_INVALID_SIGNED_PEER_RECORD,
        ErrorCode::InvalidTtl => E_INVALID_TTL,
        ErrorCode::InvalidCookie => E_INVALID_COOKIE,
        ErrorCode::NotAuthorized => E_NOT_AUTHORIZED,
        ErrorCode::InternalError => E_INTERNAL_ERROR,
        ErrorCode::Unavailable => E_UNAVAILABLE,
    }
}

fn error_code(status: proto::ResponseStatus) -> Result<ErrorCode, ConversionError> {
    use proto::ResponseStatus::*;
    Ok(match status {
        OK => return Err(ConversionError("OK is not an error status")),
        E_INVALID_NAMESPACE => ErrorCode::InvalidNamespace,
        E_INVALID_SIGNED_PEER_RECORD => ErrorCode::InvalidSignedPeerRecord,
        E_INVALID_TTL => ErrorCode::InvalidTtl,
        E_INVALID_COOKIE => ErrorCode::InvalidCookie,
        E_NOT_AUTHORIZED => ErrorCode::NotAuthorized,
        E_INTERNAL_ERROR => ErrorCode::InternalError,
        E_UNAVAILABLE => ErrorCode::Unavailable,
    })
}

fn empty(type_pb: proto::MessageType) -> proto::Message {
    proto::Message {
        type_pb: Some(type_pb),
        register: None,
        registerResponse: None,
        unregister: None,
        discover: None,
        discoverResponse: None,
    }
}

impl From<Message> for proto::Message {
    fn from(message: Message) -> Self {
        match message {
            Message::Register(NewRegistration {
                namespace,
                record,
                ttl,
            }) => proto::Message {
                register: Some(proto::Register {
                    ns: Some(namespace.into()),
                    ttl,
                    signedPeerRecord: Some(record.into_signed_envelope().into_protobuf_encoding()),
                }),
                ..empty(proto::MessageType::REGISTER)
            },
            Message::RegisterResponse(Ok(ttl)) => proto::Message {
                registerResponse: Some(proto::RegisterResponse {
                    status: Some(proto::ResponseStatus::OK),
                    statusText: None,
                    ttl: Some(ttl),
                }),
                ..empty(proto::MessageType::REGISTER_RESPONSE)
            },
            Message::RegisterResponse(Err(error)) => proto::Message {
                registerResponse: Some(proto::RegisterResponse {
                    status: Some(status(error)),
                    statusText: None,
                    ttl: None,
                }),
                ..empty(proto::MessageType::REGISTER_RESPONSE)
            },
            Message::Unregister(namespace) => proto::Message {
                unregister: Some(proto::Unregister {
                    ns: Some(namespace.into()),
                    id: None,
                }),
                ..empty(proto::MessageType::UNREGISTER)
            },
            Message::Discover {
                namespace,
                cookie,
                limit,
            } => proto::Message {
                discover: Some(proto::Discover {
                    ns: namespace.map(|ns| ns.into()),
                    cookie: cookie.map(|cookie| cookie.into_wire_encoding()),
                    limit,
                }),
                ..empty(proto::MessageType::DISCOVER)
            },
            Message::DiscoverResponse(Ok((registrations, cookie))) => proto::Message {
                discoverResponse: Some(proto::DiscoverResponse {
                    registrations: registrations
                        .into_iter()
                        .map(|reggo| proto::Register {
                            ns: Some(reggo.namespace.into()),
                            ttl: Some(reggo.ttl),
                            signedPeerRecord: Some(
                                reggo.record.into_signed_envelope().into_protobuf_encoding(),
                            ),
                        })
                        .collect(),
                    status: Some(proto::ResponseStatus::OK),
                    statusText: None,
                    cookie: Some(cookie.into_wire_encoding()),
                }),
                ..empty(proto::MessageType::DISCOVER_RESPONSE)
            },
            Message::DiscoverResponse(Err(error)) => proto::Message {
                discoverResponse: Some(proto::DiscoverResponse {
                    registrations: Vec::new(),
                    status: Some(status(error)),
                    statusText: None,
                    cookie: None,
                }),
                ..empty(proto::MessageType::DISCOVER_RESPONSE)
            },
        }
    }
}

impl TryFrom<proto::Message> for Message {
    type Error = ConversionError;

    fn try_from(message: proto::Message) -> Result<Self, Self::Error> {
        let message = match message {
            proto::Message {
                type_pb: Some(proto::MessageType::REGISTER),
                register:
                    Some(proto::Register {
                        ns,
                        ttl,
                        signedPeerRecord: Some(signed_peer_record),
                    }),
                ..
            } => Message::Register(NewRegistration {
                namespace: namespace(ns)?,
                ttl,
                record: peer_record(&signed_peer_record)?,
            }),
            proto::Message {
                type_pb: Some(proto::MessageType::REGISTER_RESPONSE),
                registerResponse:
                    Some(proto::RegisterResponse {
                        status: Some(proto::ResponseStatus::OK),
                        ttl,
                        ..
                    }),
                ..
            } => Message::RegisterResponse(Ok(ttl.ok_or(ConversionError("missing ttl"))?)),
            proto::Message {
                type_pb: Some(proto::MessageType::DISCOVER),
                discover: Some(proto::Discover { ns, limit, cookie }),
                ..
            } => Message::Discover {
                namespace: optional_namespace(ns)?,
                cookie: cookie
                    .map(Cookie::from_wire_encoding)
                    .transpose()
                    .map_err(conv("bad cookie"))?,
                limit,
            },
            proto::Message {
                type_pb: Some(proto::MessageType::DISCOVER_RESPONSE),
                discoverResponse:
                    Some(proto::DiscoverResponse {
                        registrations,
                        status: Some(proto::ResponseStatus::OK),
                        cookie: Some(cookie),
                        ..
                    }),
                ..
            } => {
                let registrations = registrations
                    .into_iter()
                    .map(|reggo| {
                        Ok(Registration {
                            namespace: namespace(reggo.ns)?,
                            record: peer_record(
                                &reggo
                                    .signedPeerRecord
                                    .ok_or(ConversionError("missing signed peer record"))?,
                            )?,
                            ttl: reggo.ttl.ok_or(ConversionError("missing ttl"))?,
                        })
                    })
                    .collect::<Result<Vec<_>, ConversionError>>()?;
                let cookie = Cookie::from_wire_encoding(cookie).map_err(conv("bad cookie"))?;
                Message::DiscoverResponse(Ok((registrations, cookie)))
            }
            proto::Message {
                type_pb: Some(proto::MessageType::REGISTER_RESPONSE),
                registerResponse:
                    Some(proto::RegisterResponse {
                        status: Some(response_status),
                        ..
                    }),
                ..
            } => Message::RegisterResponse(Err(error_code(response_status)?)),
            proto::Message {
                type_pb: Some(proto::MessageType::UNREGISTER),
                unregister: Some(proto::Unregister { ns, .. }),
                ..
            } => Message::Unregister(namespace(ns)?),
            proto::Message {
                type_pb: Some(proto::MessageType::DISCOVER_RESPONSE),
                discoverResponse:
                    Some(proto::DiscoverResponse {
                        status: Some(response_status),
                        ..
                    }),
                ..
            } => Message::DiscoverResponse(Err(error_code(response_status)?)),
            _ => return Err(ConversionError("inconsistent wire message")),
        };

        Ok(message)
    }
}

mod proto {
    #![allow(unreachable_pub)]
    pub mod rendezvous;
    pub(crate) use self::rendezvous::pb::{Message, mod_Message::*};
}
