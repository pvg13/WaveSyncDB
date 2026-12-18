//! libp2p request-response codec for push notification protocol.
//!
//! Mirrors `wavesyncdb/src/wire/push_protocol.rs` — kept separate to avoid
//! coupling the relay binary to the full `wavesyncdb` crate.
//!
//! Kept in lockstep with wavesyncdb/src/wire/push_protocol.rs (single source
//! there for both wavesyncdb targets).

use std::io;

use async_trait::async_trait;
use futures::prelude::*;
use libp2p::StreamProtocol;
use libp2p::request_response;
use serde::{Deserialize, Serialize};

/// Protocol identifier for the push notification protocol.
pub const PUSH_PROTOCOL: StreamProtocol = StreamProtocol::new("/wavesync/push/1.0.0");

/// Push notification platform.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PushPlatform {
    Fcm,
    Apns,
}

/// Request sent to the relay for push notification management, or from the
/// relay to a peer for presence notifications.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PushRequest {
    RegisterToken {
        topic: String,
        platform: PushPlatform,
        token: String,
    },
    UnregisterToken {
        topic: String,
        token: String,
    },
    NotifyTopic {
        topic: String,
        sender_site_id: String,
        /// Whether this changeset touched at least one table with a
        /// registered `SyncNotify` policy — see the mirrored doc comment
        /// on `wavesyncdb/src/wire/push_protocol.rs`. `#[serde(default)]`
        /// keeps an old sender's un-tagged message wire-compatible.
        #[serde(default)]
        visible: bool,
    },
    /// Sent by a peer on relay connect to announce presence for a topic
    /// and receive the list of other peers currently registered on that
    /// topic. Response: `PushResponse::PeerList`.
    AnnouncePresence {
        topic: String,
    },
    /// Sent by the relay to each existing peer on a topic when a new peer
    /// announces presence. The receiver dials the addresses so the normal
    /// sync flow can start. Response: `PushResponse::Ok`.
    PeerJoined {
        topic: String,
        peer_addrs: Vec<String>,
    },
}

/// Response from the relay (or from a peer responding to a relay-pushed
/// `PeerJoined`) for push notification requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PushResponse {
    Ok,
    Error {
        message: String,
    },
    /// Response to `AnnouncePresence` — the circuit multiaddrs of other
    /// peers on the same topic. Each entry is a fully-qualified multiaddr
    /// with a trailing `/p2p/<peer-id>` component.
    PeerList {
        peers: Vec<String>,
    },
}

/// Codec for serializing/deserializing push notification messages.
#[derive(Debug, Clone, Default)]
pub struct PushCodec;

#[async_trait]
impl request_response::Codec for PushCodec {
    type Protocol = StreamProtocol;
    type Request = PushRequest;
    type Response = PushResponse;

    async fn read_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        let bytes = read_length_prefixed(io).await?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn read_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        let bytes = read_length_prefixed(io).await?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn write_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        let bytes =
            serde_json::to_vec(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        write_length_prefixed(io, &bytes).await
    }

    async fn write_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        let bytes =
            serde_json::to_vec(&res).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        write_length_prefixed(io, &bytes).await
    }
}

/// Read a 4-byte big-endian length prefix followed by the payload.
async fn read_length_prefixed<T: AsyncRead + Unpin>(io: &mut T) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    io.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;

    if len > 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("push payload too large: {len} bytes"),
        ));
    }

    // Grow with the bytes that arrive; never trust the prefix for an
    // up-front allocation (#129).
    read_frame_payload(io, len).await
}

/// Initial buffer for a length-prefixed payload; larger frames grow it as
/// their bytes arrive.
const INITIAL_FRAME_CAPACITY: usize = 8 * 1024;

/// Read exactly `len` payload bytes after a length prefix (#129). Lockstep
/// copy of `wavesyncdb/src/wire/mod.rs::read_frame_payload`: memory grows
/// only with bytes that actually arrive, so an unauthenticated prefix can't
/// make the relay reserve the maximum frame size per stream. The caller
/// still enforces its maximum on `len`; a short stream fails with
/// `UnexpectedEof`, as `read_exact` did.
pub(crate) async fn read_frame_payload<T: AsyncRead + Unpin>(
    io: &mut T,
    len: usize,
) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    read_frame_payload_into(io, len, &mut buf).await?;
    Ok(buf)
}

async fn read_frame_payload_into<T: AsyncRead + Unpin>(
    io: &mut T,
    len: usize,
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    buf.reserve(len.min(INITIAL_FRAME_CAPACITY));
    (&mut *io).take(len as u64).read_to_end(buf).await?;
    if buf.len() != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// Write a 4-byte big-endian length prefix followed by the payload.
async fn write_length_prefixed<T: AsyncWrite + Unpin>(io: &mut T, data: &[u8]) -> io::Result<()> {
    let len = data.len() as u32;
    io.write_all(&len.to_be_bytes()).await?;
    io.write_all(data).await?;
    io.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::io::Cursor;

    /// A prefix announcing a max-size frame followed by only a few bytes
    /// must fail with `UnexpectedEof` without reserving the announced size.
    #[tokio::test]
    async fn short_frame_does_not_allocate_declared_length() {
        let mut stream = (1024u32 * 1024).to_be_bytes().to_vec();
        stream.extend_from_slice(&[7u8; 16]);
        let err = read_length_prefixed(&mut Cursor::new(stream))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let mut buf = Vec::new();
        let err = read_frame_payload_into(&mut Cursor::new(vec![7u8; 16]), 16 << 20, &mut buf)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(buf.len(), 16);
        assert!(
            buf.capacity() <= 64 * 1024,
            "reserved {} bytes for a frame that delivered 16",
            buf.capacity()
        );
    }

    #[tokio::test]
    async fn length_prefixed_roundtrip() {
        let payload: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
        let mut out = Cursor::new(Vec::new());
        write_length_prefixed(&mut out, &payload).await.unwrap();
        let got = read_length_prefixed(&mut Cursor::new(out.into_inner()))
            .await
            .unwrap();
        assert_eq!(got, payload);
    }
}
