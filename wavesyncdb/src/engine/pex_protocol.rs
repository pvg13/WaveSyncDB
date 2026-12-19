//! Peer exchange (PEX) wire protocol: `/wavesync/pex/1.0.0`.
//!
//! A group member asks another member of the SAME group for the addresses of
//! the other members it is connected to, so one surviving path into the group
//! (a LAN neighbour, a cached address, any relay) rebuilds the whole mesh.
//!
//! Additive protocol: peers that predate it simply do not negotiate it (the
//! request fails with `UnsupportedProtocols`, which the requester ignores).
//! Native only; the browser engine does not speak it yet.
//!
//! Both directions carry the group topic and a keyed MAC with the group key,
//! computed exactly like the sync messages: over `serde_json` of the message
//! with `hmac: None`. The MAC'd bytes also name the requester's peer id, so a
//! request or response cannot be replayed on another connection. Framing is
//! the same as push / snapshot: a big-endian 4-byte length prefix + JSON.

use std::io;

use async_trait::async_trait;
use futures::prelude::*;
use libp2p::StreamProtocol;
use libp2p::request_response;
use serde::{Deserialize, Serialize};

/// Protocol identifier for peer exchange.
pub const PEX_PROTOCOL: StreamProtocol = StreamProtocol::new("/wavesync/pex/1.0.0");

/// Most peers one response may carry. Longer lists are truncated on send and
/// on receive.
pub const MAX_PEX_PEERS: usize = 16;

/// Most addresses per peer one response may carry.
pub const MAX_PEX_ADDRS_PER_PEER: usize = 8;

/// Frame cap. A full response (16 peers × 8 addresses of a few hundred bytes)
/// is well under this.
const MAX_PEX_FRAME: usize = 64 * 1024;

/// "Which other members of this group do you know?"
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PexRequest {
    /// Effective (derived) group topic.
    pub topic: String,
    /// The requester's own peer id; must equal the connection's remote peer.
    pub requester: String,
    /// Keyed MAC with the group key over this message with `hmac: None`.
    /// `None` only for groups without a passphrase.
    pub hmac: Option<[u8; 32]>,
}

/// One member as seen by the responder.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PexPeer {
    pub peer_id: String,
    pub addrs: Vec<String>,
}

/// Answer to a [`PexRequest`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PexResponse {
    /// Echo of the request's topic.
    pub topic: String,
    /// Echo of the request's requester (binds the answer to this request).
    pub requester: String,
    /// Other members of `topic` the responder is connected to. Never the
    /// requester and never the responder itself.
    pub peers: Vec<PexPeer>,
    /// The responder runs a member relay (`with_member_relay`) and will
    /// accept a circuit reservation from the requester.
    #[serde(default)]
    pub member_relay: bool,
    /// Keyed MAC with the group key over this message with `hmac: None`.
    pub hmac: Option<[u8; 32]>,
}

/// Codec for [`PEX_PROTOCOL`].
#[derive(Debug, Clone, Default)]
pub struct PexCodec;

#[async_trait]
impl request_response::Codec for PexCodec {
    type Protocol = StreamProtocol;
    type Request = PexRequest;
    type Response = PexResponse;

    async fn read_request<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<PexRequest>
    where
        T: AsyncRead + Unpin + Send,
    {
        let bytes = read_length_prefixed(io).await?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn read_response<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<PexResponse>
    where
        T: AsyncRead + Unpin + Send,
    {
        let bytes = read_length_prefixed(io).await?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn write_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        req: PexRequest,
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
        _: &Self::Protocol,
        io: &mut T,
        res: PexResponse,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        let bytes =
            serde_json::to_vec(&res).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        write_length_prefixed(io, &bytes).await
    }
}

async fn read_length_prefixed<T: AsyncRead + Unpin>(io: &mut T) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    io.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_PEX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("pex payload too large: {len} bytes"),
        ));
    }
    crate::wire::read_frame_payload(io, len).await
}

async fn write_length_prefixed<T: AsyncWrite + Unpin>(io: &mut T, data: &[u8]) -> io::Result<()> {
    if data.len() > MAX_PEX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("pex payload too large: {} bytes", data.len()),
        ));
    }
    io.write_all(&(data.len() as u32).to_be_bytes()).await?;
    io.write_all(data).await?;
    io.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::io::Cursor;
    use libp2p::request_response::Codec as _;

    #[tokio::test]
    async fn response_roundtrip_and_old_sender_default() {
        let mut codec = PexCodec;
        let res = PexResponse {
            topic: "t".into(),
            requester: "r".into(),
            peers: vec![PexPeer {
                peer_id: "p".into(),
                addrs: vec!["/ip4/1.2.3.4/udp/1/quic-v1".into()],
            }],
            member_relay: true,
            hmac: Some([7; 32]),
        };
        let mut buf = Vec::new();
        codec
            .write_response(&PEX_PROTOCOL, &mut buf, res.clone())
            .await
            .unwrap();
        let back = codec
            .read_response(&PEX_PROTOCOL, &mut Cursor::new(buf))
            .await
            .unwrap();
        assert_eq!(back, res);

        // A response without `member_relay` reads as `false`.
        let json = br#"{"topic":"t","requester":"r","peers":[],"hmac":null}"#;
        let mut framed = (json.len() as u32).to_be_bytes().to_vec();
        framed.extend_from_slice(json);
        let back = codec
            .read_response(&PEX_PROTOCOL, &mut Cursor::new(framed))
            .await
            .unwrap();
        assert!(!back.member_relay);
    }

    #[tokio::test]
    async fn oversized_frame_rejected() {
        let mut codec = PexCodec;
        let framed = ((MAX_PEX_FRAME + 1) as u32).to_be_bytes().to_vec();
        assert!(
            codec
                .read_request(&PEX_PROTOCOL, &mut Cursor::new(framed))
                .await
                .is_err()
        );
    }
}
