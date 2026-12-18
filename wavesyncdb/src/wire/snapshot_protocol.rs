//! libp2p request-response codec for version vector sync protocol.
//!
//! Uses length-prefixed serde_json serialization for `SyncRequest` / `SyncResponse`.

use std::io;

use async_trait::async_trait;
use futures::prelude::*;
use libp2p::StreamProtocol;
use libp2p::request_response;

use crate::protocol::{SyncRequest, SyncResponse};

/// Protocol identifier for the sync protocol (current / newest rung).
pub const SNAPSHOT_PROTOCOL: StreamProtocol = StreamProtocol::new("/wavesync/snapshot/4.0.0");

/// The supported sync-protocol ladder, **newest first**. libp2p's request-response
/// negotiates the newest identifier both peers advertise per stream, turning what
/// used to be an all-or-nothing single identifier into a version-negotiation
/// ladder: a future breaking change adds its new id at the front here (and bumps
/// the wire format behind it) while keeping the old rung for a transition window,
/// so mixed-version fleets keep syncing on the common rung instead of failing
/// silently. Protocol-id strings are the peer-compatibility signal: any
/// breaking wire change MUST add a new rung here. Today it is a single rung —
/// behaviourally identical to advertising `SNAPSHOT_PROTOCOL` alone.
pub const SNAPSHOT_PROTOCOLS: &[StreamProtocol] = &[SNAPSHOT_PROTOCOL];

/// Given the protocol identifiers a peer advertises (via libp2p identify),
/// return the newest ladder rung both sides support as its index into
/// [`SNAPSHOT_PROTOCOLS`] (0 = newest), or `None` if the peer advertises none of
/// our sync protocols — i.e. it cannot do version-vector sync with us at all
/// (a different application, or a version whose transition window has closed).
pub fn negotiate_snapshot_protocol<'a>(
    peer_protocols: impl IntoIterator<Item = &'a str>,
) -> Option<usize> {
    let advertised: std::collections::HashSet<&str> = peer_protocols.into_iter().collect();
    // Newest-first order means the first match is the best common rung.
    SNAPSHOT_PROTOCOLS
        .iter()
        .position(|p| advertised.contains(p.as_ref()))
}

/// Codec for serializing/deserializing sync messages.
#[derive(Debug, Clone, Default)]
pub struct SnapshotCodec;

#[async_trait]
impl request_response::Codec for SnapshotCodec {
    type Protocol = StreamProtocol;
    type Request = SyncRequest;
    type Response = SyncResponse;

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

    // Sanity check: reject payloads > 64 MiB
    if len > 64 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot payload too large: {len} bytes"),
        ));
    }

    // Grow with the bytes that arrive; never trust the prefix for an
    // up-front allocation (#129).
    super::read_frame_payload(io, len).await
}

/// Write a 4-byte big-endian length prefix followed by the payload.
async fn write_length_prefixed<T: AsyncWrite + Unpin>(io: &mut T, data: &[u8]) -> io::Result<()> {
    // Reject rather than silently truncate a payload that doesn't fit the 4-byte
    // prefix (a `as u32` cast would wrap a >4 GiB frame to a small length and emit
    // a corrupt, undecodable stream).
    let len = u32::try_from(data.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "payload too large for u32 length prefix: {} bytes",
                data.len()
            ),
        )
    })?;
    io.write_all(&len.to_be_bytes()).await?;
    io.write_all(data).await?;
    io.flush().await?;
    Ok(())
}

// These round-trip tests use `#[tokio::test]`, which needs the native-only
// tokio runtime (tokio is `not(wasm32)`-gated in Cargo.toml) even though
// `wire` itself is a cross-platform module — `wasm-pack test` builds this
// crate's own lib unit tests via `cargo build --tests` alongside whatever
// integration test was named, so this module must not compile under wasm32.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::protocol::{SyncRequest, SyncResponse};
    use futures::io::Cursor;
    use libp2p::request_response::Codec as _;

    #[tokio::test]
    async fn test_length_prefixed_roundtrip() {
        let data = b"hello world";
        let mut buf = Cursor::new(Vec::new());
        write_length_prefixed(&mut buf, data).await.unwrap();
        let written = buf.into_inner();
        let mut reader = Cursor::new(written);
        let result = read_length_prefixed(&mut reader).await.unwrap();
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_length_prefixed_rejects_oversized() {
        let mut buf = Vec::new();
        let huge_len: u32 = 65 * 1024 * 1024; // > 64 MiB
        buf.extend_from_slice(&huge_len.to_be_bytes());
        buf.extend_from_slice(&[0u8; 16]); // some dummy data
        let mut reader = Cursor::new(buf);
        let result = read_length_prefixed(&mut reader).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// #129: a prefix that announces the maximum frame but delivers only a
    /// few bytes fails as a short read (the incremental reader never
    /// reserves the announced 64 MiB; see `wire::tests`).
    #[tokio::test]
    async fn test_length_prefixed_short_payload_is_eof() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(64u32 * 1024 * 1024).to_be_bytes());
        buf.extend_from_slice(&[0u8; 16]);
        let err = read_length_prefixed(&mut Cursor::new(buf))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn test_codec_request_roundtrip() {
        let mut codec = SnapshotCodec;
        let protocol = SNAPSHOT_PROTOCOL;
        let req = SyncRequest::VersionVector {
            my_db_version: 42,
            your_last_db_version: 10,
            site_id: crate::messages::NodeId([1u8; 16]),
            topic: "test-topic".to_string(),
            hmac: None,
        };
        let mut buf = Cursor::new(Vec::new());
        codec.write_request(&protocol, &mut buf, req).await.unwrap();
        let written = buf.into_inner();
        let mut reader = Cursor::new(written);
        let result = codec.read_request(&protocol, &mut reader).await.unwrap();
        match result {
            SyncRequest::VersionVector {
                my_db_version,
                your_last_db_version,
                ..
            } => {
                assert_eq!(my_db_version, 42);
                assert_eq!(your_last_db_version, 10);
            }
            _ => panic!("Expected VersionVector"),
        }
    }

    #[tokio::test]
    async fn test_codec_response_roundtrip() {
        let mut codec = SnapshotCodec;
        let protocol = SNAPSHOT_PROTOCOL;
        let resp = SyncResponse::ChangesetResponse {
            changes: vec![],
            my_db_version: 100,
            your_last_db_version: 50,
            site_id: crate::messages::NodeId([2u8; 16]),
            topic: "test-topic".to_string(),
            hmac: None,
        };
        let mut buf = Cursor::new(Vec::new());
        codec
            .write_response(&protocol, &mut buf, resp)
            .await
            .unwrap();
        let written = buf.into_inner();
        let mut reader = Cursor::new(written);
        let result = codec.read_response(&protocol, &mut reader).await.unwrap();
        match result {
            SyncResponse::ChangesetResponse {
                my_db_version,
                your_last_db_version,
                ..
            } => {
                assert_eq!(my_db_version, 100);
                assert_eq!(your_last_db_version, 50);
            }
            _ => panic!("Expected ChangesetResponse"),
        }
    }

    #[tokio::test]
    async fn test_codec_read_request_invalid_data() {
        let mut codec = SnapshotCodec;
        let protocol = SNAPSHOT_PROTOCOL;
        let garbage = vec![0xFF, 0xFE, 0xFD, 0xFC];
        let mut buf = Cursor::new(Vec::new());
        write_length_prefixed(&mut buf, &garbage).await.unwrap();
        let written = buf.into_inner();
        let mut reader = Cursor::new(written);
        let result = codec.read_request(&protocol, &mut reader).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_negotiate_matches_current_rung() {
        // A peer advertising our current protocol (amongst unrelated ones)
        // negotiates the newest rung (index 0).
        assert_eq!(SNAPSHOT_PROTOCOL.as_ref(), "/wavesync/snapshot/4.0.0");
        let peer = [
            "/ipfs/id/1.0.0",
            "/wavesync/snapshot/4.0.0",
            "/wavesync/push/1.0.0",
        ];
        assert_eq!(negotiate_snapshot_protocol(peer), Some(0));
    }

    #[test]
    fn test_negotiate_no_common_protocol() {
        // A peer that advertises no wavesync sync protocol (different app, or a
        // version past the transition window) cannot sync with us.
        let peer = ["/ipfs/id/1.0.0", "/some/other/app/2.0.0"];
        assert_eq!(negotiate_snapshot_protocol(peer), None);
    }

    #[test]
    fn test_negotiate_prefers_newest_common() {
        // Newest-first selection: with the current single rung plus a hypothetical
        // older one the peer also advertises, the newest (index 0) wins.
        let peer = ["/wavesync/snapshot/4.0.0", "/wavesync/snapshot/2.0.0"];
        assert_eq!(negotiate_snapshot_protocol(peer), Some(0));
    }
}
