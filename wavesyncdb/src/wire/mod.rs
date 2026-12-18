//! Wire-level libp2p codecs shared by the native engine (`crate::engine`)
//! and the browser engine (`crate::web_engine`).
//!
//! These live outside `engine/` because `engine/*` is gated to
//! `not(target_arch = "wasm32")` while the browser engine speaks the very
//! same protocols. A single definition is what guarantees the two targets
//! can never drift apart on protocol identifiers or framing — the browser
//! build once shipped a stale snapshot protocol id from a hand-kept copy,
//! which silently broke web↔native negotiation.
//!
//! Framing invariant: snapshot, push and mailbox use a **big-endian** 4-byte
//! length prefix + serde_json. (The native-only auth handshake uses
//! little-endian and stays in `engine/auth_protocol.rs`.)
//!
//! The relay binary keeps hand-maintained lockstep copies of the push and
//! mailbox protocol files (`wavesync_relay/src/{push,mailbox}_protocol.rs`) —
//! it deliberately does not depend on this crate. Changes here must be
//! mirrored there.

pub mod mailbox_protocol;
pub mod push_protocol;
pub mod snapshot_protocol;

/// Identify protocol/agent version string, advertised by both the native
/// and browser behaviours. Must match between peers.
pub const IDENTIFY_PROTOCOL_VERSION: &str = "/wavesync/2.0.0";

/// Initial buffer for a length-prefixed payload. Frames are usually far
/// smaller than their codec's maximum, and anything bigger grows the buffer
/// as its bytes arrive.
const INITIAL_FRAME_CAPACITY: usize = 8 * 1024;

/// Read exactly `len` payload bytes after a length prefix (#129).
///
/// The prefix is unauthenticated: allocating `len` bytes up front lets any
/// peer that opens a stream make us reserve the codec's maximum frame size
/// (up to 64 MiB) per stream before sending a single payload byte. Here
/// memory only grows with bytes that actually arrive (at most ~2x of them,
/// from `Vec` doubling). The caller still enforces its maximum on `len`
/// first. A stream that ends early fails with `UnexpectedEof`, as
/// `read_exact` did.
pub(crate) async fn read_frame_payload<T: futures::AsyncRead + Unpin>(
    io: &mut T,
    len: usize,
) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    read_frame_payload_into(io, len, &mut buf).await?;
    Ok(buf)
}

async fn read_frame_payload_into<T: futures::AsyncRead + Unpin>(
    io: &mut T,
    len: usize,
    buf: &mut Vec<u8>,
) -> std::io::Result<()> {
    use futures::AsyncReadExt as _;
    buf.reserve(len.min(INITIAL_FRAME_CAPACITY));
    (&mut *io).take(len as u64).read_to_end(buf).await?;
    if buf.len() != len {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

// Uses `#[tokio::test]`; tokio is a native-only dev dependency.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use futures::io::Cursor;

    /// A prefix announcing a huge frame followed by only a few bytes must
    /// fail with `UnexpectedEof` without reserving the announced size.
    #[tokio::test]
    async fn short_frame_does_not_allocate_declared_length() {
        let declared = 64 * 1024 * 1024;
        let mut reader = Cursor::new(vec![7u8; 16]);
        let mut buf = Vec::new();
        let err = read_frame_payload_into(&mut reader, declared, &mut buf)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(buf.len(), 16, "only the bytes that arrived were kept");
        assert!(
            buf.capacity() <= 64 * 1024,
            "reserved {} bytes for a frame that delivered 16",
            buf.capacity()
        );
    }

    /// A complete frame reads back exactly, including one larger than the
    /// initial capacity, and trailing bytes stay unread for the next frame.
    #[tokio::test]
    async fn full_frame_reads_exactly_len_bytes() {
        let payload: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
        let mut stream = payload.clone();
        stream.extend_from_slice(b"next");
        let mut reader = Cursor::new(stream);
        let got = read_frame_payload(&mut reader, payload.len())
            .await
            .unwrap();
        assert_eq!(got, payload);
        let mut rest = Vec::new();
        futures::AsyncReadExt::read_to_end(&mut reader, &mut rest)
            .await
            .unwrap();
        assert_eq!(rest, b"next");

        let empty = read_frame_payload(&mut Cursor::new(Vec::new()), 0)
            .await
            .unwrap();
        assert!(empty.is_empty());
    }
}
