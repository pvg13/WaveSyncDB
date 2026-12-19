//! Opt-in WebRTC-direct listener so browser peers can reach this node
//! without a relay circuit.
//!
//! Browsers cannot dial QUIC or TCP. Before this listener existed, every
//! browser ↔ native connection was a circuit through the relay, and a
//! browser whose relay was down was isolated. With the `browser-listener`
//! cargo feature enabled and
//! [`WaveSyncDbBuilder::with_browser_listener`](crate::WaveSyncDbBuilder::with_browser_listener)
//! set, the engine also listens on `/udp/<port>/webrtc-direct`. That address
//! (with its `/certhash/…` component) is advertised through identify, so the
//! relay's `PeerList` and the browser's own identify exchange both carry it,
//! and the browser dials it directly. The same sync protocols (and the same
//! HMAC checks) run over the resulting connection; only the transport differs.
//!
//! Two properties matter for cached browser addresses to stay valid:
//!
//! - **Stable certhash.** The DTLS certificate is persisted in
//!   `_wavesync_meta` (`webrtc_certificate_pem`), next to the libp2p
//!   keypair, so the `/certhash/` a browser cached yesterday still matches
//!   today. A certificate close to expiry (webrtc-rs uses a 2-day validity on
//!   32-bit ARM) or one that fails to parse is regenerated.
//! - **Stable port.** The listener binds the port the app configures, not an
//!   ephemeral one. `0` is accepted but makes cached addresses useless after
//!   a restart.
//!
//! The transport is **listen-only**: this node never dials WebRTC itself.
//! Native peers already reach each other over QUIC, and a second WebRTC
//! connection per native pair would take the per-peer connection slot that
//! DCUtR's direct upgrade needs.

use std::pin::Pin;
use std::task::{Context, Poll};

use libp2p::core::transport::{
    DialOpts, ListenerId, OptionalTransport, TransportError, TransportEvent,
};
use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, Transport, identity};

/// The certificate type the WebRTC transport needs. Uninhabited when the
/// `browser-listener` feature is off, so `Option<Certificate>` is always
/// `None` there and the listener compiles to nothing.
#[cfg(feature = "browser-listener")]
pub(crate) type Certificate = libp2p_webrtc::tokio::Certificate;
#[cfg(not(feature = "browser-listener"))]
#[derive(Clone)]
pub(crate) enum Certificate {}

#[cfg(feature = "browser-listener")]
type Inner = libp2p_webrtc::tokio::Transport;
#[cfg(not(feature = "browser-listener"))]
type Inner = libp2p::core::transport::dummy::DummyTransport<(
    libp2p::PeerId,
    libp2p::core::muxing::StreamMuxerBox,
)>;

/// Transport slot added to every native swarm. `none()` unless the
/// listener is configured, in which case every operation is a no-op
/// `MultiaddrNotSupported` and the swarm behaves exactly as before.
pub(crate) type BrowserTransport = OptionalTransport<ListenOnly<Inner>>;

/// Build the transport slot. `cert` is `Some` only when the listener is
/// enabled (and the feature compiled in).
pub(crate) fn transport(key: &identity::Keypair, cert: Option<Certificate>) -> BrowserTransport {
    match cert {
        #[cfg(feature = "browser-listener")]
        Some(cert) => OptionalTransport::some(ListenOnly(libp2p_webrtc::tokio::Transport::new(
            key.clone(),
            cert,
        ))),
        #[cfg(not(feature = "browser-listener"))]
        Some(never) => {
            let _ = key;
            match never {}
        }
        None => OptionalTransport::none(),
    }
}

/// `true` for a WebRTC-direct address (what browsers can dial).
pub(crate) fn is_webrtc_direct(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| matches!(p, Protocol::WebRTCDirect))
}

/// Listen addresses for the browser listener on `port`: IPv4 unspecified
/// always, IPv6 unspecified when `ipv6` is enabled.
pub(crate) fn listen_addrs(port: u16, ipv6: bool) -> Vec<Multiaddr> {
    let mut addrs = vec![
        Multiaddr::empty()
            .with(Protocol::Ip4(std::net::Ipv4Addr::UNSPECIFIED))
            .with(Protocol::Udp(port))
            .with(Protocol::WebRTCDirect),
    ];
    if ipv6 {
        addrs.push(
            Multiaddr::empty()
                .with(Protocol::Ip6(std::net::Ipv6Addr::UNSPECIFIED))
                .with(Protocol::Udp(port))
                .with(Protocol::WebRTCDirect),
        );
    }
    addrs
}

/// Wraps a transport so it only listens. Dials always return
/// `MultiaddrNotSupported`, which makes the swarm fall through to the next
/// transport (and, for a WebRTC address, fail that one address only).
pub(crate) struct ListenOnly<T>(T);

impl<T> Transport for ListenOnly<T>
where
    T: Transport + Unpin,
{
    type Output = T::Output;
    type Error = T::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = T::Dial;

    fn listen_on(
        &mut self,
        id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<Self::Error>> {
        self.0.listen_on(id, addr)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.0.remove_listener(id)
    }

    fn dial(
        &mut self,
        addr: Multiaddr,
        _opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<Self::Error>> {
        Err(TransportError::MultiaddrNotSupported(addr))
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Pin::new(&mut self.get_mut().0).poll(cx)
    }
}

#[cfg(feature = "browser-listener")]
mod persist {
    use sea_orm::{ConnectionTrait, DatabaseBackend, DbErr, FromQueryResult, Statement};

    use super::Certificate;

    /// `_wavesync_meta` key holding the PEM-serialized certificate.
    const META_KEY: &str = "webrtc_certificate_pem";

    /// Regenerate when the stored certificate expires within this window, so
    /// a long-running engine never starts with one about to lapse.
    const MIN_REMAINING: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

    /// Seconds-since-epoch expiry from webrtc-rs's PEM framing: the first
    /// block is `EXPIRES`, holding a little-endian `u64`.
    fn pem_expiry_secs(pem: &str) -> Option<u64> {
        use base64::Engine as _;
        let start = pem.find("-----BEGIN EXPIRES-----")? + "-----BEGIN EXPIRES-----".len();
        let end = pem[start..].find("-----END EXPIRES-----")? + start;
        let body: String = pem[start..end].split_whitespace().collect();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(body)
            .ok()?;
        let arr: [u8; 8] = bytes.get(..8)?.try_into().ok()?;
        Some(u64::from_le_bytes(arr))
    }

    fn usable(pem: &str) -> Option<Certificate> {
        let expires = pem_expiry_secs(pem)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?
            .as_secs();
        if expires < now.saturating_add(MIN_REMAINING.as_secs()) {
            return None;
        }
        Certificate::from_pem(pem).ok()
    }

    /// Load the persisted WebRTC certificate, or generate and store one.
    /// A stable certificate keeps the advertised `/certhash/` stable across
    /// restarts, so addresses browsers cached stay dialable.
    pub(crate) async fn load_or_create_certificate(
        db: &impl ConnectionTrait,
    ) -> Result<Certificate, DbErr> {
        #[derive(Debug, FromQueryResult)]
        struct MetaRow {
            value: Vec<u8>,
        }
        let row = MetaRow::find_by_statement(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT value FROM _wavesync_meta WHERE key = $1",
            [META_KEY.into()],
        ))
        .one(db)
        .await?;
        if let Some(row) = row {
            match std::str::from_utf8(&row.value).ok().and_then(usable) {
                Some(cert) => return Ok(cert),
                None => tracing::warn!(
                    "stored WebRTC certificate is unusable (corrupt or near expiry); \
                     regenerating — browsers' cached certhash addresses go stale once"
                ),
            }
        }
        let cert = Certificate::generate(&mut rand::thread_rng())
            .map_err(|e| DbErr::Custom(format!("WebRTC certificate generation failed: {e}")))?;
        let pem = cert.serialize_pem();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT OR REPLACE INTO _wavesync_meta (key, value) VALUES ($1, $2)",
            [META_KEY.into(), pem.into_bytes().into()],
        ))
        .await?;
        Ok(cert)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn pem_round_trip_keeps_fingerprint_and_expiry() {
            let cert = Certificate::generate(&mut rand::thread_rng()).unwrap();
            let pem = cert.serialize_pem();
            assert!(pem_expiry_secs(&pem).is_some(), "EXPIRES block parsed");
            let back = usable(&pem).expect("fresh certificate is usable");
            assert_eq!(back.fingerprint(), cert.fingerprint());
        }

        #[test]
        fn garbage_pem_is_unusable() {
            assert!(usable("not a pem").is_none());
        }
    }
}

#[cfg(feature = "browser-listener")]
pub(crate) use persist::load_or_create_certificate;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listen_addrs_shape() {
        let a = listen_addrs(41300, true);
        assert_eq!(a.len(), 2);
        assert_eq!(a[0].to_string(), "/ip4/0.0.0.0/udp/41300/webrtc-direct");
        assert_eq!(a[1].to_string(), "/ip6/::/udp/41300/webrtc-direct");
        assert!(a.iter().all(is_webrtc_direct));
        assert_eq!(listen_addrs(1, false).len(), 1);
        let quic: Multiaddr = "/ip4/1.2.3.4/udp/1/quic-v1".parse().unwrap();
        assert!(!is_webrtc_direct(&quic));
    }
}
