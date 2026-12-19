//! Connection hints: a compact, shareable description of how to reach a peer
//! without asking a relay first.
//!
//! The library has no invite concept: apps build invites (QR codes, links)
//! from the group topic and passphrase. A [`PeerHints`] is what an app adds
//! to such an invite so the joining device can contact the inviter
//! directly, even when the relay is down or unknown to it:
//!
//! ```ignore
//! // Inviter
//! let hints = db.connection_hints();          // PeerHints
//! let invite = format!("{topic}|{passphrase}|{hints}"); // Display = compact string
//!
//! // Joiner
//! let hints: PeerHints = hint_str.parse()?;
//! let db = WaveSyncDbBuilder::new(url, topic)
//!     .with_passphrase(passphrase)
//!     .with_peer_hints(&hints)
//!     .build().await?;
//! ```
//!
//! **Hints are untrusted.** They are only addresses. Dialing one proves
//! nothing: the Noise handshake authenticates the peer id, and nothing
//! syncs until the peer passes the group's HMAC check, exactly as with a
//! peer found through mDNS or a relay introduction. A forged hint can at
//! worst make the joiner dial somewhere useless. Decoding is bounded
//! ([`PeerHints::MAX_ENCODED_LEN`], [`PeerHints::MAX_ADDRS`],
//! [`PeerHints::MAX_RELAYS`]).
//!
//! Wire form: base64url (no padding) of a small versioned JSON object
//! `{"v":1,"p":"<peer id>","a":[direct addrs],"r":[relay addrs]}`. Unknown
//! fields are ignored, so later versions can add fields without breaking
//! older decoders.

use std::fmt;
use std::str::FromStr;

use base64::Engine as _;
use libp2p::{Multiaddr, PeerId, multiaddr::Protocol};
use serde::{Deserialize, Serialize};

/// How to reach a peer directly: its peer id, its best dialable addresses
/// and the relays it holds reservations on. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerHints {
    /// Format version (currently 1).
    #[serde(rename = "v")]
    pub version: u8,
    /// The peer's libp2p peer id.
    #[serde(rename = "p")]
    pub peer_id: String,
    /// Direct addresses, best first (global, then LAN, then loopback), and
    /// any browser (WebRTC-direct) listener address. With or without the
    /// trailing `/p2p/<peer id>`.
    #[serde(rename = "a", default)]
    pub addrs: Vec<String>,
    /// Relays the peer is reachable through (each with its `/p2p/<relay
    /// id>`); a joiner connected to one of them can reach the peer over a
    /// circuit.
    #[serde(rename = "r", default)]
    pub relays: Vec<String>,
}

/// Why a hint string could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerHintsError {
    /// Longer than [`PeerHints::MAX_ENCODED_LEN`].
    TooLong,
    /// Not base64url.
    Encoding,
    /// Not the expected JSON shape.
    Format,
    /// Version 0 / missing.
    Version,
    /// The peer id does not parse.
    PeerId,
}

impl fmt::Display for PeerHintsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::TooLong => "peer hints too long",
            Self::Encoding => "peer hints are not base64url",
            Self::Format => "peer hints have an invalid format",
            Self::Version => "peer hints have an unsupported version",
            Self::PeerId => "peer hints carry an invalid peer id",
        })
    }
}

impl std::error::Error for PeerHintsError {}

impl PeerHints {
    /// Current format version.
    pub const VERSION: u8 = 1;
    /// Longest accepted encoded string (bytes).
    pub const MAX_ENCODED_LEN: usize = 4096;
    /// At most this many direct addresses are kept on decode.
    pub const MAX_ADDRS: usize = 8;
    /// At most this many relays are kept on decode.
    pub const MAX_RELAYS: usize = 4;

    /// Hints for `peer_id` with no addresses yet.
    pub fn new(peer_id: impl Into<String>) -> Self {
        Self {
            version: Self::VERSION,
            peer_id: peer_id.into(),
            addrs: Vec::new(),
            relays: Vec::new(),
        }
    }

    /// The compact string form (base64url of the JSON). Same as `to_string()`.
    pub fn encode(&self) -> String {
        let json = serde_json::to_vec(self).unwrap_or_default();
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
    }

    /// Parse the compact string form. Invalid addresses are dropped, lists
    /// are truncated to the caps; an invalid peer id is an error.
    pub fn decode(s: &str) -> Result<Self, PeerHintsError> {
        let s = s.trim();
        if s.len() > Self::MAX_ENCODED_LEN {
            return Err(PeerHintsError::TooLong);
        }
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(s)
            .map_err(|_| PeerHintsError::Encoding)?;
        let mut h: PeerHints =
            serde_json::from_slice(&bytes).map_err(|_| PeerHintsError::Format)?;
        if h.version == 0 {
            return Err(PeerHintsError::Version);
        }
        h.peer_id
            .parse::<PeerId>()
            .map_err(|_| PeerHintsError::PeerId)?;
        h.addrs.retain(|a| a.parse::<Multiaddr>().is_ok());
        h.addrs.truncate(Self::MAX_ADDRS);
        h.relays.retain(|a| {
            a.parse::<Multiaddr>()
                .is_ok_and(|m| matches!(m.iter().last(), Some(Protocol::P2p(_))))
        });
        h.relays.truncate(Self::MAX_RELAYS);
        Ok(h)
    }

    /// The peer id, parsed.
    pub fn parsed_peer_id(&self) -> Option<PeerId> {
        self.peer_id.parse().ok()
    }

    /// Every address to dial for this peer, each ending in `/p2p/<peer id>`:
    /// the direct addresses first, then one circuit address per relay
    /// (`<relay>/p2p-circuit/p2p/<peer id>`). Addresses that name a
    /// different peer are dropped.
    pub fn dial_addrs(&self) -> Vec<Multiaddr> {
        let Some(pid) = self.parsed_peer_id() else {
            return Vec::new();
        };
        let mut out: Vec<Multiaddr> = Vec::new();
        for a in &self.addrs {
            let Ok(m) = a.parse::<Multiaddr>() else {
                continue;
            };
            if let Some(full) = with_peer_suffix(m, pid)
                && !out.contains(&full)
            {
                out.push(full);
            }
        }
        for r in &self.relays {
            let Ok(m) = r.parse::<Multiaddr>() else {
                continue;
            };
            if !matches!(m.iter().last(), Some(Protocol::P2p(rid)) if rid != pid) {
                continue;
            }
            let c = m.with(Protocol::P2pCircuit).with(Protocol::P2p(pid));
            if !out.contains(&c) {
                out.push(c);
            }
        }
        out
    }
}

/// `addr` ending in `/p2p/<pid>`: appended if absent; `None` if the address
/// names another peer.
fn with_peer_suffix(addr: Multiaddr, pid: PeerId) -> Option<Multiaddr> {
    match addr.iter().last() {
        Some(Protocol::P2p(p)) if p == pid => Some(addr),
        Some(Protocol::P2p(_)) => None,
        _ => Some(addr.with(Protocol::P2p(pid))),
    }
}

impl fmt::Display for PeerHints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.encode())
    }
}

impl FromStr for PeerHints {
    type Err = PeerHintsError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::decode(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pid(n: u8) -> PeerId {
        libp2p::identity::Keypair::ed25519_from_bytes([n; 32])
            .unwrap()
            .public()
            .to_peer_id()
    }

    #[test]
    fn roundtrip() {
        let p = pid(1);
        let r = pid(2);
        let mut h = PeerHints::new(p.to_string());
        h.addrs.push("/ip4/192.0.2.1/udp/4001/quic-v1".into());
        h.relays
            .push(format!("/ip4/198.51.100.1/udp/4001/quic-v1/p2p/{r}"));
        let s = h.to_string();
        assert!(
            s.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
        assert_eq!(s.parse::<PeerHints>().unwrap(), h);
        let dial = h.dial_addrs();
        assert_eq!(dial.len(), 2);
        assert_eq!(
            dial[0].to_string(),
            format!("/ip4/192.0.2.1/udp/4001/quic-v1/p2p/{p}")
        );
        assert_eq!(
            dial[1].to_string(),
            format!("/ip4/198.51.100.1/udp/4001/quic-v1/p2p/{r}/p2p-circuit/p2p/{p}")
        );
    }

    #[test]
    fn rejects_garbage_and_bounds() {
        assert_eq!(PeerHints::decode("!!!"), Err(PeerHintsError::Encoding));
        assert_eq!(
            PeerHints::decode(&"A".repeat(PeerHints::MAX_ENCODED_LEN + 1)),
            Err(PeerHintsError::TooLong)
        );
        let bad =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"v":1,"p":"not-a-peer"}"#);
        assert_eq!(PeerHints::decode(&bad), Err(PeerHintsError::PeerId));
        let v0 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"v":0,"p":"{}"}}"#, pid(1)));
        assert_eq!(PeerHints::decode(&v0), Err(PeerHintsError::Version));
    }

    #[test]
    fn drops_invalid_and_foreign_addrs_and_caps() {
        let p = pid(1);
        let other = pid(3);
        let mut addrs: Vec<String> = vec![
            "garbage".into(),
            format!("/ip4/192.0.2.9/udp/1/quic-v1/p2p/{other}"),
        ];
        for i in 0..20 {
            addrs.push(format!("/ip4/192.0.2.{i}/udp/4001/quic-v1"));
        }
        let json = serde_json::json!({"v": 1, "p": p.to_string(), "a": addrs, "r": ["/ip4/1.2.3.4/udp/1/quic-v1"], "future": 7});
        let s = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json.to_string());
        let h = PeerHints::decode(&s).unwrap();
        assert_eq!(h.addrs.len(), PeerHints::MAX_ADDRS);
        assert!(h.relays.is_empty(), "unpinned relay must be dropped");
        // The foreign-peer address survives decode but is never dialed.
        assert!(
            h.dial_addrs()
                .iter()
                .all(|a| a.to_string().ends_with(&p.to_string()))
        );
    }
}
