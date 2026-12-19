//! Peer group authentication via PSK-derived topic isolation and HMAC verification.
//!
//! Two layers, both derived from a single user-supplied passphrase:
//! 1. **Topic isolation** — derive topic name from BLAKE3 hash so different
//!    passphrases yield different topics and peers never see each other's messages.
//! 2. **HMAC on all messages** — request-response messages carry a BLAKE3-keyed MAC.
//!    Peers without the PSK cannot forge or inject valid messages.
//!
//! ## Key derivation
//!
//! The group key is the entire security boundary: anyone who recovers it can forge
//! valid MACs and inject arbitrary writes. It is derived from the passphrase with
//! **Argon2id**, salted with the user topic. The memory-hard cost (~19 MiB, 2
//! passes) prices each offline guess at ~100 ms of CPU plus real RAM instead of
//! nanoseconds — an observer who sees a group's derived topic in cleartext (notably
//! the relay, which sees every topic) can no longer run a cheap dictionary attack
//! against it, and GPUs gain little because of the memory requirement. The salt
//! keeps derivation deterministic across peers (no coordination needed) while
//! binding the key to the deployment: the same passphrase under a different user
//! topic yields an unrelated key, so no precomputed table transfers between
//! deployments.
//!
//! Every peer of a passphrase group must run the same derivation — there is no
//! multi-version negotiation. The derived-topic prefix (`wavesync2-`) namespaces
//! this scheme's topics so any peer running an older derivation lands on a
//! different topic string and is silently ignored (never rejected).
//!
//! ## Trust model — known limitations (by design)
//!
//! The group key is a single shared symmetric secret: every member is
//! cryptographically equal. That yields a few deliberate limitations callers must
//! understand — none is a bug, but each bounds what HMAC can promise:
//!
//! - **No replay window.** The MAC intentionally excludes wall-clock time (clock skew
//!   between peers must not cause valid messages to fail), and messages carry no nonce
//!   or sequence number, so a captured authenticated message replays as authentic.
//!   CRDT idempotence neutralizes the meaningful cases — a replayed stale column change
//!   loses the `col_version` comparison and a replayed stale delete loses against a
//!   higher local clock, so replay cannot resurrect a deleted row or roll a value back.
//!   The residual cost is wasted re-processing, not divergence.
//! - **Authorship is self-asserted.** The MAC binds the message topic but not the
//!   sender's libp2p `PeerId`, and `site_id` is a sender-supplied field. Any valid
//!   member can therefore attribute a write to another `site_id` or pick one to win the
//!   deterministic conflict tiebreak. There is no intra-group least-privilege: one
//!   leaked passphrase grants full write authority to the whole dataset.
//! - **Membership is not private from the relay.** The relay/rendezvous sees a
//!   per-day id for each group (`relay_id`, rotating daily) and can enumerate the
//!   peers announcing on it within that day. Peer ids, IP addresses and push
//!   tokens are stable, so an operator correlating on those can still link days.
//!   Topic isolation hides message *content* and blocks *injection* (no key ⇒ no valid
//!   MAC), but it does not hide *who* is in a group from infrastructure that knows the
//!   topic string. What the Argon2id derivation adds: knowing the topic string no
//!   longer lets that infrastructure cheaply recover the passphrase behind it.

use subtle::ConstantTimeEq;

/// Argon2id cost parameters for group-key derivation.
///
/// Derivation happens rarely (engine build / config load), so these can be well
/// above interactive-login budgets. Values meet the OWASP Argon2id minimum
/// (19 MiB, 2 iterations, 1 lane) — heavy enough to price out GPU dictionary
/// attacks, light enough to run once on a mobile cold start.
const ARGON2_M_COST_KIB: u32 = 19_456;
const ARGON2_T_COST: u32 = 2;
const ARGON2_P_COST: u32 = 1;

/// A group authentication key.
///
/// All peers sharing the same `(passphrase, user_topic)` pair derive the same
/// `GroupKey`, enabling them to join the same sync topic and verify each other's
/// messages.
#[derive(Clone)]
pub struct GroupKey {
    key: [u8; 32],
}

impl GroupKey {
    /// Derive a group key with Argon2id over `(passphrase, salt = user_topic)`.
    ///
    /// The salt is the BLAKE3 hash of the user topic, giving a deterministic 16-byte
    /// salt every peer computes identically while still binding the key to the
    /// deployment (no cross-deployment rainbow tables). Derivation is intentionally
    /// slow (~100 ms native, seconds on wasm); call it once and cache the result.
    pub fn from_passphrase(passphrase: &str, user_topic: &str) -> Self {
        use argon2::{Algorithm, Argon2, Params, Version};

        // Deterministic per-deployment salt. Argon2 requires >= 8 bytes; use 16.
        let salt_hash = blake3::hash(user_topic.as_bytes());
        let salt = &salt_hash.as_bytes()[..16];

        let params = Params::new(ARGON2_M_COST_KIB, ARGON2_T_COST, ARGON2_P_COST, Some(32))
            .expect("static Argon2 params are valid");
        let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);

        let mut key = [0u8; 32];
        argon2
            .hash_password_into(passphrase.as_bytes(), salt, &mut key)
            .expect("Argon2id derivation with static params cannot fail");
        Self { key }
    }

    /// Derive a sync topic name from the user topic and this group key.
    ///
    /// Different passphrases and different user topics produce different topic
    /// names, providing topic-level isolation so peers in different groups never
    /// see each other's messages. The `wavesync2-` prefix namespaces this
    /// derivation scheme: a peer running an older scheme derives a different
    /// prefix and lands in the silent-ignore path instead of colliding on a
    /// same-name topic with mismatched keys (which would trigger HMAC-failure
    /// rejection and backoff churn).
    pub fn derive_topic(&self, user_topic: &str) -> String {
        let mut hasher = blake3::Hasher::new_derive_key("wavesyncdb-topic-v1");
        hasher.update(user_topic.as_bytes());
        hasher.update(&self.key);
        let hash = hasher.finalize();
        format!("wavesync2-{}", hash.to_hex())
    }

    /// Derive a rendezvous namespace from the effective topic name.
    ///
    /// Returns the effective topic as-is. Note: the engine no longer
    /// registers under this string — rendezvous, presence, mailbox and push
    /// use rotating per-day ids (`relay_id::RelayIds`) so the relay cannot
    /// link a group across days. Kept for API compatibility.
    pub fn derive_namespace(&self, user_topic: &str) -> String {
        self.derive_topic(user_topic)
    }

    /// Derive the mailbox payload-sealing key for this group.
    ///
    /// Domain separation: topic derivation uses BLAKE3's derive_key mode with
    /// the `wavesyncdb-topic-v1` context, message MACs use BLAKE3's keyed-hash
    /// mode with the raw group key, and this uses derive_key with a distinct
    /// context — three independent sub-key domains from one root. The result
    /// is the XChaCha20-Poly1305 key for `mailbox_seal`; the relay stores
    /// sealed entries without ever holding any of these keys.
    ///
    /// The context string is protocol-frozen: changing it makes every peer
    /// unable to open existing mailbox entries (a unit test pins it via a
    /// fixed test vector).
    pub(crate) fn mailbox_key(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new_derive_key("wavesyncdb-mailbox-v1");
        hasher.update(&self.key);
        *hasher.finalize().as_bytes()
    }

    /// Derive the subkey for rotating relay-facing identifiers
    /// (`relay_id::RelayIds`). Same domain-separation scheme as
    /// [`Self::mailbox_key`]: BLAKE3 derive_key with its own frozen context,
    /// so a relay id reveals nothing about the MAC key or the mailbox key.
    pub(crate) fn relay_id_key(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new_derive_key("wavesyncdb-relay-id-v1");
        hasher.update(&self.key);
        *hasher.finalize().as_bytes()
    }

    /// Compute a BLAKE3 keyed MAC over the given data.
    pub fn mac(&self, data: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&self.key, data).as_bytes()
    }

    /// Verify a BLAKE3 keyed MAC over the given data in constant time.
    ///
    /// Uses a constant-time comparison so a network attacker cannot recover a valid
    /// tag byte-by-byte from response-timing differences.
    pub fn verify(&self, data: &[u8], tag: &[u8; 32]) -> bool {
        let expected = self.mac(data);
        expected.ct_eq(tag).into()
    }
}

/// Outcome of [`GroupKey::verify_message`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MacCheck {
    /// The tag matches. Carries the verified byte length (for wire accounting).
    Valid(usize),
    /// The tag does not match. Carries the byte length (for wire accounting).
    Invalid(usize),
    /// The message could not be serialized, so nothing could be verified.
    /// Callers must DROP the message — never fall through to applying it.
    Unserializable,
}

impl MacCheck {
    /// `true` only for a verified tag. Fail-closed: anything else is "drop".
    pub fn is_valid(self) -> bool {
        matches!(self, MacCheck::Valid(_))
    }

    /// Bytes that were MAC'd, if serialization succeeded.
    pub fn wire_len(self) -> Option<usize> {
        match self {
            MacCheck::Valid(n) | MacCheck::Invalid(n) => Some(n),
            MacCheck::Unserializable => None,
        }
    }
}

impl GroupKey {
    /// Verify `tag` against the canonical serialization of `unsigned` (the
    /// message with its `hmac` field set to `None`).
    ///
    /// Exists so the "serialize, then verify" step can never fail open: a
    /// serialization error yields [`MacCheck::Unserializable`], which callers
    /// treat as a verification failure (#129). The MAC'd bytes are exactly
    /// `serde_json::to_vec(unsigned)`, unchanged from the signing side.
    pub fn verify_message<T: serde::Serialize>(&self, unsigned: &T, tag: &[u8; 32]) -> MacCheck {
        match serde_json::to_vec(unsigned) {
            Ok(bytes) if self.verify(&bytes, tag) => MacCheck::Valid(bytes.len()),
            Ok(bytes) => MacCheck::Invalid(bytes.len()),
            Err(_) => MacCheck::Unserializable,
        }
    }
}

impl std::fmt::Debug for GroupKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupKey").finish_non_exhaustive()
    }
}

// Raw-bytes escape hatch for the on-disk group-key cache (`key_cache` module)
// and browser-side KDF (wasm / `web` feature): lets a call site skip Argon2id
// entirely when a previously derived key was cached or computed off-thread,
// and lets it persist a freshly derived one. Gated on iOS (on-disk cache) +
// test (cache contract verification) + the browser targets (KDF stall
// mitigation — issue #94). wasm32 is included alongside the `web` feature
// because the browser modules compile on bare wasm32 too (same split as
// `web_sync_core`'s gate); see `connection::group_key_for_dir`'s docs.
#[cfg(any(target_os = "ios", test, feature = "web", target_arch = "wasm32"))]
impl GroupKey {
    /// Wrap a full-entropy 32-byte group key without deriving.
    ///
    /// Use this when you already hold a cryptographically-secure key derived
    /// from `(passphrase, user_topic)` outside this library — for example,
    /// an app-side KDF output or browser-side PBKDF2 in JavaScript that
    /// avoids blocking the main thread with Argon2id.
    ///
    /// **WARNING:** This constructor skips the Argon2id memory-hard stretch
    /// entirely. Feeding a low-entropy password directly here forfeits that
    /// protection against dictionary attacks. Use `GroupKey::from_passphrase`
    /// for passphrases instead; reserve `from_raw` for keys you know are
    /// already derived or sufficiently random (e.g., from `getrandom`).
    ///
    /// The caller is responsible for the bytes being a valid derivation of
    /// `(passphrase, user_topic)` for some peer in the group — this constructor
    /// does no verification.
    ///
    /// This addresses the raw-key half of issue #94 (browser main-thread KDF stall).
    pub fn from_raw(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// Raw key bytes, for persisting to the on-disk cache after derivation.
    /// The only caller (`connection::group_key_for_dir`) is compiled under
    /// `cfg(not(wasm32))` + `cfg(any(target_os = "ios", test))`, so it has a
    /// live caller only on a native ios-or-test build. Silence dead-code in
    /// every other config (plain linux/web, and all wasm32 builds).
    #[cfg_attr(
        any(target_arch = "wasm32", not(any(target_os = "ios", test))),
        allow(dead_code)
    )]
    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.key
    }

    /// Raw key bytes, for persisting a joined group's derived key to the
    /// browser's IndexedDB store (`JoinedGroupRecord::derived_key`) so a
    /// reload can rebuild the same `GroupKey` via `from_raw` without
    /// re-running the KDF or re-prompting for the passphrase.
    pub fn to_bytes(&self) -> [u8; 32] {
        self.key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A message whose serialization always fails — stands in for any future
    /// type that can't be encoded, to exercise the fail-closed branch.
    struct Unencodable;
    impl serde::Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("cannot encode"))
        }
    }

    #[test]
    fn verify_message_fails_closed_on_serialize_error() {
        let gk = GroupKey::from_passphrase("pw", "app");
        // Even the tag that would be "correct" for empty input must not pass.
        let tag = gk.mac(b"");
        let check = gk.verify_message(&Unencodable, &tag);
        assert_eq!(check, MacCheck::Unserializable);
        assert!(!check.is_valid());
        assert_eq!(check.wire_len(), None);

        // Sanity: the normal paths still behave.
        let msg = serde_json::json!({"a": 1});
        let good = gk.mac(&serde_json::to_vec(&msg).unwrap());
        assert!(gk.verify_message(&msg, &good).is_valid());
        assert!(matches!(
            gk.verify_message(&msg, &[0u8; 32]),
            MacCheck::Invalid(_)
        ));
    }

    #[test]
    fn test_deterministic_and_salted() {
        // Same (passphrase, user_topic) → same key, across independent derivations.
        let a = GroupKey::from_passphrase("my-secret", "my-app");
        let b = GroupKey::from_passphrase("my-secret", "my-app");
        assert_eq!(a.key, b.key);

        // Salt = user_topic: the same passphrase under a different user topic yields a
        // different key, defeating cross-deployment precomputation.
        let c = GroupKey::from_passphrase("my-secret", "other-app");
        assert_ne!(a.key, c.key);
    }

    #[test]
    fn test_different_passphrases_different_keys() {
        let k1 = GroupKey::from_passphrase("alpha", "app");
        let k2 = GroupKey::from_passphrase("beta", "app");
        assert_ne!(k1.key, k2.key);
    }

    #[test]
    fn test_peers_agree_on_topic() {
        // Two independent nodes with the same passphrase+user_topic land on the
        // same derived topic — the property group formation relies on.
        let a = GroupKey::from_passphrase("shared-pw", "roommates");
        let b = GroupKey::from_passphrase("shared-pw", "roommates");
        assert_eq!(a.derive_topic("roommates"), b.derive_topic("roommates"));
    }

    #[test]
    fn test_different_passphrases_different_topics() {
        let k1 = GroupKey::from_passphrase("alpha", "my-app");
        let k2 = GroupKey::from_passphrase("beta", "my-app");
        let t1 = k1.derive_topic("my-app");
        let t2 = k2.derive_topic("my-app");
        assert_ne!(t1, t2);
        assert!(t1.starts_with("wavesync2-"));
        assert!(t2.starts_with("wavesync2-"));
    }

    #[test]
    fn test_topic_derivation_deterministic() {
        let k = GroupKey::from_passphrase("test", "app");
        let t1 = k.derive_topic("app");
        let t2 = k.derive_topic("app");
        assert_eq!(t1, t2);
    }

    #[test]
    fn test_mac_roundtrip_and_tamper() {
        let k = GroupKey::from_passphrase("secret", "app");
        let data = b"hello world";
        let tag = k.mac(data);
        assert!(k.verify(data, &tag));
        assert!(!k.verify(b"tampered", &tag));
    }

    #[test]
    fn test_mac_wrong_key() {
        let k1 = GroupKey::from_passphrase("key1", "app");
        let k2 = GroupKey::from_passphrase("key2", "app");
        let data = b"hello world";
        let tag = k1.mac(data);
        assert!(!k2.verify(data, &tag));
    }

    #[test]
    #[cfg(any(target_os = "ios", test, feature = "web"))]
    fn test_from_raw_topic_derivation() {
        // Raw-key initialization produces valid topic derivation.
        let k = GroupKey::from_raw([1u8; 32]);
        let t = k.derive_topic("example-app");
        assert!(
            t.starts_with("wavesync2-"),
            "Topic should be namespaced with wavesync2- prefix, got: {}",
            t
        );
    }

    #[test]
    #[cfg(any(target_os = "ios", test, feature = "web"))]
    fn test_from_raw_different_keys_different_topics() {
        // Two different raw keys derive different topics for the same user topic.
        let k1 = GroupKey::from_raw([1u8; 32]);
        let k2 = GroupKey::from_raw([2u8; 32]);
        let t1 = k1.derive_topic("shared-app");
        let t2 = k2.derive_topic("shared-app");
        assert_ne!(t1, t2, "Different raw keys should yield different topics");
        assert!(t1.starts_with("wavesync2-"));
        assert!(t2.starts_with("wavesync2-"));
    }

    /// f64 values whose JSON text does NOT survive a parse→print round trip
    /// through serde_json's default (fast, ≤1 ULP off) float parser. Found by
    /// a fixed-seed xorshift64* sweep of 100k values (half decimals in
    /// [0, 1e4), half raw bit patterns): 18,776 failed before exact parsing
    /// was enabled — ~8% of the "ordinary" decimals, ~30% of raw patterns.
    /// Stored as bit patterns so the test does not itself depend on parsing.
    pub(crate) const HARD_F64_BITS: &[u64] = &[
        0x408c566227553ce7, // 906.7979265841685 (the #121 report)
        0x40955a0fca3151a4, // 1366.5154197412567
        0x40955c8377f69d6e, // 1367.1283873113239
        0x409e713593620ba6, // 1948.3023200339899
        0x40c30d8fbb82cd94, // 9755.122909880047
        0x407787d55138f330, // 376.48957941289973
        0x40c1fbf296d977c3, // 9207.895228560903
        0x40c27aadd189e64d, // 9461.357957112743
        0x40c206cfc7442de9, // 9229.623268625657
        0x40c368056f4ae0e0, // 9936.042458877375
        0x4098c9a05894065e, // 1586.4065878991019
        0x406c0b91e37a2491, // 224.36155866485618
        0x40c297d722c5752b, // 9519.680748636447
        0x408c7f80cea29b68, // 911.9378941253353
        0x409cfb385cc3e7d9, // 1854.8050413713702
        0x40c227a4a8626933, // 9295.286388684623
        0x40acc46dee6d4db2, // 3682.2147096783965
        0x3c9ae8905bd77ae6, // 9.335744933994957e-17
        0xac76aeb5a047dbc6, // -1.6990709035471285e-94
        0x6786d31b243ac0a4, // 5.084767197776064e+190
        0xe2c9ab92ef636718, // -7.568625859645095e+167
        0x88048db0941040fb, // -4.86316685362126e-270
        0x8e8c2e8e1c50c30a, // -1.352455665809795e-238
        0x1d9cd265caf9aaae, // 4.887699450767311e-166
        0x0f7a4199ab0018f9, // 4.128916481009046e-234
        0x047e5413ef331597, // 4.9793661468752357e-287
        0xf2a4cdf6b08ccfac, // -1.7756801181717152e+244
        0x0f3d9de53f6ef4b2, // 2.9108593979880105e-235
        0x090c066ce32f7b0f, // 4.3457124274385074e-265
        0xb669f0d1dedd2e28, // -1.4199479060737825e-46
        0x0909942274b9b172, // 3.9663538924842084e-265
        0x368bb671fcd0dcab, // 6.067770540502407e-46
        0xa06ea8985c782934, // -1.8292967803677796e-152
    ];

    fn hard_changes() -> Vec<crate::messages::ColumnChange> {
        use crate::messages::{ColumnChange, NodeId};
        HARD_F64_BITS
            .iter()
            .enumerate()
            .map(|(i, bits)| ColumnChange {
                table: "readings".into(),
                pk: format!("r{i}").as_str().into(),
                cid: "value".into(),
                val: Some(serde_json::Value::from(f64::from_bits(*bits))),
                site_id: NodeId([7u8; 16]),
                col_version: 1,
                cl: 1,
                seq: i as u32,
                db_version: 3,
                deleted_ts: None,
            })
            .collect()
    }

    /// #121: a receiver re-serializes the PARSED message to verify the MAC.
    /// Every hard value must verify — both on the real-time push path and on
    /// the catch-up `ChangesetResponse` path — exactly as an honest sender
    /// signed it, and the parsed f64 must be bit-identical to what was sent.
    #[test]
    fn hmac_verifies_after_wire_roundtrip_of_hard_f64_values() {
        use crate::messages::{NodeId, SyncChangeset};
        use crate::protocol::{SyncRequest, SyncResponse};
        let gk = GroupKey::from_raw([42u8; 32]);
        let mut failed = Vec::new();

        for change in hard_changes() {
            let sent_bits = change
                .val
                .as_ref()
                .and_then(|v| v.as_f64())
                .unwrap()
                .to_bits();
            // ── Push (real-time fan-out) ──
            let changeset = SyncChangeset {
                site_id: NodeId([7u8; 16]),
                db_version: 3,
                changes: vec![change.clone()],
            };
            let unsigned = SyncRequest::Push {
                changeset,
                topic: "t".into(),
                hmac: None,
            };
            let tag = gk.mac(&serde_json::to_vec(&unsigned).unwrap());
            let SyncRequest::Push {
                changeset, topic, ..
            } = unsigned
            else {
                unreachable!()
            };
            let wire = serde_json::to_vec(&SyncRequest::Push {
                changeset,
                topic,
                hmac: Some(tag),
            })
            .unwrap();
            let SyncRequest::Push {
                changeset, topic, ..
            } = serde_json::from_slice::<SyncRequest>(&wire).unwrap()
            else {
                panic!("decoded a different variant")
            };
            let got_bits = changeset.changes[0]
                .val
                .as_ref()
                .and_then(|v| v.as_f64())
                .unwrap()
                .to_bits();
            let push_ok = gk
                .verify_message(
                    &SyncRequest::Push {
                        changeset,
                        topic,
                        hmac: None,
                    },
                    &tag,
                )
                .is_valid();

            // ── ChangesetResponse (catch-up) ──
            let resp = |hmac| SyncResponse::ChangesetResponse {
                changes: vec![change.clone()],
                my_db_version: 3,
                your_last_db_version: 0,
                site_id: NodeId([7u8; 16]),
                topic: "t".into(),
                hmac,
            };
            let rtag = gk.mac(&serde_json::to_vec(&resp(None)).unwrap());
            let rwire = serde_json::to_vec(&resp(Some(rtag))).unwrap();
            let SyncResponse::ChangesetResponse {
                changes,
                my_db_version,
                your_last_db_version,
                site_id,
                topic,
                ..
            } = serde_json::from_slice::<SyncResponse>(&rwire).unwrap()
            else {
                panic!("decoded a different variant")
            };
            let resp_ok = gk
                .verify_message(
                    &SyncResponse::ChangesetResponse {
                        changes,
                        my_db_version,
                        your_last_db_version,
                        site_id,
                        topic,
                        hmac: None,
                    },
                    &rtag,
                )
                .is_valid();

            if got_bits != sent_bits || !push_ok || !resp_ok {
                failed.push((f64::from_bits(sent_bits), push_ok, resp_ok));
            }
        }
        assert!(
            failed.is_empty(),
            "{} of {} hard f64 values failed the wire round trip / MAC verify \
             (value, push_ok, response_ok): {failed:?}",
            failed.len(),
            HARD_F64_BITS.len()
        );
    }

    /// Re-serialization stability for the other value shapes a cell can
    /// carry (#121 audit): signed zero, integer extremes (u64 above i64::MAX
    /// and i64::MIN take different `Number` representations), and strings
    /// needing escapes. Each must survive the wire round trip unchanged.
    #[test]
    fn hmac_verifies_for_other_cell_value_shapes() {
        use crate::messages::{NodeId, SyncChangeset};
        use crate::protocol::SyncRequest;
        let gk = GroupKey::from_raw([43u8; 32]);
        let values = vec![
            serde_json::json!(-0.0),
            serde_json::json!(0.0),
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MIN),
            serde_json::json!(i64::MAX as u64 + 1),
            serde_json::json!(1e300),
            serde_json::json!(f64::MIN_POSITIVE),
            serde_json::json!(5e-324),
            serde_json::json!(
                "quote\" back\\ ctl\u{1} tab\t nl\n uni ü 日本 \u{1F600} del\u{7f} ls\u{2028}"
            ),
            serde_json::Value::Null,
        ];
        for v in values {
            let mut change = hard_changes().remove(0);
            change.val = Some(v.clone());
            let unsigned = SyncRequest::Push {
                changeset: SyncChangeset {
                    site_id: NodeId([7u8; 16]),
                    db_version: 3,
                    changes: vec![change],
                },
                topic: "t".into(),
                hmac: None,
            };
            let bytes = serde_json::to_vec(&unsigned).unwrap();
            let tag = gk.mac(&bytes);
            let parsed: SyncRequest = serde_json::from_slice(&bytes).unwrap();
            assert!(
                gk.verify_message(&parsed, &tag).is_valid(),
                "value {v} did not re-serialize to the MAC'd bytes"
            );
        }
    }
}
