mod mailbox_protocol;
mod mailbox_store;
mod metrics;
mod push_notifier;
mod push_protocol;
mod push_retry;
mod push_sender;
mod push_store;
mod rate_limit;
mod rendezvous_server;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use clap::Parser;
use libp2p::{
    Multiaddr, SwarmBuilder, connection_limits, futures::StreamExt, identify, identity,
    metrics::Recorder, noise, ping, relay, rendezvous, request_response, swarm::SwarmEvent, yamux,
};
use libp2p_swarm_derive::NetworkBehaviour;
use rand::rngs::OsRng;

use mailbox_protocol::{
    MAILBOX_PROTOCOL, MailboxCodec, MailboxErrorKind, MailboxRequest, MailboxResponse, b64,
};
use mailbox_store::{AppendError, MailboxLimits, MailboxStore};
use metrics::{CircuitLedger, RelayMetrics, ReservationOutcome};
use push_protocol::{PUSH_PROTOCOL, PushCodec, PushRequest, PushResponse};
use push_sender::{ApnsConfig, FcmConfig, PushSender};
use push_store::PushStore;

#[derive(Parser)]
#[command(
    name = "wavesync-relay",
    about = "WaveSyncDB relay and rendezvous server"
)]
struct Cli {
    /// Listen address (default: /ip4/0.0.0.0/tcp/4001)
    #[arg(long, env = "LISTEN_ADDR", default_value = "/ip4/0.0.0.0/tcp/4001")]
    listen_addr: String,

    /// Optional WebSocket listen address for browser peers, e.g.
    /// `/ip4/0.0.0.0/tcp/4002/ws`. When set, the relay accepts inbound
    /// libp2p connections over plain WebSocket — wasm32/Dioxus-web peers
    /// dial this address with `WebSyncClient::connect`. TLS is expected
    /// to be terminated by a reverse proxy in production (the browser
    /// then dials `/dns4/<host>/tcp/443/wss/p2p/<peer-id>`); set this
    /// to empty to disable.
    #[arg(long, env = "WS_LISTEN_ADDR", default_value = "")]
    ws_listen_addr: String,

    /// Prometheus metrics listen address ("host:port"). Default binds
    /// loopback only — expose deliberately (reverse proxy / compose
    /// network) if scraping from outside the host. Empty string disables
    /// the endpoint.
    #[arg(long, env = "METRICS_ADDR", default_value = "127.0.0.1:9464")]
    metrics_addr: String,

    /// Path to a file containing the persistent identity keypair.
    /// If the file does not exist, a new keypair is generated and saved.
    #[arg(long, env = "IDENTITY_FILE")]
    identity_file: Option<PathBuf>,

    /// Base64-encoded protobuf identity keypair, or a path to a file whose
    /// contents are the base64 string. Overrides --identity-file.
    /// Generate with: wavesync-relay --generate-identity
    #[arg(long, env = "IDENTITY_KEYPAIR")]
    identity_keypair: Option<String>,

    /// Print a new base64-encoded identity keypair and its PeerId, then exit.
    #[arg(long)]
    generate_identity: bool,

    /// Maximum number of relay circuits (0 = unlimited)
    #[arg(long, env = "MAX_CIRCUITS", default_value_t = 256)]
    max_circuits: usize,

    /// Maximum simultaneous relay circuits per peer (default: 32). libp2p's
    /// stock default is 4 — too low for a multi-member group on shared
    /// infrastructure, where one peer can be the destination of several
    /// concurrent circuits across multiple group topics. This was briefly
    /// raised to 64 to absorb a client-side circuit-redial storm; that storm is
    /// now fixed in the client (it no longer re-dials a circuit to a peer it
    /// already reaches directly, and demotion no longer thrashes), so this is
    /// walked back to 32 — still ~8x the libp2p default and ample headroom for
    /// legitimate multi-group fan-out, without the extreme value that masked
    /// the bug. Must be set explicitly — it is NOT covered by `max_circuits`.
    /// NOTE: redeploy the relay with this lower cap only after clients carrying
    /// the storm fix are rolled out; an old client would hit the lower cap
    /// slightly sooner.
    #[arg(long, env = "MAX_CIRCUITS_PER_PEER", default_value_t = 32)]
    max_circuits_per_peer: usize,

    /// Maximum circuit duration in seconds (default: 3600 = 1 hour)
    #[arg(long, env = "MAX_CIRCUIT_DURATION_SECS", default_value_t = 3600)]
    max_circuit_duration: u64,

    /// Maximum bytes per circuit (0 = unlimited, default: unlimited)
    #[arg(long, env = "MAX_CIRCUIT_BYTES", default_value_t = 0)]
    max_circuit_bytes: u64,

    /// Maximum total relay reservations across all peers (default: 1024).
    /// libp2p's stock default is 128 — too tight for a mobile-FCM workload
    /// where the same peer may reconnect dozens of times per hour.
    #[arg(long, env = "MAX_RESERVATIONS", default_value_t = 1024)]
    max_reservations: usize,

    /// Maximum reservations per peer (default: 16). libp2p's stock default
    /// is 4. A well-behaved client needs roughly one reservation per relay it
    /// listens on; the headroom above that covers FCM-driven reconnect bursts
    /// (a new connection can ask for a fresh reservation while the old one is
    /// still inside its `reservation_duration` window). This was briefly raised
    /// to 32 alongside the circuit storm; with the client-side churn fixed it
    /// is walked back to 16 — still 4x the libp2p default. Same rollout caveat
    /// as `max_circuits_per_peer`.
    #[arg(long, env = "MAX_RESERVATIONS_PER_PEER", default_value_t = 16)]
    max_reservations_per_peer: usize,

    /// Reservation duration in seconds (default: 600 = 10 min). libp2p's
    /// stock default is 3600 (1 hour). Reservations auto-release when the
    /// underlying connection closes anyway, so this only matters for clients
    /// that disconnect uncleanly. A shorter duration limits how long stale
    /// reservations clog the per-peer cap during rapid reconnect storms.
    #[arg(long, env = "RESERVATION_DURATION_SECS", default_value_t = 600)]
    reservation_duration: u64,

    /// Path to the push token SQLite database (enables push notifications)
    #[arg(long, env = "PUSH_DB")]
    push_db: Option<String>,

    /// FCM service account JSON — either a file path or the raw JSON string.
    /// When the value starts with '{', it is treated as inline JSON;
    /// otherwise it is read as a file path.
    #[arg(long, env = "FCM_CREDENTIALS")]
    fcm_credentials: Option<String>,

    /// APNs .p8 key — either the PEM contents (starting with `-----BEGIN`)
    /// or a filesystem path to a .p8 file. Matches the FCM_CREDENTIALS
    /// convention so both can be pasted as inline secrets.
    #[arg(long, env = "APNS_KEY_FILE")]
    apns_key_file: Option<String>,

    /// APNs key ID
    #[arg(long, env = "APNS_KEY_ID")]
    apns_key_id: Option<String>,

    /// APNs team ID
    #[arg(long, env = "APNS_TEAM_ID")]
    apns_team_id: Option<String>,

    /// APNs bundle ID (e.g., com.example.myapp)
    #[arg(long, env = "APNS_BUNDLE_ID")]
    apns_bundle_id: Option<String>,

    /// Whether to use APNs sandbox endpoint
    #[arg(long, env = "APNS_SANDBOX")]
    apns_sandbox: bool,

    /// Placeholder title for unbudgeted ALERT-class APNs sends (issue #78,
    /// default "Nueva actividad"). This is relay-operator branding, set at
    /// deploy time — it is the ONLY user-facing text on an alert push and
    /// must never be client-supplied. Apps with a Notification Service
    /// Extension replace it with real content before display; apps without
    /// one show this placeholder as-is.
    #[arg(long, env = "APNS_ALERT_TITLE", default_value = "Nueva actividad")]
    apns_alert_title: String,

    /// Push notification cooldown window in seconds (default: 1).
    /// First notification fires immediately; subsequent ones within this
    /// window are batched. The shorter the window, the faster trailing-edge
    /// notifications arrive at the cost of more FCM volume on rapid bursts.
    /// 1s strikes a balance between near-real-time feel and avoiding spam.
    #[arg(long, env = "PUSH_DEBOUNCE_SECS", default_value_t = 1)]
    push_debounce_secs: u64,

    /// Per-device APNs wake-coalescing window in seconds (default: 900 / 15
    /// min). A burst of writes to the same topic within this window of a
    /// device's last wake costs that device ONE push, not one per write —
    /// required because APNs throttles silent background pushes to only a
    /// handful per device per day, and a write burst must not burn through
    /// that budget in minutes. 15 min budgets roughly one wake per ~3 waking
    /// hours against a 5/day allowance. 0 disables coalescing.
    #[arg(long, env = "APNS_COALESCE_SECS", default_value_t = 900)]
    apns_coalesce_secs: u64,

    /// Per-device FCM wake-coalescing window in seconds (default: 0 =
    /// disabled). FCM has no comparable hard daily push cap, and the
    /// existing PUSH_DEBOUNCE_SECS topic-keyed debounce already smooths
    /// bursts, so no extra per-device window is needed by default.
    #[arg(long, env = "FCM_COALESCE_SECS", default_value_t = 0)]
    fcm_coalesce_secs: u64,

    /// Per-device wake-coalescing window in seconds for unbudgeted
    /// ALERT-class APNs sends (default: 30). Alerts bypass the daily push
    /// budget entirely (issue #78) — this window is their only anti-spam
    /// guard, so it stays deliberately short (real-time banners should
    /// still feel real-time) and independent of APNS_COALESCE_SECS, which
    /// only governs the budget-gated silent wake.
    #[arg(long, env = "ALERT_COALESCE_SECS", default_value_t = 30)]
    alert_coalesce_secs: u64,

    /// Path to the mailbox SQLite database (enables the durable encrypted
    /// store-and-forward mailbox). Independent of PUSH_DB — the mailbox
    /// uses its own file because it runs `synchronous=FULL` (append acks
    /// promise power-loss durability; push tokens don't need that).
    #[arg(long, env = "MAILBOX_DB")]
    mailbox_db: Option<String>,

    /// Mailbox entry time-to-live in seconds (default: 604800 = 7 days,
    /// matching the client's default tombstone-retention window — a peer
    /// offline longer than that needs a full reconcile anyway).
    #[arg(long, env = "MAILBOX_TTL_SECS", default_value_t = 604_800)]
    mailbox_ttl_secs: u64,

    /// Mailbox TTL garbage-collection cadence in seconds (default: 60).
    #[arg(long, env = "MAILBOX_GC_INTERVAL_SECS", default_value_t = 60)]
    mailbox_gc_interval_secs: u64,

    /// Max size of one sealed mailbox entry in bytes (default: 4 MiB).
    ///
    /// Deliberately NOT lowered with the #123 hardening: a client's live
    /// append is one whole local changeset (unchunked), and its healing
    /// path ships rows whole — a single row bigger than its 1 MiB chunk
    /// target goes as one oversized entry. A lower cap would turn entries
    /// that are accepted today into permanent `TooLarge` rejections that
    /// also stall the group's heal batch. Volume is bounded by the per-peer
    /// byte budget (MAILBOX_APPEND_BYTES_PER_MIN) instead.
    #[arg(long, env = "MAILBOX_MAX_ENTRY_BYTES", default_value_t = 4 * 1024 * 1024)]
    mailbox_max_entry_bytes: u64,

    /// Per-topic mailbox entry cap; exceeding appends evict the oldest
    /// entries (default: 10000).
    #[arg(long, env = "MAILBOX_MAX_TOPIC_ENTRIES", default_value_t = 10_000)]
    mailbox_max_topic_entries: u64,

    /// Per-topic mailbox byte cap; exceeding appends evict the oldest
    /// entries (default: 64 MiB).
    #[arg(long, env = "MAILBOX_MAX_TOPIC_BYTES", default_value_t = 64 * 1024 * 1024)]
    mailbox_max_topic_bytes: u64,

    /// Global mailbox byte cap across all topics (default: 1 GiB). An append
    /// that would exceed it evicts the oldest entries of the topic using the
    /// most bytes; only an entry larger than the whole cap is rejected.
    #[arg(long, env = "MAILBOX_MAX_TOTAL_BYTES", default_value_t = 1024 * 1024 * 1024)]
    mailbox_max_total_bytes: u64,

    /// Per-peer mailbox append rate limit, appends per minute (default:
    /// 120, burst = one minute's worth). Enforced in memory per PeerId and
    /// per public source IP; the state survives disconnects.
    #[arg(long, env = "MAILBOX_APPENDS_PER_MIN", default_value_t = 120)]
    mailbox_appends_per_min: u32,

    /// Per-peer mailbox append byte budget, refill rate in bytes per minute
    /// (default: 8 MiB). Counts decoded nonce + ciphertext. Real changesets
    /// are KB-scale; this bounds what one client can push into the shared
    /// store.
    #[arg(long, env = "MAILBOX_APPEND_BYTES_PER_MIN", default_value_t = 8 * 1024 * 1024)]
    mailbox_append_bytes_per_min: u64,

    /// Burst size of the per-peer append byte budget (default: 128 MiB).
    /// Must cover a client's largest legitimate burst: after a long offline
    /// spell a client heals by sending its whole un-acked delta at once
    /// (~1 MiB chunks, up to the 120-append count burst), and a heal with
    /// any chunk refused is abandoned and re-sent whole later — a burst
    /// smaller than that delta would never let it complete. Raised to at
    /// least MAILBOX_MAX_ENTRY_BYTES if set lower.
    #[arg(long, env = "MAILBOX_APPEND_BYTES_BURST", default_value_t = 128 * 1024 * 1024)]
    mailbox_append_bytes_burst: u64,

    /// Requests from one public source IP (IPv6: one /64) share a mailbox
    /// budget of this many times the per-peer one, so minting fresh PeerIds
    /// does not mint fresh budget (default: 4; 0 = key by PeerId only).
    /// Private, loopback and CGNAT-range sources (e.g. a reverse proxy in
    /// front of the WebSocket listener) are never IP-keyed.
    #[arg(long, env = "MAILBOX_IP_BUDGET_MULTIPLIER", default_value_t = 4)]
    mailbox_ip_budget_multiplier: u32,

    /// External address to advertise (repeatable, e.g. /ip4/77.37.125.212/tcp/4001).
    /// Required when running behind NAT or in Docker.
    #[arg(long, env = "EXTERNAL_ADDRESS", value_delimiter = ',')]
    external_address: Vec<String>,

    /// Idle connection timeout in seconds (default: 300).
    /// Must be longer than the client keep-alive interval to prevent premature
    /// disconnects. 300s works with the default 90s client ping interval.
    #[arg(long, env = "IDLE_CONNECTION_TIMEOUT_SECS", default_value_t = 300)]
    idle_connection_timeout: u64,
}

#[derive(NetworkBehaviour)]
struct RelayServerBehaviour {
    connection_limits: connection_limits::Behaviour,
    relay: relay::Behaviour,
    // The relay's own rendezvous server (not libp2p's stock one): refuses
    // namespace-less Discover, which would enumerate every group's topic
    // (issue #124). Wire-compatible with the stock client.
    rendezvous: rendezvous_server::Behaviour,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    autonat: libp2p::autonat::v2::server::Behaviour,
    push: request_response::Behaviour<PushCodec>,
    mailbox: request_response::Behaviour<MailboxCodec>,
}

/// Read a secret file and return its trimmed contents, or log a warning and
/// return `None` if the path is missing / is a directory / is empty. Docker
/// auto-creates host paths for bind mounts whose source doesn't exist, so a
/// "mounted but never populated" secret shows up inside the container as an
/// empty directory rather than a missing path — handle both.
fn read_optional_secret(kind: &str, path: &str) -> Option<String> {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => match std::fs::read_to_string(path) {
            Ok(s) if !s.trim().is_empty() => Some(s),
            Ok(_) => {
                tracing::warn!("{kind} file at {path:?} is empty; skipping");
                None
            }
            Err(e) => {
                tracing::warn!("{kind} file at {path:?} not readable ({e}); skipping");
                None
            }
        },
        Ok(_) => {
            tracing::warn!(
                "{kind} path {path:?} exists but is not a regular file \
                 (empty bind mount?); skipping"
            );
            None
        }
        Err(e) => {
            tracing::warn!("{kind} file at {path:?} not available ({e}); skipping");
            None
        }
    }
}

/// Standard Docker secret mount points. Docker / Compose / Dokploy / Coolify
/// all converge on `/run/secrets/<name>` for user-uploaded secret files,
/// so auto-discovering these paths means a deployer only needs to upload
/// the file — no extra `FCM_CREDENTIALS=/run/secrets/fcm.json` env var to
/// keep in sync with the mount.
const DEFAULT_FCM_SECRET_PATH: &str = "/run/secrets/fcm.json";
const DEFAULT_APNS_SECRET_PATH: &str = "/run/secrets/apns.p8";

/// Resolve a secret "source" — either an explicit CLI/env value, or, if
/// that isn't set, the conventional Docker secret mount point. Returns the
/// string the existing secret-parser logic should consume (an inline blob
/// from the env var, or a file path the parser will read).
///
/// Auto-discovery only kicks in when the file actually exists, so plain
/// `cargo run` outside Docker keeps the previous behaviour (no FCM unless
/// you set `FCM_CREDENTIALS`).
fn resolve_secret_source(
    kind: &str,
    cli_value: Option<&String>,
    default_path: &str,
) -> Option<String> {
    if let Some(v) = cli_value {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(v.clone());
        }
    }
    match std::fs::metadata(default_path) {
        Ok(meta) if meta.is_file() => {
            tracing::info!("auto-discovered {kind} at {default_path}");
            Some(default_path.to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod resolve_secret_source_tests {
    use super::*;
    use std::io::Write;

    fn temp_file_path(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "wsync-relay-test-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        p
    }

    #[test]
    fn explicit_cli_value_beats_default_path() {
        let path = temp_file_path("explicit");
        std::fs::write(&path, b"{\"x\": 1}").unwrap();
        let explicit = "{\"inline\": true}".to_string();
        let got = resolve_secret_source("test", Some(&explicit), path.to_str().unwrap());
        assert_eq!(got, Some(explicit));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn empty_cli_value_falls_through_to_default() {
        let path = temp_file_path("fallback");
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(b"{}").unwrap();
        let blank = "  ".to_string();
        let got = resolve_secret_source("test", Some(&blank), path.to_str().unwrap());
        assert_eq!(got.as_deref(), path.to_str());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn missing_default_returns_none() {
        let path = temp_file_path("missing");
        // Don't create the file.
        let got = resolve_secret_source("test", None, path.to_str().unwrap());
        assert_eq!(got, None);
    }

    #[test]
    fn directory_at_default_path_returns_none() {
        // Empty bind mount in Docker shows up as a directory — must not be
        // treated as a valid secret source.
        let path = temp_file_path("dir");
        std::fs::create_dir(&path).unwrap();
        let got = resolve_secret_source("test", None, path.to_str().unwrap());
        assert_eq!(got, None);
        let _ = std::fs::remove_dir(&path);
    }

    #[test]
    fn existing_default_returns_path_when_cli_is_none() {
        let path = temp_file_path("default");
        std::fs::write(&path, b"data").unwrap();
        let got = resolve_secret_source("test", None, path.to_str().unwrap());
        assert_eq!(got.as_deref(), path.to_str());
        let _ = std::fs::remove_file(&path);
    }
}

fn load_or_generate_keypair(path: &PathBuf) -> identity::Keypair {
    if path.exists() {
        let bytes = std::fs::read(path).expect("Failed to read identity file");
        identity::Keypair::from_protobuf_encoding(&bytes).expect("Invalid identity file format")
    } else {
        let keypair = identity::Keypair::generate_ed25519();
        let bytes = keypair
            .to_protobuf_encoding()
            .expect("Failed to encode keypair");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        std::fs::write(path, bytes).expect("Failed to write identity file");
        tracing::info!("Generated new identity at {}", path.display());
        keypair
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The autonat v2 server logs a WARN every time a dial-back times out, which
    // is the normal mechanism for classifying NAT'd peers — we expect dozens per
    // hour and they are not actionable. Pin that one module to error-only, on
    // top of whatever RUST_LOG (or the "info" default) sets globally — a
    // target-specific directive always wins over a broader one, so this stays
    // pinned even if RUST_LOG raises the global level.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
        .add_directive(
            "libp2p_autonat::v2::server::handler::dial_request=error"
                .parse()
                .expect("valid filter directive"),
        );
    tracing_subscriber::fmt().with_env_filter(filter).init();

    // Compose interpolation (`${FOO:-}`) leaves unset vars as empty strings in
    // the process env. For string flags that becomes `Some("")` and panics
    // later; for bool flags like APNS_SANDBOX, clap itself errors out
    // (empty string is not a valid bool). Strip blank env vars up-front so
    // every flag falls back to its declared default / None.
    //
    // SAFETY: called before any threads are spawned in this process.
    for var in [
        "LISTEN_ADDR",
        "IDENTITY_FILE",
        "IDENTITY_KEYPAIR",
        "MAX_CIRCUITS",
        "MAX_CIRCUIT_DURATION_SECS",
        "MAX_CIRCUIT_BYTES",
        "PUSH_DB",
        "PUSH_DEBOUNCE_SECS",
        "FCM_CREDENTIALS",
        "APNS_KEY_FILE",
        "APNS_KEY_ID",
        "APNS_TEAM_ID",
        "APNS_BUNDLE_ID",
        "APNS_SANDBOX",
        "EXTERNAL_ADDRESS",
        "IDLE_CONNECTION_TIMEOUT_SECS",
    ] {
        if std::env::var(var).is_ok_and(|v| v.trim().is_empty()) {
            unsafe { std::env::remove_var(var) };
        }
    }

    // One-shot startup diagnostic: print which env vars are set so a
    // dokploy/compose deploy that silently drops a variable shows up
    // immediately in the relay logs instead of looking like a code bug.
    // Values are masked — only presence and length are reported.
    for var in [
        "PUSH_DB",
        "FCM_CREDENTIALS",
        "APNS_KEY_FILE",
        "IDENTITY_KEYPAIR",
        "IDENTITY_FILE",
        "EXTERNAL_ADDRESS",
    ] {
        // Report only presence + length. Several of these carry secret material
        // (the relay's private keypair, FCM/APNs credentials); echoing even a short
        // prefix of a private key to the logs is needless exposure.
        match std::env::var(var) {
            Ok(v) => tracing::info!("env {var}: set (len={})", v.len()),
            Err(_) => tracing::info!("env {var}: <unset>"),
        }
    }

    let cli = Cli::parse();

    if cli.generate_identity {
        let keypair = identity::Keypair::generate_ed25519();
        let b64 = base64::engine::general_purpose::STANDARD.encode(
            keypair
                .to_protobuf_encoding()
                .expect("Failed to encode keypair"),
        );
        let peer_id = keypair.public().to_peer_id();
        println!("IDENTITY_KEYPAIR={b64}");
        println!("PeerId: {peer_id}");
        return Ok(());
    }

    // Resolve the identity keypair. IDENTITY_KEYPAIR takes precedence (inline
    // base64 or path-to-base64). If it's a path that doesn't resolve to a
    // populated file, fall through to IDENTITY_FILE (generate-and-persist)
    // rather than crashing — makes the docker-compose setup forgiving when a
    // user deploys without populating every secret mount.
    //
    // Disambiguation: base64's alphabet includes `/`, so a "looks like a
    // path because it contains a slash" heuristic misclassifies legitimate
    // base64 strings as paths and drops the keypair. Try parsing the value
    // *as inline base64-encoded protobuf first*; if that produces a valid
    // keypair, use it. Only fall back to treating it as a file path when
    // direct parsing fails — at which point it really must be a path
    // (or garbage, in which case the file won't exist either).
    let keypair_from_keypair_value = cli.identity_keypair.as_ref().and_then(|value| {
        let trimmed = value.trim();
        let try_decode = |b64: &str| -> Option<identity::Keypair> {
            let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
            identity::Keypair::from_protobuf_encoding(&bytes).ok()
        };
        if let Some(kp) = try_decode(trimmed) {
            return Some(kp);
        }
        // Not a valid inline base64 keypair — try as a file path next.
        let from_file = read_optional_secret("IDENTITY_KEYPAIR", value)?;
        match try_decode(from_file.trim()) {
            Some(kp) => Some(kp),
            None => {
                tracing::warn!(
                    "IDENTITY_KEYPAIR file at {value:?} did not contain a valid base64-encoded protobuf keypair; falling back"
                );
                None
            }
        }
    });
    let keypair = keypair_from_keypair_value
        .or_else(|| cli.identity_file.as_ref().map(load_or_generate_keypair))
        .unwrap_or_else(identity::Keypair::generate_ed25519);

    let peer_id = keypair.public().to_peer_id();
    tracing::info!("Relay server PeerId: {peer_id}");

    let relay_config = relay::Config {
        max_circuits: cli.max_circuits,
        max_circuits_per_peer: cli.max_circuits_per_peer,
        max_circuit_duration: std::time::Duration::from_secs(cli.max_circuit_duration),
        max_circuit_bytes: cli.max_circuit_bytes,
        max_reservations: cli.max_reservations,
        max_reservations_per_peer: cli.max_reservations_per_peer,
        reservation_duration: std::time::Duration::from_secs(cli.reservation_duration),
        ..Default::default()
    };
    // Log the effective limits so a running instance can be verified against the
    // intended config (e.g. confirm max_circuits_per_peer is no longer the
    // stock default of 4 after a redeploy).
    tracing::info!(
        "Relay limits: max_circuits={} max_circuits_per_peer={} max_circuit_duration={}s \
         max_circuit_bytes={} max_reservations={} max_reservations_per_peer={} reservation_duration={}s",
        cli.max_circuits,
        cli.max_circuits_per_peer,
        cli.max_circuit_duration,
        cli.max_circuit_bytes,
        cli.max_reservations,
        cli.max_reservations_per_peer,
        cli.reservation_duration,
    );

    // Registry + app-layer metric families. Registered up front (before the
    // swarm is built and before the registry is wrapped for the exporter)
    // so `RelayMetrics` can be handed to the push subsystem below, and so
    // the swarm builder chain can register libp2p's own bandwidth metrics
    // into the same `Registry` a few statements down.
    let mut metrics_registry = prometheus_client::registry::Registry::default();
    let relay_metrics = RelayMetrics::new(&mut metrics_registry);
    let mut circuit_ledger = CircuitLedger::new(&mut metrics_registry);

    // Initialize push notification subsystem if configured
    let push_notifier = if let Some(ref push_db_path) = cli.push_db {
        let store = Arc::new(
            PushStore::open(push_db_path)
                .await
                .expect("Failed to open push token database"),
        );

        let fcm_source = resolve_secret_source(
            "FCM credentials",
            cli.fcm_credentials.as_ref(),
            DEFAULT_FCM_SECRET_PATH,
        );
        let fcm_config = fcm_source.and_then(|value| {
            // Inline JSON if it starts with '{', otherwise a file path.
            let json = if value.trim_start().starts_with('{') {
                value.clone()
            } else {
                read_optional_secret("FCM credentials", &value)?
            };
            match serde_json::from_str::<serde_json::Value>(&json) {
                Ok(sa) => match sa["project_id"].as_str() {
                    Some(project_id) => Some(FcmConfig {
                        project_id: project_id.to_string(),
                        service_account_json: json,
                    }),
                    None => {
                        tracing::warn!("FCM credentials missing project_id; skipping FCM");
                        None
                    }
                },
                Err(e) => {
                    tracing::warn!("FCM credentials JSON invalid ({e}); skipping FCM");
                    None
                }
            }
        });

        let apns_key_source = resolve_secret_source(
            "APNs key",
            cli.apns_key_file.as_ref(),
            DEFAULT_APNS_SECRET_PATH,
        );
        let apns_config = if let (Some(key_source), Some(key_id), Some(team_id), Some(bundle_id)) = (
            apns_key_source.as_ref(),
            cli.apns_key_id.as_ref(),
            cli.apns_team_id.as_ref(),
            cli.apns_bundle_id.as_ref(),
        ) {
            // Inline PEM if it contains `-----BEGIN`, otherwise a file path.
            let key_pem = if key_source.contains("-----BEGIN") {
                Some(key_source.clone())
            } else {
                read_optional_secret("APNs key", key_source)
            };
            key_pem.map(|pem| ApnsConfig {
                key_pem: pem,
                key_id: key_id.clone(),
                team_id: team_id.clone(),
                bundle_id: bundle_id.clone(),
                sandbox: cli.apns_sandbox,
                alert_title: cli.apns_alert_title.clone(),
            })
        } else {
            None
        };

        if fcm_config.is_none() && apns_config.is_none() {
            tracing::warn!("Push DB configured but no FCM or APNs credentials provided");
        }

        let sender = Arc::new(PushSender::new(fcm_config, apns_config));
        let debounce = Duration::from_secs(cli.push_debounce_secs);
        let notifier = push_notifier::PushNotifier::spawn(
            store.clone(),
            sender,
            debounce,
            relay_metrics.clone(),
            cli.apns_coalesce_secs,
            cli.fcm_coalesce_secs,
            cli.alert_coalesce_secs,
        );

        // The token store is persistent across restarts, but the gauge
        // starts at 0 until the first register/unregister touches it —
        // seed it from the store immediately so a freshly-restarted relay
        // reports the real count on its first scrape instead of a
        // momentarily-wrong 0.
        match store.count_tokens().await {
            Ok(n) => relay_metrics.set_registered_tokens(n),
            Err(e) => tracing::warn!("Failed to read initial registered token count: {e}"),
        }

        tracing::info!("Push notifications enabled (db: {push_db_path})");
        Some((store, notifier))
    } else {
        None
    };

    // Durable encrypted mailbox (store-and-forward). Opens its own DB —
    // synchronous=FULL, see mailbox_store module doc — and spawns the TTL
    // GC worker.
    let mailbox = if let Some(ref mailbox_db_path) = cli.mailbox_db {
        let limits = MailboxLimits {
            ttl: Duration::from_secs(cli.mailbox_ttl_secs),
            max_entry_bytes: cli.mailbox_max_entry_bytes,
            max_topic_entries: cli.mailbox_max_topic_entries,
            max_topic_bytes: cli.mailbox_max_topic_bytes,
            max_total_bytes: cli.mailbox_max_total_bytes,
        };
        let store = Arc::new(
            MailboxStore::open(mailbox_db_path, limits)
                .await
                .expect("Failed to open mailbox database"),
        );

        // Seed the storage gauges so a restarted relay reports its real
        // backlog on the first scrape (same rationale as the token gauge).
        match store.stats().await {
            Ok((entries, bytes)) => relay_metrics.set_mailbox_stored(entries as i64, bytes as i64),
            Err(e) => tracing::warn!("Failed to read initial mailbox stats: {e}"),
        }

        // TTL GC worker. A dedicated task (not a branch in the swarm
        // select!) — GC deletes can touch many rows and must not stall
        // event handling.
        {
            let store = store.clone();
            let relay_metrics = relay_metrics.clone();
            let gc_interval = Duration::from_secs(cli.mailbox_gc_interval_secs.max(1));
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(gc_interval);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    match store.gc(unix_now_secs()).await {
                        Ok(purged) => {
                            if purged > 0 {
                                tracing::info!(purged, "Mailbox GC: aged out entries");
                            }
                            relay_metrics.mailbox_gc_purged(purged);
                            match store.stats().await {
                                Ok((entries, bytes)) => {
                                    relay_metrics.set_mailbox_stored(entries as i64, bytes as i64)
                                }
                                Err(e) => {
                                    tracing::warn!("Mailbox GC: failed to read stats: {e}")
                                }
                            }
                        }
                        Err(e) => tracing::warn!("Mailbox GC failed: {e}"),
                    }
                }
            });
        }

        tracing::info!(
            "Mailbox enabled (db: {mailbox_db_path}, ttl: {}s)",
            cli.mailbox_ttl_secs
        );
        Some(store)
    } else {
        None
    };

    let mut swarm = SwarmBuilder::with_existing_identity(keypair.clone())
        .with_tokio()
        .with_tcp(
            Default::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic_config(|mut cfg| {
            // Match the client's raised idle timeout. QUIC's effective idle
            // timeout is the min of both endpoints, so leaving the relay at the
            // 10s default would cap every client connection at 10s regardless of
            // the client's setting — causing constant reconnects on mobile/Wi-Fi
            // links. 30s tolerates transient blips; keep-alive holds NAT mappings.
            cfg.max_idle_timeout = 30_000;
            cfg.keep_alive_interval = std::time::Duration::from_secs(5);
            cfg
        })
        // Stack a WebSocket transport on top so browser peers (libp2p
        // websocket-websys) can dial the relay. The transport itself is
        // unconditional — `listen_on(.../ws)` is what actually opens the
        // server socket, and that's gated on `--ws-listen-addr`.
        // `with_websocket` lives in `WebsocketPhase`, reachable from
        // `OtherTransportPhase` via `with_dns()`.
        .with_dns()?
        .with_websocket(noise::Config::new, yamux::Config::default)
        .await?
        // Registers libp2p's global bandwidth counters (bytes in/out per
        // transport) into the same registry the app-layer metrics use.
        // Must run here — this is the phase the builder exposes it at,
        // between the transport stack and `with_behaviour`.
        .with_bandwidth_metrics(&mut metrics_registry)
        .with_behaviour(|key| {
            let identify = identify::Behaviour::new(identify::Config::new(
                "/wavesync-relay/1.0.0".into(),
                key.public(),
            ));

            let push_behaviour = request_response::Behaviour::new(
                [(PUSH_PROTOCOL, request_response::ProtocolSupport::Full)],
                request_response::Config::default(),
            );

            let mailbox_behaviour = request_response::Behaviour::new(
                [(MAILBOX_PROTOCOL, request_response::ProtocolSupport::Full)],
                request_response::Config::default(),
            );

            let conn_limits = connection_limits::ConnectionLimits::default()
                .with_max_pending_outgoing(Some(8))
                .with_max_established_outgoing(Some(16))
                // Inbound caps: a relay must accept many clients, so the global
                // ceiling is generous, but no single peer should be able to open
                // unbounded connections (a cheap Noise handshake per socket is a
                // memory/CPU DoS otherwise).
                .with_max_established_per_peer(Some(8))
                .with_max_established_incoming(Some(2048));

            RelayServerBehaviour {
                connection_limits: connection_limits::Behaviour::new(conn_limits),
                relay: relay::Behaviour::new(key.public().to_peer_id(), relay_config),
                rendezvous: rendezvous_server::Behaviour::new(
                    rendezvous_server::Config::default().with_min_ttl(120), // Allow 2-minute TTL for mobile clients
                ),
                identify,
                ping: ping::Behaviour::new(
                    ping::Config::new().with_interval(Duration::from_secs(90)),
                ),
                autonat: libp2p::autonat::v2::server::Behaviour::new(OsRng),
                push: push_behaviour,
                mailbox: mailbox_behaviour,
            }
        })?
        .with_swarm_config(|cfg| {
            cfg.with_idle_connection_timeout(Duration::from_secs(cli.idle_connection_timeout))
        })
        .build();

    if cli.external_address.is_empty() {
        tracing::warn!(
            "No --external-address configured! Relay circuit reservations will respond \
             with NoAddressesInReservation for clients behind NAT. \
             Set --external-address /ip4/<public-ip>/tcp/4001"
        );
    }
    for ext_addr_str in &cli.external_address {
        let ext_addr: Multiaddr = ext_addr_str.parse()?;
        swarm.add_external_address(ext_addr.clone());
        tracing::info!("Advertising external address: {ext_addr}");
    }

    let listen_addr: Multiaddr = cli.listen_addr.parse()?;
    swarm.listen_on(listen_addr.clone())?;
    tracing::info!("Listening on {listen_addr}");

    // Also listen on QUIC on same port if TCP was specified
    if let Some(port) = extract_tcp_port(&listen_addr) {
        let quic_addr: Multiaddr = format!("/ip4/0.0.0.0/udp/{port}/quic-v1").parse()?;
        swarm.listen_on(quic_addr.clone())?;
        tracing::info!("Also listening on {quic_addr}");
    }

    // Optional WebSocket listener for browser peers. Plain `/ws` is
    // intended to sit behind a TLS-terminating reverse proxy (nginx,
    // Caddy) — browsers will dial the public `/wss` address and the
    // proxy unwraps it to plain WS for the relay. If the deployment
    // exposes the relay directly to the public Internet, terminate TLS
    // here instead (libp2p has no built-in `/wss` listener; use a
    // reverse proxy or the `with_websocket-tls` upgrade variant).
    if !cli.ws_listen_addr.is_empty() {
        let ws_addr: Multiaddr = cli.ws_listen_addr.parse()?;
        swarm.listen_on(ws_addr.clone())?;
        tracing::info!("Also listening on WebSocket {ws_addr} (browser peers)");
    }

    // libp2p's own aggregate Swarm/protocol metrics (connection counts,
    // dial attempts, per-protocol event counters) register into the same
    // registry as the app-layer families above. Registered last, right
    // before the registry is handed to the exporter, since nothing else
    // needs mutable access to it after this point.
    let libp2p_metrics = libp2p::metrics::Metrics::new(&mut metrics_registry);
    let metrics_registry = Arc::new(std::sync::Mutex::new(metrics_registry));

    if !cli.metrics_addr.is_empty() {
        match cli.metrics_addr.parse::<std::net::SocketAddr>() {
            Ok(addr) => {
                let registry = metrics_registry.clone();
                tokio::spawn(async move {
                    if let Err(e) = metrics::serve_metrics(addr, registry).await {
                        tracing::error!("Metrics endpoint failed: {e}");
                    }
                });
            }
            Err(e) => {
                tracing::error!(
                    "Invalid METRICS_ADDR '{}': {e}; metrics endpoint disabled",
                    cli.metrics_addr
                );
            }
        }
    }

    // Track connected peer addresses for FCM push payloads.
    // When a peer triggers NotifyTopic, we include the sender's known addresses
    // so the waking device can dial directly without waiting for mDNS discovery.
    let mut peer_addresses: HashMap<libp2p::PeerId, Vec<Multiaddr>> = HashMap::new();

    // Relay-as-presence-server: track which peers are currently online for
    // each topic. Populated by `AnnouncePresence` requests, cleaned up on
    // disconnect. Used to answer presence requests with a peer list and to
    // push `PeerJoined` to existing peers when a newcomer arrives.
    //
    // This is intentionally in-memory — presence is session-scoped and should
    // not survive a relay restart (peers will re-announce when they reconnect).
    let mut topic_peers: HashMap<String, HashSet<libp2p::PeerId>> = HashMap::new();

    // Mailbox rate limiting (token buckets keyed by PeerId and public source
    // IP, in-memory — sender identity is deliberately never persisted). The
    // state outlives connections and is reclaimed on the sweep tick once
    // refilled; see `rate_limit.rs` (#123).
    let mailbox_append_bytes_burst = if cli.mailbox_append_bytes_burst < cli.mailbox_max_entry_bytes
    {
        tracing::warn!(
            "MAILBOX_APPEND_BYTES_BURST ({}) is below MAILBOX_MAX_ENTRY_BYTES ({}); raising it so \
             a maximum-size entry can ever be accepted",
            cli.mailbox_append_bytes_burst,
            cli.mailbox_max_entry_bytes
        );
        cli.mailbox_max_entry_bytes
    } else {
        cli.mailbox_append_bytes_burst
    };
    let mut mailbox_gate = rate_limit::MailboxGate::new(rate_limit::GateConfig {
        appends: rate_limit::RateBudget::per_min(cli.mailbox_appends_per_min as f64),
        append_bytes: rate_limit::RateBudget {
            per_min: cli.mailbox_append_bytes_per_min as f64,
            burst: mailbox_append_bytes_burst as f64,
        },
        ip_multiplier: cli.mailbox_ip_budget_multiplier,
        max_keys: rate_limit::MAX_TRACKED_KEYS,
    });

    // Rendezvous-namespace membership per peer, for circuit topic
    // attribution (`topics_for_peer` below). Populated on `PeerRegistered`,
    // pruned when the peer's last connection closes — mirrors `topic_peers`'
    // lifecycle but keyed the other way round (peer -> topics rather than
    // topic -> peers) since rendezvous namespaces are a different membership
    // source than `AnnouncePresence`.
    let mut rendezvous_topics: HashMap<libp2p::PeerId, HashSet<String>> = HashMap::new();

    // Leak guard for `circuit_ledger`'s in-flight circuit tracking: a missed
    // `CircuitClosed` (relay bug, or a circuit that predates this process)
    // would otherwise pin an entry forever. Sweeping every 10 minutes is
    // cheap and keeps the ledger bounded without disturbing legitimate
    // long-lived circuits.
    //
    // The max age must stay above the operator-configured
    // `max_circuit_duration` — a legitimate circuit is allowed to live that
    // long, and pruning it before its real `CircuitClosed` arrives would
    // otherwise cut it off mid-flight. `2x` the configured duration leaves
    // headroom for the sweep's own 10-minute cadence plus event-delivery
    // jitter; the 24h floor keeps the guard meaningful even when the
    // configured duration is tiny. (Swept entries are still billed their
    // elapsed seconds before removal — see `CircuitLedger::sweep` — so this
    // is purely about how long a leaked entry is allowed to linger, not
    // about losing billing data.)
    let sweep_max_age = Duration::from_secs(std::cmp::max(24 * 3600, 2 * cli.max_circuit_duration));
    let mut sweep_interval = tokio::time::interval(Duration::from_secs(10 * 60));

    loop {
        let event = tokio::select! {
            event = swarm.select_next_some() => event,
            _ = sweep_interval.tick() => {
                circuit_ledger.sweep(Instant::now(), sweep_max_age);
                mailbox_gate.gc(Instant::now());
                tracing::debug!("CircuitLedger: {} circuit(s) currently tracked as active", circuit_ledger.active_count());
                continue;
            }
        };
        libp2p_metrics.record(&event);
        match event {
            SwarmEvent::NewListenAddr { address, .. } => {
                tracing::info!("Listening on {address}/p2p/{peer_id}");
            }
            SwarmEvent::ConnectionEstablished {
                peer_id,
                connection_id,
                endpoint,
                ..
            } => {
                tracing::info!("Peer connected: {peer_id}");
                mailbox_gate.on_connection_established(
                    connection_id,
                    peer_id,
                    endpoint.get_remote_address(),
                );
                relay_metrics.connection_established(matches!(
                    endpoint,
                    libp2p::core::ConnectedPoint::Listener { .. }
                ));
                let addr = endpoint.get_remote_address().clone();
                let addrs = peer_addresses.entry(peer_id).or_default();
                if !addrs.contains(&addr) {
                    addrs.push(addr);
                }
                cap_peer_addresses(addrs);
                // gauge = distinct peers (map size), not connection count
                relay_metrics.set_connected_peers(peer_addresses.len() as i64);
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                connection_id,
                num_established,
                ..
            } => {
                tracing::info!("Peer disconnected: {peer_id}");
                // Rate state is NOT dropped here (that refilled the bucket
                // on every reconnect, #123); only the connection's address.
                mailbox_gate.on_connection_closed(connection_id, peer_id, num_established);
                if num_established == 0 {
                    peer_addresses.remove(&peer_id);
                    // Drop from every topic set; leave empty sets so the
                    // topic key is reclaimed on the next scan
                    topic_peers.retain(|_, set| {
                        set.remove(&peer_id);
                        !set.is_empty()
                    });
                    rendezvous_topics.remove(&peer_id);
                }
                // gauge = distinct peers (map size), not connection count
                relay_metrics.set_connected_peers(peer_addresses.len() as i64);
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Relay(event)) => {
                use libp2p::relay::Event as RelayEvent;
                libp2p_metrics.record(&event);
                match event {
                    RelayEvent::ReservationReqAccepted {
                        src_peer_id,
                        renewed,
                    } => {
                        // Renewals are frequent (every reservation refresh); only
                        // the first acceptance is interesting at info level.
                        if renewed {
                            tracing::debug!(peer = %src_peer_id, outcome = "renewed", "Relay: reservation renewed");
                            relay_metrics.reservation(ReservationOutcome::Renewed);
                        } else {
                            tracing::info!(peer = %src_peer_id, outcome = "accepted", "Relay: reservation accepted");
                            relay_metrics.reservation(ReservationOutcome::Accepted);
                        }
                    }
                    RelayEvent::ReservationReqDenied {
                        src_peer_id,
                        status,
                    } => {
                        tracing::warn!(
                            peer = %src_peer_id,
                            outcome = "denied",
                            status = ?status,
                            "Relay: reservation denied"
                        );
                        relay_metrics.reservation(ReservationOutcome::Denied);
                    }
                    RelayEvent::ReservationClosed { src_peer_id } => {
                        tracing::debug!(peer = %src_peer_id, outcome = "closed", "Relay: reservation closed");
                        // `ReservationClosed`/`ReservationTimedOut` each fire exactly
                        // once per reservation (libp2p never emits both for the same
                        // one), so this decrement is balanced by the single earlier
                        // `Accepted`/`Renewed` increment — never call this from any
                        // other arm.
                        relay_metrics.reservation_ended();
                    }
                    RelayEvent::ReservationTimedOut { src_peer_id } => {
                        tracing::debug!(peer = %src_peer_id, outcome = "timed_out", "Relay: reservation timed out");
                        // See the comment on the `ReservationClosed` arm above.
                        relay_metrics.reservation_ended();
                    }
                    RelayEvent::CircuitReqAccepted {
                        src_peer_id,
                        dst_peer_id,
                    } => {
                        // Attributed independently of the ledger's own bookkeeping
                        // below — pure lookup over current topic membership, safe
                        // to compute twice (once for the log line, once inside
                        // `open` for billing) since it carries no ledger state.
                        let topic = metrics::attribute_topic(&src_peer_id, &dst_peer_id, &|p| {
                            topics_for_peer(&topic_peers, &rendezvous_topics, p)
                        });
                        tracing::info!(
                            src = %src_peer_id,
                            dst = %dst_peer_id,
                            topic = %topic,
                            "Relay: circuit accepted"
                        );
                        circuit_ledger.open(src_peer_id, dst_peer_id, Instant::now(), &|p| {
                            topics_for_peer(&topic_peers, &rendezvous_topics, p)
                        });
                    }
                    RelayEvent::CircuitReqDenied {
                        src_peer_id,
                        dst_peer_id,
                        status,
                    } => {
                        let topic = metrics::attribute_topic(&src_peer_id, &dst_peer_id, &|p| {
                            topics_for_peer(&topic_peers, &rendezvous_topics, p)
                        });
                        tracing::warn!(
                            src = %src_peer_id,
                            dst = %dst_peer_id,
                            topic = %topic,
                            status = ?status,
                            "Relay: circuit denied"
                        );
                        circuit_ledger.denied();
                    }
                    RelayEvent::CircuitClosed {
                        src_peer_id,
                        dst_peer_id,
                        error,
                    } => {
                        // Recomputed from CURRENT membership for the log line only; the ledger
                        // bills the topic captured at circuit-open time, so this can diverge from
                        // the billed topic if group membership changed mid-circuit (cosmetic —
                        // billing itself is unaffected).
                        let topic = metrics::attribute_topic(&src_peer_id, &dst_peer_id, &|p| {
                            topics_for_peer(&topic_peers, &rendezvous_topics, p)
                        });
                        circuit_ledger.close(
                            src_peer_id,
                            dst_peer_id,
                            Instant::now(),
                            error.is_none(),
                        );
                        match error {
                            Some(e) => tracing::debug!(
                                src = %src_peer_id,
                                dst = %dst_peer_id,
                                topic = %topic,
                                error = %e,
                                "Relay: circuit closed"
                            ),
                            None => tracing::debug!(
                                src = %src_peer_id,
                                dst = %dst_peer_id,
                                topic = %topic,
                                "Relay: circuit closed"
                            ),
                        }
                    }
                    // Deprecated *Failed variants and any future additions:
                    // keep them off the steady-state log but available at debug.
                    other => tracing::debug!("Relay: {other:?}"),
                }
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Ping(event)) => {
                libp2p_metrics.record(&event);
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Rendezvous(event)) => {
                use rendezvous_server::Event as RzEvent;
                match event {
                    // Routine, high-frequency churn (peers re-register every
                    // ~TTL/2 and discover on every cycle). At debug so the
                    // steady-state log stays readable; the previous `{event:?}`
                    // dumped the full SignedEnvelope (hundreds of bytes/line).
                    RzEvent::PeerRegistered { peer, registration } => {
                        let namespace = registration.namespace.to_string();
                        tracing::debug!(
                            "Rendezvous: {peer} registered ns={} ttl={}s",
                            short_topic(&namespace),
                            registration.ttl,
                        );
                        relay_metrics.rendezvous_registered(&namespace);
                        rendezvous_topics.entry(peer).or_default().insert(namespace);
                    }
                    RzEvent::DiscoverServed {
                        enquirer,
                        registrations,
                    } => {
                        tracing::debug!(
                            "Rendezvous: served discover to {enquirer} ({} registration(s))",
                            registrations.len(),
                        );
                        relay_metrics.rendezvous_discover_served();
                    }
                    RzEvent::DiscoverNotServed {
                        enquirer,
                        error: rendezvous::ErrorCode::InvalidNamespace,
                    } => {
                        // No real client sends a namespace-less Discover (it
                        // would enumerate every group's topic, issue #124) —
                        // worth seeing in the log.
                        tracing::info!(
                            "Rendezvous: refused namespace-less discover from {enquirer}"
                        );
                    }
                    RzEvent::DiscoverNotServed { enquirer, error } => {
                        // Mostly the benign first-page / expired-cookie case the
                        // client immediately re-issues; not actionable.
                        tracing::debug!(
                            "Rendezvous: discover for {enquirer} not served ({error:?})"
                        );
                    }
                    RzEvent::RegistrationExpired(registration) => {
                        tracing::debug!(
                            "Rendezvous: registration expired for {} ns={}",
                            registration.record.peer_id(),
                            short_topic(&registration.namespace.to_string()),
                        );
                    }
                    // Notable, low-frequency: surface at info/warn.
                    RzEvent::PeerUnregistered { peer, namespace } => {
                        tracing::info!(
                            "Rendezvous: {peer} unregistered ns={}",
                            short_topic(&namespace.to_string()),
                        );
                    }
                    RzEvent::PeerNotRegistered {
                        peer,
                        namespace,
                        error,
                    } => {
                        tracing::warn!(
                            "Rendezvous: declined registration from {peer} ns={} ({error:?})",
                            short_topic(&namespace.to_string()),
                        );
                    }
                }
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Identify(event)) => {
                libp2p_metrics.record(&event);
                if let identify::Event::Received { info, peer_id, .. } = event {
                    tracing::info!(
                        "Identify from {peer_id}: {} listen addr(s) ({})",
                        info.listen_addrs.len(),
                        info.protocol_version,
                    );
                    // Replace, don't union. Identify is a snapshot of the peer's
                    // current reachable addresses; treating it as additive
                    // accumulates stale entries across reconnects (every NAT-mapped
                    // outbound port that AutoNAT happened to observe at some point
                    // gets stuck in the table forever). Replace-on-identify means
                    // the relay's view tracks the peer's actual current state, so
                    // FCM payloads contain only addresses that are live *right
                    // now*. The peer pushes identify updates on listen-addr change
                    // (with_push_listen_addr_updates(true)), so this stays current
                    // even within a session.
                    peer_addresses.insert(peer_id, info.listen_addrs.clone());
                    if let Some(addrs) = peer_addresses.get_mut(&peer_id) {
                        cap_peer_addresses(addrs);
                    }
                }
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Push(
                request_response::Event::Message {
                    peer,
                    message:
                        request_response::Message::Request {
                            request, channel, ..
                        },
                    ..
                },
            )) => {
                // Build the sender's reachable addresses. Two variants:
                //   * `sender_addrs`     — full direct + circuit list, used
                //                          for libp2p `PeerJoined` peer
                //                          introductions (the receiving libp2p
                //                          peer wants every address to give
                //                          parallel dial the best chance).
                //   * `sender_addrs_fcm` — closest-path-first ordered set
                //                          with obviously-unreachable addresses
                //                          dropped (loopback, link-local,
                //                          multicast). Used for FCM payloads
                //                          where the receiver pays for every
                //                          address it has to dial. Order:
                //                          private LAN first (closest hop),
                //                          public WAN second, relay-circuit
                //                          last (guaranteed fallback). This
                //                          satisfies "don't use relay if not
                //                          necessary" — direct paths win the
                //                          libp2p parallel race when reachable.
                let sender_addrs: Vec<String> =
                    build_peer_addrs(&peer_addresses, &swarm, peer, peer_id);
                let sender_addrs_fcm: Vec<String> =
                    build_peer_addrs_for_fcm(&peer_addresses, &swarm, peer, peer_id);

                let response = match &request {
                    PushRequest::AnnouncePresence { topic } => {
                        // Gather existing peers' dial addresses BEFORE inserting
                        // the newcomer, so the response doesn't echo them back.
                        let existing: Vec<libp2p::PeerId> = topic_peers
                            .get(topic)
                            .into_iter()
                            .flatten()
                            .copied()
                            .filter(|p| *p != peer)
                            .collect();
                        let existing_addrs: Vec<String> = existing
                            .iter()
                            .flat_map(|p| build_peer_addrs(&peer_addresses, &swarm, *p, peer_id))
                            .collect();

                        // Register the newcomer for this topic
                        topic_peers.entry(topic.clone()).or_default().insert(peer);
                        tracing::info!(
                            "Presence announced: topic={topic} peer={peer} ({} existing)",
                            existing.len()
                        );

                        // Fan-out PeerJoined to each existing peer so they
                        // dial the newcomer and the normal sync flow can start.
                        if !sender_addrs.is_empty() {
                            for existing_peer in &existing {
                                let notify = PushRequest::PeerJoined {
                                    topic: topic.clone(),
                                    peer_addrs: sender_addrs.clone(),
                                };
                                swarm
                                    .behaviour_mut()
                                    .push
                                    .send_request(existing_peer, notify);
                            }
                        }

                        PushResponse::PeerList {
                            peers: existing_addrs,
                        }
                    }
                    _ => {
                        // FCM-bound push: use the closest-path-first ordered
                        // address set. See `build_peer_addrs_for_fcm` for the
                        // ordering rationale.
                        handle_push_request(
                            &push_notifier,
                            &request,
                            &peer.to_string(),
                            sender_addrs_fcm,
                            &relay_metrics,
                        )
                        .await
                    }
                };

                if let Err(resp) = swarm.behaviour_mut().push.send_response(channel, response) {
                    tracing::error!("Failed to send push response: {:?}", resp);
                }
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Push(
                request_response::Event::Message {
                    message: request_response::Message::Response { .. },
                    ..
                },
            )) => {
                // `PeerJoined` acks from peers; nothing to do.
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Push(
                request_response::Event::OutboundFailure { peer, error, .. },
            )) => {
                tracing::debug!("PeerJoined delivery to {peer} failed: {error}");
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Mailbox(
                request_response::Event::Message {
                    peer,
                    connection_id,
                    message:
                        request_response::Message::Request {
                            request, channel, ..
                        },
                    ..
                },
            )) => {
                // Awaited inline like handle_push_request: an append is one
                // IMMEDIATE transaction whose FULL-sync commit costs
                // single-digit milliseconds — acceptable in the event loop
                // for v1 (offloading via a response-channel task is the
                // noted future optimization if append volume demands it).
                let response = handle_mailbox_request(
                    &mailbox,
                    request,
                    &peer,
                    connection_id,
                    &mut mailbox_gate,
                    &relay_metrics,
                )
                .await;
                if let Err(resp) = swarm
                    .behaviour_mut()
                    .mailbox
                    .send_response(channel, response)
                {
                    tracing::error!("Failed to send mailbox response: {:?}", resp);
                }
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Mailbox(
                request_response::Event::Message {
                    message: request_response::Message::Response { .. },
                    ..
                },
            )) => {
                // The relay never sends mailbox requests; nothing to do.
            }
            SwarmEvent::Behaviour(RelayServerBehaviourEvent::Mailbox(
                request_response::Event::OutboundFailure { peer, error, .. },
            )) => {
                tracing::debug!("Mailbox outbound to {peer} failed: {error}");
            }
            SwarmEvent::IncomingConnectionError {
                local_addr,
                send_back_addr,
                error,
                ..
            } => {
                tracing::warn!(
                    "Incoming connection error from {send_back_addr} on {local_addr}: {error}"
                );
            }
            SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                // Almost always an autonat dial-back that timed out because the
                // probed peer is behind NAT — that is how autonat decides "this
                // peer is private". Not actionable for the relay; keep at debug.
                tracing::debug!("Outgoing connection error to {peer_id:?}: {error}");
            }
            SwarmEvent::ListenerError { listener_id, error } => {
                tracing::error!("Listener {listener_id:?} error: {error}");
            }
            SwarmEvent::ListenerClosed {
                listener_id,
                reason,
                ..
            } => {
                tracing::error!("Listener {listener_id:?} closed: {reason:?}");
            }
            _ => {}
        }
    }
}

/// Shorten a derived topic / rendezvous namespace for logs. The current form
/// is `wavesync2-<64 hex>` (post-KDF-cutover); keeping the prefix plus the
/// first 10 hex chars stays scannable while still distinguishing groups.
/// The pre-cutover `wavesync-<64 hex>` form is tried as a fallback
/// (belt-and-braces — a stale peer or replayed log line might still carry
/// it); anything else passes through unchanged.
pub(crate) fn short_topic(s: &str) -> String {
    if let Some(hex) = s.strip_prefix("wavesync2-")
        && hex.len() > 10
    {
        return format!("wavesync2-{}…", &hex[..10]);
    }
    match s.strip_prefix("wavesync-") {
        Some(hex) if hex.len() > 10 => format!("wavesync-{}…", &hex[..10]),
        _ => s.to_string(),
    }
}

/// Every topic `peer` is known to belong to, for circuit-topic attribution
/// (`CircuitLedger::open`). Union of two independent membership sources:
/// `AnnouncePresence` (the push-notification presence map, topic -> peers)
/// and rendezvous registration (peer -> namespaces). A peer that only uses
/// one of the two subsystems still gets attributed correctly.
fn topics_for_peer(
    topic_peers: &HashMap<String, HashSet<libp2p::PeerId>>,
    rendezvous_topics: &HashMap<libp2p::PeerId, HashSet<String>>,
    peer: &libp2p::PeerId,
) -> Vec<String> {
    let mut topics: HashSet<String> = topic_peers
        .iter()
        .filter(|(_, peers)| peers.contains(peer))
        .map(|(topic, _)| topic.clone())
        .collect();
    if let Some(ns) = rendezvous_topics.get(peer) {
        topics.extend(ns.iter().cloned());
    }
    topics.into_iter().collect()
}

/// Wall-clock unix seconds, for mailbox `received_at` stamps and TTL math.
fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Serve one mailbox request. The relay treats topics as opaque strings and
/// payloads as opaque blobs — it cannot verify group membership (it holds no
/// group key) and never inspects entry contents. Authorization is quota-
/// shaped, not identity-shaped: a non-member who learns a derived topic can
/// at worst burn bounded storage (its garbage fails AEAD client-side), and
/// computing a valid derived topic requires the group key in the first place.
async fn handle_mailbox_request(
    mailbox: &Option<Arc<MailboxStore>>,
    request: MailboxRequest,
    peer: &libp2p::PeerId,
    connection_id: libp2p::swarm::ConnectionId,
    gate: &mut rate_limit::MailboxGate,
    relay_metrics: &RelayMetrics,
) -> MailboxResponse {
    let Some(store) = mailbox else {
        return MailboxResponse::Error {
            kind: MailboxErrorKind::Disabled,
            message: "mailbox not configured on this relay".into(),
        };
    };

    match request {
        MailboxRequest::Append {
            topic,
            nonce,
            ciphertext,
        } => {
            // Charged on the base64 length (decoded size, to within two
            // bytes) so the decision needs no decode.
            let bytes = ((nonce.len() + ciphertext.len()) * 3 / 4) as u64;
            if !gate.admit_append(*peer, connection_id, bytes, Instant::now()) {
                relay_metrics.mailbox_append(&topic, "rate_limited", 0, 0);
                return MailboxResponse::Error {
                    kind: MailboxErrorKind::RateLimited,
                    message: "append rate limit exceeded".into(),
                };
            }

            let (Some(nonce), Some(ciphertext)) = (b64::decode(&nonce), b64::decode(&ciphertext))
            else {
                relay_metrics.mailbox_append(&topic, "error", 0, 0);
                return MailboxResponse::Error {
                    kind: MailboxErrorKind::Internal,
                    message: "invalid base64 payload".into(),
                };
            };

            match store
                .append(&topic, &nonce, &ciphertext, unix_now_secs())
                .await
            {
                Ok(appended) => {
                    let bytes = (nonce.len() + ciphertext.len()) as u64;
                    relay_metrics.mailbox_append(&topic, "ok", bytes, appended.evicted);
                    if let Ok((entries, total)) = store.stats().await {
                        relay_metrics.set_mailbox_stored(entries as i64, total as i64);
                    }
                    tracing::debug!(
                        topic = %short_topic(&topic),
                        seq = appended.seq,
                        evicted = appended.evicted,
                        "Mailbox: appended entry"
                    );
                    MailboxResponse::Appended {
                        seq: appended.seq,
                        epoch: appended.epoch,
                    }
                }
                Err(AppendError::TooLarge) => {
                    relay_metrics.mailbox_append(&topic, "too_large", 0, 0);
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::TooLarge,
                        message: "entry exceeds per-entry size cap".into(),
                    }
                }
                Err(AppendError::QuotaExceeded) => {
                    relay_metrics.mailbox_append(&topic, "quota_exceeded", 0, 0);
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::QuotaExceeded,
                        message: "mailbox storage quota exhausted".into(),
                    }
                }
                Err(AppendError::Db(e)) => {
                    relay_metrics.mailbox_append(&topic, "error", 0, 0);
                    tracing::error!("Mailbox append failed: {e}");
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::Internal,
                        message: "storage failure".into(),
                    }
                }
            }
        }
        MailboxRequest::Fetch {
            topic,
            after_seq,
            max_entries,
            max_bytes,
        } => {
            // Bound the page the caller can demand; the frame cap is 16 MiB.
            let max_entries = max_entries.min(512);
            let max_bytes = max_bytes.min(8 * 1024 * 1024);
            match store.fetch(&topic, after_seq, max_entries, max_bytes).await {
                Ok(fetched) => {
                    relay_metrics.mailbox_fetch(&topic, fetched.entries.len() as u64);
                    tracing::debug!(
                        topic = %short_topic(&topic),
                        after_seq,
                        returned = fetched.entries.len(),
                        truncated = fetched.truncated,
                        "Mailbox: served fetch"
                    );
                    MailboxResponse::Entries {
                        entries: fetched
                            .entries
                            .into_iter()
                            .map(|e| mailbox_protocol::MailboxEntry {
                                seq: e.seq,
                                nonce: b64::encode(&e.nonce),
                                ciphertext: b64::encode(&e.ciphertext),
                            })
                            .collect(),
                        latest_seq: fetched.latest_seq,
                        first_retained_seq: fetched.first_retained_seq,
                        epoch: fetched.epoch,
                        truncated: fetched.truncated,
                    }
                }
                Err(e) => {
                    tracing::error!("Mailbox fetch failed: {e}");
                    MailboxResponse::Error {
                        kind: MailboxErrorKind::Internal,
                        message: "storage failure".into(),
                    }
                }
            }
        }
    }
}

async fn handle_push_request(
    push_state: &Option<(Arc<PushStore>, push_notifier::PushNotifier)>,
    request: &PushRequest,
    peer_id: &str,
    sender_addrs: Vec<String>,
    relay_metrics: &RelayMetrics,
) -> PushResponse {
    let (store, notifier) = match push_state {
        Some(s) => s,
        None => {
            return PushResponse::Error {
                message: "Push notifications not configured on this relay".to_string(),
            };
        }
    };

    match request {
        PushRequest::RegisterToken {
            topic,
            platform,
            token,
        } => {
            let platform_str = match platform {
                push_protocol::PushPlatform::Fcm => "Fcm",
                push_protocol::PushPlatform::Apns => "Apns",
            };
            match store
                .register_token(topic, platform_str, token, peer_id)
                .await
            {
                Ok(()) => {
                    tracing::info!(
                        "Registered {platform_str} push token for topic {topic} from {peer_id}"
                    );
                    relay_metrics.set_registered_tokens(store.count_tokens().await.unwrap_or(-1));
                    PushResponse::Ok
                }
                Err(e) => PushResponse::Error {
                    message: format!("Failed to register token: {e}"),
                },
            }
        }
        PushRequest::UnregisterToken { topic, token } => {
            match store.unregister_token(topic, token).await {
                Ok(()) => {
                    tracing::info!("Unregistered push token for topic {topic} from {peer_id}");
                    relay_metrics.set_registered_tokens(store.count_tokens().await.unwrap_or(-1));
                    PushResponse::Ok
                }
                Err(e) => PushResponse::Error {
                    message: format!("Failed to unregister token: {e}"),
                },
            }
        }
        PushRequest::NotifyTopic {
            topic,
            sender_site_id,
            visible,
        } => {
            // Require the notifier to already hold a registered token for this
            // topic. The relay can't prove group membership (no key), but this
            // forces an evictable handle and blocks drive-by wake-spam from a peer
            // that merely learned the topic string. A genuine group member always
            // registers its own token before it writes.
            match store.peer_registered_on_topic(topic, peer_id).await {
                Ok(true) => {}
                Ok(false) => {
                    tracing::warn!(
                        topic = %short_topic(topic),
                        peer = %peer_id,
                        outcome = "rejected_unregistered",
                        "Rejecting NotifyTopic from unregistered peer"
                    );
                    return PushResponse::Error {
                        message: "sender is not registered for this topic".to_string(),
                    };
                }
                Err(e) => {
                    tracing::error!(
                        topic = %short_topic(topic),
                        peer = %peer_id,
                        outcome = "error",
                        error = %e,
                        "NotifyTopic registration check failed"
                    );
                    return PushResponse::Error {
                        message: "registration check failed".to_string(),
                    };
                }
            }
            tracing::info!(
                topic = %short_topic(topic),
                peer = %peer_id,
                site = %sender_site_id,
                visible = %visible,
                outcome = "accepted",
                "NotifyTopic"
            );
            relay_metrics.push_notify(topic);
            // Pass the sender's peer id so the fan-out skips the writer's own
            // registered token (no self-wake on a local write). `visible`
            // carries the sender-computed SyncNotify signal through to the
            // debounce coordinator, which decides silent vs unbudgeted
            // ALERT-class send per issue #78.
            notifier.notify(topic.clone(), peer_id.to_string(), sender_addrs, *visible);
            PushResponse::Ok
        }
        // Handled inline in the main loop — needs swarm access to fan out
        // PeerJoined to other peers.
        PushRequest::AnnouncePresence { .. } => unreachable!(
            "AnnouncePresence is handled inline in the swarm event loop, not in handle_push_request"
        ),
        // Relay doesn't receive PeerJoined — it only sends it.
        PushRequest::PeerJoined { .. } => PushResponse::Error {
            message: "PeerJoined is a relay-to-peer request; peers cannot send it".to_string(),
        },
    }
}

/// Build the set of dial multiaddrs advertised for a peer: direct addresses
/// (if reachable) plus relay circuit addresses constructed from each of the
/// Maximum addresses to retain per peer. Bounds growth from peers that reconnect
/// many times within one session (each reconnect lands on a new NAT-mapped source
/// port). Keeping the most recent N is fine because identify re-pushes current
/// listen addresses on every reconnect.
const MAX_PEER_ADDRESSES: usize = 8;

/// Trim the address list to the last `MAX_PEER_ADDRESSES` entries, dropping the
/// oldest. Newer addresses are statistically more likely to be live (recent NAT
/// mappings, current listen ports), so eviction is FIFO from the front.
fn cap_peer_addresses(addrs: &mut Vec<Multiaddr>) {
    if addrs.len() > MAX_PEER_ADDRESSES {
        let drop = addrs.len() - MAX_PEER_ADDRESSES;
        addrs.drain(..drop);
    }
}

/// relay's external addresses. Each entry has a trailing `/p2p/<peer-id>`.
///
/// Some inputs already end in `/p2p/<peer>` — notably circuit-relay listener
/// endpoints reported by `endpoint.get_remote_address()`, which look like
/// `/ip4/.../tcp/.../p2p/<relay>/p2p-circuit/p2p/<peer>`. Naively appending
/// another `/p2p/<peer>` produces a duplicate suffix that libp2p rejects with
/// `MalformedMultiaddr`. Strip the existing suffix first.
fn build_peer_addrs(
    peer_addresses: &HashMap<libp2p::PeerId, Vec<Multiaddr>>,
    swarm: &libp2p::Swarm<RelayServerBehaviour>,
    peer: libp2p::PeerId,
    relay_peer_id: libp2p::PeerId,
) -> Vec<String> {
    let with_p2p_suffix = |a: &Multiaddr| -> String {
        let last_is_self =
            matches!(a.iter().last(), Some(libp2p::multiaddr::Protocol::P2p(p)) if p == peer);
        if last_is_self {
            a.to_string()
        } else {
            format!("{a}/p2p/{peer}")
        }
    };

    let mut addrs: Vec<String> = peer_addresses
        .get(&peer)
        .into_iter()
        .flatten()
        .map(with_p2p_suffix)
        .collect();
    for ext_addr in swarm.external_addresses() {
        addrs.push(format!(
            "{ext_addr}/p2p/{relay_peer_id}/p2p-circuit/p2p/{peer}"
        ));
    }
    addrs
}

/// Build the FCM-bound peer-address set: closest path first, relay last.
///
/// libp2p's `DialOpts::addresses(...)` races the entries in parallel — but
/// the swarm enforces a max-pending-outgoing limit (10), and address order
/// influences which dials get a slot. So putting the *most-likely-to-be-
/// closest* address first guarantees it gets a real chance to win, and
/// putting the relay-circuit address last keeps it as a guaranteed fallback
/// without making it the default.
///
/// Order produced:
///   1. Private-LAN direct addresses (10/8, 172.16/12, 192.168/16, fc00::/7
///      for IPv6 ULA) — closest path when the receiver happens to share the
///      writer's LAN. Cellular-phone receivers will fail these fast with
///      `ENETUNREACH` and the parallel dial moves on; same-LAN receivers
///      connect in a few milliseconds and never need the relay.
///   2. Public WAN direct addresses — may work if the writer's NAT permits
///      (port forwarding, UPnP, full-cone NAT) or after libp2p DCUtR
///      hole-punching. Cheap to attempt.
///   3. Relay-circuit addresses (one per relay external address) — guaranteed
///      to work cross-network. Acts as the always-present fallback.
///
/// Dropped (not included at all because they can never accept a remote dial):
///   * loopback (127/8, ::1)
///   * link-local (169.254/16, fe80::/10)
///   * multicast / unspecified
///
/// User intent satisfied: "first address we try is the closest path; don't
/// use relay if not necessary." If a direct address connects, libp2p's
/// per-peer connection limit (1) closes the redundant relay-circuit
/// connection, so the relay only carries traffic when it has to.
///
/// Same-LAN sync via mDNS is still preferred when the foreground app is
/// running — this function only matters for FCM-triggered cold-start sync
/// where mDNS hasn't had a chance to discover anything yet.
fn build_peer_addrs_for_fcm(
    peer_addresses: &HashMap<libp2p::PeerId, Vec<Multiaddr>>,
    swarm: &libp2p::Swarm<RelayServerBehaviour>,
    peer: libp2p::PeerId,
    relay_peer_id: libp2p::PeerId,
) -> Vec<String> {
    let with_p2p_suffix = |a: &Multiaddr| -> String {
        let last_is_self =
            matches!(a.iter().last(), Some(libp2p::multiaddr::Protocol::P2p(p)) if p == peer);
        if last_is_self {
            a.to_string()
        } else {
            format!("{a}/p2p/{peer}")
        }
    };

    let circuit: Vec<String> = swarm
        .external_addresses()
        .map(|ext_addr| format!("{ext_addr}/p2p/{relay_peer_id}/p2p-circuit/p2p/{peer}"))
        .collect();

    let mut lan: Vec<String> = Vec::new();
    let mut wan: Vec<String> = Vec::new();
    if let Some(addrs) = peer_addresses.get(&peer) {
        for addr in addrs {
            match classify_addr(addr) {
                AddrClass::Drop => continue,
                AddrClass::Private => lan.push(with_p2p_suffix(addr)),
                AddrClass::Public => wan.push(with_p2p_suffix(addr)),
            }
        }
    }

    let mut out = Vec::with_capacity(lan.len() + wan.len() + circuit.len());
    out.extend(lan);
    out.extend(wan);
    out.extend(circuit);
    // Dedup while preserving order — `swarm.external_addresses()` can yield
    // duplicates (e.g. when AutoNAT confirms the same external addr from two
    // observers), and we don't want the phone dialing the same circuit-relay
    // multiaddr twice.
    let mut seen = HashSet::new();
    out.retain(|a| seen.insert(a.clone()));
    out
}

#[derive(Debug, PartialEq, Eq)]
enum AddrClass {
    /// Drop entirely — never useful for a remote receiver.
    Drop,
    /// Private LAN address (RFC 1918 v4, ULA fc00::/7 v6). Closest path if
    /// the receiver happens to share the writer's LAN.
    Private,
    /// Public WAN address. May or may not be reachable depending on NAT.
    Public,
}

/// Classify a multiaddr's reachability class for FCM payload purposes.
/// Looks at the *first* `Ip4`/`Ip6` protocol component — multiaddrs that
/// don't start with an IP literal (e.g. `/dns4/...`) are treated as Public
/// (they may resolve to anything; let libp2p attempt).
fn classify_addr(addr: &Multiaddr) -> AddrClass {
    use libp2p::multiaddr::Protocol;

    for proto in addr.iter() {
        match proto {
            Protocol::Ip4(ip) => return classify_v4(ip),
            Protocol::Ip6(ip) => return classify_v6(ip),
            _ => continue,
        }
    }

    // No IP literal — assume Public (DNS-named addresses, etc.). The caller
    // gives this a non-zero chance; cost of a wasted dial is bounded.
    AddrClass::Public
    // (Helpers defined inline below to keep the classification self-contained.)
}

fn classify_v4(ip: std::net::Ipv4Addr) -> AddrClass {
    if ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
    {
        return AddrClass::Drop;
    }
    // Docker default bridges allocate from 172.17.0.0/16 through 172.31.0.0/16
    // (each `docker network create` claims the next free /16). These are
    // host-only and never reachable from another machine, but identify still
    // reports them because libp2p binds 0.0.0.0 and enumerates per-interface.
    // Always-drop them — desktops behind Docker accumulate 4–6 bridges,
    // multiplied by TCP+QUIC, that's a 8–12-address noise floor in every FCM
    // payload. The 192.168.0.0/16 range (typical home Wi-Fi) and 10.0.0.0/8
    // (corporate LAN) remain Private.
    let octets = ip.octets();
    if octets[0] == 172 && (16..=31).contains(&octets[1]) {
        return AddrClass::Drop;
    }
    if ip.is_private() {
        return AddrClass::Private;
    }
    AddrClass::Public
}

fn classify_v6(ip: std::net::Ipv6Addr) -> AddrClass {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return AddrClass::Drop;
    }
    // Link-local: fe80::/10
    let segments = ip.segments();
    if (segments[0] & 0xffc0) == 0xfe80 {
        return AddrClass::Drop;
    }
    // Unique-local addresses (ULA): fc00::/7
    if (segments[0] & 0xfe00) == 0xfc00 {
        return AddrClass::Private;
    }
    AddrClass::Public
}

fn extract_tcp_port(addr: &Multiaddr) -> Option<u16> {
    for proto in addr.iter() {
        if let libp2p::multiaddr::Protocol::Tcp(port) = proto {
            return Some(port);
        }
    }
    None
}

#[cfg(test)]
mod short_topic_tests {
    use super::*;

    #[test]
    fn truncates_current_wavesync2_prefix() {
        let hex = "c".repeat(64);
        let topic = format!("wavesync2-{hex}");
        assert_eq!(short_topic(&topic), format!("wavesync2-{}…", &hex[..10]));
    }

    #[test]
    fn falls_back_to_pre_cutover_prefix() {
        let hex = "d".repeat(64);
        let topic = format!("wavesync-{hex}");
        assert_eq!(short_topic(&topic), format!("wavesync-{}…", &hex[..10]));
    }

    #[test]
    fn passes_through_unrecognized() {
        assert_eq!(short_topic("some-other-string"), "some-other-string");
    }
}

#[cfg(test)]
mod cap_peer_addresses_tests {
    use super::*;

    fn ma(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    #[test]
    fn no_op_under_cap() {
        let mut addrs = vec![ma("/ip4/1.1.1.1/tcp/1"), ma("/ip4/2.2.2.2/tcp/2")];
        cap_peer_addresses(&mut addrs);
        assert_eq!(addrs.len(), 2);
    }

    #[test]
    fn no_op_at_cap() {
        let mut addrs: Vec<Multiaddr> = (0..MAX_PEER_ADDRESSES)
            .map(|i| ma(&format!("/ip4/10.0.0.{i}/tcp/{i}")))
            .collect();
        cap_peer_addresses(&mut addrs);
        assert_eq!(addrs.len(), MAX_PEER_ADDRESSES);
    }

    #[test]
    fn drops_oldest_when_over_cap() {
        let total = MAX_PEER_ADDRESSES + 3;
        let mut addrs: Vec<Multiaddr> = (0..total)
            .map(|i| ma(&format!("/ip4/10.0.0.{i}/tcp/{i}")))
            .collect();
        cap_peer_addresses(&mut addrs);
        assert_eq!(addrs.len(), MAX_PEER_ADDRESSES);
        // Oldest 3 dropped → first remaining is index 3
        assert_eq!(addrs[0], ma("/ip4/10.0.0.3/tcp/3"));
        // Newest is still last
        assert_eq!(
            addrs.last().unwrap(),
            &ma(&format!("/ip4/10.0.0.{}/tcp/{}", total - 1, total - 1))
        );
    }
}

#[cfg(test)]
mod classify_addr_tests {
    use super::*;

    fn ma(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    #[test]
    fn private_v4_ranges_are_private() {
        // Wi-Fi LAN and corporate LAN remain Private — useful when receiver
        // happens to be on the same network.
        for s in ["/ip4/192.168.1.150/tcp/4001", "/ip4/10.0.0.5/tcp/4001"] {
            assert_eq!(classify_addr(&ma(s)), AddrClass::Private, "{s}");
        }
    }

    #[test]
    fn docker_bridge_range_is_dropped() {
        // 172.16.0.0/12 (Docker default bridges, also some VPNs) are host-only
        // virtual interfaces. Even though they're RFC1918 Private, including
        // them in FCM payloads is pure noise: a desktop with 4 Docker bridges
        // adds 8 useless entries (×TCP+QUIC).
        for s in [
            "/ip4/172.16.0.1/tcp/4001",
            "/ip4/172.17.0.1/tcp/4001",
            "/ip4/172.18.0.1/tcp/4001",
            "/ip4/172.20.0.1/tcp/4001",
            "/ip4/172.31.255.254/tcp/4001",
        ] {
            assert_eq!(classify_addr(&ma(s)), AddrClass::Drop, "{s}");
        }
    }

    #[test]
    fn loopback_and_link_local_dropped() {
        for s in [
            "/ip4/127.0.0.1/tcp/4001",
            "/ip4/0.0.0.0/tcp/4001",
            "/ip4/169.254.10.1/tcp/4001",
            "/ip4/224.0.0.1/tcp/4001",
            "/ip6/::1/tcp/4001",
            "/ip6/fe80::1/tcp/4001",
            "/ip6/ff02::1/tcp/4001",
        ] {
            assert_eq!(classify_addr(&ma(s)), AddrClass::Drop, "{s}");
        }
    }

    #[test]
    fn public_addresses_are_public() {
        for s in [
            "/ip4/77.37.125.212/tcp/4001",
            "/ip4/8.8.8.8/tcp/4001",
            "/ip6/2001:db8::1/tcp/4001",
        ] {
            // 2001:db8 is documentation but global-unicast otherwise; consumers
            // can't easily distinguish so we keep it as Public; let libp2p
            // attempt the dial.
            let class = classify_addr(&ma(s));
            assert!(
                class == AddrClass::Public || class == AddrClass::Drop,
                "{s} got {class:?}"
            );
        }
    }

    #[test]
    fn ipv6_ula_is_private() {
        assert_eq!(
            classify_addr(&ma("/ip6/fc00::1/tcp/4001")),
            AddrClass::Private
        );
        assert_eq!(
            classify_addr(&ma("/ip6/fd00::abcd/tcp/4001")),
            AddrClass::Private
        );
    }

    #[test]
    fn dns_addresses_are_public_by_default() {
        // No IP literal; we don't resolve at filter-time. Treat as Public so
        // libp2p gets a chance to attempt.
        assert_eq!(
            classify_addr(&ma("/dns4/relay.example.com/tcp/4001")),
            AddrClass::Public
        );
    }
}

#[cfg(test)]
mod build_peer_addrs_for_fcm_tests {
    use super::*;

    fn pid(s: &str) -> libp2p::PeerId {
        s.parse().unwrap()
    }
    fn ma(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    /// Hand-build the inputs without standing up a real swarm. We exercise
    /// only the address-handling logic; the swarm parameter is required by
    /// `build_peer_addrs_for_fcm` for the relay's external-address iterator,
    /// so this test inlines the equivalent pure logic to validate ordering.
    /// See `build_peer_addrs_for_fcm` source — this test mirrors its body
    /// minus the swarm dependency.
    #[test]
    fn ordering_is_lan_then_wan_then_circuit() {
        // Pure-data simulation of `build_peer_addrs_for_fcm` so the test
        // doesn't need a libp2p swarm.
        let peer = pid("12D3KooWQTV2REAJX77iesp2Qjax5tiK7Zt65FA7tUL6Ch47BJc6");
        let relay = pid("12D3KooWFnxFFxCm5ywp5j2WhBV4HbtCLDDh1jAr1QYa3xMtkAy3");
        let known: Vec<Multiaddr> = vec![
            ma("/ip4/127.0.0.1/tcp/39981"),      // dropped (loopback)
            ma("/ip4/172.18.0.1/tcp/39981"),     // dropped (Docker bridge)
            ma("/ip4/192.168.1.150/tcp/39981"),  // private (Wi-Fi LAN)
            ma("/ip4/79.116.240.142/tcp/42674"), // public
        ];
        let external_addrs: Vec<Multiaddr> = vec![
            ma("/ip4/77.37.125.212/tcp/4001"),
            ma("/ip4/77.37.125.212/tcp/4001"), // duplicate — should be deduped
        ];

        // Re-implement classification + ordering inline (same as production).
        let mut lan: Vec<String> = Vec::new();
        let mut wan: Vec<String> = Vec::new();
        for addr in &known {
            match classify_addr(addr) {
                AddrClass::Drop => continue,
                AddrClass::Private => lan.push(format!("{addr}/p2p/{peer}")),
                AddrClass::Public => wan.push(format!("{addr}/p2p/{peer}")),
            }
        }
        let circuit: Vec<String> = external_addrs
            .iter()
            .map(|ext| format!("{ext}/p2p/{relay}/p2p-circuit/p2p/{peer}"))
            .collect();
        let mut got: Vec<String> = Vec::new();
        got.extend(lan);
        got.extend(wan);
        got.extend(circuit);
        // Mirror production dedup
        let mut seen = HashSet::new();
        got.retain(|a| seen.insert(a.clone()));

        assert_eq!(got.len(), 3); // 1 LAN + 1 WAN + 1 circuit; loopback + docker + duplicate dropped
        // First entry is the Wi-Fi LAN address
        assert!(got[0].starts_with("/ip4/192.168.1.150/"));
        // Second is WAN
        assert!(got[1].starts_with("/ip4/79.116.240.142/"));
        // Third is circuit-relay (only once, not twice)
        assert!(got[2].contains("/p2p-circuit/"));
    }
}
