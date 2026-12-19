//! `wavesync-anchor`: a headless, always-on WaveSyncDB node for "run your
//! own infrastructure" (M2 item 10).
//!
//! Blind mode only: the anchor hosts the mailbox for any group (it stores
//! sealed entries it cannot read — the same trust model as the relay) and
//! answers AutoNAT probes. It belongs to no application group. Clients find
//! it through connection hints (`WaveSyncDbBuilder::with_peer_hints` /
//! `WaveSyncDb::add_peer_hints`); the anchor prints its hints at startup and
//! can write them to a file.
//!
//! A full-member mode (an anchor that stores a group's rows and serves
//! catch-up) is not offered: membership needs the app's table schema, and a
//! member without it would acknowledge pushes it cannot apply.

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use wavesyncdb::WaveSyncDbBuilder;
use wavesyncdb::mailbox_host::MailboxHostConfig;

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Headless WaveSyncDB anchor: blind mailbox host + AutoNAT server"
)]
struct Cli {
    /// SQLite database for the anchor's identity, listen port and (unless
    /// --mailbox-db is set) the hosted mailbox.
    #[arg(long, env = "ANCHOR_DB", default_value = "anchor.db")]
    db: PathBuf,

    /// Separate SQLite file for the hosted mailbox (WAL + synchronous=FULL:
    /// an append is acknowledged only once fsynced).
    #[arg(long, env = "ANCHOR_MAILBOX_DB")]
    mailbox_db: Option<PathBuf>,

    /// UDP port for QUIC (IPv4 and IPv6). Forward it on your router for
    /// direct connections.
    #[arg(long, env = "ANCHOR_LISTEN_PORT", default_value_t = 4101)]
    listen_port: u16,

    /// Relay multiaddr (with /p2p/<id>) to hold a reservation on, so peers
    /// can reach an anchor behind NAT.
    #[arg(long, env = "RELAY_ADDR")]
    relay: Option<String>,

    /// Extra relays (comma-separated multiaddrs), held as fallbacks.
    #[arg(long, env = "RELAY_FALLBACKS", value_delimiter = ',')]
    relay_fallback: Vec<String>,

    /// Answer AutoNAT v2 probes from peers.
    #[arg(long, env = "ANCHOR_AUTONAT_SERVER", default_value_t = true, action = clap::ArgAction::Set)]
    autonat_server: bool,

    /// Announce on the LAN with mDNS (off by default: clients reach the
    /// anchor through its hints).
    #[arg(long, env = "ANCHOR_MDNS", default_value_t = false, action = clap::ArgAction::Set)]
    mdns: bool,

    /// Mailbox entry time-to-live in seconds (default 7 days).
    #[arg(long, env = "MAILBOX_TTL_SECS", default_value_t = 604_800)]
    mailbox_ttl_secs: u64,

    /// Global mailbox byte cap; the largest topic is evicted first.
    #[arg(long, env = "MAILBOX_MAX_TOTAL_BYTES", default_value_t = 1024 * 1024 * 1024)]
    mailbox_max_total_bytes: u64,

    /// Per-topic mailbox byte cap; oldest entries evicted first.
    #[arg(long, env = "MAILBOX_MAX_TOPIC_BYTES", default_value_t = 64 * 1024 * 1024)]
    mailbox_max_topic_bytes: u64,

    /// Write the anchor's connection hints to this file once known.
    #[arg(long, env = "ANCHOR_HINTS_FILE")]
    hints_file: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx::query=warn".into()),
        )
        .init();
    let cli = Cli::parse();

    let host = MailboxHostConfig {
        db_path: cli.mailbox_db.clone(),
        ttl: Duration::from_secs(cli.mailbox_ttl_secs),
        max_total_bytes: cli.mailbox_max_total_bytes,
        max_topic_bytes: cli.mailbox_max_topic_bytes,
        ..MailboxHostConfig::open()
    };

    let url = format!("sqlite:{}?mode=rwc", cli.db.display());
    // The anchor's own group exists only because every engine has one. A
    // fresh random passphrase per start keeps it private: no app peer can
    // ever be in it, so the anchor never syncs (or acknowledges) app data.
    let mut builder = WaveSyncDbBuilder::new(&url, "wavesync-anchor")
        .with_passphrase(&uuid::Uuid::new_v4().to_string())
        .with_listen_port(cli.listen_port)
        .with_mdns_enabled(cli.mdns)
        .with_autonat_server(cli.autonat_server)
        .with_mailbox_host_config(host)
        // The anchor is not a mailbox client of anyone.
        .without_relay_mailbox();
    if let Some(relay) = &cli.relay {
        builder = builder.with_relay_server(relay);
    }
    if !cli.relay_fallback.is_empty() {
        builder = builder.with_relay_fallbacks(cli.relay_fallback.iter().map(String::as_str));
    }
    let db = builder.build().await?;
    db.schema().sync().await?;
    tracing::info!(
        listen_port = cli.listen_port,
        relay = cli.relay.as_deref().unwrap_or("none"),
        "wavesync-anchor running (blind mailbox host{})",
        if cli.autonat_server {
            ", AutoNAT server"
        } else {
            ""
        }
    );

    // Hints appear once the listeners are up (and grow when a relay
    // reservation lands); publish the first complete set.
    let hints_task = {
        let db = db.clone();
        let file = cli.hints_file.clone();
        tokio::spawn(async move {
            let mut last = String::new();
            loop {
                let hints = db.connection_hints();
                let s = hints.to_string();
                if !hints.addrs.is_empty() && s != last {
                    println!("ANCHOR_HINTS={s}");
                    if let Some(path) = &file
                        && let Err(e) = std::fs::write(path, &s)
                    {
                        tracing::warn!("cannot write hints file {}: {e}", path.display());
                    }
                    last = s;
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        })
    };

    shutdown_signal().await;
    tracing::info!("shutting down");
    hints_task.abort();
    db.shutdown().await;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
