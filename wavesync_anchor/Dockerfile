# syntax=docker/dockerfile:1.6
#
# wavesync-anchor: headless WaveSyncDB node (blind mailbox host + AutoNAT
# server). Build from the REPOSITORY ROOT — the anchor depends on the
# workspace's wavesyncdb crate:
#
#   docker build -t wavesync-anchor -f wavesync_anchor/Dockerfile .
#
# Same cargo-chef + cache-mount layout as the relay image.

FROM rust:1.95-bookworm AS chef
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo install cargo-chef --locked
WORKDIR /src

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /src/recipe.json recipe.json
# The workspace's [patch.crates-io] points webrtc-dtls at vendor/; cargo
# resolves the whole workspace graph, so the patched source must exist
# before the recipe is cooked.
COPY vendor/ vendor/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo chef cook --release --recipe-path recipe.json -p wavesync_anchor

COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release -p wavesync_anchor \
    && cp /src/target/release/wavesync-anchor /usr/local/bin/wavesync-anchor

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/wavesync-anchor /usr/local/bin/wavesync-anchor

# /data holds the identity + listen port (anchor.db), the hosted mailbox
# (mailbox.db, fsync-per-append) and the published hints.
VOLUME /data
EXPOSE 4101/udp

# Environment (all optional; see `wavesync-anchor --help`):
#   ANCHOR_LISTEN_PORT     QUIC port (default 4101; forward it for direct access)
#   RELAY_ADDR             relay multiaddr with /p2p/<id> (reachability behind NAT)
#   RELAY_FALLBACKS        comma-separated extra relays
#   ANCHOR_AUTONAT_SERVER  true|false (default true)
#   MAILBOX_TTL_SECS, MAILBOX_MAX_TOTAL_BYTES, MAILBOX_MAX_TOPIC_BYTES
ENV ANCHOR_DB=/data/anchor.db \
    ANCHOR_MAILBOX_DB=/data/mailbox.db \
    ANCHOR_HINTS_FILE=/data/hints.txt

ENTRYPOINT ["wavesync-anchor"]
CMD []
