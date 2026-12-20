# syntax=docker/dockerfile:1
FROM rust:1.98-bookworm AS chef

# BoringSSL and SQLite are compiled from source; bindgen needs libclang.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake libclang-dev \
    && rm -rf /var/lib/apt/lists/*
RUN cargo install cargo-chef --version 0.1.78 --locked
WORKDIR /build

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /build/recipe.json recipe.json
# cargo-chef normalizes the workspace version, so release bumps reuse dependencies.
RUN cargo chef cook --release --locked --recipe-path recipe.json --all-targets --all-features
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web ./web
# Let Cargo compile the binary and test harness in parallel, then run that harness.
RUN cargo build --release --locked --all-targets --all-features \
    && cargo test --release --locked --all-targets --all-features

FROM debian:bookworm-slim AS runtime-base
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates chromium curl ffmpeg fonts-noto-core tini tzdata \
    && rm -rf /var/lib/apt/lists/*

FROM runtime-base AS runtime
WORKDIR /data
COPY --link --from=builder /build/target/release/md-rs /usr/local/bin/md-rs
ENV MEDIA_HOST=0.0.0.0 MEDIA_PORT=8080 CHROME_PATH=/usr/bin/chromium RUST_LOG=warn,md_rs=info
VOLUME ["/data"]
EXPOSE 8080
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl --fail --silent --output /dev/null "http://$(cat /tmp/md-rs-http-address)/" || exit 1
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/md-rs"]
