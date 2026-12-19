# syntax=docker/dockerfile:1.7

FROM lukemathwalker/cargo-chef:latest-rust-1-slim-bookworm AS chef
WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
COPY docs ./docs
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json

COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
COPY docs ./docs

RUN cargo build --release --bin kopuzer

# The GPUI web player, compiled to wasm; it has its own Cargo workspace and lockfile.
FROM rust:1.95-slim-bookworm AS web
ARG BINARYEN_VERSION=124
# Debian's binaryen (108) breaks wasm-bindgen's reference-types table, so take a release build.
RUN apt-get update && apt-get install -y --no-install-recommends \
    brotli \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && arch="$(uname -m)" \
    && curl -fsSL "https://github.com/WebAssembly/binaryen/releases/download/version_${BINARYEN_VERSION}/binaryen-version_${BINARYEN_VERSION}-${arch}-linux.tar.gz" \
    | tar xz -C /opt \
    && ln -s "/opt/binaryen-version_${BINARYEN_VERSION}/bin/wasm-opt" /usr/local/bin/wasm-opt \
    && rustup target add wasm32-unknown-unknown \
    && cargo install wasm-bindgen-cli --version 0.2.130 --locked
WORKDIR /app
COPY crates/kopuzer-proto/proto ./crates/kopuzer-proto/proto
COPY crates/kopuzer-web ./crates/kopuzer-web
COPY scripts/build-web.sh ./scripts/build-web.sh
RUN ./scripts/build-web.sh /app/web-dist && chmod -R a+rX /app/web-dist

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    curl \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home kopuzer

COPY --from=builder /app/target/release/kopuzer /usr/local/bin/kopuzer
COPY --from=web /app/web-dist /usr/local/share/kopuzer/web

USER kopuzer
ENV KOPUZER_GRPC_ADDR=0.0.0.0:50051 \
    KOPUZER_HTTP_ADDR=0.0.0.0:8080 \
    OTEL_ENABLED=false \
    PROMETHEUS_METRICS_ENABLED=false \
    WEB_PLAYER_DIR=/usr/local/share/kopuzer/web

EXPOSE 50051 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/kopuzer"]
