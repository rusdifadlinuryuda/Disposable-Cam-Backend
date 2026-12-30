# Multi-stage production Dockerfile for Railway Free Tier (512 MB RAM, 1 vCPU)
FROM lukemathwalker/cargo-chef:latest-rust-1 AS chef
WORKDIR /app

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json
COPY . .
RUN cargo build --release --bin api-gateway --bin cli-admin

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 1001 vowroll
WORKDIR /app
COPY --from=builder /app/target/release/api-gateway /usr/local/bin/api-gateway
COPY --from=builder /app/target/release/cli-admin /usr/local/bin/cli-admin
USER vowroll
ENV APP_HOST=0.0.0.0
ENV APP_PORT=8080
ENV TOKIO_WORKER_THREADS=2
ENV DB_MIN_CONNECTIONS=0
EXPOSE 8080
CMD ["api-gateway"]
