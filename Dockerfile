# --- Build Stage ---
FROM rust:1.82-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked

# --- Run Stage ---
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/target/release/datacore /usr/local/bin/datacore
COPY config.toml /app/config.toml

EXPOSE 9092 8080 8093
ENTRYPOINT ["datacore"]
CMD ["broker", "start", "--config", "/app/config.toml"]
