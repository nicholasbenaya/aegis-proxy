FROM rust:1-slim AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
ENV RUSTFLAGS="-C force-frame-pointers=yes"
RUN cargo build --release --locked

FROM debian:bookworm-slim

WORKDIR /app
COPY --from=builder /app/target/release/aegis-proxy /usr/local/bin/aegis-proxy
COPY config.toml /app/config.toml

USER 65534:65534
EXPOSE 8080
CMD ["/usr/local/bin/aegis-proxy"]
