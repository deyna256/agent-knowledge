FROM rust:1.97-slim-bookworm AS build
WORKDIR /build
COPY api/Cargo.toml api/Cargo.lock api/openapi.json ./
COPY api/src src
RUN cargo build --locked --release -j1 && cp target/release/agent-knowledge /usr/local/bin/agent-knowledge && rm -rf target /usr/local/cargo/registry

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/local/bin/agent-knowledge /usr/local/bin/agent-knowledge
ENV AK_HOST=0.0.0.0 AK_PORT=8765 AK_SOURCES_DIR=/sources MALLOC_ARENA_MAX=2
USER 10001:10001
EXPOSE 8765
CMD ["agent-knowledge"]
