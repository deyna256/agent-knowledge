FROM rust:1.97-slim-bookworm AS native
WORKDIR /build
COPY api/Cargo.toml api/Cargo.lock api/openapi.json ./
COPY api/src src
RUN cargo build --locked --release --features graph --bins -j1 && \
    cp target/release/agent-knowledge target/release/agent-knowledge-graph /usr/local/bin/ && \
    rm -rf target /usr/local/cargo/registry

FROM ghcr.io/astral-sh/uv:0.13.10 AS uv
FROM python:3.13-slim-bookworm AS chunks
WORKDIR /app
COPY --from=uv /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src src
RUN uv sync --locked --extra chunks --no-dev --no-editable && uv cache clean && \
    mkdir -p /data /models && chown 10001:10001 /data /models
ENV HOME=/models AK_INDEX_DIR=/data AK_MODEL_DIR=/models OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
USER 10001:10001
EXPOSE 8767
CMD ["/app/.venv/bin/uvicorn", "agent_knowledge_base.index_service:create_chunks_app", "--factory", "--host", "0.0.0.0", "--port", "8767", "--no-access-log"]

FROM debian:bookworm-slim AS runtime
COPY --from=native /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
USER 10001:10001

FROM runtime AS graph
COPY --from=native /usr/local/bin/agent-knowledge-graph /usr/local/bin/
COPY api/src/bin/graph/MICROSOFT-LICENSE /usr/share/doc/agent-knowledge/
ENV AK_HOST=0.0.0.0 AK_PORT=8768
EXPOSE 8768
CMD ["agent-knowledge-graph"]

FROM runtime AS catalog
COPY --from=native /usr/local/bin/agent-knowledge /usr/local/bin/
ENV AK_HOST=0.0.0.0 AK_PORT=8765 AK_SOURCES_DIR=/sources MALLOC_ARENA_MAX=2
EXPOSE 8765
CMD ["agent-knowledge"]
