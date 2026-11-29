# Install the index services and contributor tools from the lockfile.
setup:
    uv sync --locked --all-extras

# Run the offline contract and integration tests.
test: api graph-bin
    cargo test --features graph --locked --release -j1 --manifest-path api/Cargo.toml
    uv run --locked --all-extras pytest

# Show which package lines the tests exercise.
cov: api graph-bin
    uv run --locked --all-extras pytest --cov=agent_knowledge_base --cov-report=term-missing

# Check formatting, imports and lint rules.
lint:
    cargo fmt --manifest-path api/Cargo.toml --check
    cargo clippy --features graph --all-targets --locked --release --manifest-path api/Cargo.toml -j1 --no-deps -- -D warnings
    uv run --locked ruff format --check .
    uv run --locked ruff check .

# Apply safe lint fixes and format the code.
format:
    cargo fmt --manifest-path api/Cargo.toml
    uv run --locked ruff format .
    uv run --locked ruff check --fix .

# Type-check the Python index services and their tests.
type:
    uv run --locked --all-extras ty check

# Build the wheel and source distribution.
build: api
    uv lock --check
    uv build

# Preview the next release notes.
changelog:
    uv run --locked towncrier build --draft --version "$(uv version --short)"

# Collect the pending fragments into CHANGELOG.md for a release.
release-notes:
    uv run --locked towncrier build --yes --version "$(uv version --short)"

# Download and verify the pinned mMARCO model for local development.
model:
    uv run --locked --extra chunks python -m agent_knowledge_base.backends.rerank

# Build the native HTTP and MCP server.
api:
    cargo build --locked --release -j1 --manifest-path api/Cargo.toml

# Serve the local HTTP and MCP endpoints using settings from .env.
serve: api
    uv run --no-project --env-file .env api/target/release/agent-knowledge

# Build the native Microsoft-compatible graph index.
graph-bin:
    cargo build --locked --release --features graph --bin agent-knowledge-graph -j1 --manifest-path api/Cargo.toml

# Serve the graph index using the database and model configured in the environment.
graph: graph-bin
    api/target/release/agent-knowledge-graph
