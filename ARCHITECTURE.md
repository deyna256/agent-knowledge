# Architecture

The calling application owns original Markdown, revision history and permissions. Agents and HTTP clients use one native API server.

```mermaid
flowchart LR
    Client["Application · HTTP"] --> API["Rust API · Axum"]
    Agent["Agent · MCP"] --> API
    API -->|IDs, jobs and status| DB["PostgreSQL or SQLite"]
    API -->|read and verify| Source["Local Markdown or trusted HTTP origin"]
    API -->|ordered fragments| T["Chunk index endpoint"]
    API -->|same fragments| G["Graph index endpoint"]
    T --> Search["Tantivy and mMARCO"]
    G --> Graph["Rust · Microsoft extraction prompt · SQL facts"]
```

## Index a material

Run one API process per catalog. The catalog binds a material ID to its content hash. An existing digest shares the same indexing job and ready data across IDs. The server opens a source only after acquiring a file slot. `AK_MAX_CONCURRENT_FILES` bounds active documents. Writes for a single digest run in order.

The API verifies the supplied SHA-256 on at most `AK_MAX_DOCUMENT_BYTES` source bytes (500 MiB by default). It parses UTF-8 Markdown and writes one ordered JSON array to a temporary file, limited to four times the configured document size per active document. Each index receives its own PUT from that file. A transient failure can replay the PUT once. Set `TMPDIR` to a writable disk-backed directory. Memory use still depends on the size and structure of active Markdown files.

Each indexing job has a token. The material becomes ready after both endpoints acknowledge the current job. Removing the last ID invalidates the token and hides the material immediately. A writer already using that digest finishes before cleanup. The server retries orphan cleanup at startup and marks interrupted jobs as retryable errors.

## Read context

Both HTTP and MCP use the same search implementation. It checks the selected IDs, filters to ready hashes, queries the appropriate endpoint and attaches references to the selected materials. Each reference contains a material ID, digest and zero-based fragment position. The API rechecks material state before returning the page. The MCP tools use the input schemas from the public OpenAPI document.

## External index implementations

Each private endpoint accepts ordered fragments, up to four times the configured document size per request and 64 KiB of JSON per fragment. Tantivy assigns consecutive positions and commits at the end. The graph adapter carries its current extraction window across frames, allows up to eight active windows per document and stages facts on disk before one SQL transaction. Failed writes preserve the previous index. The graph process also needs a writable disk-backed temp directory.

The supplied chunk worker runs in Python and the graph worker runs in Rust. Any service implementing the [private index HTTP contract](README.md#private-index-api) can replace either one.
