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
    G --> Graph["Rust · GraphRAG-derived extraction · SQL facts"]
```

## Index a material

Run one API process per catalog. The catalog binds a material ID to its content hash. An existing digest shares the same indexing job and ready data across IDs. The server opens a source only after acquiring a file slot. `AK_MAX_CONCURRENT_FILES` bounds active documents. Writes for a single digest run in order.

The catalog copies local or trusted HTTP Markdown to a private file, checks its size and verifies SHA-256 before parsing.

The parser runs in a separate process. It reads plain paragraphs in 64 KiB chunks and independent blocks in batches up to 512 KiB. Simple lists (one line per item, no nesting) and Markdown tables use batches up to 384 KiB. Batch boundaries do not change fragment positions.

For Markdown that cannot be split safely, such as HTML blocks or links defined later, the parser discards its partial output and parses the whole file through a read-only mapping. The Unix memory limit includes that mapping. If parsing fails, the job becomes `error`; neither index receives partial output.

The final fragment file is limited to four times the configured source size. Allow up to five times `AK_MAX_DOCUMENT_BYTES` of disk per active catalog job for the snapshot and fragments. Both indexes receive the same file, including on a transient PUT retry. A binding becomes queryable after both writes succeed: `ready` for complete graph extraction or `partial` when useful graph facts were published with skipped windows.

Removing the last material ID invalidates its job token and hides its data immediately. An active write finishes before cleanup.

Before accepting requests, the server reads unused hashes in pages of 256 and releases the database connection before deleting their index data. A failed deletion stops startup and is retried on the next start. Interrupted jobs are marked `error` and can be submitted again.

## Read context

The catalog's logical extraction identity is distinct from the source digest for a
contextual request. Nullable source-digest/context metadata preserves legacy rows without
rewriting their keys. Admission, locks, generation publication/recovery, alias matching and
cleanup use the extraction identity; source verification and citation SHA use the original
Markdown digest. Context never changes fragment positions or source passage text. Public
pagination signatures include the variant identity. The native graph worker receives
document-local context per call, including repairs; concurrent model calls share no
mutable context. Its durable receipt includes the context fingerprint for compatibility
and replay checks. No-context extraction retains the existing prompt and identity.

Structured lifecycle logs correlate the catalog job with the physical generation key.
They record stage/attempt boundaries and safe classifications, while source/model/context
content stays out of logs. Persistent receipts and skipped windows remain the source of
truth for publication and partial extraction; logging failures do not replace job fencing.

Both HTTP and MCP use the same search implementation. It checks the selected IDs, filters to ready or partial hashes, queries the appropriate endpoint and attaches references to the selected materials. Each reference contains a material ID, digest and zero-based fragment position. The API rechecks material state before returning the page. Small job diagnostics accompany the material statuses; detailed skipped ranges are paginated separately. The MCP tools use the input schemas from the public OpenAPI document.

## External index implementations

Each private endpoint accepts ordered fragments, up to four times the configured document size per request and 64 KiB of JSON per fragment. Tantivy assigns consecutive positions and commits at the end. The graph adapter carries its current extraction window across frames, allows up to eight active windows per document and stages facts on disk before one SQL transaction. Failed writes preserve the previous index. The graph process also needs a writable disk-backed temp directory.

The supplied chunk worker runs in Python and the graph worker runs in Rust. Any service implementing the [private index HTTP contract](README.md#private-index-api) can replace either one.

The graph worker sorts and deduplicates normalized facts within each extraction window
before staging them. Equality includes source, target, description and both fragment
positions. It does not merge facts across windows or documents.

The graph extraction prompt is adapted from Microsoft GraphRAG 3.3.0. Static instructions
are sent as a system message; the user message contains the source passage. The model
returns JSON entities and relationships. The worker validates the whole response's
format, entity identities and relationship endpoints before staging facts. Explicit empty
arrays are distinct from invalid output. Each replacement request allows at most three
model requests per window, including retries for invalid output and transient provider
failures; correction requests contain a concise validation reason. Window-local extraction
failures are recorded and skipped without renumbering source positions. Fatal input,
provider configuration, storage or task errors preserve the old graph. All-failed
extraction and mixed empty/failed windows without useful facts are errors; wholly valid
empty extraction is allowed. Validation checks structure and consistency, not factual truth.

The graph worker stages facts and skipped ranges on disk. A successful replacement commits
the facts, report and skipped ledger in one SQL transaction. This is the existing publication
boundary extended to include diagnostics, not a transaction spanning the two index services.
The report is tied to the catalog's job token and acts as a receipt: retrying that job can
return the stored result after an acknowledgement is lost. Existing digest locks and one
API owner per catalog serialize attempts; job checks prevent older results from finishing
newer catalog attempts.

The catalog persists typed stage, outcome and reason diagnostics separately from existing
content rows. Unknown counters remain null; new attempts clear stale counters. All aliases
share the digest's report. Ready/partial page cursors are bound to stable material state,
not fluctuating processing counters. Diagnostic pages are bound to digest and job.
Source text, provider response text and credentials are excluded from reports. This covers
progress and partial-result diagnostics without an event stream or background polling
service.

## Recover an unpublished attempt

Each attempt writes both indexes under an isolated job-prefixed storage key. The catalog
records that key, job and attempted index before sending each write. Recovery contacts
only indexes whose writes were attempted. Publishing ready/partial and marking
the generation ready is one catalog transaction; an interrupted transaction leaves the
attempt unpublished and eligible for recovery. Reads map committed keys back to the
original source digests before attaching citations. Older ready entries retain their keys. For older failures, only confirmed successful writes
can be rolled back automatically; ambiguous passage data is preserved.

Recovery deletes only the unpublished generation. The native graph worker preserves its
receipt and skipped ledger with a rolled_back reason; the same job cannot be replayed as
success. Cleanup is idempotent and uses the existing per-digest writer lock. Pending cleanup
survives failure, runs at startup before serving requests and before a retry for that digest.
A newer job cannot lose its cleanup record when catalog diagnostics are reset. Metadata for
a recovered attempt is released on retry or after the last binding is removed. Ready data
and other bindings remain available. No snapshots of previously published documents are
needed: ready/partial digests are reused, while different bytes use a different digest.
