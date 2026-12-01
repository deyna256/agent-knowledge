# Agent Knowledge Base

Index Markdown once. An agent can explore a knowledge graph, open the passage supporting a relationship, or search the text directly. The calling application owns originals, revisions and permissions.

Each Linux/amd64 release publishes three images in the public `ghcr.io/deyna256/agent-knowledge` package. The catalog uses the version tag, the passage index uses `<version>-chunks` and the graph index uses `<version>-graph`. All run as UID/GID 10001. Each release lists the exact pull commands. [GitHub Releases](https://github.com/deyna256/agent-knowledge/releases)

## Run the API

The Rust server exposes HTTP and MCP from one binary. Supply a SQLite or PostgreSQL catalog and two index endpoints reachable from the container. The database user needs permission to create the catalog tables on first start. Each index endpoint implements the [HTTP contract below](#private-index-api). An existing deployment of a search engine can be connected by implementing that contract.

| API environment variable | Value |
|---|---|
| `AK_DATABASE_URL` | SQLite or PostgreSQL URL. Existing SQLAlchemy URLs are accepted, e.g. `postgresql+psycopg://user:password@db:5432/knowledge` |
| `AK_CHUNK_INDEX_URL` | Base HTTP(S) URL of the passage index |
| `AK_GRAPH_INDEX_URL` | Base HTTP(S) URL of the graph index |
| `AK_CHUNK_INDEX_TOKEN`, `AK_GRAPH_INDEX_TOKEN` | Optional bearer credentials, scoped to each endpoint |
| `AK_MAX_DOCUMENT_BYTES` | Maximum Markdown size in bytes (default 524288000, 500 MiB). Set the same value on the API and both indexes. |
| `AK_MAX_CONCURRENT_FILES` | Maximum distinct files indexed at once (positive integer, default 1) |
| `AK_PARSER_MEMORY_BYTES` | Unix address-space ceiling per catalog parser, including the source mapping (default 805306368 bytes, 768 MiB). An inherited lower limit still applies. |
| `AK_SOURCE_ORIGIN` | Optional trusted origin for remote Markdown |

```sh
cp -n .env.example .env
# Set the three connection URLs in .env.
mkdir -p sources
printf '# Optics\n\nA prism separates light into its component colours.\n' > sources/optics.md
docker compose up --build -d
```

Compose serves HTTP and MCP on `127.0.0.1:8765`. Set `AK_PORT` to change the host port.
The image contains the API. The chunk and graph indexes run separately. Mount local Markdown under
`sources/` or configure a trusted HTTP origin. One API process owns each catalog.

```sh
digest=$(sha256sum sources/optics.md | cut -d' ' -f1)
curl -sS -X PUT http://localhost:8765/materials/optics/index \
  --json "{\"sha256\":\"$digest\",\"source_ref\":\"optics.md\"}"
curl -sS http://localhost:8765/index/status --json '{"scope":["optics"]}'
```

When the status is `ready` or `partial`, connect an MCP client to `http://localhost:8765/mcp` with the trusted header `X-Material-IDs: ["optics"]`. Call `graph({"scope":["optics"]})` to browse entities and edges, or `chunks({"scope":["optics"],"query":"prism"})` for passages. To open a citation pass one material ID in `scope` and its returned `fragment` and `sha256`. Both tools return material statuses and diagnostics, source references and a pagination cursor. A `partial` material has a complete passage index and an incomplete graph; inspect its diagnostics before assuming full graph coverage.

## Reuse an index

An upload may include optional `context`, a free-form learning goal and its substantive
constraints. The native graph extraction harness identifies the essential intent and
selects necessary supported entities/relationships, including required definitions and
qualifications. It omits incidental names, unrelated topics and redundant edges. It uses
the existing bounded extraction/repair calls, without a separate planning model call.
Omitted, null or blank context preserves general extraction. Context is limited to 16384
UTF-8 bytes after line-ending normalization and surrounding Unicode whitespace removal.

Contextual variants share work only for identical source bytes and normalized context.
Upload/status rows return `index_key` and `context_hash` (null for general extraction).
The source `sha256` and citation text remain unchanged. Hash-addressed status/diagnostic
routes accept the returned `index_key`; a source SHA addresses only its general index.
A changed context needs another material ID; reusing one ID for another variant gives
409. Removing an alias never deletes another context's variant.

All source windows are still read and passage indexes remain complete. Context-specific
graphs are smaller only if the model selects well; semantic quality and total cost must
be evaluated on representative sources. Separate contexts can repeat input work and
passage storage. The optional native `X-Index-Context` header carries unpadded base64url
UTF-8, leaving the streamed fragment body unchanged. The native receipt confirms the
context hash; a legacy worker cannot acknowledge contextual extraction. Deploy the catalog
and native graph worker together, and do not downgrade a catalog containing contextual rows
to a pre-context binary.

Send `GET /index/status/{sha256}` with the lowercase SHA-256 of the exact Markdown bytes.
The response contains one field, for example `{"status":"ready"}`. Possible values are
`missing`, `processing`, `ready`, `partial` and `error`. The lookup reads the catalog and requires no file.
A browser can compute the digest and ask its application's backend to perform the lookup.

For on-demand indexing, keep the Markdown in your application until a feature needs it. Use
the PUT above to bind a material ID and start or reuse a job. Concurrent requests for the
same digest share the job (`202`). A ready or partial duplicate returns `200` without reading the source or starting another model extraction.
Reusing an ID for different bytes or context returns `409`. Remove its old binding with
`DELETE /materials/{id}/index`. Removing the last binding releases both indexes.

## Indexing diagnostics

Operational events are emitted as one JSON object per stdout line by the catalog, native
graph worker and passage service. They carry UTC `timestamp`, `service_name`, `level` and
`event`. Follow `binding_id` to catalog `index_key`/`job_id`, then `job_id`/`storage_key`
through graph and passage writes. Stage start/finish events include elapsed time; final
events distinguish complete, partial, failed and superseded jobs. Failed model attempts
record safe reason/category, window range, attempt and HTTP status where available.
Input errors distinguish receiving bytes, JSON decoding and incomplete EOF. Recovery and
cleanup have their own events. Successful fragments do not each generate a log line.

Logs exclude source text, raw context, model output, credentials and source URLs. The
durable diagnostics below remain the detailed skipped-range ledger; operational logs do
not replace it. The passage service uses Litestar's queue-based logging handler. Missing
HTTP access logs do not imply missing indexing events.

`POST /index/status` returns the selected materials with a small `diagnostics` object:
the indexing attempt's `job`, current `stage`, safe `reason` code and separate `graph`
and `chunks` results under `indexes`. Stages are `queued`, `source`, `parsing`, `graph`,
`chunks`, `done` and `error`. Unknown window counts are `null`; they are not reported as
zero. Completed diagnostics survive restarts and are shared by IDs bound to the same
digest. A new attempt starts with fresh diagnostics.

The graph summary counts total, completed, empty and skipped extraction windows. Empty
windows are included in completed windows. At completion, `completed + skipped = total`.
These are processing coverage counts, not a measure of factual accuracy or semantic recall.
`ready` means the replacement completed without skipped graph windows. `partial` means
validated graph facts were published despite skipped windows. If all windows fail, or
the only successful windows are empty while others fail, indexing returns `error` and
preserves the previous graph. Entirely valid empty extraction remains a successful result.

To inspect skipped ranges, use `GET /index/diagnostics/{sha256}?job={job}` with the job
from the material's diagnostics. Follow `next_cursor` without changing the digest or job.
Each item has an inclusive zero-based `first`/`last` fragment range, a `reason` and the
actual number of model `attempts`. The endpoint is for the trusted application, like
status-by-hash; enforce user access before forwarding browser requests. Reports never
include source text, model output or credentials. Detailed ranges are available after
the graph attempt completes; the summary also exposes known progress during processing.

Reason codes distinguish source access, digest verification, document limits, parser,
model and index failures. The typed schemas are available at `/schema/openapi.json`.
Historical rows and legacy index implementations can have unknown coverage counts.

**Client migration.** Accept `partial` wherever queryable materials are selected, and
display its coverage warning. Inspect diagnostics in both status rows and HTTP/MCP page
`materials`; do not reduce every available result to `ready`. Update clients with a
fixed status enumeration before enabling partial graph extraction.

## Run the supplied indexes

The container endpoints listen on ports 8767 (passages) and 8768 (graph). Mount persistent volumes at `/data` and `/models` on the passage container for the index and downloaded model. The commands below run from a source checkout. Bind to a private interface or put the endpoints behind an authenticated proxy. Each server accepts an optional `AK_INDEX_TOKEN` matching its bearer token in the API configuration.

**Chunk service.** On Linux x86-64 with AVX2, set `AK_INDEX_DIR` to a persistent directory. The service stores its Tantivy index under `$AK_INDEX_DIR/tantivy`. Optionally set `AK_MODEL_DIR` for the downloaded mMARCO weights. BM25 selects candidates and mMARCO reranks the first 16, reading embedding rows on demand.

```sh
uv run --locked --extra chunks uvicorn agent_knowledge_base.index_service:create_chunks_app --factory --host 0.0.0.0 --port 8767
```

**Graph service.** Set `AK_GRAPH_DATABASE_URL` for graph facts, and `AK_LLM_BASE_URL`, `AK_LLM_MODEL`, `AK_LLM_API_KEY` for an OpenAI-compatible model. The Rust worker adapts Microsoft GraphRAG 3.3.0 extraction guidance to a simple JSON response over section-bounded windows of about 900 tokens, with up to eight requests in flight per file. The prompt prioritizes concise, explicitly supported facts, with Russian descriptions and original entity names. Queries read stored facts. When redistributing the graph binary, include the license for its embedded prompt. [Upstream prompt](https://github.com/microsoft/graphrag/blob/v3.3.0/packages/graphrag/graphrag/prompts/index/extract_graph.py) · [Microsoft license](api/src/bin/graph/MICROSOFT-LICENSE)

```sh
just graph
```

The chunk worker downloads its pinned model on first start. The graph worker includes its token
vocabulary and binds to `127.0.0.1:8768`. Set `AK_HOST` and `AK_PORT` in its environment to override.
Set `AK_MAX_CONCURRENT_FILES` on both the API and graph worker to allow more than one active file.
Tantivy uses a single writer. Use a disk-backed `TMPDIR` for catalog snapshots, serialized fragments and graph facts. Allow up to five times the document limit per active catalog job.

**Migrating a prototype deployment.** Stop the old writers and reuse the catalog, graph facts
database, chunk index directory and endpoint URLs. For SQLite, keep the existing file on a writable
mount at the configured path (for example `sqlite:////data/catalog.sqlite`). Ready citations
remain valid. Start a fresh query for a new pagination cursor. Reindexing the Markdown can change
fragment boundaries because the parsers differ.

## Private index API

Each base URL exposes the following operations. A successful write acknowledges durable replacement. A failed write may be retried. Run these routes only on the private index servers.

| Request | Body | Response |
|---|---|---|
| `PUT /documents/{sha256}` on chunk index | Ordered JSON array of `{text, section}` | 204 after replacing the digest's records |
| `PUT /documents/{sha256}` on native graph index | Same fragments; `X-Index-Job` identifies the attempt | 200 and a graph report after durable complete or partial replacement |
| `GET /documents/{sha256}/diagnostics?job={job}` on native graph index | Optional pagination cursor | Graph report and a bounded page of skipped ranges |
| `DELETE /documents/{sha256}` | Empty | 204 for full removal; native graph rollback with `X-Index-Job` returns 200 and an error report |
| `POST /search` on chunk index | `{hashes, query, limit, offset}` | Array of `{sha256, position, text, section}` |
| `POST /search` on graph index | `{hashes, node, limit, offset}` | Array of `{source, target, description, sha256, first, last}` |

Positions are zero-based. Graph evidence covers both endpoints of the fragment range. An entity has a null target. A null query returns reading order within each document, and a null node returns the graph overview. Both indexes filter by the supplied hashes before ranking or paging. The supplied servers accept up to four times the configured Markdown limit in serialized fragments per request.

The supplied graph worker removes exact normalized fact duplicates within each extraction
window before publication. Different descriptions, relationship directions and evidence
ranges or document hashes remain distinct.

The model must return one JSON object with both `entities` and `relationships` arrays:

```json
{"entities":[{"name":"Prism","type":"Concept","description":"Оптический объект"}],"relationships":[]}
```

Entity records have `name`, `type` and `description`; relationship records have `source`,
`target` and `description`. Additional fields are rejected. Relationship endpoints must
refer to declared entities, and each normalized name must have a consistent type. Empty
output is valid only as `{"entities":[],"relationships":[]}`. The worker validates the
whole response before publication, without requiring a provider-specific structured-output
API. Each replacement request allows at most three model requests per window, including
retries for invalid output and transient provider failures. Exhausted window failures can
be skipped; model refusals are skipped after one request. Input corruption, provider
configuration or authorization errors, storage failures and task failures stop the whole
replacement. Useful validated facts and the final report are committed together. A failed
replacement preserves the previous graph. These checks enforce structure and consistency,
not factual truth.

The native graph worker requires `X-Index-Job` on PUT. Private document keys are opaque
keys supplied by the catalog, rather than public source digests for new attempts.
The API supplies its existing job token;
repeating a committed attempt returns its stored report without more model calls. Skipped
ranges are stored separately and paginated, so large documents do not create oversized
status responses. Legacy external graph adapters that acknowledge an atomic complete
replacement with HTTP 204 remain supported with unknown coverage counts.

**Index protocol migration.** The earlier transition from PUT/204 needs an API that
sends the job token before a graph worker that requires it. This recovery version needs
a worker supporting job-aware DELETE to retain rollback diagnostics. Existing catalog
and graph tables are retained; new metadata tables are created at startup. Existing
citations remain valid. Automatic
recovery removes unpublished attempt data after an index failure. The catalog publishes
an attempt only after both indexes acknowledge it; `ready`/`partial` and its internal
index key are committed together. Recovery is recorded before the first index write,
retried before serving requests after restart, and retried before a new attempt for
the same digest. Failed cleanup keeps its record; startup waits for cleanup to succeed.
One API process must own each catalog, as before.

Each new attempt uses an isolated private document key. Public SHA-256 values,
material IDs, fragment positions and HTTP/MCP citations remain unchanged. Existing
ready/partial materials continue to use their original keys. Known older failed jobs
with a completed graph have that graph recovered at startup. Older passage data is removed only when diagnostics confirm a successful write;
ambiguous data is retained rather than guessing whether it replaced prior data;
removing the last binding still releases them. Older failures without sufficient graph
diagnostics are also retained.

A native graph DELETE with `X-Index-Job` rolls back that job's facts and keeps its
coverage and skipped-range diagnostics. A successfully written graph's receipt becomes
`error/rolled_back`; failed extractions retain their original reason. Replaying the same
job cannot republish it. A DELETE without the header releases
facts and diagnostics, including when already absent. Completed failed-job diagnostics
remain available until retry or removal; a retry releases the older attempt's metadata.
Legacy adapters accepting DELETE with HTTP 204 remain supported with unknown coverage.
Private adapters must accept opaque document keys and serialize PUT and DELETE so
deletion waits for an active write. New attempt keys use the existing job UUID with a
`job-` prefix, keeping them disjoint from legacy source digests.

**Graph model response migration.** Models and test doubles must return the JSON format
above; tuple responses from older versions are rejected. This model-format change
retains the fact and citation shapes. Reindex existing documents to apply the adapted prompt.

**Python adapter migration.** Custom indexes must implement async
`replace_stream(sha256, fragments: AsyncIterable[Fragment])`. `create_chunks_app` rejects
indexes with only `replace` at startup. Read the stream to the end, then commit once.
Keep old data on errors, disconnects or cancellation. Number fragments from zero in input
order without collecting the whole stream in memory. Calling `replace` for each batch deletes
earlier batches. Direct `TantivyChunkIndex.replace` calls and the HTTP API are unchanged.

Clients use HTTP or MCP. See [ARCHITECTURE.md](ARCHITECTURE.md), [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
