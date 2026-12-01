# Changelog

<!-- towncrier release notes start -->

## [0.4.0] - 2026-12-02

### Added

- Accept optional relevance context for graph extraction, isolate contextual variants while preserving source citations and legacy general indexing, and emit correlated structured indexing, retry, failure and recovery events across catalog, graph and passage services.

### Fixed

- Preserve safe upstream HTTP status and transport failure categories in correlated graph and passage request events, including failures before a worker can log the request.


## [0.3.0] - 2026-12-01

### Added

- Publish validated graph facts when individual extraction windows fail, with an explicit partial status and paginated skipped-range diagnostics. Preserve the previous graph on fatal errors or when no useful partial result is available. (#7)
- Expose typed indexing diagnostics with job identity, processing stage, per-index outcome, safe failure reasons and nullable window counters. Preserve completed reports across restarts and shared material bindings; retries start with fresh counters. (#9)

### Fixed

- Validate graph extraction before publication and retry invalid responses within a per-window limit of three model requests per replacement, preserving the previous graph when the document cannot be published. Adapt the prompt to favor concise, explicitly supported facts using JSON entities and relationships. Models and test doubles must return JSON instead of tuples; reindex existing documents to apply the adapted prompt. (#5)
- Remove exact normalized duplicate graph facts before publication, preserving distinct descriptions, relationship directions and source evidence. Reindex existing documents to remove previously stored duplicates. (#6)
- Recover unpublished index writes after a second-index failure or interrupted publication. Isolate attempts by storage key, persist recovery before writes, and publish readiness atomically with the generation. Retry cleanup after restart; preserve bindings, newer attempts, citations and failed-job diagnostics. (#8)

### Migration

- Clients must accept `partial` as queryable and inspect graph coverage; its passage index is complete.
- Model responses must use the documented JSON entities/relationships format. Reindex existing documents to apply the updated prompt and duplicate removal; existing ready data and citations remain readable.
- Upgrade the API and graph worker together, retaining their databases and mounted data. The graph worker requires `X-Index-Job` on PUT; job-aware DELETE retains rollback diagnostics. When upgrading services separately from the older PUT/204 protocol, install the job-token API before the worker that requires it.
- Private adapters must accept opaque `job-...` document keys and serialize PUT/DELETE. Legacy adapters returning HTTP 204 remain supported with unknown coverage. Ambiguous writes from older failed jobs are retained rather than deleting potentially valid prior data.


## [0.2.0] - 2026-11-30

### Changed

- Custom Python indexes now require replace_stream; indexes with only replace fail at startup. The HTTP API and direct Tantivy replace calls are unchanged.

### Fixed

- Clean up unused index data in batches at startup. Retry failed deletions on the next start.
- Reduce Markdown indexing memory use for paragraphs, simple lists and tables. Keep citation positions unchanged.


## [0.1.1] - 2026-11-30

### Added

- The passage and graph indexes are available alongside the catalog as versioned Linux/amd64 containers. Mount `/data` and `/models` on the passage container to preserve its index and model across restarts.

### Changed

- The API and indexes accept a configurable Markdown document size, defaulting to 500 MiB. Set `AK_MAX_DOCUMENT_BYTES` on all three services.


## [0.1.0] - 2026-11-29

### Added

- Index Markdown by SHA-256 through the Rust API and check readiness by hash. Explore passages and source-linked graph facts through HTTP or MCP.
  Connect your own indexes or run the supplied Tantivy and mMARCO passage worker and the Rust graph worker with the Microsoft GraphRAG extraction prompt.
- Release tags publish the Linux/amd64 API image to GitHub Container Registry. Each GitHub Release includes the versioned pull command.
