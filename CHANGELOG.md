# Changelog

<!-- towncrier release notes start -->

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
