# Changelog

<!-- towncrier release notes start -->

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
