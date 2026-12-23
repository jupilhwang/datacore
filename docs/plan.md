# DataCore Rust Migration Plan

Updated: 2026-12-23 | Branch: feature/rust-migration

## Goal
Migrate DataCore from the legacy V implementation to a Rust workspace with functional parity.
The legacy V sources, build targets, tests, and tooling have been removed.

## Current State
- Rust workspace: `crates/datacore` (binary + library)
- Implemented runtime:
  - Kafka protocol core: ApiVersions, Metadata, Produce, Fetch, ListOffsets,
    FindCoordinator, OffsetCommit, OffsetFetch, CreateTopics, DeleteTopics,
    InitProducerId, DescribeConfigs, consumer group APIs
  - In-memory storage engine, config loader, TCP server, CLI client commands
  - Compression: gzip, snappy, lz4, zstd, noop
  - Observability: logger, metrics, tracing, OTLP payload builders, HTTP metrics server
  - Common utilities and domain models
- Tests: `cargo test --workspace` (integration tests in `crates/datacore/tests/`)

## Remaining Work
- [ ] Port remaining service modules (schema registry, transactions, group/share coordinators)
- [ ] Implement REST/SSE/WebSocket and gRPC interfaces
- [ ] Implement S3/PostgreSQL storage adapters and replication
- [ ] Implement performance/benchmark modules
- [ ] Expand Kafka protocol version coverage and Kafka CLI compatibility tests
- [ ] Remove remaining `todo!()` stubs incrementally
