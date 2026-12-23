# DataCore Changelog

## [Unreleased] -- 2026-12-23

### Rust Migration
- Added dynamic compression/auth plugin kinds, adapters, and reference plugins (file storage, RLE compression, auth user store); plugin storage config now receives `data_dir`
- Wired config-driven storage engine selection into broker main path (`BrokerStore` / `StoragePortBridge`), and added dynamic external plugin system (`libloading` + C ABI, `PluginManager`, `PluginStorageAdapter`, reference `plugin-memory` cdylib)
- Added real spawned-broker Rust E2E test (CLI workflow) and broker throughput/latency performance test; added `make test-e2e` and `make test-perf`
- Re-verified Kafka 4.4 CLI compatibility E2E (50/50 compatibility tests, CLI/compression scripts) and updated test scripts/docs for Kafka 4.x and Rust commands
- Implemented all Kafka protocol handlers, parsers/encoders, framing, CRC32C, and handler factory (all Rust todo!() stubs eliminated)
- Implemented CLI commands, option parsers, protocol builders/parsers, and health probes
- Implemented Parquet encoder/decoder, Thrift compact protocol, RLE/bit-packed and dictionary decoders, and little-endian helpers
- Implemented HTTP SSE/WebSocket handlers, TCP server components (connection manager, pipeline, rate limiter, worker pool, io_uring fallback), and broker produce/fetch use cases
- Implemented auth stores/ACL/audit, transaction stores, memory storage adapter/mmap, gateway adapter, startup/CLI wiring, and missing port implementations
- Implemented S3 storage plugin including Iceberg support, compaction, offset snapshots, signing, multipart, and cluster metadata
- Implemented PostgreSQL adapter, replication subsystem, and performance subsystem (pools, sysio, engines, benchmarks)
- Implemented REST server (health/metrics/topics/Schema Registry/Iceberg catalog APIs) and gRPC handler/server
- Implemented Kafka binary codec primitives and record batch v2 encoding/parsing with CRC32C
- Implemented streaming services (SSE/WebSocket/gRPC), transaction coordinator, cluster registry/election/partition assignment
- Implemented classic, KIP-848, and share consumer group coordinators with assignors and share partition/session managers
- Implemented schema registry, Avro/JSON/Protobuf encoders, validators, and compatibility checks
- Implemented SASL authentication module (PLAIN, OAUTHBEARER, SCRAM-SHA-256/512) and tests
- Implemented config module and topic/offset service managers; added config/service tests
- Migrated the project to a Rust workspace (`crates/datacore`) and removed all legacy V sources/tooling
- Implemented Kafka protocol core (ApiVersions, Metadata, Produce, Fetch, ListOffsets,
  FindCoordinator, OffsetCommit, OffsetFetch, CreateTopics, DeleteTopics, InitProducerId,
  DescribeConfigs, consumer group APIs)
- Implemented in-memory storage engine, TOML config loader, TCP broker server, and Rust CLI
- Implemented compression codecs (gzip, snappy, lz4, zstd, noop)
- Implemented observability core (logger, metrics, tracing, OTLP payload builders, metrics server)
- Implemented common utilities and domain models
- Rewrote Makefile, Dockerfile, CI/release workflows, and documentation for Rust
- Verified with `make build`, `make test`, `make lint`, and Kafka 4.4 CLI E2E

### Legacy V Versions
The previous V-language release history (through v0.55.0) has been retired with the
legacy V implementation. Rust versioning now follows `crates/datacore/Cargo.toml`.
