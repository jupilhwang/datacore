# DataCore Technical Requirements Document (Rust)

## 1. Architecture
Clean Architecture layers: `Interface -> Infra -> Service -> Domain`.
- **Domain**: pure models and helpers (`crates/datacore/src/domain`)
- **Service**: use-case services and port traits (`crates/datacore/src/service`)
- **Infra**: Kafka protocol, storage, compression, observability, performance (`crates/datacore/src/infra`)
- **Interface**: CLI and TCP server (`crates/datacore/src/interface`)

## 2. Runtime
- Rust stable workspace crate: `crates/datacore`
- Binary: `datacore` (`broker start`, `topic`, `produce`, `consume`, `health`, `version`)
- Kafka TCP server with in-memory storage engine
- TOML configuration (`config.toml`) with CLI overrides
- Compression: gzip, snappy (raw/xerial/PPY), lz4 frame, zstd, noop
- Observability: structured logger, metrics registry/Prometheus, tracing, OTLP JSON payloads

## 3. Kafka Protocol
Implemented non-flexible versions (with ApiVersions flexible v3+ support):
- Produce v0-v8, Fetch v0-v11, ListOffsets v0-v5, Metadata v0-v8
- OffsetCommit v0-v7, OffsetFetch v0-v5, FindCoordinator v0-v2
- JoinGroup v0-v5, SyncGroup v0-v3, Heartbeat v0-v3, LeaveGroup v0-v3
- ListGroups v0-v2, DescribeGroups v0-v4, DeleteGroups v0-v1
- CreateTopics v0-v4, DeleteTopics v0-v3, InitProducerId v0-v1, DescribeConfigs v1-v3
- ApiVersions v0-v5

## 4. Quality Gates
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
- Kafka 4.4 CLI compatibility smoke tests
