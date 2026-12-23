# DataCore

**DataCore** is an Apache Kafka-compatible message broker implemented in **Rust**.
It provides a plugin-based storage engine, multi-protocol gateway, schema registry,
and security features in a single binary.

## Current Status

The Rust port is in active migration. The following runtime paths are implemented and tested:

- Kafka protocol: ApiVersions (v0~v5), Metadata (v0~v8), Produce (v0~v8), Fetch (v0~v11),
  ListOffsets (v0~v5), FindCoordinator (v0~v2), OffsetCommit (v0~v7), OffsetFetch (v0~v5),
  CreateTopics (v0~v4), DeleteTopics (v0~v3), InitProducerId (v0~v1),
  DescribeConfigs (v1~v3), consumer group APIs (Join/Sync/Heartbeat/Leave/List/Describe/DeleteGroups)
- In-memory storage engine with topic/partition management, offset assignment, fetch, and group offsets
- TOML configuration loading and CLI overrides
- Compression: gzip, snappy (raw/xerial/PPY), lz4 frame, zstd, noop
- Observability core: structured logger, metrics registry/Prometheus export, tracing, OTLP payload builders
- CLI: `broker start`, `topic create|list|delete|describe`, `produce`, `consume`, `health`, `version`, `help`
- Domain models and common binary/CRC/UUID utilities

Remaining legacy skeleton modules (schema registry, transactions, REST/gRPC/streaming, S3/PostgreSQL,
replication, performance benchmarks) are being implemented incrementally.

## Build

Prerequisites: Rust stable toolchain (`cargo`, `rustc`).

```bash
cargo build --workspace           # debug build
cargo build --release --workspace # release build
make build                        # release build -> bin/datacore
```

## Run

```bash
./target/debug/datacore broker start --config=config.toml
./target/debug/datacore broker start --broker-port=19092 --storage-engine=memory
```

Default Kafka port: `9092`. REST/gRPC endpoints are not yet wired in the Rust runtime.

## CLI

```bash
./target/debug/datacore health --broker=127.0.0.1:9092
./target/debug/datacore topic create demo --partitions=2 --broker=127.0.0.1:9092
./target/debug/datacore topic list --broker=127.0.0.1:9092
./target/debug/datacore topic describe demo --broker=127.0.0.1:9092
./target/debug/datacore produce demo "hello" --broker=127.0.0.1:9092
./target/debug/datacore consume demo --from-beginning --max-messages=1 --broker=127.0.0.1:9092
./target/debug/datacore topic delete demo --broker=127.0.0.1:9092
```

## Kafka CLI Compatibility

Tested with Kafka 4.4.0 CLI:

```bash
kafka-broker-api-versions --bootstrap-server 127.0.0.1:9092
kafka-topics --bootstrap-server 127.0.0.1:9092 --create --topic demo --partitions 2 --replication-factor 1
kafka-topics --bootstrap-server 127.0.0.1:9092 --list
kafka-topics --bootstrap-server 127.0.0.1:9092 --describe --topic demo
printf 'hello\nworld\n' | kafka-console-producer --bootstrap-server 127.0.0.1:9092 --topic demo
kafka-console-consumer --bootstrap-server 127.0.0.1:9092 --topic demo --from-beginning --max-messages 2
kafka-consumer-groups --bootstrap-server 127.0.0.1:9092 --list
kafka-topics --bootstrap-server 127.0.0.1:9092 --delete --topic demo
```

## Tests

```bash
cargo test --workspace
cargo clippy --workspace --all-targets
cargo fmt --all -- --check
```

Rust integration tests live in `crates/datacore/tests/`:
- `broker_core.rs`: Kafka broker protocol, admin, offsets, consumer groups
- `common_domain.rs`: common utilities and domain models
- `compression.rs`: compression codecs and service
- `observability.rs`: logger, metrics, tracing, OTLP, provider

## Architecture

```
crates/datacore/src/
├── common/        binary utils, CRC, UUID, config helpers
├── config/        TOML config types, loader, overrides
├── domain/        domain models and helpers
├── service/       service layer and ports
├── infra/         protocol, storage, compression, observability, performance
└── interface/     CLI, server, REST/gRPC skeletons
```

Dependency rule: `Interface -> Infra -> Service -> Domain`.

## Configuration

`config.toml` uses the existing DataCore sections (`[broker]`, `[storage]`, `[rest]`,
`[schema_registry]`, `[observability]`). The Rust loader currently reads broker/storage/logging
settings and supports CLI overrides such as `--broker-port`, `--host`, `--broker-id`,
`--cluster-id`, `--storage-engine`, `--advertised-host`.

## License

Apache-2.0
