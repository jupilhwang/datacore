# DataCore Development Guide (Rust)

## Requirements

| Tool | Version | Notes |
|------|---------|-------|
| Rust | stable | `rustc`, `cargo` |
| Kafka CLI | 4.x | optional, for compatibility tests |

## Build

```bash
cargo build --workspace
cargo build --release --workspace
make build          # bin/datacore
```

## Run

```bash
cargo run -- broker start --config=config.toml
cargo run -- broker start --broker-port=19092 --storage-engine=memory
./bin/datacore broker start --config=config.toml
```

## Test

```bash
cargo test --workspace
cargo clippy --workspace --all-targets
cargo fmt --all -- --check
make test
```

Integration tests are in `crates/datacore/tests/`:
- `broker_core.rs`
- `common_domain.rs`
- `compression.rs`
- `observability.rs`

Kafka CLI compatibility test:

```bash
make build
./scripts/run_compat_test.sh
```

## Project Layout

```
crates/datacore/
├── src/
│   ├── common/        binary utils, CRC, UUID, config helpers
│   ├── config/        config types, loader, validation, watcher
│   ├── domain/        records, topics, groups, transactions, schemas, streaming, replication
│   ├── service/       service layer and port traits
│   ├── infra/         kafka protocol, storage, compression, observability, performance
│   └── interface/     CLI, TCP server, REST/gRPC/streaming skeletons
└── tests/             Rust integration tests
```

## Code Quality

- Format: `cargo fmt --all`
- Lint: `cargo clippy --workspace --all-targets`
- Tests: `cargo test --workspace`
- Use `Result`/`Option` for error propagation; avoid panics in library code.
- Keep layers ordered: `Interface -> Infra -> Service -> Domain`.
