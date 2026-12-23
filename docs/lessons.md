# DataCore Lessons

## Rust Migration Verification

- Always run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets`,
  and `cargo test --workspace` before reporting completion.
- Verify Kafka compatibility with real Kafka CLI tools when available
  (`kafka-broker-api-versions`, `kafka-topics`, `kafka-console-producer/consumer`,
  `kafka-consumer-groups`).
- Check for available tools across PATH, Homebrew, Python packages, and containers
  before concluding a client is unavailable.
- When removing legacy implementation files, update build files, CI workflows, Dockerfiles,
  scripts, generated headers, and documentation in the same change.

## Compatibility E2E Verification

- Do not report Kafka compatibility complete based only on `cargo test` / `make build`.
  Run real Kafka CLI E2E (`make test-compat`) after broker, protocol, or test-script changes.
- Kafka 4.x Homebrew installations may ship CLI tools without the legacy `.sh` suffix.
  Test scripts must resolve both names (for example via a helper checking `<tool>.sh` then `<tool>`).
- Treat test-script launcher failures as verification blockers, not as passing compatibility tests.
