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
