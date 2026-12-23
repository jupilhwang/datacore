# DataCore Contributing Guide (Rust)

## Code Style

- Follow `cargo fmt` and `cargo clippy` recommendations.
- `snake_case` for functions, variables, modules, files; `PascalCase` for structs, enums, traits.
- Use explicit error types/results; avoid `panic!` in library code.
- Keep domain layer independent of infra/interface.

## Development Flow

```bash
cargo fmt --all
cargo clippy --workspace --all-targets
cargo test --workspace
```

Build and run:

```bash
cargo build --workspace
cargo run -- broker start --config=config.toml
```

## Branches and Commits

- Branch prefixes: `feature/`, `bugfix/`, `refactor/`, `docs/`.
- Conventional Commits: `feat(scope): description`, `fix(scope): description`,
  `refactor(scope): description`, `docs(scope): description`.
- Version is defined in `crates/datacore/Cargo.toml`.

## Tests

Add Rust unit/integration tests under `crates/datacore/tests/` or module `#[cfg(test)]` tests.
Kafka CLI compatibility tests require Kafka CLI tools and a running broker (`make test-compat`).

## Versioning

Update `version` in `crates/datacore/Cargo.toml` and record notable changes in `docs/changelog.md`.
