# DataCore Tasks

## 2026-12-23 Rust Migration Skeleton

- Branch: `feature/rust-migration` (base `60ad936`, no push/merge)
- Scope approved by user: full compilable Rust skeleton; keep V code until parity.
- [x] Build `scripts/v_to_rust_skeleton.py` generator.
- [x] Generate `crates/datacore` modules from `src/` V files.
- [x] Make `cargo check --workspace` pass.
- [x] Make `cargo test --workspace --no-run` pass (generated tests ignored).
- [x] Update `docs/plan.md`, `docs/changelog.md`, commit.

### Results

- 435 V files (all except `src/main.v`) mapped to `crates/datacore/src/**/*.rs`;
  `main.rs` is a hand-written minimal Rust CLI (`--help`, `--version`).
- Generated declarations: 882 structs, 62 enums, 54 traits, 17 type aliases,
  234 constants, 5560 stubbed functions/methods (`todo!()`), 1958 ignored tests.
- 29 methods with external/interface receivers skipped by the skeleton generator.
- Type fallbacks to `serde_json::Value` (73 occurrences) cover unresolved external
  or union/function types; replace during incremental porting.
- Verification: `cargo check --workspace` and `cargo test --workspace --no-run` pass;
  `cargo test --workspace` runs 0 active tests (1958 ignored).

### Next Steps

- Port behavior module by module (domain -> config -> memory storage -> Kafka
  Produce/Fetch/Metadata -> CLI) and enable corresponding tests as they pass.
- Remove V sources only after parity is verified.
