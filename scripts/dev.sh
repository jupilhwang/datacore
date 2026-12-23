#!/usr/bin/env bash
# Development check script - run before committing
set -e
echo "Running Rust development checks..."
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
cargo test --workspace
echo "All checks passed."
