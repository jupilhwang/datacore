#!/usr/bin/env bash
# Pre-commit hook script
set -e
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
cargo test --workspace
echo "Pre-commit checks passed."
