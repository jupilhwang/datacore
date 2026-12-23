#!/usr/bin/env bash
# DataCore Rust test runner
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."
case "${1:-all}" in
  quick|unit) cargo test --workspace ;;
  integration) cargo test --workspace && ./scripts/run_compat_test.sh ;;
  all|*) cargo test --workspace ;;
esac
