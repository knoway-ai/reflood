#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

step() { printf '\n=== %s\n' "$1"; }

step "cargo fmt --check"
cargo fmt --all -- --check

step "cargo clippy -D warnings"
cargo clippy --all-targets --all-features -- -D warnings

step "cargo test"
cargo test --all-features

step "cargo doc"
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

step "cargo deny check"
cargo deny check

step "cargo publish --dry-run"
# In the shared target folder, the dry run makes the next build keep a stale binary.
cargo publish --dry-run --allow-dirty --target-dir target/publish-check

printf '\n=== PASS: every gate is green\n'
