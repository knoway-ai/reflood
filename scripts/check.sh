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
cargo publish --dry-run --allow-dirty

printf '\n=== PASS: every gate is green\n'
