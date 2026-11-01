#!/usr/bin/env bash
# Local CI gate. Steps run sequentially to keep the machine responsive.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all --check
for features in "" --all-features; do
    cargo clippy --all-targets $features
done
cargo test --all-features

# Phones and the other desktop platforms: Android, iOS, Windows.
for target in aarch64-linux-android aarch64-apple-ios x86_64-pc-windows-msvc; do
    cargo clippy --lib --all-features --target "$target"
done

echo "check: ok"
