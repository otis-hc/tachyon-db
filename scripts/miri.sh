#!/usr/bin/env bash
# The engine under Miri: unit tests and a reduced crash test, which drives
# the same tree, commit and recovery paths as the model test in a fraction
# of the (interpreted) time. The io_uring backend is left out: Miri cannot
# run its syscalls, and it is the only `unsafe` in the crate.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo +nightly miri test -q --no-default-features --lib --test crash

echo "miri: ok"
