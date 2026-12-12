#!/usr/bin/env bash
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
source_dir="$root/target/kani-src"
commit=87c87010eda7797d7fa14033ca68bcbe17184a63
backend_dir="$(python3 -c 'from pathlib import Path; print(Path.home() / ".kani/kani-0.68.0/bin")')"
if [[ ! -x "$backend_dir/cbmc" || ! -x "$backend_dir/kissat" ]]; then
    cargo install --locked kani-verifier --version 0.68.0
    cargo kani setup
fi
[[ "$($backend_dir/cbmc --version | head -1)" == *"6.11.0"* ]] || {
    echo 'The pinned Kani backend requires CBMC 6.11.0' >&2
    exit 1
}
patch_hash="$(sha256sum "$root/tools/kani/retain-wrapper.patch" | cut -d' ' -f1)"
build_id="$commit:$patch_hash:nightly-2026-11-21:6.11.0"
marker="$source_dir/target/kani/.nervix-build-id"
if [[ -f "$marker" && "$(cat "$marker")" == "$build_id" && -x "$source_dir/target/kani/bin/kani-driver" ]] \
    && [[ "$(git -C "$source_dir" rev-parse HEAD)" == "$commit" ]] \
    && git -C "$source_dir" diff -U0 -- kani-driver/src/session.rs | cmp -s - "$root/tools/kani/retain-wrapper.patch"; then
    echo "Pinned Kani build is ready: $build_id"
    exit 0
fi
if [[ ! -d "$source_dir/.git" ]]; then
    git clone --filter=blob:none https://github.com/model-checking/kani.git "$source_dir"
fi
git -C "$source_dir" fetch origin "$commit"
git -C "$source_dir" checkout --detach "$commit"
git -C "$source_dir" submodule update --init charon
if git -C "$source_dir" apply --unidiff-zero --check "$root/tools/kani/retain-wrapper.patch" 2>/dev/null; then
    git -C "$source_dir" apply --unidiff-zero "$root/tools/kani/retain-wrapper.patch"
elif ! git -C "$source_dir" apply --unidiff-zero --reverse --check "$root/tools/kani/retain-wrapper.patch" 2>/dev/null; then
    echo 'Kani source differs from the pinned wrapper patch' >&2
    exit 1
fi
if ! git -C "$source_dir" diff -U0 -- kani-driver/src/session.rs | cmp -s - "$root/tools/kani/retain-wrapper.patch"; then
    echo 'Kani wrapper integration differs from the registered patch' >&2
    exit 1
fi
export RUSTFLAGS=-Znext-solver=coherence
export RUSTDOCFLAGS=-Znext-solver=coherence
(cd "$source_dir" && cargo build-dev -- --release)
"$source_dir/scripts/cargo-kani" --version
mkdir -p "$(dirname "$marker")"
printf '%s\n' "$build_id" > "$marker"
