#!/usr/bin/env bash
set -euo pipefail

library=/usr/local/lib/libonnxruntime.so
if [[ ! -f "$library" || ! -r "$library" ]]; then
    printf '%s\n' \
        "FIPS scenarios require a readable ONNX Runtime library at $library." \
        'Install or mount the library from a Nervix CPU FIPS image for this architecture.' \
        'See FIPS authentication scenarios in docs/src/developing-nervix.md.' >&2
    exit 1
fi

printf '%s\n' "$library"
