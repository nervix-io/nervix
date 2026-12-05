#!/bin/sh
set -eu

if [ "${1-}" = "--version" ]; then
    exec cat -- "$0.version"
fi

cat -- "$0.report"
cat -- "$0.diagnostics" >&2
