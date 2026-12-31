#!/usr/bin/env bash
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(cd "${chaos_dir}/../.." && pwd)"
temp="$(mktemp -d)"
trap 'rm -rf "${temp}"' EXIT

grep -Fq 'binding-rate-limit-pause' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || { echo 'scenario list omits binding-rate-limit-pause' >&2; exit 1; }

if "${chaos_dir}/run-baseline.sh" --scenario binding-rate-limit-pause --image fixture --binding-image fixture --nodes 1 \
    >"${temp}/out.txt" 2>&1; then
    echo 'binding-rate-limit-pause accepted --nodes 1' >&2
    exit 1
fi
grep -Fq 'binding-rate-limit-pause requires --nodes 3' "${temp}/out.txt"

if "${chaos_dir}/run-baseline.sh" --scenario binding-rate-limit-pause --image fixture --binding-image fixture --fault owner-crash \
    >"${temp}/out.txt" 2>&1; then
    echo 'binding-rate-limit-pause accepted --fault' >&2
    exit 1
fi
grep -Fq -- '--fault applies only to' "${temp}/out.txt"

PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${repo_root}" python3 -B -m unittest "${chaos_dir}/tests/test_binding_rate_limit_pause.py"
printf 'binding-rate-limit-pause self-test passed\n'
