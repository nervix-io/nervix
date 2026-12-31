#!/usr/bin/env bash
set -euo pipefail

# Self-test of the failed-swap scenario: its option checks and its verdict over synthetic ledgers.
# Runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
cleanup() {
    rm -rf "${tmp_dir}"
}
trap cleanup EXIT

fail() {
    printf 'failed-swap self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'failed-swap' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits failed-swap'
expect_setup_rejection 'failed-swap requires three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario failed-swap --image fixture --nodes 1
expect_setup_rejection 'failed-swap takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario failed-swap --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'failed-swap names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario failed-swap --image fixture \
    --expect-failure window-results,lost-records

# --- Verdict -------------------------------------------------------------------------------------

cat >"${tmp_dir}/expected.json" <<'EOF'
[
  {"tenant":"warmup","count":3,"total":3},
  {"tenant":"beta","count":3,"total":123},
  {"tenant":"gamma","count":3,"total":123}
]
EOF
cat >"${tmp_dir}/ok-changes.ndjson" <<'EOF'
{"round":1,"partitions":4,"requested_ms":0,"answered_ms":10,"duration_ms":10,"exit_code":1,"ended":true}
EOF
cat >"${tmp_dir}/no-neg.json" <<'EOF'
{"verdict":"pass","negative_acknowledgements":0,"emitter_failures":0}
EOF

cat >"${tmp_dir}/ok-delivered.ndjson" <<'EOF'
{"tenant":"warmup","count":3,"total":3}
{"tenant":"beta","count":3,"total":123}
{"tenant":"gamma","count":3,"total":123}
EOF

jq -n --slurpfile delivered "${tmp_dir}/ok-delivered.ndjson" \
    --slurpfile expected "${tmp_dir}/expected.json" \
    --slurpfile changes "${tmp_dir}/ok-changes.ndjson" \
    --slurpfile negative "${tmp_dir}/no-neg.json" \
    -f "${chaos_dir}/verify-failed-swap.jq" \
    | jq -e '.scenario == "failed-swap" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'complete window summaries did not pass'

cat >"${tmp_dir}/missing-beta.ndjson" <<'EOF'
{"tenant":"warmup","count":3,"total":3}
{"tenant":"gamma","count":3,"total":123}
EOF

jq -n --slurpfile delivered "${tmp_dir}/missing-beta.ndjson" \
    --slurpfile expected "${tmp_dir}/expected.json" \
    --slurpfile changes "${tmp_dir}/ok-changes.ndjson" \
    --slurpfile negative "${tmp_dir}/no-neg.json" \
    -f "${chaos_dir}/verify-failed-swap.jq" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["window-results"] and .symptoms[0].issues[0].tenant == "beta" and .symptoms[0].issues[0].kind == "missing"' >/dev/null \
    || fail 'missing beta window did not report window-results'

cat >"${tmp_dir}/unended.ndjson" <<'EOF'
{"round":1,"partitions":4,"requested_ms":0,"answered_ms":10,"duration_ms":10,"exit_code":1,"ended":false}
EOF

jq -n --slurpfile delivered "${tmp_dir}/ok-delivered.ndjson" \
    --slurpfile expected "${tmp_dir}/expected.json" \
    --slurpfile changes "${tmp_dir}/unended.ndjson" \
    --slurpfile negative "${tmp_dir}/no-neg.json" \
    -f "${chaos_dir}/verify-failed-swap.jq" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["change-not-ended"]' >/dev/null \
    || fail 'unended change did not report change-not-ended'

printf 'failed-swap self-test passed\n'
