#!/usr/bin/env bash
set -euo pipefail

# Self-test of the second-growth scenario: its option checks, its record generator, and its strict
# verdict over synthetic ledgers. Runs without a container or product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'second-growth self-test failed: %s\n' "$*" >&2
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

grep -Fq 'second-growth' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits second-growth'
expect_setup_rejection 'second-growth runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario second-growth --image fixture --nodes 2
expect_setup_rejection 'second-growth takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario second-growth --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'second-growth names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario second-growth --image fixture \
    --expect-failure records-stalled,lost-records

# Record generator checks.
for round in 0 1 2 3 4 5; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers 64 --argjson partitions 4 \
        -f "${chaos_dir}/fixtures/generate-second-growth.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-5].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    all(.partition == .record.read_from)
    and (map(.record.event_id) | unique | length) == 384
    and (map(.record) | group_by(.branch_name) | length == 64
        and all(map(.sequence) == [0, 1, 2, 3, 4, 5]
            and (if .[0].placed_first == "newer" then .[3].order_name == .[0].order_name else .[3].order_name == .[2].order_name end)
            and (map(.order_name) | unique | length) == 5
            and (map(.placed_first) | unique | length) == 1))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'generated orders do not match the expected 6-round split'

# Verdict check: clean pass.
cat >"${tmp_dir}/steps-pass.ndjson" <<'EOF'
{"step":"round 0","delivered":true,"ended":null,"at_ms":1}
{"step":"round 1","delivered":true,"ended":null,"at_ms":2}
{"step":"round 2","delivered":true,"ended":null,"at_ms":3}
{"step":"first growth","delivered":null,"ended":true,"at_ms":4}
{"step":"round 4","delivered":true,"ended":null,"at_ms":5}
{"step":"round 5","delivered":true,"ended":null,"at_ms":6}
{"step":"second growth","delivered":null,"ended":true,"at_ms":7}
EOF
echo '{"verdict":"pass","symptoms":[]}' >"${tmp_dir}/delivery-pass.json"
jq -c 'select(.record.sequence != 3) | .record.row_order = (
    if .record.sequence == 4 then
        (if .record.placed_first == "newer" then "order 1 of \(.record.branch_name | sub("^customer-"; "customer "))" else "order 2 of \(.record.branch_name | sub("^customer-"; "customer "))" end)
    else .record.order_name end
)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/placed-pass.ndjson"
jq -n --slurpfile steps "${tmp_dir}/steps-pass.ndjson" --slurpfile delivery "${tmp_dir}/delivery-pass.json" \
    --slurpfile placed "${tmp_dir}/placed-pass.ndjson" \
    -f "${chaos_dir}/verify-second-growth.jq" >"${tmp_dir}/verdict-pass.json"
jq -e '.verdict == "pass" and (.symptoms | length) == 0' "${tmp_dir}/verdict-pass.json" >/dev/null \
    || fail "clean ledger did not pass: $(cat "${tmp_dir}/verdict-pass.json")"

# Projected delivery ledgers satisfy verify-ledger.sh.
jq -c '.record | select(.sequence != 3) | . + {content: .order_name}' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -c '.record | del(.row_order) | . + {content: .order_name}' "${tmp_dir}/placed-pass.ndjson" >"${tmp_dir}/delivered.ndjson"
"${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${tmp_dir}/delivered.ndjson" "${tmp_dir}/ledger-pass.json" >/dev/null \
    || fail "projected delivery ledgers failed verify-ledger.sh: $(cat "${tmp_dir}/ledger-pass.json")"

# Verdict check: forgotten repeated order and forgotten materialized row.
jq -c '.record.row_order = (if .record.sequence == 4 then "forgotten" else .record.order_name end)' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/placed-forgot.ndjson"
jq -n --slurpfile steps "${tmp_dir}/steps-pass.ndjson" --slurpfile delivery "${tmp_dir}/delivery-pass.json" \
    --slurpfile placed "${tmp_dir}/placed-forgot.ndjson" \
    -f "${chaos_dir}/verify-second-growth.jq" >"${tmp_dir}/verdict-forgot.json"
jq -e '.verdict == "fail" and ([.symptoms[].name] | index("forgotten-orders") != null and index("forgotten-rows") != null)' \
    "${tmp_dir}/verdict-forgot.json" >/dev/null \
    || fail "forgotten ledger did not report forgotten-orders and forgotten-rows: $(cat "${tmp_dir}/verdict-forgot.json")"

# Verdict check: stalled round 4 and unended second growth.
cat >"${tmp_dir}/steps-stall.ndjson" <<'EOF'
{"step":"round 0","delivered":true,"ended":null,"at_ms":1}
{"step":"round 1","delivered":true,"ended":null,"at_ms":2}
{"step":"round 2","delivered":true,"ended":null,"at_ms":3}
{"step":"first growth","delivered":null,"ended":true,"at_ms":4}
{"step":"round 4","delivered":false,"ended":null,"at_ms":5}
{"step":"second growth","delivered":null,"ended":false,"at_ms":6}
EOF
jq -n --slurpfile steps "${tmp_dir}/steps-stall.ndjson" --slurpfile delivery "${tmp_dir}/delivery-pass.json" \
    --slurpfile placed "${tmp_dir}/placed-pass.ndjson" \
    -f "${chaos_dir}/verify-second-growth.jq" >"${tmp_dir}/verdict-stall.json"
jq -e '.verdict == "fail" and ([.symptoms[].name] | index("records-stalled") != null and index("change-not-ended") != null)' \
    "${tmp_dir}/verdict-stall.json" >/dev/null \
    || fail "stalled ledger did not report records-stalled and change-not-ended: $(cat "${tmp_dir}/verdict-stall.json")"

printf 'second-growth self-test passed\n'
