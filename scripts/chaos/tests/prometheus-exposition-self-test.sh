#!/usr/bin/env bash
set -euo pipefail

# Self-test of the prometheus-exposition scenario: its option checks, fixture generator, exposition
# text parser, and strict verdict over passing and symptomatic synthetic scrape ledgers. Every
# check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'prometheus-exposition self-test failed: %s\n' "$*" >&2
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

grep -Fq 'prometheus-exposition' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits prometheus-exposition'
expect_setup_rejection 'prometheus-exposition runs on three nodes' 'prometheus-exposition requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario prometheus-exposition --image fixture --nodes 1
expect_setup_rejection 'prometheus-exposition takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario prometheus-exposition --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'prometheus-exposition names no symptom bogus-symptom' \
    "${chaos_dir}/run-baseline.sh" --scenario prometheus-exposition --image fixture \
    --expect-failure scrape-failures,bogus-symptom

# --- Generator -----------------------------------------------------------------------------------

jq -nc --arg run_id run --arg phase warmup --arg region us --argjson offset 0 --argjson count 5 \
    -f "${chaos_dir}/fixtures/generate-prometheus-exposition.jq" >"${tmp_dir}/gen.ndjson"
jq -e -s 'length == 5 and all(.[]; .region == "us" and .count == 1) and (map(.event_id) | unique | length == 5)' \
    "${tmp_dir}/gen.ndjson" >/dev/null || fail 'fixture generator produced unexpected records'

# --- Exposition parser ---------------------------------------------------------------------------

python3 -B -I - "${chaos_dir}" <<'PY' || fail 'exposition parser check failed'
import importlib.util, pathlib, sys
spec = importlib.util.spec_from_file_location(
    "scraper", pathlib.Path(sys.argv[1]) / "prometheus_exposition_scraper.py"
)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

single = """# HELP chaos_orders_total Chaos Prometheus exposition orders
# TYPE chaos_orders_total counter
chaos_orders_total{domain="chaos_prometheus_exposition",emitter="chaos_prom_orders",region="us"} 40
"""
parsed = mod.parse_exposition(single, "chaos_orders_total", "chaos_prometheus_exposition", "chaos_prom_orders", "us")
assert parsed["type_lines"] == 1 and parsed["sample_count"] == 1 and parsed["value"] == 40.0, parsed

empty = mod.parse_exposition("", "chaos_orders_total", "chaos_prometheus_exposition", "chaos_prom_orders", "us")
assert empty["type_lines"] == 0 and empty["sample_count"] == 0 and empty["value"] is None, empty

dup = single + single
parsed_dup = mod.parse_exposition(dup, "chaos_orders_total", "chaos_prometheus_exposition", "chaos_prom_orders", "us")
assert parsed_dup["type_lines"] == 2 and parsed_dup["sample_count"] == 2, parsed_dup
PY

# --- Verdicts ------------------------------------------------------------------------------------

cat >"${tmp_dir}/meta.json" <<'JSON'
{"initial_owner":"node-2","new_owner":"node-3","warmup_count":40,"post_failover_min":20}
JSON
printf '{}\n' >"${tmp_dir}/neg-before.json"
printf '{}\n' >"${tmp_dir}/neg-after.json"

run_verdict() {
    local ledger="$1"
    local result="$2"
    local status=0
    python3 -B -I "${chaos_dir}/verify_prometheus_exposition.py" \
        --ledger "${ledger}" --meta "${tmp_dir}/meta.json" \
        --negative-outcomes "${tmp_dir}/neg-before.json" "${tmp_dir}/neg-after.json" \
        --result "${result}" >/dev/null 2>&1 || status=$?
    printf '%s\n' "${status}"
}

node_sample() {
    local node="$1" status="$2" err="$3" tl="$4" sc="$5" val="$6"
    jq -nc --arg node "${node}" --argjson status "${status}" --argjson err "${err}" \
        --argjson tl "${tl}" --argjson sc "${sc}" --argjson val "${val}" \
        '{node:$node,status:$status,error:$err,help_lines:$tl,type_lines:$tl,family_samples:$sc,sample_count:$sc,value:$val,values:(if $val == null then [] else [$val] end)}'
}

round_line() {
    local r="$1" phase="$2" killed="$3" n1="$4" n2="$5" n3="$6"
    jq -nc --argjson r "${r}" --arg phase "${phase}" --argjson killed "${killed}" \
        --argjson n1 "${n1}" --argjson n2 "${n2}" --argjson n3 "${n3}" \
        '{kind:"scrape_round",round:$r,at_ms:($r*250),phase:$phase,phase_after:$phase,killed_node:$killed,killed_node_after:$killed,nodes:[$n1,$n2,$n3]}'
}

empty200() { node_sample "$1" 200 null 0 0 null; }
val200() { node_sample "$1" 200 null 1 1 "$2"; }
dead() { node_sample "$1" null '"ConnectionRefusedError: refused"' 0 0 null; }
boot503() { node_sample "$1" 503 null 0 0 null; }

# 1. Passing timeline: warmup reaches 40 on node-2, node-2 killed, node-3 resets to 5 then grows to 20,
#    node-2 restarts (503 then empty 200).
{
    round_line 1 warmup null "$(empty200 node-1)" "$(val200 node-2 10)" "$(empty200 node-3)"
    round_line 2 warmup null "$(empty200 node-1)" "$(val200 node-2 40)" "$(empty200 node-3)"
    round_line 3 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(empty200 node-3)"
    round_line 4 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 5)"
    round_line 5 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 20)"
    round_line 6 owner-restarted null "$(empty200 node-1)" "$(boot503 node-2)" "$(val200 node-3 20)"
    round_line 7 owner-restarted null "$(empty200 node-1)" "$(empty200 node-2)" "$(val200 node-3 20)"
} >"${tmp_dir}/pass.ndjson"

[[ "$(run_verdict "${tmp_dir}/pass.ndjson" "${tmp_dir}/pass.verdict.json")" -eq 0 ]] \
    || fail "passing timeline failed: $(cat "${tmp_dir}/pass.verdict.json")"
jq -e '.verdict == "pass" and .symptoms == [] and .summary.resets == 1' "${tmp_dir}/pass.verdict.json" >/dev/null \
    || fail "unexpected passing verdict: $(cat "${tmp_dir}/pass.verdict.json")"

# 2. Duplicate family on two nodes in the same round.
{
    cat "${tmp_dir}/pass.ndjson"
    round_line 8 owner-restarted null "$(empty200 node-1)" "$(val200 node-2 40)" "$(val200 node-3 20)"
} >"${tmp_dir}/dup.ndjson"
[[ "$(run_verdict "${tmp_dir}/dup.ndjson" "${tmp_dir}/dup.verdict.json")" -eq 1 ]] \
    || fail 'duplicate family exposure unexpectedly passed'
jq -e '([.symptoms[].name] | index("duplicate-family-exposure") != null) and ([.symptoms[].name] | index("stale-owner-exposure") != null)' \
    "${tmp_dir}/dup.verdict.json" >/dev/null || fail "missing duplicate/stale symptoms: $(cat "${tmp_dir}/dup.verdict.json")"

# 3. Scrape failure on a surviving node during failover.
{
    round_line 1 warmup null "$(empty200 node-1)" "$(val200 node-2 40)" "$(empty200 node-3)"
    round_line 2 owner-killed '"node-2"' "$(node_sample node-1 500 null 0 0 null)" "$(dead node-2)" "$(val200 node-3 5)"
    round_line 3 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 20)"
    round_line 4 owner-restarted null "$(empty200 node-1)" "$(empty200 node-2)" "$(val200 node-3 20)"
} >"${tmp_dir}/fail-scrape.ndjson"
[[ "$(run_verdict "${tmp_dir}/fail-scrape.ndjson" "${tmp_dir}/fail-scrape.verdict.json")" -eq 1 ]] \
    || fail 'surviving-node HTTP 500 unexpectedly passed'
jq -e '[.symptoms[].name] == ["scrape-failures"]' "${tmp_dir}/fail-scrape.verdict.json" >/dev/null \
    || fail "unexpected scrape-failures verdict: $(cat "${tmp_dir}/fail-scrape.verdict.json")"

# 4. Second counter reset on the new owner.
{
    round_line 1 warmup null "$(empty200 node-1)" "$(val200 node-2 40)" "$(empty200 node-3)"
    round_line 2 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 15)"
    round_line 3 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 5)"
    round_line 4 owner-killed '"node-2"' "$(empty200 node-1)" "$(dead node-2)" "$(val200 node-3 20)"
    round_line 5 owner-restarted null "$(empty200 node-1)" "$(empty200 node-2)" "$(val200 node-3 20)"
} >"${tmp_dir}/double-reset.ndjson"
[[ "$(run_verdict "${tmp_dir}/double-reset.ndjson" "${tmp_dir}/double-reset.verdict.json")" -eq 1 ]] \
    || fail 'double reset unexpectedly passed'
jq -e '[.symptoms[].name] == ["counter-reset-count-mismatch"]' "${tmp_dir}/double-reset.verdict.json" >/dev/null \
    || fail "unexpected double-reset verdict: $(cat "${tmp_dir}/double-reset.verdict.json")"

printf 'prometheus-exposition self-test passed\n'
