#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chaos_dir="$(cd "${script_dir}/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

bash -n "${chaos_dir}/wasm-state-delete-scenario.sh" \
    || fail 'wasm-state-delete-scenario.sh has a syntax error'

artifact_dir="${tmp_dir}"
run_id=self-test
script_dir="${chaos_dir}"
scenario=wasm-state-delete
case_dir="${tmp_dir}/wasm-state-delete"
mkdir -p "${artifact_dir}"/{fixtures,results,traffic} "${case_dir}"
# shellcheck source=../wasm-state-delete-scenario.sh
source "${chaos_dir}/wasm-state-delete-scenario.sh"
phase() { :; }

wasm_delete_cli() { printf '%s\n' "$1" >>"${tmp_dir}/commands.txt"; }
wasm_delete_clear_target "${case_dir}" 1 || fail 'clear target failed'
[[ "$(<"${tmp_dir}/commands.txt")" == "DELETE WASM PROCESSOR wasm_delete_counter STATE counters WHERE branch.branch_name = 'target';" ]] \
    || fail "unexpected clear command: $(<"${tmp_dir}/commands.txt")"

# Verify jq verdict passes on strict delivery with sibling uninterrupted and target reset 3 times.
jq -n '{verdict:"pass",symptoms:[]}' >"${tmp_dir}/delivery.json"
: >"${tmp_dir}/accepted.ndjson"
: >"${tmp_dir}/counted.ndjson"
for i in $(seq 0 7); do
    jq -nc --arg id "t-$i" --argjson seq "$i" '{event_id:$id,branch_name:"target",sequence:$seq,branch_index:0,dedup_key:$id,content:"ok"}' >>"${tmp_dir}/accepted.ndjson"
    jq -nc --arg id "s-$i" --argjson seq "$i" '{event_id:$id,branch_name:"sibling",sequence:$seq,branch_index:1,dedup_key:$id,content:"ok"}' >>"${tmp_dir}/accepted.ndjson"
done
# Target counts: 1,2, 1,2, 1,2, 1,2 (3 resets); sibling counts: 1..8
target_counts=(1 2 1 2 1 2 1 2)
for i in $(seq 0 7); do
    jq -nc --arg id "t-$i" --argjson seq "$i" --argjson c "${target_counts[i]}" '{published_ms:1000,event_id:$id,branch_name:"target",sequence:$seq,branch_index:0,dedup_key:$id,content:"ok",branch_count:$c}' >>"${tmp_dir}/counted.ndjson"
    jq -nc --arg id "s-$i" --argjson seq "$i" --argjson c "$((i + 1))" '{published_ms:1000,event_id:$id,branch_name:"sibling",sequence:$seq,branch_index:1,dedup_key:$id,content:"ok",branch_count:$c}' >>"${tmp_dir}/counted.ndjson"
done
jq -n --slurpfile delivery "${tmp_dir}/delivery.json" \
    --slurpfile accepted "${tmp_dir}/accepted.ndjson" \
    --slurpfile counted "${tmp_dir}/counted.ndjson" \
    -f "${chaos_dir}/verify-wasm-state-delete.jq" >"${tmp_dir}/verdict.json"
jq -e '.verdict == "pass" and .target_resets == 3' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "expected pass verdict with 3 resets: $(<"${tmp_dir}/verdict.json")"

# Verify jq verdict catches sibling count mismatch.
jq -c 'if .branch_name == "sibling" and .sequence == 7 then .branch_count = 1 else . end' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/bad-counted.ndjson"
jq -n --slurpfile delivery "${tmp_dir}/delivery.json" \
    --slurpfile accepted "${tmp_dir}/accepted.ndjson" \
    --slurpfile counted "${tmp_dir}/bad-counted.ndjson" \
    -f "${chaos_dir}/verify-wasm-state-delete.jq" >"${tmp_dir}/bad-verdict.json"
jq -e '.verdict == "fail" and any(.symptoms[]; .name == "sibling-count-broken")' "${tmp_dir}/bad-verdict.json" >/dev/null \
    || fail "expected sibling-count-broken failure: $(<"${tmp_dir}/bad-verdict.json")"

echo 'wasm-state-delete self-test passed'
