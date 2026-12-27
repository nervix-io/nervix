#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stateful scenario's state inspection (--inspect-state): the option checks, the
# observation normalizer on a page, a typed refusal and a transcript without an answer, and every
# verdict of verify-inspection-evidence.sh on passing evidence and on each way a report can name
# the wrong owner, the wrong process or the killed node, describe running state as stored, lose
# durable state, hold rows its input never carried, or go on from a continuation anywhere but after
# the keys its page returned. Last, the reads themselves through the production CLI requests, which
# must take each answer from the CLI's stdout however its stderr interleaves with it.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
verifier="${chaos_dir}/verify-inspection-evidence.sh"
normalizer="${chaos_dir}/state-inspection-observation.jq"
fixture="${chaos_dir}/tests/state-inspection-fixture.jq"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'state inspection self-test failed: %s\n' "$*" >&2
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

expect_setup_rejection 'only the stateful scenario inspects state' '--inspect-state applies only to stateful' \
    "${chaos_dir}/run-baseline.sh" --scenario baseline --image fixture --inspect-state
expect_setup_rejection 'inspection needs a crashed owner on three nodes' \
    '--inspect-state requires --nodes 3 and --fault owner-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --inspect-state
expect_setup_rejection 'inspection refuses another fault' \
    '--inspect-state requires --nodes 3 and --fault owner-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --fault owner-pause --inspect-state

families=(relay deduplicator window reorderer correlator wasm inferencer)
jq -nc --arg run_id self --arg batch held -f "${chaos_dir}/fixtures/generate-inspection.jq" >"${tmp_dir}/held.ndjson"
jq -nc --arg run_id self --arg batch recovered -f "${chaos_dir}/fixtures/generate-inspection.jq" \
    >"${tmp_dir}/recovered.ndjson"
[[ "$(wc -l <"${tmp_dir}/held.ndjson")" -eq 8 && "$(wc -l <"${tmp_dir}/recovered.ndjson")" -eq 4 ]] \
    || fail 'the inspection batches did not hold eight and four records'

# The state each family holds at a stage of a passing run: exact at the milestone, durable state and
# the rows of the reorderer and the correlator kept after the fault.
rows_for() {
    local family="$1"
    local stage="$2"
    jq -nc --arg family "${family}" --arg stage "${stage}" \
        --slurpfile held "${tmp_dir}/held.ndjson" --slurpfile recovered "${tmp_dir}/recovered.ndjson" '
        def branches: ("alpha", "beta");
        def held_rows($section; $records):
            [$records[] | {section: $section, branch: .branch_name,
                           fields: {event_id, branch_name, sequence, received_at: 1}}];
        if $family == "relay" then
            [branches as $branch | {section: "record", branch: $branch,
              fields: {branch_name: $branch, profile_version: (if $stage == "milestone" then 2 else 3 end)}}]
        elif $family == "deduplicator" then
            [branches as $branch | (if $stage == "milestone" then ["key-1", "key-2"] else ["key-1", "key-2", "key-3"] end)[]
             | {section: "keys", branch: $branch, fields: {dedup_key: ., seen_at: 1}}]
        elif $family == "window" then
            [branches as $branch | (if $stage == "milestone" then [49, 51] else [] end)[]
             | {section: "rows", branch: $branch, fields: {branch_name: $branch, sequence: .}}]
        elif $family == "reorderer" then
            held_rows("pending"; if $stage == "recovered" then $held + $recovered else $held end)
        elif $family == "correlator" then
            held_rows("left"; if $stage == "recovered" then $held + $recovered else $held end)
        elif $family == "inferencer" then
            [branches as $branch | {section: "header", branch: $branch, fields: {branch_name: $branch}}]
        else [] end'
}

# The answer of FAMILY at STAGE, one unit owned and served by OWNER in INCARNATION at STAGE_LABEL.
spec_for() {
    local family="$1"
    local stage="$2"
    local owner="$3"
    local incarnation="$4"
    local replicas="$5"
    local stage_label="${6:-live}"
    jq -nc --arg family "${family}" --arg owner "${owner}" --argjson incarnation "${incarnation}" \
        --argjson replicas "${replicas}" --arg stage "${stage_label}" --argjson rows "$(rows_for "${family}" "${stage}")" '
        {family: $family,
         units: [{unit: "single", owner: $owner, replicas: $replicas,
                  origin: {node: $owner, incarnation: $incarnation, stage: $stage}, rows: $rows}
                 + (if $family == "wasm" then {wasm: {total: 2, failed: 0, checkpoints: [5, 6]}} else {} end)]}'
}

# Writes the observation of SPEC, read in PHASE, to OUTPUT.json through the fixture and normalizer.
observe() {
    local read_phase="$1"
    local spec="$2"
    local output="$3"
    local family
    family="$(jq -r '.family' <<<"${spec}")"
    jq -n --argjson spec "${spec}" -f "${fixture}" >"${output}.document.json"
    jq -n --slurpfile document "${output}.document.json" --arg family "${family}" --arg phase "${read_phase}" \
        --arg host nervix-1 --arg statement "SHOW ${family} STATE FORMAT JSON;" \
        --arg started "${observed_at}" --arg finished "$((observed_at + 5))" --arg status 0 \
        -f "${normalizer}" >"${output}.json"
    observed_at=$((observed_at + 10))
}
observed_at=1000

# The normalizer keeps a table's rows, a WASM page's units, a refusal's typed reason, and reads a
# transcript without an answer as unreadable.
observe milestone "$(spec_for reorderer milestone node-3 13 '["node-2"]')" "${tmp_dir}/normalized-table"
jq -e '.status == "table" and .table == "pending" and .rows_count == 8
       and ([.rows[] | select(.section == "pending")] | length) == 8' "${tmp_dir}/normalized-table.json" >/dev/null \
    || fail 'the normalizer did not keep the flat state table and its rows'
# The table ends with each row's ordering key, whose sequence field shares the name of the row's
# own sequence and holds its negation: a row keeps the value it arrived with.
jq -e '[.rows[].fields.sequence] | sort == [1, 1, 2, 2, 3, 3, 4, 4]' "${tmp_dir}/normalized-table.json" >/dev/null \
    || fail 'the normalizer reported a key field in place of the held row field of the same name'
observe milestone "$(spec_for wasm milestone node-3 13 '["node-2"]')" "${tmp_dir}/normalized-page"
jq -e '.status == "page" and .units[0].owner == "node-3" and .units[0].origin.incarnation == 13' "${tmp_dir}/normalized-page.json" >/dev/null \
    || fail 'the normalizer did not keep the WASM page and its owner'
observe outage '{"family":"relay","rejection":"owner_unavailable"}' "${tmp_dir}/normalized-refusal"
jq -e '.status == "rejected" and .rejection == "owner_unavailable"' "${tmp_dir}/normalized-refusal.json" >/dev/null \
    || fail 'the normalizer did not keep a typed refusal'
: >"${tmp_dir}/no-answer.document.json"
jq -n --slurpfile document "${tmp_dir}/no-answer.document.json" --arg family relay --arg phase outage \
    --arg host nervix-1 --arg statement s --arg started 1 --arg finished 2 --arg status 1 \
    -f "${normalizer}" >"${tmp_dir}/no-answer.json"
jq -e '.status == "unreadable"' "${tmp_dir}/no-answer.json" >/dev/null \
    || fail 'the normalizer did not read a transcript without an answer as unreadable'

# A complete record stream gives the verifier one observation. A cut stream without a terminal
# document is incomplete, and a typed refusal after a prefix supplies the refusal's own reason.
cat >"${tmp_dir}/wasm.jsonl" <<'JSONL'
{"type":"read","statement":0,"entity":{"domain":"tenant","kind":"WasmProcessor","name":"chaos_counter"},"unit_count":1}
{"type":"unit","unit":{"unit":"Single","wasm":{"branches":[]}}}
{"type":"branch","unit":"Single","entry":{"checkpoint":{"published_revision":5}},"continuation":"position"}
JSONL
wasm_page() {
    jq -cs -L "${chaos_dir}" 'include "wasm-state-records"; wasm_state_page'
}
[[ -z "$(wasm_page <"${tmp_dir}/wasm.jsonl")" ]] || fail 'a cut record stream became a page'
{
    cat "${tmp_dir}/wasm.jsonl"
    printf '%s\n' '{"scope":"domain_node","outcome":"rejected","rejection":"deadline"}'
} | wasm_page | jq -e '.outcome == "rejected" and .rejection == "deadline"' >/dev/null \
    || fail 'the record stream did not keep the typed deadline refusal'
{
    cat "${tmp_dir}/wasm.jsonl"
    printf '%s\n' '{"type":"complete","counts":{"branches":1,"rows":0,"bytes":0},"continuation":null}'
} | wasm_page | jq -e '.outcome == "page" and .counts.branches == 1 and .units[0].wasm.branches[0].checkpoint.published_revision == 5' >/dev/null \
    || fail 'the record stream did not give the verifier the completed branch entry'

# Passing evidence: node-3 owned the state with node-2 as its replica, was killed, and node-2 took
# it over. node-3 restarted in incarnation 14 while node-2 kept the state.
evidence="${tmp_dir}/evidence"
placement() {
    local owner="$1"
    local replicas="$2"
    jq -nc --arg owner "${owner}" --arg replicas "${replicas}" '
        ["RELAY chaos_profiles", "DEDUPLICATOR chaos_dedup", "WINDOW PROCESSOR chaos_window",
         "REORDERER chaos_reorderer", "CORRELATOR chaos_correlator", "WASM PROCESSOR chaos_counter",
         "INFERENCER chaos_running"]
        | map({key: ., value: {units: [], owner: $owner, replicas: $replicas}}) | from_entries'
}
mkdir -p "${evidence}"/{milestone,outage,failover,recovered}/reads
jq -n --slurpfile held "${tmp_dir}/held.ndjson" --slurpfile recovered "${tmp_dir}/recovered.ndjson" '
    {state_owner: "node-3", killed: "node-3", owner_incarnation: 13, partitions: 1, profile_milestone: 2,
     batches: {held: $held, recovered: $recovered}}' >"${evidence}/context.json"
placement node-3 node-2 >"${evidence}/milestone/placement.json"
placement node-2 node-1 >"${evidence}/failover/placement.json"
placement node-2 node-3 >"${evidence}/recovered/placement.json"
printf '{"node-1":11,"node-2":12,"node-3":13}\n' >"${evidence}/milestone/cluster.json"
printf '{"node-1":11,"node-2":12}\n' >"${evidence}/failover/cluster.json"
printf '{"node-1":11,"node-2":12,"node-3":14}\n' >"${evidence}/recovered/cluster.json"
for family in "${families[@]}"; do
    relay_stage=live
    observe milestone "$(spec_for "${family}" milestone node-3 13 '["node-2"]')" "${evidence}/milestone/reads/${family}"
    if [[ "${family}" == relay || "${family}" == window ]]; then
        observe outage "{\"family\":\"${family}\",\"rejection\":\"owner_unavailable\"}" "${evidence}/outage/reads/${family}"
    elif [[ "${family}" == deduplicator ]]; then
        observe outage "{\"family\":\"${family}\",\"rejection\":\"deadline\"}" "${evidence}/outage/reads/${family}"
    else
        observe outage "$(spec_for "${family}" failover node-2 12 '["node-1"]')" "${evidence}/outage/reads/${family}"
    fi
    observe failover "{\"family\":\"${family}\",\"rejection\":\"not_ready\"}" "${evidence}/failover/reads/${family}-1"
    if [[ "${family}" == relay ]]; then
        relay_stage=stored
    fi
    observe failover "$(spec_for "${family}" failover node-2 12 '["node-1"]' "${relay_stage}")" \
        "${evidence}/failover/reads/${family}-2"
    observe recovered "$(spec_for "${family}" recovered node-2 12 '["node-3"]')" "${evidence}/recovered/reads/${family}"
done
# The first page returned the milestone's two keys of alpha. The read its continuation resumes after
# recovery goes on with the key alpha got since and the keys of beta.
first_page="$(spec_for deduplicator milestone node-3 13 '["node-2"]' \
    | jq -c '.continuation = "issued-at-the-milestone" | .units[0].rows |= .[0:2]')"
observe continuation "${first_page}" "${evidence}/milestone/reads/deduplicator-first-page"
resumed="$(spec_for deduplicator recovered node-2 12 '["node-3"]' | jq -c '.units[0].rows |= .[2:]')"
observe resumed "${resumed}" "${evidence}/recovered/reads/deduplicator-resumed"

expect_pass() {
    local case_name="$1"
    "${verifier}" --evidence "${evidence}" --result "${tmp_dir}/verdict.json" >"${tmp_dir}/pass.out" 2>&1 \
        || fail "${case_name} was rejected: $(cat "${tmp_dir}/pass.out")"
}

# Replaces the observation at OUTPUT with SPEC read in PHASE, runs the verifier, which must reject
# the evidence naming FAILURE, and restores the passing observation.
expect_failure() {
    local case_name="$1"
    local failure="$2"
    local read_phase="$3"
    local spec="$4"
    local output="$5"
    cp "${output}.json" "${tmp_dir}/saved.json"
    observe "${read_phase}" "${spec}" "${output}"
    # The replacement keeps its place among a family's attempts, which the verifier orders by time.
    jq --slurpfile saved "${tmp_dir}/saved.json" \
        '.started_ms = $saved[0].started_ms | .finished_ms = $saved[0].finished_ms' \
        "${output}.json" >"${output}.json.next"
    mv "${output}.json.next" "${output}.json"
    local status=0
    "${verifier}" --evidence "${evidence}" --result "${tmp_dir}/verdict.json" >"${tmp_dir}/failure.out" 2>&1 \
        || status=$?
    cp "${tmp_dir}/saved.json" "${output}.json"
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected verdict 1: $(cat "${tmp_dir}/failure.out")"
    jq -e --arg failure "${failure}" 'any(.failures[]; contains($failure))' "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name} did not report '${failure}': $(jq -c '.failures' "${tmp_dir}/verdict.json")"
}

expect_pass 'the passing inspection evidence'
jq -e '.verdict == "pass" and .owners.failover.wasm == ["node-2"] and .stages.failover.wasm == ["live"]
       and .outage.relay.rejection == "owner_unavailable" and .failover_refusals.wasm == ["not_ready"]
       and .resumed_continuation == {status: "table", rejection: null, keys: 4}' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "the passing verdict did not record owners, stages and refusals: $(cat "${tmp_dir}/verdict.json")"

expect_failure 'a failover WASM page served by the killed owner' 'names the killed node node-3' failover \
    "$(spec_for wasm failover node-3 13 '["node-2"]')" "${evidence}/failover/reads/wasm-2"
expect_failure 'an outage read refused with an untyped outage reason' 'refused as unknown_entity' outage \
    '{"family":"reorderer","rejection":"unknown_entity"}' "${evidence}/outage/reads/reorderer"
expect_failure 'an outage read the CLI could not answer' \
    'the outage read of correlator was unreadable: request_failed: connection reset' outage \
    '{"family":"correlator","error":{"code":"request_failed","message":"connection reset"}}' \
    "${evidence}/outage/reads/correlator"
expect_failure 'a WASM page naming a stale process incarnation' 'names incarnation 13 of node-2' recovered \
    "$(spec_for wasm recovered node-2 13 '["node-3"]')" "${evidence}/recovered/reads/wasm"
expect_failure 'running WASM state described as stored' 'reports a "stored" read of running state' failover \
    "$(spec_for wasm failover node-2 12 '["node-1"]' stored)" "${evidence}/failover/reads/wasm-2"
expect_failure 'an owner listed among its replicas' 'lists its owner among its replicas' recovered \
    "$(spec_for wasm recovered node-2 12 '["node-2"]')" "${evidence}/recovered/reads/wasm"
expect_failure 'a WASM report naming another owner than DESCRIBE' 'names node-1 as its owner where DESCRIBE names node-2' \
    recovered "$(spec_for wasm recovered node-1 11 '["node-3"]')" "${evidence}/recovered/reads/wasm"
expect_failure 'a milestone WASM read away from the state owner' 'not the state owner node-3' milestone \
    "$(spec_for wasm milestone node-2 12 '["node-3"]')" "${evidence}/milestone/reads/wasm"
lost_keys="$(spec_for deduplicator recovered node-2 12 '["node-3"]' \
    | jq -c '.units[0].rows |= map(select(.fields.dedup_key != "key-2"))')"
expect_failure 'a deduplicator key lost after the fault' 'no longer remembers 2 keys durable at the milestone' \
    recovered "${lost_keys}" "${evidence}/recovered/reads/deduplicator"
old_profile="$(spec_for relay failover node-2 12 '["node-1"]' | jq -c '.units[0].rows |= map(.fields.profile_version = 1)')"
expect_failure 'a relay profile regressed below the milestone' 'holds no profile of version 2 or later for alpha' \
    failover "${old_profile}" "${evidence}/failover/reads/relay-2"
expect_failure 'a reorderer that lost the rows produced after recovery' 'does not hold alpha/5, alpha/6' recovered \
    "$(spec_for reorderer failover node-2 12 '["node-3"]')" "${evidence}/recovered/reads/reorderer"
released="$(spec_for reorderer failover node-2 12 '["node-1"]' | jq -c '.units[0].rows = []')"
expect_failure 'a reorderer whose rows were lost with the killed owner' \
    'the failover read of reorderer does not hold alpha/1, alpha/2, alpha/3, alpha/4, beta/1' failover \
    "${released}" "${evidence}/failover/reads/reorderer-2"
new_rows="$(spec_for reorderer recovered node-2 12 '["node-3"]' | jq -c '.units[0].rows |= map(select(.fields.sequence > 4))')"
expect_failure 'a reorderer that lost the rows of the milestone after the failover' \
    'the recovered read of reorderer does not hold alpha/1, alpha/2, alpha/3, alpha/4, beta/1' recovered \
    "${new_rows}" "${evidence}/recovered/reads/reorderer"

waiting="$(spec_for correlator failover node-2 12 '["node-1"]' | jq -c '.units[0].rows = []')"
expect_failure 'a correlator whose records were lost with the killed owner' \
    'the failover read of correlator does not hold alpha/1, alpha/2, alpha/3, alpha/4, beta/1' failover \
    "${waiting}" "${evidence}/failover/reads/correlator-2"

# A planned move after the failover cuts the rows a reorderer holds, so they are not required of the
# owner it moved to.
cp "${evidence}/recovered/placement.json" "${tmp_dir}/placement.json"
cp "${evidence}/recovered/reads/reorderer.json" "${tmp_dir}/reorderer.json"
jq '."REORDERER chaos_reorderer".owner = "node-1"' "${tmp_dir}/placement.json" >"${evidence}/recovered/placement.json"
observe recovered "${new_rows}" "${evidence}/recovered/reads/reorderer"
expect_pass 'the rows of a reorderer moved after the failover'
cp "${tmp_dir}/placement.json" "${evidence}/recovered/placement.json"
cp "${tmp_dir}/reorderer.json" "${evidence}/recovered/reads/reorderer.json"

foreign="$(spec_for correlator recovered node-2 12 '["node-3"]' \
    | jq -c '.units[0].rows += [{section: "left", branch: "beta", fields: {event_id: "x", branch_name: "beta", sequence: 99, received_at: 1}}]')"
expect_failure 'a correlator holding a row its input never carried' 'holds beta/99 in left' recovered \
    "${foreign}" "${evidence}/recovered/reads/correlator"
expect_failure 'a milestone guest page without both branches' 'lists the guest state of 0 branches' milestone \
    '{"family":"wasm","units":[{"unit":"single","owner":"node-3","replicas":["node-2"],"origin":{"node":"node-3","incarnation":13,"stage":"live"},"rows":[]}]}' \
    "${evidence}/milestone/reads/wasm"
expect_failure 'a WASM page served by a node other than its owner' 'was served by node-1, not by its owner node-2' recovered \
    "$(spec_for wasm recovered node-2 12 '["node-3"]' | jq -c '.units[0].origin.node = "node-1" | .units[0].origin.incarnation = 11')" \
    "${evidence}/recovered/reads/wasm"
expect_failure 'a failover attempt refused with an untyped reason before its page' \
    'a failover read of reorderer before its page was rejected as reply_too_large' failover \
    '{"family":"reorderer","rejection":"reply_too_large"}' "${evidence}/failover/reads/reorderer-1"
expect_failure 'a continuation refused after the failover' \
    'the resumed read of deduplicator was rejected as stale_continuation' resumed \
    '{"family":"deduplicator","rejection":"stale_continuation"}' "${evidence}/recovered/reads/deduplicator-resumed"
expect_failure 'a continuation that began the read again' 'returned 2 keys of the first page again, such as alpha/key-1' \
    resumed "$(spec_for deduplicator recovered node-2 12 '["node-3"]')" "${evidence}/recovered/reads/deduplicator-resumed"
expect_failure 'a continuation that passed over a branch' 'left out 2 keys of the milestone, such as beta/key-1' resumed \
    "$(jq -c '.units[0].rows |= .[0:1]' <<<"${resumed}")" "${evidence}/recovered/reads/deduplicator-resumed"
expect_failure 'a continuation that returned a key twice' 'returned 1 keys twice' resumed \
    "$(jq -c '.units[0].rows |= . + .[0:1]' <<<"${resumed}")" "${evidence}/recovered/reads/deduplicator-resumed"
expect_failure 'a resumed read that did not reach the end' 'the resumed read of deduplicator left selected state unread' \
    resumed "$(jq -c '.continuation = "more"' <<<"${resumed}")" "${evidence}/recovered/reads/deduplicator-resumed"
expect_failure 'a milestone page that left keys unread' 'left selected state unread' milestone \
    "$(spec_for deduplicator milestone node-3 13 '["node-2"]' | jq -c '.continuation = "more"')" \
    "${evidence}/milestone/reads/deduplicator"
expect_failure 'a failover read that never reached a page' 'the failover read of inferencer was rejected as not_ready' \
    failover '{"family":"inferencer","rejection":"not_ready"}' "${evidence}/failover/reads/inferencer-2"

# Evidence without an observation of every family is unusable, not a verdict.
mv "${evidence}/outage/reads/wasm.json" "${tmp_dir}/wasm-outage.json"
status=0
"${verifier}" --evidence "${evidence}" --result "${tmp_dir}/verdict.json" >"${tmp_dir}/unusable.out" 2>&1 || status=$?
mv "${tmp_dir}/wasm-outage.json" "${evidence}/outage/reads/wasm.json"
[[ "${status}" -eq 2 ]] || fail "evidence without an outage read of wasm returned ${status}, expected 2"
grep -Fq '0 outage reads of wasm' "${tmp_dir}/unusable.out" \
    || fail "the unusable verdict did not name the missing read: $(cat "${tmp_dir}/unusable.out")"
expect_pass 'the restored passing inspection evidence'

# The reads themselves, through the production CLI requests of run-baseline.sh. Docker carries the
# CLI's stdout and stderr as two streams and keeps no order between them, so the stand-in for the
# administration helper writes each answer in pieces, in an order a transcript merging both streams
# cannot read. The typed answer must come from stdout alone, with stderr kept beside it.
production_functions() {
    local name
    for name in "$@"; do
        awk -v head="${name}() {" 'index($0, head) == 1 {copy = 1} copy {print} copy && /^}$/ {exit}' \
            "${chaos_dir}/run-baseline.sh"
    done
}
production_functions helper_request run_cli cli_command domain_cli_command >"${tmp_dir}/requests.sh"
# shellcheck source=/dev/null
source "${tmp_dir}/requests.sh"
for helper in helper_request run_cli cli_command domain_cli_command; do
    declare -F "${helper}" >/dev/null || fail "run-baseline.sh no longer defines ${helper}"
done
script_dir="${chaos_dir}"
# shellcheck source=../state-inspection.sh
source "${chaos_dir}/state-inspection.sh"
artifact_dir="${tmp_dir}/run"
mkdir -p "${artifact_dir}"
cli_host=nervix-2
CHAOS_PASSWORD=fixture-password
remaining_seconds() { printf '90\n'; }
epoch_ms() { printf '1000\n'; }
# The administration helper records the node and the statement of each request and plays the
# CLI's output with the function cli_reply names.
compose() {
    [[ "$1" == exec && "$4" == admin && "$9" == nervix-cli ]] || return 65
    printf '%s %s\n' "${11}" "${*: -1}" >>"${tmp_dir}/cli-requests.txt"
    "${cli_reply}"
}
# The typed refusal of FAMILY with REJECTION, as the CLI prints it with FORMAT JSON.
refusal_document() {
    jq -n --argjson spec "$(jq -nc --arg family "$1" --arg rejection "$2" '{family: $family, rejection: $rejection}')" \
        -f "${fixture}"
}
# The report the CLI prints on stderr when a command fails, which repeats the answer.
failure_report() {
    printf 'Error: transaction inspection failed: %s\n╰╴at crates/nervix-cli/src/main.rs:904:17\n' "$1"
}
# A refused read whose report lands inside its document, before the closing brace, as in the run
# that judged a deadline refusal unreadable.
reply_report_inside() {
    local document
    document="$(refusal_document relay deadline)"
    printf '%s\n' "${document%$'\n'\}}"
    failure_report "${document}" >&2
    printf '}\n'
    return 1
}
# A refused read whose report comes before its document.
reply_report_first() {
    local document
    document="$(refusal_document window owner_unavailable)"
    failure_report "${document}" >&2
    printf '%s\n' "${document}"
    return 1
}
capture_dir="${tmp_dir}/capture"
mkdir -p "${capture_dir}"
compose_warning='time="2026-12-10T18:00:00Z" level=warning msg="Found orphan containers"'
# The guest's page with both branches, as JSON Lines records.
jq -n --argjson spec "$(spec_for wasm milestone node-3 13 '["node-2"]')" -f "${fixture}" \
    | jq -c -f "${chaos_dir}/tests/wasm-state-record-fixture.jq" >"${capture_dir}/wasm-records.jsonl"
# A JSON Lines read refused after it wrote its first records. The CLI reports the typed refusal on
# stderr after them, then the report, and both land inside the unit record.
reply_wasm_refused_after_records() {
    local refusal unit
    refusal="$(jq -nc --argjson spec '{"family":"wasm","rejection":"deadline"}' -f "${fixture}")"
    unit="$(sed -n 2p "${capture_dir}/wasm-records.jsonl")"
    sed -n 1p "${capture_dir}/wasm-records.jsonl"
    printf '%s' "${unit:0:40}"
    printf '%s\n' "${refusal}" >&2
    failure_report "${refusal}" >&2
    printf '%s\n' "${unit:40}"
    return 1
}
# A completed JSON Lines read with a line of Compose's own on stderr inside each branch record.
reply_wasm_page() {
    local record
    while IFS= read -r record; do
        if [[ "${record}" == '{"type":"branch"'* ]]; then
            printf '%s' "${record:0:40}"
            printf '%s\n' "${compose_warning}" >&2
            printf '%s\n' "${record:40}"
        else
            printf '%s\n' "${record}"
        fi
    done <"${capture_dir}/wasm-records.jsonl"
}
# DESCRIBE CLUSTER with a line of Compose's own on stderr between a node and its incarnation.
reply_cluster() {
    printf 'node: node-1 (leader)\n'
    printf '%s\n' "${compose_warning}" >&2
    printf '  incarnation: 11\nnode: node-2\n  incarnation: 12\nnode: node-3\n  incarnation: 13\n'
}
# Reads FAMILY with cli_reply set to REPLY into the capture directory and requires its observation
# to match FILTER and its stderr to hold EXPECTED_STDERR.
expect_read() {
    local case_name="$1"
    local family="$2"
    local reply="$3"
    local filter="$4"
    local expected_stderr="$5"
    local output="${capture_dir}/${reply}"
    cli_reply="${reply}"
    (inspection_read "${family}" nervix-1 "${output}" outage) >"${capture_dir}/${reply}.controller.txt" 2>&1 \
        || fail "${case_name} ended the controller: $(cat "${capture_dir}/${reply}.controller.txt")"
    jq -e "${filter}" "${output}.json" >/dev/null || fail "${case_name} was misread: $(cat "${output}.json")"
    grep -Fq -- "${expected_stderr}" "${output}.stderr" \
        || fail "${case_name} did not keep the CLI's stderr apart: $(cat "${output}.stderr" 2>&1)"
    if grep -Fq -- "${expected_stderr}" "${output}.txt"; then
        fail "${case_name} kept the CLI's stderr in its stdout transcript"
    fi
}
expect_read 'a refusal whose report lands inside its document' relay reply_report_inside \
    '.status == "rejected" and .rejection == "deadline" and .cli_status == 1' 'Error: transaction inspection failed'
expect_read 'a refusal whose report comes first' window reply_report_first \
    '.status == "rejected" and .rejection == "owner_unavailable" and .cli_status == 1' 'Error: transaction inspection failed'
expect_read 'a JSON Lines refusal reported on stderr after its records' wasm reply_wasm_refused_after_records \
    '.status == "rejected" and .rejection == "deadline" and .cli_status == 1' 'Error: transaction inspection failed'
expect_read 'a JSON Lines page with Compose output inside its records' wasm reply_wasm_page \
    '.status == "page" and ([.units[].wasm.checkpoints[].published_revision] == [5, 6])
     and all(.units[].wasm.checkpoints[]; .persisted_revision == .published_revision
             and .replicas == [{node: "node-2", replicated_revision: .published_revision}]
             and .latest_save_failed == false)' 'level=warning'
grep -Fxq 'http://nervix-1:47391 SHOW RELAY chaos_profiles MATERIALIZED STATE record FORMAT JSON;' "${tmp_dir}/cli-requests.txt" \
    || fail "a read did not reach the selected node with its statement: $(cat "${tmp_dir}/cli-requests.txt")"
grep -Fxq 'http://nervix-1:47391 SHOW WASM PROCESSOR chaos_counter STATE FORMAT JSONL;' "${tmp_dir}/cli-requests.txt" \
    || fail "the guest read did not ask for JSON Lines: $(cat "${tmp_dir}/cli-requests.txt")"
[[ "${cli_host}" == nervix-2 ]] || fail 'a read did not restore the selected CLI host'
cli_reply=reply_cluster
inspection_cluster_incarnations nervix-1 "${capture_dir}/cluster" node-1 node-2 node-3 \
    || fail "DESCRIBE CLUSTER was misread: $(cat "${capture_dir}/cluster.json" 2>&1)"
jq -e '. == {"node-1": 11, "node-2": 12, "node-3": 13}' "${capture_dir}/cluster.json" >/dev/null \
    || fail "DESCRIBE CLUSTER did not give every incarnation: $(cat "${capture_dir}/cluster.json")"
grep -Fq 'level=warning' "${capture_dir}/cluster.stderr" || fail 'DESCRIBE CLUSTER did not keep the CLI stderr apart'
[[ "${cli_host}" == nervix-2 ]] || fail 'DESCRIBE CLUSTER did not restore the selected CLI host'

printf 'state inspection self-test passed\n'
