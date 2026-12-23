#!/usr/bin/env bash
set -euo pipefail

# Self-test of the reset-guest-copy scenario: its option checks, its record generator, the two
# domains its fixture installs, the predicates that decide whether its preconditions hold, and its
# strict verdict over synthetic counts. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'reset-guest-copy self-test failed: %s\n' "$*" >&2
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

grep -Fq 'reset-guest-copy' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits reset-guest-copy'
expect_setup_rejection 'reset-guest-copy takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario reset-guest-copy --image fixture --fault owner-crash
expect_setup_rejection 'reset-guest-copy needs an owner and two replicas' 'reset-guest-copy requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario reset-guest-copy --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'reset-guest-copy names no symptom saved-rows-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario reset-guest-copy --image fixture \
    --expect-failure guest-state-lost,saved-rows-lost

# --- The scenario's own functions ----------------------------------------------------------------

# What the controller supplies to the scenario it sources.
script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
mkdir -p "${artifact_dir}/fixtures" "${artifact_dir}/results"
# The sourced scenario and its shared helpers read these.
# shellcheck disable=SC2034
{
    scenario='reset-guest-copy'
    current_phase=self-test
    failure_category=product
    node_count=3
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    recovery_findings_ledger="${artifact_dir}/results/recovery-findings.ndjson"
    cli_host=nervix-1
    CHAOS_PASSWORD=self-test
}
# shellcheck source=../reset-guest-copy-scenario.sh
source "${chaos_dir}/reset-guest-copy-scenario.sh"

# Every statement the scenario sends is recorded, and answered with the reply the check prepared.
reply_file="${tmp_dir}/reply.txt"
statements_file="${tmp_dir}/statements.txt"
run_cli() {
    printf '%s %s %s\n' "${cli_host}" "${1:--}" "$(tr -s ' \n' ' ' <<<"$2")" >>"${statements_file}"
    [[ -z "${3:-}" ]] || : >"$3"
    cat "${reply_file}"
}
cli_command() {
    run_cli '' "$1" "${2:-}"
}
# The upload runs the packaged CLI in a container of its own. The last argument is its statement.
compose() {
    printf '%s %s %s\n' "${cli_host}" "$(sed -E 's/.*--domain ([^ ]+).*/\1/' <<<"$*")" "${!#}" >>"${statements_file}"
    cat "${tmp_dir}/upload.txt"
}
# The controller's wait, asking once: every check here prepares its answer first.
wait_for() {
    shift 2
    "$@"
}

# Runs one step as the controller does, where any failure ends it. Sets outcome to "completed", or to
# the category of the failure that ended the step. It has to be a command of its own, because bash
# ignores set -e inside a condition.
outcome=""
run_step() {
    set +e
    (
        set -e
        trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/outcome.txt"' EXIT
        "$@"
        failure_category=completed
    ) >"${tmp_dir}/step.txt" 2>&1
    set -e
    outcome="$(<"${tmp_dir}/outcome.txt")"
}

# --- The record generator ------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --argjson branches "$1" --argjson first "$2" --argjson last "$3" \
        -f "${chaos_dir}/fixtures/generate-reset-guest-copy.jq"
}
# Every record of a run, in the order it is sent.
{
    generate "${reset_guest_branches}" 1 "${reset_guest_reset_after}"
    generate "${reset_guest_branches}" "$((reset_guest_reset_after + 1))" "${reset_guest_lost_after}"
    generate '["probe"]' 1 1
    generate "${reset_guest_branches}" "$((reset_guest_lost_after + 1))" "${reset_guest_last}"
} >"${tmp_dir}/accepted.ndjson"
jq -se --argjson last "${reset_guest_last}" '
    map(select(.branch_name != "probe")) as $judged
    | length == 2 * $last + 1 and (map(.event_id) | unique | length) == length
      and ($judged | map(.branch_name)) == [range($last) | "alpha", "beta"]
      and ($judged | map(.sequence)) == [range(1; 2 * $last + 1)]
      and ([$judged[] | select(.branch_name == "beta") | .branch_index]) == [range(1; $last + 1)]
      and all(.[]; keys == ["branch_index", "branch_name", "content", "dedup_key", "event_id", "sequence"])' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the records do not take turns, or number a branch from 1 without a gap'
((reset_guest_reset_after > 2 * (reset_guest_lost_after - reset_guest_reset_after + 1))) \
    || fail 'the lifetime before the reset does not save far more often than the one after it'

# --- The nodes and the graph ---------------------------------------------------------------------

# A cluster status of one leader with the units of one domain. LOST names what raft.lost_nodes says.
status_of() {
    local lost="$1"
    shift
    printf '[raft]\nraft.id: node-2\nraft.current_leader: node-2\nraft.lost_nodes: %s\n\n[schedule]\n' "${lost}"
    printf -- '- domain=chaos_baseline kind=relay name=chaos_records owner=node-3 replicas=-\n'
    local domain owner replicas recovery
    while (($# >= 4)); do
        domain="$1" owner="$2" replicas="$3" recovery="$4"
        shift 4
        printf -- '- domain=%s kind=schema name=guest_record owner=- replicas=-\n' "${domain}"
        printf -- '- domain=%s kind=ingestor name=guest_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=relay name=guest_records owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=relay name=chaos_counted owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=wasm_processor name=guest_counter owner=%s replicas=%s%s\n' "${domain}" "${owner}" "${replicas}" "${recovery}"
        printf -- '- domain=%s kind=emitter name=counts_out owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
    done
}

status_of '(none)' >"${reply_file}"
reset_guest_choose_nodes "${tmp_dir}/nodes" || fail 'a leader with two followers did not give every node its part'
jq -e '. == {owner: "node-1", leader: "node-2", survivors: ["node-2", "node-3"]}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail 'the parts of the nodes were not recorded'
[[ "${reset_guest_owner} ${reset_guest_leader} ${reset_guest_follower} ${cli_host}" == 'node-1 node-2 node-3 nervix-2' ]] \
    || fail 'the leader is not the survivor that answers every statement'
sed 's/^raft.current_leader: .*/raft.current_leader: (none)/' "${reply_file}" >"${tmp_dir}/no-leader.txt"
mv "${tmp_dir}/no-leader.txt" "${reply_file}"
if reset_guest_choose_nodes "${tmp_dir}/nodes"; then fail 'a cluster without a leader gave the nodes parts'; fi
reset_guest_owner=node-1 reset_guest_leader=node-2 reset_guest_follower=node-3 cli_host=nervix-2

# Both domains read the same input. Each reads it as its own group, delivers to its own topic, holds
# the guest it uploaded itself, and prefers the owner before its graph exists.
printf 'ok\n' >"${reply_file}"
printf 'a progress line\nuploaded resource version 1\n' >"${tmp_dir}/upload.txt"
: >"${statements_file}"
for domain in "${reset_guest_domains[@]}"; do
    reset_guest_install "${tmp_dir}" "${domain}"
done
[[ "${reset_guest_domains[*]}" == 'chaos_reset chaos_reset_control' ]] || fail 'the run does not install the judged domain and its control'
cmp -s "${artifact_dir}/fixtures/reset-guest-copy-chaos_reset.plexus" "${chaos_dir}/fixtures/reset-guest-copy.plexus" \
    || fail 'the judged domain does not install the fixture as it is'
diff "${artifact_dir}/fixtures/reset-guest-copy-chaos_reset.plexus" \
    "${artifact_dir}/fixtures/reset-guest-copy-chaos_reset_control.plexus" >"${tmp_dir}/graphs.diff" || true
[[ "$(grep -c '^>' "${tmp_dir}/graphs.diff")" -eq 2 ]] \
    || fail "the control differs from the judged domain in more than its group and its output: $(cat "${tmp_dir}/graphs.diff")"
grep -Fq "OFFSET BY CONSUMER GROUP 'chaos_reset_control_records'" "${tmp_dir}/graphs.diff" \
    || fail 'the control shares the consumer group of the judged domain'
grep -Fq "TOPIC 'chaos_reset_control_output'" "${tmp_dir}/graphs.diff" \
    || fail 'the control delivers to the topic of the judged domain'
for domain in "${reset_guest_domains[@]}"; do
    grep -F "nervix-2 ${domain} " "${statements_file}" | cut -d' ' -f3,4 >"${tmp_dir}/order.txt"
    [[ "$(paste -sd'|' "${tmp_dir}/order.txt")" \
        == 'CREATE RESOURCE|UPLOAD RESOURCE|CREATE PLACEMENT|BEGIN; CREATE|START; ' ]] \
        || fail "${domain} does not hold its guest and its placement before its graph: $(cat "${tmp_dir}/order.txt")"
done
[[ "$(grep -c "CREATE PLACEMENT guest_on_owner DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';" "${statements_file}")" -eq 2 ]] \
    || fail 'a domain does not prefer the owner'
printf 'upload refused\n' >"${tmp_dir}/upload.txt"
: >"${statements_file}"
run_step reset_guest_install "${tmp_dir}" chaos_reset
[[ "${outcome}" == setup ]] || fail "a guest that was not uploaded ended the installation as ${outcome}: $(cat "${tmp_dir}/step.txt")"
if grep -Fq 'BEGIN;' "${statements_file}"; then fail 'a graph was installed without its guest'; fi

# The preconditions of the loss: the owner runs every unit and the partition of both parametrizers,
# both survivors replicate the guest, and no node is recorded lost.
node_metrics() {
    [[ "$1" == nervix-1 ]] || fail "the partitions were read from $1, not from the owner"
    cp "${tmp_dir}/metrics.txt" "$2"
}
branches_of() {
    printf 'nervix_branches{domain="%s",parametrizer="by_guest_key",physical_node_id="node-1"} %s\n' "$@"
}
branches_of chaos_reset 2 chaos_reset_control 2 >"${tmp_dir}/metrics.txt"
in_place=(chaos_reset node-1 'node-2,node-3' '' chaos_reset_control node-1 'node-3,node-2' '')
status_of '(none)' "${in_place[@]}" >"${reply_file}"
reset_guest_in_place "${tmp_dir}/placement" || fail 'an owner with both replicas is not in place'
if reset_guest_moved "${tmp_dir}/placement"; then fail 'units still on the owner count as recovered'; fi
status_of 'node-3 since 2026-12-22T00:00:00Z' "${in_place[@]}" >"${reply_file}"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'a node recorded lost passes as in place'; fi
status_of '(none)' chaos_reset node-1 node-2 '' chaos_reset_control node-1 node-2,node-3 '' >"${reply_file}"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'a missing replica passes as in place'; fi
status_of '(none)' chaos_reset node-1 node-2,node-3 '' >"${reply_file}"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'a domain without units passes as in place'; fi
status_of '(none)' chaos_reset node-1 node-2,node-3 '' chaos_reset_control node-3 node-1,node-2 '' >"${reply_file}"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'units on another node pass as in place'; fi
if reset_guest_moved "${tmp_dir}/placement"; then fail 'one domain still on the owner counts as recovered'; fi
status_of '(none)' "${in_place[@]}" >"${reply_file}"
branches_of chaos_reset 2 >"${tmp_dir}/metrics.txt"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'a partition another node owns passes as in place'; fi
branches_of chaos_reset 2 chaos_reset_control 1 >"${tmp_dir}/metrics.txt"
if reset_guest_in_place "${tmp_dir}/placement"; then fail 'a partition that misses a branch passes as in place'; fi
status_of 'node-1 since 2026-12-22T00:00:00Z' \
    chaos_reset node-2 node-3 ' transition_from=node-1 state_recovery=reset resets=wasm_processor:missing_checkpoint' \
    chaos_reset_control node-3 node-2 ' transition_from=node-1 state_recovery=complete' >"${reply_file}"
mkdir -p "${tmp_dir}/recovered"
reset_guest_moved "${tmp_dir}/recovered/placement-after" || fail 'units on the survivors do not count as recovered'

# The runs of the nodes: none may change, and exactly the planned loss may be recorded.
nodes_of() {
    jq -nc --argjson runs "$1" --argjson lost "$2" '{nodes: [["node-1", "node-2", "node-3"], $runs]
        | transpose | map({name: .[0], live: true, lost: (.[0] as $name | if any($lost[]; . == $name) then {term: 1} else null end),
                           record: {revision: .[1]}})}'
}
{ printf 'a client notice\n'; nodes_of '[10, 11, 12]' '[]'; } >"${reply_file}"
reset_guest_runs "${tmp_dir}/runs-start" || fail 'the runs of three nodes could not be read'
jq -e '. == {runs: {"node-1": 10, "node-2": 11, "node-3": 12}, lost: []}' "${tmp_dir}/runs-start.json" >/dev/null \
    || fail 'the runs of the nodes were not read from their records'
kept() {
    reset_guest_runs_kept "${tmp_dir}/runs-start" "${tmp_dir}/runs-after" "$1"
}
kept '' || fail 'unchanged runs were refused'
if kept node-1; then fail 'a loss that never was recorded passed'; fi
nodes_of '[10, 11, 12]' '["node-1"]' >"${reply_file}"
kept node-1 || fail 'the planned loss was refused'
if kept ''; then fail 'a loss before the fault was not noticed'; fi
nodes_of '[10, 11, 12]' '["node-1", "node-3"]' >"${reply_file}"
if kept node-1; then fail 'a survivor recorded lost was not noticed'; fi
nodes_of '[10, 40, 12]' '["node-1"]' >"${reply_file}"
if kept node-1; then fail 'a restarted survivor was not noticed'; fi
printf '{"nodes": []}\n' >"${reply_file}"
if reset_guest_runs "${tmp_dir}/runs-after"; then fail 'an answer without the nodes passed as their runs'; fi

# --- The guest's state ---------------------------------------------------------------------------

# What SHOW ... STATE answers: a guest whose branches are GENERATION:REVISION, each save confirmed by
# both replicas, in a unit whose latest reset is RESET, as the packaged CLI prints it after a notice.
state_of() {
    local reset="$1"
    shift
    printf 'a client notice\n'
    jq -nc --argjson reset "${reset}" --args '
        {outcome: "page", continuation: null, counts: {branches: ($ARGS.positional | length)},
         entity: {domain: "chaos_reset", kind: "WasmProcessor", name: "guest_counter"},
         units: [{owner: "node-1", replicas: ["node-3", "node-2"], wasm: {
             default_generation: ($reset.generation // 1), reset: $reset,
             checkpoints: {total: ($ARGS.positional | length), failed: 0},
             branches: [$ARGS.positional | to_entries[] | (.value / ":") as $save
                        | {branch: "fingerprint-\(.key)", recovery: null,
                           checkpoint: {generation: ($save[0] | tonumber),
                                        committed_revision: ($save[1] | tonumber), latest_revision: ($save[1] | tonumber),
                                        stage: "replica_confirmed", required_replicas: 2,
                                        confirmed_replicas: 2}}]}}]}' "$@" \
        | jq -c -f "${chaos_dir}/tests/wasm-state-record-fixture.jq"
}
ready_reset='{"request": "r", "scope": {"kind": "all_branches"}, "phase": "ready", "reason": "transaction", "generation": 2, "readiness": "ready"}'

: >"${statements_file}"
state_of null 1:30 1:30 >"${reply_file}"
reset_guest_saved "${tmp_dir}" before-the-reset || fail 'saves both replicas confirmed were refused'
jq -e '. == {owner: "node-1", replicas: ["node-3", "node-2"], default_generation: 1, reset: null, branches: [
        {branch: "fingerprint-0", generation: 1, committed_revision: 30, latest_revision: 30,
         stage: "replica_confirmed", required_replicas: 2, confirmed_replicas: 2},
        {branch: "fingerprint-1", generation: 1, committed_revision: 30, latest_revision: 30,
         stage: "replica_confirmed", required_replicas: 2, confirmed_replicas: 2}]}' \
    "${tmp_dir}/chaos_reset-state-before-the-reset.json" >/dev/null \
    || fail "the state was not read as reported: $(cat "${tmp_dir}/chaos_reset-state-before-the-reset.json")"
[[ "$(<"${statements_file}")" == "$(printf '%s\n' \
    'nervix-2 chaos_reset DESCRIBE WASM PROCESSOR guest_counter; ' \
    'nervix-2 chaos_reset SHOW WASM PROCESSOR guest_counter STATE FORMAT JSONL; ' \
    'nervix-2 chaos_reset_control DESCRIBE WASM PROCESSOR guest_counter; ' \
    'nervix-2 chaos_reset_control SHOW WASM PROCESSOR guest_counter STATE FORMAT JSONL; ')" ]] \
    || fail "the guest was not read in both domains: $(cat "${statements_file}")"
state_of null 1:30 >"${reply_file}"
if reset_guest_saved "${tmp_dir}" attempt; then fail 'a missing branch passes as saved'; fi
for change in 's/"stage":"replica_confirmed"/"stage":"locally_durable"/' 's/"confirmed_replicas":2/"confirmed_replicas":1/' \
    's/"required_replicas":2/"required_replicas":1/' 's/"committed_revision":30/"committed_revision":29/'; do
    state_of null 1:30 1:30 | sed "/fingerprint-1/ ${change}" >"${reply_file}"
    if state_of null 1:30 1:30 | cmp -s - "${reply_file}"; then fail "${change} changes nothing in the state"; fi
    if reset_guest_saved "${tmp_dir}" attempt; then fail "a save with ${change} in one branch passes as saved"; fi
done
state_of null 1:30 1:30 | sed 's/"node-3"/"node-1"/' >"${reply_file}"
if reset_guest_saved "${tmp_dir}" attempt; then fail 'saves replicated to other nodes than the survivors pass as saved'; fi
printf '{"outcome": "rejected", "rejection": "not_ready"}\n' >"${reply_file}"
if reset_guest_read_state "${tmp_dir}" chaos_reset attempt; then fail 'a refused read passes as a state'; fi
state_of null >"${reply_file}"
reset_guest_read_state "${tmp_dir}" chaos_reset attempt || fail 'a guest without any save has no readable state'

state_of "${ready_reset}" 2:1 2:1 >"${reply_file}"
reset_guest_ready "${tmp_dir}" || fail 'a ready reset of both branches was refused'
for change in '.phase = "publishing"' '.readiness = "resetting"' '.scope = {kind: "branch", branch: "fingerprint-0"}' '.generation = 3'; do
    state_of "$(jq -c "${change}" <<<"${ready_reset}")" 2:1 2:1 >"${reply_file}"
    if reset_guest_ready "${tmp_dir}"; then fail "a reset with ${change} counts as ready"; fi
done
state_of "${ready_reset}" 2:1 1:30 >"${reply_file}"
if reset_guest_ready "${tmp_dir}"; then fail 'a reset that left one branch in its old lifetime counts as ready'; fi
state_of "${ready_reset}" 2:1 2:1 | sed '/fingerprint-1/ s/"confirmed_replicas":2/"confirmed_replicas":1/' >"${reply_file}"
if reset_guest_ready "${tmp_dir}"; then fail 'a reset whose first save one replica did not confirm counts as ready'; fi

# The loss shows something only while the new lifetime is shorter than the old one, and only when the
# control kept its lifetime.
lifetimes() {
    local label
    for label in before-the-reset before-the-loss; do
        state_of null 1:30 1:30 >"${reply_file}"
        reset_guest_read_state "${tmp_dir}" chaos_reset "${label}"
        reset_guest_read_state "${tmp_dir}" chaos_reset_control "${label}"
    done
    state_of "$1" "$2" "$3" >"${reply_file}"
    reset_guest_read_state "${tmp_dir}" chaos_reset before-the-loss
    state_of "$4" "$5" "$5" >"${reply_file}"
    reset_guest_read_state "${tmp_dir}" chaos_reset_control before-the-loss
    reset_guest_lifetimes_differ "${tmp_dir}"
}
lifetimes "${ready_reset}" 2:6 2:6 null 1:35 || fail 'a shorter new lifetime beside an untouched control was refused'
if lifetimes "${ready_reset}" 2:6 2:30 null 1:35; then fail 'a new lifetime as long as the old one passed'; fi
if lifetimes null 1:6 1:6 null 1:35; then fail 'a domain without a new lifetime passed'; fi
if lifetimes "${ready_reset}" 2:6 2:6 "${ready_reset}" 2:6; then fail 'a control that was reset too passed'; fi
if lifetimes "${ready_reset}" 2:6 2:6 null 2:35; then fail 'a control in another lifetime passed'; fi

# --- The verdict ---------------------------------------------------------------------------------

# The output of a domain that counts from 1 again after each of the record numbers in STARTS.
counted() {
    jq -c --argjson starts "$1" '
        .branch_index as $index
        | . + {branch_count: ($index - ([0, $starts[]] | map(select(. < $index)) | max))}' "${tmp_dir}/accepted.ndjson"
}
verdict() {
    local delivered="$1"
    local reset_after="$2"
    local lost_after="${3:-${reset_guest_lost_after}}"
    local status=0
    jq -c 'del(.branch_count)' "${delivered}" >"${tmp_dir}/records.ndjson"
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/records.ndjson" --result "${tmp_dir}/delivery.json" \
        --source "records=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the delivery ledger ${delivered} cannot be judged: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --arg domain chaos_reset --arg verdict_file verdict.json --argjson branches "${reset_guest_branches}" \
        --argjson reset_after "${reset_after}" --argjson lost_after "${lost_after}" --argjson recovery null \
        --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile delivered "${delivered}" \
        --slurpfile delivery "${tmp_dir}/delivery.json" -f "${chaos_dir}/verify-reset-guest-copy.jq"
}
expect_symptoms() {
    local case_name="$1"
    local symptoms="$2"
    shift 2
    verdict "$@" >"${tmp_dir}/verdict.json"
    jq -e --argjson symptoms "${symptoms}" '
        .scenario == "reset-guest-copy" and .symptoms == $symptoms
        and .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)' \
        "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{verdict, symptoms}' "${tmp_dir}/verdict.json")"
}

counted '[30]' >"${tmp_dir}/kept.ndjson"
counted '[30, 35]' >"${tmp_dir}/lost.ndjson"
counted '[]' >"${tmp_dir}/control-kept.ndjson"
counted '[35]' >"${tmp_dir}/control-lost.ndjson"
expect_symptoms 'a guest that kept its count after the loss did not pass' '[]' "${tmp_dir}/kept.ndjson" 30
jq -e '.branches | map(.branch) == ["alpha", "beta"]
        and all(.[]; .shown_counts == .expected_counts and .shown_counts == [range(1; 31), range(1; 8)])' \
    "${tmp_dir}/verdict.json" >/dev/null || fail 'the verdict does not list the counts of every branch'
jq -e '.other_counts == [{branch: "probe", shown_count: 1}]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the verdict does not list the count it does not judge'
expect_symptoms 'a control that kept its count did not pass' '[]' "${tmp_dir}/control-kept.ndjson" null

# The defect: the guest starts again from nothing, in both branches.
both_lost='[{"name": "guest-state-lost", "branch": "alpha", "saved_count": 5, "expected_count": 6, "shown_count": 1},
    {"name": "guest-state-lost", "branch": "beta", "saved_count": 5, "expected_count": 6, "shown_count": 1}]'
expect_symptoms 'a guest that starts again is not named as lost state' "${both_lost}" "${tmp_dir}/lost.ndjson" 30
expect_symptoms 'a control that starts again passed' \
    "$(jq -c 'map(.saved_count = 35 | .expected_count = 36)' <<<"${both_lost}")" "${tmp_dir}/control-lost.ndjson" null

# One branch is enough, and so is state that is only older than the saved one.
jq -c 'if .branch_name == "beta" and .branch_index > 35 then .branch_count -= 2 else . end' \
    "${tmp_dir}/kept.ndjson" >"${tmp_dir}/older.ndjson"
expect_symptoms 'older state of one branch is not named' \
    '[{"name": "guest-state-lost", "branch": "beta", "saved_count": 5, "expected_count": 6, "shown_count": 4}]' \
    "${tmp_dir}/older.ndjson" 30

# Every other wrong count is a change: one before the loss, a record counted twice after it, and a
# count that does not go on from the lost state.
change_count() {
    jq -c --argjson index "$2" --argjson by "$3" \
        'if .branch_name == "alpha" and .branch_index >= $index then .branch_count += $by else . end' "$1"
}
change_count "${tmp_dir}/kept.ndjson" 35 1 >"${tmp_dir}/before-loss.ndjson"
expect_symptoms 'a wrong count before the loss passed' \
    '[{"name": "guest-count-changed", "branch": "alpha", "records": [
        {"record": 35, "expected": 5, "shown": 6}, {"record": 36, "expected": 6, "shown": 7}, {"record": 37, "expected": 7, "shown": 8}]}]' \
    "${tmp_dir}/before-loss.ndjson" 30
expect_symptoms 'a wrong count while the owner still runs passed' \
    '[{"name": "guest-count-changed", "branch": "alpha", "records": [
        {"record": 35, "expected": 5, "shown": 6}, {"record": 36, "expected": 6, "shown": 7}, {"record": 37, "expected": 7, "shown": 8}]}]' \
    "${tmp_dir}/before-loss.ndjson" 30 null
change_count "${tmp_dir}/kept.ndjson" 36 1 >"${tmp_dir}/twice.ndjson"
expect_symptoms 'a record counted twice after the loss passed' \
    '[{"name": "guest-count-changed", "branch": "alpha", "records": [
        {"record": 36, "expected": 6, "shown": 7}, {"record": 37, "expected": 7, "shown": 8}]}]' \
    "${tmp_dir}/twice.ndjson" 30
change_count "${tmp_dir}/lost.ndjson" 37 1 >"${tmp_dir}/lost-and-changed.ndjson"
expect_symptoms 'a change after lost state is hidden by it' \
    "$(jq -c '[.[0], {"name": "guest-count-changed", "branch": "alpha", "records": [{"record": 37, "expected": 7, "shown": 3}]}, .[1]]' <<<"${both_lost}")" \
    "${tmp_dir}/lost-and-changed.ndjson" 30

# The third branch may be counted twice, but its record is delivered once, like every other one.
jq -c 'if .branch_name == "probe" then .branch_count = 2 else . end' "${tmp_dir}/kept.ndjson" >"${tmp_dir}/probe-twice.ndjson"
expect_symptoms 'the count of the third branch is judged' '[]' "${tmp_dir}/probe-twice.ndjson" 30
jq -c '., (select(.branch_name == "probe"))' "${tmp_dir}/kept.ndjson" >"${tmp_dir}/probe-delivered-twice.ndjson"
expect_symptoms 'the record of the third branch may be delivered twice' \
    '[{"name": "duplicate-records", "sources": [{"source": "records", "count": 1}]}]' "${tmp_dir}/probe-delivered-twice.ndjson" 30
jq -c 'select(.event_id != "run-guest-alpha-37")' "${tmp_dir}/kept.ndjson" >"${tmp_dir}/dropped.ndjson"
expect_symptoms 'a missing record is not named' \
    '[{"name": "missing-records", "sources": [{"source": "records", "count": 1}]}]' "${tmp_dir}/dropped.ndjson" 30
jq -c 'if .event_id == "run-guest-beta-36" then .content = "other" else . end' "${tmp_dir}/kept.ndjson" >"${tmp_dir}/changed.ndjson"
expect_symptoms 'a record the guest changed is not named' \
    '[{"name": "changed-records", "sources": [{"source": "records", "count": 1}]}]' "${tmp_dir}/changed.ndjson" 30

# --- The judgement -------------------------------------------------------------------------------

# The controller's readers over the prepared evidence: what each topic holds.
phase() { current_phase="$1"; }
burst_load_accepted() { cp "${tmp_dir}/accepted.ndjson" "$3"; }
topic_end_offset() { wc -l <"${tmp_dir}/topic-$1"; }
kcat() {
    local topic=""
    while (($# > 0)); do
        if [[ "$1" == -t ]]; then topic="$2"; fi
        shift
    done
    cat "${tmp_dir}/topic-${topic}"
}
# Judges a run whose judged domain delivered the ledger $1 and whose control delivered $2.
judge() {
    local case_dir="${artifact_dir}/reset-guest-copy"
    rm -rf "${case_dir}" "${artifact_dir}/results/symptoms.json"
    mkdir -p "${case_dir}/owner-loss"
    cp "${tmp_dir}/recovered/placement-after.json" "${case_dir}/owner-loss/placement-after.json"
    : >"${recovery_findings_ledger}"
    cp "$1" "${tmp_dir}/topic-chaos_reset_output"
    cp "$2" "${tmp_dir}/topic-chaos_reset_control_output"
    run_step reset_guest_verify "${case_dir}"
}

judge "${tmp_dir}/kept.ndjson" "${tmp_dir}/control-kept.ndjson"
[[ "${outcome}" == completed ]] || fail "a clean run was not judged: $(cat "${tmp_dir}/step.txt")"
jq -e '.verdict == "pass" and .domain == "chaos_reset" and .verdict_file == "reset-guest-copy/verdict.json"' \
    "${artifact_dir}/results/symptoms.json" >/dev/null || fail 'a clean run did not pass'
jq -e '.verdict == "pass" and .domain == "chaos_reset_control" and .verdict_file == "reset-guest-copy/control.json"
        and .recovery == {state_recovery: "complete", resets: []}' \
    "${artifact_dir}/reset-guest-copy/control.json" >/dev/null || fail 'the control has no verdict of its own'
[[ ! -s "${recovery_findings_ledger}" ]] || fail 'a clean run has a finding'

judge "${tmp_dir}/lost.ndjson" "${tmp_dir}/control-kept.ndjson"
[[ "${outcome}" == completed ]] || fail "a run whose control passed was not judged: $(cat "${tmp_dir}/step.txt")"
jq -e --argjson symptoms "${both_lost}" '.symptoms == $symptoms
        and .recovery == {state_recovery: "reset", resets: [{component: "wasm_processor", cause: "missing_checkpoint"}]}' \
    "${artifact_dir}/results/symptoms.json" >/dev/null || fail 'the lost state was not recorded with its recovery'
[[ "$(jq -sr 'map(.message) | join("|")' "${recovery_findings_ledger}")" \
    == 'guest-state-lost in branch alpha: the guest had counted 5 records and counted the next one 1; see reset-guest-copy/verdict.json|guest-state-lost in branch beta: the guest had counted 5 records and counted the next one 1; see reset-guest-copy/verdict.json' ]] \
    || fail "the findings do not name each symptom: $(cat "${recovery_findings_ledger}")"

# A control that lost its count or repeated a record fails the run as a setup failure without any
# symptom, whatever the judged domain shows.
jq -c '., (select(.branch_name == "probe"))' "${tmp_dir}/control-kept.ndjson" >"${tmp_dir}/control-repeated.ndjson"
for control in control-lost control-repeated; do
    for judged in lost kept; do
        judge "${tmp_dir}/${judged}.ndjson" "${tmp_dir}/${control}.ndjson"
        [[ "${outcome}" == setup ]] \
            || fail "a control with ${control} did not fail the setup: $(cat "${tmp_dir}/step.txt")"
        [[ ! -e "${artifact_dir}/results/symptoms.json" && ! -s "${recovery_findings_ledger}" ]] \
            || fail 'a run that judges nothing recorded a symptom'
    done
done

printf 'reset-guest-copy self-test passed\n'
