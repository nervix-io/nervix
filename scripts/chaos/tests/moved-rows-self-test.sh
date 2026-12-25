#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-rows scenario: its option checks, its order generator and what the output must
# hold, where it puts the graph, the partitions it reads from a parametrizer's description, the change,
# the record of the drain, when a run exercised what it is for, when the change counts as ended, and its
# strict verdict over synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-rows self-test failed: %s\n' "$*" >&2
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

grep -Eq '^moved-rows ' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'the scenario list omits moved-rows'
expect_setup_rejection 'moved-rows moves rows between nodes' 'moved-rows requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-rows --image fixture --nodes 1
expect_setup_rejection 'moved-rows takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-rows --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-rows names no symptom lost-rows' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-rows --image fixture \
    --expect-failure forgotten-rows,lost-rows

# --- The functions under test --------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
case_dir="${tmp_dir}/case"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures" "${case_dir}"
# shellcheck source=../moved-rows-scenario.sh
source "${chaos_dir}/moved-rows-scenario.sh"
phase() {
    :
}
epoch_ms() {
    printf '1000\n'
}

# --- The orders ----------------------------------------------------------------------------------

moved_rows_customers=24
burst_load_produce() {
    printf '%s %s %s\n' "$1" "$2" "$(wc -l <"$3")" >>"${tmp_dir}/produced.txt"
}
moved_rows_produce 0
moved_rows_produce 1
[[ "$(<"${tmp_dir}/produced.txt")" == 'moved-rows chaos_rows_input 24
moved-rows chaos_rows_input 24' ]] || fail "the run sent other orders: $(<"${tmp_dir}/produced.txt")"
cat "${artifact_dir}"/fixtures/moved-rows-[01].ndjson >"${case_dir}/accepted.ndjson"
jq -e -s 'length == 48 and (map(.event_id) | unique | length) == 48 and (map(.branch_name) | unique | length) == 24
    and (group_by(.branch_name) | all(.[]; map(.sequence) == [0, 1]))' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'a customer does not place a first and a second order'
jq -sc -f "${chaos_dir}/moved-rows-expected.jq" "${case_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s 'length == 24 and all(.sequence == 1 and .content == (.event_id | sub("-1$"; "-0")))' \
    "${tmp_dir}/expected.ndjson" >/dev/null || fail 'an order must leave with the name of its customer first one'

# --- The cluster's answers ------------------------------------------------------------------------

# Answers for the cluster: descriptions of the parametrizer from description.txt, with the status in
# description.status, its status from status.txt, and drains from drain.txt with the status in
# drain.status. Every other statement goes to statements.txt.
run_cli() {
    [[ "$1" == chaos_rows ]] || return 1
    if [[ "$2" != 'DESCRIBE PARAMETRIZER by_rows_customer;' ]]; then
        printf '%s\n' "$2" >>"${tmp_dir}/statements.txt"
        return 0
    fi
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
cli_command() {
    if [[ "$1" == 'SHOW CLUSTER STATUS;' ]]; then
        cat "${tmp_dir}/status.txt"
        return 0
    fi
    printf '%s\n' "$1" >>"${tmp_dir}/statements.txt"
    [[ "$1" == 'DRAIN NODE'* ]] || return 0
    cat "${tmp_dir}/drain.txt"
    return "$(<"${tmp_dir}/drain.status")"
}
status_value() {
    sed -n "s/^$2: //p" "$1"
}
sleep() {
    :
}
printf '0\n' >"${tmp_dir}/drain.status"
printf '%s\n' "drained node 'node-1' (moved 0 of 0 scheduled graph node(s))" >"${tmp_dir}/drain.txt"

# --- Where the graph runs -------------------------------------------------------------------------

node_names=(node-1 node-2 node-3)
printf '%s\n' 'raft.current_leader: node-2' >"${tmp_dir}/status.txt"
moved_rows_install "${case_dir}"
jq -e '. == {taker: "node-2", holder: "node-1", worker: "node-3"}' "${case_dir}/nodes.json" >/dev/null \
    || fail "the nodes have other parts: $(<"${case_dir}/nodes.json")"
[[ "$(head -n 4 "${tmp_dir}/statements.txt")" == 'DRAIN NODE node-2;
DRAIN NODE node-1;
UNCORDON NODE node-1;
CREATE UNPACED DOMAIN chaos_rows;' ]] || fail "the graph was not kept off the taker: $(<"${tmp_dir}/statements.txt")"
grep -Fqx "CREATE PLACEMENT rows_stay DOMAIN WIDE PREFER NODES WHERE node.name = 'node-3' RANK 2;" \
    "${tmp_dir}/statements.txt" || fail 'the graph is not kept on the worker'
grep -Fqx "CREATE PLACEMENT rows_move FOR rows_first_orders PREFER NODES WHERE node.name != 'node-3' RANK 1;" \
    "${tmp_dir}/statements.txt" || fail 'the relay whose rows move is not kept off the worker'
[[ "$(tail -n 1 "${tmp_dir}/statements.txt")" == 'START;' ]] || fail 'the domain was not started'
! grep -q '@' "${artifact_dir}/fixtures/moved-rows.plexus" || fail 'the graph still has a placeholder'
rm "${tmp_dir}/statements.txt"

# --- The partitions of a description --------------------------------------------------------------

moved_rows_taker=node-2
moved_rows_holder=node-3
# Describes a relay whose partitions belong to OWNERS, in the order of their numbers, still HOLD rows of
# other partitions and are taking CLAIMING rows over. The partitions of the parametrizer itself still
# hold KEYS_HELD keys of other partitions and have taken KEYS_CLAIMED over, or hold none and have taken
# their own over.
described() {
    local -a owners holding claiming keys_held keys_claimed
    read -r -a owners <<<"$1"
    read -r -a holding <<<"$2"
    read -r -a claiming <<<"$3"
    read -r -a keys_held <<<"${4:-0 0 0 0 0 0 0 0}"
    read -r -a keys_claimed <<<"${5:-0 0 0 0 3 3 3 3}"
    printf '0\n' >"${tmp_dir}/description.status"
    {
        printf '%s\n' 'parametrizer: by_rows_customer' 'partitions: 8' 'partition epoch: 2' 'previous partitions: 4'
        local partition
        for partition in "${!keys_held[@]}"; do
            printf 'parametrizer by_rows_customer partition %s: owner=node-1 held=%s claiming=0 waiting=0 claimed=%s\n' \
                "${partition}" "${keys_held[partition]}" "${keys_claimed[partition]}"
        done
        for partition in "${!owners[@]}"; do
            printf 'relay rows_first_orders partition %s: owner=%s held=%s claiming=%s waiting=0 claimed=5\n' \
                "${partition}" "${owners[partition]}" "${holding[partition]}" "${claiming[partition]}"
        done
        printf '%s\n' 'keys pending: 9' 'keys claimed: 5'
    } >"${tmp_dir}/description.txt"
}
taking_over='node-3 node-3 node-3 node-3 node-2 node-2 node-2 node-2'
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1'
moved_rows_describe "${case_dir}/partitions" || fail 'a description could not be read'
jq -e '(.relay | length) == 8 and .relay[4] == {partition: 4, owner: "node-2", held: 0, claiming: 1, waiting: 0,
        claimed: 5} and (.parametrizer | length) == 8 and .parametrizer[4] == {partition: 4, owner: "node-1", held: 0,
        claiming: 0, waiting: 0, claimed: 3}' "${case_dir}/partitions.json" >/dev/null \
    || fail "the partitions were read as $(<"${case_dir}/partitions.json")"
printf '1\n' >"${tmp_dir}/description.status"
! moved_rows_describe "${case_dir}/partitions" || fail 'a refused description counted'

# --- The change ----------------------------------------------------------------------------------

# Each wait for the partitions looks once here.
wait_for() {
    shift 2
    "$@"
}
moved_rows_fail() {
    return 1
}
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1'
moved_rows_next_count=8
moved_rows_change "${case_dir}"
[[ "$(<"${tmp_dir}/statements.txt")" == 'CORDON NODE node-3;
UNCORDON NODE node-2;
ALTER PARAMETRIZER by_rows_customer SET PARTITIONS 8;
UNCORDON NODE node-3;' ]] || fail "the change ran other statements: $(<"${tmp_dir}/statements.txt")"
rm "${tmp_dir}/statements.txt"
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 0 1'
! moved_rows_taking_over "${case_dir}/at-drain" || fail 'a partition that has yet to ask for a row counted'
described 'node-3 node-3 node-3 node-3 node-2 node-2 node-3 node-2' '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1'
! moved_rows_taking_over "${case_dir}/at-drain" || fail 'a partition that does not lie on the taker counted'
described 'node-3 node-3 node-3 node-3 node-2 node-2' '7 7 7 7 0 0' '0 0 0 0 1 1'
! moved_rows_taking_over "${case_dir}/at-drain" || fail 'a relay without all of its new partitions counted'
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1' '0 2 0 0 0 0 0 0'
! moved_rows_keys_moved "${case_dir}/at-drain" || fail 'a parametrizer partition that still holds keys of others counted'
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1' '0 0 0 0 0 0 0 0' '0 0 0 0 3 3 0 3'
! moved_rows_keys_moved "${case_dir}/at-drain" || fail 'a parametrizer partition that has yet to take a key over counted'
described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1' '0 0 0 0'
! moved_rows_keys_moved "${case_dir}/at-drain" || fail 'a parametrizer without all of its new partitions counted'

# --- The drain -----------------------------------------------------------------------------------

described "${taking_over}" '7 7 7 7 0 0 0 0' '0 0 0 0 1 1 1 1'
{
    printf '%s\n' "drained node 'node-2' (moved 4 of 4 scheduled graph node(s))" 'quiesce level: ENTITY_PAUSE'
    for partition in 4 5 6 7; do
        printf -- '- kind=relay name=rows_first_orders unit=partition:%s from=node-2 to=node-3 replicas=none promoted_replica=no\n' \
            "${partition}"
    done
} >"${tmp_dir}/drain.txt"
moved_rows_drain "${case_dir}"
[[ "$(<"${tmp_dir}/statements.txt")" == 'DRAIN NODE node-2;' ]] \
    || fail "the drain ran other statements: $(<"${tmp_dir}/statements.txt")"
jq -e 'del(.elapsed_ms) == {answer: "succeeded", from: "node-2", to: "node-3", moved: [4, 5, 6, 7], stayed: []}' \
    "${case_dir}/drain.json" >/dev/null || fail "the drain was recorded as $(<"${case_dir}/drain.json")"
[[ -z "${moved_rows_drain_pid}" ]] || fail 'an answered drain is still left to the exit trap'
jq -e -s 'length >= 1 and all(.partitions | length == 8)' "${case_dir}/looks.ndjson" >/dev/null \
    || fail 'the run did not look at the partitions'
moved_rows_exercised "${case_dir}" || fail 'a drain that moved the partitions while they took rows over did not count'

# The client prints the answer of a refused drain twice, and a move that failed names its partition only
# in the reason.
printf '1\n' >"${tmp_dir}/drain.status"
for prefix in 'error: ' 'Error: server parse error: '; do
    printf '%s\n' "${prefix}drained node 'node-2' (moved 2 of 4 scheduled graph node(s))" 'quiesce level: ENTITY_PAUSE' \
        '- kind=relay name=rows_first_orders unit=partition:4 from=node-2 to=node-3 replicas=none promoted_replica=no' \
        "- kind=relay name=rows_first_orders owner=node-2 failed: unit Partition(5) in domain 'chaos_rows' no longer holds checkpoint revision 47" \
        "- kind=relay name=rows_first_orders owner=node-2 failed: unit Partition(6) in domain 'chaos_rows' no longer holds checkpoint revision 61" \
        '- kind=relay name=rows_first_orders unit=partition:7 from=node-2 to=node-3 replicas=none promoted_replica=no'
done >"${tmp_dir}/drain.txt"
rm "${case_dir}/drain.exit"
moved_rows_drain "${case_dir}"
jq -e '.answer == "failed" and .moved == [4, 7] and .stayed == [5, 6]' "${case_dir}/drain.json" >/dev/null \
    || fail "a refused drain was recorded as $(<"${case_dir}/drain.json")"
moved_rows_exercised "${case_dir}" || fail 'a refused drain kept the run from being judged'

# Records a drain of node-2 that answered ANSWER and moved the MOVED partitions of the relay. Each further
# argument is one look: the owners of partitions 4 and 5, and how many rows each was taking over.
exercised() {
    local answer="$1"
    local moved="$2"
    shift 2
    jq -n --arg answer "${answer}" --argjson moved "${moved}" \
        '{answer: $answer, from: "node-2", to: "node-3", moved: $moved, stayed: ([4, 5] - $moved), elapsed_ms: 1}' \
        >"${case_dir}/drain.json"
    local look
    for look in "$@"; do
        local -a seen
        read -r -a seen <<<"${look}"
        jq -nc --arg first "${seen[0]}" --argjson first_claiming "${seen[1]}" --arg second "${seen[2]}" \
            --argjson second_claiming "${seen[3]}" \
            '{at_ms: 1000, partitions: [{partition: 4, owner: $first, claiming: $first_claiming},
                                        {partition: 5, owner: $second, claiming: $second_claiming}]}'
    done >"${case_dir}/looks.ndjson"
    moved_rows_exercised "${case_dir}"
}
exercised succeeded '[4, 5]' 'node-2 1 node-2 1' 'node-3 1 node-2 1' 'node-3 0 node-3 0' \
    || fail 'partitions that were last seen taking rows over did not count'
exercised failed '[]' 'node-2 1 node-2 1' || fail 'a drain refused for every partition kept the run from being judged'
exercised failed '[4]' 'node-2 1 node-2 0' || fail 'a partition that did not move kept the run from being judged'
! exercised succeeded '[4]' 'node-2 1 node-2 1' || fail 'a drain that left a partition behind counted'
! exercised succeeded '[4, 5]' 'node-2 1 node-2 1' 'node-3 0 node-2 0' \
    || fail 'a partition that had every row before it moved counted'
! exercised succeeded '[4, 5]' 'node-2 1 node-3 1' || fail 'a partition that never lay on the drained node counted'

# --- The end of the change -----------------------------------------------------------------------

ended() {
    printf '%s\n' "$1" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:2}" >"${tmp_dir}/description.txt"
    moved_rows_change_ended "${case_dir}/at-end"
}
moved_rows_next_count=8
ended 0 'partitions: 8' 'partition epoch: 2' || fail 'a change that retired did not count as ended'
! ended 0 'partitions: 8' 'partition epoch: 2' 'previous partitions: 4' \
    || fail 'a change that still has previous partitions counted as ended'
! ended 0 'partitions: 4' 'partition epoch: 1' || fail 'a change that has not begun counted as ended'
! ended 124 'partitions: 8' || fail 'a description that did not finish counted as an ended change'

# --- The orders a run waits for ------------------------------------------------------------------

topic_end_offset() {
    case "$1" in
        chaos_rows_input) printf '48\n' ;;
        chaos_rows_output) printf '%s\n' "${orders_delivered}" ;;
        *) return 1 ;;
    esac
}
burst_load_committed() {
    [[ "$1 $2" == 'chaos_rows chaos_rows_input' ]] || return 1
    printf '%s\n' "${orders_committed}"
}
orders_committed=48
orders_delivered=24
moved_rows_settled "${case_dir}" 24 || fail 'a run that delivered everything did not count as settled'
orders_delivered=23
! moved_rows_settled "${case_dir}" 24 || fail 'a run that misses an order counted as settled'
orders_committed=47
orders_delivered=24
! moved_rows_settled "${case_dir}" 24 || fail 'a run whose source has yet to commit counted as settled'

# --- The verdict ---------------------------------------------------------------------------------

# A scrape of the scenario's counters, REFUSED of them negative answers to the source.
counters_snapshot() {
    local output="$1"
    local refused="$2"
    {
        local labels='domain="chaos_rows",ingestor="rows_in"'
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" "${refused}"
        local outcome family
        for outcome in timed_out shutdown; do
            printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
        done
        printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
        printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
        for family in records_failed unsent_records records_rejected; do
            printf 'nervix_emitter_%s_total{domain="chaos_rows",emitter="rows_out"} 0\n' "${family}"
        done
    } >"${tmp_dir}/metrics.txt"
    "${chaos_dir}/negative-outcomes.sh" snapshot --domain "${moved_rows_domain}" --ingestor rows_in \
        --emitter rows_out --output "${output}" "${tmp_dir}/metrics.txt"
}
counters_snapshot "${case_dir}/negative-outcomes-before.json" 0
counters_snapshot "${case_dir}/negative-outcomes-after.json" 0

waited() {
    jq -nc --arg step "$1" --argjson reached "$2" '{step: $step, reached: $reached}'
}
healthy_waits=("$(waited change-ended true)" "$(waited delivered true)")
# The verdict over the DELIVERED orders, the waits and the drain's answer the caller laid out.
verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    printf '%s\n' "${waits[@]}" >"${case_dir}/waits.ndjson"
    jq -n --arg answer "${drain_answer}" --argjson stayed "${drain_stayed}" '{answer: $answer, stayed: $stayed}' \
        >"${case_dir}/drain.json"
    moved_rows_judge "${case_dir}" \
        || fail "the evidence could not be judged: $(cat "${case_dir}/delivery.txt")"
    cat "${case_dir}/verdict.json"
}
waits=("${healthy_waits[@]}")
drain_answer=succeeded
drain_stayed='[]'

verdict "${tmp_dir}/expected.ndjson" \
    | jq -e '.scenario == "moved-rows" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledger did not pass'

# The defect: the rows of two customers were lost, so their second orders leave without a name.
jq -c 'if .branch_name | IN("customer-3", "customer-7") then .content = "forgotten" else . end' \
    "${tmp_dir}/expected.ndjson" >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "forgotten-rows", count: 2, branches: ["customer-3", "customer-7"]},
        {name: "changed-records", sources: [{source: "orders", count: 2}]}]' >/dev/null \
    || fail "two customers whose rows were lost are judged as $(jq -c .symptoms "${case_dir}/verdict.json")"

# A row that another order replaced is wrong as well, and not forgotten.
jq -c 'if .branch_name == "customer-3" then .content = "run-rows-4-0" else . end' \
    "${tmp_dir}/expected.ndjson" >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" \
    | jq -e '(.symptoms | map(.name)) == ["changed-records"]' >/dev/null \
    || fail 'an order with the name of another customer first one is not a changed-records symptom'

sed 1d "${tmp_dir}/expected.ndjson" >"${tmp_dir}/missing.ndjson"
waits=("$(waited change-ended false)" "$(waited delivered false)")
drain_answer=failed
drain_stayed='[5, 6]'
verdict "${tmp_dir}/missing.ndjson" \
    | jq -e '(.symptoms | map(.name)) == ["drains-refused", "change-not-ended", "records-stalled",
        "missing-records"] and .symptoms[0] == {name: "drains-refused", count: 2, partitions: [5, 6]}' >/dev/null \
    || fail "a refused drain, an open change and a missing order are judged as $(jq -c .symptoms "${case_dir}/verdict.json")"
waits=("${healthy_waits[@]}")
drain_answer=succeeded
drain_stayed='[]'

{ cat "${tmp_dir}/expected.ndjson"; head -n 1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" \
    | jq -e '(.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'an order delivered twice is not a duplicate-records symptom'

counters_snapshot "${case_dir}/negative-outcomes-after.json" 1
verdict "${tmp_dir}/expected.ndjson" \
    | jq -e '(.symptoms | map({name, count})) == [{name: "negative-acknowledgements", count: 1}]' >/dev/null \
    || fail 'an order the source had to send again is not a negative-acknowledgements symptom'

printf 'moved-rows self-test passed\n'
