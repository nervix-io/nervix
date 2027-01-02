#!/usr/bin/env bash
set -euo pipefail

# Self-test of the backup-moving-keys scenario: its option checks, its record generator and what each
# output must hold, the units it reads from a parametrizer's description, the placement it relies on,
# when the change counts as ended, and its strict verdict over synthetic ledgers. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'backup-moving-keys self-test failed: %s\n' "$*" >&2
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

grep -Eq '^backup-moving-keys ' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'the scenario list omits backup-moving-keys'
expect_setup_rejection 'backup-moving-keys needs three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario backup-moving-keys --image fixture --nodes 1
expect_setup_rejection 'backup-moving-keys takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario backup-moving-keys --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'backup-moving-keys names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario backup-moving-keys --image fixture \
    --expect-failure forgotten-orders,lost-records

# --- The functions under test --------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures" "${tmp_dir}/case"
# shellcheck source=../backup-moving-keys-scenario.sh
source "${chaos_dir}/backup-moving-keys-scenario.sh"

# --- The record generator ------------------------------------------------------------------------

moving_keys_customers=24
[[ "$(moving_keys_watched)" -eq 4 ]] || fail 'the run counts other customers as watched than every sixth'
burst_load_produce() {
    printf '%s %s %s\n' "$1" "$2" "$(wc -l <"$3")" >>"${tmp_dir}/produced.txt"
}
for round in 0 1 2; do
    moving_keys_produce "${round}"
done
[[ "$(<"${tmp_dir}/produced.txt")" == 'backup-moving-keys chaos_moving_input 24
backup-moving-keys chaos_moving_input 4
backup-moving-keys chaos_moving_input 24' ]] || fail "the run sent other orders: $(<"${tmp_dir}/produced.txt")"
cat "${artifact_dir}"/fixtures/backup-moving-keys-[0-2].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 52 and (map(.branch_name) | unique | length) == 24
    and (group_by(.branch_name) | all(.[];
        map(.sequence) == (if .[0].watched then [0, 1, 2] else [0, 2] end)
        and (map(.content) | unique | length) == 2
        and (map(select(.sequence == 1).content) - [.[0].content] | length) == 0))' \
    "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'a customer does not order, repeat the order when watched, and order something else'

# --- What each output must hold ------------------------------------------------------------------

expected_output() {
    jq -sc --arg output "$1" --argjson from "$2" \
        -f "${chaos_dir}/backup-moving-keys-expected.jq" "${tmp_dir}/accepted.ndjson"
}
for from in 0 1; do
    for output in accepted recalled; do
        expected_output "${output}" "${from}" >"${tmp_dir}/expected-${output}-${from}.ndjson"
    done
done
jq -e -s 'length == 8 and (map(.sequence) | unique) == [0, 2] and all(.watched)' \
    "${tmp_dir}/expected-accepted-0.ndjson" >/dev/null \
    || fail 'the domain itself must pass the first and the last order of each watched customer'
jq -e -s 'length == 4 and all(.sequence == 2)' "${tmp_dir}/expected-accepted-1.ndjson" >/dev/null \
    || fail 'the copy must drop every repeated order'
jq -e -s 'length == 24 and all(.sequence == 2 and .content == (.event_id | sub("-2$"; "-0")))' \
    "${tmp_dir}/expected-recalled-1.ndjson" >/dev/null \
    || fail 'an order must leave with the name of its customer first one'
cmp -s "${tmp_dir}/expected-recalled-0.ndjson" "${tmp_dir}/expected-recalled-1.ndjson" \
    || fail 'the copy must recall the first orders the domain recalls'
! expected_output other 0 >/dev/null 2>&1 || fail 'an output the graph does not have was accepted'

# --- The units of a description ------------------------------------------------------------------

run_cli() {
    [[ "$1" == chaos_moving && "$2" == 'DESCRIBE PARAMETRIZER by_moving_key;' ]] || return 1
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
# Describes a parametrizer whose partitions belong to OWNERS, in the order of their numbers, and took
# CLAIMED keys over. The partitions of its relay belong to ROW_OWNERS and are taking CLAIMING rows over.
described() {
    local -a owners claimed row_owners claiming
    read -r -a owners <<<"$1"
    read -r -a claimed <<<"$2"
    read -r -a row_owners <<<"${3:-node-2}"
    read -r -a claiming <<<"${4:-1}"
    printf '0\n' >"${tmp_dir}/description.status"
    {
        printf '%s\n' 'parametrizer: by_moving_key' 'partitions: 6' 'partition epoch: 2' 'previous partitions: 4'
        local partition
        for partition in "${!owners[@]}"; do
            printf 'parametrizer by_moving_key partition %s: owner=%s held=7 claiming=0 waiting=0 claimed=%s\n' \
                "${partition}" "${owners[partition]}" "${claimed[partition]}"
        done
        for partition in "${!row_owners[@]}"; do
            printf 'relay moving_first_orders partition %s: owner=%s held=7 claiming=%s waiting=0 claimed=5\n' \
                "${partition}" "${row_owners[partition]}" "${claiming[partition]}"
        done
        printf '%s\n' 'keys pending: 9' 'keys claimed: 5'
    } >"${tmp_dir}/description.txt"
}
described 'node-1 node-2 node-2 node-3 node-3 node-1' '0 0 0 0 0 0'
moving_keys_describe "${tmp_dir}/case/units" || fail 'a description could not be read'
jq -e 'length == 7 and .[5] == {kind: "parametrizer", entity: "by_moving_key", partition: 5, owner: "node-1",
        held: 7, claiming: 0, waiting: 0, claimed: 0}
    and .[6].kind == "relay" and .[6].claimed == 5' "${tmp_dir}/case/units.json" >/dev/null \
    || fail "the units were read as $(<"${tmp_dir}/case/units.json")"
! moving_keys_node_claims node-1 "${tmp_dir}/case/units" || fail 'a relay counted as a partition that took a key over'
described 'node-1 node-2 node-2 node-3 node-3 node-1' '0 1 0 0 0 0'
! moving_keys_node_claims node-1 "${tmp_dir}/case/units" || fail 'a partition of another node counted'
described 'node-1 node-2 node-2 node-3 node-3 node-1' '0 0 0 0 0 1'
moving_keys_node_claims node-1 "${tmp_dir}/case/units" || fail 'a partition that took a key over did not count'
printf '1\n' >"${tmp_dir}/description.status"
! moving_keys_node_claims node-1 "${tmp_dir}/case/units" || fail 'a refused description counted'

# --- The placement the run relies on -------------------------------------------------------------

# Judges partitions that belong to OWNERS and took CLAIMED keys over. Unless told otherwise, the old
# partitions of the relay lie on node-1 and its new ones on node-3, which is taking rows over.
placed_as_expected() {
    described "$1" "$2" "${3:-node-1 node-1 node-1 node-1 node-3 node-3}" "${4:-0 0 0 0 2 2}"
    moving_keys_describe "${tmp_dir}/case/placed"
    moving_keys_placed_as_expected node-1 "${tmp_dir}/case/placed"
}
placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-3' '3 0 0 0 0 0' \
    || fail 'partitions that lie and began as expected were refused'
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-3' '3 0 0 0 1 0' \
    || fail 'a run in which another node has begun already was accepted'
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3' '3 0 0 0 0' \
    || fail 'a run without an owner for every partition was accepted'
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-1' '3 0 0 0 0 0' \
    || fail 'a run in which the node that begins first got a new partition was accepted'
! placed_as_expected 'node-2 node-2 node-2 node-3 node-3 node-3' '0 0 0 0 0 0' \
    || fail 'a node without a key that goes to another node was accepted'
! placed_as_expected 'node-1 node-1 node-1 node-1 node-1 node-1' '1 0 0 0 0 0' \
    || fail 'partitions that all lie on one node were accepted'
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-3' '3 0 0 0 0 0' '' '1 0 0 0 0 0' \
    || fail 'a run in which no other node takes rows over was accepted'
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-3' '3 0 0 0 0 0' \
    'node-1 node-1 node-1 node-1 node-3' '0 0 0 0 2' \
    || fail 'a run without an owner for every partition of the relay was accepted'
# Every row that leaves node-1 belongs to a key that leaves it too, so no row can be lost on its own.
! placed_as_expected 'node-1 node-2 node-2 node-3 node-3 node-3' '1 0 0 0 0 0' \
    'node-1 node-2 node-2 node-3 node-3 node-3' '0 0 0 0 2 2' \
    || fail 'rows that lie where their keys lie were accepted'

# Only the far node takes new partitions until the backup ended.
cli_command() {
    printf '%s\n' "$1" >>"${tmp_dir}/cordons.txt"
}
moving_keys_near_nodes "${tmp_dir}/case" CORDON
moving_keys_near_nodes "${tmp_dir}/case" UNCORDON
[[ "$(<"${tmp_dir}/cordons.txt")" == 'CORDON NODE node-1;
CORDON NODE node-2;
UNCORDON NODE node-1;
UNCORDON NODE node-2;' ]] || fail "other nodes were cordoned: $(<"${tmp_dir}/cordons.txt")"

# --- When the backup copied the new partitions ----------------------------------------------------

# Judges an archive in which the partitions of the parametrizer hold HELD keys, in the order of their
# numbers.
archived_in_time() {
    jq -nc '[$ARGS.positional[] | tonumber] as $held
        | {domains: [{domain: "chaos_moving", runtime_state: (
            [{kind: "materialized_relay", entity: "moving_first_orders", record_count: 9,
              descriptor: {path: "domains/chaos_moving/state/materialized_relay/moving_first_orders/partition/4/descriptor.rkyv"}},
             {kind: "branch_lifecycle", owner_kind: "deduplicator", entity: "moving_dedup", branches: 9,
              record: {path: "domains/chaos_moving/state/branch_lifecycle/deduplicator/moving_dedup/partition/4/branches.rkyv"}}]
            + [range($held | length) as $partition
               | {kind: "branch_lifecycle", owner_kind: "parametrizer", entity: "by_moving_key",
                  branches: $held[$partition],
                  record: {path: ("domains/chaos_moving/state/branch_lifecycle/parametrizer/by_moving_key"
                                  + "/partition/\($partition)/branches.rkyv")}}])}]}' \
        --args "$@" >"${tmp_dir}/case/description.json"
    moving_keys_archived_in_time "${tmp_dir}/case/description.json"
}
archived_in_time 379 331 325 371 0 0 || fail 'a backup made while the keys were on their way was refused'
! archived_in_time 379 331 325 371 0 1 || fail 'a backup made after a new partition took a key over was accepted'
! archived_in_time 379 331 325 371 0 || fail 'an archive without every partition was accepted'

# --- One archived copy of each customer's state -------------------------------------------------

jq -nc '{domains: [{runtime_state: ([
    {kind: "branch_lifecycle", owner_kind: "parametrizer", entity: "by_moving_key", branches: 24},
    {kind: "materialized_relay", entity: "moving_first_orders", record_count: 24}
] + [range(4) | {kind: "deduplicator", entity: "moving_dedup", branch_fingerprint: tostring}])}]}' \
    >"${tmp_dir}/case/one-copy.json"
moving_keys_archive_has_one_copy "${tmp_dir}/case/one-copy.json" \
    || fail 'an archive with one copy of each customer was refused'
jq '.domains[0].runtime_state[1].record_count += 1' "${tmp_dir}/case/one-copy.json" \
    >"${tmp_dir}/case/repeated-row.json"
! moving_keys_archive_has_one_copy "${tmp_dir}/case/repeated-row.json" \
    || fail 'an archive with an extra materialized row was accepted'
jq '.domains[0].runtime_state[5].branch_fingerprint = "0"' "${tmp_dir}/case/one-copy.json" \
    >"${tmp_dir}/case/repeated-keyspace.json"
! moving_keys_archive_has_one_copy "${tmp_dir}/case/repeated-keyspace.json" \
    || fail 'an archive with a repeated keyspace and a missing one was accepted'

# --- The end of the change -----------------------------------------------------------------------

ended() {
    printf '%s\n' "$1" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:2}" >"${tmp_dir}/description.txt"
    moving_keys_change_ended "${tmp_dir}/case/at-end"
}
ended 0 'partitions: 6' 'partition epoch: 2' || fail 'a change that retired did not count as ended'
! ended 0 'partitions: 6' 'partition epoch: 2' 'previous partitions: 4' \
    || fail 'a change that still has previous partitions counted as ended'
! ended 0 'partitions: 4' 'partition epoch: 1' || fail 'a change that has not begun counted as ended'
! ended 124 'partitions: 6' || fail 'a description that did not finish counted as an ended change'

# --- The orders a run waits for ------------------------------------------------------------------

topic_end_offset() {
    case "$1" in
        chaos_moving_accepted) printf '%s\n' "${delivered_accepted}" ;;
        chaos_moving_recalled) printf '%s\n' "${delivered_recalled}" ;;
        *) return 1 ;;
    esac
}
epoch_ms() {
    printf '1\n'
}
wait_for() {
    "${@:3}"
}
delivered_accepted=8
delivered_recalled=24
moving_keys_settle "${tmp_dir}/case" chaos_moving 8 24
delivered_recalled=23
moving_keys_settle "${tmp_dir}/case" chaos_moving_copy 8 24
delivered_accepted=7
delivered_recalled=24
moving_keys_settle "${tmp_dir}/case" chaos_moving_copy 8 24
jq -e -s '. == [{domain: "chaos_moving", step: "delivered", reached: true},
        {domain: "chaos_moving_copy", step: "delivered", reached: false},
        {domain: "chaos_moving_copy", step: "delivered", reached: false}]' "${tmp_dir}/case/waits.ndjson" >/dev/null \
    || fail "the run recorded other waits: $(<"${tmp_dir}/case/waits.ndjson")"

# --- What each domain delivered ------------------------------------------------------------------

kcat() {
    cat "${tmp_dir}/topic.ndjson"
}
printf '%s\n' '{"n": 1}' '{"n": 2}' '{"n": 3}' >"${tmp_dir}/topic.ndjson"
printf '2\n' >"${tmp_dir}/case/accepted-chaos_moving.end"
printf '3\n' >"${tmp_dir}/case/accepted-chaos_moving_copy.end"
moving_keys_read_output "${tmp_dir}/case" accepted || fail 'the orders of an output could not be read'
[[ "$(jq -sc 'map(.n)' "${tmp_dir}/case/accepted-chaos_moving.ndjson")" == '[1,2]' \
    && "$(jq -sc 'map(.n)' "${tmp_dir}/case/accepted-chaos_moving_copy.ndjson")" == '[3]' ]] \
    || fail 'an order counts for another domain than the one that delivered it'
printf '4\n' >"${tmp_dir}/case/accepted-chaos_moving_copy.end"
! moving_keys_read_output "${tmp_dir}/case" accepted || fail 'a topic that misses an order was accepted'

# --- The verdict ---------------------------------------------------------------------------------

# Judges what the two domains delivered: the files named after their domain and output in
# LEDGERS, against the accepted orders, after the waits of the remaining arguments.
verdict() {
    local ledgers="$1"
    shift
    local case_dir="${tmp_dir}/judged"
    rm -rf "${case_dir}"
    mkdir -p "${case_dir}"
    cp "${ledgers}"/*.ndjson "${case_dir}/"
    cp "${tmp_dir}/accepted.ndjson" "${case_dir}/accepted-input.ndjson"
    printf '%s\n' "$@" >"${case_dir}/waits.ndjson"
    local domain label
    for domain in chaos_moving chaos_moving_copy; do
        for label in before after; do
            printf '%s\n' "${negative_outcomes}" >"${case_dir}/negative-outcomes-${domain}-${label}.json"
        done
    done
    moving_keys_judge_domain "${case_dir}" chaos_moving 0
    moving_keys_judge_domain "${case_dir}" chaos_moving_copy 1
    jq -n --slurpfile waits "${case_dir}/waits.ndjson" --slurpfile deliveries "${case_dir}/deliveries.ndjson" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" -f "${chaos_dir}/verify-backup-moving-keys.jq"
}
waited() {
    jq -nc --arg domain "$1" --arg step "$2" --argjson reached "$3" '{domain: $domain, step: $step, reached: $reached}'
}
healthy=("$(waited chaos_moving delivered true)" "$(waited chaos_moving change-ended true)"
    "$(waited chaos_moving_copy delivered true)")
# Lays out what a run delivers in which the copy still knows every customer.
exact_ledgers() {
    rm -rf "${tmp_dir}/ledgers"
    mkdir -p "${tmp_dir}/ledgers"
    local output
    for output in accepted recalled; do
        cp "${tmp_dir}/expected-${output}-0.ndjson" "${tmp_dir}/ledgers/${output}-chaos_moving.ndjson"
        cp "${tmp_dir}/expected-${output}-1.ndjson" "${tmp_dir}/ledgers/${output}-chaos_moving_copy.ndjson"
    done
}
# A scrape of a node on which nothing was refused or given up.
{
    for outcome in failed timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{domain="chaos_moving",ingestor="moving_in",outcome="%s"} 0\n' "${outcome}"
    done
    printf 'nervix_ingestor_transport_acknowledgements_total{domain="chaos_moving",ingestor="moving_in",operation="reject"} 0\n'
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{domain="chaos_moving",ingestor="moving_in"} 0\n'
    for emitter in moving_accepted_out moving_recalled_out; do
        for family in records_failed unsent_records records_rejected; do
            printf 'nervix_emitter_%s_total{domain="chaos_moving",emitter="%s"} 0\n' "${family}" "${emitter}"
        done
    done
} >"${tmp_dir}/metrics.txt"
capture_all_metrics() {
    mkdir -p "$1"
    cp "${tmp_dir}/metrics.txt" "$1/metrics-nervix-1.txt"
}
moving_keys_negative_snapshot "${tmp_dir}/case" chaos_moving after
negative_outcomes="$(<"${tmp_dir}/case/negative-outcomes-chaos_moving-after.json")"

exact_ledgers
verdict "${tmp_dir}/ledgers" "${healthy[@]}" \
    | jq -e '.scenario == "backup-moving-keys" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledgers did not pass'

# The defect: the copy forgot customers 0 and 7, and the row of customer 6. The repeated order of the first
# passes, the next orders of all three leave without the name of the first one, and customers 0 and 6 are
# the watched ones among them.
exact_ledgers
jq -c 'select(.sequence == 1 and .branch_name == "customer-0")' "${tmp_dir}/accepted.ndjson" \
    >>"${tmp_dir}/ledgers/accepted-chaos_moving_copy.ndjson"
jq -c 'if .branch_name | IN("customer-0", "customer-6", "customer-7") then .content = "forgotten" else . end' \
    "${tmp_dir}/expected-recalled-1.ndjson" >"${tmp_dir}/ledgers/recalled-chaos_moving_copy.ndjson"
verdict "${tmp_dir}/ledgers" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms[:3] == [
            {name: "forgotten-orders", domain: "chaos_moving_copy", customers: 1, examples: ["customer-0"]},
            {name: "forgotten-rows", domain: "chaos_moving_copy", customers: 3,
             examples: ["customer-0", "customer-6", "customer-7"]},
            {name: "forgotten-rows-only", domain: "chaos_moving_copy", customers: 1, examples: ["customer-6"]}])
        and (.symptoms[3:] | map([.name, .domain, .output])) == [
            ["unexpected-records", "chaos_moving_copy", "accepted"],
            ["changed-records", "chaos_moving_copy", "recalled"]]' >/dev/null \
    || fail "customers the copy forgot are not named: $(verdict "${tmp_dir}/ledgers" "${healthy[@]}" | jq -c '.symptoms')"

# The domain itself is judged as strictly as its copy.
exact_ledgers
sed -i 1d "${tmp_dir}/ledgers/accepted-chaos_moving.ndjson"
head -n 1 "${tmp_dir}/expected-recalled-0.ndjson" >>"${tmp_dir}/ledgers/recalled-chaos_moving.ndjson"
verdict "${tmp_dir}/ledgers" "$(waited chaos_moving delivered false)" "$(waited chaos_moving change-ended false)" \
    "$(waited chaos_moving_copy delivered true)" \
    | jq -e '.verdict == "fail" and (.symptoms | map([.name, .domain, .output])) == [
        ["records-stalled", "chaos_moving", null], ["change-not-ended", "chaos_moving", null],
        ["missing-records", "chaos_moving", "accepted"], ["duplicate-records", "chaos_moving", "recalled"]]' \
        >/dev/null \
    || fail 'a domain that loses, repeats or stalls orders, or whose change stays open, is not named'

printf 'backup-moving-keys self-test passed\n'
