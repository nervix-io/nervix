#!/usr/bin/env bash
set -euo pipefail

# Self-test of the interrupted-copy scenario: its option checks, its record generator, the part it
# gives each node, how it reads where the deduplicator runs and what a node received, which cuts
# count, and its strict verdict over synthetic ledgers, counters and copy records. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'interrupted-copy self-test failed: %s\n' "$*" >&2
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

grep -Fq 'interrupted-copy' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits interrupted-copy'
expect_setup_rejection 'one node copies its state to no other' 'interrupted-copy requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-copy --image fixture --nodes 1
expect_setup_rejection 'interrupted-copy takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-copy --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'interrupted-copy names no symptom branches-forgotten' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-copy --image fixture \
    --expect-failure payments-forgotten,branches-forgotten

# --- The record generator ------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
scenario=interrupted-copy
script_dir="${chaos_dir}"
node_names=(node-1 node-2 node-3)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
# shellcheck source=../interrupted-copy-scenario.sh
source "${chaos_dir}/interrupted-copy-scenario.sh"
interrupted_copy_payments=6
interrupted_copy_new_payments=2

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
interrupted_copy_step_fixture first "${tmp_dir}/first.ndjson"
interrupted_copy_step_fixture again "${tmp_dir}/again.ndjson"
cat "${tmp_dir}/first.ndjson" "${tmp_dir}/again.ndjson" >"${case_dir}/accepted.ndjson"
jq -e -s 'map(.sequence) == [range(1; 7)] and .[0] == {event_id: "run-interrupted-1",
    branch_name: "payments", sequence: 1, content: "payment 1"}' "${tmp_dir}/first.ndjson" >/dev/null \
    || fail 'the first step does not send every payment once, in order'
jq -e -s 'map(.sequence) == ([range(1; 7)] + [7, 8])
    and (map(.event_id | endswith("-again")) == [true, true, true, true, true, true, false, false])' \
    "${tmp_dir}/again.ndjson" >/dev/null \
    || fail 'the second step does not repeat every payment before the new ones'
jq -e -s '(map(.event_id) | unique | length) == 14' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'two payments share an event id'
jq -e -n --slurpfile first "${tmp_dir}/first.ndjson" --slurpfile again "${tmp_dir}/again.ndjson" \
    '($first | map([.sequence, .content])) == ($again[:6] | map([.sequence, .content]))' >/dev/null \
    || fail 'the second payments do not carry what the first ones carried'
# What the output must hold: the first payment of every number, the new ones included.
jq -sc -f "${chaos_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -e -s 'map(.event_id) == [range(1; 9) | "run-interrupted-\(.)"]' "${tmp_dir}/passed.ndjson" >/dev/null \
    || fail 'the expected output is not the first payment of every number'

# --- The nodes' parts ----------------------------------------------------------------------------

printf 'raft.current_leader: node-2\n' >"${case_dir}/cluster-status.txt"
interrupted_copy_choose_nodes "${case_dir}"
jq -e '. == {relaying: "node-2", owner: "node-1", replica: "node-3"}' "${case_dir}/nodes.json" >/dev/null \
    || fail 'the leader does not relay for the other two nodes'
[[ "${cli_host}" == nervix-2 ]] || fail 'the relaying node does not answer the controller'
printf 'raft.current_leader: (none)\n' >"${case_dir}/cluster-status.txt"
(interrupted_copy_choose_nodes "${case_dir}") >"${tmp_dir}/leaderless.out" 2>&1 || true
grep -Fq "the cluster reports '(none)' as its leader" "${tmp_dir}/leaderless.out" \
    || fail 'a cluster without a leader got its parts'

# The status of a cluster whose leader is LEADER, with the LOST nodes, and the deduplicator owned by
# OWNER with REPLICAS.
cluster_status() {
    printf 'raft.current_leader: %s\nraft.lost_nodes: %s\n' "$1" "$2"
    printf -- '- domain=%s kind=%s name=%s owner=%s replicas=%s\n' \
        chaos_baseline relay chaos_records node-2 - \
        "${interrupted_copy_domain}" relay interrupted_unique "$3" - \
        "${interrupted_copy_domain}" deduplicator "${interrupted_copy_deduplicator}" "$3" "$4"
}
cli_command() {
    cat "${tmp_dir}/status.txt"
}
placed() {
    interrupted_copy_placed "${tmp_dir}/placed.txt" "$@"
}
cluster_status node-2 '(none)' node-1 node-3 >"${tmp_dir}/status.txt"
placed node-1 node-3 || fail 'the deduplicator on the owner with its copy on the replica is not recognized'
! placed node-3 || fail 'the replica counts as the owner before it takes over'
cluster_status node-2 '(none)' node-1 - >"${tmp_dir}/status.txt"
! placed node-1 node-3 || fail 'a deduplicator without a replica counts as copied'
cluster_status node-3 '(none)' node-1 node-3 >"${tmp_dir}/status.txt"
! placed node-1 node-3 || fail 'a leadership that moved during the cuts counts as undisturbed'
cluster_status node-2 'node-1 incarnation=7 since=2026-09-21T14:13:21Z leader_term=2' node-1 node-3 \
    >"${tmp_dir}/status.txt"
! placed node-1 node-3 || fail 'a node lost during the cuts counts as undisturbed'
cluster_status node-2 'node-1 incarnation=7 since=2026-09-21T14:13:21Z leader_term=2' node-3 node-1 \
    >"${tmp_dir}/status.txt"
placed node-3 || fail 'the replica that took over from a lost owner is not recognized'

# --- What a node received ------------------------------------------------------------------------

# A scrape of the replica's node, which received RECEIVED bytes of transfers and saw ENDED bulk
# connections end.
scrape() {
    printf 'nervix_interconnect_bulk_bytes_total{class="bulk",direction="sent"} 5\n'
    printf 'nervix_interconnect_bulk_bytes_total{class="bulk",direction="received"} %s\n' "$1"
    printf 'nervix_interconnect_connection_failures_total{class="bulk",reason="capacity"} 9\n'
    printf 'nervix_interconnect_connection_failures_total{class="management",reason="closed"} 8\n'
    printf 'nervix_interconnect_connection_failures_total{class="bulk",reason="closed"} %s\n' "$2"
}
capture_metrics() {
    [[ "$1" == nervix-3 ]] || fail "the metrics of $1 were read in place of the replica's"
    cp "${tmp_dir}/scrape.txt" "${artifact_dir}/public/metrics-$1.txt"
}
epoch_ms() {
    printf '1790000000000\n'
}
scrape 1000 2 >"${tmp_dir}/base.txt"
[[ "$(interrupted_copy_received "${tmp_dir}/base.txt")" == 1000 ]] \
    || fail 'the bytes a node received were not read from its scrape'
[[ "$(interrupted_copy_connections_ended "${tmp_dir}/base.txt")" == 2 ]] \
    || fail 'the bulk connections that ended were not read from the scrape'
: >"${tmp_dir}/empty.txt"
! interrupted_copy_received "${tmp_dir}/empty.txt" || fail 'a scrape without the counter counts as zero bytes'
scrape 1499 2 >"${tmp_dir}/scrape.txt"
! interrupted_copy_received_since "${tmp_dir}/base.txt" 500 "${tmp_dir}/now.txt" \
    || fail 'a copy counts before its bytes arrived'
scrape 1500 2 >"${tmp_dir}/scrape.txt"
interrupted_copy_received_since "${tmp_dir}/base.txt" 500 "${tmp_dir}/now.txt" \
    || fail 'a copy whose bytes arrived does not count'

# A run is judged only when every cut ended a connection that carried a part of the copy.
interrupted_copy_state_bytes=5000
cuts() {
    : >"${case_dir}/cuts.ndjson"
    local ended received
    while (($# > 0)); do
        received="$1"
        ended="$2"
        shift 2
        scrape 1600 2 >"${tmp_dir}/started.txt"
        scrape "${received}" "${ended}" >"${tmp_dir}/ended.txt"
        interrupted_copy_record_cut "${case_dir}" 1 "${tmp_dir}/base.txt" "${tmp_dir}/started.txt" \
            "${tmp_dir}/ended.txt" || fail 'a cut could not be recorded'
    done
    interrupted_copy_exercised "${case_dir}"
}
cuts 2000 3 || fail 'a cut that ended a connection in the middle of a copy did not count'
jq -e '.received_when_cut == 600 and .received_bytes == 1000 and .connections_ended == 1' \
    "${case_dir}/cuts.ndjson" >/dev/null || fail 'the record of a cut is wrong'
! cuts || fail 'a run without a cut counted'
! cuts 2000 2 || fail 'a cut that ended no connection counted'
! cuts 6000 3 || fail 'a copy that arrived whole before the cut counted'
! cuts 2000 3 6000 3 || fail 'a run whose second copy arrived whole counted'

# --- The verdict ---------------------------------------------------------------------------------

# A scrape of the scenario's counters, REFUSED of them negative answers to the source.
counters() {
    local labels='domain="chaos_interrupted",ingestor="interrupted_reader"'
    local outcome family
    for outcome in timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
    done
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" "$1"
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    for family in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_interrupted",emitter="interrupted_writer"} 0\n' "${family}"
    done
}
capture_all_metrics() {
    mkdir -p "$1"
    counters "${refused}" >"$1/metrics-nervix-1.txt"
}
refused=0
interrupted_copy_negative_snapshot "${case_dir}" before
interrupted_copy_negative_snapshot "${case_dir}" after

# The verdict over the DELIVERED payments of a run whose replica got a WHOLE copy after the last cut,
# or not.
verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    jq -nc --argjson whole "$2" '{whole: $whole, cuts: 2, received_bytes: (if $whole then 5000 else 10 end),
        state_bytes: 5000}' >"${case_dir}/copy.json"
    interrupted_copy_judge "${case_dir}" \
        || fail "the evidence could not be judged: $(cat "${case_dir}/delivery.txt")"
    cat "${case_dir}/verdict.json"
}

verdict "${tmp_dir}/passed.ndjson" true \
    | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: the replica asked for no further copy, took over with nothing, and let every second
# payment through.
jq -c 'select(.event_id | endswith("-again"))' "${tmp_dir}/again.ndjson" >"${tmp_dir}/second.ndjson"
cat "${tmp_dir}/passed.ndjson" "${tmp_dir}/second.ndjson" >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" false \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "copy-abandoned", cuts: 2, received_bytes: 10, state_bytes: 5000},
        {name: "payments-forgotten", count: 6, payments: [1, 2, 3, 4, 5, 6]}]' >/dev/null \
    || fail 'a replica that gave up is not named with the payments it let through twice'

# A replica that gave up, but whose copy had been whole before.
verdict "${tmp_dir}/passed.ndjson" false \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["copy-abandoned"]' >/dev/null \
    || fail 'a copy that never arrived is not a symptom of its own'

# A copy that arrived without two of the payments.
{ cat "${tmp_dir}/passed.ndjson"; sed -n '2p;5p' "${tmp_dir}/second.ndjson"; } >"${tmp_dir}/partial.ndjson"
verdict "${tmp_dir}/partial.ndjson" true \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "payments-forgotten", count: 2, payments: [2, 5]}]' \
        >/dev/null || fail 'two payments that passed twice are not named as forgotten'

sed '$d' "${tmp_dir}/passed.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" true \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "missing-records", sources: [{source: "payments", count: 1}]}]' >/dev/null \
    || fail 'a new payment that never passed is not a missing-records symptom'

# The same record delivered twice is the emitter's repeat, not a payment that was forgotten.
{ cat "${tmp_dir}/passed.ndjson"; head -n 1 "${tmp_dir}/passed.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'one payment delivered twice is not a duplicate-records symptom'

{ cat "${tmp_dir}/passed.ndjson"; head -n 1 "${tmp_dir}/passed.ndjson" | jq -c '.event_id = "other-1"'; } \
    >"${tmp_dir}/unexpected.ndjson"
verdict "${tmp_dir}/unexpected.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["unexpected-records"]' >/dev/null \
    || fail 'a payment no source accepted is not an unexpected-records symptom'

refused=1
interrupted_copy_negative_snapshot "${case_dir}" after
verdict "${tmp_dir}/passed.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map({name, count})) == [
        {name: "negative-acknowledgements", count: 1}]' >/dev/null \
    || fail 'a payment the source had to send again is not a negative-acknowledgements symptom'

printf 'interrupted-copy self-test passed\n'
