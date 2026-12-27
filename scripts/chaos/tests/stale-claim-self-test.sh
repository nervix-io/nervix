#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stale-claim scenario: its option checks, its record generator, the part it gives
# each node, how it reads partition placement and received bytes, and its strict verdict over
# synthetic ledgers and counters. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stale-claim self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stale-claim' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stale-claim'
expect_setup_rejection 'one node cannot split holder, claimant and leader' 'stale-claim requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stale-claim --image fixture --nodes 1
expect_setup_rejection 'stale-claim takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stale-claim --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stale-claim names no symptom branches-forgotten' \
    "${chaos_dir}/run-baseline.sh" --scenario stale-claim --image fixture \
    --expect-failure payments-forgotten,branches-forgotten

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
scenario=stale-claim
script_dir="${chaos_dir}"
node_names=(node-1 node-2 node-3)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
# shellcheck source=../stale-claim-scenario.sh
source "${chaos_dir}/stale-claim-scenario.sh"
stale_claim_initial_payments=4
stale_claim_takeover_payments=3
stale_claim_fresh_payments=2

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
stale_claim_step_fixture first "${tmp_dir}/first.ndjson"
stale_claim_step_fixture trigger "${tmp_dir}/trigger.ndjson"
stale_claim_step_fixture takeover "${tmp_dir}/takeover.ndjson"
stale_claim_step_fixture again "${tmp_dir}/again.ndjson"
cat "${tmp_dir}/first.ndjson" "${tmp_dir}/takeover.ndjson" \
    "${tmp_dir}/again.ndjson" >"${case_dir}/accepted.ndjson"
jq -e -s 'map(.sequence) == [1, 2, 3, 4] and .[0] == {event_id: "run-stale-claim-1",
    branch_name: "beta", sequence: 1, content: "payment 1"}' "${tmp_dir}/first.ndjson" >/dev/null \
    || fail 'the first step does not emit initial payments for beta in order'
jq -e -s 'map(.sequence) == [1] and .[0].event_id == "run-stale-claim-1-again"' "${tmp_dir}/trigger.ndjson" >/dev/null \
    || fail 'the trigger step does not repeat payment 1 on the separate NO ACK topic'
jq -e -s 'map(.sequence) == [5, 6, 7]' "${tmp_dir}/takeover.ndjson" >/dev/null \
    || fail 'the takeover step does not emit payments 5..7'
jq -e -s 'map(.sequence) == [5, 6, 7, 8, 9]
    and (map(.event_id | endswith("-again")) == [true, true, true, false, false])' \
    "${tmp_dir}/again.ndjson" >/dev/null \
    || fail 'the repeat step does not repeat the takeover payments before the fresh ones'
jq -sc -f "${chaos_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -e -s 'map(.event_id) == [range(1; 10) | "run-stale-claim-\(.)"]' "${tmp_dir}/passed.ndjson" >/dev/null \
    || fail 'the expected output is not the first payment of every number'

# --- The nodes' parts and partition placement ----------------------------------------------------

printf 'raft.current_leader: node-2\n' >"${case_dir}/cluster-status.txt"
stale_claim_choose_nodes "${case_dir}"
jq -e '. == {relaying: "node-2", holder: "node-1", claimant: "node-3"}' "${case_dir}/nodes.json" >/dev/null \
    || fail 'the leader does not relay for holder and claimant'
[[ "${cli_host}" == nervix-2 ]] || fail 'the relaying node does not answer the controller'

cluster_status() {
    printf 'raft.current_leader: %s\nraft.lost_nodes: %s\n' "$1" "$2"
    printf -- '- domain=%s kind=deduplicator name=%s unit=partition:1 owner=node-1 replicas=-\n' \
        "${stale_claim_domain}" "${stale_claim_deduplicator}"
    printf -- '- domain=%s kind=deduplicator name=%s unit=partition:5 owner=%s replicas=%s\n' \
        "${stale_claim_domain}" "${stale_claim_deduplicator}" "$3" "$4"
}
cli_command() {
    cat "${tmp_dir}/status.txt"
}
cluster_status node-2 '(none)' node-3 node-2 >"${tmp_dir}/status.txt"
stale_claim_partition_placed "${tmp_dir}/placed.txt" 5 node-3 node-2 \
    || fail 'partition 5 on claimant with replica relaying is not recognized'
! stale_claim_partition_placed "${tmp_dir}/placed.txt" 5 node-2 \
    || fail 'partition 5 on claimant must not count as taken over by relaying'
cluster_status node-2 'node-3 incarnation=7 since=2026-09-21T14:13:21Z leader_term=2' node-2 - \
    >"${tmp_dir}/status.txt"
stale_claim_partition_placed "${tmp_dir}/placed.txt" 5 node-2 \
    || fail 'partition 5 taken over by relaying while claimant is lost is not recognized'

# --- The verdict ---------------------------------------------------------------------------------

counters() {
    local labels='domain="chaos_stale_claim",ingestor="stale_claim_reader"'
    local outcome family
    for outcome in timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
    done
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" "$1"
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    for family in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_stale_claim",emitter="stale_claim_writer"} 0\n' "${family}"
    done
}
capture_all_metrics() {
    mkdir -p "$1"
    counters "${refused}" >"$1/metrics-nervix-1.txt"
}
refused=0
stale_claim_negative_snapshot "${case_dir}" before
stale_claim_negative_snapshot "${case_dir}" after

verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    stale_claim_judge "${case_dir}" \
        || fail "the evidence could not be judged: $(cat "${case_dir}/delivery.txt")"
    cat "${case_dir}/verdict.json"
}

verdict "${tmp_dir}/passed.ndjson" \
    | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

jq -c 'select(.event_id | endswith("-again"))' "${tmp_dir}/again.ndjson" >"${tmp_dir}/second.ndjson"
cat "${tmp_dir}/passed.ndjson" "${tmp_dir}/second.ndjson" >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "payments-forgotten", count: 3, payments: [5, 6, 7]}]' \
        >/dev/null || fail 'the forgotten takeover payments are not reported as payments-forgotten'

sed '$d' "${tmp_dir}/passed.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "payments", count: 1}]}]' \
        >/dev/null || fail 'a missing fresh payment is not reported as missing-records'

printf 'stale-claim self-test passed\n'
