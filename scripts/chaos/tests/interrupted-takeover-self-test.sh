#!/usr/bin/env bash
set -euo pipefail

# Self-test of the interrupted-takeover scenario: its four-node option checks, its record
# generator, the four node roles, budget installation check, placement/recovery readers, cut
# exercise rules, and strict verdict over synthetic ledgers and counters. Runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'interrupted-takeover self-test failed: %s\n' "$*" >&2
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

grep -Fq 'interrupted-takeover' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits interrupted-takeover'
expect_setup_rejection 'three nodes cannot survive owner loss with quorum across the cut' \
    'interrupted-takeover requires --nodes 4' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-takeover --image fixture --nodes 3
expect_setup_rejection 'one node cannot run interrupted-takeover' \
    'interrupted-takeover requires --nodes 4' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-takeover --image fixture --nodes 1
expect_setup_rejection 'other scenarios reject four nodes' \
    '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-copy --image fixture --nodes 4
expect_setup_rejection 'interrupted-takeover takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-takeover --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'interrupted-takeover names no symptom copy-abandoned' \
    "${chaos_dir}/run-baseline.sh" --scenario interrupted-takeover --image fixture \
    --expect-failure payments-forgotten,copy-abandoned

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
scenario=interrupted-takeover
script_dir="${chaos_dir}"
node_names=(node-1 node-2 node-3 node-4)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
# shellcheck source=../interrupted-takeover-scenario.sh
source "${chaos_dir}/interrupted-takeover-scenario.sh"
interrupted_takeover_payments=6
interrupted_takeover_new_payments=2

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
interrupted_takeover_step_fixture first "${tmp_dir}/first.ndjson"
interrupted_takeover_step_fixture again "${tmp_dir}/again.ndjson"
cat "${tmp_dir}/first.ndjson" "${tmp_dir}/again.ndjson" >"${case_dir}/accepted.ndjson"
jq -sc -f "${chaos_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -e -s 'map(.event_id) == [range(1; 9) | "run-interrupted-\(.)"]' "${tmp_dir}/passed.ndjson" >/dev/null \
    || fail 'the expected output is not the first payment of every number'

# --- The four node roles and budget verification -------------------------------------------------

printf 'raft.current_leader: node-2\n' >"${case_dir}/cluster-status.txt"
interrupted_takeover_choose_nodes "${case_dir}"
jq -e '. == {relaying: "node-2", owner: "node-1", replica: "node-3", destination: "node-4"}' \
    "${case_dir}/nodes.json" >/dev/null \
    || fail 'the four nodes did not get the expected roles'
[[ "${cli_host}" == nervix-2 ]] || fail 'the relaying leader does not answer the controller'

cli_command() {
    cat "${tmp_dir}/describe-cluster.txt"
}
cat >"${tmp_dir}/describe-cluster.txt" <<'EOF'
ownership-forced-recovery-budget committed=1m 30s revision=2
node=node-1 ownership-forced-recovery-budget running=1m 30s revision=2
node=node-2 ownership-forced-recovery-budget running=1m 30s revision=2
node=node-3 ownership-forced-recovery-budget running=1m 30s revision=2
node=node-4 ownership-forced-recovery-budget running=1m 30s revision=2
EOF
interrupted_takeover_budget_installed "${tmp_dir}/budget.txt" \
    || fail 'a matching forced-recovery budget across all four nodes was not recognized'
sed 's/node=node-4.*revision=2/node=node-4 ownership-forced-recovery-budget running=5s revision=1/' \
    "${tmp_dir}/describe-cluster.txt" >"${tmp_dir}/describe-cluster.stale.txt"
mv "${tmp_dir}/describe-cluster.stale.txt" "${tmp_dir}/describe-cluster.txt"
! interrupted_takeover_budget_installed "${tmp_dir}/budget.txt" \
    || fail 'a stale fourth node counted as having installed the budget'

# --- Placement and recovery status parsing -------------------------------------------------------

cluster_status() {
    printf 'raft.current_leader: %s\nraft.lost_nodes: %s\n' "$1" "$2"
    printf -- '- domain=%s kind=%s name=%s owner=%s replicas=%s%s\n' \
        chaos_baseline relay chaos_records node-2 - '' \
        "${interrupted_takeover_domain}" deduplicator "${interrupted_takeover_deduplicator}" "$3" "$4" "${5:-}"
}
cli_command() {
    cat "${tmp_dir}/status.txt"
}
cluster_status node-2 '(none)' node-1 node-3 >"${tmp_dir}/status.txt"
interrupted_takeover_placed "${tmp_dir}/placed.txt" node-1 node-3 \
    || fail 'owner + replica placement was not recognized'
cluster_status node-2 'node-1 incarnation=7' node-4 node-3 ' transition_from=node-1 state_recovery=reset resets=deduplicator:missing_checkpoint' \
    >"${tmp_dir}/status.txt"
interrupted_takeover_placed "${tmp_dir}/placed.txt" node-4 \
    || fail 'destination takeover was not recognized'
interrupted_takeover_record_recovery "${tmp_dir}/placed.txt" "${tmp_dir}/takeover-reset.json"
jq -e '.state_recovery == "reset" and .resets == [{component: "deduplicator", cause: "missing_checkpoint"}]' \
    "${tmp_dir}/takeover-reset.json" >/dev/null \
    || fail 'a reset recovery outcome was not parsed from SHOW CLUSTER STATUS'
cluster_status node-2 'node-1 incarnation=7' node-4 node-3 ' transition_from=node-1 state_recovery=unverified' \
    >"${tmp_dir}/status.txt"
interrupted_takeover_placed "${tmp_dir}/placed.txt" node-4
interrupted_takeover_record_recovery "${tmp_dir}/placed.txt" "${tmp_dir}/takeover-ok.json"
jq -e '.state_recovery == "unverified" and .resets == []' "${tmp_dir}/takeover-ok.json" >/dev/null \
    || fail 'an unverified recovery outcome was not parsed cleanly'

# --- Cut exercise --------------------------------------------------------------------------------

scrape() {
    printf 'nervix_interconnect_bulk_bytes_total{class="bulk",direction="received"} %s\n' "$1"
    printf 'nervix_interconnect_connection_failures_total{class="bulk",reason="closed"} %s\n' "$2"
}
epoch_ms() {
    printf '1790000000000\n'
}
interrupted_takeover_state_bytes=5000
scrape 1000 2 >"${tmp_dir}/base.txt"
scrape 1600 2 >"${tmp_dir}/started.txt"
scrape 2000 3 >"${tmp_dir}/ended.txt"
: >"${case_dir}/cuts.ndjson"
interrupted_takeover_record_cut "${case_dir}" 1 "${tmp_dir}/base.txt" "${tmp_dir}/started.txt" "${tmp_dir}/ended.txt"
interrupted_takeover_exercised "${case_dir}" || fail 'a valid mid-takeover cut did not count'
: >"${case_dir}/cuts.ndjson"
scrape 2000 2 >"${tmp_dir}/no-close.txt"
interrupted_takeover_record_cut "${case_dir}" 1 "${tmp_dir}/base.txt" "${tmp_dir}/started.txt" "${tmp_dir}/no-close.txt"
! interrupted_takeover_exercised "${case_dir}" || fail 'a cut without a closed bulk connection counted'

# --- Verdict -------------------------------------------------------------------------------------

counters() {
    local labels='domain="chaos_takeover",ingestor="takeover_reader"'
    local outcome family
    for outcome in timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
    done
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" "$1"
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    for family in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_takeover",emitter="takeover_writer"} 0\n' "${family}"
    done
}
capture_all_metrics() {
    mkdir -p "$1"
    counters 0 >"$1/metrics-nervix-1.txt"
}
interrupted_takeover_negative_snapshot "${case_dir}" before
interrupted_takeover_negative_snapshot "${case_dir}" after

verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    cp "$2" "${case_dir}/takeover.json"
    interrupted_takeover_judge "${case_dir}" \
        || fail "the evidence could not be judged: $(cat "${case_dir}/delivery.txt")"
    cat "${case_dir}/verdict.json"
}

verdict "${tmp_dir}/passed.ndjson" "${tmp_dir}/takeover-ok.json" \
    | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null || fail 'the clean takeover did not pass'

jq -c 'select(.event_id | endswith("-again"))' "${tmp_dir}/again.ndjson" >"${tmp_dir}/second.ndjson"
cat "${tmp_dir}/passed.ndjson" "${tmp_dir}/second.ndjson" >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" "${tmp_dir}/takeover-reset.json" \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "takeover-reset", state_recovery: "reset", resets: [{component: "deduplicator", cause: "missing_checkpoint"}]},
        {name: "payments-forgotten", count: 6, payments: [1, 2, 3, 4, 5, 6]}]' >/dev/null \
    || fail 'a reset takeover with forgotten payments did not report both symptoms'

printf 'interrupted-takeover self-test passed\n'
