#!/usr/bin/env bash
set -euo pipefail

# Self-test of the long-catalog scenario: its option checks, its record generator, the part it
# gives each node, how it reads where the deduplicator and parametrizer run, and its strict verdict
# over synthetic ledgers and counters. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'long-catalog self-test failed: %s\n' "$*" >&2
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

grep -Fq 'long-catalog' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits long-catalog'
expect_setup_rejection 'one node cannot replace a replica' 'long-catalog requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario long-catalog --image fixture --nodes 1
expect_setup_rejection 'long-catalog takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario long-catalog --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'long-catalog names no symptom copy-abandoned' \
    "${chaos_dir}/run-baseline.sh" --scenario long-catalog --image fixture \
    --expect-failure branches-forgotten,copy-abandoned

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
scenario=long-catalog
script_dir="${chaos_dir}"
node_names=(node-1 node-2 node-3)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
# shellcheck source=../long-catalog-scenario.sh
source "${chaos_dir}/long-catalog-scenario.sh"
long_catalog_customers=6
long_catalog_sentinels=(1 6)

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
long_catalog_step_fixture first "${tmp_dir}/first.ndjson"
long_catalog_step_fixture again "${tmp_dir}/again.ndjson"
cat "${tmp_dir}/first.ndjson" "${tmp_dir}/again.ndjson" >"${case_dir}/accepted.ndjson"
jq -e -s 'map(.branch_name) == ["customer-0001","customer-0002","customer-0003","customer-0004","customer-0005","customer-0006"]
    and all(.[]; .sequence == 1)
    and .[0] == {event_id: "run-catalog-1-s1", branch_name: "customer-0001", sequence: 1, content: "payment 1 seq 1"}' \
    "${tmp_dir}/first.ndjson" >/dev/null \
    || fail 'the first step does not send every customer once at sequence 1'
jq -e -s 'length == 8
    and (.[0:6] | all(.[]; .sequence == 1 and (.event_id | endswith("-again"))))
    and (.[6:8] | map([.branch_name, .sequence]) == [["customer-0001", 2], ["customer-0006", 2]])' \
    "${tmp_dir}/again.ndjson" >/dev/null \
    || fail 'the second step does not repeat every customer before the sentinel payments'
jq -e -s '(map(.event_id) | unique | length) == 14' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'two payments share an event id'
jq -sc -f "${chaos_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -e -s 'length == 8' "${tmp_dir}/passed.ndjson" >/dev/null \
    || fail 'the expected output is not the 6 first payments plus 2 sentinels'

# --- The nodes' parts ----------------------------------------------------------------------------

printf 'raft.current_leader: node-2\n' >"${case_dir}/cluster-status.txt"
long_catalog_choose_nodes "${case_dir}"
jq -e '. == {replacement: "node-2", owner: "node-1", initial_replica: "node-3"}' \
    "${case_dir}/nodes.json" >/dev/null \
    || fail 'the leader is not chosen as the replacement replica'
[[ "${cli_host}" == nervix-2 ]] || fail 'the replacement leader does not answer the controller'
printf 'raft.current_leader: (none)\n' >"${case_dir}/cluster-status.txt"
(long_catalog_choose_nodes "${case_dir}") >"${tmp_dir}/leaderless.out" 2>&1 || true
grep -Fq "the cluster reports '(none)' as its leader" "${tmp_dir}/leaderless.out" \
    || fail 'a cluster without a leader got its parts'

# --- Placement checks ----------------------------------------------------------------------------

cluster_status() {
    printf 'raft.current_leader: node-2\nraft.lost_nodes: (none)\n'
    printf -- '- domain=%s kind=%s name=%s owner=%s replicas=%s\n' \
        "${long_catalog_domain}" deduplicator "${long_catalog_deduplicator}" "$1" "$2"
}
cli_command() {
    cat "${tmp_dir}/status.txt"
}
placed() {
    long_catalog_placed "${tmp_dir}/placed.txt" "$@"
}
cluster_status node-1 node-3 >"${tmp_dir}/status.txt"
placed node-1 node-3 || fail 'deduplicator on owner with initial replica was not recognized'
! placed node-1 node-2 || fail 'wrong replica matched'
cluster_status node-1 - >"${tmp_dir}/status.txt"
! placed node-1 node-2 || fail 'missing replica counted as copied'
cluster_status node-2 - >"${tmp_dir}/status.txt"
placed node-2 || fail 'promoted replacement owner was not recognized'

cat >"${tmp_dir}/status.txt" <<EOF
raft.current_leader: node-2
raft.cordoned_nodes: node-3
raft.lost_nodes: (none)
- node-1: addr=nervix-1:47395 generation=1 observation=healthy observation_age=100ms status=connected
- node-3: addr=nervix-3:47395 generation=2 observation=healthy observation_age=100ms status=connected
- domain=${long_catalog_domain} kind=deduplicator name=${long_catalog_deduplicator} owner=node-1 replicas=node-2
EOF
long_catalog_rejoined "${tmp_dir}/rejoined.txt" node-1 node-2 node-3 \
    || fail 'cordoned rejoin with connected peers was not recognized'
sed 's/raft.lost_nodes: (none)/raft.lost_nodes: node-3/' "${tmp_dir}/status.txt" >"${tmp_dir}/status-lost.txt"
mv "${tmp_dir}/status-lost.txt" "${tmp_dir}/status.txt"
! long_catalog_rejoined "${tmp_dir}/rejoined.txt" node-1 node-2 node-3 \
    || fail 'cluster with lost node counted as rejoined'

# --- Strict verdict ------------------------------------------------------------------------------

counters() {
    local labels='domain="chaos_long_catalog",ingestor="long_catalog_reader"'
    local outcome family
    for outcome in timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
    done
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" "$1"
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    for family in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_long_catalog",emitter="long_catalog_writer"} 0\n' "${family}"
    done
}
capture_all_metrics() {
    mkdir -p "$1"
    counters "${refused}" >"$1/metrics-nervix-1.txt"
}
refused=0
long_catalog_negative_snapshot "${case_dir}" before
long_catalog_negative_snapshot "${case_dir}" after

# Exact delivery passes.
cp "${tmp_dir}/passed.ndjson" "${case_dir}/delivered.ndjson"
long_catalog_judge "${case_dir}"
jq -e '.verdict == "pass" and .symptoms == []' "${case_dir}/verdict.json" >/dev/null \
    || fail "exact delivery did not pass: $(cat "${case_dir}/verdict.json")"

# Repeated payments passing after owner loss fail with branches-forgotten.
cp "${tmp_dir}/passed.ndjson" "${case_dir}/delivered.ndjson"
sed -n '4,6p' "${tmp_dir}/again.ndjson" >>"${case_dir}/delivered.ndjson"
long_catalog_judge "${case_dir}"
jq -e '.verdict == "fail"
    and ([.symptoms[].name] == ["branches-forgotten"])
    and .symptoms[0].count == 3
    and .symptoms[0].branches == ["customer-0004","customer-0005","customer-0006"]' \
    "${case_dir}/verdict.json" >/dev/null \
    || fail "forgotten branches were not reported: $(cat "${case_dir}/verdict.json")"

# Missing sentinel payment fails with missing-records.
head -n 7 "${tmp_dir}/passed.ndjson" >"${case_dir}/delivered.ndjson"
long_catalog_judge "${case_dir}"
jq -e '.verdict == "fail" and ([.symptoms[].name] == ["missing-records"])' \
    "${case_dir}/verdict.json" >/dev/null \
    || fail "missing payment was not reported: $(cat "${case_dir}/verdict.json")"

# Negative acknowledgement is reported.
refused=1
long_catalog_negative_snapshot "${case_dir}" after
cp "${tmp_dir}/passed.ndjson" "${case_dir}/delivered.ndjson"
long_catalog_judge "${case_dir}"
jq -e '.verdict == "fail" and ([.symptoms[].name] == ["negative-acknowledgements"])' \
    "${case_dir}/verdict.json" >/dev/null \
    || fail "negative acknowledgement was not reported: $(cat "${case_dir}/verdict.json")"

printf 'long-catalog self-test passed\n'
