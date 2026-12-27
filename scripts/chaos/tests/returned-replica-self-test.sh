#!/usr/bin/env bash
set -euo pipefail

# Self-test of the returned-replica scenario: its option checks, its deployment, the part it gives
# each node, the place it requires of the parametrizer's partition, the records it sends, the order
# of its steps, and its strict verdict over a ledger that lost the readings of the branch the
# returned node never heard of. The rules it shares with the replaced-owner scenario belong to that
# one's self-test. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'returned-replica self-test failed: %s\n' "$*" >&2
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

grep -Fq 'returned-replica' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits returned-replica'
expect_setup_rejection 'returned-replica takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario returned-replica --image fixture --fault owner-pause
expect_setup_rejection 'one node has no other to replace the owner' 'returned-replica requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario returned-replica --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'returned-replica names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario returned-replica --image fixture \
    --expect-failure readings-lost,change-unfinished

# --- What the scenario runs with -----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
script_dir="${chaos_dir}"
run_id=run
# Read by the failure lines of the sourced functions.
# shellcheck disable=SC2034
scenario=returned-replica
# shellcheck disable=SC2034
node_names=(node-1 node-2 node-3)
node_hosts=(nervix-1 nervix-2 nervix-3)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../returned-replica-scenario.sh
source "${chaos_dir}/returned-replica-scenario.sh"

for step in first ahead beta completion; do
    branch_saves_fixture "${step}" "${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [range(1; 37)], beta: [range(1; 7)]}
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the steps do not send the records of the replaced-owner scenario'

# --- The nodes' parts ----------------------------------------------------------------------------

# The live branches each node counts, by host.
declare -A branches=()
capture_all_metrics() {
    local dir="$1"
    mkdir -p "${dir}"
    local host
    for host in "${node_hosts[@]}"; do
        : >"${dir}/metrics-${host}.txt"
        if [[ -n "${branches[${host}]:-}" ]]; then
            printf 'nervix_branches{domain="chaos_replaced",parametrizer="by_replaced_key",physical_node_id="node-%s"} %s\n' \
                "${host##*-}" "${branches[${host}]}" >"${dir}/metrics-${host}.txt"
        fi
    done
}
wait_for() {
    shift 2
    "$@"
}
# A failure ends the subshell a check runs in, with its category and cause as the output.
recovery_fail() {
    printf '%s: %s\n' "$1" "$2"
    exit 1
}

branches=([nervix-2]=1)
replaced_owner_choose_nodes "${tmp_dir}"
jq -e '. == {former_owner: "node-3", new_owner: "node-1", steady_node: "node-2"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail 'the owner of the partition is not the steady node'
[[ "${cli_host}" == nervix-2 ]] || fail 'the steady node does not answer the CLI'

branches=([nervix-1]=0 [nervix-2]=2)
(returned_replica_require_steady_partition "${tmp_dir}") >"${tmp_dir}/steady.txt" \
    || fail "a partition that stayed on the steady node is refused: $(cat "${tmp_dir}/steady.txt")"
branches=([nervix-3]=2)
(returned_replica_require_steady_partition "${tmp_dir}") >"${tmp_dir}/moved.txt" \
    && fail 'a partition that moved to the former owner passes'
grep -Fq 'observation: the partition is not on node-2 alone but on node-3' "${tmp_dir}/moved.txt" \
    || fail "the moved partition is not named: $(cat "${tmp_dir}/moved.txt")"
branches=([nervix-2]=2 [nervix-3]=2)
(returned_replica_require_steady_partition "${tmp_dir}") >"${tmp_dir}/two.txt" \
    && fail 'a partition two nodes own passes'

# --- The order of the steps ----------------------------------------------------------------------

# Each step writes its name in place of its work.
(
    recovery_traffic_startup() { printf 'traffic\n'; }
    branch_saves_install() { printf 'install\n'; }
    branch_saves_send() { printf 'send %s %s\n' "$2" "$3"; }
    replaced_owner_place() { printf 'place\n'; }
    replaced_owner_let_replica_follow() { printf 'follow\n'; }
    replaced_owner_replace() { printf 'replace\n'; }
    returned_replica_require_steady_partition() { printf 'steady\n'; }
    branch_saves_observe() { printf 'observe %s\n' "$2"; }
    replaced_owner_lose() {
        printf 'lose\n'
        printf '{}\n' >"$1/verdict.json"
    }
    recovery_final_boundary() { printf 'boundary\n'; }
    run_returned_replica
) >"${tmp_dir}/steps.txt"
diff - "${tmp_dir}/steps.txt" <<'EOF' || fail 'the steps are not made in their order'
traffic
install
send first 1
place
send ahead 11
follow
replace
follow
steady
observe returned
lose
boundary
EOF
[[ -s "${artifact_dir}/results/returned-replica-progress.json" ]] || fail 'the run leaves no progress record'

# --- The verdict ---------------------------------------------------------------------------------

mkdir -p "${tmp_dir}/case"
cp "${tmp_dir}/accepted.ndjson" "${tmp_dir}/case/accepted.ndjson"
jq -sc -f "${chaos_dir}/window-readings-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
# The verdict of the scenario over the OBSERVED results, whose ledgers the test writes in place of the
# broker's.
verdict() {
    local observed="$1"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/case/totals.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/case/lost.json"
    (
        branch_saves_read_readings() { :; }
        recovery_finding() { :; }
        branch_saves_judge_readings "${tmp_dir}/case"
    )
    cat "${tmp_dir}/case/verdict.json"
}

verdict "${tmp_dir}/expected.ndjson" | jq -e '
    . == {scenario: "returned-replica", verdict_file: "returned-replica/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'the exact ledger did not pass'

# The returned node took beta for a branch that had ended, and went on without its first two readings.
jq -c 'select(.event_id | test("^run-replaced-beta-[12]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | jq -sc -f "${chaos_dir}/window-readings-expected.jq" >"${tmp_dir}/dropped.ndjson"
verdict "${tmp_dir}/dropped.ndjson" | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-replaced-beta-1", "run-replaced-beta-2"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'

printf 'returned-replica self-test passed\n'
