#!/usr/bin/env bash
set -euo pipefail

# Self-test of the blocked-replica scenario: its option checks, record generator, expected recall
# derivation, node role assignment for every possible leader, status matching with two replicas, and
# strict verdict over synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'blocked-replica self-test failed: %s\n' "$*" >&2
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

grep -Eq '^blocked-replica ' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits blocked-replica'
expect_setup_rejection 'blocked-replica takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario blocked-replica --image fixture --fault owner-crash
expect_setup_rejection 'blocked-replica requires two replicas across three nodes' 'blocked-replica requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario blocked-replica --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'blocked-replica names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario blocked-replica --image fixture \
    --expect-failure stale-rows,change-unfinished

# --- Record generator and expected recalls -------------------------------------------------------

for step in first second third fourth recall; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-blocked-replica.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"

jq -e -s '
    length == 10
    and (map(.event_id) | unique | length) == 10
    and (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [1, 2, 3, 4, 0], beta: [1, 2, 3, 4, 0]}
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'generator did not produce 4 writes and 1 recall per branch'

jq -sc -f "${chaos_dir}/blocked-replica-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 2
    and (map({(.branch_name): .content}) | add)
        == {alpha: "run-blocked-alpha-4", beta: "run-blocked-beta-4"}
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'expected recalls did not name order 4 of each branch'

# --- Node roles, status matching and strict verdict ----------------------------------------------

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    run_id=run
    # shellcheck disable=SC2034
    scenario=blocked-replica
    node_names=(node-1 node-2 node-3)
    mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures" "${tmp_dir}/case"
    # shellcheck source=../blocked-replica-scenario.sh
    source "${chaos_dir}/blocked-replica-scenario.sh"

    phase() { :; }
    wait_for() { shift 2; "$@"; }
    recovery_finding() { printf '%s\n' "$2" >>"${tmp_dir}/findings.txt"; }

    leader=''
    cluster_settled_and_connected() {
        printf '%s\n' "${leader}" >"$1/leader.txt"
    }
    roles_are() {
        leader="$1"
        blocked_replica_choose_nodes "${tmp_dir}/case"
        jq -e --arg owner "$2" --arg blocked "$3" --arg healthy "$1" \
            '. == {owner: $owner, blocked_replica: $blocked, healthy_replica: $healthy}' \
            "${tmp_dir}/case/nodes.json" >/dev/null
    }
    roles_are node-1 node-3 node-2 || fail 'unexpected roles for leader node-1'
    [[ "${cli_host}" == nervix-1 ]] || fail 'cli_host did not point at leader node-1'
    roles_are node-2 node-3 node-1 || fail 'unexpected roles for leader node-2'
    [[ "${cli_host}" == nervix-2 ]] || fail 'cli_host did not point at leader node-2'
    roles_are node-3 node-2 node-1 || fail 'unexpected roles for leader node-3'
    [[ "${cli_host}" == nervix-3 ]] || fail 'cli_host did not point at leader node-3'

    cli_command() {
        [[ "$1" == 'SHOW CLUSTER STATUS;' ]] || return 1
        cat "${tmp_dir}/status.txt"
    }
    printf '%s\n' '- domain=chaos_blocked kind=relay name=blocked_latest owner=node-3 replicas=node-2,node-1' >"${tmp_dir}/status.txt"
    blocked_replica_units_on "${tmp_dir}/check.txt" node-3 'node-1,node-2' \
        || fail 'two replicas in reversed order did not match'
    blocked_replica_units_on "${tmp_dir}/check.txt" node-3 \
        || fail 'owner-only check did not match'
    ! blocked_replica_units_on "${tmp_dir}/check.txt" node-3 'node-1' \
        || fail 'missing replica matched'
    ! blocked_replica_units_on "${tmp_dir}/check.txt" node-2 'node-1,node-3' \
        || fail 'wrong owner matched'
    ! blocked_replica_taken_over "${tmp_dir}/check.txt" node-3 \
        || fail 'lost owner still owning matched as taken over'
    blocked_replica_taken_over "${tmp_dir}/check.txt" node-2 \
        || fail 'surviving owner did not match as taken over'

    cp "${tmp_dir}/accepted.ndjson" "${tmp_dir}/case/accepted.ndjson"
    verdict() {
        cp "$1" "${tmp_dir}/case/delivered.ndjson"
        printf '%s\n' "${waits[@]}" >"${tmp_dir}/case/waits.ndjson"
        : >"${tmp_dir}/findings.txt"
        blocked_replica_judge "${tmp_dir}/case"
        cat "${tmp_dir}/case/verdict.json"
    }
    waits=('{"step":"recall","reached":true}')
    verdict "${tmp_dir}/expected.ndjson" \
        | jq -e '.scenario == "blocked-replica" and .verdict == "pass" and .symptoms == []' >/dev/null \
        || fail 'exact recall ledger did not pass'
    [[ ! -s "${tmp_dir}/findings.txt" ]] || fail 'passing verdict recorded findings'

    # Defect symptom: healthy replica took over with order 1 instead of order 4.
    jq -c 'if .branch_name == "alpha" then .content = "run-blocked-alpha-1" else . end' \
        "${tmp_dir}/expected.ndjson" >"${tmp_dir}/stale.ndjson"
    verdict "${tmp_dir}/stale.ndjson" \
        | jq -e '.verdict == "fail"
            and (.symptoms | map(.name)) == ["stale-rows", "changed-records"]
            and .symptoms[0] == {name: "stale-rows", count: 1, branches: [{branch: "alpha", expected: "run-blocked-alpha-4", observed: "run-blocked-alpha-1"}]}' >/dev/null \
        || fail "stale recall verdict was $(cat "${tmp_dir}/case/verdict.json")"

    # Missing recall and stalled wait.
    sed 1d "${tmp_dir}/expected.ndjson" >"${tmp_dir}/missing.ndjson"
    waits=('{"step":"recall","reached":false}')
    verdict "${tmp_dir}/missing.ndjson" \
        | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["records-stalled", "missing-records"]' >/dev/null \
        || fail "missing recall verdict was $(cat "${tmp_dir}/case/verdict.json")"
)

printf 'blocked-replica self-test passed\n'
