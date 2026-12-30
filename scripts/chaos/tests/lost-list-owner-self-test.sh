#!/usr/bin/env bash
set -euo pipefail

# Self-test of the lost-list-owner scenario: its option checks, failover gate, maintenance hold,
# order of kill, statements, DROP NODE and rejoin, DELETE output parsing and strict verdict over
# synthetic evidence. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'lost-list-owner self-test failed: %s\n' "$*" >&2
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

grep -Fq 'lost-list-owner' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits lost-list-owner'
expect_setup_rejection 'lost-list-owner takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-list-owner --image fixture --fault owner-crash
expect_setup_rejection 'one node cannot lose a partition owner' 'lost-list-owner requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-list-owner --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'lost-list-owner names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-list-owner --image fixture \
    --expect-failure rows-left,readings-lost

# --- Failover gate -------------------------------------------------------------------------------

described_failover() {
    local owner4="$1"
    local lists="$2"
    local rows="$3"
    jq -n --arg owner4 "${owner4}" --arg lists "${lists}" --arg rows "${rows}" '
        def unit($kind; $counts): ($counts | split(" ") | map(tonumber)) as $counts | range(0; 5)
            | {kind: $kind, unit: ., claiming: 0, waiting: 0,
               owner: (if $kind == "relay" then "node-3" elif . < 4 then "node-1" else $owner4 end),
               held: (if . < 4 then $counts[.] else 0 end), claimed: (if . < 4 then 0 else $counts[.] end)};
        {partitions: 5, previous: 4, units: [unit("parametrizer"; $lists), unit("relay"; $rows)]}'
}

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=lost-list-owner
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../lost-list-owner-scenario.sh
    source "${chaos_dir}/lost-list-owner-scenario.sh"
    missed_move_former_node=node-1
    missed_move_new_node=node-2
    missed_move_window_node=node-3

    owner4='node-3'
    lists='0 0 0 1 0'
    rows='0 0 0 0 4'
    partition_moves_describe() {
        described_failover "${owner4}" "${lists}" "${rows}" >"$1.json"
    }
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        || fail 'valid missing-branch failover state was rejected'
    owner4='node-1'
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        || fail 'valid failover onto former_node was rejected'
    owner4='node-2'
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        && fail 'partition 4 still on lost new_node passed failover gate'
    owner4='node-3'
    lists='0 0 0 1 1'
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        && fail 'partition 4 already reconciled delta passed failover gate'
    lists='0 0 0 0 0'
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        && fail 'partition 3 missing delta passed failover gate'
    lists='0 0 0 1 0'
    rows='0 0 0 1 3'
    lost_list_owner_replaced "${tmp_dir}/replaced" \
        && fail 'relay missing delta in partition 4 passed failover gate'
    exit 0
) || exit 1

# --- Kill, statements, DROP NODE, rejoin and DELETE parsing --------------------------------------

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}/run"
    run_id='test-run'
    CHAOS_NETTOOLS_IMAGE='nettools:test'
    scenario=lost-list-owner
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    mkdir -p "${artifact_dir}/lost-list-owner/away" "${artifact_dir}/lost-list-owner/loss" "${artifact_dir}/results"
    # shellcheck source=../lost-list-owner-scenario.sh
    source "${chaos_dir}/lost-list-owner-scenario.sh"
    missed_move_former_node=node-1
    missed_move_new_node=node-2
    missed_move_window_node=node-3
    lost_list_owner_dir="${artifact_dir}/lost-list-owner"
    ledger="${tmp_dir}/steps.txt"

    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    branch_saves_phase() {
        printf 'phase %s\n' "$1" >>"${ledger}"
    }
    wait_for() {
        shift 2
        "$@"
    }
    branch_saves_set_interval() {
        printf 'interval %s\n' "$2" >>"${ledger}"
    }
    missed_move_on_link() {
        printf 'link %s %s\n' "$1" "$2" >>"${ledger}"
        return 0
    }
    run_bounded() {
        shift
        printf 'bounded %s %s\n' "$(basename "$1")" "$2" >>"${ledger}"
    }
    node_fault_empty_volume() {
        printf 'empty %s\n' "$2" >>"${ledger}"
    }
    lost_list_owner_replaced() {
        printf 'replaced\n' >>"${ledger}"
    }
    branch_saves_observe() {
        printf 'observe %s\n' "$2" >>"${ledger}"
    }
    missed_rows_read() {
        printf 'read %s\n' "$2" >>"${ledger}"
    }
    run_cli() {
        printf 'cli %s\n' "$2" >>"${ledger}"
        printf "deleted 4 rows of table 'record' of relay 'kept_rows' in 4 of 4 examined branches\n"
    }
    cli_command() {
        printf 'cluster %s\n' "$1" >>"${ledger}"
    }
    node_fault_kill() {
        printf 'kill %s\n' "$2" >>"${ledger}"
        "$5"
        printf 'restarted %s\n' "$2" >>"${ledger}"
    }
    cluster_settled_and_connected() {
        printf 'settled\n' >>"${ledger}"
    }
    node_fault_check_events() {
        printf 'events\n' >>"${ledger}"
    }

    lost_list_owner_verify_cut "${lost_list_owner_dir}"
    lost_list_owner_lose "${lost_list_owner_dir}"
    diff - "${ledger}" <<'STEPS' || fail 'verify-cut and lose steps did not run in order'
phase verify cut before kill
link node-2 installed_as_planned
phase lose node-2
kill nervix-2
phase heal network cut
bounded network-faults.sh heal
empty nervix-2
phase failover without delta
replaced
observe replaced
phase statements
read told
cli DELETE RELAY kept_rows MATERIALIZED STATE record;
observe deleted
read after-delete
phase drop node-2
cluster DROP NODE node-2;
restarted nervix-2
phase a new server joins
settled
events
interval 5s
STEPS
    jq -e '. == {finished: true, rows: 4}' "${lost_list_owner_dir}/delete.json" >/dev/null \
        || fail 'DELETE output was not parsed into delete.json'
    exit 0
) || exit 1

# --- Strict verdict ------------------------------------------------------------------------------

for step in first early late; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-missed-rows.jq" \
        | jq -c '.record'
done >"${tmp_dir}/accepted.ndjson"
jq -n --slurpfile readings "${tmp_dir}/accepted.ndjson" '
    {answered: true, rows: ($readings | group_by(.branch_name) | map(max_by(.sequence) | {branch_name, record: .}))}' \
    >"${tmp_dir}/all-rows.json"
jq -n '{answered: true, rows: []}' >"${tmp_dir}/no-rows.json"
jq -n --slurpfile all "${tmp_dir}/all-rows.json" \
    '{answered: true, rows: [$all[0].rows[] | select(.branch_name == "delta")]}' >"${tmp_dir}/delta-left.json"
jq -n '{finished: true, rows: 4}' >"${tmp_dir}/deleted-4.json"
jq -n '{finished: true, rows: 3}' >"${tmp_dir}/deleted-3.json"
jq -n '{finished: true}' >"${tmp_dir}/change-ok.json"
jq -n '{finished: false}' >"${tmp_dir}/change-open.json"

judge() {
    jq -n --slurpfile readings "${tmp_dir}/accepted.ndjson" --slurpfile told "$1" \
        --slurpfile left "$2" --slurpfile delete "$3" --slurpfile change "$4" \
        -f "${chaos_dir}/verify-lost-list-owner.jq"
}

judge "${tmp_dir}/all-rows.json" "${tmp_dir}/no-rows.json" "${tmp_dir}/deleted-4.json" "${tmp_dir}/change-ok.json" \
    | jq -e '. == {scenario: "lost-list-owner", verdict_file: "lost-list-owner/verdict.json", verdict: "pass", symptoms: []}' >/dev/null \
    || fail 'clean evidence did not pass'

judge "${tmp_dir}/all-rows.json" "${tmp_dir}/delta-left.json" "${tmp_dir}/deleted-3.json" "${tmp_dir}/change-ok.json" \
    | jq -e '.verdict == "fail" and ([.symptoms[].name] == ["rows-left", "report-differs"])
        and (.symptoms[0].branches == [{branch: "delta"}])
        and (.symptoms[1] == {name: "report-differs", deleted: 3, rows: 4})' >/dev/null \
    || fail 'the State Tables 12 defect symptom did not fail with rows-left delta and report-differs'

judge "${tmp_dir}/all-rows.json" "${tmp_dir}/no-rows.json" "${tmp_dir}/deleted-4.json" "${tmp_dir}/change-open.json" \
    | jq -e '.verdict == "fail" and ([.symptoms[].name] == ["change-unfinished"])' >/dev/null \
    || fail 'an unfinished partition change passed'

printf 'lost-list-owner self-test passed\n'
