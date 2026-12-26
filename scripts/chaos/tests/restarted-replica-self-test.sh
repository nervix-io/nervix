#!/usr/bin/env bash
set -euo pipefail

# Self-test of the restarted-replica scenario: its option checks, its deployment, its record
# generator, the part it gives each node, the answers it requires in the owner's log, the results it
# expects from the accepted readings, the step a source that waits for good is named with, and its
# strict verdict over synthetic ledgers. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'restarted-replica self-test failed: %s\n' "$*" >&2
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

grep -Fq 'restarted-replica' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits restarted-replica'
expect_setup_rejection 'restarted-replica takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-replica --image fixture --fault owner-crash
expect_setup_rejection "one node keeps no copy of another's state" 'restarted-replica requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-replica --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'restarted-replica names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-replica --image fixture \
    --expect-failure readings-lost,change-unfinished

# --- The deployment ------------------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.restarted-replica.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the restarted-replica overlay does not render'
jq -e '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment] as $nodes
    | ($nodes | length) == 3
    and all($nodes[]; (.RUST_LOG | split(",")) == ["nervix=info",
            "nervix_server::runtime::state_replication::checkpoint_announcement=debug"]
        and has("NERVIX_NODE_ID"))
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail "the overlay does not make every node log a replica's answers beside its own settings"

# --- The record generator ------------------------------------------------------------------------

steps=(first behind more completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-restarted-replica.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [range(1; 13)], beta: [range(1; 7)]}
    and (map(.event_id) | unique | length) == 18 and all(.value == .sequence)
    and .[0] == {event_id: "run-restarted-alpha-1", branch_name: "alpha", sequence: 1,
                 content: "reading 1 of alpha", value: 1}
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the steps do not send each branch its readings once and in order'
for step in first behind; do
    jq -e -s 'all(.branch_name == "alpha") and (last.sequence % 3) == 0' "${tmp_dir}/${step}.ndjson" >/dev/null \
        || fail "the ${step} step leaves a window of alpha open"
done
jq -e -s 'map([.branch_name, .sequence]) == [["alpha", 7], ["alpha", 8], ["beta", 1], ["beta", 2]]' \
    "${tmp_dir}/more.ndjson" >/dev/null || fail 'the more step does not leave a window of each branch open'
jq -e -s 'group_by(.branch_name) | length == 2 and all(length == 4)' "${tmp_dir}/completion.ndjson" >/dev/null \
    || fail 'the completion step does not complete a window that lost the two readings before it'

# --- The nodes' parts ----------------------------------------------------------------------------

(
    # The rules read metrics, one status and one log, which the test writes in place of the nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=restarted-replica
    node_names=(node-1 node-2 node-3)
    # shellcheck source=../restarted-replica-scenario.sh
    source "${chaos_dir}/restarted-replica-scenario.sh"
    # The leader and the live branches each node counts, by host. A baseline branch lives on every
    # node.
    leader=''
    declare -A branches=()
    cluster_settled_and_connected() {
        printf '%s\n' "${leader}" >"$1/leader.txt"
        # Reading every node's status leaves the CLI on another node.
        cli_host=nervix-1
    }
    capture_all_metrics() {
        local dir="$1"
        mkdir -p "${dir}"
        local node host
        for node in "${node_names[@]}"; do
            host="nervix-${node#node-}"
            {
                printf 'nervix_branches{domain="chaos_baseline",parametrizer="chaos_branch",physical_node_id="%s"} 3\n' \
                    "${node}"
                if [[ -n "${branches[${host}]:-}" ]]; then
                    printf 'nervix_branches{domain="chaos_restarted",parametrizer="by_restarted_key",physical_node_id="%s"} %s\n' \
                        "${node}" "${branches[${host}]}"
                fi
            } >"${dir}/metrics-${host}.txt"
        done
    }
    phase() {
        :
    }
    wait_for() {
        shift 2
        "$@"
    }
    # True when the nodes' parts are the three arguments, with LEADER as the leader.
    parts_are() {
        leader="$1"
        restarted_replica_choose_nodes "${tmp_dir}"
        jq -e --arg owner "$2" --arg replica "$3" \
            --arg steady "$1" '. == {owner: $owner, replica: $replica, steady_node: $steady}' \
            "${tmp_dir}/nodes.json" >/dev/null
    }

    branches=([nervix-1]=0 [nervix-3]=1)
    parts_are node-1 node-3 node-2 || fail 'the owner of the partition is not the owner'
    [[ "${cli_host}" == nervix-1 ]] || fail 'the leader does not answer the CLI'
    parts_are node-2 node-3 node-1 || fail 'the owner of the partition is not the owner beside another leader'
    [[ "${cli_host}" == nervix-2 ]] || fail 'the CLI stays on the node the status was read from'
    parts_are node-3 node-1 node-2 || fail 'a leader that owns the partition is not left alone'
    branches=()
    branch_saves_partition_owned "${tmp_dir}/metrics" && fail 'a partition nobody owns passes for an owned one'

    # --- The places of the window and the source ---------------------------------------------------

    # Where the window and the source run and which nodes keep their copies, as "OWNER REPLICAS".
    declare -A places=()
    cli_command() {
        [[ "$1" == 'SHOW CLUSTER STATUS;' ]] || return 1
        local name
        printf '%s\n' 'schedule:' \
            '- domain=chaos_restarted kind=relay name=restarted_input owner=node-1 replicas=-' \
            '- domain=chaos_baseline kind=window_processor name=restarted_window owner=node-1 replicas=-'
        for name in "${!places[@]}"; do
            printf -- '- domain=chaos_restarted kind=unit name=%s owner=%s replicas=%s transition_from=node-1\n' \
                "${name}" "${places[${name}]% *}" "${places[${name}]#* }"
        done
    }
    places=([restarted_window]='node-3 node-2' [restarted_kept]='node-3 node-2')
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 node-2 \
        || fail 'the window and the source on their planned nodes are not seen there'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 \
        || fail 'the owner alone does not count when no replica is asked for'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-2 node-3 \
        && fail 'an owner and a replica that changed places pass'
    places[restarted_kept]='node-3 node-1'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 node-2 \
        && fail 'a source copied to another node passes'
    places[restarted_kept]='node-3 -'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 node-2 \
        && fail 'a source without a copy passes for a copied one'
    places[restarted_kept]='node-2 node-3'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 && fail 'a source that runs elsewhere passes'
    unset 'places[restarted_kept]'
    restarted_replica_units_on "${tmp_dir}/status.txt" node-3 node-2 \
        && fail 'a source the status does not list passes'

    # --- The statements ----------------------------------------------------------------------------

    statements="${tmp_dir}/statements.txt"
    run_cli() {
        [[ "$1" == chaos_restarted ]] || return 1
        printf '%s\n' "$2" >>"${statements}"
    }
    : >"${statements}"
    branches=([nervix-3]=1)
    leader=node-1
    places=([restarted_window]='node-3 node-2' [restarted_kept]='node-3 node-2')
    restarted_replica_place "${tmp_dir}"
    diff - "${statements}" <<'RELOCATIONS' || fail 'the graph is not placed as the scenario says'
RELOCATE INGESTOR restarted_grouped, RELAY restarted_input, RELAY restarted_totals, RELAY restarted_passed, EMITTER restarted_totals_out, EMITTER restarted_passed_out ONTO NODE node-1 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR restarted_window, INGESTOR restarted_kept ONTO NODE node-2 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR restarted_window, INGESTOR restarted_kept ONTO NODE node-3 IGNORE PREFERENCES;
RELOCATIONS

    # --- The replica's answers ---------------------------------------------------------------------

    # A line of the owner's log: REPLICA said about the offers of NAME in DOMAIN whether it is READY.
    answer() {
        printf '2026-12-24T05:00:00.000000Z DEBUG nervix_server::runtime::state_replication::checkpoint_announcement: a replica switched whether it takes the offers of a runtime state replica=%s domain="%s" kind="%s" name="%s" ready=%s\n' \
            "$1" "$2" "$3" "$4" "$5"
    }
    # True when the owner's log of the lines on stdin shows both answers of the replica, node-2.
    declined() {
        cat >"${tmp_dir}/owner.log"
        restarted_replica_declined "${tmp_dir}/owner.log"
    }
    window_answer="$(answer node-2 chaos_restarted window_processor restarted_window false)"
    source_answer="$(answer node-2 chaos_restarted ingestor restarted_kept false)"
    declined <<<"${window_answer}"$'\n'"${source_answer}" || fail "the replica's two answers are not seen"
    declined <<<"${window_answer}" && fail 'the answer for the window alone passes for both'
    declined <<<"${source_answer}" && fail 'the answer for the source alone passes for both'
    declined <<<"${window_answer}"$'\n'"$(answer node-2 chaos_restarted ingestor restarted_kept true)" \
        && fail 'a replica that takes the offers passes for one that refused them'
    declined <<<"${window_answer}"$'\n'"$(answer node-1 chaos_restarted ingestor restarted_kept false)" \
        && fail "another node's answer passes for the replica's"
    declined <<<"${window_answer}"$'\n'"$(answer node-2 chaos_baseline ingestor restarted_kept false)" \
        && fail 'an answer about another domain passes'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 6
    and (map(select(.branch_name == "alpha") | [.sequence, .total]) == [[3, 6], [6, 15], [9, 24], [12, 33]])
    and (map(select(.branch_name == "beta") | [.sequence, .total]) == [[3, 6], [6, 15]])
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'the expected results are not three readings at a time'
sent=0
for step in "${steps[@]}"; do
    cat "${tmp_dir}/${step}.ndjson" >>"${tmp_dir}/so-far.ndjson"
    sent="${sent} $(results <"${tmp_dir}/so-far.ndjson" | wc -l)"
done
[[ "${sent}" == '0 1 2 2 6' ]] || fail "the steps make ${sent#0 } results, not the ones the run waits for"

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED window results, the readings the second source PASSED on and the
# STEPS whose readings it passed on in time.
verdict() {
    local observed="$1"
    local passed="$2"
    local steps_file="$3"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${passed}" --result "${tmp_dir}/delivery.json" \
        --source "kept=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-strict-delivery could not judge ${passed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n -L "${chaos_dir}" --slurpfile totals "${tmp_dir}/ledger.json" --slurpfile lost "${tmp_dir}/lost.json" \
        --slurpfile steps "${steps_file}" --slurpfile delivery "${tmp_dir}/delivery.json" \
        -f "${chaos_dir}/verify-restarted-replica.jq"
}

jq -nc '{step: ("first", "more", "completion"), delivered: true}' >"${tmp_dir}/in-time.ndjson"
verdict "${tmp_dir}/expected.ndjson" "${tmp_dir}/accepted.ndjson" "${tmp_dir}/in-time.ndjson" | jq -e '
    . == {scenario: "restarted-replica", verdict_file: "restarted-replica/verdict.json", verdict: "pass",
          symptoms: []}
' >/dev/null || fail 'the exact ledgers did not pass'

# The replica took over without the readings of the step more, and the source had waited for good
# since the first of them.
jq -c 'select(.event_id | test("^run-restarted-(alpha-[78]|beta-[12])$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/started-behind.ndjson"
[[ "$(wc -l <"${tmp_dir}/started-behind.ndjson")" -ge 4 ]] \
    || fail 'windows that lost two readings do not complete with those of the completion step'
jq -c 'if .step == "more" then .delivered = false else . end' "${tmp_dir}/in-time.ndjson" >"${tmp_dir}/stalled.ndjson"
{ cat "${tmp_dir}/accepted.ndjson"; sed -n 7p "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/passed-twice.ndjson"
verdict "${tmp_dir}/started-behind.ndjson" "${tmp_dir}/passed-twice.ndjson" "${tmp_dir}/stalled.ndjson" \
    >"${tmp_dir}/verdict.json"
jq -e '
    .verdict == "fail" and (.symptoms | map(.name))
        == ["window-results", "readings-lost", "records-stalled", "duplicate-records"]
    and .symptoms[1].readings == ["run-restarted-alpha-7", "run-restarted-alpha-8",
                                  "run-restarted-beta-1", "run-restarted-beta-2"]
    and .symptoms[2] == {name: "records-stalled", step: "more"}
' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "a replica the owner offered nothing more is not named as it is: $(cat "${tmp_dir}/verdict.json")"

# True when the verdict over the exact window results names SYMPTOM alone for the readings PASSED on.
names_only() {
    verdict "${tmp_dir}/expected.ndjson" "$1" "${tmp_dir}/in-time.ndjson" \
        | jq -e --arg symptom "$2" '.verdict == "fail" and (.symptoms | map(.name)) == [$symptom]' >/dev/null
}
names_only "${tmp_dir}/passed-twice.ndjson" duplicate-records || fail 'a reading passed on twice is not named'
sed 7d "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/passed-short.ndjson"
names_only "${tmp_dir}/passed-short.ndjson" missing-records || fail 'a reading never passed on is not named'
jq -c 'if .event_id == "run-restarted-beta-2" then .content = "another" else . end' "${tmp_dir}/accepted.ndjson" \
    >"${tmp_dir}/passed-changed.ndjson"
names_only "${tmp_dir}/passed-changed.ndjson" changed-records || fail 'a reading passed on changed is not named'
{ cat "${tmp_dir}/accepted.ndjson"; jq -c 'select(.event_id == "run-restarted-beta-2") | .event_id = "other"' \
    "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/passed-other.ndjson"
names_only "${tmp_dir}/passed-other.ndjson" unexpected-records || fail 'a reading nobody sent is not named'
verdict "${tmp_dir}/expected.ndjson" "${tmp_dir}/accepted.ndjson" "${tmp_dir}/stalled.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "records-stalled", step: "more"}]' >/dev/null \
    || fail 'a step the source passed on too late is not named alone'

printf 'restarted-replica self-test passed\n'
