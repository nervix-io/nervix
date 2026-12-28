#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-owner scenario: its option checks, its deployment, its record generator,
# the part it gives each node, the statements that place its graph, the nodes it finds the window and
# the group on, the link it slows, what it reads of a stopped node's report, the results it expects
# from the accepted readings, and its strict verdict over synthetic ledgers. Every check runs without a
# container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-owner self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stopped-owner' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stopped-owner'
expect_setup_rejection 'stopped-owner takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-owner --image fixture --fault owner-crash
expect_setup_rejection 'one node has no other to move its units to' 'stopped-owner requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-owner --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-owner names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-owner --image fixture \
    --expect-failure stop-disrupted,change-unfinished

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
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.stopped-owner.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the stopped-owner overlay does not render'
jq -e '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment] as $nodes
    | ($nodes | length) == 3
    and all($nodes[]; .NERVIX_SHUTDOWN_TIMEOUT == "30s" and has("NERVIX_NODE_ID")
        and (.RUST_LOG | split(",")) == ["nervix=info", "nervix_server::application::runtime_admission=warn"])
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail 'the overlay does not shorten the shutdown timeout and quieten the revisions of every node'

# --- The record generator ------------------------------------------------------------------------

for step in load completion; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-stopped-owner.jq" \
        >"${tmp_dir}/${step}.ndjson"
done
jq -e -s '
    (map(.event_id) | unique | length) == length and all(.value == .sequence)
    and .[0] == {event_id: "run-stopped-a-1", branch_name: "a", sequence: 1, value: 1}
    and (group_by(.branch_name) | map(.[0].branch_name) == ["a", "b", "c", "d", "e", "f", "g", "h"]
        and all(map(.sequence) == [range(1; length + 1)]))
' "${tmp_dir}/load.ndjson" >/dev/null || fail 'the load does not send each branch its readings once and in order'
# Wherever the load ends once all branches have begun, some of their windows are open.
jq -e -s '
    . as $load | range(24; 80) as $sent
    | $load[:$sent] | group_by(.branch_name) | length == 8 and any(length % 3 != 0)
' "${tmp_dir}/load.ndjson" | jq -e -s 'length == 56 and all' >/dev/null \
    || fail 'the load leaves no window open at some moment'
jq -e -s --slurpfile load "${tmp_dir}/load.ndjson" '
    (group_by(.branch_name) | length == 8 and all(length == 3))
    and (map(.sequence) | min) > ($load | map(.sequence) | max)
' "${tmp_dir}/completion.ndjson" >/dev/null \
    || fail 'the completion step does not send every branch three readings after those of the load'

# --- The nodes' parts ----------------------------------------------------------------------------

(
    # The rules read one status and the report of a stopped node, which the test writes in place of
    # the nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=stopped-owner
    node_names=(node-1 node-2 node-3)
    # shellcheck source=../stopped-owner-scenario.sh
    source "${chaos_dir}/stopped-owner-scenario.sh"
    leader=''
    cluster_settled_and_connected() {
        printf '%s\n' "${leader}" >"$1/leader.txt"
        # Reading every node's status leaves the CLI on another node.
        cli_host=nervix-1
    }
    wait_for() {
        shift 2
        "$@"
    }
    phase() {
        :
    }
    # True when the nodes' parts are the last two arguments, with the first as the leader.
    parts_are() {
        leader="$1"
        stopped_owner_choose_nodes "${tmp_dir}"
        jq -e --arg steady "$1" --arg stopped "$2" --arg replica "$3" \
            '. == {stopped_node: $stopped, replica_node: $replica, steady_node: $steady}' \
            "${tmp_dir}/nodes.json" >/dev/null
    }
    parts_are node-1 node-2 node-3 || fail 'the leader is not the steady node'
    [[ "${cli_host}" == nervix-1 ]] || fail 'the leader does not answer the CLI'
    parts_are node-2 node-1 node-3 || fail 'another leader is not the steady node'
    [[ "${cli_host}" == nervix-2 ]] || fail 'the CLI stays on the node the status was read from'

    # --- The places of the window and the group ----------------------------------------------------

    declare -A kinds=([stopped_window]=window_processor [stopped_first]=junction [stopped_between]=relay
        [stopped_second]=junction)
    # Where each graph node runs and which nodes keep its copies, as "OWNER REPLICAS".
    declare -A places=()
    # Puts the window and the group on OWNER with their copies on REPLICAS. The relay has no copy.
    all_on() {
        places=([stopped_window]="$1 $2" [stopped_first]="$1 $2" [stopped_between]="$1 -" [stopped_second]="$1 $2")
    }
    cli_command() {
        [[ "$1" == 'SHOW CLUSTER STATUS;' ]] || return 1
        local name
        printf '%s\n' 'schedule:' \
            '- domain=chaos_stopped kind=relay name=stopped_input owner=node-1 replicas=-' \
            '- domain=chaos_baseline kind=window_processor name=stopped_window owner=node-1 replicas=-'
        for name in "${!places[@]}"; do
            printf -- '- domain=chaos_stopped kind=%s name=%s owner=%s replicas=%s transition_from=node-1\n' \
                "${kinds[${name}]}" "${name}" "${places[${name}]% *}" "${places[${name}]#* }"
        done
    }
    status="${tmp_dir}/status.txt"
    all_on node-2 node-3
    stopped_owner_units_on "${status}" node-2 node-3 \
        || fail 'the window and the group on their planned nodes are not seen there'
    stopped_owner_units_on "${status}" node-3 node-2 && fail 'an owner and a replica that changed places pass'
    stopped_owner_units_on "${status}" 'node-1 node-3' && fail 'a node that is still to stop passes for another one'
    places[stopped_second]='node-2 -'
    stopped_owner_units_on "${status}" node-2 node-3 && fail 'a junction without a copy passes for a copied one'
    all_on node-2 node-3
    places[stopped_between]='node-1 -'
    stopped_owner_units_on "${status}" node-2 node-3 && fail 'a relay on another node passes for one with its group'
    all_on node-3 node-2
    places[stopped_window]='node-1 node-2'
    stopped_owner_units_on "${status}" 'node-1 node-3' || fail 'units on several other nodes are not seen there'
    # The group moved, but the window beside it did not.
    places[stopped_window]='node-2 node-3'
    stopped_owner_units_on "${status}" 'node-1 node-3' && fail 'a window left on the stopped node passes'
    places[stopped_window]='- -'
    stopped_owner_units_on "${status}" 'node-1 node-3' && fail 'a window no node runs passes'
    all_on node-3 node-2
    unset 'places[stopped_between]'
    stopped_owner_units_on "${status}" 'node-1 node-3' && fail 'a graph node the status does not list passes'

    # --- The statements ----------------------------------------------------------------------------

    statements="${tmp_dir}/statements.txt"
    run_cli() {
        [[ "$1" == chaos_stopped ]] || return 1
        printf '%s\n' "$2" >>"${statements}"
    }
    : >"${statements}"
    leader=node-1
    all_on node-2 node-3
    stopped_owner_place "${tmp_dir}"
    diff - "${statements}" <<'RELOCATIONS' || fail 'the graph is not placed as the scenario says'
RELOCATE INGESTOR stopped_ack, RELAY stopped_input, RELAY stopped_totals, RELAY stopped_results, EMITTER stopped_results_out ONTO NODE node-1 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR stopped_window, JUNCTION stopped_first, RELAY stopped_between, JUNCTION stopped_second ONTO NODE node-3 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR stopped_window, JUNCTION stopped_first, RELAY stopped_between, JUNCTION stopped_second ONTO NODE node-2 IGNORE PREFERENCES;
RELOCATIONS

    # --- The slow link -----------------------------------------------------------------------------

    # Only what the replica node sends to the stopped node is late, and by less than the second a node
    # waits for the answer to a health probe.
    # Read by the sourced function.
    # shellcheck disable=SC2034
    run_id=self-test
    node_address() {
        printf '10.213.7.1%s\n' "${1##*-}"
    }
    node_fault_netem_start() {
        [[ "$1" == "${tmp_dir}/link" ]] || return 1
        shift
        printf '%s\n' "$*" >"${tmp_dir}/link.txt"
    }
    stopped_owner_slow_link "${tmp_dir}"
    [[ "$(<"${tmp_dir}/link.txt")" \
        == 'self-test-slow-link nervix-3 node 10.213.7.12 600 delay 300ms delay --time 300 --jitter 0 --correlation 0' ]] \
        || fail "the delay is not on the replica node's link to the stopped node: $(<"${tmp_dir}/link.txt")"

    # --- The stopped node's report -----------------------------------------------------------------

    # What the scenario reads of a node whose moves ended as each argument says.
    moves_read() {
        local outcome
        {
            printf 'INFO nervix_server::application::shutdown: shutdown %s phase finished outcome=Completed\n' \
                admission save
            for outcome in "$@"; do
                printf 'INFO nervix_server::application::shutdown: shutdown move phase finished outcome=%s\n' \
                    "${outcome}"
            done
            printf 'INFO nervix_server::application::shutdown: shutdown terminal-teardown phase finished outcome=Completed\n'
        } >"${tmp_dir}/phase-outcomes.txt"
        stopped_owner_moves "${tmp_dir}/phase-outcomes.txt"
    }
    for outcome in Moved Disrupted NowhereToMove; do
        [[ "$(moves_read "${outcome}")" == "${outcome}" ]] || fail "moves that ended ${outcome} are not read as such"
    done
    moves_read >/dev/null && fail 'a node that reported nothing of its moves passes'
    moves_read Moved Disrupted >/dev/null && fail 'a node that reported two outcomes passes'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
# A run whose load the node's stop and a few more seconds cut off after forty readings.
{ head -40 "${tmp_dir}/load.ndjson"; cat "${tmp_dir}/completion.ndjson"; } >"${tmp_dir}/accepted.ndjson"
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
# The branch of the accepted readings that ends the load with two readings in its open window.
open_branch="$(head -40 "${tmp_dir}/load.ndjson" \
    | jq -rs 'group_by(.branch_name) | map(select(length % 3 == 2) | .[0].branch_name) | first')"
jq -e -s --slurpfile accepted "${tmp_dir}/accepted.ndjson" --arg branch "${open_branch}" '
    ($accepted | group_by(.branch_name) | map(length / 3 | floor) | add) as $complete
    | length == $complete and all(.samples == 3)
    and (map(select(.branch_name == $branch)) | map(.readings) | add)
        == ($accepted | map(select(.branch_name == $branch) | .event_id) | .[:(length / 3 | floor) * 3])
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the readings of the completion step do not complete the windows the load left open'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results of a node whose moves ended as MOVES says.
verdict() {
    local moves="$1"
    local observed="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n --arg moves "${moves}" '{node: "node-2", moves: $moves}' >"${tmp_dir}/stop.json"
    jq -n -L "${chaos_dir}" --slurpfile stop "${tmp_dir}/stop.json" --slurpfile totals "${tmp_dir}/ledger.json" \
        --slurpfile lost "${tmp_dir}/lost.json" -f "${chaos_dir}/verify-stopped-owner.jq"
}

verdict Moved "${tmp_dir}/expected.ndjson" | jq -e '
    . == {scenario: "stopped-owner", verdict_file: "stopped-owner/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'a node that moved everything and the exact ledger did not pass'
for moves in Disrupted NowhereToMove; do
    verdict "${moves}" "${tmp_dir}/expected.ndjson" | jq -e --arg moves "${moves}" '
        .verdict == "fail" and .symptoms == [{name: "stop-disrupted", moves: $moves}]
    ' >/dev/null || fail "moves that ended ${moves} are not a stop-disrupted symptom of their own"
done

# The replica node went on without the last two readings the open window had taken.
jq -c --arg branch "${open_branch}" --slurpfile load <(head -40 "${tmp_dir}/load.ndjson") '
    ($load | map(select(.branch_name == $branch) | .event_id) | .[-2:]) as $behind
    | select(.event_id | IN($behind[]) | not)
' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/kept.ndjson"
[[ "$(wc -l <"${tmp_dir}/kept.ndjson")" -eq $(($(wc -l <"${tmp_dir}/accepted.ndjson") - 2)) ]] \
    || fail 'the test does not take two readings away'
results <"${tmp_dir}/kept.ndjson" >"${tmp_dir}/went-on-behind.ndjson"
verdict Disrupted "${tmp_dir}/went-on-behind.ndjson" | jq -e --arg branch "${open_branch}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["stop-disrupted", "window-results", "readings-lost"]
    and (.symptoms[2].readings | length == 2 and all(startswith("run-stopped-\($branch)-")))
' >/dev/null || fail 'the readings the replica node never had are not named by window-results and readings-lost'

# True when the verdict over the OBSERVED results names window-results alone after a stop that moved
# everything.
results_only() {
    verdict Moved "$1" | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null
}
{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
results_only "${tmp_dir}/duplicate.ndjson" || fail 'a result produced twice is not a window-results symptom'
jq -c 'if input_line_number == 1 then .total += 1 else . end' "${tmp_dir}/expected.ndjson" >"${tmp_dir}/changed.ndjson"
results_only "${tmp_dir}/changed.ndjson" \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

printf 'stopped-owner self-test passed\n'
