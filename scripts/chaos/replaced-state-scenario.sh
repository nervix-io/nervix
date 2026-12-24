#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# replaced-state scenario: graph nodes whose state another one replaces while the domain runs, and
# the loss of their node after that, judged by strict result ledgers.
#
# The domain chaos_replaced_state installs fixtures/replaced-state.plexus: an acknowledged Kafka
# source whose readings reach four graph nodes, each with one state replica. The state of each is
# replaced in its own way:
#
#   reverted_window       its readings get a field and lose it again. The window sums three readings
#                         per branch
#   rekeyed_deduplicator  its key changes from a reading's id to a slot three readings share
#   rebound_inferencer    it is bound to another version of its model. It adds up a branch's readings
#   reset_guest           the state of its guest is reset. It counts a branch's readings
#
# The lost node runs these four and nothing else of the domain, the second node keeps their copies,
# and the steady node, which no fault touches, runs the rest and answers the CLI:
#
#   first       alpha and beta send three readings each, and their branches show which node owns the
#               parametrizer's partition. It is the steady node
#   place       the four move onto the node to lose, with their copies on the second node
#   placed      both branches send three readings, so the second node keeps the lists of branches and
#               every branch's state as they are before any change
#   add         the window's readings get a field, in their wire schema and their schema together
#   altered     both branches send three readings that carry the field, so the window's node ran the
#               changed schema
#   drop        the readings lose the field, so the window's schema is the first one again
#   returned    both branches send three readings, and the run holds while the second node follows
#   replace     the deduplicator gets its new key, the inferencer its other model version, and the
#               guest its new state
#   renewed     both branches send two readings. The source hears that they were processed, and the
#               run holds while the second node follows
#   loss        the node of the four is killed and stays away. The second node takes them over
#   completion  both branches send three readings
#
# Every one of these changes is meant to end a state, and the readings before it with that state.
# What the graph nodes made of the renewed readings when their node was lost, the second node must
# have. The completion readings show it: the first of them completes each window, two of them have a
# key the deduplicator met in a renewed reading, and each goes on with a sum and a count. The verdict
# is strict: every result is exactly what the accepted readings call for.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=replaced-state
branch_saves_domain=chaos_replaced_state
branch_saves_group=chaos_replaced_state
branch_saves_input_topic=chaos_state_readings
branch_saves_output_topic=chaos_state_totals
branch_saves_window=reverted_window
branch_saves_parametrizer=by_reading_key

# The results of the deduplicator, the inferencer and the guest.
replaced_state_results_topic=chaos_state_results
# The graph nodes the run loses, as RELOCATE names them.
replaced_state_nodes='WINDOW PROCESSOR reverted_window, DEDUPLICATOR rekeyed_deduplicator, INFERENCER rebound_inferencer, WASM PROCESSOR reset_guest'
replaced_state_outage_seconds=5
# How long the run lets the second node follow the four, which save their lists of branches and each
# branch's state every second. No public read shows what a copy holds, so the hold is the scenario's
# own step, never a product deadline.
replaced_state_follow_seconds=15
# External bounds, in seconds.
replaced_state_placement_bound=60
replaced_state_takeover_bound=120
replaced_state_return_bound=180
# The nodes' parts, set by replaced_state_choose_nodes, and the run's case directory, which the
# steps held inside the outage read.
replaced_state_lost=''
replaced_state_second=''
replaced_state_steady=''
replaced_state_dir=''

# Holds while the second node takes the newest list of branches and the newest state of each.
replaced_state_let_copy_follow() {
    sleep "${replaced_state_follow_seconds}"
}

# Uploads FILE of the suite's fixtures/KIND folder as the next version of RESOURCE, which must be
# VERSION.
replaced_state_upload() {
    local resource="$1"
    local kind="$2"
    local file="$3"
    local version="$4"
    local directory="${artifact_dir}/fixtures/${kind}"
    mkdir -p "$(dirname "${directory}/${file}")"
    cp "${script_dir}/fixtures/${kind}/${file}" "${directory}/${file}"
    chmod -R a+rX "${directory}"
    sha256sum "${directory}/${file}" >"${replaced_state_dir}/${resource}-${version}.sha256"
    compose run --rm --no-deps -v "${directory}:/chaos-resource:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${branch_saves_domain}" \
        --password "${CHAOS_PASSWORD}" --command "UPLOAD RESOURCE ${resource} VERSION '/chaos-resource';" \
        >"${replaced_state_dir}/${resource}-${version}.txt" 2>&1 || true
    grep -Fxq "uploaded resource version ${version}" "${replaced_state_dir}/${resource}-${version}.txt" \
        || recovery_fail setup "${file} was not uploaded as version ${version} of ${resource}; see replaced-state/${resource}-${version}.txt"
}

# Gives the new domain the inferencer's model, as two versions with the same content, and the guest.
replaced_state_upload_resources() {
    branch_saves_cli 'CREATE RESOURCE running_model;' >"${replaced_state_dir}/create-model.txt" 2>&1
    replaced_state_upload running_model onnx models/running_sum.onnx 1
    replaced_state_upload running_model onnx models/running_sum.onnx 2
    branch_saves_cli 'CREATE RESOURCE counter_guest;' >"${replaced_state_dir}/create-guest.txt" 2>&1
    replaced_state_upload counter_guest wasm processors/branch-counter.wat 1
}

# Gives every node its part: the owner of the parametrizer's partition is the steady node, so the
# loss takes the four graph nodes alone.
replaced_state_choose_nodes() {
    local case_dir="$1"
    wait_for 'the owner of the partition' "${replaced_state_placement_bound}" \
        branch_saves_partition_owned "${case_dir}/metrics-first" \
        || recovery_fail observation 'no single node counts the live branches of the parametrizer'
    replaced_state_steady="$(branch_saves_partition_nodes "${case_dir}/metrics-first")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${replaced_state_steady}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside the owner of the partition"
    replaced_state_second="${others[0]}"
    replaced_state_lost="${others[1]}"
    cli_host="$(branch_saves_host "${replaced_state_steady}")"
    jq -n --arg lost "${replaced_state_lost}" --arg second "${replaced_state_second}" \
        --arg steady "${replaced_state_steady}" \
        '{lost_node: $lost, second_node: $second, steady_node: $steady}' >"${case_dir}/nodes.json"
}

# True when SHOW CLUSTER STATUS reports that OWNER runs all four graph nodes and, when REPLICA is
# named, that exactly this node keeps their copies. FILE keeps the answer.
replaced_state_nodes_on() {
    local file="$1"
    local owner="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${branch_saves_domain}" --arg owner "${owner}" \
        --arg replica "${replica}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain)
         | select(.name | IN("reverted_window", "rekeyed_deduplicator", "rebound_inferencer", "reset_guest"))]
        | length == 4 and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Waits until the lost node runs the four graph nodes and the second node keeps their copies. FILE
# keeps the status that shows it.
replaced_state_await_nodes() {
    local case_dir="$1"
    local file="$2"
    wait_for "the graph nodes on ${replaced_state_lost}, copied to ${replaced_state_second}" \
        "${replaced_state_placement_bound}" replaced_state_nodes_on "${case_dir}/${file}" \
        "${replaced_state_lost}" "${replaced_state_second}" \
        || recovery_fail product "the graph nodes are not on their planned nodes; see replaced-state/${file}"
}

# Puts the four graph nodes on the lost node with their copies on the second node, and everything
# else the readings pass on the steady node.
replaced_state_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    replaced_state_choose_nodes "${case_dir}"
    branch_saves_relocate "${case_dir}" place-steady "${replaced_state_steady}" \
        'INGESTOR readings_ack, RELAY reverted_input, RELAY kept_input, RELAY reverted_totals, RELAY rekeyed_readings, RELAY rebound_sums, RELAY chaos_counted, EMITTER reverted_totals_out, EMITTER rekeyed_readings_out, EMITTER rebound_sums_out, EMITTER chaos_counted_out'
    # A planned move keeps the node it left as the first replica.
    branch_saves_relocate "${case_dir}" place-copies "${replaced_state_second}" "${replaced_state_nodes}"
    branch_saves_relocate "${case_dir}" place-nodes "${replaced_state_lost}" "${replaced_state_nodes}"
    replaced_state_await_nodes "${case_dir}" status-placed.txt
}

# Runs STATEMENT, a change of the running domain named STEP. CASE_DIR keeps its answer.
replaced_state_change() {
    local case_dir="$1"
    local step="$2"
    local statement="$3"
    branch_saves_phase "change ${step}"
    branch_saves_cli "${statement}" >"${case_dir}/change-${step}.txt" 2>&1 \
        || recovery_fail product "the change ${step} was refused; see replaced-state/change-${step}.txt"
}

# Makes CHANGE, named STEP, to the wire schema and the schema of the window's readings in one
# transaction, since their codec refuses a field that only one of them has.
replaced_state_change_schema() {
    local case_dir="$1"
    local step="$2"
    local change="$3"
    replaced_state_change "${case_dir}" "${step}" "BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire ${change};
ALTER SCHEMA reverted_reading ${change};
COMMIT;"
}

# Replaces the state of each graph node whose readings keep their schema.
replaced_state_replace() {
    local case_dir="$1"
    replaced_state_change "${case_dir}" key \
        'ALTER DEDUPLICATOR rekeyed_deduplicator SET DEDUPLICATE ON SCHEMA reading_slot SET slot = input.sequence % 3;'
    replaced_state_change "${case_dir}" model \
        'REBIND RESOURCE running_model TO VERSION 2 FOR INFERENCER rebound_inferencer;'
    replaced_state_change "${case_dir}" guest \
        'RESET WASM PROCESSOR reset_guest STATE FOR ALL BRANCHES;'
}

# Keeps what every graph node holds for each branch, as LABEL. The observation is evidence for the
# verdict's reader and never judged: a refused read is kept too.
replaced_state_observe() {
    local case_dir="$1"
    local label="$2"
    branch_saves_observe "${case_dir}" "${label}"
    branch_saves_cli 'SHOW DEDUPLICATOR rekeyed_deduplicator STATE keys LIMIT 100 FORMAT JSON;' \
        >"${case_dir}/deduplicator-state-${label}.txt" 2>&1 || true
    branch_saves_cli 'SHOW INFERENCER rebound_inferencer STATE state LIMIT 100 FORMAT JSON;' \
        >"${case_dir}/inferencer-state-${label}.txt" 2>&1 || true
    branch_saves_cli 'SHOW WASM PROCESSOR reset_guest STATE FOR ALL BRANCHES;' \
        >"${case_dir}/guest-state-${label}.txt" 2>&1 || true
}

# Judges every result of the run into CASE_DIR/verdict.json, and records each symptom as a finding.
replaced_state_judge() {
    local case_dir="$1"
    branch_saves_read_readings "${case_dir}"
    branch_saves_read_topic "${replaced_state_results_topic}" "${case_dir}/results.ndjson"
    jq -sc --slurpfile renewed "${artifact_dir}/fixtures/replaced-state-renewed.ndjson" \
        -f "${script_dir}/replaced-state-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected-results.ndjson"
    jq -n -L "${script_dir}" --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile lost "${case_dir}/lost.json" --slurpfile expected "${case_dir}/expected-results.ndjson" \
        --slurpfile observed "${case_dir}/results.ndjson" -f "${script_dir}/verify-replaced-state.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the replaced-state evidence'
    branch_saves_report "${case_dir}"
}

# While the node of the four is away: the second node takes them over and goes on, and the run is
# judged before the lost node starts again.
replaced_state_while_lost() {
    branch_saves_phase 'the second node takes over'
    wait_for "the graph nodes on ${replaced_state_second}" "${replaced_state_takeover_bound}" \
        replaced_state_nodes_on "${replaced_state_dir}/status-taken-over.txt" "${replaced_state_second}" \
        || recovery_fail product "the graph nodes did not fail over onto ${replaced_state_second}; see replaced-state/status-taken-over.txt"
    replaced_state_observe "${replaced_state_dir}" taken-over
    branch_saves_complete "${replaced_state_dir}" 10
    replaced_state_observe "${replaced_state_dir}" completed
    branch_saves_phase verdict
    failure_category=observation
    replaced_state_judge "${replaced_state_dir}"
    failure_category=product
}

# Kills the node of the four, and starts it again once the run is judged, so the run ends on a whole
# cluster.
replaced_state_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase "lose the graph nodes' node"
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${replaced_state_lost}")" \
        "${replaced_state_outage_seconds}" '' replaced_state_while_lost
    branch_saves_phase 'the lost node starts again'
    wait_for 'the whole cluster' "${replaced_state_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the lost node started again'
    node_fault_check_events "${loss_dir}"
}

run_replaced_state() {
    replaced_state_dir="${artifact_dir}/replaced-state"
    local case_dir="${replaced_state_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}" replaced_state_upload_resources

    branch_saves_send "${case_dir}" first 2
    replaced_state_place "${case_dir}"
    branch_saves_send "${case_dir}" placed 4
    replaced_state_let_copy_follow
    replaced_state_observe "${case_dir}" placed

    replaced_state_change_schema "${case_dir}" add 'ADD FIELD note STRING OPTIONAL'
    branch_saves_send "${case_dir}" altered 6
    replaced_state_change_schema "${case_dir}" drop 'DROP FIELD note'
    branch_saves_send "${case_dir}" returned 8
    replaced_state_let_copy_follow
    replaced_state_observe "${case_dir}" returned

    replaced_state_replace "${case_dir}"
    branch_saves_send "${case_dir}" renewed 8
    replaced_state_let_copy_follow
    # A graph node that moved after its change would have offered its state anew on its way.
    replaced_state_await_nodes "${case_dir}" status-renewed.txt
    replaced_state_observe "${case_dir}" renewed

    replaced_state_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/replaced-state-progress.json"
}
