#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# replaced-replica scenario: the loss of an owner that had restarted before its replica was replaced,
# judged by the exact results of a window.
#
# The cluster asks for one state replica and saves state every second. Every node has one part for
# the whole run:
#
#   owner   a follower that runs both graphs until it is killed and recorded lost
#   former  the other follower, the first replica, which is recorded lost and replaced
#   spare   the leader, which becomes the replica in its place and never restarts
#
# Two domains install fixtures/replaced-replica.plexus over the same input, and only the moment of
# their installation differs: a window that sums three readings per branch, fed by a consumer group.
#
#                             chaos_replaced                  chaos_replaced_control
#   CORDON of the spare       keeps it out of the placement
#   installation              its replica is the former       does not exist yet
#   first two readings        are saved on both nodes
#   restart of the owner      it keeps its units and
#                             restores what it had saved
#   loss of the former        the spare becomes the replica   is installed with the spare as replica,
#                                                             and takes the readings from the topic
#   return of the former      two nodes remain after the loss, and it keeps no copy the cluster uses
#   loss of the owner         both domains recover on the spare
#   completion                the third, fourth and fifth reading of each branch
#
# Nothing reaches chaos_replaced between the restart of its owner and the loss. A record changes the
# list of branches the owner keeps, so the owner saves and offers the whole list again, and even a
# replica that never got the restored list catches up then.
#
# When the owner is killed, the spare has been the replica of both domains through more than five
# snapshot intervals, and both windows on the owner still hold both readings. So the recovered window
# must continue from them, and its result counts the first three readings.
#
# No source can hide what is lost: the group had committed both readings at the broker before the
# owner died, so none is read again. When the control loses or repeats something too, the restart of
# the owner is not the cause, and the run judges nothing.
#
# The verdict is strict: the results of a domain are exactly what the accepted readings produce, three
# at a time per branch. readings-lost names the readings a window passed over.

# The parts of the nodes, their runs and the placement come from surviving-copy, and the readings, the
# observations and the ledgers of a window from branch-saves.sh.
# shellcheck source=surviving-copy-scenario.sh
source "${script_dir}/surviving-copy-scenario.sh"
# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=replaced-replica
branch_saves_input_topic=chaos_replaced_input
branch_saves_window=replaced_window
branch_saves_parametrizer=by_replaced_key

replaced_replica_judged=chaos_replaced
replaced_replica_control=chaos_replaced_control
# The units each domain schedules: the ingestor, two relays, the window and the emitter.
surviving_copy_units_per_domain=5
# The first replica and the node that takes its place, chosen from the running cluster.
replaced_replica_former=""
replaced_replica_spare=""

# Gives every node its part from the cluster status kept in OUTPUT.txt, and records the parts in
# OUTPUT.json.
replaced_replica_choose_nodes() {
    local output="$1"
    surviving_copy_choose_nodes "${output}" || return 1
    replaced_replica_former="${surviving_copy_absent}"
    replaced_replica_spare="${surviving_copy_steady}"
    jq -n --arg owner "${surviving_copy_owner}" --arg former "${replaced_replica_former}" \
        --arg spare "${replaced_replica_spare}" \
        '{owner: $owner, former: $former, spare: $spare}' >"${output}.json"
}

# Points the shared steps at DOMAIN, whose source is a consumer group of its own and whose results go
# to a topic of its own.
replaced_replica_select() {
    branch_saves_domain="$1"
    branch_saves_group="$1_readings"
    branch_saves_output_topic="$1_totals"
}

# True once the cluster status, kept in OUTPUT.txt, lists exactly CORDONED as its cordoned nodes.
replaced_replica_cordoned() {
    local output="$1"
    local cordoned="$2"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    [[ "$(status_value "${output}.txt" raft.cordoned_nodes)" == "${cordoned}" ]]
}

# Sends STATEMENT, CORDON or UNCORDON, for the spare and waits until the cluster lists exactly
# CORDONED as its cordoned nodes.
replaced_replica_set_cordon() {
    local case_dir="$1"
    local statement="$2"
    local cordoned="$3"
    local label="${statement,,}"
    cli_command "${statement} NODE ${replaced_replica_spare};" >"${case_dir}/${label}-answer.txt" 2>&1 \
        || recovery_fail product "${statement} NODE ${replaced_replica_spare} was refused; see replaced-replica/${label}-answer.txt"
    wait_for "${cordoned} as the cordoned node" 30 replaced_replica_cordoned "${case_dir}/${label}" "${cordoned}" \
        || recovery_fail product "the cluster does not list ${cordoned} as its cordoned node; see replaced-replica/${label}.txt"
}

# Installs the graph in DOMAIN and starts it. The domain prefers the owner before the graph exists, so
# the first schedule already puts every unit there, the parametrizer's partition included. What the
# domain answers and produces is kept in CASE_DIR/DOMAIN.
replaced_replica_install() {
    local case_dir="$1"
    local domain="$2"
    local dir="${case_dir}/${domain}"
    local graph
    mkdir -p "${dir}"
    graph="$(<"${script_dir}/fixtures/replaced-replica.plexus")"
    graph="${graph//chaos_replaced_readings/${domain}_readings}"
    graph="${graph//chaos_replaced_totals/${domain}_totals}"
    printf '%s\n' "${graph}" >"${artifact_dir}/fixtures/replaced-replica-${domain}.plexus"
    cli_command "CREATE UNPACED DOMAIN ${domain};" >"${dir}/create.txt" 2>&1
    run_cli "${domain}" "CREATE PLACEMENT replaced_on_owner DOMAIN WIDE
        PREFER NODES WHERE node.name = '${surviving_copy_owner}';" >"${dir}/placement.txt" 2>&1
    run_cli "${domain}" "${graph}" >"${dir}/configure.txt" 2>&1
    run_cli "${domain}" 'START;' >"${dir}/start.txt" 2>&1
    surviving_copy_domains+=("${domain}")
}

# The names of the nodes the cluster status in FILE records lost, separated by commas, or "(none)".
replaced_replica_lost_nodes() {
    status_value "$1" raft.lost_nodes | sed 's/ incarnation=[^,]*//g; s/, /,/g'
}

# True while the owner runs every unit of every installed domain, REPLICA alone keeps the copies of
# their state, and exactly LOST, or "(none)", is recorded lost. The relays keep no state, so they
# have no replica. The owner also owns the partition of every domain's parametrizer, which decides on
# the branches: no statement reports its node, so it is read from the branches the owner counts for
# both of them. OUTPUT.txt and OUTPUT-metrics.txt keep what was read.
replaced_replica_in_place() {
    local output="$1"
    local replica="$2"
    local lost="$3"
    surviving_copy_units "${output}" || return 1
    [[ "$(replaced_replica_lost_nodes "${output}.txt")" == "${lost}" ]] || return 1
    jq -e --arg owner "${surviving_copy_owner}" --arg replica "${replica}" \
        --argjson units "$((surviving_copy_units_per_domain * ${#surviving_copy_domains[@]}))" '
        length == $units
        and all(.[]; .owner == $owner and .replicas == (if .kind == "relay" then "-" else $replica end))' \
        "${output}.json" >/dev/null || return 1
    node_metrics "$(surviving_copy_host "${surviving_copy_owner}")" "${output}-metrics.txt" || return 1
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        [[ "$(metric_value "${output}-metrics.txt" nervix_branches "domain=\"${domain}\"" \
            "parametrizer=\"${branch_saves_parametrizer}\"")" == 2 ]] || return 1
    done
}

replaced_replica_require_in_place() {
    local output="$1"
    local replica="$2"
    local when="$3"
    wait_for "${replica} as the only replica ${when}" 30 replaced_replica_in_place "${output}" "${replica}" '(none)' \
        || recovery_fail injection "${when}, ${surviving_copy_owner} did not own every unit and partition with ${replica} as the replica, or a node was recorded lost; see ${output#"${artifact_dir}/"}.txt"
}

# True once the window of every installed domain holds exactly the first two readings of each branch,
# read from its owner. The answers are kept as window-LABEL.
replaced_replica_windows_hold() {
    local case_dir="$1"
    local label="$2"
    local sent="${artifact_dir}/fixtures/${branch_saves_scenario}-first.ndjson"
    local domain answer
    for domain in "${surviving_copy_domains[@]}"; do
        answer="${case_dir}/${domain}/window-${label}"
        run_cli "${domain}" "SHOW WINDOW PROCESSOR ${branch_saves_window} STATE rows LIMIT 100 FORMAT JSON;" \
            "${answer}.stderr" >"${answer}.txt" || return 1
        sed -n '/^{/,$p' "${answer}.txt" | jq -se --slurpfile sent "${sent}" '
            length == 1 and .[0].outcome == "table" and .[0].continuation == null
            and (.[0] | (.columns | map(.scope == "state" and .name == "event_id") | index(true)) as $id
                 | [.frames[].rows[][$id].value] | sort) == ($sent | map(.event_id) | sort)' >/dev/null || return 1
    done
}

replaced_replica_require_windows() {
    local case_dir="$1"
    local label="$2"
    local when="$3"
    wait_for "every window with both readings of each branch ${when}" 60 \
        replaced_replica_windows_hold "${case_dir}" "${label}" \
        || recovery_fail product "the window of a domain did not hold exactly both readings of each branch ${when}; see replaced-replica/*/window-${label}.txt"
}

# True once every installed domain confirmed all readings sent so far at the broker and produced at
# least EXPECTED results.
replaced_replica_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        replaced_replica_select "${domain}"
        branch_saves_settled "${case_dir}/${domain}" "${step}" "${expected}" || return 1
    done
}

# Waits until every installed domain confirmed the first readings, and holds while the owner saves them
# and its replica takes the copies. No window is complete yet.
replaced_replica_await_saved() {
    local case_dir="$1"
    wait_for 'the first readings confirmed by every domain' "${branch_saves_settle_bound}" \
        replaced_replica_settled "${case_dir}" first 0 \
        || recovery_fail product 'a domain did not confirm the first readings; see replaced-replica/*/settle.ndjson'
    surviving_copy_hold "$(epoch_ms)"
}

# Kills NODE. DIR keeps the runs of all nodes from right before that.
replaced_replica_kill() {
    local dir="$1"
    local node="$2"
    mkdir -p "${dir}"
    branch_saves_phase "SIGKILL of ${node}"
    surviving_copy_runs "${dir}/runs-before" \
        || recovery_fail observation "the runs of the nodes could not be read before ${node} was killed"
    node_fault_kill_inject "${dir}" "${surviving_copy_outage_seconds}" '' "$(surviving_copy_host "${node}")"
}

# Starts NODE again, killed since DIR/runs-before, and requires that its kill and its start are the
# only node lifecycle events since then.
replaced_replica_return() {
    local dir="$1"
    local node="$2"
    local host
    host="$(surviving_copy_host "${node}")"
    branch_saves_phase "return of ${node}"
    node_fault_kill_restart "${dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node "${host}"
    wait_for "the cluster settled after the return of ${node}" "${surviving_copy_settle_bound}" \
        cluster_settled_and_connected "${dir}" \
        || recovery_fail product "the cluster did not settle after the return of ${node}"
    surviving_copy_use_steady_node
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:9 --expect die:137 --expect start)
    node_fault_check_events "${dir}"
    wait_for "${node} back as a later run" 60 \
        surviving_copy_only_restarted "${dir}/runs-before" "${dir}/runs-after" "${node}" '' \
        || recovery_fail injection "${node} did not return as a later run, or another node changed too; see ${dir#"${artifact_dir}/"}/runs-after.json"
}

# Requires that NODE, killed since DIR/runs-before, is the only node recorded lost and that no other
# node restarted. It reads the runs, so its caller waited until the cluster recorded the loss.
replaced_replica_require_loss() {
    local dir="$1"
    local node="$2"
    wait_for "only ${node} recorded lost" 60 \
        surviving_copy_only_restarted "${dir}/runs-before" "${dir}/runs-lost" '' "${node}" \
        || recovery_fail injection "the cluster did not record ${node} lost, or another node changed too; see ${dir#"${artifact_dir}/"}/runs-lost.json"
}

# Restarts the owner within the unavailability timeout, so it keeps its units as a later run and
# restores what it had saved.
replaced_replica_restart_owner() {
    local case_dir="$1"
    local dir="${case_dir}/owner-restart"
    replaced_replica_kill "${dir}" "${surviving_copy_owner}"
    node_fault_hold "${surviving_copy_outage_seconds}"
    replaced_replica_return "${dir}" "${surviving_copy_owner}"
    replaced_replica_require_in_place "${dir}/placement" "${replaced_replica_former}" 'after the restart of the owner'
    replaced_replica_require_windows "${case_dir}" restarted 'after the restart of the owner'
}

# Lets the cluster record the former replica lost and put the spare in its place, installs the control
# while the former is away, and brings the former back.
replaced_replica_replace() {
    local case_dir="$1"
    local dir="${case_dir}/replica-loss"
    mkdir -p "${dir}"
    cli_command "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = ${surviving_copy_loss_timeout};" \
        >"${dir}/loss-timeout.txt" 2>&1 \
        || recovery_fail setup 'the shorter unavailability timeout was refused; see replaced-replica/replica-loss/loss-timeout.txt'
    replaced_replica_kill "${dir}" "${replaced_replica_former}"
    wait_for "${replaced_replica_spare} as the replica in place of ${replaced_replica_former}" "${surviving_copy_settle_bound}" \
        replaced_replica_in_place "${dir}/placement" "${replaced_replica_spare}" "${replaced_replica_former}" \
        || recovery_fail injection "${replaced_replica_spare} did not become the replica in place of ${replaced_replica_former}; see replaced-replica/replica-loss/placement.txt"
    replaced_replica_require_loss "${dir}" "${replaced_replica_former}"

    branch_saves_phase 'install the control'
    replaced_replica_install "${case_dir}" "${replaced_replica_control}"
    replaced_replica_await_saved "${case_dir}"

    replaced_replica_return "${dir}" "${replaced_replica_former}"
}

# Kills the owner, and waits until the cluster recorded it lost and recovered both domains, their
# windows on the spare.
replaced_replica_lose_owner() {
    local case_dir="$1"
    local dir="${case_dir}/owner-loss"
    replaced_replica_kill "${dir}" "${surviving_copy_owner}"
    branch_saves_phase "failover from ${surviving_copy_owner}"
    wait_for 'both domains recovered on the other nodes' "${surviving_copy_settle_bound}" \
        surviving_copy_moved "${dir}/placement-after" \
        || recovery_fail product 'a unit of the lost owner did not move to another node'
    replaced_replica_require_loss "${dir}" "${surviving_copy_owner}"
    wait_for 'the other nodes agreeing on a leader' "${surviving_copy_settle_bound}" \
        survivors_settled "$(surviving_copy_host "${surviving_copy_owner}")" "${dir}" \
        || recovery_fail product 'the other nodes did not settle after the loss'
    surviving_copy_use_steady_node
    jq -e --arg spare "${replaced_replica_spare}" --arg window "${branch_saves_window}" \
        'all(.[] | select(.name == $window); .owner == $spare)' "${dir}/placement-after.json" >/dev/null \
        || recovery_fail injection "a window did not recover on its replica ${replaced_replica_spare}; see replaced-replica/owner-loss/placement-after.json"
}

# Sends the readings that complete the windows and waits until every domain confirmed them and
# produced one result for each branch. A window that lost a reading may produce fewer results, so an
# unsettled step is recorded and the run goes on to its verdict.
replaced_replica_complete() {
    local case_dir="$1"
    branch_saves_phase 'completion readings'
    branch_saves_produce completion
    wait_for 'the results of every domain' "${branch_saves_settle_bound}" \
        replaced_replica_settled "${case_dir}" completion 2 \
        || printf '{"step":"completion","settled":false}\n' >>"${case_dir}/unsettled.ndjson"
}

# Keeps what the window of every installed domain shows as evidence, named LABEL. It is never judged.
replaced_replica_observe() {
    local case_dir="$1"
    local label="$2"
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        replaced_replica_select "${domain}"
        branch_saves_observe "${case_dir}/${domain}" "${label}"
    done
}

# Judges what DOMAIN produced into RESULT.
replaced_replica_judge() {
    local case_dir="$1"
    local domain="$2"
    local result="$3"
    local dir="${case_dir}/${domain}"
    replaced_replica_select "${domain}"
    branch_saves_read_ledgers "${dir}" "${script_dir}/window-readings-expected.jq"
    jq -nc --slurpfile accepted "${dir}/accepted.ndjson" --slurpfile totals "${dir}/totals.ndjson" \
        -f "${script_dir}/window-readings-lost.jq" >"${dir}/lost.json" \
        || recovery_fail observation "the readings the window of ${domain} passed over could not be read"
    jq -n --arg domain "${domain}" --arg verdict_file "${result#"${artifact_dir}/"}" \
        --slurpfile totals "${dir}/totals.json" --slurpfile lost "${dir}/lost.json" \
        -f "${script_dir}/verify-replaced-replica.jq" >"${result}" \
        || recovery_fail observation "could not judge the evidence of ${domain}"
}

# Judges the control domain first, which decides whether the run can judge anything, and then
# chaos_replaced into CASE_DIR/verdict.json, recording each symptom as a finding.
replaced_replica_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    replaced_replica_judge "${case_dir}" "${replaced_replica_control}" "${case_dir}/control.json"
    jq -e '.verdict == "pass"' "${case_dir}/control.json" >/dev/null \
        || recovery_fail setup 'the control domain, installed after the owner had restarted, lost or repeated something too, so the run judges nothing; see replaced-replica/control.json'
    replaced_replica_judge "${case_dir}" "${replaced_replica_judged}" "${case_dir}/verdict.json"
    branch_saves_report "${case_dir}"
}

run_replaced_replica() {
    local case_dir="${artifact_dir}/replaced-replica"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    branch_saves_phase 'install the graph while the spare is cordoned'
    failure_category=product
    replaced_replica_choose_nodes "${case_dir}/nodes" \
        || recovery_fail observation 'the cluster reported no leader with two followers'
    replaced_replica_set_cordon "${case_dir}" CORDON "${replaced_replica_spare}"
    replaced_replica_install "${case_dir}" "${replaced_replica_judged}"
    replaced_replica_set_cordon "${case_dir}" UNCORDON '(none)'

    branch_saves_phase 'first readings'
    branch_saves_produce first
    replaced_replica_await_saved "${case_dir}"
    replaced_replica_require_in_place "${case_dir}/placement-first" "${replaced_replica_former}" 'with the first readings sent'

    replaced_replica_restart_owner "${case_dir}"
    replaced_replica_replace "${case_dir}"

    replaced_replica_require_in_place "${case_dir}/placement-before-loss" "${replaced_replica_spare}" 'before the loss of the owner'
    replaced_replica_require_windows "${case_dir}" before-loss 'before the loss of the owner'

    replaced_replica_lose_owner "${case_dir}"
    replaced_replica_observe "${case_dir}" recovered
    replaced_replica_complete "${case_dir}"
    replaced_replica_return "${case_dir}/owner-loss" "${surviving_copy_owner}"

    replaced_replica_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile control "${case_dir}/control.json" \
        --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/replaced-replica-progress.json"
}
