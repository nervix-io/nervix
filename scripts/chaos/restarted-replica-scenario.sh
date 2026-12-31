#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# restarted-replica scenario: a replica that can't take its owner's offers yet, says so, and is
# restarted before it can take that back, followed by the loss of the owner, judged by strict
# ledgers.
#
# The domain chaos_restarted installs fixtures/restarted-replica.plexus with one state replica. Two
# sources read the same Kafka topic. The first feeds a window that sums three readings per branch. The
# domain itself keeps the position of the second, which passes each reading on and takes the next one
# only once the replica has confirmed the position after it.
#
# The owner runs the window and the second source, and the replica keeps the copies of both. The
# steady node, which no fault touches, runs the rest and answers the CLI. It is the cluster's leader:
# a node that starts installs a schedule only once it has caught up with the leader, so a cut between
# the two alone holds the replica in the state this scenario is about. Its owner reaches it, and it
# doesn't know yet that it is meant to keep a copy:
#
#   first       alpha sends three readings
#   place       the window and the second source move onto the owner, with their copies on the replica
#   cut         everything the steady node sends to the replica is dropped
#   crash       the replica is killed and starts again behind the cut
#   behind      alpha sends three readings. The owner offers what they changed, and the replica
#               answers that it can't take the offers. The owner's log must show both answers
#   restart     the replica is killed and starts again, and the cut heals. The new run learns what it
#               is meant to keep and fetches the copies of that moment
#   more        alpha and beta, a new branch, send two readings each, and the run holds while the
#               replica follows
#   loss        the owner is killed and stays away. The replica takes both over
#   completion  alpha and beta send four readings each
#
# The cluster takes a node for lost only after ten minutes, so neither of the replica's short
# absences changes the schedule. The run lowers that to ten seconds before the loss.
#
# What the earlier run of the replica could not take says nothing about the next one. An owner that
# still holds it against the replica offers it nothing more: the second source waits for good for a
# position nobody confirms, and the replica takes the window over without the four readings of the
# step more. The verdict is strict: every window result is exactly what the accepted readings call
# for, and the second source passes every reading on, once, and in time.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=restarted-replica
branch_saves_domain=chaos_restarted
branch_saves_group=chaos_restarted
branch_saves_input_topic=chaos_restarted_input
branch_saves_output_topic=chaos_restarted_totals
branch_saves_window=restarted_window
branch_saves_parametrizer=by_restarted_key

# The source whose position the domain keeps, and the topic it passes the readings on to.
restarted_replica_source=restarted_kept
restarted_replica_passed_topic=chaos_restarted_passed
restarted_replica_outage_seconds=5
# How long a node may stay away before the cluster takes it for lost, once the replica is back.
restarted_replica_loss_timeout=10s
# How long the run lets the replica follow what the owner changed. No public read shows what a copy
# holds, so the hold is the scenario's own step, never a product deadline.
restarted_replica_follow_seconds=15
# External bounds, in seconds.
restarted_replica_settle_bound=60
restarted_replica_placement_bound=60
restarted_replica_answer_bound=60
restarted_replica_admission_bound=120
restarted_replica_takeover_bound=120
restarted_replica_return_bound=180
# The nodes' parts, set by restarted_replica_choose_nodes, and the run's case directory, which the
# steps held inside the outage read.
restarted_replica_owner=''
restarted_replica_replica=''
restarted_replica_steady=''
restarted_replica_dir=''

# Holds while the replica takes the newest copy of the window's branches and of the position.
restarted_replica_let_copy_follow() {
    sleep "${restarted_replica_follow_seconds}"
}

# Gives every node its part. The leader is the steady node. The owner is the one that owns the
# parametrizer's partition, unless the leader does, so the replica's restarts never take the
# partition away.
restarted_replica_choose_nodes() {
    local case_dir="$1"
    mkdir -p "${case_dir}/before"
    wait_for 'the settled cluster and its leader' "${restarted_replica_return_bound}" \
        cluster_settled_and_connected "${case_dir}/before" \
        || recovery_fail product 'the cluster did not settle before the first fault'
    restarted_replica_steady="$(<"${case_dir}/before/leader.txt")"
    wait_for 'the owner of the partition' "${restarted_replica_placement_bound}" \
        branch_saves_partition_owned "${case_dir}/metrics-first" \
        || recovery_fail observation 'no single node counts the live branch of the parametrizer'
    local others=()
    local node
    for node in "$(branch_saves_partition_nodes "${case_dir}/metrics-first")" "${node_names[@]}"; do
        if [[ "${node}" != "${restarted_replica_steady}" && " ${others[*]} " != *" ${node} "* ]]; then
            others+=("${node}")
        fi
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside its leader"
    restarted_replica_owner="${others[0]}"
    restarted_replica_replica="${others[1]}"
    cli_host="$(branch_saves_host "${restarted_replica_steady}")"
    jq -n --arg owner "${restarted_replica_owner}" --arg replica "${restarted_replica_replica}" \
        --arg steady "${restarted_replica_steady}" \
        '{owner: $owner, replica: $replica, steady_node: $steady}' >"${case_dir}/nodes.json"
}

# True when SHOW CLUSTER STATUS reports that OWNER runs the window and the second source and, when
# REPLICA is named, that exactly this node keeps their copies. FILE keeps the answer.
restarted_replica_units_on() {
    local file="$1"
    local owner="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${branch_saves_domain}" --arg owner "${owner}" \
        --arg replica "${replica}" --arg window "${branch_saves_window}" \
        --arg source "${restarted_replica_source}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and (.name == $window or .name == $source))]
        | length == 2 and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Waits until the owner runs the window and the second source and the replica keeps their copies. FILE
# keeps the status that shows it.
restarted_replica_await_units() {
    local case_dir="$1"
    local file="$2"
    wait_for "the window and the source on ${restarted_replica_owner}, copied to ${restarted_replica_replica}" \
        "${restarted_replica_placement_bound}" restarted_replica_units_on "${case_dir}/${file}" \
        "${restarted_replica_owner}" "${restarted_replica_replica}" \
        || recovery_fail product "the window and the source are not on their planned nodes; see restarted-replica/${file}"
}

# Puts the window and the second source on the owner with their copies on the replica, and everything
# else the readings pass on the steady node.
restarted_replica_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    restarted_replica_choose_nodes "${case_dir}"
    local units="WINDOW PROCESSOR ${branch_saves_window}, INGESTOR ${restarted_replica_source}"
    branch_saves_relocate "${case_dir}" place-steady "${restarted_replica_steady}" \
        'INGESTOR restarted_grouped, RELAY restarted_input, RELAY restarted_totals, RELAY restarted_passed, EMITTER restarted_totals_out, EMITTER restarted_passed_out'
    # A planned move keeps the node it left as the first replica.
    branch_saves_relocate "${case_dir}" place-copies "${restarted_replica_replica}" "${units}"
    branch_saves_relocate "${case_dir}" place-units "${restarted_replica_owner}" "${units}"
    restarted_replica_await_units "${case_dir}" status-placed.txt
}

# True once the second source has passed on every reading the topic holds. Appends each observation to
# CASE_DIR/settle-passed.ndjson.
restarted_replica_passed() {
    local case_dir="$1"
    local step="$2"
    local end passed
    end="$(topic_end_offset "${branch_saves_input_topic}")" || return 1
    passed="$(topic_end_offset "${restarted_replica_passed_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson passed "${passed}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, passed: $passed}' \
        >>"${case_dir}/settle-passed.ndjson"
    ((passed >= end))
}

# Waits until the second source has passed on the readings of STEP, and records in
# CASE_DIR/steps.ndjson whether it did. A source that waits for good is a finding of the verdict, so
# the run goes on.
restarted_replica_await_passed() {
    local case_dir="$1"
    local step="$2"
    local delivered=true
    wait_for "the second source passed on the readings of ${step}" "${restarted_replica_settle_bound}" \
        restarted_replica_passed "${case_dir}" "${step}" || delivered=false
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" \
        '{step: $step, delivered: $delivered}' >>"${case_dir}/steps.ndjson"
}

# Keeps what the window holds for each branch and how the second source stands, as LABEL.
restarted_replica_observe() {
    local case_dir="$1"
    local label="$2"
    branch_saves_observe "${case_dir}" "${label}"
    branch_saves_cli "DESCRIBE INGESTOR ${restarted_replica_source};" \
        >"${case_dir}/source-${label}.txt" 2>&1 || true
}

# Keeps the log NODE has written since SINCE in FILE.
restarted_replica_log() {
    local node="$1"
    local since="$2"
    local file="$3"
    local container_id
    container_id="$(owned_service_container "$(branch_saves_host "${node}")")" || return 1
    run_bounded 20 docker logs --since "${since}" "${container_id}" >"${file}" 2>&1
}

# True when FILE, a log of the owner, shows that the replica said it can't take the offers of the
# window and of the second source's position.
restarted_replica_declined() {
    local file="$1"
    local name
    for name in "${branch_saves_window}" "${restarted_replica_source}"; do
        grep -F 'a replica switched whether it takes the offers of a runtime state' "${file}" \
            | grep -Eq "replica=${restarted_replica_replica} domain=\"${branch_saves_domain}\" kind=\"[a-z_]+\" name=\"${name}\" ready=false" \
            || return 1
    done
}

# True once the owner's log since SINCE, kept in FILE, shows both of the replica's answers.
restarted_replica_refused_offers() {
    local since="$1"
    local file="$2"
    restarted_replica_log "${restarted_replica_owner}" "${since}" "${file}" \
        && restarted_replica_declined "${file}"
}

# True once the replica's log since SINCE, kept in FILE, reports that it caught up with the leader
# and may run what the schedule gives it.
restarted_replica_admitted() {
    local since="$1"
    local file="$2"
    restarted_replica_log "${restarted_replica_replica}" "${since}" "${file}" \
        && grep -Fq 'runtime execution admitted after linearizable consensus catch-up' "${file}"
}

# Kills the replica and starts it again behind the cut, where it answers on its listeners but reports
# itself unready. CASE_DIR keeps the evidence, and the time of the start in started-at.txt.
restarted_replica_crash() {
    local crash_dir="$1"
    local host
    host="$(branch_saves_host "${restarted_replica_replica}")"
    mkdir -p "${crash_dir}"
    node_fault_kill_inject "${crash_dir}" "${restarted_replica_outage_seconds}" '' "${host}"
    node_fault_hold "${restarted_replica_outage_seconds}"
    date -u +%Y-%m-%dT%H:%M:%S.%NZ >"${crash_dir}/started-at.txt"
    node_fault_kill_restart "${crash_dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node_listeners "${host}"
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:9 --expect die:137 --expect start)
}

# Cuts the replica off from the leader, restarts it there, and waits until it has told its owner that
# it can't take the offers of either state. A run without both answers proves nothing.
restarted_replica_refuse() {
    local case_dir="$1"
    local cut_dir="${case_dir}/cut"
    local crash_dir="${case_dir}/crash"
    mkdir -p "${cut_dir}"
    branch_saves_phase 'cut the replica off from the leader'
    verify_node_addresses
    # Neither side of a connection works without the packets of the other, so one direction is enough.
    plan_one_way "$(branch_saves_host "${restarted_replica_steady}")" \
        "$(branch_saves_host "${restarted_replica_replica}")" "${cut_dir}/plan.json"
    install_partition "${cut_dir}" 1
    failure_category=product
    branch_saves_phase 'crash the replica'
    restarted_replica_crash "${crash_dir}"
    branch_saves_send "${case_dir}" behind 2
    wait_for "${restarted_replica_replica} refused the offers of both states" \
        "${restarted_replica_answer_bound}" restarted_replica_refused_offers \
        "$(<"${crash_dir}/started-at.txt")" "${case_dir}/owner-refused.log" \
        || recovery_fail observation "${restarted_replica_owner} did not log that ${restarted_replica_replica} can't take the offers of both states; see restarted-replica/owner-refused.log"
    node_fault_check_events "${crash_dir}"
}

# Restarts the replica while its answer still stands, heals the cut, and waits until the new run has
# learned what it is meant to keep.
restarted_replica_return() {
    local case_dir="$1"
    local restart_dir="${case_dir}/restart"
    branch_saves_phase 'restart the replica'
    restarted_replica_crash "${restart_dir}"
    heal_partition "${case_dir}/cut" 1
    failure_category=product
    branch_saves_phase 'the replica returns'
    wait_for "${restarted_replica_replica} caught up with the leader" "${restarted_replica_admission_bound}" \
        restarted_replica_admitted "$(<"${restart_dir}/started-at.txt")" "${case_dir}/replica-returned.log" \
        || recovery_fail product "${restarted_replica_replica} was not admitted after the cut healed; see restarted-replica/replica-returned.log"
    mkdir -p "${restart_dir}/settled"
    wait_for 'the whole cluster' "${restarted_replica_return_bound}" \
        cluster_settled_and_connected "${restart_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the cut healed'
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${restarted_replica_steady}")"
    node_fault_check_events "${restart_dir}"
}

# True once every node runs the committed loss timeout. PREFIX names the evidence.
restarted_replica_loss_timeout_installed() {
    local prefix="$1"
    capture_cluster_parameters "${prefix}" "${node_names[@]}" 2>/dev/null || return 1
    jq -e --arg value "${restarted_replica_loss_timeout}" \
        '.committed["node-unavailability-timeout"] == $value' "${prefix}.json" >/dev/null
}

# Judges the window and the second source into CASE_DIR/verdict.json, and records each symptom as a
# finding.
restarted_replica_judge() {
    local case_dir="$1"
    branch_saves_read_readings "${case_dir}"
    branch_saves_read_topic "${restarted_replica_passed_topic}" "${case_dir}/passed.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/passed.ndjson" \
        --result "${case_dir}/delivery.json" --source "kept=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation 'the readings the second source passed on could not be verified'
    jq -n -L "${script_dir}" --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile lost "${case_dir}/lost.json" --slurpfile steps "${case_dir}/steps.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" \
        -f "${script_dir}/verify-restarted-replica.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the restarted-replica evidence'
    branch_saves_report "${case_dir}"
}

# While the owner is away: the replica takes the window and the second source over and goes on, and
# the run is judged before the owner starts again.
restarted_replica_while_lost() {
    branch_saves_phase 'the replica takes over'
    wait_for "the window and the source on ${restarted_replica_replica}" "${restarted_replica_takeover_bound}" \
        restarted_replica_units_on "${restarted_replica_dir}/status-taken-over.txt" "${restarted_replica_replica}" \
        || recovery_fail product "the window and the source did not fail over onto ${restarted_replica_replica}; see restarted-replica/status-taken-over.txt"
    restarted_replica_observe "${restarted_replica_dir}" taken-over
    branch_saves_complete "${restarted_replica_dir}" 6
    restarted_replica_await_passed "${restarted_replica_dir}" completion
    restarted_replica_observe "${restarted_replica_dir}" completed
    branch_saves_phase verdict
    failure_category=observation
    restarted_replica_judge "${restarted_replica_dir}"
    failure_category=product
}

# Kills the owner, and starts it again once the run is judged, so the run ends on a whole cluster.
restarted_replica_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase 'lose the owner'
    cli_command "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = ${restarted_replica_loss_timeout};" \
        >"${case_dir}/loss-timeout.txt" 2>&1 \
        || recovery_fail product 'ALTER CLUSTER SET of the loss timeout was refused; see restarted-replica/loss-timeout.txt'
    wait_for "the ${restarted_replica_loss_timeout} loss timeout on every node" 60 \
        restarted_replica_loss_timeout_installed "${case_dir}/loss-timeout" \
        || recovery_fail product 'the nodes did not install the loss timeout'
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${restarted_replica_owner}")" \
        "${restarted_replica_outage_seconds}" '' restarted_replica_while_lost
    branch_saves_phase 'the owner starts again'
    wait_for 'the whole cluster' "${restarted_replica_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the lost owner started again'
    node_fault_check_events "${loss_dir}"
}

run_restarted_replica() {
    restarted_replica_dir="${artifact_dir}/restarted-replica"
    local case_dir="${restarted_replica_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" first 1
    restarted_replica_await_passed "${case_dir}" first
    restarted_replica_place "${case_dir}"
    branch_saves_cli 'SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;' \
        >"${case_dir}/sync-first.txt" 2>&1 \
        || recovery_fail product 'the replica did not hold the first window and source position. See restarted-replica/sync-first.txt'

    restarted_replica_refuse "${case_dir}"
    restarted_replica_return "${case_dir}"
    # The restarted replica must learn about the earlier copy as part of admission.
    restarted_replica_let_copy_follow

    branch_saves_send "${case_dir}" more 2
    restarted_replica_await_passed "${case_dir}" more
    # Verify that regular offers resume after admission. SYNC could request a copy an owner
    # still withholding offers would never send on its own.
    restarted_replica_let_copy_follow
    # A copy that moved to another node in the meantime would have started anew there.
    restarted_replica_await_units "${case_dir}" status-more.txt
    restarted_replica_observe "${case_dir}" more

    restarted_replica_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/restarted-replica-progress.json"
}
