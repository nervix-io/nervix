#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# missing-copy scenario: the loss of an owner whose graph was installed while no other node could
# take copies of its state, judged by the copies the cluster made since then, by the rows the
# recovered relay shows and by a strict delivery ledger.
#
# The cluster asks for two state replicas and saves state every second. The owner is a follower that
# runs both graphs until it is killed and recorded lost. The others are the leader and the other
# follower, which never restart.
#
# Two domains install the graph of the surviving-copy scenario over the same input, and only the
# moment of their installation differs:
#
#                                   chaos_copies                 chaos_copies_control
#   CORDON of both others           no node may take a copy
#   installation, version 1         runs without copies          does not exist yet
#   UNCORDON of both others         must get both copies         is installed with both copies
#   version 2                       is sent to both domains
#   60 seconds at most              for the copies the cluster still owes
#   version 3                       is sent to both domains, and saved wherever they have a copy
#   loss of the owner               both domains recover on the others
#   record 4                        shows that both domains run again
#
# RUNTIME_STATE_REPLICA_COUNT says how many nodes besides its owner hold a replica of each piece of
# state. Once the cordons are gone, both others can hold one for chaos_copies as for the control, so
# a graph node that still lacks one when its owner dies has fewer copies than the cluster promises.
#
# No source can hide what is lost without a copy: the group had committed every profile at the
# broker before the owner died, so none is read again. The offsets of the other source are part of
# the state, so a recovery without them reads every record a second time. When the control loses or
# repeats something too, the moment of the installation is not the cause, and the run judges nothing.
#
# The verdict is strict: both copies of every graph node whose state it judges, every row complete
# and at its saved version, and every record delivered exactly once.

# The graph, its input, its two domains, and the readers and checks of what they hold are those of
# surviving-copy.
# shellcheck source=surviving-copy-scenario.sh
source "${script_dir}/surviving-copy-scenario.sh"

# How long the cluster has to make the copies it owes chaos_copies. The run goes on without them.
missing_copy_copies_bound=60
# Both nodes beside the owner, in name order.
missing_copy_others=()
# The moment the owner was killed, from which the lifecycle events of every node are judged.
missing_copy_since_ns=""

# Chooses the owner and the others from the running cluster and records them in OUTPUT.json.
missing_copy_choose_nodes() {
    local output="$1"
    surviving_copy_choose_nodes "${output}" || return 1
    mapfile -t missing_copy_others \
        < <(printf '%s\n' "${surviving_copy_absent}" "${surviving_copy_steady}" | sort)
    jq -n --arg owner "${surviving_copy_owner}" --arg leader "${surviving_copy_steady}" \
        '{owner: $owner, others: $ARGS.positional, leader: $leader}' \
        --args "${missing_copy_others[@]}" >"${output}.json"
}

# True once the cluster status, kept in OUTPUT.txt, lists exactly CORDONED as its cordoned nodes.
missing_copy_cordoned() {
    local output="$1"
    local cordoned="$2"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    [[ "$(status_value "${output}.txt" raft.cordoned_nodes)" == "${cordoned}" ]]
}

# Sends STATEMENT, CORDON or UNCORDON, for both others and waits until the cluster lists exactly
# CORDONED as its cordoned nodes.
missing_copy_set_cordons() {
    local case_dir="$1"
    local statement="$2"
    local cordoned="$3"
    local label="${statement,,}"
    local node
    for node in "${missing_copy_others[@]}"; do
        cli_command "${statement} NODE ${node};" >"${case_dir}/${label}-${node}.txt" 2>&1 \
            || surviving_copy_fail product "${statement} NODE ${node} was refused; see missing-copy/${label}-${node}.txt"
    done
    wait_for "${cordoned} as the cordoned nodes" 30 missing_copy_cordoned "${case_dir}/${label}" "${cordoned}" \
        || surviving_copy_fail product "the cluster does not list ${cordoned} as its cordoned nodes; see missing-copy/${label}.txt"
}

# True while the owner runs every unit of chaos_copies and no node keeps a copy of its state.
missing_copy_without_copies() {
    local output="$1"
    surviving_copy_units "${output}" || return 1
    jq -e --arg owner "${surviving_copy_owner}" --argjson units "${surviving_copy_units_per_domain}" '
        length == $units and all(.[]; .owner == $owner and .replicas == "-")' "${output}.json" >/dev/null
}

# Sends version VERSION and waits until every installed domain shows and delivered it.
missing_copy_send() {
    local case_dir="$1"
    local version="$2"
    phase "missing copy: version ${version}"
    surviving_copy_produce profiles "${version}"
    surviving_copy_await_rows "${case_dir}" "${version}"
    surviving_copy_produce record "${version}"
    surviving_copy_await_record "${case_dir}" "${version}"
}

# Gives the cluster its time to make the copies it owes chaos_copies, and records in
# copies-awaited.json whether it did. The run goes on either way, to what the loss then takes.
missing_copy_await_copies() {
    local case_dir="$1"
    local since_ms
    local in_place=true
    phase 'missing copy: the copies the cluster owes'
    since_ms="$(epoch_ms)"
    wait_for 'both copies of every domain' "${missing_copy_copies_bound}" \
        surviving_copy_in_place "${case_dir}/placement-awaited" || in_place=false
    jq -n --argjson in_place "${in_place}" --argjson waited_ms "$(($(epoch_ms) - since_ms))" \
        --argjson bound_seconds "${missing_copy_copies_bound}" \
        '{in_place: $in_place, waited_ms: $waited_ms, bound_seconds: $bound_seconds}' \
        >"${case_dir}/copies-awaited.json"
}

# True while the owner runs every unit of both domains, both others keep the copies of the control,
# and no node is recorded lost. OUTPUT.json also holds the copies of chaos_copies, which the verdict
# judges.
missing_copy_ready_for_loss() {
    local output="$1"
    surviving_copy_units "${output}" || return 1
    [[ "$(status_value "${output}.txt" raft.lost_nodes)" == '(none)' ]] || return 1
    jq -e --arg owner "${surviving_copy_owner}" --arg control "${surviving_copy_control}" \
        --argjson units "$((surviving_copy_units_per_domain * ${#surviving_copy_domains[@]}))" '
        length == $units and all(.[]; .owner == $owner)
        and all(.[] | select(.domain == $control and (.name == "copied_profiles" or .name == "record_reader"));
                (.replicas | split(",") | sort) == $ARGS.positional)' \
        "${output}.json" --args "${missing_copy_others[@]}" >/dev/null
}

# Kills the owner, and waits until the cluster recorded it lost and recovered both domains on the
# others.
missing_copy_lose_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/owner-loss"
    local owner_host
    owner_host="$(surviving_copy_host "${surviving_copy_owner}")"
    mkdir -p "${loss_dir}"

    phase "missing copy: SIGKILL of owner ${surviving_copy_owner}"
    surviving_copy_runs "${loss_dir}/runs-before" \
        || surviving_copy_fail observation 'the runs of the nodes could not be read before the loss'
    node_fault_kill_inject "${loss_dir}" "${surviving_copy_outage_seconds}" '' "${owner_host}"
    missing_copy_since_ns="${node_fault_since_ns}"
    wait_for 'every profile committed at the broker before the owner died' 60 \
        surviving_copy_profiles_committed "${case_dir}" \
        || surviving_copy_fail setup 'the owner died before it had committed every profile, so a source reads one again; see missing-copy/profiles-committed.ndjson'

    phase "missing copy: failover from ${surviving_copy_owner}"
    wait_for 'both domains recovered on the others' "${surviving_copy_settle_bound}" \
        surviving_copy_moved "${loss_dir}/placement-after" \
        || surviving_copy_fail product 'a unit of the lost owner did not move to another node'
    wait_for 'only the owner recorded lost' 60 surviving_copy_only_restarted \
        "${loss_dir}/runs-before" "${loss_dir}/runs-after" '' "${surviving_copy_owner}" \
        || surviving_copy_fail injection 'the cluster recorded another node lost, or a node restarted; see missing-copy/owner-loss/runs-after.json'
    wait_for 'the others agreeing on a leader' "${surviving_copy_settle_bound}" \
        survivors_settled "${owner_host}" "${loss_dir}" \
        || surviving_copy_fail product 'the others did not settle after the loss'
    surviving_copy_use_steady_node
}

# Starts the lost owner again and requires that its kill and its start are the only node lifecycle
# events since the loss.
missing_copy_return_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/owner-loss"
    local owner_host
    owner_host="$(surviving_copy_host "${surviving_copy_owner}")"
    phase "missing copy: return of ${surviving_copy_owner}"
    node_fault_kill_restart "${loss_dir}" "${owner_host}"
    wait_for "${owner_host} listeners restored" 120 probe_node "${owner_host}"
    wait_for 'the cluster settled after the owner returned' "${surviving_copy_settle_bound}" \
        cluster_settled_and_connected "${loss_dir}" \
        || surviving_copy_fail product 'the cluster did not settle after the lost owner returned'
    surviving_copy_use_steady_node
    docker_event_window "${missing_copy_since_ns}" "${loss_dir}/node-events.ndjson" --role node \
        || surviving_copy_fail controller 'the live Docker event recording does not cover the loss through the recovery'
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" \
            || surviving_copy_fail controller "the container of ${host} could not be found"
        jq -c --arg id "${container_id}" 'select(.Actor.ID == $id)' "${loss_dir}/node-events.ndjson" \
            >"${loss_dir}/node-events-${host}.ndjson"
        local planned=()
        if [[ "${host}" == "${owner_host}" ]]; then
            planned=(--target "${container_id}" --expect kill:9 --expect die:137 --expect start)
        fi
        "${script_dir}/verify-docker-events.sh" lifecycle --events "${loss_dir}/node-events-${host}.ndjson" \
            ${planned[@]+"${planned[@]}"} \
            || recovery_finding "${loss_dir}" "${host} had node lifecycle events other than the planned ones"
    done
}

# Judges into RESULT the copies DOMAIN had before the loss, what its relay shows since then and what
# it delivered. The verdict of the last two is that of surviving-copy, kept beside RESULT.
missing_copy_judge() {
    local case_dir="$1"
    local domain="$2"
    local result="$3"
    local contents="${result%.json}-contents.json"
    surviving_copy_judge "${case_dir}" "${domain}" "${contents}"
    jq -n --arg domain "${domain}" --arg verdict_file "${result#"${artifact_dir}/"}" \
        --slurpfile units "${case_dir}/placement-before-loss.json" --slurpfile contents "${contents}" \
        -f "${script_dir}/verify-missing-copy.jq" --args "${missing_copy_others[@]}" >"${result}" \
        || surviving_copy_fail observation "could not judge the copies of ${domain}"
}

# Judges the control domain first, which decides whether the run can judge anything, and then
# chaos_copies into CASE_DIR/verdict.json, recording each symptom as a finding.
missing_copy_verify() {
    local case_dir="$1"
    phase 'missing copy: verdict'
    failure_category=observation
    burst_load_accepted surviving-copy-record "${surviving_copy_records_topic}" "${case_dir}/accepted.ndjson" \
        || surviving_copy_fail observation 'the accepted-input ledger could not be read'
    missing_copy_judge "${case_dir}" "${surviving_copy_control}" "${case_dir}/control.json"
    jq -e '.verdict == "pass"' "${case_dir}/control.json" >/dev/null \
        || surviving_copy_fail setup 'the control domain, which had both copies from its start, lost or repeated something too, so the run judges nothing; see missing-copy/control.json'
    missing_copy_judge "${case_dir}" "${surviving_copy_judged}" "${case_dir}/verdict.json"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see missing-copy/verdict.json"
    done < <(jq -r '.symptoms[]
        | .name
          + (if .unit then " of \(.unit): \(.asked | join(" and ")) can each keep a copy, and \(if .copies == [] then "neither has one" else "only \(.copies | join(" and ")) has one" end)" else "" end)
          + (if .branch then " in branch \(.branch)" else "" end)
          + (if .saved_version then ": version \(.saved_version) was saved, and \(if .shown_version then "version \(.shown_version)" else "no row" end) is shown" else "" end)' \
        "${case_dir}/verdict.json")
}

run_missing_copy() {
    local case_dir="${artifact_dir}/missing-copy"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'missing copy: install the graph while no other node takes copies'
    failure_category=product
    missing_copy_choose_nodes "${case_dir}/nodes" \
        || surviving_copy_fail observation 'the cluster reported no leader with two followers'
    missing_copy_set_cordons "${case_dir}" CORDON "$(IFS=,; printf '%s' "${missing_copy_others[*]}")"
    surviving_copy_install "${case_dir}" "${surviving_copy_judged}"
    missing_copy_send "${case_dir}" 1
    wait_for 'the graph on the owner without copies' 30 missing_copy_without_copies "${case_dir}/placement-cordoned" \
        || surviving_copy_fail injection "${surviving_copy_owner} did not run every unit without a copy elsewhere, so the run has nothing to judge; see missing-copy/placement-cordoned.txt"

    phase 'missing copy: install the control once both other nodes take copies again'
    missing_copy_set_cordons "${case_dir}" UNCORDON '(none)'
    surviving_copy_install "${case_dir}" "${surviving_copy_control}"
    surviving_copy_await_rows "${case_dir}" 1
    surviving_copy_await_record "${case_dir}" 1
    missing_copy_send "${case_dir}" 2
    missing_copy_await_copies "${case_dir}"

    missing_copy_send "${case_dir}" 3
    surviving_copy_hold "$(epoch_ms)"
    wait_for 'the owner and the copies of the control in place' 30 \
        missing_copy_ready_for_loss "${case_dir}/placement-before-loss" \
        || surviving_copy_fail injection "${surviving_copy_owner} no longer ran every unit, the control lacked a copy, or a node was recorded lost; see missing-copy/placement-before-loss.txt"
    surviving_copy_require_partitions "${case_dir}/metrics-before-loss.txt"

    missing_copy_lose_owner "${case_dir}"

    phase 'missing copy: record 4'
    surviving_copy_produce record 4
    surviving_copy_await_record "${case_dir}" 4
    surviving_copy_await_readable "${case_dir}" 'after the recovery'
    surviving_copy_read_rows "${case_dir}" recovered \
        || surviving_copy_fail observation 'the rows of a recovered relay could not be read'

    missing_copy_return_owner "${case_dir}"
    missing_copy_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile awaited "${case_dir}/copies-awaited.json" \
        --slurpfile control "${case_dir}/control.json" --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], copies_awaited: $awaited[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/missing-copy-progress.json"
}
