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

# The graph, its input, its two domains, the readers and checks of what they hold, and the steps
# around the loss are those of surviving-copy.
# shellcheck source=surviving-copy-scenario.sh
source "${script_dir}/surviving-copy-scenario.sh"
surviving_copy_title='missing copy'

# How long the cluster has to make the copies it owes chaos_copies. The run goes on without them.
missing_copy_copies_bound=60
# Both nodes beside the owner, in name order.
missing_copy_others=()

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

# True while the owner runs every unit of chaos_copies and no node keeps a copy of its state.
missing_copy_without_copies() {
    local output="$1"
    surviving_copy_units "${output}" || return 1
    jq -e --arg owner "${surviving_copy_owner}" --argjson units "${surviving_copy_units_per_domain}" '
        length == $units and all(.[]; .owner == $owner and .replicas == "-")' "${output}.json" >/dev/null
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
    surviving_copy_set_cordons "${case_dir}" CORDON "$(IFS=,; printf '%s' "${missing_copy_others[*]}")" \
        "${missing_copy_others[@]}"
    surviving_copy_install "${case_dir}" "${surviving_copy_judged}"
    surviving_copy_send "${case_dir}" 1
    wait_for 'the graph on the owner without copies' 30 missing_copy_without_copies "${case_dir}/placement-cordoned" \
        || surviving_copy_fail injection "${surviving_copy_owner} did not run every unit without a copy elsewhere, so the run has nothing to judge; see missing-copy/placement-cordoned.txt"

    phase 'missing copy: install the control once both other nodes take copies again'
    surviving_copy_set_cordons "${case_dir}" UNCORDON '(none)' "${missing_copy_others[@]}"
    surviving_copy_install "${case_dir}" "${surviving_copy_control}"
    surviving_copy_await_rows "${case_dir}" 1
    surviving_copy_await_record "${case_dir}" 1
    surviving_copy_send "${case_dir}" 2
    missing_copy_await_copies "${case_dir}"

    surviving_copy_send "${case_dir}" 3
    surviving_copy_hold "$(epoch_ms)"
    wait_for 'the owner and the copies of the control in place' 30 \
        missing_copy_ready_for_loss "${case_dir}/placement-before-loss" \
        || surviving_copy_fail injection "${surviving_copy_owner} no longer ran every unit, the control lacked a copy, or a node was recorded lost; see missing-copy/placement-before-loss.txt"
    surviving_copy_require_partitions "${case_dir}/metrics-before-loss.txt"

    surviving_copy_lose_only_owner "${case_dir}"
    surviving_copy_read_recovered "${case_dir}"
    surviving_copy_return_owner "${case_dir}" "${surviving_copy_owner}"
    missing_copy_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile awaited "${case_dir}/copies-awaited.json" \
        --slurpfile control "${case_dir}/control.json" --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], copies_awaited: $awaited[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/missing-copy-progress.json"
}
