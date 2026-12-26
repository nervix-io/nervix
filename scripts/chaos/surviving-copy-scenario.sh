#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# surviving-copy scenario: the loss of an owner whose two replicas hold copies of different ages,
# judged by the rows the recovered relay shows and by a strict delivery ledger.
#
# The cluster keeps two state replicas and saves state every second, so each version reaches the
# disks of all three nodes. Every node has one part for the whole run:
#
#   owner   a follower that runs the whole graph
#   absent  the other follower, a replica, which is down while the last version is sent
#   steady  the leader, a replica that never restarts and saves every version
#
# The domain chaos_copies installs fixtures/surviving-copy.plexus: a relay that keeps the last
# profile of each branch as its row, fed by a consumer group, and a source that keeps its offsets in
# the domain, whose records an emitter delivers. A version is one profile for each branch and one
# record:
#
#   version 1  is saved on all three nodes
#   restarts   the owner is killed and returns within the unavailability timeout, so it keeps its
#              units as a later run of the node; then the absent replica does the same
#   control    the domain chaos_copies_control installs the same graph over the same input
#   version 2  is saved on all three nodes
#   version 3  is sent once the absent replica was killed again, and saved on the other two nodes
#   loss       the owner is killed, the absent replica returns, and the owner is recorded lost
#   record 4   shows that both domains run again
#
# The recovery finds version 3 on the steady replica and version 2 on the absent one, and must
# continue from version 3. No source can hide a wrong choice: the group had committed every profile
# at the broker before the owner died, so none is read again. The offsets of the other source are
# part of the copies, so an older copy makes it read record 3 a second time.
#
# A copy names the run of the owner it was taken from, and a recovery compares the runs first. In
# chaos_copies the steady replica took its place before the owner restarted, and the absent one
# after it. The control domain was placed after both restarts, so its copies all name one run and
# only their age differs. The two domains share their input, nodes, faults and moments. When the
# control loses or repeats something too, the runs are not the cause: the steady replica had not
# saved version 3, or the recovery fails in every domain. The run then judges nothing.
#
# The verdict is strict: every row complete and at its saved version, and every record delivered
# exactly once.
#
# missing-copy and equal-copies source this file for the same graph over the same input, for the
# readers and checks of what it holds, and for the steps they share with this scenario.
# replaced-replica takes the parts of the nodes, their runs, the cordons and the placement from here.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=materialized-profile.sh
source "${script_dir}/materialized-profile.sh"

# What the run calls itself in its phases. Each scenario that sources this file sets its own.
surviving_copy_title='surviving copy'
# The placement rules every domain of the run gets beside the preference for its owner, one statement
# each. A scenario that sources this file can set its own.
surviving_copy_rules=()
surviving_copy_judged=chaos_copies
surviving_copy_control=chaos_copies_control
# The domains installed so far. Each reads both input topics, commits its profiles as the group
# DOMAIN_rows and delivers its records to the topic DOMAIN_output.
surviving_copy_domains=()
surviving_copy_profiles_topic=chaos_copies_profiles
surviving_copy_records_topic=chaos_copies_input
# The units each domain schedules: two relays, two ingestors and the emitter.
surviving_copy_units_per_domain=5
# Five snapshot intervals of one second, in which every node that runs saves what it holds.
surviving_copy_hold_ms=5000
surviving_copy_outage_seconds=5
surviving_copy_settle_bound=120
# The timeout that lets the cluster record the owner lost once the absent replica is back. The run
# starts with a longer one, so no planned outage counts as a loss.
surviving_copy_loss_timeout=10s
# The part of each node, chosen from the running cluster.
surviving_copy_owner=""
surviving_copy_absent=""
surviving_copy_steady=""
# The moment of the first kill that belongs to the loss, from which the node lifecycle events are
# judged.
surviving_copy_faults_since_ns=""

surviving_copy_fail() {
    recovery_fail "$@"
}

surviving_copy_host() {
    printf 'nervix-%s\n' "${1##*-}"
}

# PATH as the messages of a run name it, from the root of its artifacts.
surviving_copy_evidence() {
    printf '%s\n' "${1#"${artifact_dir}/"}"
}

# Sends every statement to the steady node, the one that answers through the whole run. The shared
# settled checks leave another node selected.
surviving_copy_use_steady_node() {
    cli_host="$(surviving_copy_host "${surviving_copy_steady}")"
}

# Gives every node its part from the cluster status kept in OUTPUT.txt, and records the parts in
# OUTPUT.json.
surviving_copy_choose_nodes() {
    local output="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${output}.txt" 2>&1 || return 1
    surviving_copy_steady="$(status_value "${output}.txt" raft.current_leader)"
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${surviving_copy_steady}" ]] || followers+=("${node}")
    done
    ((${#followers[@]} == 2)) || return 1
    surviving_copy_owner="${followers[0]}"
    surviving_copy_absent="${followers[1]}"
    surviving_copy_use_steady_node
    jq -n --arg owner "${surviving_copy_owner}" --arg absent "${surviving_copy_absent}" \
        --arg steady "${surviving_copy_steady}" \
        '{owner: $owner, absent: $absent, steady: $steady}' >"${output}.json"
}

# Reads the run of every node, as the revision that committed its record, and the nodes recorded
# lost into OUTPUT.json. The answering node also asks every node that counts as live for its memory,
# so the scenario never reads the runs while a killed node still counts as live.
surviving_copy_runs() {
    local output="$1"
    rm -f "${output}.json"
    cli_command 'SHOW NODES FORMAT JSON;' "${output}.stderr" >"${output}.txt" || return 1
    sed -n '/^{/,$p' "${output}.txt" | jq -se --argjson nodes "${node_count}" '
        select(length == 1) | .[0].nodes
        | select(length == $nodes and all(.[]; .record.revision != null))
        | {runs: (map({key: .name, value: .record.revision}) | from_entries),
           lost: map(select(.lost != null) | .name)}' >"${output}.json"
}

# True once NODE runs as a later run than BEFORE.json recorded, every other node still as the run
# recorded there, and exactly the node LOST, or none when it is empty, is recorded lost.
surviving_copy_only_restarted() {
    local before="$1"
    local after="$2"
    local node="$3"
    local lost="$4"
    surviving_copy_runs "${after}" || return 1
    jq -en --arg node "${node}" --arg lost "${lost}" \
        --slurpfile before "${before}.json" --slurpfile after "${after}.json" '
        $before[0].runs as $was
        | $after[0].runs as $is
        | ($was | keys) == ($is | keys)
          and all($was | keys[]; if . == $node then $is[.] > $was[.] else $is[.] == $was[.] end)
          and $after[0].lost == ([$lost] | map(select(length > 0)))' >/dev/null
}

# Reads the units of every installed domain into OUTPUT.json, from the status kept in OUTPUT.txt.
surviving_copy_units() {
    local output="$1"
    rm -f "${output}.json"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" \
        --argjson domains "$(printf '%s\n' "${surviving_copy_domains[@]}" | jq -R . | jq -sc .)" '
        include "cluster-status-units";
        [status_units[] | select(.owner != "-" and (.domain | IN($domains[])))]' \
        "${output}.txt" >"${output}.json"
}

# True while the owner runs every unit of every installed domain, exactly the nodes REPLICA, or both
# others when none is named, replicate the profiles and the offsets, and no node is recorded lost.
surviving_copy_in_place() {
    local output="$1"
    shift
    (($# > 0)) || set -- "${surviving_copy_absent}" "${surviving_copy_steady}"
    surviving_copy_units "${output}" || return 1
    [[ "$(status_value "${output}.txt" raft.lost_nodes)" == '(none)' ]] || return 1
    jq -e --arg owner "${surviving_copy_owner}" \
        --argjson units "$((surviving_copy_units_per_domain * ${#surviving_copy_domains[@]}))" '
        length == $units and all(.[]; .owner == $owner)
        and all(.[] | select(.name == "copied_profiles" or .name == "record_reader");
                (.replicas | split(",") | sort) == ($ARGS.positional | sort))' \
        "${output}.json" --args "$@" >/dev/null
}

# Requires what surviving_copy_in_place says of the same REPLICA nodes.
surviving_copy_require_in_place() {
    local output="$1"
    local when="$2"
    shift 2
    wait_for "the owner and its replicas in place ${when}" 30 surviving_copy_in_place "${output}" "$@" \
        || surviving_copy_fail injection "${when}, ${surviving_copy_owner} did not own every unit with ${*:-both other nodes} as the replicas, or a node was recorded lost; see $(surviving_copy_evidence "${output}").txt"
}

# True once the cluster status, kept in OUTPUT.txt, lists exactly CORDONED as its cordoned nodes.
surviving_copy_cordoned() {
    local output="$1"
    local cordoned="$2"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    [[ "$(status_value "${output}.txt" raft.cordoned_nodes)" == "${cordoned}" ]]
}

# Sends STATEMENT, CORDON or UNCORDON, for each NODE and waits until the cluster lists exactly
# CORDONED as its cordoned nodes.
surviving_copy_set_cordons() {
    local case_dir="$1"
    local statement="$2"
    local cordoned="$3"
    shift 3
    local label="${statement,,}"
    local evidence node
    evidence="$(surviving_copy_evidence "${case_dir}")"
    for node in "$@"; do
        cli_command "${statement} NODE ${node};" >"${case_dir}/${label}-${node}.txt" 2>&1 \
            || surviving_copy_fail product "${statement} NODE ${node} was refused; see ${evidence}/${label}-${node}.txt"
    done
    wait_for "${cordoned} as the cordoned nodes" 30 surviving_copy_cordoned "${case_dir}/${label}" "${cordoned}" \
        || surviving_copy_fail product "the cluster does not list ${cordoned} as its cordoned nodes; see ${evidence}/${label}.txt"
}

# True once every unit of both domains runs on one of the two survivors.
surviving_copy_moved() {
    local output="$1"
    surviving_copy_units "${output}" || return 1
    jq -e --argjson survivors "$(printf '%s\n' "${surviving_copy_absent}" "${surviving_copy_steady}" | jq -R . | jq -sc .)" \
        --argjson units "$((surviving_copy_units_per_domain * ${#surviving_copy_domains[@]}))" '
        length == $units and all(.[]; .owner | IN($survivors[]))' "${output}.json" >/dev/null
}

# True while the owner also owns the partition of every installed domain's parametrizer, read from
# the branches it counts for both of them. The partition decides on every record of its branches, so
# a source stands still while the node that owns it is down. No statement reports or moves it.
surviving_copy_partitions_in_place() {
    local output="$1"
    node_metrics "$(surviving_copy_host "${surviving_copy_owner}")" "${output}" || return 1
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        [[ "$(metric_value "${output}" nervix_branches "domain=\"${domain}\"" 'parametrizer="by_copied_key"')" == 2 ]] \
            || return 1
    done
}

surviving_copy_require_partitions() {
    local output="$1"
    wait_for 'the partition of every parametrizer on the owner' 30 surviving_copy_partitions_in_place "${output}" \
        || surviving_copy_fail injection "${surviving_copy_owner} did not own the partition of a parametrizer with both branches; see ${output#"${artifact_dir}/"}"
}

# Installs the graph in DOMAIN and starts it. The domain prefers the owner, and has the scenario's own
# rules, before the graph exists, so the first schedule already puts every unit there, the
# parametrizer's partition included, and no node ever holds a copy for another owner.
surviving_copy_install() {
    local case_dir="$1"
    local domain="$2"
    local graph rule
    graph="$(<"${script_dir}/fixtures/surviving-copy.plexus")"
    graph="${graph//chaos_copies_rows/${domain}_rows}"
    graph="${graph//chaos_copies_output/${domain}_output}"
    printf '%s\n' "${graph}" >"${artifact_dir}/fixtures/surviving-copy-${domain}.plexus"
    cli_command "CREATE UNPACED DOMAIN ${domain};" >"${case_dir}/${domain}-create.txt" 2>&1
    for rule in "CREATE PLACEMENT copies_on_owner DOMAIN WIDE
        PREFER NODES WHERE node.name = '${surviving_copy_owner}';" "${surviving_copy_rules[@]}"; do
        run_cli "${domain}" "${rule}" >>"${case_dir}/${domain}-placement.txt" 2>&1
    done
    run_cli "${domain}" "${graph}" >"${case_dir}/${domain}-configure.txt" 2>&1
    run_cli "${domain}" 'START;' >"${case_dir}/${domain}-start.txt" 2>&1
    surviving_copy_domains+=("${domain}")
    surviving_copy_await_readable "${case_dir}" "after ${domain} started"
}

# Produces what version VERSION sends of KIND, its profiles or its record.
surviving_copy_produce() {
    local kind="$1"
    local version="$2"
    local topic="${surviving_copy_records_topic}"
    [[ "${kind}" == record ]] || topic="${surviving_copy_profiles_topic}"
    local fixture="${artifact_dir}/fixtures/surviving-copy-${kind}-${version}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg kind "${kind}" --argjson version "${version}" \
        -f "${script_dir}/fixtures/generate-surviving-copy.jq" >"${fixture}"
    burst_load_produce "surviving-copy-${kind}" "${topic}" "${fixture}" \
        || surviving_copy_fail controller "the ${kind} of version ${version} was not produced"
}

# True once the owner of every installed domain's relay answers a read of its rows. While a unit
# still starts or restores its branches, its owner refuses the read, and the shared reader ends the
# run at an answer without rows.
surviving_copy_rows_readable() {
    local case_dir="$1"
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        run_cli "${domain}" 'SHOW RELAY copied_profiles MATERIALIZED STATE record FORMAT JSON;' \
            "${case_dir}/${domain}-rows-readable.stderr" >"${case_dir}/${domain}-rows-readable.txt" || return 1
        sed -n '/^{/,$p' "${case_dir}/${domain}-rows-readable.txt" \
            | jq -se 'length == 1 and .[0].outcome == "table"' >/dev/null || return 1
    done
}

surviving_copy_await_readable() {
    wait_for "the relay of every domain readable $2" 60 surviving_copy_rows_readable "$1" \
        || surviving_copy_fail product "a relay did not answer a read of its rows $2"
}

# Reads the rows of every installed domain into CASE_DIR/DOMAIN-rows-LABEL.json.
surviving_copy_read_rows() {
    local case_dir="$1"
    local label="$2"
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        materialized_profile_read copied_profiles "${cli_host}" "${case_dir}/${domain}-rows-${label}" "${domain}" \
            || return 1
    done
}

# True once every installed domain shows both branches at VERSION.
surviving_copy_rows_at() {
    local case_dir="$1"
    local version="$2"
    surviving_copy_read_rows "${case_dir}" "version-${version}" || return 1
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        jq -e --argjson version "${version}" '
            map({key: .key.branch_name, value: .payload.profile_version}) | from_entries
            | . == {alpha: $version, beta: $version}' \
            "${case_dir}/${domain}-rows-version-${version}.json" >/dev/null || return 1
    done
}

# Reads every record DOMAIN delivered so far into CASE_DIR/DOMAIN-delivered.ndjson.
surviving_copy_read_delivered() {
    local case_dir="$1"
    local domain="$2"
    kcat -q -b broker:9092 -C -t "${domain}_output" -p 0 -o beginning -e \
        >"${case_dir}/${domain}-delivered.ndjson" 2>"${case_dir}/${domain}-delivered.stderr"
}

# True once every installed domain delivered the record of VERSION.
surviving_copy_delivered() {
    local case_dir="$1"
    local version="$2"
    local domain
    for domain in "${surviving_copy_domains[@]}"; do
        surviving_copy_read_delivered "${case_dir}" "${domain}" || return 1
        jq -se --argjson version "${version}" 'any(.[]; .sequence == $version)' \
            "${case_dir}/${domain}-delivered.ndjson" >/dev/null || return 1
    done
}

surviving_copy_await_rows() {
    wait_for "both profiles of version $2 in every domain" "${surviving_copy_settle_bound}" \
        surviving_copy_rows_at "$1" "$2" \
        || surviving_copy_fail product "a relay did not show both profiles of version $2"
}

surviving_copy_await_record() {
    wait_for "record $2 delivered by every domain" "${surviving_copy_settle_bound}" \
        surviving_copy_delivered "$1" "$2" \
        || surviving_copy_fail product "a domain did not deliver record $2"
}

# Sends version VERSION and waits until every installed domain shows and delivered it.
surviving_copy_send() {
    local case_dir="$1"
    local version="$2"
    phase "${surviving_copy_title}: version ${version}"
    surviving_copy_produce profiles "${version}"
    surviving_copy_await_rows "${case_dir}" "${version}"
    surviving_copy_produce record "${version}"
    surviving_copy_await_record "${case_dir}" "${version}"
}

# Holds until every running node had five snapshot intervals since SINCE_MS to save what it holds.
# The hold is the scenario's own step, never a product deadline.
surviving_copy_hold() {
    local since_ms="$1"
    local remaining_ms=$((since_ms + surviving_copy_hold_ms - $(epoch_ms)))
    if ((remaining_ms > 0)); then
        sleep "$((remaining_ms / 1000)).$(printf '%03d' $((remaining_ms % 1000)))"
    fi
}

# Kills NODE, starts it again within the unavailability timeout and requires that it returned as a
# later run, that no other node restarted, and that every unit and replica kept its place. LABEL
# names the directory of the evidence.
surviving_copy_restart() {
    local case_dir="$1"
    local node="$2"
    local label="$3"
    local host dir="${case_dir}/${label}"
    host="$(surviving_copy_host "${node}")"
    mkdir -p "${dir}"
    phase "${surviving_copy_title}: SIGKILL and return of ${node}"
    surviving_copy_runs "${dir}/runs-before" \
        || surviving_copy_fail observation "the runs of the nodes could not be read before the restart of ${node}"
    node_fault_kill "${dir}" "${host}" "${surviving_copy_outage_seconds}" '' ''
    wait_for "the cluster settled after the restart of ${node}" "${surviving_copy_settle_bound}" \
        cluster_settled_and_connected "${dir}" \
        || surviving_copy_fail product "the cluster did not settle after the restart of ${node}"
    surviving_copy_use_steady_node
    node_fault_check_events "${dir}"
    wait_for "${node} back as a later run" 60 \
        surviving_copy_only_restarted "${dir}/runs-before" "${dir}/runs-after" "${node}" '' \
        || surviving_copy_fail injection "${node} did not return as a later run, or another node changed too; see $(surviving_copy_evidence "${dir}")/runs-after.json"
    surviving_copy_require_in_place "${dir}/placement" "after the restart of ${node}"
}

# True once the group of every domain committed every profile at the broker.
surviving_copy_profiles_committed() {
    local case_dir="$1"
    local end
    end="$(topic_end_offset "${surviving_copy_profiles_topic}")" || return 1
    local domain committed
    for domain in "${surviving_copy_domains[@]}"; do
        committed="$(burst_load_committed "${domain}_rows" "${surviving_copy_profiles_topic}")" || return 1
        jq -nc --argjson at_ms "$(epoch_ms)" --arg domain "${domain}" --argjson end "${end}" \
            --argjson committed "${committed}" \
            '{at_ms: $at_ms, domain: $domain, profiles_end: $end, committed: $committed}' \
            >>"${case_dir}/profiles-committed.ndjson"
        ((committed == end)) || return 1
    done
}

# Kills the owner and requires that it had committed every profile at the broker, so no source reads
# one again after the loss.
surviving_copy_kill_owner() {
    local case_dir="$1"
    phase "${surviving_copy_title}: SIGKILL of owner ${surviving_copy_owner}"
    node_fault_kill_inject "${case_dir}/owner-loss" "${surviving_copy_outage_seconds}" '' \
        "$(surviving_copy_host "${surviving_copy_owner}")"
    wait_for 'every profile committed at the broker before the owner died' 60 \
        surviving_copy_profiles_committed "${case_dir}" \
        || surviving_copy_fail setup "the owner died before it had committed every profile, so a source reads one again; see $(surviving_copy_evidence "${case_dir}")/profiles-committed.ndjson"
}

# Waits until both survivors agree on a leader. The shared settled check leaves another node selected.
surviving_copy_settle_survivors() {
    local loss_dir="$1"
    wait_for 'the survivors agreeing on a leader' "${surviving_copy_settle_bound}" \
        survivors_settled "$(surviving_copy_host "${surviving_copy_owner}")" "${loss_dir}" \
        || surviving_copy_fail product 'the survivors did not settle while the owner was down'
    surviving_copy_use_steady_node
}

# Waits until both domains recovered on the two survivors, and requires that the cluster recorded
# exactly the owner lost and that no node but RESTARTED, or none when it is empty, runs as a later run
# than BEFORE.json recorded.
surviving_copy_await_failover() {
    local loss_dir="$1"
    local before="$2"
    local restarted="$3"
    wait_for 'both domains recovered on the survivors' "${surviving_copy_settle_bound}" \
        surviving_copy_moved "${loss_dir}/placement-after" \
        || surviving_copy_fail product 'a unit of the lost owner did not move to a survivor'
    wait_for 'only the owner recorded lost' 60 surviving_copy_only_restarted \
        "${before}" "${loss_dir}/runs-after" "${restarted}" "${surviving_copy_owner}" \
        || surviving_copy_fail injection "the cluster recorded another node lost, or another node restarted; see $(surviving_copy_evidence "${loss_dir}")/runs-after.json"
}

# Sends version 3 while the absent replica is down, kills the owner once the steady replica had the
# time to save it, brings the absent replica back, and lets the cluster record the owner lost and
# recover both domains on the survivors.
surviving_copy_lose_owner() {
    local case_dir="$1"
    local absence_dir="${case_dir}/replica-absence"
    local loss_dir="${case_dir}/owner-loss"
    local absent_host
    absent_host="$(surviving_copy_host "${surviving_copy_absent}")"
    mkdir -p "${absence_dir}" "${loss_dir}"

    phase "surviving copy: SIGKILL of replica ${surviving_copy_absent}"
    surviving_copy_runs "${absence_dir}/runs-before" \
        || surviving_copy_fail observation 'the runs of the nodes could not be read before the loss'
    node_fault_kill_inject "${absence_dir}" "${surviving_copy_outage_seconds}" '' "${absent_host}"
    surviving_copy_faults_since_ns="${node_fault_since_ns}"
    surviving_copy_send "${case_dir}" 3
    local delivered_ms
    delivered_ms="$(epoch_ms)"
    surviving_copy_require_in_place "${absence_dir}/placement" "with version 3 sent"
    surviving_copy_hold "${delivered_ms}"

    surviving_copy_kill_owner "${case_dir}"

    phase "surviving copy: return of replica ${surviving_copy_absent}"
    node_fault_kill_restart "${absence_dir}" "${absent_host}"
    wait_for "${absent_host} listeners restored" 120 probe_node "${absent_host}"
    surviving_copy_settle_survivors "${loss_dir}"
    surviving_copy_require_in_place "${loss_dir}/placement-before" 'with the replica back'

    phase "surviving copy: failover from ${surviving_copy_owner}"
    cli_command "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = ${surviving_copy_loss_timeout};" \
        >"${loss_dir}/loss-timeout.txt" 2>&1 \
        || surviving_copy_fail setup 'the shorter unavailability timeout was refused; see surviving-copy/owner-loss/loss-timeout.txt'
    surviving_copy_await_failover "${loss_dir}" "${absence_dir}/runs-before" "${surviving_copy_absent}"
}

# Kills the owner while both other nodes are up, and waits until the cluster recorded it lost and
# recovered both domains on them.
surviving_copy_lose_only_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/owner-loss"
    mkdir -p "${loss_dir}"
    surviving_copy_runs "${loss_dir}/runs-before" \
        || surviving_copy_fail observation 'the runs of the nodes could not be read before the loss'
    surviving_copy_kill_owner "${case_dir}"
    surviving_copy_faults_since_ns="${node_fault_since_ns}"

    phase "${surviving_copy_title}: failover from ${surviving_copy_owner}"
    surviving_copy_await_failover "${loss_dir}" "${loss_dir}/runs-before" ''
    surviving_copy_settle_survivors "${loss_dir}"
}

# Sends record 4, which shows that every domain runs again, and reads the rows each relay shows now.
surviving_copy_read_recovered() {
    local case_dir="$1"
    phase "${surviving_copy_title}: record 4"
    surviving_copy_produce record 4
    surviving_copy_await_record "${case_dir}" 4
    surviving_copy_await_readable "${case_dir}" 'after the recovery'
    surviving_copy_read_rows "${case_dir}" recovered \
        || surviving_copy_fail observation 'the rows of a recovered relay could not be read'
}

# Starts the lost owner again and requires that one kill and one start of each NODE are the only node
# lifecycle events since the first kill that belongs to the loss.
surviving_copy_return_owner() {
    local case_dir="$1"
    shift
    local loss_dir="${case_dir}/owner-loss"
    local owner_host
    owner_host="$(surviving_copy_host "${surviving_copy_owner}")"
    phase "${surviving_copy_title}: return of ${surviving_copy_owner}"
    node_fault_kill_restart "${loss_dir}" "${owner_host}"
    wait_for "${owner_host} listeners restored" 120 probe_node "${owner_host}"
    wait_for 'the cluster settled after the owner returned' "${surviving_copy_settle_bound}" \
        cluster_settled_and_connected "${loss_dir}" \
        || surviving_copy_fail product 'the cluster did not settle after the lost owner returned'
    surviving_copy_use_steady_node
    docker_event_window "${surviving_copy_faults_since_ns}" "${loss_dir}/node-events.ndjson" --role node \
        || surviving_copy_fail controller 'the live Docker event recording does not cover the loss through the recovery'
    local node host container_id
    for node in "${node_names[@]}"; do
        host="$(surviving_copy_host "${node}")"
        container_id="$(owned_service_container "${host}")" \
            || surviving_copy_fail controller "the container of ${host} could not be found"
        jq -c --arg id "${container_id}" 'select(.Actor.ID == $id)' "${loss_dir}/node-events.ndjson" \
            >"${loss_dir}/node-events-${host}.ndjson"
        local planned=()
        if [[ " $* " == *" ${node} "* ]]; then
            planned=(--target "${container_id}" --expect kill:9 --expect die:137 --expect start)
        fi
        "${script_dir}/verify-docker-events.sh" lifecycle --events "${loss_dir}/node-events-${host}.ndjson" \
            ${planned[@]+"${planned[@]}"} \
            || recovery_finding "${loss_dir}" "${host} had node lifecycle events other than the planned ones"
    done
}

# Judges what DOMAIN showed and delivered into RESULT.
surviving_copy_judge() {
    local case_dir="$1"
    local domain="$2"
    local result="$3"
    local end status=0
    surviving_copy_read_delivered "${case_dir}" "${domain}" \
        || surviving_copy_fail observation "the records ${domain} delivered could not be read"
    end="$(topic_end_offset "${domain}_output")" \
        || surviving_copy_fail observation "the end of ${domain}_output could not be read"
    [[ "$(wc -l <"${case_dir}/${domain}-delivered.ndjson")" -eq "${end}" ]] \
        || surviving_copy_fail observation "the ledger of ${domain} does not hold its ${end} records"
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/${domain}-delivered.ndjson" \
        --result "${case_dir}/${domain}-delivery.json" --source "records=${case_dir}/accepted.ndjson" \
        >"${case_dir}/${domain}-delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || surviving_copy_fail observation "the delivery ledger of ${domain} could not be verified"
    jq -n --arg scenario "${scenario}" --arg domain "${domain}" \
        --arg verdict_file "$(surviving_copy_evidence "${result}")" \
        --slurpfile saved "${case_dir}/${domain}-rows-version-3.json" \
        --slurpfile shown "${case_dir}/${domain}-rows-recovered.json" \
        --slurpfile delivery "${case_dir}/${domain}-delivery.json" \
        -f "${script_dir}/verify-surviving-copy.jq" >"${result}" \
        || surviving_copy_fail observation "could not judge the evidence of ${domain}"
}

# Judges the control domain first, which decides whether the run can judge anything, and then
# chaos_copies into CASE_DIR/verdict.json, recording each symptom as a finding.
surviving_copy_verify() {
    local case_dir="$1"
    local evidence
    evidence="$(surviving_copy_evidence "${case_dir}")"
    phase "${surviving_copy_title}: verdict"
    failure_category=observation
    burst_load_accepted surviving-copy-record "${surviving_copy_records_topic}" "${case_dir}/accepted.ndjson" \
        || surviving_copy_fail observation 'the accepted-input ledger could not be read'
    surviving_copy_judge "${case_dir}" "${surviving_copy_control}" "${case_dir}/control.json"
    jq -e '.verdict == "pass"' "${case_dir}/control.json" >/dev/null \
        || surviving_copy_fail setup "the control domain lost or repeated something too, so the run judges nothing: no survivor had saved version 3, or the recovery fails in every domain; see ${evidence}/control.json"
    surviving_copy_judge "${case_dir}" "${surviving_copy_judged}" "${case_dir}/verdict.json"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see ${evidence}/verdict.json"
    done < <(jq -r '.symptoms[]
        | .name
          + (if .branch then " in branch \(.branch)" else "" end)
          + (if .saved_version then ": version \(.saved_version) was saved, and \(if .shown_version then "version \(.shown_version)" else "no row" end) is shown" else "" end)' \
        "${case_dir}/verdict.json")
}

run_surviving_copy() {
    local case_dir="${artifact_dir}/surviving-copy"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'surviving copy: install the graph'
    failure_category=product
    surviving_copy_choose_nodes "${case_dir}/nodes" \
        || surviving_copy_fail observation 'the cluster reported no leader with two followers'
    surviving_copy_install "${case_dir}" "${surviving_copy_judged}"
    surviving_copy_send "${case_dir}" 1
    surviving_copy_hold "$(epoch_ms)"
    surviving_copy_require_in_place "${case_dir}/placement-version-1" 'with version 1 sent'

    surviving_copy_restart "${case_dir}" "${surviving_copy_owner}" owner-restart
    surviving_copy_restart "${case_dir}" "${surviving_copy_absent}" replica-restart

    phase 'surviving copy: install the control'
    surviving_copy_install "${case_dir}" "${surviving_copy_control}"
    surviving_copy_await_rows "${case_dir}" 1
    surviving_copy_await_record "${case_dir}" 1
    surviving_copy_send "${case_dir}" 2
    surviving_copy_hold "$(epoch_ms)"
    surviving_copy_require_in_place "${case_dir}/placement-version-2" 'with version 2 sent'
    surviving_copy_require_partitions "${case_dir}/metrics-version-2.txt"

    surviving_copy_lose_owner "${case_dir}"

    surviving_copy_read_recovered "${case_dir}"
    surviving_copy_return_owner "${case_dir}" "${surviving_copy_owner}" "${surviving_copy_absent}"
    surviving_copy_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile control "${case_dir}/control.json" \
        --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/surviving-copy-progress.json"
}
