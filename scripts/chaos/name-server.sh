#!/usr/bin/env bash
# Sourced by run-baseline.sh after its helpers. Owns what a run does with a name server of its own,
# which compose.name-server.yaml deploys: whether the server answers as its fixture says, which nodes
# it told that a name does not exist, and a start of every node in which the last one comes late.

# How long after the start of the other nodes the last one is asked to start, which takes Docker about
# a second more. Each of them has asked for its address by then, and was told that its name does not
# exist.
name_server_late_seconds=4
# The longest the last node may start after the others. The cluster gives up a node that is silent for
# ten seconds, and a started node needs a moment before it answers.
name_server_late_bound_seconds=8

# Asks the name server for the IPv4 address of NAME from the probe container and prints the answer.
# Fails when the name has none.
name_server_lookup() {
    helper_request probe nslookup -type=a "$1" "${CHAOS_NAME_SERVER_ADDRESS}" </dev/null 2>&1
}

# True once the name server knows nervix-1 and says of nervix-3 that it does not exist.
name_server_answers() {
    local known unknown
    known="$(name_server_lookup nervix-1)" || return 1
    if unknown="$(name_server_lookup nervix-3)"; then
        return 1
    fi
    grep -Fxq "Address: ${CHAOS_NODE_1_ADDRESS}" <<<"${known}" \
        && grep -Fq "server can't find nervix-3: NXDOMAIN" <<<"${unknown}"
}

# True once the name server told each of HOSTS, since the moment SINCE, that NAME does not exist. Its
# log names the address that asked, the question and the answer. OUTPUT keeps the log since then.
name_server_denied() {
    local name="$1"
    local since="$2"
    local output="$3"
    shift 3
    local server host
    server="$(owned_service_container name-server)" || return 1
    run_bounded 20 docker logs --since "${since}" "${server}" >"${output}" 2>&1 || return 1
    for host in "$@"; do
        awk -v asked_by="[INFO] $(node_address "${host}"):" -v question="\"A IN ${name}. " '
            index($0, asked_by) == 1 && index($0, question) && / NXDOMAIN / { denied = 1 }
            END { exit !denied }
        ' "${output}" || return 1
    done
}

# Starts CONTAINER_IDS, the stopped containers of every node in the order of node_hosts, and the last
# one late: name_server_late_seconds after the others, and only once the name server told each of
# them that its name does not exist. CASE_DIR keeps what the server was asked meanwhile and how late
# the last node was. One that Docker started later than the bound may be lost with good reason, so
# such a run fails as an injection.
name_server_start_last_late() {
    local case_dir="$1"
    shift
    local container_ids=("$@")
    local last=$((${#container_ids[@]} - 1))
    local since started_ms remaining_ms
    since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    run_bounded 60 docker start "${container_ids[@]:0:last}" >"${case_dir}/docker-start.txt"
    started_ms="$(epoch_ms)"
    wait_for "the other nodes were told that ${node_hosts[last]} does not exist" 30 \
        name_server_denied "${node_hosts[last]}" "${since}" "${case_dir}/name-server.txt" \
        "${node_hosts[@]:0:last}"
    remaining_ms=$((started_ms + name_server_late_seconds * 1000 - $(epoch_ms)))
    if ((remaining_ms > 0)); then
        sleep "$((remaining_ms / 1000)).$(printf '%03d' $((remaining_ms % 1000)))"
    fi
    run_bounded 60 docker start "${container_ids[last]}" >>"${case_dir}/docker-start.txt"

    local container_id started_at late_ms
    local others_ms=0
    for container_id in "${container_ids[@]:0:last}"; do
        started_at="$(run_bounded 20 docker inspect --format '{{.State.StartedAt}}' "${container_id}")"
        started_ms="$(date -d "${started_at}" +%s%3N)"
        others_ms=$((started_ms > others_ms ? started_ms : others_ms))
    done
    started_at="$(run_bounded 20 docker inspect --format '{{.State.StartedAt}}' "${container_ids[last]}")"
    late_ms=$(($(date -d "${started_at}" +%s%3N) - others_ms))
    jq -n --arg host "${node_hosts[last]}" --argjson late_ms "${late_ms}" \
        --argjson bound_ms "$((name_server_late_bound_seconds * 1000))" \
        '{host: $host, late_ms: $late_ms, bound_ms: $bound_ms}' >"${case_dir}/late-start.json"
    ((late_ms <= name_server_late_bound_seconds * 1000)) \
        || node_fault_fail injection "Docker started ${node_hosts[last]} ${late_ms} ms after the other nodes, too late for a restart that may cost nothing"
}
