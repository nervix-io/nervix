#!/usr/bin/env bash
# Sourced by a scenario whose verdict admits no error event. Owns the error-event observers: one
# container of the image under test per node, each following with the packaged CLI the server
# notices that node's sessions receive (observe-events.sh). A notice of kind runtime reports a
# failure of any node, which reaches every session, so each observer witnesses the whole cluster.
# The observers subscribe to a relay of their own quiet domain, which no record reaches and no
# scenario stops, so they print nothing but notices and outlive every change to the domains under
# test. verify-strict-delivery.sh judges what they print inside the scenario's window.
#
# A scenario that kills a node restarts that node's observer once the node serves again
# (events_observer_restart). The observer's follow ends with its node, so its transcript has a gap
# from the kill until the new observer attaches; the restart records that span as the node's declared
# kill in CASE_DIR/events-kills.ndjson, which the verdict takes to explain exactly that gap, and keeps
# what the replaced observer printed as a segment of the node's transcript.

events_observer_domain=chaos_observer
events_observer_relay=chaos_observer_quiet
# Each observer must attach within this bound, in seconds.
events_observer_attach_bound=90

events_observer_name() {
    printf '%s-events-%s\n' "${project_name}" "$1"
}

# Creates the observers' quiet domain and relay and starts the domain, keeping the CLI transcripts
# in CASE_DIR.
events_observer_prepare() {
    local case_dir="$1"
    cli_command "CREATE UNPACED DOMAIN ${events_observer_domain};" \
        >"${case_dir}/observer-domain.txt" 2>&1 || return 1
    run_cli "${events_observer_domain}" "BEGIN;
CREATE SCHEMA ${events_observer_relay} (event_id STRING);
CREATE RELAY ${events_observer_relay} SCHEMA ${events_observer_relay} UNPARAMETRIZED CAPACITY 1;
COMMIT;" >"${case_dir}/observer-relay.txt" 2>&1 || return 1
    run_cli "${events_observer_domain}" 'START;' >"${case_dir}/observer-start.txt" 2>&1
}

# True once the observer of HOST has attached its subscription.
events_observer_attached() {
    local host="$1"
    run_bounded 20 docker logs "$(events_observer_name "${host}")" 2>&1 \
        | grep -Fq 'listening for events from relay'
}

# Starts one observer per node and waits until each has attached. Writes CASE_DIR/events-window.json
# with the moment from which every observer was attached, the start of the window the verdict judges.
events_observer_start() {
    local case_dir="$1"
    local host
    for host in "${node_hosts[@]}"; do
        compose run --detach --no-deps --name "$(events_observer_name "${host}")" \
            -e "CHAOS_EVENTS_HOST=${host}" events-observer >/dev/null || return 1
    done
    for host in "${node_hosts[@]}"; do
        wait_for "error-event observer of ${host} attached" "${events_observer_attach_bound}" \
            events_observer_attached "${host}" || return 1
    done
    jq -n --argjson start_ns "$(date +%s%N)" --arg domain "${events_observer_domain}" \
        --arg relay "${events_observer_relay}" \
        --argjson hosts "$(printf '%s\n' "${node_hosts[@]}" | jq -R . | jq -s .)" \
        '{start_ns: $start_ns, domain: $domain, relay: $relay, observers: $hosts}' \
        >"${case_dir}/events-window.json"
}

# Prints the moment, in Unix nanoseconds, at which the current observer of HOST attached, as its
# stamped transcript records it, or fails while it has not.
events_observer_attached_ns() {
    local host="$1"
    # awk reads the whole transcript, so the pipe never closes on docker while it still writes.
    run_bounded 20 docker logs "$(events_observer_name "${host}")" 2>&1 \
        | awk '!found && /listening for events from relay/ { first = $1; found = 1 }
               END { if (found) print first; exit !found }'
}

# Restarts the observer of HOST, a node the scenario killed at KILLED_NS, in Unix nanoseconds, and
# started again: ends the observer whose follow the kill ended, keeps everything it printed as the
# next segment of the node's transcript, CASE_DIR/events-HOST.segment-N.log, starts a new observer and
# waits until it attached. Appends the node's declared kill to CASE_DIR/events-kills.ndjson: from
# KILLED_NS until the new observer attached, the span in which the node's transcript may have a gap.
events_observer_restart() {
    local case_dir="$1"
    local host="$2"
    local killed_ns="$3"
    [[ "${killed_ns}" =~ ^[0-9]+$ ]] || return 1
    local name segment index=1
    name="$(events_observer_name "${host}")"
    while [[ -e "${case_dir}/events-${host}.segment-${index}.log" ]]; do
        index=$((index + 1))
    done
    segment="${case_dir}/events-${host}.segment-${index}.log"
    # Killing the observer first ends its transcript, so reading it afterwards keeps all of it.
    run_bounded 30 docker kill --signal KILL "${name}" >/dev/null 2>&1 || return 1
    run_bounded 30 docker logs "${name}" >"${segment}" 2>&1 || return 1
    run_bounded 30 docker rm --force "${name}" >/dev/null 2>&1 || return 1
    compose run --detach --no-deps --name "${name}" \
        -e "CHAOS_EVENTS_HOST=${host}" events-observer >/dev/null || return 1
    wait_for "error-event observer of ${host} attached again" "${events_observer_attach_bound}" \
        events_observer_attached "${host}" || return 1
    local attached_ns
    attached_ns="$(events_observer_attached_ns "${host}")" || return 1
    jq -nc --arg host "${host}" --argjson start_ns "${killed_ns}" --argjson end_ns "${attached_ns}" \
        --arg segment "${segment##*/}" \
        '{host: $host, start_ns: $start_ns, end_ns: $end_ns, segment: $segment}' \
        >>"${case_dir}/events-kills.ndjson"
}

# Ends the window, keeps each observer's stamped transcript as CASE_DIR/events-HOST.log and stops the
# observers. The window's end is recorded before the transcripts are read, so it lies inside them. A
# node whose observer was restarted keeps the segments of its replaced observers first, in order.
events_observer_collect() {
    local case_dir="$1"
    local window_tmp
    window_tmp="$(mktemp "${case_dir}/.events-window.XXXXXX")"
    jq --argjson end_ns "$(date +%s%N)" '.end_ns = $end_ns' "${case_dir}/events-window.json" >"${window_tmp}"
    mv "${window_tmp}" "${case_dir}/events-window.json"
    local host
    for host in "${node_hosts[@]}"; do
        local index=1
        : >"${case_dir}/events-${host}.log"
        while [[ -e "${case_dir}/events-${host}.segment-${index}.log" ]]; do
            cat "${case_dir}/events-${host}.segment-${index}.log" >>"${case_dir}/events-${host}.log"
            index=$((index + 1))
        done
        run_bounded 30 docker logs "$(events_observer_name "${host}")" \
            >>"${case_dir}/events-${host}.log" 2>&1 || return 1
    done
    for host in "${node_hosts[@]}"; do
        run_bounded 30 docker stop -t 5 "$(events_observer_name "${host}")" >/dev/null 2>&1 || true
    done
}
