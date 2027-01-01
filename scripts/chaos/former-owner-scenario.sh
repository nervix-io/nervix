#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and graph are ready. Moves the ingestor,
# relay and emitter onto one follower, SIGKILLs it, changes its schedule and the graph definitions
# of two domains through the packaged CLI while it is down, and starts its original container
# behind peer-side isolation. Until the isolation heals, the restarted former owner must answer on
# its public listeners, produce no graph output, stay unadmitted and answer no read of a graph
# definition; after it heals, its public answers, its reads of both domains and the traffic must
# follow the current revision.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

# External budgets, in seconds.
former_owner_move_bound=60
former_owner_failover_bound=120
former_owner_group_bound=120
former_owner_sample_interval=5
# Longest accepted gap between pre-admission observations, in milliseconds. One observation reads
# the listeners, status, metrics, consumer group and log of the isolated node.
former_owner_max_sample_gap_ms=20000
former_owner_admission_bound=90
former_owner_convergence_bound=150
former_owner_execution_bound=90
former_owner_delivery_bound=90
# How long a read of a graph definition sent to the isolated former owner may wait: through the
# whole isolation and the heal, and then for the node to catch up and answer.
former_owner_registry_read_bound=900
# The second domain whose graph definitions the majority changes while the former owner is down.
former_owner_registry_domain=chaos_registry
# The paced domain whose clock ticks prove that an early-restarted former owner publishes no clock
# progress before its post-return scheduler decision.
former_owner_clock_domain=chaos_clock
former_owner_early_pause_sample_interval=1
former_owner_early_pause_max_seconds=35

former_owner_entity() {
    case "$1" in
        ingestor) printf 'chaos_ingestor\n' ;;
        relay) printf 'chaos_records\n' ;;
        emitter) printf 'chaos_emitter\n' ;;
    esac
}

# True when DESCRIBE through HOST names OWNER for the ingestor, relay and emitter alike, or the
# owner each one is mapped to in OWNERS_JSON.
owners_are() {
    local host="$1"
    local output_dir="$2"
    local owners_json="$3"
    mkdir -p "${output_dir}"
    admin_cli_batch "${host}" chaos_baseline "${output_dir}" 60 \
        ingestor 'DESCRIBE INGESTOR chaos_ingestor;' \
        relay 'DESCRIBE RELAY chaos_records;' \
        emitter 'DESCRIBE EMITTER chaos_emitter;' || return 1
    local kind
    for kind in ingestor relay emitter; do
        batch_read_succeeded "${output_dir}" "${kind}" || return 1
        [[ "$(owner_from_description "${output_dir}/${kind}.txt")" \
            == "$(jq -r --arg kind "${kind}" '.[$kind]' <<<"${owners_json}")" ]] || return 1
    done
}

# True when the log of a node container since SINCE contains TEXT.
node_log_contains() {
    local container_id="$1"
    local since="$2"
    local text="$3"
    local logs
    logs="$(run_bounded 20 docker logs --since "${since}" "${container_id}" 2>&1)" || return 1
    grep -Fq -- "${text}" <<<"${logs}"
}

# True when every running peer of the stopped former owner carries exactly its planned rules.
peer_rules_match_plan() {
    local case_dir="$1"
    local isolated="$2"
    injectors_running "${case_dir}" || return 1
    mkdir -p "${case_dir}/rules-peers"
    local host
    for host in "${node_hosts[@]}"; do
        [[ "${host}" == "${isolated}" ]] && continue
        inspect_node_rules "${host}" "${case_dir}/rules-peers/${host}.txt" || return 1
        "${script_dir}/verify-partition-evidence.sh" rules "${case_dir}/plan.json" "${host}" \
            "${case_dir}/rules-peers/${host}.txt" 2>"${case_dir}/rules-peers/${host}.verdict.txt" || return 1
    done
}

# Records one observation of the isolated former owner: its public listeners and readiness, its own
# status, the graph messages on its metrics, the source consumer-group members, and whether its log
# reports runtime admission yet.
sample_former_owner() {
    local case_dir="$1"
    local host="$2"
    local container_id="$3"
    local started_at="$4"
    local label="$5"
    local sample_dir="${case_dir}/isolated/${label}"
    mkdir -p "${sample_dir}"
    local at_ms
    at_ms="$(epoch_ms)"
    compose run --rm --no-deps -T probe sh -c '
        nc -z -w 2 "$1" 47391 && echo "session true" || echo "session false"
        nc -z -w 2 "$1" 47395 && echo "interconnect true" || echo "interconnect false"
        wget -q -T 3 -O /dev/null "http://$1:47420/console/" && echo "console true" || echo "console false"
        wget -q -T 3 -O /dev/null "http://$1:9090/livez" && echo "observability true" || echo "observability false"
        wget -q -T 3 -O /dev/null "http://$1:9090/readyz" && echo "readyz ready" || echo "readyz unready"
    ' -- "${host}" </dev/null >"${sample_dir}/listeners.txt" 2>&1 || true
    local status_route=false
    local last_applied=-1
    if partition_node_status "${host}" "${sample_dir}/status.txt"; then
        status_route=true
        last_applied="$(jq -r '.last_applied' "${sample_dir}/status.json")"
        status_record "${sample_dir}/status.txt" "${host}" "$(date +%s%N)" >"${sample_dir}/status-record.json"
    fi
    local graph_messages=-1
    if node_metrics "${host}" "${sample_dir}/metrics.txt"; then
        graph_messages="$(metric_sum "${sample_dir}/metrics.txt" nervix_messages_total)"
    fi
    consumer_group_snapshot "${sample_dir}/consumer-group.json" \
        || jq -n '{members: [], unavailable: true}' >"${sample_dir}/consumer-group.json"
    run_bounded 20 docker logs --since "${started_at}" "${container_id}" >"${sample_dir}/node.log" 2>&1 || true
    local admitted=false
    if grep -Fq 'runtime execution admitted after linearizable consensus catch-up' "${sample_dir}/node.log"; then
        admitted=true
    fi
    local scheduler_decision=false
    if grep -Fq 'scheduler_decision_log_index=' "${sample_dir}/node.log"; then
        scheduler_decision=true
    fi
    local emitter_messages=-1
    if [[ -s "${sample_dir}/metrics.txt" ]]; then
        emitter_messages="$(metric_value "${sample_dir}/metrics.txt" nervix_messages_total \
            'direction="received"' "physical_node_id=\"node-${host##*-}\"" 'target="chaos_emitter"' || true)"
        [[ -n "${emitter_messages}" ]] || emitter_messages=0
    fi
    # A metrics scrape that fails leaves the observability listener unanswered for this sample.
    jq -nc \
        --arg label "${label}" \
        --argjson at_ms "${at_ms}" \
        --rawfile listeners "${sample_dir}/listeners.txt" \
        --argjson status_route "${status_route}" \
        --argjson last_applied "${last_applied}" \
        --argjson graph_messages "${graph_messages}" \
        --argjson emitter_messages "${emitter_messages}" \
        --argjson admitted "${admitted}" \
        --argjson scheduler_decision "${scheduler_decision}" \
        --slurpfile group "${sample_dir}/consumer-group.json" '
        ($listeners | split("\n") | map(select(length > 0) | split(" ")) | map({key: .[0], value: .[1]})
         | from_entries) as $probe
        | {sample: $label, at_ms: $at_ms,
           listeners: {session: ($probe.session == "true"), interconnect: ($probe.interconnect == "true"),
                       console: ($probe.console == "true"),
                       observability: ($probe.observability == "true" and $graph_messages >= 0),
                       status_route: $status_route},
           readyz: ($probe.readyz // "unobserved"),
           members: $group[0].members,
           graph_messages: (if $graph_messages < 0 then 0 else $graph_messages end),
           emitter_messages: (if $emitter_messages < 0 then 0 else $emitter_messages end),
           admitted_logged: $admitted, scheduler_decision_logged: $scheduler_decision,
           last_applied: $last_applied}' \
        >>"${case_dir}/${6:-pre-admission.ndjson}"
}

# Starts a clock-observer container following former_owner_clock_domain through HOST.
former_owner_start_clock_observer() {
    local host="$1"
    local suffix="${2:-pre}"
    local name="${project_name}-former-owner-clock-${host}-${suffix}"
    run_bounded 20 docker rm -f "${name}" >/dev/null 2>&1 || true
    compose run -d --no-deps --name "${name}" \
        -e "CHAOS_CLOCK_DOMAIN=${former_owner_clock_domain}" \
        -e "CHAOS_CLOCK_HOST=${host}" clock-observer >/dev/null
    printf '%s\n' "${name}"
}

# Stops the clock-observer container and writes its timestamped log to DEST.
former_owner_capture_clock_observer() {
    local name="$1"
    local dest="$2"
    run_bounded 20 docker logs "${name}" >"${dest}" 2>&1 || true
}

# True when the clock observer container NAME has recorded a tick at or after SINCE_NS.
former_owner_clock_ticked_since() {
    local name="$1"
    local since_ns="$2"
    local logs
    logs="$(run_bounded 20 docker logs "${name}" 2>&1)" || return 1
    awk -v since="${since_ns}" '$1 >= since && index($0, "] tick: generation ") { found = 1; exit } END { exit !found }' <<<"${logs}"
}

# Waits until the leader's scheduling interval has just begun a fresh sleep window so an immediate
# SIGKILL + docker start of the former owner catches up while the leader is still waiting for its
# next scheduling pass.
former_owner_align_scheduling_window() {
    local leader_container="$1"
    local interval_secs="${CHAOS_SCHEDULING_INTERVAL:-15s}"
    interval_secs="${interval_secs%s}"
    [[ "${interval_secs}" =~ ^[0-9]+$ ]] || interval_secs=15
    local interval_ms=$((interval_secs * 1000))
    local started_at started_ms now_ms phase_ms sleep_ms
    started_at="$(docker inspect --format '{{.State.StartedAt}}' "${leader_container}")"
    started_ms="$(date -d "${started_at}" +%s%3N)"
    now_ms="$(epoch_ms)"
    phase_ms=$(( (now_ms - started_ms) % interval_ms ))
    if (( phase_ms > 2000 )); then
        sleep_ms=$(( interval_ms - phase_ms + 500 ))
        sleep "$((sleep_ms / 1000)).$(printf '%03d' $((sleep_ms % 1000)))"
    fi
}

# Reads RELAY of DOMAIN through HOST in the background, as a read of PHASE: `isolated` while the
# node is cut off, `admitted` after its runtime admission. Once the read ends, it records when it
# started and ended, whether it answered, which `registry_cut` label its answer shows and, for a read
# that did not answer, the refusal it got, as one JSON line in CASE_DIR/registry-reads.ndjson. The
# background job is a child of the calling shell, so the caller can wait for it, and its process id
# joins the caller's `registry_read_jobs`.
start_registry_read() {
    local case_dir="$1"
    local host="$2"
    local phase="$3"
    local domain="$4"
    local relay="$5"
    local label="$6"
    local read_dir="${case_dir}/registry-reads/${phase}-${label}"
    mkdir -p "${read_dir}"
    (
        local started_ms ended_ms answered=false cut="" refusal=""
        started_ms="$(epoch_ms)"
        admin_cli_batch "${host}" "${domain}" "${read_dir}" "${former_owner_registry_read_bound}" \
            read "SHOW CREATE RELAY ${relay};" || true
        ended_ms="$(epoch_ms)"
        if batch_read_succeeded "${read_dir}" read; then
            answered=true
            cut="$(sed -n "s/.*'registry_cut' = '\([a-z]*\)'.*/\1/p" "${read_dir}/read.txt" | head -n 1)"
        elif [[ -e "${read_dir}/read.txt" ]]; then
            refusal="$(grep -m 1 -E 'Error:|^error:' "${read_dir}/read.txt" || true)"
        fi
        jq -nc \
            --arg label "${label}" \
            --arg phase "${phase}" \
            --arg domain "${domain}" \
            --arg host "${host}" \
            --argjson started_ms "${started_ms}" \
            --argjson ended_ms "${ended_ms}" \
            --argjson answered "${answered}" \
            --arg cut "${cut}" \
            --arg refusal "${refusal}" \
            '{label: $label, phase: $phase, domain: $domain, host: $host, started_ms: $started_ms,
              ended_ms: $ended_ms, answered: $answered,
              cut: (if $cut == "" then null else $cut end),
              refusal: (if $refusal == "" then null else $refusal end)}' \
            >>"${case_dir}/registry-reads.ndjson"
    ) >"${read_dir}/job.log" 2>&1 &
    registry_read_jobs+=("$!")
}

# Labels the relay of the fixture domain and the relay of the second domain with the `registry_cut`
# value CUT, through HOST, and fails the run unless both changes are acknowledged.
label_registry_cut() {
    local case_dir="$1"
    local host="$2"
    local cut="$3"
    local outcome
    outcome="$(configuration_change "${case_dir}" "chaos_registry_cut_${cut}_baseline" "${host}" chaos_baseline \
        "SET LABELS ON RELAY chaos_records { 'registry_cut' = '${cut}' };" \
        "updated labels on RELAY 'chaos_records'" model)"
    [[ "${outcome}" == acknowledged ]] \
        || recovery_fail product "labelling the fixture relay '${cut}' through ${host} was ${outcome}"
    outcome="$(configuration_change "${case_dir}" "chaos_registry_cut_${cut}_second" "${host}" \
        "${former_owner_registry_domain}" \
        "SET LABELS ON RELAY registry_cut_events { 'registry_cut' = '${cut}' };" \
        "updated labels on RELAY 'registry_cut_events'" model)"
    [[ "${outcome}" == acknowledged ]] \
        || recovery_fail product "labelling the second domain's relay '${cut}' through ${host} was ${outcome}"
}

run_former_owner_restart() {
    local case_dir="${artifact_dir}/former-owner"
    mkdir -p "${case_dir}"
    : >"${case_dir}/changes.ndjson"
    : >"${case_dir}/pre-admission.ndjson"
    recovery_traffic_startup "${case_dir}"

    failure_category=product
    phase 'former owner: settled roles'
    wait_for 'settled, connected cluster' 150 observe_partition_roles "${case_dir}/before"
    verify_node_addresses
    local leader owner_node owner_host leader_host
    leader="$(jq -r '.leader' "${case_dir}/before/role.json")"
    owner_node="$(jq -r '.follower' "${case_dir}/before/role.json")"
    leader_host="nervix-${leader##*-}"
    owner_host="nervix-${owner_node##*-}"
    local owner_address
    owner_address="$(node_address "${owner_host}")"
    local outcome
    outcome="$(configuration_change "${case_dir}" chaos_owner_before "${leader_host}" chaos_baseline \
        'CREATE RESOURCE chaos_owner_before;' "created resource 'chaos_owner_before'")"
    [[ "${outcome}" == acknowledged ]] \
        || recovery_fail product "the control canary before the fault was ${outcome}, not acknowledged"
    # A second domain beside the fixture's, so the majority can advance two domains while the former
    # owner is down, and a read of each shows which revision the node answers from.
    cli_host="${leader_host}"
    run_cli "" "CREATE UNPACED DOMAIN ${former_owner_registry_domain};" \
        >"${case_dir}/registry-domain.txt" 2>&1 \
        || recovery_fail product "creating domain ${former_owner_registry_domain} through ${leader_host} failed"
    run_cli "${former_owner_registry_domain}" "CREATE SCHEMA registry_cut_event ( value U32 );" \
        >"${case_dir}/registry-schema.txt" 2>&1 \
        || recovery_fail product "creating the schema of ${former_owner_registry_domain} through ${leader_host} failed"
    run_cli "${former_owner_registry_domain}" \
        "CREATE RELAY registry_cut_events SCHEMA registry_cut_event UNPARAMETRIZED;" \
        >"${case_dir}/registry-relay.txt" 2>&1 \
        || recovery_fail product "creating the relay of ${former_owner_registry_domain} through ${leader_host} failed"
    label_registry_cut "${case_dir}" "${leader_host}" before
    # A paced domain whose clock ticks verify that an early-restarted former owner publishes no
    # domain clock progress before its post-return scheduler decision.
    run_cli "" "CREATE PACED DOMAIN ${former_owner_clock_domain} WITH PERIOD 500ms SKEW 1s;" \
        >"${case_dir}/clock-domain.txt" 2>&1 \
        || recovery_fail product "creating paced domain ${former_owner_clock_domain} through ${leader_host} failed"
    run_cli "${former_owner_clock_domain}" "START;" \
        >"${case_dir}/clock-start.txt" 2>&1 \
        || recovery_fail product "starting paced domain ${former_owner_clock_domain} through ${leader_host} failed"

    phase "former owner: moving the ingestor, relay and emitter onto ${owner_host}"
    local kind
    for kind in ingestor relay emitter; do
        [[ "$(jq -r --arg kind "${kind}" '.[$kind + "_owner"]' "${case_dir}/before/role.json")" != "${owner_node}" ]] \
            || continue
        outcome="$(configuration_change "${case_dir}" "chaos_owner_move_${kind}" "${leader_host}" chaos_baseline \
            "RELOCATE ${kind^^} $(former_owner_entity "${kind}") ONTO NODE ${owner_node} IGNORE PREFERENCES;" \
            "relocated 1 of 1 execution unit(s) onto node '${owner_node}'" relocation)"
        [[ "${outcome}" == acknowledged ]] \
            || recovery_fail product "relocating the ${kind} onto ${owner_node} was ${outcome}"
    done
    local all_on_owner
    all_on_owner="$(jq -nc --arg owner "${owner_node}" '{ingestor: $owner, relay: $owner, emitter: $owner}')"
    wait_for "${owner_host} owns the ingestor, relay and emitter" "${former_owner_move_bound}" \
        owners_are "${leader_host}" "${case_dir}/owned" "${all_on_owner}"
    wait_for "Kafka ingestion runs on ${owner_host}" 90 ingestion_on "${case_dir}/owned" "${owner_node}"
    local output_owned
    output_owned="$(topic_end_offset chaos_output)"
    wait_for "emitter output advanced through ${owner_host}" 60 topic_progressed chaos_output "${output_owned}" \
        || recovery_fail product "${owner_host} did not deliver output after owning the graph"
    capture_all_metrics "${case_dir}/owned"
    metric_is_positive "${case_dir}/owned/metrics-${owner_host}.txt" \
        'direction="received"' "physical_node_id=\"${owner_node}\"" 'target="chaos_emitter"' \
        || recovery_fail product "${owner_host} metrics do not show it emitting output"
    check_support_containers
    check_other_nodes ""

    phase "former owner: same-name early restart before post-return scheduling decision"
    local clock_observer_pre
    clock_observer_pre="$(former_owner_start_clock_observer "${owner_host}" pre)"
    wait_for "${owner_host} clock observer receives ticks before early restart" 30 \
        former_owner_clock_ticked_since "${clock_observer_pre}" 0 \
        || recovery_fail product "${owner_host} did not publish ticks for ${former_owner_clock_domain} before early restart"
    former_owner_capture_clock_observer "${clock_observer_pre}" "${case_dir}/early-clock-before.log"
    run_bounded 20 docker rm -f "${clock_observer_pre}" >/dev/null 2>&1 || true
    cli_host="${leader_host}"
    run_cli "" 'ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 60s;' \
        >"${case_dir}/early-timeout-raise.txt" 2>&1 \
        || recovery_fail product 'raising NODE_UNAVAILABILITY_TIMEOUT before early restart failed'
    local early_container_id early_container_name leader_container_id
    early_container_id="$(owned_service_container "${owner_host}")" || return 1
    leader_container_id="$(owned_service_container "${leader_host}")" || return 1
    inspect_target "${early_container_id}" "${case_dir}/early-selected.json"
    early_container_name="$(jq -r '.[0].Name | ltrimstr("/")' "${case_dir}/early-selected.json")"
    partition_node_status "${leader_host}" "${case_dir}/early-leader-before.txt" \
        || recovery_fail product "reading ${leader_host} status before early restart failed"
    local early_caught_up_index
    early_caught_up_index="$(jq -r '.last_applied' "${case_dir}/early-leader-before.json")"
    former_owner_align_scheduling_window "${leader_container_id}"
    # Snapshot the pre-SIGKILL Kafka consumer IDs so stale broker entries from the killed process
    # are distinguished from a new consumer opened by the restarted process before its decision.
    consumer_group_snapshot "${case_dir}/early-before-group.json" \
        || recovery_fail product 'reading source consumer group before early restart failed'
    local early_fault_since early_fault_since_ns
    early_fault_since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    early_fault_since_ns="$(date -d "${early_fault_since}" +%s%N)"
    failure_category=injection
    recovery_node_stopped "${early_container_id}"
    run_bounded 30 docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --log-level info \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=node \
        kill --signal SIGKILL --limit 1 "${early_container_name}" \
        >"${case_dir}/early-pumba.txt" 2>&1
    grep -Fq "dryrun=false id=${early_container_id}" "${case_dir}/early-pumba.txt" \
        || recovery_fail injection 'Pumba did not report the early-restarted former owner killed'
    local early_restart_at early_restart_ns
    early_restart_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    early_restart_ns="$(date -d "${early_restart_at}" +%s%N)"
    run_bounded 30 docker start "${early_container_id}" >"${case_dir}/early-docker-start.txt"
    recovery_node_started "${early_container_id}"
    failure_category=product
    # Start a fresh clock observer pinned exclusively to the restarted node so a client session
    # cannot fail over onto a survivor while the restarted node waits for its scheduler decision.
    local clock_observer_name
    clock_observer_name="$(former_owner_start_clock_observer "${owner_host}" post)"
    : >"${case_dir}/early-samples.ndjson"
    local early_sample=0 early_deadline_ms
    early_deadline_ms=$(( $(epoch_ms) + former_owner_early_pause_max_seconds * 1000 ))
    while (( $(epoch_ms) < early_deadline_ms )); do
        sample_former_owner "${case_dir}" "${owner_host}" "${early_container_id}" \
            "${early_restart_at}" "early-${early_sample}" early-samples.ndjson
        early_sample=$((early_sample + 1))
        if node_log_contains "${early_container_id}" "${early_restart_at}" \
            'scheduler_decision_log_index='; then
            break
        fi
        sleep "${former_owner_early_pause_sample_interval}"
    done
    wait_for "${owner_host} reported post-return scheduler admission" "${former_owner_admission_bound}" \
        node_log_contains "${early_container_id}" "${early_restart_at}" \
        'runtime execution admitted after linearizable consensus catch-up' \
        || recovery_finding "${case_dir}" "${owner_host} reported no runtime admission after early restart"
    wait_for "${owner_host} clock observer receives ticks after post-return admission" 30 \
        former_owner_clock_ticked_since "${clock_observer_name}" "${early_restart_ns}" \
        || recovery_finding "${case_dir}" "${owner_host} did not resume clock publication after early restart"
    run_bounded 20 docker logs --since "${early_restart_at}" "${early_container_id}" \
        >"${case_dir}/early-node.log" 2>&1
    trim_file "${case_dir}/early-node.log" 2097152
    former_owner_capture_clock_observer "${clock_observer_name}" "${case_dir}/early-clock.log"
    run_bounded 20 docker rm -f "${clock_observer_name}" >/dev/null 2>&1 || true
    "${script_dir}/verify-recovery-evidence.sh" early-reaffirmation \
        --samples "${case_dir}/early-samples.ndjson" \
        --prior-group "${case_dir}/early-before-group.json" \
        --address "${owner_address}" \
        --log "${case_dir}/early-node.log" \
        --not-before-ns "${early_restart_ns}" \
        --clock-log "${case_dir}/early-clock.log" \
        --caught-up-index "${early_caught_up_index}" \
        --output "${case_dir}/early-reaffirmation.json" \
        || recovery_finding "${case_dir}" "${owner_host} activated standing placement before a matching post-return scheduler decision"
    wait_for "${owner_host} keeps authorized ownership after early restart" "${former_owner_move_bound}" \
        owners_are "${leader_host}" "${case_dir}/early-after" "${all_on_owner}" \
        || recovery_finding "${case_dir}" "authorized owners changed unexpectedly after early restart"
    wait_for "Kafka ingestion runs on ${owner_host} after early restart" 90 \
        ingestion_on "${case_dir}/early-after" "${owner_node}" \
        || recovery_finding "${case_dir}" "Kafka ingestion did not resume on ${owner_host} after early restart"
    local early_output_after
    early_output_after="$(topic_end_offset chaos_output)"
    wait_for "emitter output advanced through ${owner_host} after early restart" 60 \
        topic_progressed chaos_output "${early_output_after}" \
        || recovery_finding "${case_dir}" "${owner_host} did not deliver forward output after early restart"
    cli_host="${leader_host}"
    run_cli "" 'ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 10s;' \
        >"${case_dir}/early-timeout-restore.txt" 2>&1 \
        || recovery_fail product 'restoring NODE_UNAVAILABILITY_TIMEOUT after early restart failed'
    check_support_containers
    check_other_nodes ""

    phase "former owner: SIGKILL of ${owner_host}"
    failure_category=injection
    local node_ids=()
    local host
    for host in "${node_hosts[@]}"; do
        node_ids+=("$(owned_service_container "${host}")")
    done
    run_bounded 20 docker inspect "${node_ids[@]}" >"${case_dir}/before-all-nodes.json"
    record_node_volumes "${case_dir}/volumes-before.json"
    local container_id container_name
    container_id="$(owned_service_container "${owner_host}")" || return 1
    inspect_target "${container_id}" "${case_dir}/selected.json"
    "${script_dir}/verify-crash-evidence.sh" before "${run_id}" "${project_name}" \
        "${owner_host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/selected.json"
    container_name="$(jq -r '.[0].Name | ltrimstr("/")' "${case_dir}/selected.json")"
    run_bounded 20 docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --dry-run --log-level info \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=node \
        kill --signal SIGKILL --limit 1 "${container_name}" \
        >"${case_dir}/pumba-dry-run.txt" 2>&1
    [[ "$(grep -Fc 'msg="killing container"' "${case_dir}/pumba-dry-run.txt")" -eq 1 ]] \
        && grep -Fq "dryrun=true id=${container_id}" "${case_dir}/pumba-dry-run.txt" \
        || recovery_fail injection "Pumba did not resolve exactly the owned ${owner_host} container"
    # The owner must still be the follower that holds the whole graph when the fault lands.
    wait_for 'settled public roles immediately before the SIGKILL' 30 \
        observe_partition_roles "${case_dir}/immediately-before" \
        || recovery_fail injection 'public roles were unavailable immediately before the SIGKILL'
    jq -e --arg owner "${owner_node}" --arg leader "${leader}" '
        .leader == $leader and .ingestor_owner == $owner and .relay_owner == $owner and .emitter_owner == $owner
    ' "${case_dir}/immediately-before/role.json" >/dev/null \
        || recovery_fail injection "the leader or an owner moved off ${owner_node} before the SIGKILL"
    local fault_since fault_since_ns
    fault_since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    fault_since_ns="$(date -d "${fault_since}" +%s%N)"
    jq -n \
        --arg image "${pumba_image_id}" \
        --arg target "${container_name}" \
        --arg container_id "${container_id}" \
        --arg run_id "${run_id}" \
        --arg fault_since "${fault_since}" \
        '{pumba_image_id:$image,command:["pumba","--label","io.nervix.chaos.run="+$run_id,"--label","io.nervix.chaos.role=node","kill","--signal","SIGKILL","--limit","1",$target],target:$target,container_id:$container_id,fault_since:$fault_since,public_role:"immediately-before/role.json"}' \
        >"${case_dir}/fault-command.json"
    recovery_node_stopped "${container_id}"
    run_bounded 30 docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --log-level info \
        --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=node \
        kill --signal SIGKILL --limit 1 "${container_name}" \
        >"${case_dir}/pumba.txt" 2>&1
    grep -Fq "dryrun=false id=${container_id}" "${case_dir}/pumba.txt" \
        || recovery_fail injection 'Pumba did not report the former owner killed'
    inspect_target "${container_id}" "${case_dir}/killed.json"
    node_event_window "${fault_since_ns}" "${container_id}" "${case_dir}/kill-events.ndjson"
    "${script_dir}/verify-crash-evidence.sh" killed "${run_id}" "${project_name}" \
        "${owner_host}" "${image_id}" "${case_dir}/selected.json" \
        "${case_dir}/killed.json" "${case_dir}/kill-events.ndjson"
    check_support_containers
    check_other_nodes "${owner_host}"

    failure_category=product
    phase "former owner: schedule change while ${owner_host} is down"
    wait_for 'survivors agree on a caught-up leader' 90 survivors_settled "${owner_host}" "${case_dir}"
    local survivor_leader survivor_leader_host
    survivor_leader="$(<"${case_dir}/survivor-leader.txt")"
    survivor_leader_host="nervix-${survivor_leader##*-}"
    wait_for 'failover placed the graph on the survivors' "${former_owner_failover_bound}" \
        surviving_owners_ready "${owner_host}" "${case_dir}" "${survivor_leader_host}" \
        || recovery_fail product "the survivors did not take over the work of ${owner_host}"
    # Every unit moves again, through an acknowledged public command, to the survivor that failover
    # did not choose for it.
    local -A current_schedule=()
    for kind in ingestor relay emitter; do
        local failed_over target=""
        failed_over="$(owner_from_description "${case_dir}/${kind}-survivor.attempt.txt")"
        for host in "${node_hosts[@]}"; do
            if [[ "${host}" != "${owner_host}" && "node-${host##*-}" != "${failed_over}" ]]; then
                target="node-${host##*-}"
            fi
        done
        [[ "${target}" =~ ^node-[123]$ ]] || recovery_fail controller "no survivor can take the ${kind}"
        outcome="$(configuration_change "${case_dir}" "chaos_owner_schedule_${kind}" "${survivor_leader_host}" \
            chaos_baseline \
            "RELOCATE ${kind^^} $(former_owner_entity "${kind}") ONTO NODE ${target} IGNORE PREFERENCES;" \
            "relocated 1 of 1 execution unit(s) onto node '${target}'" relocation)"
        [[ "${outcome}" == acknowledged ]] \
            || recovery_fail product "changing the ${kind} schedule while ${owner_host} was down was ${outcome}"
        current_schedule["${kind}"]="${target}"
    done
    # Both domains advance on the majority while the former owner is down.
    label_registry_cut "${case_dir}" "${survivor_leader_host}" after
    local schedule_json
    schedule_json="$(jq -nc \
        --arg ingestor "${current_schedule[ingestor]}" \
        --arg relay "${current_schedule[relay]}" \
        --arg emitter "${current_schedule[emitter]}" \
        '{ingestor: $ingestor, relay: $relay, emitter: $emitter}')"
    printf '%s\n' "${schedule_json}" >"${case_dir}/schedule.json"
    wait_for 'the survivors serve the changed schedule' "${former_owner_move_bound}" \
        owners_are "${survivor_leader_host}" "${case_dir}/scheduled" "${schedule_json}"
    wait_for "Kafka ingestion runs only on ${current_schedule[ingestor]}" "${former_owner_group_bound}" \
        ingestion_on "${case_dir}/scheduled" "${current_schedule[ingestor]}" \
        || recovery_fail product "the source consumer group kept a member at ${owner_address} or did not converge on the scheduled owner"
    local output_scheduled
    output_scheduled="$(topic_end_offset chaos_output)"
    wait_for 'emitter output advanced on the changed schedule' 60 \
        topic_progressed chaos_output "${output_scheduled}" \
        || recovery_fail product 'the survivors did not deliver output on the changed schedule'

    phase "former owner: peer-side isolation of ${owner_host}"
    failure_category=injection
    plan_isolation former-owner "${owner_host}" "${case_dir}/plan.json"
    "${script_dir}/verify-partition-evidence.sh" plan "${case_dir}/plan.json" \
        || recovery_fail controller 'the isolation plan does not block exactly the intended links'
    mkdir -p "${case_dir}/rules-before"
    for host in "${node_hosts[@]}"; do
        [[ "${host}" == "${owner_host}" ]] && continue
        inspect_node_rules "${host}" "${case_dir}/rules-before/${host}.txt"
        "${script_dir}/verify-partition-evidence.sh" rules "${case_dir}/plan.json" "${host}" \
            "${case_dir}/rules-before/${host}.txt" --healed \
            || recovery_fail injection "${host} already carries a qdisc, filter or INPUT rule; refusing to overlap faults"
    done
    for host in "${node_hosts[@]}"; do
        [[ "${host}" == "${owner_host}" ]] && continue
        start_injector "${case_dir}" 1 "${host}" netem "${owner_address}"
        start_injector "${case_dir}" 1 "${host}" iptables "${owner_address}"
    done
    wait_for 'peer-side isolation installed as planned' 30 peer_rules_match_plan "${case_dir}" "${owner_host}" \
        || recovery_fail injection "the peers of ${owner_host} did not carry exactly the planned rules"

    phase "former owner: restart of ${owner_host} behind the isolation"
    local restart_started_at restart_started_ms
    restart_started_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    restart_started_ms="$(epoch_ms)"
    run_bounded 30 docker start "${container_id}" >"${case_dir}/docker-start.txt"
    recovery_node_started "${container_id}"
    inspect_target "${container_id}" "${case_dir}/started.json"
    "${script_dir}/verify-crash-evidence.sh" started "${run_id}" "${project_name}" \
        "${owner_host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/started.json"
    [[ "$(container_address "${container_id}")" == "${owner_address}" ]] \
        || recovery_fail injection "the restarted ${owner_host} did not keep its planned address"
    mkdir -p "${case_dir}/rules-isolated"
    rules_match_plan "${case_dir}/plan.json" "${case_dir}/rules-isolated" \
        || recovery_fail injection 'the restarted former owner or its peers do not carry exactly the planned rules'
    probe_links "${case_dir}/links-isolated.json"
    "${script_dir}/verify-partition-evidence.sh" links "${case_dir}/plan.json" \
        "${case_dir}/links-isolated.json" "${case_dir}/links-isolated-verdict.json" \
        || recovery_fail injection 'the observed links of the restarted former owner differ from the plan'
    local isolation_verified_ms
    isolation_verified_ms="$(epoch_ms)"

    failure_category=product
    phase "former owner: ${owner_host} before startup admission"
    # One read of each advanced domain goes to the isolated former owner now. It answers no graph
    # definition before the node's admission: it is refused with the wait the node is in, or it
    # answers after the admission from the current revision.
    : >"${case_dir}/registry-reads.ndjson"
    local registry_read_jobs=()
    start_registry_read "${case_dir}" "${owner_host}" isolated chaos_baseline chaos_records baseline
    start_registry_read "${case_dir}" "${owner_host}" isolated "${former_owner_registry_domain}" \
        registry_cut_events second
    local output_isolated
    output_isolated="$(topic_end_offset chaos_output)"
    # Samples run until one starts after the declared window, so they cover all of it.
    local sample=0
    local hold_until_ms=$((isolation_verified_ms + isolation_seconds * 1000))
    while true; do
        local sample_started_ms
        sample_started_ms="$(epoch_ms)"
        sample_former_owner "${case_dir}" "${owner_host}" "${container_id}" "${restart_started_at}" \
            "sample-${sample}"
        sample=$((sample + 1))
        ((sample_started_ms < hold_until_ms)) || break
        local pause_ms=$((former_owner_sample_interval * 1000 - ($(epoch_ms) - sample_started_ms)))
        local remaining_ms=$((hold_until_ms - $(epoch_ms)))
        if ((pause_ms > remaining_ms)); then
            pause_ms="${remaining_ms}"
        fi
        if ((pause_ms > 0)); then
            sleep "$((pause_ms / 1000)).$(printf '%03d' $((pause_ms % 1000)))"
        fi
    done
    "${script_dir}/verify-recovery-evidence.sh" pre-admission \
        --samples "${case_dir}/pre-admission.ndjson" --address "${owner_address}" \
        --isolated-at-ms "${isolation_verified_ms}" --min-window-ms "$((isolation_seconds * 1000))" \
        --max-gap-ms "${former_owner_max_sample_gap_ms}" --output "${case_dir}/pre-admission.json" \
        || recovery_finding "${case_dir}" "the isolated former owner ${owner_host} did not stay inert before startup admission"
    topic_progressed chaos_output "${output_isolated}" \
        || recovery_finding "${case_dir}" 'the survivors delivered no output while the former owner was isolated'
    local stale_schedule=null
    if [[ -s "${case_dir}/isolated/sample-0/status-record.json" ]]; then
        stale_schedule="$(jq -c '.owners' "${case_dir}/isolated/sample-0/status-record.json")"
    fi

    heal_partition "${case_dir}" former-owner
    local heal_started_ns=$((heal_started_ms * 1000000))

    failure_category=product
    phase "former owner: ${owner_host} after the isolation healed"
    wait_for "${owner_host} reported runtime admission" "${former_owner_admission_bound}" \
        node_log_contains "${container_id}" "${restart_started_at}" \
        'runtime execution admitted after linearizable consensus catch-up' \
        || recovery_finding "${case_dir}" "${owner_host} reported no runtime admission within ${former_owner_admission_bound}s of healing"
    run_bounded 20 docker logs --since "${restart_started_at}" "${container_id}" \
        >"${case_dir}/node-since-restart.log" 2>&1
    trim_file "${case_dir}/node-since-restart.log" 2097152
    "${script_dir}/verify-recovery-evidence.sh" admission --log "${case_dir}/node-since-restart.log" \
        --not-before-ns "${heal_started_ns}" --pre-admission "${case_dir}/pre-admission.json" \
        --output "${case_dir}/admission.json" \
        || recovery_finding "${case_dir}" "${owner_host} did not prove runtime admission after its isolation healed"
    local job
    for job in "${registry_read_jobs[@]}"; do
        wait "${job}" || true
    done
    # Once admitted, the former owner answers a read of each domain from the revision it caught up to.
    registry_read_jobs=()
    start_registry_read "${case_dir}" "${owner_host}" admitted chaos_baseline chaos_records baseline
    start_registry_read "${case_dir}" "${owner_host}" admitted "${former_owner_registry_domain}" \
        registry_cut_events second
    for job in "${registry_read_jobs[@]}"; do
        wait "${job}" || true
    done
    run_bounded 20 docker logs --since "${restart_started_at}" "${container_id}" \
        >"${case_dir}/node-since-restart.log" 2>&1
    trim_file "${case_dir}/node-since-restart.log" 2097152
    "${script_dir}/verify-recovery-evidence.sh" registry-reads --reads "${case_dir}/registry-reads.ndjson" \
        --expected-reads 2 --expected-cut after \
        --log "${case_dir}/node-since-restart.log" --output "${case_dir}/registry-reads.json" \
        || recovery_finding "${case_dir}" "the former owner ${owner_host} used graph definitions it had not caught up to, or did not answer from the current revision once admitted"
    mkdir -p "${case_dir}/recovered"
    wait_for 'every node rejoined, caught up and connected' "${former_owner_convergence_bound}" \
        cluster_settled_and_connected "${case_dir}/recovered" \
        || recovery_fail product "the cluster did not converge within ${former_owner_convergence_bound}s of healing"
    local convergence_ms="$(( $(epoch_ms) - heal_completed_ms ))"
    wait_for "${owner_host} answers with the changed schedule" 60 \
        owners_are "${owner_host}" "${case_dir}/rejoined" "${schedule_json}" \
        || recovery_finding "${case_dir}" "DESCRIBE through the rejoined ${owner_host} does not report the changed schedule"
    partition_node_status "${owner_host}" "${case_dir}/rejoined/status.txt" \
        || recovery_fail product "the rejoined ${owner_host} did not answer its public status route"
    status_record "${case_dir}/rejoined/status.txt" "${owner_host}" "$(date +%s%N)" \
        >"${case_dir}/rejoined/status-record.json"
    jq -e --argjson schedule "${schedule_json}" '.owners == $schedule' \
        "${case_dir}/rejoined/status-record.json" >/dev/null \
        || recovery_finding "${case_dir}" "the schedule in the rejoined ${owner_host} status differs from the changed schedule"
    wait_for 'Kafka ingestion runs only on the scheduled ingestor owner' "${former_owner_execution_bound}" \
        ingestion_on "${case_dir}/rejoined-group" "${current_schedule[ingestor]}" \
        || recovery_finding "${case_dir}" "Kafka ingestion did not follow the changed schedule after healing"
    local output_healed
    output_healed="$(topic_end_offset chaos_output)"
    wait_for 'emitter output advanced after healing' "${former_owner_delivery_bound}" \
        topic_progressed chaos_output "${output_healed}" \
        || recovery_fail product 'emitter output did not advance after healing'
    local delivery_ms="$(( $(epoch_ms) - heal_completed_ms ))"
    outcome="$(configuration_change "${case_dir}" chaos_owner_after "${owner_host}" chaos_baseline \
        'CREATE RESOURCE chaos_owner_after;' "created resource 'chaos_owner_after'")"
    [[ "${outcome}" == acknowledged ]] \
        || recovery_fail product "the control canary through the rejoined former owner was ${outcome}, not acknowledged"
    for host in "${node_hosts[@]}"; do
        wait_for "control canaries through ${host}" 60 \
            capture_configuration "${host}" "${case_dir}/canaries-after/${host}" \
            chaos_owner_before chaos_owner_after
        jq -e '.resources | all(.[]; . == "present")' "${case_dir}/canaries-after/${host}.json" >/dev/null \
            || recovery_finding "${case_dir}" "an acknowledged control canary is absent through ${host}"
    done

    docker_event_window "${fault_since_ns}" "${case_dir}/node-events.ndjson" --role node \
        || recovery_fail controller 'the live Docker event recording does not cover the fault through recovery'
    "${script_dir}/verify-docker-events.sh" lifecycle --events "${case_dir}/node-events.ndjson" \
        --target "${container_id}" --expect kill:9 --expect die:137 --expect start \
        || recovery_finding "${case_dir}" 'node lifecycle events other than the SIGKILL, exit and explicit start of the former owner occurred'
    other_node_instances_unchanged "${owner_host}" "${case_dir}/before-all-nodes.json" \
        || recovery_finding "${case_dir}" 'a survivor changed its container or process incarnation'
    inspect_target "${container_id}" "${case_dir}/final.json"
    "${script_dir}/verify-crash-evidence.sh" recovered "${run_id}" "${project_name}" \
        "${owner_host}" "${image_id}" "${case_dir}/started.json" "${case_dir}/final.json" \
        || recovery_finding "${case_dir}" "${owner_host} restarted again after the explicit Docker start"
    node_volumes_unchanged "${case_dir}/volumes-before.json" "${case_dir}/volumes-after.json"
    capture_all_metrics "${case_dir}"
    local observer_id
    observer_id="$(owned_service_container observer)" || return 1
    run_bounded 20 docker logs --since "${fault_since}" "${observer_id}" >"${case_dir}/observer.log" 2>&1
    trim_file "${case_dir}/observer.log" 1048576

    jq -n \
        --arg owner "${owner_node}" \
        --arg address "${owner_address}" \
        --arg leader "${leader}" \
        --arg survivor_leader "${survivor_leader}" \
        --arg fault_since "${fault_since}" \
        --argjson schedule "${schedule_json}" \
        --argjson stale_schedule "${stale_schedule}" \
        --argjson isolation_seconds "${isolation_seconds}" \
        --argjson install_ms "$((isolation_verified_ms - restart_started_ms))" \
        --argjson isolation_window_ms "$((heal_started_ms - isolation_verified_ms))" \
        --argjson heal_ms "$((heal_completed_ms - heal_started_ms))" \
        --argjson convergence_ms "${convergence_ms}" \
        --argjson delivery_ms "${delivery_ms}" \
        --slurpfile pre_admission "${case_dir}/pre-admission.json" \
        --slurpfile early_reaffirmation "${case_dir}/early-reaffirmation.json" \
        --slurpfile admission "${case_dir}/admission.json" \
        --slurpfile registry_reads "${case_dir}/registry-reads.json" \
        '{former_owner: $owner, address: $address, leader_before: $leader, survivor_leader: $survivor_leader,
          fault_since: $fault_since, changed_schedule: $schedule,
          schedule_reported_by_isolated_owner: $stale_schedule,
          minimum_isolation_seconds: $isolation_seconds,
          restart_to_verified_isolation_ms: $install_ms, verified_isolation_window_ms: $isolation_window_ms,
          heal_ms: $heal_ms, convergence_after_heal_ms: $convergence_ms,
          delivery_after_heal_ms: $delivery_ms,
          early_reaffirmation: $early_reaffirmation[0],
          pre_admission: $pre_admission[0], admission: $admission[0],
          registry_reads: $registry_reads[0],
          samples: "former-owner/pre-admission.ndjson",
          links: {isolated: "former-owner/links-isolated.json", healed: "former-owner/links-healed.json"},
          node_events: "former-owner/node-events.ndjson",
          findings: "former-owner/findings.ndjson"}' \
        >"${artifact_dir}/results/former-owner-restart-progress.json"

    recovery_final_boundary
}
