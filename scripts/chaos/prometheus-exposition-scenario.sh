#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# prometheus-exposition scenario: drives Kafka rows into a PROMETHEUS EXPOSITION EMITTER while an
# independent interval scraper queries every node's Prometheus endpoint, SIGKILLs the emitter's
# owning node with Pumba, drives post-failover rows onto the new owner, restarts the former owner,
# and verifies:
#   - the metric family moved onto a surviving node,
#   - the counter reset exactly once and grew monotonically afterwards,
#   - no node ever exposed two copies of the family (and at most one node exposed it per round),
#   - no scrape of any live node failed (and the restarted former owner answered 503/connecting
#     only before routes installed, then empty HTTP 200 with no stale family).

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

prom_expo_domain=chaos_prometheus_exposition
prom_expo_topic=chaos_prom_exposition_input
prom_expo_host=chaos-prom.example
prom_expo_path=/metrics
prom_expo_warmup_count=40
prom_expo_probe_count=5
prom_expo_after_count=15
prom_expo_post_failover_min=$((prom_expo_probe_count + prom_expo_after_count))
prom_expo_scrape_interval_ms=250
prom_expo_failover_bound=120
prom_expo_settle_bound=60
prom_expo_leader=''
prom_expo_owner=''
prom_expo_survivor=''
prom_expo_new_owner=''

prom_expo_fail() {
    recovery_fail "$@"
}

prom_expo_cli() {
    run_cli "${prom_expo_domain}" "$1"
}

prom_expo_targets() {
    local targets=()
    local index
    for index in "${!node_hosts[@]}"; do
        targets+=("node-$((index + 1))=${node_hosts[${index}]}:8080")
    done
    local IFS=,
    printf '%s\n' "${targets[*]}"
}

prom_expo_ledger() {
    printf '%s\n' "${artifact_dir}/prometheus-exposition/scrape-ledger.ndjson"
}

prom_expo_write_phase() {
    local phase_name="$1"
    local killed_node="$2"
    local control_dir="${artifact_dir}/endpoints/control"
    mkdir -p "${control_dir}"
    local tmp_file="${control_dir}/prometheus-phase.json.next"
    if [[ -n "${killed_node}" ]]; then
        jq -nc --arg phase "${phase_name}" --arg killed "${killed_node}" \
            '{phase: $phase, killed_node: $killed}' >"${tmp_file}"
    else
        jq -nc --arg phase "${phase_name}" \
            '{phase: $phase, killed_node: null}' >"${tmp_file}"
    fi
    mv "${tmp_file}" "${control_dir}/prometheus-phase.json"
}

prom_expo_read_ledger() {
    local file
    file="$(prom_expo_ledger)"
    local container_id
    container_id="$(owned_service_container prometheus-exposition-scraper)" || return 1
    run_bounded 20 docker logs "${container_id}" 2>/dev/null >"${file}.next" || return 1
    mv "${file}.next" "${file}"
}

prom_expo_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || prom_expo_fail observation 'the cluster status could not be read'
    prom_expo_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${prom_expo_leader}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || prom_expo_fail observation "the cluster reports '${prom_expo_leader}' as its leader"
    prom_expo_owner="${others[0]}"
    prom_expo_survivor="${others[1]}"
    jq -n --arg leader "${prom_expo_leader}" \
        --arg owner "${prom_expo_owner}" \
        --arg survivor "${prom_expo_survivor}" \
        '{leader: $leader, owner: $owner, survivor: $survivor}' >"${case_dir}/nodes.json"
}

prom_expo_produce() {
    local case_dir="$1"
    local phase_name="$2"
    local offset="$3"
    local count="$4"
    local fixture="${artifact_dir}/fixtures/prometheus-exposition-${phase_name}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg phase "${phase_name}" --arg region us \
        --argjson offset "${offset}" --argjson count "${count}" \
        -f "${script_dir}/fixtures/generate-prometheus-exposition.jq" >"${fixture}"
    burst_load_produce "prom-expo-${phase_name}" "${prom_expo_topic}" "${fixture}" batch \
        >"${case_dir}/produce-${phase_name}.txt" 2>&1 \
        || prom_expo_fail observation "could not produce ${phase_name}; see prometheus-exposition/produce-${phase_name}.txt"
}

prom_expo_has_warmup_rounds() {
    prom_expo_read_ledger || return 1
    local ledger
    ledger="$(prom_expo_ledger)"
    [[ -s "${ledger}" ]] || return 1
    jq -e -s '[.[] | select(.kind == "scrape_round" and .phase == "warmup")] | length >= 2' \
        "${ledger}" >/dev/null
}

prom_expo_owner_reached() {
    local node="$1"
    local target="$2"
    prom_expo_read_ledger || return 1
    local ledger
    ledger="$(prom_expo_ledger)"
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --arg node "${node}" --argjson target "${target}" '
        any(.[]; select(.kind == "scrape_round")
            | .nodes[] | select(.node == $node and .status == 200 and .sample_count == 1 and .value >= $target))
    ' "${ledger}" >/dev/null
}

prom_expo_owner_moved_off() {
    local case_dir="$1"
    local away="$2"
    local query_host="nervix-${prom_expo_leader#node-}"
    cli_host="${query_host}" run_cli "${prom_expo_domain}" 'DESCRIBE EMITTER chaos_prom_orders;' \
        >"${case_dir}/describe-after-kill.txt" 2>&1 || return 1
    local current
    current="$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${case_dir}/describe-after-kill.txt")"
    [[ "${current}" =~ ^node-[0-9]+$ && "${current}" != "${away}" ]] || return 1
    prom_expo_new_owner="${current}"
}

prom_expo_restarted_empty_observed() {
    local restarted_node="$1"
    prom_expo_read_ledger || return 1
    local ledger
    ledger="$(prom_expo_ledger)"
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --arg node "${restarted_node}" '
        [.[] | select(.kind == "scrape_round" and .phase == "owner-restarted")
             | .nodes[] | select(.node == $node and .status == 200 and .sample_count == 0 and .type_lines == 0)]
        | length >= 3
    ' "${ledger}" >/dev/null
}

prom_expo_before_kill() {
    prom_expo_write_phase owner-killed "${prom_expo_owner}"
}

prom_expo_scraper_exited() {
    local container_id
    container_id="$(owned_service_container prometheus-exposition-scraper)" || return 1
    load_exited_cleanly "${container_id}"
}

prom_expo_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || prom_expo_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${prom_expo_domain}" \
        --ingestor chaos_prom_in --emitter chaos_prom_orders \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || prom_expo_fail observation "could not read the negative-outcome counters ${label}"
}

run_prometheus_exposition() {
    local case_dir="${artifact_dir}/prometheus-exposition"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    rm -f "${artifact_dir}/endpoints/control/stop-prometheus-scraper"
    recovery_traffic_startup "${case_dir}"

    phase 'prometheus exposition: install and place the graph'
    failure_category=product
    prom_expo_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${prom_expo_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/prometheus-exposition.plexus" \
        "${artifact_dir}/fixtures/prometheus-exposition.plexus"
    prom_expo_cli "$(<"${script_dir}/fixtures/prometheus-exposition.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    prom_expo_cli "RELOCATE INGESTOR chaos_prom_in, RELAY prom_events ONTO NODE ${prom_expo_leader} IGNORE PREFERENCES;" \
        >"${case_dir}/place-leader.txt" 2>&1 \
        || prom_expo_fail product 'the RELOCATE onto the leader was refused; see prometheus-exposition/place-leader.txt'
    prom_expo_cli "RELOCATE EMITTER chaos_prom_orders ONTO NODE ${prom_expo_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/place-owner.txt" 2>&1 \
        || prom_expo_fail product 'the RELOCATE of the exposition emitter was refused; see prometheus-exposition/place-owner.txt'
    prom_expo_cli 'START;' >"${case_dir}/start.txt" 2>&1
    prom_expo_negative_snapshot "${case_dir}" before

    phase 'prometheus exposition: start interval scraper and warmup'
    prom_expo_write_phase warmup ''
    CHAOS_ENDPOINT_TARGETS="$(prom_expo_targets)" \
        CHAOS_PROM_SCRAPE_INTERVAL_MS="${prom_expo_scrape_interval_ms}" \
        compose up --detach --no-deps prometheus-exposition-scraper
    wait_for 'interval scraper recorded warmup rounds' 30 prom_expo_has_warmup_rounds \
        || prom_expo_fail controller 'the Prometheus exposition scraper did not record warmup rounds'
    prom_expo_produce "${case_dir}" warmup 0 "${prom_expo_warmup_count}"
    wait_for "initial owner ${prom_expo_owner} exposes counter >= ${prom_expo_warmup_count}" "${prom_expo_settle_bound}" \
        prom_expo_owner_reached "${prom_expo_owner}" "${prom_expo_warmup_count}" \
        || prom_expo_fail product "initial owner ${prom_expo_owner} did not expose counter >= ${prom_expo_warmup_count}"

    phase 'prometheus exposition: SIGKILL owner and verify failover with counter reset'
    local owner_host="nervix-${prom_expo_owner#node-}"
    mkdir -p "${case_dir}/kill"
    node_fault_kill_inject "${case_dir}/kill" 15 prom_expo_before_kill "${owner_host}"
    wait_for "emitter chaos_prom_orders moved off ${prom_expo_owner}" "${prom_expo_failover_bound}" \
        prom_expo_owner_moved_off "${case_dir}" "${prom_expo_owner}" \
        || prom_expo_fail product "emitter chaos_prom_orders did not move off ${prom_expo_owner}"
    # Send a small probe batch first so the scraper observes the counter strictly below the
    # pre-crash total (proving the single reset), then send the remaining batch to confirm
    # monotonic growth on the new owner.
    prom_expo_produce "${case_dir}" probe "${prom_expo_warmup_count}" "${prom_expo_probe_count}"
    wait_for "new owner ${prom_expo_new_owner} exposes counter >= ${prom_expo_probe_count}" "${prom_expo_settle_bound}" \
        prom_expo_owner_reached "${prom_expo_new_owner}" "${prom_expo_probe_count}" \
        || prom_expo_fail product "new owner ${prom_expo_new_owner} did not expose post-failover probe rows"
    prom_expo_produce "${case_dir}" after \
        "$((prom_expo_warmup_count + prom_expo_probe_count))" "${prom_expo_after_count}"
    wait_for "new owner ${prom_expo_new_owner} exposes counter >= ${prom_expo_post_failover_min}" "${prom_expo_settle_bound}" \
        prom_expo_owner_reached "${prom_expo_new_owner}" "${prom_expo_post_failover_min}" \
        || prom_expo_fail product "new owner ${prom_expo_new_owner} did not reach post-failover total ${prom_expo_post_failover_min}"

    phase 'prometheus exposition: restart former owner and verify empty 200'
    prom_expo_write_phase owner-restarted ''
    node_fault_kill_restart "${case_dir}/kill" "${owner_host}"
    wait_for "restarted former owner ${prom_expo_owner} serves empty 200 exposition" 90 \
        prom_expo_restarted_empty_observed "${prom_expo_owner}" \
        || prom_expo_fail product "restarted former owner ${prom_expo_owner} did not serve empty 200 exposition"

    phase 'prometheus exposition: stop scraper and judge evidence'
    touch "${artifact_dir}/endpoints/control/stop-prometheus-scraper"
    wait_for 'interval scraper stopped cleanly' 30 prom_expo_scraper_exited \
        || prom_expo_fail controller 'the Prometheus exposition scraper did not stop cleanly'
    prom_expo_read_ledger \
        || prom_expo_fail controller 'could not read the Prometheus exposition scrape ledger'
    local scraper_id
    scraper_id="$(owned_service_container prometheus-exposition-scraper)" || true
    if [[ -n "${scraper_id}" ]]; then
        run_bounded 20 docker logs "${scraper_id}" 1>/dev/null 2>"${case_dir}/scraper.stderr" || true
    fi
    prom_expo_negative_snapshot "${case_dir}" after

    jq -n --arg initial_owner "${prom_expo_owner}" \
        --arg new_owner "${prom_expo_new_owner}" \
        --argjson warmup_count "${prom_expo_warmup_count}" \
        --argjson post_failover_min "${prom_expo_post_failover_min}" \
        '{
            initial_owner: $initial_owner,
            new_owner: $new_owner,
            warmup_count: $warmup_count,
            post_failover_min: $post_failover_min
        }' >"${case_dir}/meta.json"

    local status=0
    python3 -B -I "${script_dir}/verify_prometheus_exposition.py" \
        --ledger "$(prom_expo_ledger)" \
        --meta "${case_dir}/meta.json" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --result "${case_dir}/verdict.json" \
        >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || prom_expo_fail observation 'could not judge the prometheus-exposition evidence; see prometheus-exposition/verdict.txt'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see prometheus-exposition/verdict.json"
    done < <(jq -r '.symptoms[] | .name + ": " + .detail' "${case_dir}/verdict.json")

    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/prometheus-exposition-progress.json"
}
