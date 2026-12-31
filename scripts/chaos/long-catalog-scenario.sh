#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# long-catalog scenario: a quiet branch-keyed deduplicator whose branch checkpoint catalog spans
# several pages loses its initial replica, a third server replaces that replica at one catalog page
# per catch-up round with no new input arriving, and then the owner is lost, judged by a strict
# ledger of the payments that passed.
#
# The domain chaos_long_catalog installs fixtures/long-catalog.plexus: an acknowledged Kafka source
# feeds a parametrized deduplicator that drops a customer's repeated payment. The ingestor pads each
# customer name to 4 KiB as the branch key so one 2 MiB catalog page holds 15 branches and 64
# customers span 5 catalog pages. compose.long-catalog.yaml sets
# --state-replica-catch-up-pages-per-pass=1 and spaces branch expiration scans an hour apart, and
# run-baseline.sh sets the state snapshot interval to 1h with 1 state replica, so no periodic offer
# wakes the replacement replica while the graph node is quiet.
#
#   replacement      the cluster leader, which stays up throughout so no election disturbs the run.
#                    Starts cordoned so it holds no copy until the initial replica is lost, then
#                    replaces the replica and finally takes the deduplicator over
#   owner            runs the deduplicator and its parametrizer partition until the final kill
#   initial_replica  keeps the first replica while the 64 customers arrive, then is killed so
#                    replacement takes its place, and restarts cordoned to preserve Raft quorum
#
# The verdict is strict: every customer's first payment and every new sentinel payment arrives
# exactly once, and no repeated payment passes. branches-forgotten names the customers whose
# repeated payment passed because the replacement replica stopped after one catalog page.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

long_catalog_domain=chaos_long_catalog
long_catalog_group=chaos_long_catalog
long_catalog_input_topic=chaos_long_catalog_input
long_catalog_output_topic=chaos_long_catalog_output
long_catalog_deduplicator=long_catalog_dedup
long_catalog_parametrizer=by_catalog_customer
long_catalog_customers=64
long_catalog_sentinels=(1 20 40 64)
# Let the replacement replica read all five catalog pages with no incoming input.
long_catalog_follow_seconds=10
long_catalog_outage_seconds=5
# External bounds, in seconds.
long_catalog_settle_bound=240
long_catalog_placement_bound=120
long_catalog_return_bound=180
# The nodes' parts, set by long_catalog_choose_nodes, and the run's case directory.
long_catalog_replacement=''
long_catalog_owner=''
long_catalog_initial_replica=''
long_catalog_dir=''

long_catalog_phase() {
    phase "long catalog: $1"
}

long_catalog_cli() {
    run_cli "${long_catalog_domain}" "$1"
}

# A node named node-N runs in the Compose service nervix-N.
long_catalog_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

# Gives every node its part from the cluster's status in CASE_DIR. The cluster leader is the
# replacement replica so it stays up through both follower kills without a leader election.
long_catalog_choose_nodes() {
    local case_dir="$1"
    local node
    local others=()
    long_catalog_replacement="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${long_catalog_replacement}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster reports '${long_catalog_replacement}' as its leader"
    long_catalog_owner="${others[0]}"
    long_catalog_initial_replica="${others[1]}"
    cli_host="$(long_catalog_host "${long_catalog_replacement}")"
    jq -n --arg replacement "${long_catalog_replacement}" --arg owner "${long_catalog_owner}" \
        --arg initial_replica "${long_catalog_initial_replica}" \
        '{replacement: $replacement, owner: $owner, initial_replica: $initial_replica}' \
        >"${case_dir}/nodes.json"
}

# Runs STATEMENT, CORDON or UNCORDON, for NODE. CASE_DIR keeps the answers.
long_catalog_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || recovery_fail product "${statement} NODE ${node} failed; see long-catalog/cordons.txt"
}

# True when SHOW CLUSTER STATUS reports that OWNER runs the deduplicator and, when REPLICA is
# named, that REPLICA keeps its copy. FILE keeps the answer.
long_catalog_placed() {
    local file="$1"
    local owner="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${long_catalog_domain}" \
        --arg dedup "${long_catalog_deduplicator}" \
        --arg owner "${owner}" --arg replica "${replica}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $dedup)]
        | length == 1
          and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Installs the graph while replacement is cordoned so only owner and initial_replica host the
# deduplicator and its parametrizer partition.
long_catalog_install() {
    local case_dir="$1"
    long_catalog_phase 'install the graph'
    failure_category=product
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || recovery_fail observation 'the cluster status could not be read'
    long_catalog_choose_nodes "${case_dir}"
    domain_cli_command "RELOCATE RELAY chaos_records ONTO NODE ${long_catalog_replacement} IGNORE PREFERENCES;" \
        >"${case_dir}/place-baseline.txt" 2>&1 \
        || recovery_fail product 'the baseline relay could not be moved; see long-catalog/place-baseline.txt'
    long_catalog_cordon "${case_dir}" CORDON "${long_catalog_replacement}"
    cli_command "CREATE UNPACED DOMAIN ${long_catalog_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/long-catalog.plexus" "${artifact_dir}/fixtures/long-catalog.plexus"
    long_catalog_cli "$(<"${artifact_dir}/fixtures/long-catalog.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    long_catalog_cli "RELOCATE DEDUPLICATOR ${long_catalog_deduplicator} ONTO NODE ${long_catalog_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/move-dedup.txt" 2>&1 \
        || recovery_fail product 'the deduplicator could not be moved; see long-catalog/move-dedup.txt'
    long_catalog_cli 'START;' >"${case_dir}/start.txt" 2>&1
    wait_for "the deduplicator on ${long_catalog_owner}, copied to ${long_catalog_initial_replica}" \
        "${long_catalog_placement_bound}" long_catalog_placed "${case_dir}/status-initial.txt" \
        "${long_catalog_owner}" "${long_catalog_initial_replica}" \
        || recovery_fail product "the deduplicator did not take its initial nodes; see long-catalog/status-initial.txt"
}

# Writes COUNT customers starting at FIRST with SEQUENCE (and AGAIN flag) to FILE.
long_catalog_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson first "$1" --argjson count "$2" \
        --argjson sequence "$3" --argjson again "$4" \
        -f "${script_dir}/fixtures/generate-long-catalog.jq" >"$5"
}

# Writes the payments of STEP, first or again, to FILE.
long_catalog_step_fixture() {
    local step="$1"
    local file="$2"
    if [[ "${step}" == first ]]; then
        long_catalog_fixture 1 "${long_catalog_customers}" 1 false "${file}"
        return
    fi
    long_catalog_fixture 1 "${long_catalog_customers}" 1 true "${file}"
    local customer
    for customer in "${long_catalog_sentinels[@]}"; do
        long_catalog_fixture "${customer}" 1 2 false "${file}.sentinel"
        cat "${file}.sentinel" >>"${file}"
    done
    rm -f "${file}.sentinel"
}

# True once the source has confirmed every payment its topic holds and the output holds at least
# EXPECTED. Appends each observation to CASE_DIR/settle.ndjson.
long_catalog_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed delivered
    end="$(topic_end_offset "${long_catalog_input_topic}")" || return 1
    committed="$(burst_load_committed "${long_catalog_group}" "${long_catalog_input_topic}")" \
        || return 1
    delivered="$(topic_end_offset "${long_catalog_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson delivered "${delivered}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed, delivered: $delivered,
          expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected))
}

# Produces the payments of STEP and waits until the source has confirmed them and the output holds
# at least EXPECTED payments.
long_catalog_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local fixture="${artifact_dir}/fixtures/long-catalog-${step}.ndjson"
    long_catalog_step_fixture "${step}" "${fixture}"
    burst_load_produce long-catalog "${long_catalog_input_topic}" "${fixture}"
    wait_for "long-catalog ${step} settled" "${long_catalog_settle_bound}" \
        long_catalog_settled "${case_dir}" "${step}" "${expected}" \
        || jq -nc --arg step "${step}" '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"
}

long_catalog_observe() {
    local case_dir="$1"
    local label="$2"
    long_catalog_cli "DESCRIBE DEDUPLICATOR ${long_catalog_deduplicator};" \
        >"${case_dir}/deduplicator-${label}.txt" 2>&1 || true
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status-${label}.txt" 2>&1 || true
}

# While the initial replica is down: replacement becomes the new replica of the quiet graph node,
# initial_replica is cordoned before it returns, and replacement catches up across all 5 pages.
long_catalog_while_initial_replica_lost() {
    local case_dir="${long_catalog_dir}"
    long_catalog_phase 'the replacement replica joins the quiet graph node'
    wait_for "the deduplicator copied to ${long_catalog_replacement}" \
        "${long_catalog_placement_bound}" long_catalog_placed "${case_dir}/status-replica-replaced.txt" \
        "${long_catalog_owner}" "${long_catalog_replacement}" \
        || recovery_fail product "the replacement node did not become the replica; see long-catalog/status-replica-replaced.txt"
    long_catalog_cordon "${case_dir}" CORDON "${long_catalog_initial_replica}"
    sleep "${long_catalog_follow_seconds}"
    long_catalog_observe "${case_dir}" replica-replaced
}

# True when the restarted initial replica is back in membership and connected while remaining
# cordoned, and the deduplicator still runs on OWNER with REPLICA keeping its copy.
long_catalog_rejoined() {
    local file="$1"
    local owner="$2"
    local replica="$3"
    local cordoned="$4"
    long_catalog_placed "${file}" "${owner}" "${replica}" || return 1
    grep -Fxq 'raft.lost_nodes: (none)' "${file}" || return 1
    grep -Fxq "raft.cordoned_nodes: ${cordoned}" "${file}" || return 1
    grep -Eq "^- ${owner}: .* status=connected$" "${file}" || return 1
    grep -Eq "^- ${cordoned}: .* status=connected$" "${file}" || return 1
}

# Kills the initial replica so replacement takes its place, then lets initial_replica return
# cordoned so Raft quorum holds when the owner is lost next.
long_catalog_replace_replica() {
    local case_dir="$1"
    local replace_dir="${case_dir}/replace-replica"
    mkdir -p "${replace_dir}/settled"
    long_catalog_phase 'lose the initial replica'
    long_catalog_cordon "${case_dir}" UNCORDON "${long_catalog_replacement}"
    node_fault_kill "${replace_dir}" "$(long_catalog_host "${long_catalog_initial_replica}")" \
        "${long_catalog_outage_seconds}" '' long_catalog_while_initial_replica_lost
    long_catalog_phase 'the initial replica returns cordoned'
    cli_host="$(long_catalog_host "${long_catalog_replacement}")"
    wait_for "the initial replica back cordoned with ${long_catalog_replacement} still the replica" \
        "${long_catalog_return_bound}" long_catalog_rejoined "${case_dir}/status-before-owner-loss.txt" \
        "${long_catalog_owner}" "${long_catalog_replacement}" "${long_catalog_initial_replica}" \
        || recovery_fail product "the initial replica did not rejoin cordoned; see long-catalog/status-before-owner-loss.txt"
    node_fault_check_events "${replace_dir}"
}

# While the owner is down: replacement takes the deduplicator over, every customer's first payment
# is sent again, and four sentinel payments verify that early and late branches still pass new work.
long_catalog_while_owner_lost() {
    local case_dir="${long_catalog_dir}"
    long_catalog_phase 'the replacement replica takes over'
    wait_for "the deduplicator on ${long_catalog_replacement}" "${long_catalog_placement_bound}" \
        long_catalog_placed "${case_dir}/status-taken-over.txt" "${long_catalog_replacement}" \
        || recovery_fail product "the deduplicator did not fail over onto ${long_catalog_replacement}; see long-catalog/status-taken-over.txt"
    long_catalog_observe "${case_dir}" taken-over
    long_catalog_phase 'every customer payment a second time'
    long_catalog_send "${case_dir}" again \
        "$((long_catalog_customers + ${#long_catalog_sentinels[@]}))"
    long_catalog_observe "${case_dir}" repeated
}

# Kills the owner, runs the repeat check on the promoted replacement, and brings the cluster back.
long_catalog_lose_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    long_catalog_phase 'lose the owner'
    node_fault_kill "${loss_dir}" "$(long_catalog_host "${long_catalog_owner}")" \
        "${long_catalog_outage_seconds}" '' long_catalog_while_owner_lost
    long_catalog_phase 'the owner starts again'
    long_catalog_cordon "${case_dir}" UNCORDON "${long_catalog_initial_replica}"
    wait_for 'the whole cluster' "${long_catalog_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the owner started again'
    cli_host="$(long_catalog_host "${long_catalog_replacement}")"
    node_fault_check_events "${loss_dir}"
}

long_catalog_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || recovery_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${long_catalog_domain}" \
        --ingestor long_catalog_reader --emitter long_catalog_writer \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || recovery_fail observation "could not read the negative-outcome counters ${label}"
}

long_catalog_collect() {
    local case_dir="$1"
    burst_load_accepted long-catalog "${long_catalog_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${long_catalog_output_topic}")" \
        || recovery_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${long_catalog_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || recovery_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the output ledger does not hold its ${end} payments"
}

long_catalog_judge() {
    local case_dir="$1"
    local keep
    jq -sc -f "${script_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${case_dir}/first.ndjson"
    for keep in repeats rest; do
        jq -nc --arg keep "${keep}" --slurpfile delivered "${case_dir}/delivered.ndjson" \
            --slurpfile accepted "${case_dir}/accepted.ndjson" --slurpfile first "${case_dir}/first.ndjson" \
            -f "${script_dir}/repeated-payments.jq" >"${case_dir}/delivered-${keep}.ndjson" \
            || recovery_fail observation 'the repeated payments could not be told from the first ones'
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered-rest.ndjson" \
        --result "${case_dir}/delivery.json" --source "payments=${case_dir}/first.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation 'the delivery ledger could not be verified; see long-catalog/delivery.txt'
    jq -n --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" -f "${script_dir}/verify-long-catalog.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the long-catalog evidence'
}

long_catalog_verify() {
    local case_dir="$1"
    long_catalog_phase verdict
    failure_category=observation
    long_catalog_collect "${case_dir}"
    long_catalog_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see long-catalog/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_long_catalog() {
    long_catalog_dir="${artifact_dir}/long-catalog"
    local case_dir="${long_catalog_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    long_catalog_install "${case_dir}"
    long_catalog_negative_snapshot "${case_dir}" before
    long_catalog_phase 'the payments the deduplicator sees first'
    long_catalog_send "${case_dir}" first "${long_catalog_customers}"
    long_catalog_cli 'SYNC DURABLE TO OWNER CANCEL AFTER 60s;' \
        >"${case_dir}/sync-first.txt" 2>&1 \
        || recovery_fail product 'the owner did not save the initial branch catalog. See long-catalog/sync-first.txt'
    long_catalog_observe "${case_dir}" first

    long_catalog_replace_replica "${case_dir}"
    long_catalog_lose_owner "${case_dir}"
    long_catalog_negative_snapshot "${case_dir}" after
    long_catalog_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/long-catalog-progress.json"
}
