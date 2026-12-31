#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# interrupted-copy scenario: the link between a deduplicator's node and the node that is to keep the
# copy of its state breaks while the first copy is on its way, and the deduplicator's node is lost
# later on, judged by a strict ledger of the payments that passed.
#
# The domain chaos_interrupted installs fixtures/interrupted-copy.plexus: an acknowledged Kafka source
# feeds a deduplicator that drops a repeated payment. It remembers each payment by a key of 8 KiB, so
# a few thousand payments make a state that takes a while to copy. Nothing in the domain has
# branches, and one state replica follows the deduplicator. The nodes have three parts:
#
#   relaying  the node that leads the cluster. It runs the source, the relay the source fills and the
#             emitter, answers the controller, and reaches both other nodes throughout, so neither of
#             them is taken for lost while the link between them is cut
#   owner     runs the deduplicator and the relay it fills, and is killed in the end
#   replica   is to keep the copy, and takes the deduplicator over
#
#   first     the deduplicator sees 4,000 payments on the owner, without a replica: no other node
#             takes new units yet
#   join      the replica's node takes new units too. It gets the copy to keep, and asks for it for
#             the first time. No payment comes in from here on, so nothing else tells the replica
#             about the state
#   cuts      the owner's packets take 700 ms to the replica, which stretches a copy to about half a
#             minute. As soon as a part of it has arrived, the replica's packets to the owner are
#             dropped until both nodes have given up the connections between them. Then the link is
#             whole again. The next copies that start are cut the same way, up to four in all
#   copy      no fault is left, and both nodes are connected. The run waits for a whole copy
#   loss      the owner is killed, and the replica takes the deduplicator over
#   again     every payment is sent a second time, and 200 new ones with them
#
# Both servers live on and are connected again after every cut, so the replica must ask for the copy
# again until it has it. One that gives up has no copy when the owner is lost, and the deduplicator
# starts from nothing: every second payment passes. The run cuts more than one copy because an offer
# that waits while a copy is on its way makes the replica ask once more by itself, so a link that
# breaks only once can leave a replica that gives up with a whole copy.
#
# The verdict is strict: every payment, the new ones included, passes exactly once.
# payments-forgotten counts the payments whose second one passed, and copy-abandoned names a replica
# that took no whole copy although both nodes were connected.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

interrupted_copy_domain=chaos_interrupted
interrupted_copy_group=chaos_interrupted
interrupted_copy_input_topic=chaos_interrupted_input
interrupted_copy_output_topic=chaos_interrupted_output
interrupted_copy_deduplicator=interrupted_dedup
interrupted_copy_payments=4000
interrupted_copy_new_payments=200
# The length fixtures/interrupted-copy.plexus pads the key of a payment to. A copy holds every key
# whole, so it has at least the bytes of all of them.
interrupted_copy_key_bytes=8192
interrupted_copy_state_bytes=$((interrupted_copy_payments * interrupted_copy_key_bytes))
# A copy is on its way once the replica's node has received this much of it. The other copies that
# node receives, such as the branch lists of the baseline graph, are far smaller.
interrupted_copy_started_bytes=262144
interrupted_copy_cuts=4
interrupted_copy_link_delay_ms=700
# How long a cut lasts. A node pings each connection every half of the 15-second unavailability
# timeout and waits a quarter of it for the answer, so it gives a silent connection up after at most
# 11.25 seconds.
interrupted_copy_cut_seconds=15
# The longest a fault may last if the controller never heals it.
interrupted_copy_fault_lifetime=900
# How long the run lets the replica store the copy it received, before it takes the owner away. No
# public read shows what a replica holds, so the hold is the scenario's own step.
interrupted_copy_follow_seconds=5
interrupted_copy_outage_seconds=5
# External bounds, in seconds.
interrupted_copy_settle_bound=240
interrupted_copy_start_bound=60
interrupted_copy_connected_bound=120
interrupted_copy_whole_bound=60
interrupted_copy_takeover_bound=120
interrupted_copy_return_bound=180
# The nodes' parts, set by interrupted_copy_choose_nodes, and the run's case directory, which the
# step held inside the outage reads.
interrupted_copy_relaying=''
interrupted_copy_owner=''
interrupted_copy_replica=''
interrupted_copy_dir=''

interrupted_copy_phase() {
    phase "interrupted copy: $1"
}

interrupted_copy_cli() {
    run_cli "${interrupted_copy_domain}" "$1"
}

# A node named node-N runs in the Compose service nervix-N.
interrupted_copy_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

# Gives every node its part from the cluster's status in CASE_DIR, and lets the relaying node answer
# the controller.
interrupted_copy_choose_nodes() {
    local case_dir="$1"
    local node
    local others=()
    interrupted_copy_relaying="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${interrupted_copy_relaying}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster reports '${interrupted_copy_relaying}' as its leader"
    interrupted_copy_owner="${others[0]}"
    interrupted_copy_replica="${others[1]}"
    cli_host="$(interrupted_copy_host "${interrupted_copy_relaying}")"
    jq -n --arg relaying "${interrupted_copy_relaying}" --arg owner "${interrupted_copy_owner}" \
        --arg replica "${interrupted_copy_replica}" \
        '{relaying: $relaying, owner: $owner, replica: $replica}' >"${case_dir}/nodes.json"
}

# Runs STATEMENT, CORDON or UNCORDON, for NODE. CASE_DIR keeps the answers.
interrupted_copy_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || recovery_fail product "${statement} NODE ${node} failed; see interrupted-copy/cordons.txt"
}

# Installs the graph while only the relaying node takes new units, so all of it runs there. Then only
# the owner takes new units, and the deduplicator moves there, with the relay it has to run together
# with, before the domain starts. It has no replica yet. The baseline's relay moves to the relaying
# node: its records then cross no link the run cuts.
interrupted_copy_install() {
    local case_dir="$1"
    interrupted_copy_phase 'install the graph'
    failure_category=product
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || recovery_fail observation 'the cluster status could not be read'
    interrupted_copy_choose_nodes "${case_dir}"
    domain_cli_command "RELOCATE RELAY chaos_records ONTO NODE ${interrupted_copy_relaying} IGNORE PREFERENCES;" \
        >"${case_dir}/place-baseline.txt" 2>&1 \
        || recovery_fail product 'the baseline relay could not be moved; see interrupted-copy/place-baseline.txt'
    interrupted_copy_cordon "${case_dir}" CORDON "${interrupted_copy_owner}"
    interrupted_copy_cordon "${case_dir}" CORDON "${interrupted_copy_replica}"
    cli_command "CREATE UNPACED DOMAIN ${interrupted_copy_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/interrupted-copy.plexus" "${artifact_dir}/fixtures/interrupted-copy.plexus"
    interrupted_copy_cli "$(<"${artifact_dir}/fixtures/interrupted-copy.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    interrupted_copy_cordon "${case_dir}" UNCORDON "${interrupted_copy_owner}"
    interrupted_copy_cordon "${case_dir}" CORDON "${interrupted_copy_relaying}"
    interrupted_copy_cli "RELOCATE DEDUPLICATOR ${interrupted_copy_deduplicator} ONTO NODE ${interrupted_copy_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/move.txt" 2>&1 \
        || recovery_fail product 'the deduplicator could not be moved; see interrupted-copy/move.txt'
    interrupted_copy_cli 'START;' >"${case_dir}/start.txt" 2>&1
}

# Writes COUNT payments, numbered from FIRST, to FILE, as their first ones or AGAIN.
interrupted_copy_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson first "$1" --argjson count "$2" --argjson again "$3" \
        -f "${script_dir}/fixtures/generate-interrupted-copy.jq" >"$4"
}

# Writes the payments of STEP, first or again, to FILE.
interrupted_copy_step_fixture() {
    local step="$1"
    local file="$2"
    if [[ "${step}" == first ]]; then
        interrupted_copy_fixture 1 "${interrupted_copy_payments}" false "${file}"
        return
    fi
    interrupted_copy_fixture 1 "${interrupted_copy_payments}" true "${file}"
    interrupted_copy_fixture "$((interrupted_copy_payments + 1))" "${interrupted_copy_new_payments}" \
        false "${file}.new"
    cat "${file}.new" >>"${file}"
    rm -f "${file}.new"
}

# True once the source has confirmed every payment its topic holds and the output holds at least
# EXPECTED. Appends each observation to CASE_DIR/settle.ndjson.
interrupted_copy_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed delivered
    end="$(topic_end_offset "${interrupted_copy_input_topic}")" || return 1
    committed="$(burst_load_committed "${interrupted_copy_group}" "${interrupted_copy_input_topic}")" \
        || return 1
    delivered="$(topic_end_offset "${interrupted_copy_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson delivered "${delivered}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed, delivered: $delivered,
          expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected))
}

# Produces the payments of STEP and waits until the source has confirmed them and the output holds
# at least EXPECTED payments. A step that does not settle is recorded and the run goes on: the
# verdict judges what the output holds.
interrupted_copy_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local fixture="${artifact_dir}/fixtures/interrupted-copy-${step}.ndjson"
    interrupted_copy_step_fixture "${step}" "${fixture}"
    burst_load_produce interrupted-copy "${interrupted_copy_input_topic}" "${fixture}"
    wait_for "interrupted-copy ${step} settled" "${interrupted_copy_settle_bound}" \
        interrupted_copy_settled "${case_dir}" "${step}" "${expected}" \
        || jq -nc --arg step "${step}" '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"
}

# Keeps what the deduplicator and the cluster report as LABEL. The observation is evidence for the
# verdict's reader and never judged: a refused read is kept too.
interrupted_copy_observe() {
    local case_dir="$1"
    local label="$2"
    interrupted_copy_cli "DESCRIBE DEDUPLICATOR ${interrupted_copy_deduplicator};" \
        >"${case_dir}/deduplicator-${label}.txt" 2>&1 || true
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status-${label}.txt" 2>&1 || true
}

# True when SHOW CLUSTER STATUS reports that OWNER runs the deduplicator and, when REPLICA is named,
# that exactly this node keeps its copy, that no node is lost and that the relaying node still leads
# the cluster. FILE keeps the answer.
interrupted_copy_placed() {
    local file="$1"
    local owner="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    if [[ -n "${replica}" ]]; then
        grep -Fxq 'raft.lost_nodes: (none)' "${file}" || return 1
        [[ "$(status_value "${file}" raft.current_leader)" == "${interrupted_copy_relaying}" ]] || return 1
    fi
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${interrupted_copy_domain}" \
        --arg name "${interrupted_copy_deduplicator}" --arg owner "${owner}" --arg replica "${replica}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $name)]
        | length == 1 and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Prints the bytes of streamed transfers that the replica's node had received when FILE, a scrape of
# its metrics, was taken.
interrupted_copy_received() {
    local received
    received="$(metric_value "$1" nervix_interconnect_bulk_bytes_total 'class="bulk"' 'direction="received"')"
    [[ "${received}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${received}"
}

# Prints the bulk connections that the replica's node had seen end when FILE was taken.
interrupted_copy_connections_ended() {
    local ended
    ended="$(metric_value "$1" nervix_interconnect_connection_failures_total 'class="bulk"' 'reason="closed"')"
    [[ "${ended}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${ended}"
}

# Records the metrics of the replica's node into FILE.
interrupted_copy_scrape() {
    local host
    host="$(interrupted_copy_host "${interrupted_copy_replica}")"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "$1"
}

# True once the replica's node has received at least BYTES more than the scrape BASE shows. FILE keeps
# the scrape that says so.
interrupted_copy_received_since() {
    local base="$1"
    local bytes="$2"
    local file="$3"
    interrupted_copy_scrape "${file}" || return 1
    local before now
    before="$(interrupted_copy_received "${base}")" || return 1
    now="$(interrupted_copy_received "${file}")" || return 1
    ((now - before >= bytes))
}

# Slows the link from the owner to the replica down, and lets the replica's node take new units. Graph
# nodes that have to run together get a replica as soon as a node can take one, so the replica starts
# its first copy, and the slow link stretches it.
interrupted_copy_join() {
    local case_dir="$1"
    interrupted_copy_phase 'the first copy'
    node_fault_netem_start "${case_dir}" "${run_id}-slow-link" \
        "$(interrupted_copy_host "${interrupted_copy_owner}")" node \
        "$(node_address "$(interrupted_copy_host "${interrupted_copy_replica}")")" \
        "${interrupted_copy_fault_lifetime}" "delay ${interrupted_copy_link_delay_ms}ms" \
        delay --time "${interrupted_copy_link_delay_ms}" --jitter 0 --correlation 0
    interrupted_copy_scrape "${case_dir}/metrics-before-copy.txt" \
        || recovery_fail observation "the metrics of ${interrupted_copy_replica} could not be read before its first copy"
    interrupted_copy_cordon "${case_dir}" UNCORDON "${interrupted_copy_replica}"
}

# Appends the record of cut CUT to CASE_DIR/cuts.ndjson, from the scrapes before the copy started
# (BASE), when a part of it had arrived (STARTED) and at the end of the cut (ENDED).
interrupted_copy_record_cut() {
    local case_dir="$1"
    local cut="$2"
    local base="$3"
    local started="$4"
    local ended="$5"
    local before at_start at_end ended_before ended_after
    before="$(interrupted_copy_received "${base}")" \
        && at_start="$(interrupted_copy_received "${started}")" \
        && at_end="$(interrupted_copy_received "${ended}")" \
        && ended_before="$(interrupted_copy_connections_ended "${started}")" \
        && ended_after="$(interrupted_copy_connections_ended "${ended}")" || return 1
    jq -nc --argjson cut "${cut}" --argjson before "${before}" --argjson at_start "${at_start}" \
        --argjson at_end "${at_end}" --argjson ended_before "${ended_before}" \
        --argjson ended_after "${ended_after}" --argjson state "${interrupted_copy_state_bytes}" \
        --argjson at_ms "$(epoch_ms)" \
        '{cut: $cut, at_ms: $at_ms, received_when_cut: ($at_start - $before),
          received_bytes: ($at_end - $before), state_bytes: $state,
          connections_ended: ($ended_after - $ended_before)}' >>"${case_dir}/cuts.ndjson"
}

# Every cut must have ended a connection that carried a copy, and no copy may have arrived whole.
# Otherwise the run did not exercise what it is for.
interrupted_copy_exercised() {
    jq -es 'length > 0 and all(.[]; .connections_ended > 0 and .received_when_cut > 0
        and .received_bytes < .state_bytes)' "$1/cuts.ndjson" >/dev/null
}

# Cuts each copy that starts, up to interrupted_copy_cuts of them, while a part of it is under way.
# A copy that does not start within its bound ends the cuts: the replica asks for none.
interrupted_copy_cut_copies() {
    local case_dir="$1"
    local base="${case_dir}/metrics-before-copy.txt"
    local replica_host owner_address
    replica_host="$(interrupted_copy_host "${interrupted_copy_replica}")"
    owner_address="$(node_address "$(interrupted_copy_host "${interrupted_copy_owner}")")"
    local cut
    for ((cut = 1; cut <= interrupted_copy_cuts; cut++)); do
        interrupted_copy_phase "cut ${cut}"
        local cut_dir="${case_dir}/cut-${cut}"
        mkdir -p "${cut_dir}"
        wait_for "copy ${cut} on its way" "${interrupted_copy_start_bound}" \
            interrupted_copy_received_since "${base}" "${interrupted_copy_started_bytes}" \
            "${cut_dir}/metrics-started.txt" || break
        node_fault_netem_start "${cut_dir}" "${run_id}-cut-${cut}" "${replica_host}" node \
            "${owner_address}" "${interrupted_copy_fault_lifetime}" 'loss 100%' loss --percent 100
        sleep "${interrupted_copy_cut_seconds}"
        interrupted_copy_scrape "${cut_dir}/metrics-ended.txt" \
            && interrupted_copy_record_cut "${case_dir}" "${cut}" "${base}" \
                "${cut_dir}/metrics-started.txt" "${cut_dir}/metrics-ended.txt" \
            || recovery_fail observation "what ${interrupted_copy_replica} received up to cut ${cut} could not be read"
        node_fault_netem_heal "${cut_dir}" "${run_id}-cut-${cut}" "${replica_host}"
        base="${cut_dir}/metrics-ended.txt"
    done
    cp "${base}" "${case_dir}/metrics-last-cut.txt"
}

# True once the owner and the replica each report the other one connected. FILE_PREFIX names the
# evidence.
interrupted_copy_connected() {
    local file_prefix="$1"
    local node peer
    local connected=true
    for node in "${interrupted_copy_owner}" "${interrupted_copy_replica}"; do
        peer="${interrupted_copy_owner}"
        [[ "${node}" != "${peer}" ]] || peer="${interrupted_copy_replica}"
        partition_node_status "$(interrupted_copy_host "${node}")" "${file_prefix}-${node}.txt" \
            && jq -e --arg peer "${peer} status=connected" '.peers | index($peer) != null' \
                "${file_prefix}-${node}.json" >/dev/null || connected=false
    done
    # Reading a node's own status leaves the CLI on that node.
    cli_host="$(interrupted_copy_host "${interrupted_copy_relaying}")"
    [[ "${connected}" == true ]]
}

# Heals the slow link, waits until both nodes are connected, and then until the replica has received
# a whole copy. Writes what it received since the last cut to CASE_DIR/copy.json.
interrupted_copy_await_copy() {
    local case_dir="$1"
    interrupted_copy_phase 'no fault is left'
    node_fault_netem_heal "${case_dir}" "${run_id}-slow-link" \
        "$(interrupted_copy_host "${interrupted_copy_owner}")"
    wait_for 'the owner and the replica connected' "${interrupted_copy_connected_bound}" \
        interrupted_copy_connected "${case_dir}/connected" \
        || recovery_fail product 'the owner and the replica did not connect again; see interrupted-copy/connected-*.txt'
    local whole=true
    wait_for 'a whole copy on the replica' "${interrupted_copy_whole_bound}" \
        interrupted_copy_received_since "${case_dir}/metrics-last-cut.txt" \
        "${interrupted_copy_state_bytes}" "${case_dir}/metrics-copied.txt" || whole=false
    # Let the regular fetch finish storing the copy after the byte count is observed.
    # Asking with SYNC could start a new fetch and hide an abandoned retry.
    sleep "${interrupted_copy_follow_seconds}"
    interrupted_copy_scrape "${case_dir}/metrics-copied.txt" \
        || recovery_fail observation "the metrics of ${interrupted_copy_replica} could not be read after the last cut"
    jq -nc --argjson whole "${whole}" \
        --argjson before "$(interrupted_copy_received "${case_dir}/metrics-last-cut.txt")" \
        --argjson after "$(interrupted_copy_received "${case_dir}/metrics-copied.txt")" \
        --argjson state "${interrupted_copy_state_bytes}" \
        --argjson cuts "$(wc -l <"${case_dir}/cuts.ndjson")" \
        '{whole: $whole, cuts: $cuts, received_bytes: ($after - $before), state_bytes: $state}' \
        >"${case_dir}/copy.json"
    interrupted_copy_placed "${case_dir}/status-undisturbed.txt" "${interrupted_copy_owner}" \
        "${interrupted_copy_replica}" \
        || recovery_fail observation 'the cuts moved the deduplicator, its copy or the leadership, or cost a node its membership; see interrupted-copy/status-undisturbed.txt'
}

# While the owner is away: the replica takes the deduplicator over, and every payment comes again.
interrupted_copy_while_lost() {
    local case_dir="${interrupted_copy_dir}"
    interrupted_copy_phase 'the replica takes over'
    wait_for "the deduplicator on ${interrupted_copy_replica}" "${interrupted_copy_takeover_bound}" \
        interrupted_copy_placed "${case_dir}/status-replaced.txt" "${interrupted_copy_replica}" \
        || recovery_fail product "the deduplicator did not fail over onto ${interrupted_copy_replica}; see interrupted-copy/status-replaced.txt"
    interrupted_copy_observe "${case_dir}" taken-over
    interrupted_copy_phase 'every payment a second time'
    interrupted_copy_send "${case_dir}" again "$((interrupted_copy_payments + interrupted_copy_new_payments))"
    interrupted_copy_observe "${case_dir}" repeated
}

# Kills the owner, and starts it again once every payment was repeated, so the run ends on a whole
# cluster.
interrupted_copy_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    interrupted_copy_phase 'lose the owner'
    node_fault_kill "${loss_dir}" "$(interrupted_copy_host "${interrupted_copy_owner}")" \
        "${interrupted_copy_outage_seconds}" '' interrupted_copy_while_lost
    interrupted_copy_phase 'the owner starts again'
    interrupted_copy_cordon "${case_dir}" UNCORDON "${interrupted_copy_relaying}"
    wait_for 'the whole cluster' "${interrupted_copy_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the owner started again'
    node_fault_check_events "${loss_dir}"
}

interrupted_copy_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || recovery_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${interrupted_copy_domain}" \
        --ingestor interrupted_reader --emitter interrupted_writer \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || recovery_fail observation "could not read the negative-outcome counters ${label}"
}

# Reads what the source accepted and everything the output holds into CASE_DIR.
interrupted_copy_collect() {
    local case_dir="$1"
    burst_load_accepted interrupted-copy "${interrupted_copy_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${interrupted_copy_output_topic}")" \
        || recovery_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${interrupted_copy_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || recovery_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the output ledger does not hold its ${end} payments"
}

# Judges CASE_DIR's copy record, ledgers and counters into CASE_DIR/verdict.json.
interrupted_copy_judge() {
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
    ((status <= 1)) || recovery_fail observation 'the delivery ledger could not be verified; see interrupted-copy/delivery.txt'
    jq -n --slurpfile copy "${case_dir}/copy.json" --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" -f "${script_dir}/verify-interrupted-copy.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the interrupted-copy evidence'
}

# Judges the run and records each symptom as a finding.
interrupted_copy_verify() {
    local case_dir="$1"
    interrupted_copy_phase verdict
    failure_category=observation
    interrupted_copy_exercised "${case_dir}" \
        || recovery_fail observation 'a cut ended no copy that was on its way; see interrupted-copy/cuts.ndjson'
    interrupted_copy_collect "${case_dir}"
    interrupted_copy_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see interrupted-copy/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_interrupted_copy() {
    interrupted_copy_dir="${artifact_dir}/interrupted-copy"
    local case_dir="${interrupted_copy_dir}"
    mkdir -p "${case_dir}"
    : >"${case_dir}/cuts.ndjson"
    recovery_traffic_startup "${case_dir}"

    interrupted_copy_install "${case_dir}"
    interrupted_copy_negative_snapshot "${case_dir}" before
    interrupted_copy_phase 'the payments the deduplicator sees first'
    interrupted_copy_send "${case_dir}" first "${interrupted_copy_payments}"
    interrupted_copy_observe "${case_dir}" first

    interrupted_copy_join "${case_dir}"
    interrupted_copy_cut_copies "${case_dir}"
    interrupted_copy_await_copy "${case_dir}"
    interrupted_copy_observe "${case_dir}" copied

    interrupted_copy_lose "${case_dir}"
    interrupted_copy_negative_snapshot "${case_dir}" after
    interrupted_copy_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/interrupted-copy-progress.json"
}
