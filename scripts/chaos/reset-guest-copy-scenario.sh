#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# reset-guest-copy scenario: the loss of an owner after the state of its WASM guest was reset, judged
# by the counts the recovered guest gives and by a strict delivery ledger.
#
# The cluster keeps two state replicas, so every save of a guest belongs on the disks of all three
# nodes. The owner is a follower that runs both graphs until it is killed and recorded lost. The
# survivors are the leader and the other follower. They keep the replicas and never restart.
#
# Two domains install fixtures/reset-guest-copy.plexus over the same input: a source that admits one
# record at a time, a WASM guest that counts the records of each branch, and an emitter that delivers
# every record with its count. The guest's state is that count. It is saved after every record, and
# the record is acknowledged once both replicas confirmed the save.
#
#                                 chaos_reset                 chaos_reset_control
#   30 records for each branch    are counted 1 to 30         are counted 1 to 30
#   reset of the guest's state    replaces both branches      is not requested
#   5 records for each branch     are counted 1 to 5          are counted 31 to 35
#   loss of the owner             once both replicas confirmed every save
#   1 record of a third branch    shows that both domains run again
#   2 records for each branch     must be counted 6 and 7     must be counted 36 and 37
#
# A reset starts a new lifetime of the guest's state, whose saves are numbered from 1 again. A replica
# that still goes by the number it held before the reset takes each new save for one it already has
# and confirms it without fetching it, until the new lifetime has made more saves than the old one.
# That is why far more records come before the reset than after it.
#
# No source can hide a lost count: the consumer group had committed every record at the broker before
# the owner died, so none is read again. The control domain shares the input, the nodes, the fault and
# its moment, and only the reset is missing. When the control loses its count too, the reset is not the
# cause, and the run judges nothing.
#
# The guest may count the first record after a failover twice without any defect: a survivor that has
# not started the emitter yet refuses the guest's output, and the record is read again. The record of
# the third branch comes first for that reason. Its delivery is judged, and its count is not.
#
# The verdict is strict: every record of the two branches counted as expected, and every record
# delivered exactly once.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

reset_guest_judged=chaos_reset
reset_guest_control=chaos_reset_control
# Each domain reads the input topic as the group DOMAIN_records and delivers to the topic
# DOMAIN_output.
reset_guest_domains=("${reset_guest_judged}" "${reset_guest_control}")
reset_guest_topic=chaos_reset_input
reset_guest_branches='["alpha","beta"]'
# The number of the last record each branch has before the reset, before the loss, and in the end.
reset_guest_reset_after=30
reset_guest_lost_after=35
reset_guest_last=37
# The units each domain schedules: two relays, the ingestor, the guest's processor and the emitter.
reset_guest_units_per_domain=5
# Five snapshot intervals of one second, in which the survivors save what the owner last published.
reset_guest_hold_seconds=5
reset_guest_outage_seconds=5
reset_guest_settle_bound=120
# The nodes, chosen from the running cluster: the survivors are the leader and the follower.
reset_guest_owner=""
reset_guest_leader=""
reset_guest_follower=""
# The moment from which the lifecycle events of every node are judged.
reset_guest_since_ns=""

reset_guest_fail() {
    recovery_fail "$@"
}

reset_guest_host() {
    printf 'nervix-%s\n' "${1##*-}"
}

# Sends every statement to the leader, which answers through the whole run. The shared settled checks
# leave another node selected.
reset_guest_use_leader() {
    cli_host="$(reset_guest_host "${reset_guest_leader}")"
}

# Prints the survivors as a sorted JSON array.
reset_guest_survivors() {
    jq -nc --arg leader "${reset_guest_leader}" --arg follower "${reset_guest_follower}" \
        '[$leader, $follower] | sort'
}

# Gives every node its part from the cluster status kept in OUTPUT.txt, and records the parts in
# OUTPUT.json.
reset_guest_choose_nodes() {
    local output="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${output}.txt" 2>&1 || return 1
    reset_guest_leader="$(status_value "${output}.txt" raft.current_leader)"
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${reset_guest_leader}" ]] || followers+=("${node}")
    done
    ((${#followers[@]} == 2)) || return 1
    reset_guest_owner="${followers[0]}"
    reset_guest_follower="${followers[1]}"
    reset_guest_use_leader
    jq -n --arg owner "${reset_guest_owner}" --arg leader "${reset_guest_leader}" \
        --argjson survivors "$(reset_guest_survivors)" \
        '{owner: $owner, leader: $leader, survivors: $survivors}' >"${output}.json"
}

# Reads the run of every node, as the revision that committed its record, and the nodes recorded
# lost into OUTPUT.json. The answering node also asks every node that counts as live for its memory,
# so the scenario never reads the runs while a killed node still counts as live.
reset_guest_runs() {
    local output="$1"
    rm -f "${output}.json"
    cli_command 'SHOW NODES FORMAT JSON;' "${output}.stderr" >"${output}.txt" || return 1
    sed -n '/^{/,$p' "${output}.txt" | jq -se --argjson nodes "${node_count}" '
        select(length == 1) | .[0].nodes
        | select(length == $nodes and all(.[]; .record.revision != null))
        | {runs: (map({key: .name, value: .record.revision}) | from_entries),
           lost: map(select(.lost != null) | .name)}' >"${output}.json"
}

# True while every node still is the run BEFORE.json recorded, and exactly the node LOST, or none
# when it is empty, is recorded lost.
reset_guest_runs_kept() {
    local before="$1"
    local after="$2"
    local lost="$3"
    reset_guest_runs "${after}" || return 1
    jq -en --arg lost "${lost}" --slurpfile before "${before}.json" --slurpfile after "${after}.json" '
        $before[0].runs == $after[0].runs
        and $after[0].lost == ([$lost] | map(select(length > 0)))' >/dev/null
}

# Reads the units of both domains into OUTPUT.json, from the status kept in OUTPUT.txt.
reset_guest_units() {
    local output="$1"
    rm -f "${output}.json"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" \
        --argjson domains "$(printf '%s\n' "${reset_guest_domains[@]}" | jq -R . | jq -sc .)" '
        include "cluster-status-units";
        [status_units[] | select(.owner != "-" and (.domain | IN($domains[])))]' \
        "${output}.txt" >"${output}.json"
}

# True while the owner runs every unit of both domains and the partition of each parametrizer, both
# survivors replicate the guest, and no node is recorded lost. The partition decides on every record
# of its branches, and no statement reports it, so it is read from the branches the owner counts.
reset_guest_in_place() {
    local output="$1"
    reset_guest_units "${output}" || return 1
    [[ "$(status_value "${output}.txt" raft.lost_nodes)" == '(none)' ]] || return 1
    jq -e --arg owner "${reset_guest_owner}" --argjson survivors "$(reset_guest_survivors)" \
        --argjson units "$((reset_guest_units_per_domain * ${#reset_guest_domains[@]}))" '
        length == $units and all(.[]; .owner == $owner)
        and all(.[] | select(.name == "guest_counter"); (.replicas | split(",") | sort) == $survivors)' \
        "${output}.json" >/dev/null || return 1
    node_metrics "$(reset_guest_host "${reset_guest_owner}")" "${output}-metrics.txt" || return 1
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        [[ "$(metric_value "${output}-metrics.txt" nervix_branches "domain=\"${domain}\"" 'parametrizer="by_guest_key"')" == 2 ]] \
            || return 1
    done
}

# True once every unit of both domains runs on a survivor.
reset_guest_moved() {
    local output="$1"
    reset_guest_units "${output}" || return 1
    jq -e --argjson survivors "$(reset_guest_survivors)" \
        --argjson units "$((reset_guest_units_per_domain * ${#reset_guest_domains[@]}))" '
        length == $units and all(.[]; .owner | IN($survivors[]))' "${output}.json" >/dev/null
}

# Copies the guest's module into the artifacts, from which each domain uploads it, and records its
# identity.
reset_guest_stage_module() {
    local module="${artifact_dir}/fixtures/wasm/processors/branch-counter.wat"
    mkdir -p "${artifact_dir}/fixtures/wasm/processors"
    cp "${script_dir}/fixtures/wasm/processors/branch-counter.wat" "${module}"
    chmod 0755 "${artifact_dir}/fixtures/wasm" "${artifact_dir}/fixtures/wasm/processors"
    chmod 0644 "${module}"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.wasm = {resource: "chaos_counter_guest", resource_version: 1,
        file: "processors/branch-counter.wat", format: "WebAssembly text", sha256: $digest,
        bytes: $bytes, source: "scripts/chaos/fixtures/wasm/processors/branch-counter.wat"}' \
        --arg digest "$(sha256_of "${module}")" --argjson bytes "$(wc -c <"${module}")"
}

# Installs the graph in DOMAIN and starts it. The domain prefers the owner before the graph exists,
# so the first schedule already puts every unit there, the parametrizer's partition included, and no
# node ever holds a copy for another owner.
reset_guest_install() {
    local case_dir="$1"
    local domain="$2"
    local graph
    graph="$(<"${script_dir}/fixtures/reset-guest-copy.plexus")"
    graph="${graph//chaos_reset_records/${domain}_records}"
    graph="${graph//chaos_reset_output/${domain}_output}"
    printf '%s\n' "${graph}" >"${artifact_dir}/fixtures/reset-guest-copy-${domain}.plexus"
    cli_command "CREATE UNPACED DOMAIN ${domain};" >"${case_dir}/${domain}-create.txt" 2>&1
    run_cli "${domain}" 'CREATE RESOURCE chaos_counter_guest;' >"${case_dir}/${domain}-resource.txt" 2>&1
    compose run --rm --no-deps -T -v "${artifact_dir}/fixtures/wasm:/chaos-wasm:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${domain}" \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE chaos_counter_guest VERSION '/chaos-wasm';" </dev/null \
        >"${case_dir}/${domain}-upload.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${case_dir}/${domain}-upload.txt" \
        || reset_guest_fail setup "the guest was not uploaded into ${domain} as resource version 1; see reset-guest-copy/${domain}-upload.txt"
    run_cli "${domain}" "CREATE PLACEMENT guest_on_owner DOMAIN WIDE
        PREFER NODES WHERE node.name = '${reset_guest_owner}';" >"${case_dir}/${domain}-placement.txt" 2>&1
    run_cli "${domain}" "${graph}" >"${case_dir}/${domain}-configure.txt" 2>&1
    run_cli "${domain}" 'START;' >"${case_dir}/${domain}-start.txt" 2>&1
}

# Reads what the owner of DOMAIN's guest reports of the guest's state into
# CASE_DIR/DOMAIN-state-LABEL.json: the latest reset, and for each branch the generation, which names
# the lifetime, with the number of its latest save and the replicas that confirmed it. The answer of
# DESCRIBE is kept beside it.
reset_guest_read_state() {
    local case_dir="$1"
    local domain="$2"
    local label="$3"
    local output="${case_dir}/${domain}-state-${label}"
    rm -f "${output}.json"
    run_cli "${domain}" 'DESCRIBE WASM PROCESSOR guest_counter;' >"${output}-described.txt" 2>&1 || return 1
    run_cli "${domain}" 'SHOW WASM PROCESSOR guest_counter STATE FORMAT JSONL;' "${output}.stderr" \
        >"${output}.txt" || return 1
    sed -n '/^{.*}$/p' "${output}.txt" | jq -cs -L "${script_dir}" '
        include "wasm-state-records";
        wasm_state_page
        | select(.outcome == "page" and .continuation == null and (.units | length) == 1) | .units[0]
        | {owner, replicas, default_generation: .wasm.default_generation, reset: .wasm.reset,
           branches: [.wasm.branches[] | {branch} + .checkpoint]}' >"${output}.json" || return 1
    [[ -s "${output}.json" ]]
}

reset_guest_read_states() {
    local case_dir="$1"
    local label="$2"
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        reset_guest_read_state "${case_dir}" "${domain}" "${label}" || return 1
    done
}

# True once the owner reports in both domains that both survivors confirmed the latest save of both
# branches.
reset_guest_saved() {
    local case_dir="$1"
    local label="$2"
    reset_guest_read_states "${case_dir}" "${label}" || return 1
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        jq -e --argjson survivors "$(reset_guest_survivors)" '
            (.replicas | sort) == $survivors and (.branches | length) == 2
            and all(.branches[]; .stage == "replica_confirmed" and .committed_revision == .latest_revision
                    and .required_replicas == 2 and .confirmed_replicas == 2)' \
            "${case_dir}/${domain}-state-${label}.json" >/dev/null || return 1
    done
}

reset_guest_await_saved() {
    wait_for "both replicas confirming every save $2" 60 reset_guest_saved "$1" "$2" \
        || reset_guest_fail product "an owner did not report every save confirmed by both replicas; see reset-guest-copy/*-state-$2.txt"
}

# Reads every record DOMAIN delivered so far, with its count, into CASE_DIR/DOMAIN-delivered.ndjson.
reset_guest_read_delivered() {
    local case_dir="$1"
    local domain="$2"
    kcat -q -b broker:9092 -C -t "${domain}_output" -p 0 -o beginning -e \
        >"${case_dir}/${domain}-delivered.ndjson" 2>"${case_dir}/${domain}-delivered.stderr"
}

# True once both domains delivered every record sent so far.
reset_guest_delivered() {
    local case_dir="$1"
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        reset_guest_read_delivered "${case_dir}" "${domain}" || return 1
        jq -en --slurpfile sent "${case_dir}/sent.ndjson" \
            --slurpfile delivered "${case_dir}/${domain}-delivered.ndjson" \
            '($sent | map(.event_id)) - ($delivered | map(.event_id)) == []' >/dev/null || return 1
    done
}

# True once the group of both domains committed every record at the broker, which it does only after
# the record was acknowledged.
reset_guest_acknowledged() {
    local case_dir="$1"
    local end
    end="$(topic_end_offset "${reset_guest_topic}")" || return 1
    local domain committed
    for domain in "${reset_guest_domains[@]}"; do
        committed="$(burst_load_committed "${domain}_records" "${reset_guest_topic}")" || return 1
        jq -nc --argjson at_ms "$(epoch_ms)" --arg domain "${domain}" --argjson end "${end}" \
            --argjson committed "${committed}" \
            '{at_ms: $at_ms, domain: $domain, records_end: $end, committed: $committed}' \
            >>"${case_dir}/committed.ndjson"
        ((committed == end)) || return 1
    done
}

# Sends records FIRST to LAST of every branch in BRANCHES, a JSON array, as the records PART, and
# waits until both domains delivered and acknowledged everything sent so far.
reset_guest_send() {
    local case_dir="$1"
    local part="$2"
    local branches="$3"
    local first="$4"
    local last="$5"
    local fixture="${artifact_dir}/fixtures/reset-guest-copy-${part}.ndjson"
    phase "reset guest copy: records ${part//-/ }"
    jq -nc --arg run_id "${run_id}" --argjson branches "${branches}" --argjson first "${first}" \
        --argjson last "${last}" -f "${script_dir}/fixtures/generate-reset-guest-copy.jq" >"${fixture}"
    burst_load_produce reset-guest-copy "${reset_guest_topic}" "${fixture}" \
        || reset_guest_fail controller "the records ${part//-/ } were not produced"
    cat "${fixture}" >>"${case_dir}/sent.ndjson"
    wait_for "the records ${part//-/ } delivered by both domains" "${reset_guest_settle_bound}" \
        reset_guest_delivered "${case_dir}" \
        || reset_guest_fail product "a domain did not deliver the records ${part//-/ }"
    wait_for "the records ${part//-/ } acknowledged at the broker" 60 reset_guest_acknowledged "${case_dir}" \
        || reset_guest_fail product "a domain did not acknowledge the records ${part//-/ }; see reset-guest-copy/committed.ndjson"
}

# True once the reset is usable: it gave both branches of the judged domain a new generation, whose
# first save both replicas confirmed.
reset_guest_ready() {
    local case_dir="$1"
    reset_guest_read_state "${case_dir}" "${reset_guest_judged}" after-the-reset || return 1
    jq -e '.reset.phase == "ready" and .reset.readiness == "ready" and .reset.scope.kind == "all_branches"
        and .reset.reason == "transaction" and .default_generation == .reset.generation
        and (.reset.generation as $generation | (.branches | length) == 2
             and all(.branches[]; .generation == $generation and .confirmed_replicas == 2))' \
        "${case_dir}/${reset_guest_judged}-state-after-the-reset.json" >/dev/null
}

# True when the judged domain replaced the lifetime of both branches and has saved less often since
# than before the reset, while the control still is in the lifetime it started in.
reset_guest_lifetimes_differ() {
    local case_dir="$1"
    jq -en --slurpfile old "${case_dir}/${reset_guest_judged}-state-before-the-reset.json" \
        --slurpfile new "${case_dir}/${reset_guest_judged}-state-before-the-loss.json" \
        --slurpfile control_old "${case_dir}/${reset_guest_control}-state-before-the-reset.json" \
        --slurpfile control "${case_dir}/${reset_guest_control}-state-before-the-loss.json" '
        def by_branch: map({key: .branch, value: .}) | from_entries;
        ($old[0].branches | by_branch) as $before
        | ($new[0].branches | by_branch) as $after
        | ($before | keys) == ($after | keys) and ($after | length) == 2
          and all($after | keys[]; $after[.].generation > $before[.].generation
                  and $after[.].committed_revision < $before[.].committed_revision)
          and $control[0].reset == null
          and ($control[0].branches | map([.branch, .generation]))
              == ($control_old[0].branches | map([.branch, .generation]))' >/dev/null
}

# Judges what DOMAIN delivered so far into RESULT. LOST_AFTER is the number of the last record of each
# branch before the owner was lost, or null while it still runs.
reset_guest_judge() {
    local case_dir="$1"
    local domain="$2"
    local lost_after="$3"
    local result="$4"
    local reset_after=null
    local recovery=null
    local end status=0
    [[ "${domain}" != "${reset_guest_judged}" ]] || reset_after="${reset_guest_reset_after}"
    if [[ "${lost_after}" != null ]]; then
        recovery="$(jq -c --arg domain "${domain}" '
            .[] | select(.domain == $domain and .name == "guest_counter") | {state_recovery, resets}' \
            "${case_dir}/owner-loss/placement-after.json")"
    fi
    burst_load_accepted reset-guest-copy "${reset_guest_topic}" "${case_dir}/accepted.ndjson" \
        || reset_guest_fail observation 'the accepted-input ledger could not be read'
    reset_guest_read_delivered "${case_dir}" "${domain}" \
        || reset_guest_fail observation "the records ${domain} delivered could not be read"
    end="$(topic_end_offset "${domain}_output")" \
        || reset_guest_fail observation "the end of ${domain}_output could not be read"
    [[ "$(wc -l <"${case_dir}/${domain}-delivered.ndjson")" -eq "${end}" ]] \
        || reset_guest_fail observation "the ledger of ${domain} does not hold its ${end} records"
    # The ledger compares what the source accepted. The guest adds the count, which is judged apart.
    jq -c 'del(.branch_count)' "${case_dir}/${domain}-delivered.ndjson" >"${case_dir}/${domain}-records.ndjson"
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/${domain}-records.ndjson" \
        --result "${case_dir}/${domain}-delivery.json" --source "records=${case_dir}/accepted.ndjson" \
        >"${case_dir}/${domain}-delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || reset_guest_fail observation "the delivery ledger of ${domain} could not be verified"
    jq -n --arg domain "${domain}" --arg verdict_file "${result#"${artifact_dir}/"}" \
        --argjson branches "${reset_guest_branches}" --argjson reset_after "${reset_after}" \
        --argjson lost_after "${lost_after}" --argjson recovery "${recovery}" \
        --slurpfile accepted "${case_dir}/accepted.ndjson" \
        --slurpfile delivered "${case_dir}/${domain}-delivered.ndjson" \
        --slurpfile delivery "${case_dir}/${domain}-delivery.json" \
        -f "${script_dir}/verify-reset-guest-copy.jq" >"${result}" \
        || reset_guest_fail observation "could not judge the evidence of ${domain}"
}

# Resets the state of every branch of the judged domain's guest through the public statement.
reset_guest_reset() {
    local case_dir="$1"
    phase 'reset guest copy: reset of every branch'
    run_cli "${reset_guest_judged}" 'RESET WASM PROCESSOR guest_counter STATE FOR ALL BRANCHES;' \
        >"${case_dir}/reset.txt" 2>&1 \
        || reset_guest_fail product 'the reset of the guest state failed; see reset-guest-copy/reset.txt'
    wait_for 'the reset of both branches ready' 60 reset_guest_ready "${case_dir}" \
        || reset_guest_fail product "the reset did not become ready for both branches; see reset-guest-copy/${reset_guest_judged}-state-after-the-reset.txt"
}

# Requires what the loss rests on: right counts in both domains, a new lifetime shorter than the old
# one, and a cluster in which the owner runs everything and no node restarted.
reset_guest_check_before_loss() {
    local case_dir="$1"
    phase 'reset guest copy: preconditions of the loss'
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        reset_guest_judge "${case_dir}" "${domain}" null "${case_dir}/${domain}-before-the-loss.json"
        jq -e '.verdict == "pass"' "${case_dir}/${domain}-before-the-loss.json" >/dev/null \
            || reset_guest_fail product "the counts or the records of ${domain} were wrong before the loss; see reset-guest-copy/${domain}-before-the-loss.json"
    done
    reset_guest_lifetimes_differ "${case_dir}" \
        || reset_guest_fail setup 'the new lifetime of a branch had not made fewer saves than the old one, or the control was reset too, so the loss would show nothing; see reset-guest-copy/*-state-before-the-loss.json'
    sleep "${reset_guest_hold_seconds}"
    mkdir -p "${case_dir}/settled"
    wait_for 'every node settled and connected before the loss' "${reset_guest_settle_bound}" \
        cluster_settled_and_connected "${case_dir}/settled" \
        || reset_guest_fail injection 'a node was not settled and connected before the loss; see reset-guest-copy/settled'
    reset_guest_use_leader
    wait_for 'every node still in its first run' 30 \
        reset_guest_runs_kept "${case_dir}/runs-start" "${case_dir}/runs-before-the-loss" '' \
        || reset_guest_fail injection 'a node restarted or was recorded lost before the loss; see reset-guest-copy/runs-before-the-loss.json'
    wait_for 'the owner and both replicas in place' 30 reset_guest_in_place "${case_dir}/placement-before-the-loss" \
        || reset_guest_fail injection "${reset_guest_owner} did not run every unit and partition with both replicas; see reset-guest-copy/placement-before-the-loss.txt"
}

# Kills the owner and waits until the cluster recorded it lost and both domains run on the survivors.
reset_guest_lose_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/owner-loss"
    local owner_host
    owner_host="$(reset_guest_host "${reset_guest_owner}")"
    mkdir -p "${loss_dir}"
    phase "reset guest copy: SIGKILL of owner ${reset_guest_owner}"
    node_fault_kill_inject "${loss_dir}" "${reset_guest_outage_seconds}" '' "${owner_host}"

    phase "reset guest copy: failover from ${reset_guest_owner}"
    wait_for 'both domains recovered on the survivors' "${reset_guest_settle_bound}" \
        reset_guest_moved "${loss_dir}/placement-after" \
        || reset_guest_fail product 'a unit of the lost owner did not move to a survivor'
    wait_for 'only the owner recorded lost' 60 \
        reset_guest_runs_kept "${case_dir}/runs-start" "${loss_dir}/runs-after" "${reset_guest_owner}" \
        || reset_guest_fail injection 'the cluster recorded another node lost, or a survivor restarted; see reset-guest-copy/owner-loss/runs-after.json'
    wait_for 'the survivors agreeing on a leader' "${reset_guest_settle_bound}" \
        survivors_settled "${owner_host}" "${loss_dir}" \
        || reset_guest_fail product 'the survivors did not settle after the loss'
    reset_guest_use_leader
    wait_for 'the recovered guest of both domains answering' "${reset_guest_settle_bound}" \
        reset_guest_read_states "${case_dir}" after-the-failover \
        || reset_guest_fail product 'the recovered guest of a domain did not report its state'
}

# Starts the lost owner again and requires that its planned kill and start are the only lifecycle
# events any node had since the scenario began.
reset_guest_return_owner() {
    local case_dir="$1"
    local loss_dir="${case_dir}/owner-loss"
    local owner_host
    owner_host="$(reset_guest_host "${reset_guest_owner}")"
    phase "reset guest copy: return of ${reset_guest_owner}"
    node_fault_kill_restart "${loss_dir}" "${owner_host}"
    wait_for "${owner_host} listeners restored" 120 probe_node "${owner_host}"
    wait_for 'the cluster settled after the owner returned' "${reset_guest_settle_bound}" \
        cluster_settled_and_connected "${loss_dir}" \
        || reset_guest_fail product 'the cluster did not settle after the lost owner returned'
    reset_guest_use_leader
    docker_event_window "${reset_guest_since_ns}" "${loss_dir}/node-events.ndjson" --role node \
        || reset_guest_fail controller 'the live Docker event recording does not cover the scenario'
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" \
            || reset_guest_fail controller "the container of ${host} could not be found"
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

# Judges the control domain first, which decides whether the run can judge anything, and then the
# judged domain into CASE_DIR/verdict.json, recording each symptom as a finding.
reset_guest_verify() {
    local case_dir="$1"
    phase 'reset guest copy: verdict'
    failure_category=observation
    reset_guest_judge "${case_dir}" "${reset_guest_control}" "${reset_guest_lost_after}" "${case_dir}/control.json"
    jq -e '.verdict == "pass"' "${case_dir}/control.json" >/dev/null \
        || reset_guest_fail setup 'the control domain lost its count, or lost or repeated a record, without a reset, so the run judges nothing; see reset-guest-copy/control.json'
    reset_guest_judge "${case_dir}" "${reset_guest_judged}" "${reset_guest_lost_after}" "${case_dir}/verdict.json"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see reset-guest-copy/verdict.json"
    done < <(jq -r '.symptoms[]
        | .name
          + (if .branch then " in branch \(.branch)" else "" end)
          + (if .name == "guest-state-lost" then
                 ": the guest had counted \(.saved_count) records and counted the next one \(.shown_count)"
             else "" end)' "${case_dir}/verdict.json")
}

run_reset_guest_copy() {
    local case_dir="${artifact_dir}/reset-guest-copy"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'reset guest copy: install the graph'
    failure_category=product
    reset_guest_since_ns="$(date +%s%N)"
    reset_guest_choose_nodes "${case_dir}/nodes" \
        || reset_guest_fail observation 'the cluster reported no leader with two followers'
    reset_guest_runs "${case_dir}/runs-start" \
        || reset_guest_fail observation 'the runs of the nodes could not be read'
    reset_guest_stage_module
    local domain
    for domain in "${reset_guest_domains[@]}"; do
        reset_guest_install "${case_dir}" "${domain}"
    done
    wait_for 'the guest of both domains answering' 60 reset_guest_read_states "${case_dir}" at-the-start \
        || reset_guest_fail product 'the guest of a domain did not report its state after the start'

    reset_guest_send "${case_dir}" before-the-reset "${reset_guest_branches}" 1 "${reset_guest_reset_after}"
    reset_guest_await_saved "${case_dir}" before-the-reset
    reset_guest_reset "${case_dir}"
    reset_guest_send "${case_dir}" after-the-reset "${reset_guest_branches}" \
        "$((reset_guest_reset_after + 1))" "${reset_guest_lost_after}"
    reset_guest_await_saved "${case_dir}" before-the-loss

    reset_guest_check_before_loss "${case_dir}"
    reset_guest_lose_owner "${case_dir}"

    reset_guest_send "${case_dir}" of-a-third-branch '["probe"]' 1 1
    reset_guest_send "${case_dir}" after-the-loss "${reset_guest_branches}" \
        "$((reset_guest_lost_after + 1))" "${reset_guest_last}"
    reset_guest_read_states "${case_dir}" in-the-end \
        || reset_guest_fail observation 'the state of a recovered guest could not be read'

    reset_guest_return_owner "${case_dir}"
    reset_guest_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile control "${case_dir}/control.json" \
        --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/reset-guest-copy-progress.json"
}
