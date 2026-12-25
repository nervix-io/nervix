#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-rows scenario: the rows of a materialized relay move to the partitions a new count adds, while
# DRAIN NODE moves those partitions to another node, judged by what the relay still remembers.
#
# The domain chaos_rows installs fixtures/moved-rows.plexus. A Kafka source feeds the orders of the
# customers into one parametrizer of four partitions, and a materialized relay remembers the first
# order of each. The relay's partitions lie on one follower, the holder, and everything else runs on
# the other follower, the worker. The leader is the taker and runs nothing yet. What it sends to the
# holder takes 180 ms, as between servers of different regions. Every other link keeps its speed. Then:
#
#   change  ALTER PARAMETRIZER from 4 to 12 partitions. The eight that this adds to the relay lie on the
#           taker and begin to take their customers' rows over from the holder, each of them one row at a
#           time. The partitions of the parametrizer itself trade their keys within the worker.
#   drain   Once the parametrizer's own keys have moved, DRAIN NODE of the taker, which moves the eight
#           partitions of the relay to the holder one after another.
#
# A move copies what a partition holds, commits, and only then lets the next owner run the partition.
# Between the copy and the switch, the slow link carries the leader's request to prepare the next owner
# and then the copy itself, so every move leaves the rows at least 360 ms to go on arriving. A partition
# must not take such a row in. The copy lacks the row, and once the former owner has saved it, the holder
# is asked to forget it, so nobody has it after the move. A save that comes before the next owner has
# fetched the copy replaces the copy instead, and the move fails. The nodes save their state every
# 400 ms, so that some of the eight moves meet a save before the fetch and others after it.
#
# After the drain the link heals and the change ends. Then every customer places a second order, which
# leaves with the name of the first one, read from the customer's row.
#
# The verdict is strict: the output holds the second order of every customer exactly once, named after
# the first one, no source hears a negative answer, the drain moves everything it has to, and the
# change ends. forgotten-rows names the customers whose row was lost, and drains-refused a move that
# failed.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=link-degradation.sh
source "${script_dir}/link-degradation.sh"

moved_rows_domain=chaos_rows
moved_rows_relay=rows_first_orders
moved_rows_input_topic=chaos_rows_input
moved_rows_output_topic=chaos_rows_output
# Two of three customers move, 333 to each partition the change adds. One at a time over the slow link,
# their rows keep such a partition busy for about a minute. The drain takes about a third of that, so
# every partition still takes rows over when its own move comes.
moved_rows_customers=4000
# The partition count the graph starts with, and the one the change gives it.
moved_rows_first_count=4
moved_rows_next_count=12
# The longest the orders of one kind may take to arrive, and the change to end once the link healed.
moved_rows_settle_bound=180
moved_rows_end_bound=180
moved_rows_describe_bound=20
# The longest the keys of the parametrizer itself may take to move, and the added partitions of the
# relay to ask for a row.
moved_rows_keys_bound=180
moved_rows_begin_bound=30
# The drain moves the added partitions of the relay one after another.
moved_rows_drain_bound=300
# The leader, whose partitions take the rows over.
moved_rows_taker=""
# The follower whose partitions hold the rows at first, and the one that runs everything else.
moved_rows_holder=""
moved_rows_worker=""
moved_rows_drain_pid=""

moved_rows_fail() {
    recovery_fail "$@"
}

moved_rows_cli() {
    run_cli "${moved_rows_domain}" "$1"
}

# Runs STATEMENT and appends its answer to CASE_DIR/nodes.txt.
moved_rows_node_statement() {
    local case_dir="$1"
    local statement="$2"
    # shellcheck disable=SC2034
    local compose_call_timeout="${moved_rows_drain_bound}"
    cli_command "${statement}" >>"${case_dir}/nodes.txt" 2>&1 \
        || moved_rows_fail product "${statement} failed; see moved-rows/nodes.txt"
}

# Produces the orders with SEQUENCE of every customer.
moved_rows_produce() {
    local sequence="$1"
    local fixture="${artifact_dir}/fixtures/moved-rows-${sequence}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson customers "${moved_rows_customers}" --argjson sequence "${sequence}" \
        -f "${script_dir}/fixtures/generate-moved-rows.jq" >"${fixture}"
    burst_load_produce moved-rows "${moved_rows_input_topic}" "${fixture}"
}

# True once the source committed everything its topic holds and the output holds EXPECTED orders.
# Appends each observation to CASE_DIR/settle.ndjson.
moved_rows_settled() {
    local case_dir="$1"
    local expected="$2"
    local end committed delivered
    end="$(topic_end_offset "${moved_rows_input_topic}")" || return 1
    committed="$(burst_load_committed chaos_rows "${moved_rows_input_topic}")" || return 1
    delivered="$(topic_end_offset "${moved_rows_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson end "${end}" --argjson committed "${committed}" \
        --argjson delivered "${delivered}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, accepted: $end, committed: $committed, delivered: $delivered, expected: $expected}' \
        >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected))
}

# Records in CASE_DIR/waits.ndjson that the run did or did not reach STEP, which the verdict judges.
moved_rows_record_wait() {
    jq -nc --arg step "$2" --argjson reached "$3" '{step: $step, reached: $reached}' >>"$1/waits.ndjson"
}

# Reads DESCRIBE PARAMETRIZER into FILE.txt, and the partitions it lists of the parametrizer itself and
# of the relay whose rows move into FILE.json.
moved_rows_describe() {
    local file="$1"
    local compose_call_timeout="${moved_rows_describe_bound}"
    moved_rows_cli 'DESCRIBE PARAMETRIZER by_rows_customer;' >"${file}.txt" 2>&1 || return 1
    jq -Rn --arg relay "${moved_rows_relay}" '[inputs
        | capture("^(?<kind>parametrizer|relay) (?<name>[a-z_]+) partition (?<partition>[0-9]+): owner=(?<owner>[^ ]+) held=(?<held>[0-9]+) claiming=(?<claiming>[0-9]+) waiting=(?<waiting>[0-9]+) claimed=(?<claimed>[0-9]+)$")
        | (.partition, .held, .claiming, .waiting, .claimed) |= tonumber]
        | {parametrizer: map(select(.kind == "parametrizer")),
           relay: map(select(.kind == "relay" and .name == $relay))}
        | map_values(map(del(.kind, .name)))' "${file}.txt" >"${file}.json"
}

# True once the parametrizer reports the new count and no previous one, which it does from the end of
# the change on. FILE keeps the answer.
moved_rows_change_ended() {
    local file="$1"
    moved_rows_describe "${file}" || return 1
    awk -F ': ' -v count="${moved_rows_next_count}" '
        $1 == "partitions" { current = $2 }
        $1 == "previous partitions" { changing = 1 }
        END { exit !(current == count && !changing) }
    ' "${file}.txt"
}

# Keeps the leader free of work, and installs the graph so that the partitions of the relay whose rows
# move lie on the holder, and everything else on the worker.
moved_rows_install() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || moved_rows_fail observation 'the cluster status could not be read'
    local node
    local followers=()
    moved_rows_taker="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${moved_rows_taker}" ]] || followers+=("${node}")
    done
    [[ "${#followers[@]}" -eq 2 ]] \
        || moved_rows_fail observation "the cluster reports '${moved_rows_taker}' as its leader"
    moved_rows_holder="${followers[0]}"
    moved_rows_worker="${followers[1]}"
    jq -n --arg taker "${moved_rows_taker}" --arg holder "${moved_rows_holder}" --arg worker "${moved_rows_worker}" \
        '{taker: $taker, holder: $holder, worker: $worker}' >"${case_dir}/nodes.json"
    moved_rows_node_statement "${case_dir}" "DRAIN NODE ${moved_rows_taker};"
    moved_rows_node_statement "${case_dir}" "DRAIN NODE ${moved_rows_holder};"
    moved_rows_node_statement "${case_dir}" "UNCORDON NODE ${moved_rows_holder};"
    cli_command "CREATE UNPACED DOMAIN ${moved_rows_domain};" >"${case_dir}/create-domain.txt" 2>&1
    local graph
    graph="$(<"${script_dir}/fixtures/moved-rows.plexus")"
    printf '%s\n' "${graph//@WORKER@/${moved_rows_worker}}" >"${artifact_dir}/fixtures/moved-rows.plexus"
    moved_rows_cli "$(<"${artifact_dir}/fixtures/moved-rows.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || moved_rows_fail product 'the graph could not be installed; see moved-rows/configure-plexus.txt'
    moved_rows_cli 'START;' >"${case_dir}/start.txt" 2>&1
}

# True once the partitions the change adds to the parametrizer itself have taken all of their keys over.
# FILE keeps the answer.
moved_rows_keys_moved() {
    local file="$1"
    moved_rows_describe "${file}" || return 1
    jq -e --argjson first "${moved_rows_first_count}" --argjson next "${moved_rows_next_count}" '
        .parametrizer
        | length == $next and all(.[]; .held == 0) and all(.[] | select(.partition >= $first); .claimed > 0)' \
        "${file}.json" >/dev/null
}

# True once every partition the change adds to the relay is taking rows over. FILE keeps the answer.
moved_rows_taking_over() {
    local file="$1"
    moved_rows_describe "${file}" || return 1
    jq -e --arg taker "${moved_rows_taker}" --argjson first "${moved_rows_first_count}" \
        --argjson next "${moved_rows_next_count}" '
        .relay | map(select(.partition >= $first))
        | length == $next - $first and all(.[]; .owner == $taker and .claiming > 0)' "${file}.json" >/dev/null
}

# Changes the partition count while only the taker may have the partitions this adds to the relay. The
# holder keeps those it has, and may take the others from the moment they exist. Returns once the relay's
# rows are all that still moves.
moved_rows_change() {
    local case_dir="$1"
    moved_rows_node_statement "${case_dir}" "CORDON NODE ${moved_rows_holder};"
    moved_rows_node_statement "${case_dir}" "UNCORDON NODE ${moved_rows_taker};"
    moved_rows_cli "ALTER PARAMETRIZER by_rows_customer SET PARTITIONS ${moved_rows_next_count};" \
        >"${case_dir}/alter.txt" 2>&1 \
        || moved_rows_fail product "the change to ${moved_rows_next_count} partitions was refused; see moved-rows/alter.txt"
    moved_rows_node_statement "${case_dir}" "UNCORDON NODE ${moved_rows_holder};"
    wait_for 'the keys of the parametrizer itself moved' "${moved_rows_keys_bound}" \
        moved_rows_keys_moved "${case_dir}/at-drain" \
        || moved_rows_fail product "the parametrizer's own keys did not move; see moved-rows/at-drain.json"
    wait_for 'every added partition of the relay taking rows over' "${moved_rows_begin_bound}" \
        moved_rows_taking_over "${case_dir}/at-drain" \
        || moved_rows_fail observation 'an added partition of the relay takes no rows over; see moved-rows/at-drain.json'
}

# Appends what the partitions of the relay report now to CASE_DIR/looks.ndjson. Returns 1 when the
# cluster does not answer.
moved_rows_look() {
    local case_dir="$1"
    local at_ms
    at_ms="$(epoch_ms)"
    moved_rows_describe "${case_dir}/look" || return 1
    jq -c --argjson at_ms "${at_ms}" '{at_ms: $at_ms, partitions: .relay}' "${case_dir}/look.json" \
        >>"${case_dir}/looks.ndjson"
}

# Starts DRAIN NODE of the taker in the background. CASE_DIR/drain.exit holds its exit status once it
# answered. The exit trap ends a drain that outlives the scenario.
moved_rows_start_drain() {
    local case_dir="$1"
    (
        trap - EXIT INT TERM HUP
        # shellcheck disable=SC2034
        local compose_call_timeout="${moved_rows_drain_bound}"
        local status=0
        cli_command "DRAIN NODE ${moved_rows_taker};" >"${case_dir}/drain.txt" 2>&1 || status=$?
        printf '%s\n' "${status}" >"${case_dir}/drain.exit"
    ) &
    moved_rows_drain_pid=$!
}

# Drains the taker and looks at the partitions of the relay every second meanwhile. CASE_DIR/drain.json
# records what the drain answered, the nodes, and which partitions of the relay it moved and which
# stayed. The client prints the answer of a drain that failed twice.
moved_rows_drain() {
    local case_dir="$1"
    moved_rows_look "${case_dir}" \
        || moved_rows_fail product 'the parametrizer could not be described before the drain; see moved-rows/look.txt'
    local started_ms elapsed_ms moved
    started_ms="$(epoch_ms)"
    moved_rows_start_drain "${case_dir}"
    while kill -0 "${moved_rows_drain_pid}" 2>/dev/null && [[ ! -s "${case_dir}/drain.exit" ]]; do
        # A cluster that moves a partition right now may not answer. The next look follows at once.
        moved_rows_look "${case_dir}" || true
        sleep 1
    done
    wait "${moved_rows_drain_pid}" || true
    moved_rows_drain_pid=""
    elapsed_ms="$(($(epoch_ms) - started_ms))"
    local answer=failed
    [[ "$(cat "${case_dir}/drain.exit" 2>/dev/null)" != 0 ]] || answer=succeeded
    moved="$(sed -n "s/^- kind=relay name=${moved_rows_relay} unit=partition:\([0-9]*\) from=${moved_rows_taker} to=${moved_rows_holder} .*\$/\1/p" \
        "${case_dir}/drain.txt" | jq -sc unique)"
    jq -n --arg answer "${answer}" --arg from "${moved_rows_taker}" --arg to "${moved_rows_holder}" \
        --argjson moved "${moved}" --argjson elapsed_ms "${elapsed_ms}" \
        --argjson first "${moved_rows_first_count}" --argjson next "${moved_rows_next_count}" \
        '{answer: $answer, from: $from, to: $to, moved: $moved, stayed: ([range($first; $next)] - $moved),
          elapsed_ms: $elapsed_ms}' >"${case_dir}/drain.json"
}

# A drain that succeeded must have moved every partition the change added. And every partition a drain
# moved must have been taking rows over still when the run last saw it on the taker. Otherwise no row had
# to arrive during its move, and the run did not exercise what it is for. A drain that was refused counts
# even if it moved nothing: the verdict reports it.
moved_rows_exercised() {
    local case_dir="$1"
    jq -en --slurpfile drain "${case_dir}/drain.json" --slurpfile looks "${case_dir}/looks.ndjson" '
        $drain[0] as $drain
        | def last_look($partition):
            [$looks[].partitions[] | select(.partition == $partition and .owner == $drain.from)] | last;
        ($drain.answer == "failed" or $drain.stayed == [])
        and all($drain.moved[]; last_look(.).claiming > 0)' >/dev/null
}

moved_rows_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || moved_rows_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${moved_rows_domain}" \
        --ingestor rows_in --emitter rows_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || moved_rows_fail observation "could not read the negative-outcome counters ${label}"
}

# Reads what the source accepted and everything the output holds into CASE_DIR.
moved_rows_collect() {
    local case_dir="$1"
    local end
    burst_load_accepted moved-rows "${moved_rows_input_topic}" "${case_dir}/accepted.ndjson" \
        || moved_rows_fail observation 'the accepted-input ledger could not be read'
    end="$(topic_end_offset "${moved_rows_output_topic}")" \
        || moved_rows_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${moved_rows_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || moved_rows_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || moved_rows_fail observation "the output ledger does not hold its ${end} orders"
}

# Judges CASE_DIR's records and ledgers into CASE_DIR/verdict.json.
moved_rows_judge() {
    local case_dir="$1"
    jq -sc -f "${script_dir}/moved-rows-expected.jq" "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson" \
        || moved_rows_fail observation 'the expected orders could not be derived from the accepted ones'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || moved_rows_fail observation 'the delivery ledger could not be verified; see moved-rows/delivery.txt'
    jq -n --slurpfile drain "${case_dir}/drain.json" --slurpfile waits "${case_dir}/waits.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" --slurpfile delivered "${case_dir}/delivered.ndjson" \
        -f "${script_dir}/verify-moved-rows.jq" >"${case_dir}/verdict.json" \
        || moved_rows_fail observation 'could not judge the moved-rows evidence'
}

# Judges the run and records each symptom as a finding.
moved_rows_verify() {
    local case_dir="$1"
    phase 'moved rows: verdict'
    failure_category=observation
    moved_rows_exercised "${case_dir}" \
        || moved_rows_fail observation 'the drain did not move the partitions while they took rows over; see moved-rows/drain.json and moved-rows/looks.ndjson'
    moved_rows_collect "${case_dir}"
    moved_rows_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see moved-rows/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_moved_rows() {
    local case_dir="${artifact_dir}/moved-rows"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'moved rows: the first order of every customer'
    failure_category=product
    moved_rows_install "${case_dir}"
    moved_rows_negative_snapshot "${case_dir}" before
    moved_rows_produce 0
    wait_for 'a row of every customer' "${moved_rows_settle_bound}" moved_rows_settled "${case_dir}" 0 \
        || moved_rows_fail product 'the first orders were not taken in; see moved-rows/settle.ndjson'

    phase 'moved rows: a slow link and the change of the count'
    failure_category=injection
    local taker_host="nervix-${moved_rows_taker#node-}"
    local holder_host="nervix-${moved_rows_holder#node-}"
    link_delay_start "${case_dir}/link" "${taker_host}" "${holder_host}"
    failure_category=product
    moved_rows_change "${case_dir}"

    phase 'moved rows: the drain'
    moved_rows_drain "${case_dir}"

    phase 'moved rows: the end of the change'
    failure_category=injection
    link_delay_heal "${case_dir}/link" "${taker_host}" "${holder_host}"
    failure_category=product
    local ended=true
    wait_for "the change to ${moved_rows_next_count} partitions ended" "${moved_rows_end_bound}" \
        moved_rows_change_ended "${case_dir}/at-end" || ended=false
    moved_rows_record_wait "${case_dir}" change-ended "${ended}"

    phase 'moved rows: the second order of every customer'
    failure_category=product
    moved_rows_produce 1
    local delivered=true
    wait_for 'the second order of every customer delivered' "${moved_rows_settle_bound}" \
        moved_rows_settled "${case_dir}" "${moved_rows_customers}" || delivered=false
    moved_rows_record_wait "${case_dir}" delivered "${delivered}"
    moved_rows_negative_snapshot "${case_dir}" after

    moved_rows_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-rows-progress.json"
}
