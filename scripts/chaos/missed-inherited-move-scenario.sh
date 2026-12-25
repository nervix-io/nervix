#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# missed-inherited-move scenario: a Kafka topic that gets more partitions, whose producer then
# writes branches to other partitions than before, while the node that keeps their windows is cut
# off from the cluster, and that node's return, judged by strict result ledgers.
#
# The domain chaos_grown installs fixtures/missed-inherited-move.plexus: a window that sums three
# readings per branch, under a parametrizer whose partitions are those of the source's topic. The
# parts of the nodes, and what a run waits for, are those of the missed-move scenario
# (missed-move-scenario.sh). There the partition count is declared, and a new partition finds out by
# itself which branches it takes over. Here only the producer decides where a branch lies, so a
# branch moves once a record of it arrives in its new partition, and no partition can know of it
# before.
#
# The source takes notes beside the readings, and a note does not go to the window. So a branch can
# move while the window node is away, and nothing of that node's waits for it:
#
#   first       eight branches send a reading each
#   change      the topic grows from four partitions to eight, and the parametrizer with it
#   early       two branches of each former partition get another one. One of them sends a reading
#               and moves. Every partition tells the window node its list of branches as it does,
#               and only a node that knows all of them deletes a window
#   cut         the window node is cut off from both others, and they take it for lost
#   late        the other of the two branches sends a note. Its new partition takes it over, its
#               former one gives it up, and the window node hears nothing of it
#   half back   the window node reaches the former partitions' node again, but not the new ones'
#   staying     a new branch of each former partition sends a reading, so every former partition
#               tells the window node its list of branches, which no longer names the late ones
#   return      the window node reaches the new partitions' node too
#   completion  every branch sends the readings that complete its window
#
# The former partitions do not wait for the window node before they give a late branch up: older
# records of it may still lie in its former Kafka partition, and they get no further until the
# partition has. So the window node finds a late branch in no list it knows. It must not take the
# branch for gone before the owner of every partition has told it so. One that does deletes the
# window, and with it the reading of before the change that the source heard was processed. The
# verdict is strict: the results are exactly what the accepted readings produce, three at a time per
# branch, and every note has left once. readings-lost names the readings a window passed over, and
# change-unfinished a change that did not finish once the node was back.

# The deployment keeps the default interval. The late branches move with their notes, whenever a
# partition looks after what it knows.
: "${CHAOS_STATE_SNAPSHOT_INTERVAL:=30s}"
# shellcheck source=missed-move-scenario.sh
source "${script_dir}/missed-move-scenario.sh"

branch_saves_scenario=missed-inherited-move
branch_saves_domain=chaos_grown
branch_saves_group=chaos_grown
branch_saves_input_topic=chaos_grown_input
branch_saves_output_topic=chaos_grown_totals
branch_saves_window=grown_window
branch_saves_parametrizer=by_grown_key

missed_inherited_move_notes_topic=chaos_grown_notes
missed_inherited_move_reached_bound=60

# Installs the graph on the former node, moves the window onto its own node, and has every graph node
# stay on the nodes that have its part.
missed_inherited_move_install() {
    local case_dir="$1"
    branch_saves_phase placement
    mkdir -p "${case_dir}/placement"
    missed_move_choose_nodes "${case_dir}"
    partition_moves_install_on "${case_dir}" "${missed_move_former_node}" "${missed_move_partitions}" \
        "${missed_move_new_node}" "${missed_move_window_node}"
    branch_saves_relocate "${case_dir}" place-window "${missed_move_window_node}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    missed_move_keep_on "${case_dir}" grown_windows "${branch_saves_window}" "${missed_move_window_node}"
    missed_move_keep_on "${case_dir}" grown_rest \
        'grown_ack, grown_input, grown_notes, grown_totals, grown_notes_out, grown_totals_out' \
        "${missed_move_former_node}" "${missed_move_new_node}"
}

# The next three functions take the places of those branch-saves.sh knows for a source topic with one
# partition. This one has several, and its producer chooses the partition of every record.

# Produces the records of STEP. kcat writes one named partition per call, so every record has a call
# of its own inside one container.
branch_saves_produce() {
    local step="$1"
    local fixture="${artifact_dir}/fixtures/missed-inherited-move-${step}.ndjson"
    branch_saves_fixture "${step}" "${fixture}"
    # The dollars belong to the shell inside the container.
    # shellcheck disable=SC2016
    jq -r '"\(.partition)\t\(.record | tojson)"' "${fixture}" \
        | compose run --rm --no-deps -T --entrypoint sh kcat -c '
            while IFS="$(printf "\t")" read -r partition record; do
                printf "%s\n" "${record}" | kcat -b broker:9092 -P -t "$1" -p "${partition}" || exit 1
            done' sh "${branch_saves_input_topic}" \
            >"${artifact_dir}/traffic/missed-inherited-move-${step}.log" 2>&1 \
        || recovery_fail controller "the ${step} records were not produced; see traffic/missed-inherited-move-${step}.log"
}

# Prints the end of the source's topic and what its source has confirmed of it, each summed over the
# partitions, as one JSON object.
missed_inherited_move_source_progress() {
    local ends group
    ends="$(broker_offset_query /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker:9092 \
        --topic "${branch_saves_input_topic}" 2>/dev/null)" || return 1
    group="$(broker_offset_query /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server broker:9092 --group "${branch_saves_group}" --describe 2>/dev/null)" || return 1
    jq -nce --arg topic "${branch_saves_input_topic}" --arg ends "${ends}" --arg group "${group}" '
        def offsets(rows): [rows | select(test("^[0-9]+$")) | tonumber];
        offsets($ends | split("\n")[] | split(":") | select(.[0] == $topic) | .[2]) as $ends
        | offsets($group | split("\n")[] | [splits(" +")] | select(.[1] == $topic) | .[3]) as $committed
        | select(($ends | length) > 0)
        | {end: ($ends | add), committed: ($committed | add // 0)}'
}

# True once the source has confirmed everything it read and the output holds at least EXPECTED
# results. Appends each observation to CASE_DIR/settle.ndjson.
branch_saves_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local progress output_end
    progress="$(missed_inherited_move_source_progress)" || return 1
    output_end="$(topic_end_offset "${branch_saves_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson progress "${progress}" \
        --argjson output_end "${output_end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $progress.end, committed: $progress.committed,
          output_end: $output_end, expected_results: $expected}' >>"${case_dir}/settle.ndjson"
    jq -e '.committed == .end' <<<"${progress}" >/dev/null && ((output_end >= expected))
}

# Grows the source's topic while the former node takes no new work, so the partitions the growth adds
# go to the new node, and moves one branch of each former partition.
missed_inherited_move_change() {
    local case_dir="$1"
    branch_saves_phase 'partition change'
    partition_moves_cordon "${case_dir}" 'CORDON NODE' "${missed_move_former_node}"
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "^${branch_saves_input_topic}\$" --partitions "${missed_move_changed_partitions}" \
        >"${case_dir}/change.txt" 2>&1 \
        || recovery_fail setup 'the broker did not grow the source; see missed-inherited-move/change.txt'
    wait_for 'the partitions of the change on their nodes' "${partition_moves_placement_bound}" \
        missed_move_taken_over "${case_dir}/changed" 0 \
        || recovery_fail injection 'the partitions of the change are not on their nodes; see missed-inherited-move/changed.txt'
    partition_moves_cordon "${case_dir}" 'UNCORDON NODE' "${missed_move_former_node}"
    branch_saves_send "${case_dir}" early 0
    wait_for 'the early branches in their new partitions' "${missed_move_moves_bound}" \
        missed_move_settled "${case_dir}/early" 1 \
        || recovery_fail product 'the early branches did not move; see missed-inherited-move/early.txt'
}

# Runs STEP, a function of partition-scenario.sh that cuts nodes off from each other, for the links
# between the window node and PEER alone. Those functions work on the hosts node_hosts names, and
# each link has a cut of its own, so one can end while the other holds.
missed_inherited_move_on_link() {
    local peer="$1"
    shift
    local node_hosts=("$(branch_saves_host "${peer}")" "$(branch_saves_host "${missed_move_window_node}")")
    "$@"
}

# Cuts the window node off from PEER. DIR keeps the cut's evidence, and ORDINAL names its injectors.
missed_inherited_move_cut() {
    local peer="$1"
    local dir="$2"
    local ordinal="$3"
    mkdir -p "${dir}"
    missed_inherited_move_on_link "${peer}" plan_isolation "${missed_move_window_node} from ${peer}" \
        "$(branch_saves_host "${missed_move_window_node}")" "${dir}/plan.json"
    missed_inherited_move_on_link "${peer}" install_partition "${dir}" "${ordinal}"
    failure_category=product
}

# Ends the cut between the window node and PEER.
missed_inherited_move_heal() {
    local peer="$1"
    local dir="$2"
    local ordinal="$3"
    missed_inherited_move_on_link "${peer}" heal_partition "${dir}" "${ordinal}"
    failure_category=product
}

# True once the late branches have moved too, by the description it keeps in OUTPUT: every new
# partition of the parametrizer has taken two branches over, and no former one has any left.
missed_inherited_move_given_up() {
    local output="$1"
    missed_move_taken_over "${output}" 2 || return 1
    jq -e --argjson former "${missed_move_partitions}" '
        all(.units[] | select(.kind == "parametrizer" and .unit < $former); .held == 0)' \
        "${output}.json" >/dev/null
}

# True once the former node reaches the window node again: its own status, kept in OUTPUT, warns of
# nothing about it.
missed_inherited_move_reached() {
    local output="$1"
    partition_node_status "$(branch_saves_host "${missed_move_former_node}")" "${output}.txt" || return 1
    jq -e --arg window "${missed_move_window_node}" '
        all(.warnings[]; startswith("raft member \u0027\($window)\u0027") | not)' "${output}.json" >/dev/null
}

# Cuts the window node off while the late branches move, and lets it hear the former partitions
# before the new ones. A run in which the window node was not lost to both others while the late
# branches moved, or in which it may have heard the new partitions first, shows nothing.
missed_inherited_move_away() {
    local case_dir="$1"
    local away_dir="${case_dir}/away"
    local new_link="${away_dir}/new-node-link"
    local former_link="${away_dir}/former-node-link"
    mkdir -p "${away_dir}/settled"
    branch_saves_phase cut
    node_fault_begin ''
    node_fault_expected_events=()
    missed_inherited_move_cut "${missed_move_new_node}" "${new_link}" 1
    missed_inherited_move_cut "${missed_move_former_node}" "${former_link}" 2
    wait_for "${missed_move_former_node} and ${missed_move_new_node} to take ${missed_move_window_node} for lost" \
        "${missed_move_lost_bound}" missed_move_out_of_reach "${away_dir}/lost" \
        || recovery_fail injection "the cut did not make both others take ${missed_move_window_node} for lost; see missed-inherited-move/away/lost"

    branch_saves_send "${case_dir}" late 0
    wait_for 'the late branches in their new partitions' "${missed_move_moves_bound}" \
        missed_inherited_move_given_up "${case_dir}/late" \
        || recovery_fail product 'the late branches did not move; see missed-inherited-move/late.txt'
    missed_move_out_of_reach "${away_dir}/late" \
        || recovery_fail injection "${missed_move_window_node} came back before the late branches had moved; see missed-inherited-move/away/late"

    branch_saves_phase 'half back'
    missed_inherited_move_heal "${missed_move_former_node}" "${former_link}" 2
    wait_for "${missed_move_former_node} to reach ${missed_move_window_node} again" "${missed_inherited_move_reached_bound}" \
        missed_inherited_move_reached "${away_dir}/half-back" \
        || recovery_fail product "${missed_move_former_node} did not reach ${missed_move_window_node} again; see missed-inherited-move/away/half-back.txt"
    branch_saves_send "${case_dir}" staying 0
    # The window node compares its branches with the lists it knows as soon as one of them changes.
    branch_saves_hold
    missed_inherited_move_on_link "${missed_move_new_node}" installed_as_planned "${new_link}" \
        || recovery_fail injection "${missed_move_new_node} may have reached ${missed_move_window_node} before ${missed_move_former_node} did"
    branch_saves_observe "${case_dir}" told

    branch_saves_phase return
    missed_inherited_move_heal "${missed_move_new_node}" "${new_link}" 1
    wait_for 'the whole cluster' "${missed_move_settle_bound}" \
        cluster_settled_and_connected "${away_dir}/settled" \
        || recovery_fail product "the cluster did not settle once ${missed_move_window_node} was back"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    node_fault_check_events "${away_dir}"
}

# Reads every accepted record into CASE_DIR/accepted.ndjson, and the results of the window and the
# notes that left into totals.ndjson and notes.ndjson. Compares each with what the accepted records
# call for, into totals.json and notes.json, and keeps the readings the window passed over in
# lost.json.
missed_inherited_move_read_ledgers() {
    local case_dir="$1"
    local end
    end="$(missed_inherited_move_source_progress | jq '.end')" \
        || recovery_fail observation 'the end of the source topic could not be read'
    kcat -q -b broker:9092 -C -t "${branch_saves_input_topic}" -o beginning -c "${end}" \
        >"${case_dir}/accepted.ndjson" 2>"${case_dir}/accepted.stderr" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    [[ "$(wc -l <"${case_dir}/accepted.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the source topic did not give its ${end} records"
    jq -c 'select(.content == "reading")' "${case_dir}/accepted.ndjson" >"${case_dir}/readings.ndjson"
    jq -sc -f "${script_dir}/window-readings-expected.jq" "${case_dir}/readings.ndjson" \
        >"${case_dir}/expected-totals.ndjson"
    jq -c 'select(.content == "note")' "${case_dir}/accepted.ndjson" >"${case_dir}/expected-notes.ndjson"
    branch_saves_read_topic "${branch_saves_output_topic}" "${case_dir}/totals.ndjson"
    branch_saves_read_topic "${missed_inherited_move_notes_topic}" "${case_dir}/notes.ndjson"
    local ledger status
    for ledger in totals notes; do
        status=0
        "${script_dir}/verify-ledger.sh" "${case_dir}/expected-${ledger}.ndjson" "${case_dir}/${ledger}.ndjson" \
            "${case_dir}/${ledger}.json" >"${case_dir}/${ledger}.txt" 2>&1 || status=$?
        ((status <= 1)) || recovery_fail observation "the ledger of the ${ledger} could not be verified"
    done
    jq -nc --slurpfile accepted "${case_dir}/readings.ndjson" --slurpfile totals "${case_dir}/totals.ndjson" \
        -f "${script_dir}/window-readings-lost.jq" >"${case_dir}/lost.json" \
        || recovery_fail observation 'the readings the window passed over could not be read'
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
missed_inherited_move_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    missed_inherited_move_read_ledgers "${case_dir}"
    jq -n -L "${script_dir}" --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile notes "${case_dir}/notes.json" --slurpfile lost "${case_dir}/lost.json" \
        --slurpfile change "${case_dir}/change.json" \
        -f "${script_dir}/verify-missed-inherited-move.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the missed-inherited-move evidence'
    branch_saves_report "${case_dir}"
}

run_missed_inherited_move() {
    local case_dir="${artifact_dir}/missed-inherited-move"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    missed_inherited_move_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    missed_inherited_move_change "${case_dir}"
    missed_inherited_move_away "${case_dir}"

    branch_saves_complete "${case_dir}" 12
    missed_move_await_change "${case_dir}"
    branch_saves_observe "${case_dir}" completed
    missed_inherited_move_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/missed-inherited-move-progress.json"
}
