#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# new-keys scenario: customers who send their first reading after a change of a partition count ended,
# when the partitions that would have held them before the change run on other nodes than then.
#
# The graph, its customers and its verdict are those of the traded-keys scenario
# (traded-keys-scenario.sh). Here the count changes once, from four to twelve. Four divides twelve, so
# a key stays in its partition or moves to one that only the larger count has, and no two partitions
# take keys over from each other.
#
#   reading 0        of the early customers, who are known before the change
#   change 1         ALTER PARAMETRIZER to twelve partitions, and reading 1 of the early customers.
#                    The change ends.
#   drain            DRAIN NODE of the node that runs most of the first four partitions. They start on
#                    other nodes, where nothing is left of the change. Partitions on other nodes stay
#                    where they are, and some of those took keys over from a partition that moved.
#   readings 2 and 3 of the early customers, which show that the moved partitions work
#   readings 4 and 5 of the late customers, the first ones they send
#
# A partition that stayed has to know that the change is over and that nobody holds a new key for it.
# One that still believes in the change asks the partition where the smaller count placed the key.
# That one started after the change and refuses, and the source keeps the reading and asks again for
# good.
#
# The verdict is strict: every reading delivered exactly once from the partition its key lies in,
# every window with both readings of its pair, no negative acknowledgement, all readings delivered
# within their bound, and the change ended. The first step that fails is the last one the run makes.

# shellcheck source=traded-keys-scenario.sh
source "${script_dir}/traded-keys-scenario.sh"

# The generator knows the partition of every customer under a count that divides twelve.
new_keys_count=12
# One topic partition for each partition of the larger count.
traded_keys_readings_partitions="${new_keys_count}"
# A traded-keys run waits for its late customers before it looks for the end of a change. Nobody waits
# here, so the bound covers that time too.
traded_keys_end_bound=120
# The longest the drained node's units may take to move, one after another.
new_keys_drain_bound=180

# Reads where every unit of the domain runs into FILE.json.
new_keys_units() {
    local file="$1"
    cli_command 'SHOW CLUSTER STATUS;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" --arg domain "${traded_keys_domain}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .owner != "-")]' "${file}.txt" >"${file}.json"
}

# The node that runs most of the partitions the smaller count had, by the relay's units in UNITS. The
# status does not list the parametrizer's own partitions, which the scheduler places with the relay's.
new_keys_former_node() {
    jq -er --argjson first "${traded_keys_first_count}" '
        [.[] | select(.kind == "relay" and .name == "traded_readings")
         | select((.unit | ltrimstr("partition:") | tonumber) < $first)]
        | group_by(.owner) | max_by(length)[0].owner' "$1"
}

# True once NODE runs no unit of the domain. FILE.json keeps where they run.
new_keys_moved_off() {
    new_keys_units "$2" \
        && jq -e --arg node "$1" 'length > 0 and all(.[]; .owner != $node)' "$2.json" >/dev/null
}

# The partitions, by their units in BEFORE and AFTER the drain, that stayed where they were while the
# partition that held their keys under the smaller count moved: the ones this run is about.
new_keys_tested_partitions() {
    jq -nc --argjson first "${traded_keys_first_count}" --slurpfile before "$1" --slurpfile after "$2" '
        def owners: map(select(.kind == "relay" and .name == "traded_readings")
                        | {(.unit | ltrimstr("partition:")): .owner}) | add;
        ($before[0] | owners) as $before | ($after[0] | owners) as $after
        | def moved: $before[tostring] != $after[tostring];
          [$before | keys[] | tonumber | select(. >= $first and (moved | not) and (. % $first | moved))]
        | sort'
}

# Empties the node that runs most of the partitions the smaller count had. CASE_DIR/drain.json names
# it and the partitions the drain made worth testing.
new_keys_drain() {
    local case_dir="$1"
    # The statement answers once the units moved.
    local compose_call_timeout="${new_keys_drain_bound}"
    traded_keys_phase 'DRAIN NODE'
    failure_category=product
    new_keys_units "${case_dir}/units-before" \
        || traded_keys_fail observation 'could not read where the partitions run; see new-keys/units-before.stderr'
    new_keys_node="$(new_keys_former_node "${case_dir}/units-before.json")" \
        || traded_keys_fail observation 'the cluster status lists no partition of the relay; see new-keys/units-before.txt'
    cli_command "DRAIN NODE ${new_keys_node};" >"${case_dir}/drain.txt" 2>&1 \
        || traded_keys_fail product "DRAIN NODE ${new_keys_node} was refused; see new-keys/drain.txt"
    wait_for "the domain off ${new_keys_node}" "${new_keys_drain_bound}" \
        new_keys_moved_off "${new_keys_node}" "${case_dir}/units-after" \
        || traded_keys_fail product "DRAIN NODE ${new_keys_node} left units behind; see new-keys/units-after.txt"
    local tested
    tested="$(new_keys_tested_partitions "${case_dir}/units-before.json" "${case_dir}/units-after.json")"
    jq -nc --arg node "${new_keys_node}" --argjson tested "${tested}" \
        '{node: $node, tested_partitions: $tested}' >"${case_dir}/drain.json"
    [[ "${tested}" != '[]' ]] \
        || traded_keys_fail observation 'every partition moved with the one that held its keys before, so the run shows nothing; see new-keys/drain.json'
}

# Sends the next reading of CUSTOMERS and records whether it arrived as a step of the run.
new_keys_send() {
    local case_dir="$1"
    local customers="$2"
    local step="reading ${traded_keys_sequence} of the ${customers} customers"
    traded_keys_phase "${step}"
    local started_ms
    started_ms="$(epoch_ms)"
    traded_keys_produce "${new_keys_count}" "${customers}"
    local delivered=true
    traded_keys_settle "${case_dir}" || delivered=false
    traded_keys_sequence=$((traded_keys_sequence + 1))
    traded_keys_record_step "${case_dir}" "${step}" "${delivered}" null "${started_ms}"
}

run_new_keys() {
    local case_dir="${artifact_dir}/new-keys"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    traded_keys_install "${case_dir}"

    traded_keys_phase 'reading 0 of the early customers'
    traded_keys_produce "${traded_keys_first_count}" early
    traded_keys_settle "${case_dir}" \
        || traded_keys_fail product 'the readings before the change did not arrive; see new-keys/settle.ndjson'
    traded_keys_sequence=1
    traded_keys_change "${case_dir}" 1 "${traded_keys_first_count}" "${new_keys_count}" early
    if [[ "${traded_keys_broken}" == false ]]; then
        new_keys_drain "${case_dir}"
        local customers
        for customers in early early late late; do
            new_keys_send "${case_dir}" "${customers}"
            [[ "${traded_keys_broken}" == false ]] || break
        done
        cli_command "UNCORDON NODE ${new_keys_node};" >"${case_dir}/uncordon.txt" 2>&1 \
            || traded_keys_fail product "UNCORDON NODE ${new_keys_node} was refused; see new-keys/uncordon.txt"
    fi
    sleep "${traded_keys_quiet_seconds}"
    traded_keys_negative_snapshot "${case_dir}" after

    traded_keys_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/new-keys-progress.json"
}
