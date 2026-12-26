#!/usr/bin/env bash
# Sourced, after branch-saves.sh, by a scenario that changes its parametrizer's partition count and
# decides which nodes the partitions lie on. Owns how such a scenario reads what the parametrizer
# says about its partitions, and how it places them. A cordoned node takes no new work and keeps what
# it has, so the nodes cordoned while a graph is installed get none of it, and those cordoned while
# the count changes get none of the partitions the change adds. The scenario owns which node plays
# which part, the counts it waits for and its verdict.

# DESCRIBE PARAMETRIZER waits for the owner of every partition without a limit of its own.
partition_moves_describe_bound=30
partition_moves_placement_bound=60

# Reads what the parametrizer says about its partitions and their moves into OUTPUT.txt and parses it
# into OUTPUT.json.
partition_moves_describe() {
    local output="$1"
    local compose_call_timeout="${partition_moves_describe_bound}"
    rm -f "${output}.json"
    branch_saves_cli "DESCRIBE PARAMETRIZER ${branch_saves_parametrizer};" "${output}.stderr" \
        >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${output}.txt" >"${output}.json"
}

# True when the description in FILE shows PARTITIONS partitions and no change that still moves keys.
partition_moves_finished() {
    local file="$1"
    local partitions="$2"
    jq -e --argjson partitions "${partitions}" '.partitions == $partitions and .previous == null' \
        "${file}" >/dev/null
}

# Runs STATEMENT, CORDON NODE or UNCORDON NODE, for each of NODES, and keeps the answers in
# CASE_DIR/placement. Without a node there is nothing to run.
partition_moves_cordon() {
    local case_dir="$1"
    local statement="$2"
    shift 2
    (($# > 0)) || return 0
    mkdir -p "${case_dir}/placement"
    local node
    for node in "$@"; do
        printf '%s %s;\n' "${statement}" "${node}" >>"${case_dir}/placement/cordons.txt"
        cli_command "${statement} ${node};" >>"${case_dir}/placement/cordons.txt" 2>&1 \
            || recovery_fail product "${statement} ${node} was refused; see ${branch_saves_scenario}/placement/cordons.txt"
    done
}

# True once SHOW CLUSTER STATUS, kept in OUTPUT, puts every unit of the domain on NODE, with its
# parametrized graph nodes divided into PARTITIONS.
partition_moves_graph_on() {
    local node="$1"
    local partitions="$2"
    local output="$3"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" --arg domain "${branch_saves_domain}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .owner != "-") | {kind, name, unit, owner}]' \
        "${output}.txt" >"${output}.json" || return 1
    jq -e --arg node "${node}" --argjson partitions "${partitions}" '
        (map(select(.unit | startswith("partition:")) | .unit) | unique | length) == $partitions
        and all(.[]; .owner == $node)' "${output}.json" >/dev/null
}

# Installs the scenario's graph, whose parametrizer has PARTITIONS, on NODE, while the nodes OTHERS
# names take no new work.
partition_moves_install_on() {
    local case_dir="$1"
    local node="$2"
    local partitions="$3"
    shift 3
    partition_moves_cordon "${case_dir}" 'CORDON NODE' "$@"
    branch_saves_install "${case_dir}"
    wait_for "the graph on ${node}" "${partition_moves_placement_bound}" \
        partition_moves_graph_on "${node}" "${partitions}" "${case_dir}/placement/installed" \
        || recovery_fail injection "the graph is not on ${node}; see ${branch_saves_scenario}/placement/installed.txt"
    partition_moves_cordon "${case_dir}" 'UNCORDON NODE' "$@"
}

# Changes the partition count to PARTITIONS, while the nodes AWAY names take none of the partitions
# the change adds.
partition_moves_change() {
    local case_dir="$1"
    local partitions="$2"
    shift 2
    branch_saves_phase 'partition change'
    partition_moves_cordon "${case_dir}" 'CORDON NODE' "$@"
    branch_saves_cli "ALTER PARAMETRIZER ${branch_saves_parametrizer} SET PARTITIONS ${partitions};" \
        >"${case_dir}/change.txt" 2>&1 \
        || recovery_fail product "the partition change was refused; see ${branch_saves_scenario}/change.txt"
    partition_moves_cordon "${case_dir}" 'UNCORDON NODE' "$@"
}
