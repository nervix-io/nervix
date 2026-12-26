#!/usr/bin/env bash
# Sourced by a scenario that decides on which node every entity of its graph runs. Owns placing such
# a graph before its domain starts, from the scenario's plan: a function that prints every entity with
# its node, one "KIND NAME NODE" a line.

# True when SHOW CLUSTER STATUS names the planned node as the owner of every entity of DOMAIN that PLAN
# prints. Keeps the answer in CASE_DIR/placement.txt.
planned_graph_placed() {
    local domain="$1"
    local plan="$2"
    local case_dir="$3"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/placement.txt" 2>&1 || return 1
    local kind name node
    while read -r kind name node; do
        grep -Eq "domain=${domain} kind=${kind,,} name=${name} (unit=[^ ]+ )?owner=${node}( |\$)" \
            "${case_dir}/placement.txt" || return 1
    done < <("${plan}")
}

# Places the entities of DOMAIN that PLAN prints, one statement for each node, and waits until every
# one runs on its planned node. Keeps every answer in CASE_DIR.
planned_graph_place() {
    local domain="$1"
    local plan="$2"
    local case_dir="$3"
    local evidence="${case_dir##*/}"
    local node selection
    for node in "${node_names[@]}"; do
        selection="$("${plan}" | awk -v node="${node}" '$3 == node { printf "%s%s %s", separator, $1, $2; separator = ", " }')"
        [[ -n "${selection}" ]] || continue
        run_cli "${domain}" "RELOCATE ${selection} ONTO NODE ${node} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-${node}.txt" 2>&1 \
            || recovery_fail product "the graph could not be placed on ${node}; see ${evidence}/relocate-${node}.txt"
    done
    wait_for "the ${scenario} graph on its planned nodes" 60 planned_graph_placed "${domain}" "${plan}" "${case_dir}" \
        || recovery_fail product "the ${scenario} graph did not report its planned owners; see ${evidence}/placement.txt"
}
