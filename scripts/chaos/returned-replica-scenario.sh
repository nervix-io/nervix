#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# returned-replica scenario: a window whose node is out of reach while a branch begins, which comes
# back as the replica of the node that replaced it and takes the window over again before the source
# sends anything more.
#
# The graph, the readings, the steps and the verdict are those of the replaced-owner scenario
# (replaced-owner-scenario.sh), with one difference. The parametrizer's partition, which keeps the
# list of branches, does not move together with the window: the steady node, which no fault touches,
# owns it from the first step to the last. So its list is right all along, and the run is about what
# the former owner knows of it.
#
#   first       alpha sends three readings, and its branch shows which node owns the partition. That
#               is the steady node
#   place       the window moves onto the former owner with its replica on the new owner, and a node
#               rule keeps it on these two
#   ahead       alpha sends thirty readings to the former owner, which knows the partition's list
#   pause       the former owner is paused until the cluster takes it for lost, and the new owner goes
#               on with the window
#   beta        beta, a new branch, sends two readings to the new owner. The partition lists beta and
#               tells every node it can reach. The former owner hears nothing
#   return      the former owner resumes and becomes the new owner's replica, so it gets beta's window.
#               No reading arrives, and with the hourly scan and snapshot of the deployment nothing
#               else makes the partition tell its followers anything
#   loss        the new owner is killed and stays away. The former owner takes the window over
#   completion  beta sends four readings and alpha three
#
# A node that judges its copies by the list it had before the pause takes beta for a branch that
# ended and drops its window, although the source heard that both readings were done.

# shellcheck source=replaced-owner-scenario.sh
source "${script_dir}/replaced-owner-scenario.sh"

branch_saves_scenario=returned-replica
branch_saves_graph=replaced-owner
replaced_owner_partition_part=steady

# Requires the partition on the steady node alone still, by every node's metrics. A partition that
# moved would have told its list to every node anew, so the run would show nothing.
returned_replica_require_steady_partition() {
    local case_dir="$1"
    capture_all_metrics "${case_dir}/metrics-returned" \
        || recovery_fail observation 'the live branches could not be read once the former owner was back'
    local owners
    owners="$(branch_saves_partition_nodes "${case_dir}/metrics-returned")" \
        || recovery_fail observation 'the live branches could not be read once the former owner was back'
    [[ "${owners}" == "${replaced_owner_steady}" ]] \
        || recovery_fail observation "the partition is not on ${replaced_owner_steady} alone but on ${owners//$'\n'/ }; see ${branch_saves_scenario}/metrics-returned"
}

run_returned_replica() {
    replaced_owner_dir="${artifact_dir}/${branch_saves_scenario}"
    local case_dir="${replaced_owner_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" first 1
    replaced_owner_place "${case_dir}"
    branch_saves_send "${case_dir}" ahead 11
    replaced_owner_let_replica_follow

    replaced_owner_replace "${case_dir}"
    replaced_owner_let_replica_follow
    returned_replica_require_steady_partition "${case_dir}"
    branch_saves_observe "${case_dir}" returned

    replaced_owner_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/${branch_saves_scenario}-progress.json"
}
