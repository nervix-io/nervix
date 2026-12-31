#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# equal-copies scenario: the loss of an owner whose two replicas both saved its newest rows, one of
# which joined later than the other, judged by the rows the recovered relay shows and by a strict
# delivery ledger.
#
# The cluster keeps two state replicas and saves state every second, so each version reaches the
# disks of all three nodes. Every node has one part for the whole run, and none restarts before the
# loss:
#
#   owner  a follower that runs both graphs until it is killed and recorded lost
#   first  the other follower, a replica of either domain from its installation
#   later  the leader, which is cordoned while chaos_copies is installed and then joins as its
#          second replica
#
# Two domains install the graph of the surviving-copy scenario over the same input, and only the
# moment of their installation differs:
#
#                              chaos_copies                     chaos_copies_control
#   installation, version 1    is copied to the first alone     does not exist yet
#   UNCORDON of the later one  makes it the second replica      is installed with both replicas
#   versions 2 and 3           are sent to both domains and saved on all three nodes
#   loss of the owner          both domains recover on the two replicas
#   record 4                   shows that both domains run again
#
# Whenever the replicas of a relay change, every node that holds it takes its part of the relay up
# once more. So the two replicas of chaos_copies have done that a different number of times when they
# save version 3, and those of the control equally often. That number says nothing about the rows.
# The replicas hold the same version in either domain, so the recovery must go on from it. If it
# takes equal copies for contradicting ones, it can use neither of them, and the relay comes back
# without a row.
#
# Each domain also has a placement rule that keeps the graph nodes a record passes on one node. Such
# a group is given the replica it lacks even on an image that fails missing-copy, so what this
# scenario judges never hides behind that defect.
#
# No source can hide what is lost: the group had committed every profile at the broker before the
# owner died, so none is read again. When the control loses or repeats something too, the later
# replica is not the cause, and the run judges nothing.
#
# The verdict is strict: every row complete and at its saved version, and every record delivered
# exactly once.

# The graph, its input, its two domains, the readers and checks of what they hold, the steps around
# the loss and the verdict are those of surviving-copy.
# shellcheck source=surviving-copy-scenario.sh
source "${script_dir}/surviving-copy-scenario.sh"
surviving_copy_title='equal copies'
surviving_copy_rules=('CREATE PLACEMENT copies_together DOMAIN WIDE REQUIRE COLOCATION;')

# The replica either domain has from its installation, and the one chaos_copies gets later, both
# chosen from the running cluster.
equal_copies_first=""
equal_copies_later=""

# Gives every node its part from the cluster status kept in OUTPUT.txt, and records the parts in
# OUTPUT.json.
equal_copies_choose_nodes() {
    local output="$1"
    surviving_copy_choose_nodes "${output}" || return 1
    equal_copies_first="${surviving_copy_absent}"
    equal_copies_later="${surviving_copy_steady}"
    jq -n --arg owner "${surviving_copy_owner}" --arg first "${equal_copies_first}" \
        --arg later "${equal_copies_later}" \
        '{owner: $owner, first: $first, later: $later}' >"${output}.json"
}

run_equal_copies() {
    local case_dir="${artifact_dir}/equal-copies"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'equal copies: install the graph while one node is cordoned'
    failure_category=product
    equal_copies_choose_nodes "${case_dir}/nodes" \
        || surviving_copy_fail observation 'the cluster reported no leader with two followers'
    surviving_copy_set_cordons "${case_dir}" CORDON "${equal_copies_later}" "${equal_copies_later}"
    surviving_copy_install "${case_dir}" "${surviving_copy_judged}"
    surviving_copy_send "${case_dir}" 1
    surviving_copy_require_in_place "${case_dir}/placement-version-1" 'with version 1 sent' \
        "${equal_copies_first}"

    phase "equal copies: ${equal_copies_later} joins as the second replica"
    surviving_copy_set_cordons "${case_dir}" UNCORDON '(none)' "${equal_copies_later}"
    surviving_copy_require_in_place "${case_dir}/placement-joined" 'with no node cordoned'

    phase 'equal copies: install the control'
    surviving_copy_install "${case_dir}" "${surviving_copy_control}"
    surviving_copy_await_rows "${case_dir}" 1
    surviving_copy_await_record "${case_dir}" 1
    surviving_copy_send "${case_dir}" 2
    surviving_copy_send "${case_dir}" 3
    surviving_copy_hold "$(epoch_ms)"
    surviving_copy_require_in_place "${case_dir}/placement-before-loss" 'with version 3 sent'
    surviving_copy_require_partitions "${case_dir}/metrics-before-loss.txt"

    surviving_copy_lose_only_owner "${case_dir}"
    surviving_copy_read_recovered "${case_dir}"
    surviving_copy_return_owner "${case_dir}" "${surviving_copy_owner}"
    surviving_copy_verify "${case_dir}"
    recovery_final_boundary
    jq -n --slurpfile nodes "${case_dir}/nodes.json" --slurpfile control "${case_dir}/control.json" \
        --slurpfile judged "${case_dir}/verdict.json" \
        '{nodes: $nodes[0], control: $control[0], judged: $judged[0]}' \
        >"${artifact_dir}/results/equal-copies-progress.json"
}
