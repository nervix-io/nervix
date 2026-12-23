#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# returning-branch scenario: a window branch that returns after its key's former branch ended, and a
# crash of every node that leaves each processor a list of branches older than the window the
# returning branch saved, judged by a strict result ledger.
#
# The domain chaos_returning installs fixtures/returning-branch.plexus: a window that sums three
# readings per branch, under a parametrizer that holds two branches, fed by an acknowledged Kafka
# source. branch-saves.sh owns how the snapshot interval keeps the list's save apart from the
# windows':
#
#   acme, beta  acme and then beta send a reading, and the processor saves both in its list
#   raise       the interval rises to an hour, so the list's next save is an hour away
#   gamma       gamma takes the place of acme, the less recently active branch
#   touch       beta sends a record its window does not take, so gamma is the less recently active
#   return      acme returns in gamma's place, as a new branch whose window takes one reading
#   lower       the interval falls back, so every window saves at once, acme's returning reading
#               included, while the list still names the branch acme had before
#   crash       every node is killed and started again from its own volume
#   completion  acme and beta send the readings that complete their windows
#
# A node that restores acme's former branch from that list must leave the reading acme's present
# branch saved, for the present branch to continue from. The verdict is strict: the result ledger is
# exactly what the accepted readings of each lifetime of each branch produce, three at a time, and a
# result starts with acme's returning reading; returning-row-lost names that reading when none does.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=returning-branch
branch_saves_domain=chaos_returning
branch_saves_group=chaos_returning
branch_saves_input_topic=chaos_returning_input
branch_saves_output_topic=chaos_returning_totals
branch_saves_window=returning_window
branch_saves_parametrizer=by_returning_key

# The event id of the reading acme's returning branch takes, which the result of its first complete
# window starts with.
returning_branch_returning_reading() {
    branch_saves_fixture return /dev/stdout | jq -r '.event_id'
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
returning_branch_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_read_ledgers "${case_dir}" "${script_dir}/returning-branch-expected.jq"
    jq -sc --arg event_id "$(returning_branch_returning_reading)" \
        '{event_id: $event_id, kept: any(.[]; .content == $event_id)}' "${case_dir}/totals.ndjson" \
        >"${case_dir}/returning.json" \
        || recovery_fail observation 'could not look for the returning reading in the results'
    jq -n --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile returning "${case_dir}/returning.json" \
        -f "${script_dir}/verify-returning-branch.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the returning-branch evidence'
    branch_saves_report "${case_dir}"
}

run_returning_branch() {
    local case_dir="${artifact_dir}/returning-branch"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" acme 0
    branch_saves_send "${case_dir}" beta 0
    # The processor saves its list of both branches, and each branch's window, on the deployment's
    # interval.
    branch_saves_hold
    branch_saves_set_interval "${case_dir}" "${branch_saves_raised_interval}"
    branch_saves_send "${case_dir}" gamma 0
    branch_saves_send "${case_dir}" touch 0
    branch_saves_send "${case_dir}" return 0
    branch_saves_observe "${case_dir}" returned
    branch_saves_set_interval "${case_dir}" "${branch_saves_interval}"
    branch_saves_observe "${case_dir}" before-crash

    branch_saves_crash "${case_dir}"

    branch_saves_observe "${case_dir}" restarted
    branch_saves_complete "${case_dir}" 2
    branch_saves_observe "${case_dir}" completed
    returning_branch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/returning-branch-progress.json"
}
