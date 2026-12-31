#!/usr/bin/env bash
# Runs the packaged CLI through permanent user deletion (including deleting the initial bootstrap
# user), recreation under the same spelling, and leader restart/failover under continuous traffic
# from another user. The shared Kafka producer and delivery ledger cover accepted records across
# the whole operation.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

run_user_deletion() {
    local case_dir="${artifact_dir}/user-deletion"
    [[ "${node_count}" == 3 ]] || recovery_fail setup 'user deletion requires three nodes'
    mkdir -p "${case_dir}/before" "${case_dir}/election" "${case_dir}/after"
    recovery_traffic_startup "${case_dir}"

    phase 'user deletion: create replacement admin and sam, and open a clock session on a follower'
    wait_for 'the initial leader and connected peers' 90 cluster_settled_and_connected "${case_dir}/before"
    local leader
    leader="$(<"${case_dir}/before/leader.txt")"
    local stopped="nervix-${leader##*-}"
    local observer="nervix-1"
    if [[ "${observer}" == "${stopped}" ]]; then
        observer=nervix-2
    fi
    local admin_password='user-deletion-admin-password-a'
    local sam_password='user-deletion-sam-password-a'
    cli_command "CREATE USER replacement_admin WITH PASSWORD '${admin_password}';" >"${case_dir}/create-admin.txt" 2>&1
    cli_command "CREATE USER sam WITH PASSWORD '${sam_password}' LABELS { 'team' = 'former' };" >"${case_dir}/create-sam.txt" 2>&1
    cli_command 'CREATE PACED DOMAIN deletion_clock WITH PERIOD 1s SKEW 1s;' >"${case_dir}/create-clock.txt" 2>&1
    run_cli deletion_clock 'START;' >"${case_dir}/start-clock.txt" 2>&1

    run_bounded 180 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --domain deletion_clock \
        --username sam --password "${sam_password}" domain-clock \
        >"${case_dir}/clock.log" 2>&1 &
    local watching=$!
    wait_for 'sam is following the clock' 30 grep -Fq "attached to the clock of domain 'deletion_clock'" "${case_dir}/clock.log"

    phase 'user deletion: stop the leader, delete default and sam on its successor, and recreate sam'
    local container_id
    container_id="$(owned_service_container "${stopped}")"
    recovery_node_stopped "${container_id}"
    run_bounded 60 docker stop --time 45 "${container_id}" >"${case_dir}/leader-stop.txt"
    wait_for 'the two remaining nodes agree on a new leader' 60 survivors_settled "${stopped}" "${case_dir}/election"
    local successor
    successor="$(<"${case_dir}/election/survivor-leader.txt")"
    [[ "${successor}" != "${leader}" ]] || recovery_fail observation 'the serving leader did not change'
    cli_host="nervix-${successor##*-}"

    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${cli_host}" \
        nervix-cli --server "http://${cli_host}:47391" --username replacement_admin --password "${admin_password}" \
        --command 'DELETE USER default;' >"${case_dir}/delete-default.txt" 2>&1
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${cli_host}" \
        nervix-cli --server "http://${cli_host}:47391" --username replacement_admin --password "${admin_password}" \
        --command 'DELETE USER sam;' >"${case_dir}/delete-sam.txt" 2>&1

    local ended=0
    wait "${watching}" || ended=$?
    printf '%s\n' "${ended}" >"${case_dir}/clock.exit-code"
    if [[ "${ended}" != 1 ]] || ! grep -Fq 'authentication ended. Sign in again.' "${case_dir}/clock.log"; then
        recovery_finding "${case_dir}" 'the open clock did not end with revoked authentication when sam was deleted'
    fi

    local deleted_sam_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username sam --password "${sam_password}" \
        --command 'SHOW CLUSTER STATUS;' >"${case_dir}/deleted-sam-sign-in.txt" 2>&1 \
        || deleted_sam_status=$?
    if [[ "${deleted_sam_status}" != 1 ]] || ! grep -Fq 'authentication failed' "${case_dir}/deleted-sam-sign-in.txt"; then
        recovery_finding "${case_dir}" 'sign-in for deleted sam did not receive the generic authentication refusal'
    fi

    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${cli_host}" \
        nervix-cli --server "http://${cli_host}:47391" --username replacement_admin --password "${admin_password}" \
        --command "CREATE USER sam WITH PASSWORD '${sam_password}' LABELS { 'team' = 'successor' };" \
        >"${case_dir}/recreate-sam.txt" 2>&1

    local recreated_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username sam --password "${sam_password}" \
        --command 'DESCRIBE USER sam;' >"${case_dir}/recreated-sam-describe.txt" 2>&1 \
        || recreated_status=$?
    if [[ "${recreated_status}" != 0 ]] \
        || ! grep -Fq "'team' = 'successor'" "${case_dir}/recreated-sam-describe.txt" \
        || grep -Fq "'team' = 'former'" "${case_dir}/recreated-sam-describe.txt"; then
        recovery_finding "${case_dir}" 'recreated sam did not sign in cleanly or inherited former labels'
    fi

    phase 'user deletion: restart former leader with bootstrap secret set and verify deleted initial user stays rejected'
    run_bounded 25 docker start "${container_id}" >"${case_dir}/leader-return.txt"
    recovery_node_started "${container_id}"
    # Update CLI credentials used by recovery helpers to the active admin before final boundary checks.
    cli_username='replacement_admin'
    cli_password="${admin_password}"
    wait_for 'the returning node and both peers are ready' 90 cluster_settled_and_connected "${case_dir}/after"

    local deleted_default_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${stopped}" \
        nervix-cli --server "http://${stopped}:47391" --username default --password "${CHAOS_PASSWORD}" \
        --command 'SHOW CLUSTER STATUS;' >"${case_dir}/deleted-default-sign-in.txt" 2>&1 \
        || deleted_default_status=$?
    if [[ "${deleted_default_status}" != 1 ]] || ! grep -Fq 'authentication failed' "${case_dir}/deleted-default-sign-in.txt"; then
        recovery_finding "${case_dir}" 'returning node resurrected or accepted deleted initial user credentials'
    fi

    jq -n --arg leader "${leader}" --arg successor "${successor}" --arg observer "${observer}" \
        --argjson ended "${ended}" --argjson deleted_sam "${deleted_sam_status}" \
        --argjson recreated_sam "${recreated_status}" --argjson deleted_default "${deleted_default_status}" \
        '{initial_leader:$leader, successor:$successor, observing_service:$observer,
          clock_exit_status:$ended, deleted_sam_sign_in_exit_status:$deleted_sam,
          recreated_sam_exit_status:$recreated_sam, deleted_default_sign_in_exit_status:$deleted_default,
          evidence:{clock:"user-deletion/clock.log", deleted_sam_sign_in:"user-deletion/deleted-sam-sign-in.txt",
                    recreated_sam:"user-deletion/recreated-sam-describe.txt",
                    deleted_default_sign_in:"user-deletion/deleted-default-sign-in.txt",
                    before:"user-deletion/before", after:"user-deletion/after",
                    election:"user-deletion/election"}}' \
        >"${artifact_dir}/results/user-deletion-progress.json"
    recovery_final_boundary
}
