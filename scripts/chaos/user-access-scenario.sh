#!/usr/bin/env bash
# Runs the packaged CLI through account suspension and re-enablement during an election under
# continuous traffic from another user. The shared Kafka producer and delivery ledger cover
# accepted records across the whole operation.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

run_user_access() {
    local case_dir="${artifact_dir}/user-access"
    [[ "${node_count}" == 3 ]] || recovery_fail setup 'user access requires three nodes'
    mkdir -p "${case_dir}/before" "${case_dir}/election" "${case_dir}/after"
    recovery_traffic_startup "${case_dir}"

    phase 'user access: create operator and open a clock session on a follower'
    wait_for 'the initial leader and connected peers' 90 cluster_settled_and_connected "${case_dir}/before"
    local leader
    leader="$(<"${case_dir}/before/leader.txt")"
    local stopped="nervix-${leader##*-}"
    local observer="nervix-1"
    if [[ "${observer}" == "${stopped}" ]]; then
        observer=nervix-2
    fi
    local sam_password='user-access-chaos-password-a'
    cli_command "CREATE USER sam WITH PASSWORD '${sam_password}' LABELS { 'team' = 'platform' };" >"${case_dir}/create-user.txt" 2>&1
    cli_command 'CREATE PACED DOMAIN access_clock WITH PERIOD 1s SKEW 1s;' >"${case_dir}/create-clock.txt" 2>&1
    run_cli access_clock 'START;' >"${case_dir}/start-clock.txt" 2>&1
    run_bounded 180 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --domain access_clock \
        --username sam --password "${sam_password}" domain-clock \
        >"${case_dir}/clock.log" 2>&1 &
    local watching=$!
    wait_for 'sam is following the clock' 30 grep -Fq "attached to the clock of domain 'access_clock'" "${case_dir}/clock.log"

    phase 'user access: stop the leader and disable sam through its successor'
    local container_id
    container_id="$(owned_service_container "${stopped}")"
    recovery_node_stopped "${container_id}"
    run_bounded 60 docker stop --time 45 "${container_id}" >"${case_dir}/leader-stop.txt"
    wait_for 'the two remaining nodes agree on a new leader' 60 survivors_settled "${stopped}" "${case_dir}/election"
    local successor
    successor="$(<"${case_dir}/election/survivor-leader.txt")"
    [[ "${successor}" != "${leader}" ]] || recovery_fail observation 'the serving leader did not change'
    cli_host="nervix-${successor##*-}"
    cli_command 'ALTER USER sam DISABLE;' >"${case_dir}/disable-sam.txt" 2>&1

    local ended=0
    wait "${watching}" || ended=$?
    printf '%s\n' "${ended}" >"${case_dir}/clock.exit-code"
    if [[ "${ended}" != 1 ]] || ! grep -Fq 'authentication ended. Sign in again.' "${case_dir}/clock.log"; then
        recovery_finding "${case_dir}" 'the open clock did not end with revoked authentication when sam was disabled'
    fi

    local disabled_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username sam --password "${sam_password}" \
        --command 'SHOW CLUSTER STATUS;' >"${case_dir}/disabled-sign-in.txt" 2>&1 \
        || disabled_status=$?
    if [[ "${disabled_status}" != 1 ]] || ! grep -Fq 'authentication failed' "${case_dir}/disabled-sign-in.txt"; then
        recovery_finding "${case_dir}" 'sign-in for disabled sam did not receive the generic authentication refusal'
    fi

    cli_command 'DESCRIBE USER sam;' >"${case_dir}/describe-disabled.txt" 2>&1
    if ! grep -Fq 'status: disabled' "${case_dir}/describe-disabled.txt" \
        || ! grep -Fq "'team' = 'platform'" "${case_dir}/describe-disabled.txt"; then
        recovery_finding "${case_dir}" 'DESCRIBE USER did not report disabled status and retained labels'
    fi

    phase 'user access: re-enable sam and verify fresh sign-in and leader return'
    cli_command 'ALTER USER sam ENABLE;' >"${case_dir}/enable-sam.txt" 2>&1
    local restored_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username sam --password "${sam_password}" \
        --command 'DESCRIBE USER sam;' >"${case_dir}/restored-sign-in.txt" 2>&1 \
        || restored_status=$?
    if [[ "${restored_status}" != 0 ]] || ! grep -Fq 'status: enabled' "${case_dir}/restored-sign-in.txt"; then
        recovery_finding "${case_dir}" 'a fresh sign-in after re-enable failed or did not report enabled status'
    fi

    run_bounded 25 docker start "${container_id}" >"${case_dir}/leader-return.txt"
    recovery_node_started "${container_id}"
    wait_for 'the returning node and both peers are ready' 90 cluster_settled_and_connected "${case_dir}/after"
    jq -n --arg leader "${leader}" --arg successor "${successor}" --arg observer "${observer}" \
        --argjson ended "${ended}" --argjson disabled "${disabled_status}" --argjson restored "${restored_status}" \
        '{initial_leader:$leader, successor:$successor, observing_service:$observer,
          clock_exit_status:$ended, disabled_sign_in_exit_status:$disabled, restored_sign_in_exit_status:$restored,
          evidence:{clock:"user-access/clock.log", disabled_sign_in:"user-access/disabled-sign-in.txt",
                    describe_disabled:"user-access/describe-disabled.txt",
                    restored_sign_in:"user-access/restored-sign-in.txt", before:"user-access/before",
                    after:"user-access/after", election:"user-access/election"}}' \
        >"${artifact_dir}/results/user-access-progress.json"
    recovery_final_boundary
}
