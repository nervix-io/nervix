#!/usr/bin/env bash
# Runs the packaged CLI through a credential replacement during an election. The shared Kafka
# producer and delivery ledger cover accepted records across the whole operation.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

run_password_rotation() {
    local case_dir="${artifact_dir}/password-rotation"
    [[ "${node_count}" == 3 ]] || recovery_fail setup 'password rotation requires three nodes'
    mkdir -p "${case_dir}/before" "${case_dir}/election" "${case_dir}/after"
    recovery_traffic_startup "${case_dir}"

    phase 'password rotation: open a clock with the original password'
    wait_for 'the initial leader and connected peers' 90 cluster_settled_and_connected "${case_dir}/before"
    local leader
    leader="$(<"${case_dir}/before/leader.txt")"
    local stopped="nervix-${leader##*-}"
    local observer="nervix-1"
    if [[ "${observer}" == "${stopped}" ]]; then
        observer=nervix-2
    fi
    local old_password='rotation-chaos-password-a'
    local new_password='rotation-chaos-password-b'
    cli_command "CREATE USER clock_operator WITH PASSWORD '${old_password}';" >"${case_dir}/create-user.txt" 2>&1
    cli_command 'CREATE PACED DOMAIN rotation_clock WITH PERIOD 1s SKEW 1s;' >"${case_dir}/create-clock.txt" 2>&1
    run_cli rotation_clock 'START;' >"${case_dir}/start-clock.txt" 2>&1
    run_bounded 180 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --domain rotation_clock \
        --username clock_operator --password "${old_password}" domain-clock \
        >"${case_dir}/clock.log" 2>&1 &
    local watching=$!
    wait_for 'the original credential is following the clock' 30 grep -Fq "attached to the clock of domain 'rotation_clock'" "${case_dir}/clock.log"

    phase 'password rotation: stop the leader and reset the account through its successor'
    local container_id
    container_id="$(owned_service_container "${stopped}")"
    recovery_node_stopped "${container_id}"
    run_bounded 60 docker stop --time 45 "${container_id}" >"${case_dir}/leader-stop.txt"
    wait_for 'the two remaining nodes agree on a new leader' 60 survivors_settled "${stopped}" "${case_dir}/election"
    local successor
    successor="$(<"${case_dir}/election/survivor-leader.txt")"
    [[ "${successor}" != "${leader}" ]] || recovery_fail observation 'the serving leader did not change'
    cli_host="nervix-${successor##*-}"
    cli_command "ALTER USER clock_operator SET PASSWORD '${new_password}';" >"${case_dir}/replace-password.txt" 2>&1

    local ended=0
    wait "${watching}" || ended=$?
    printf '%s\n' "${ended}" >"${case_dir}/clock.exit-code"
    if [[ "${ended}" != 1 ]] || ! grep -Fq 'authentication ended. Sign in again.' "${case_dir}/clock.log"; then
        recovery_finding "${case_dir}" 'the open clock did not end with revoked authentication'
    fi
    local previous_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username clock_operator --password "${old_password}" \
        --command 'SHOW CLUSTER STATUS;' >"${case_dir}/previous-sign-in.txt" 2>&1 \
        || previous_status=$?
    if [[ "${previous_status}" != 1 ]] || ! grep -Fq 'authentication failed' "${case_dir}/previous-sign-in.txt"; then
        recovery_finding "${case_dir}" 'sign-in with the superseded password did not receive the authentication refusal'
    fi
    local fresh_status=0
    run_bounded 30 docker compose "${compose_args[@]}" exec -T "${observer}" \
        nervix-cli --server "http://${observer}:47391" --username clock_operator --password "${new_password}" \
        --command 'SHOW CLUSTER STATUS;' >"${case_dir}/fresh-sign-in.txt" 2>&1 \
        || fresh_status=$?
    if [[ "${fresh_status}" != 0 ]]; then
        recovery_finding "${case_dir}" 'a fresh sign-in with the replacement password failed'
    fi
    run_bounded 25 docker start "${container_id}" >"${case_dir}/leader-return.txt"
    recovery_node_started "${container_id}"
    wait_for 'the returning node and both peers are ready' 90 cluster_settled_and_connected "${case_dir}/after"
    jq -n --arg leader "${leader}" --arg successor "${successor}" --arg observer "${observer}" \
        --argjson ended "${ended}" --argjson previous "${previous_status}" --argjson fresh "${fresh_status}" \
        '{initial_leader:$leader, successor:$successor, observing_service:$observer,
          clock_exit_status:$ended, superseded_sign_in_exit_status:$previous, replacement_sign_in_exit_status:$fresh,
          evidence:{clock:"password-rotation/clock.log", superseded_sign_in:"password-rotation/previous-sign-in.txt",
                    replacement_sign_in:"password-rotation/fresh-sign-in.txt", before:"password-rotation/before",
                    after:"password-rotation/after", election:"password-rotation/election"}}' \
        >"${artifact_dir}/results/password-rotation-progress.json"
    recovery_final_boundary
}
