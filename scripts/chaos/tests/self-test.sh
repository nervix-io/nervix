#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chaos_dir="$(cd "${script_dir}/.." && pwd)"
# shellcheck source=../tool-images.sh
source "${chaos_dir}/tool-images.sh"
# shellcheck source=../require-jq.sh
source "${chaos_dir}/require-jq.sh"
# shellcheck source=../cluster-parameters.sh
source "${chaos_dir}/cluster-parameters.sh"
# shellcheck source=cluster-parameters-fixture.sh
source "${script_dir}/cluster-parameters-fixture.sh"
# shellcheck source=../verifier-self-check.sh
source "${chaos_dir}/verifier-self-check.sh"

if ! chaos_jq_supported; then
    printf 'self-test failed: the chaos scripts need jq 1.8 or later, not %s\n' "$(chaos_jq_found)" >&2
    exit 1
fi
# A scenario's verifier self-check names the directory in which a failed self-test keeps its
# evidence.
if [[ "$#" -eq 2 && "$1" == --evidence && -n "$2" ]]; then
    export CHAOS_SELF_TEST_EVIDENCE="$2"
elif [[ "$#" -ne 0 ]]; then
    printf 'usage: self-test.sh [--evidence DIRECTORY]\n' >&2
    exit 2
fi

"${script_dir}/role-wait-self-test.sh"
"${script_dir}/instance-owners-self-test.sh"
"${script_dir}/outward-tls-self-test.sh"
"${script_dir}/pause-delivery-self-test.sh"
"${script_dir}/hold-quorum-self-test.sh"
"${script_dir}/output-boundary-self-test.sh"
"${script_dir}/image-package-self-test.sh"
"${script_dir}/local-image-self-test.sh"
"${script_dir}/startup-status-self-test.sh"
"${script_dir}/observation-helpers-self-test.sh"
"${script_dir}/backup-fixture-self-test.sh"
bash "${script_dir}/bigquery-fixture-self-test.sh"
bash "${script_dir}/elasticsearch-fixture-self-test.sh"
"${script_dir}/verifier-self-check-self-test.sh"
bash "${script_dir}/binding-image-self-test.sh"

fail() {
    printf 'self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_verification_failure() {
    local case_name="$1"
    local expected="$2"
    local observed="$3"
    local result="$4"
    local jq_check="$5"
    local status=0

    "${chaos_dir}/verify-ledger.sh" "${expected}" "${observed}" "${result}" || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected verifier verdict 1"
    jq -e "${jq_check}" "${result}" >/dev/null \
        || fail "${case_name} did not report the expected category"
}

tmp_dir="$(mktemp -d)"
self_test_cleanup() {
    if [[ -n "${cleanup_run_id:-}" ]]; then
        "${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --quiet >/dev/null 2>&1 || true
    fi
    rm -rf "${tmp_dir}"
}
trap self_test_cleanup EXIT

restart_verifier="${chaos_dir}/verify-restart-evidence.sh"
inspection_before="${tmp_dir}/before.json"
inspection_stopped="${tmp_dir}/stopped.json"
inspection_started="${tmp_dir}/started.json"
shutdown_log="${tmp_dir}/shutdown.log"
test_run_id="self-test"
test_project="nervix-chaos-self-test"
test_image_id="sha256:$(printf 'f%.0s' {1..64})"
test_container_id="$(printf 'a%.0s' {1..64})"
jq -n \
    --arg id "${test_container_id}" \
    --arg name "/${test_project}-nervix-1-1" \
    --arg image "${test_image_id}" \
    --arg project "${test_project}" '
    [{Id:$id,Name:$name,Image:$image,Config:{Labels:{
      "io.nervix.chaos.run":"self-test",
      "io.nervix.chaos.role":"node",
      "io.nervix.chaos.target":"true",
      "com.docker.compose.project":$project,
      "com.docker.compose.service":"nervix-1"
    }},Mounts:[{Type:"volume",Name:($project+"_node-1-data")}],
    State:{Running:true,ExitCode:0,OOMKilled:false,StartedAt:"2026-09-27T00:00:00Z"}}]
    ' >"${inspection_before}"
jq '.[0].HostConfig.RestartPolicy.Name = "no"' "${inspection_before}" >"${tmp_dir}/before-with-policy.json"
mv "${tmp_dir}/before-with-policy.json" "${inspection_before}"
jq '.[0].State.Running = false' "${inspection_before}" >"${inspection_stopped}"
jq '.[0].State.StartedAt = "2026-09-27T00:01:00Z"' \
    "${inspection_before}" >"${inspection_started}"
printf '%s\n' \
    'shutdown admission phase finished outcome=Completed' \
    'shutdown save phase finished outcome=Completed' \
    'shutdown move phase finished outcome=Moved' \
    'shutdown terminal-teardown phase finished outcome=Completed' \
    >"${shutdown_log}"

"${restart_verifier}" before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_before}"
"${restart_verifier}" stopped "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_stopped}" "${shutdown_log}"
"${restart_verifier}" started "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_started}"

# Requires the restart verifier to refuse CASE with STATUS: 1 for evidence that is not the target's or
# a phase that did not take effect, 3 for a target that ended, but not in order.
expect_restart_refusal() {
    local expected="$1"
    local case_name="$2"
    shift 2
    local status=0
    "${restart_verifier}" "$@" >"${tmp_dir}/restart-failure.txt" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] \
        || fail "${case_name} returned ${status}, expected failure ${expected}"
}

expect_restart_failure() {
    expect_restart_refusal 1 "$@"
}

jq '.[0].Config.Labels["com.docker.compose.service"] = "nervix-2"' \
    "${inspection_before}" >"${tmp_dir}/wrong-target.json"
expect_restart_failure 'wrong target' before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${tmp_dir}/wrong-target.json"
expect_restart_failure 'ineffective stop' stopped "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_before}" "${shutdown_log}"
jq '.[0].State.ExitCode = 137' "${inspection_stopped}" >"${tmp_dir}/forced.json"
expect_restart_refusal 3 'forced SIGKILL' stopped "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${tmp_dir}/forced.json" "${shutdown_log}"
grep -Fxq 'nervix-1 did not exit cleanly: exit status 137' "${tmp_dir}/restart-failure.txt" \
    || fail 'a forced stop did not name its exit status'
grep -v 'shutdown save phase finished' "${shutdown_log}" >"${tmp_dir}/unsaved-shutdown.log"
expect_restart_refusal 3 'missing save phase' stopped "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_stopped}" "${tmp_dir}/unsaved-shutdown.log"
# The ended check leaves the moves to its caller: it admits an exit with status 1 exactly when the
# node reports that its moves were disrupted, and otherwise requires what the stopped check does.
jq '.[0].State.ExitCode = 1' "${inspection_stopped}" >"${tmp_dir}/exited-with-1.json"
disrupted_log="${tmp_dir}/disrupted-shutdown.log"
sed 's/outcome=Moved/outcome=Disrupted/' "${shutdown_log}" >"${disrupted_log}"
"${restart_verifier}" ended "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_stopped}" "${shutdown_log}"
"${restart_verifier}" ended "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${tmp_dir}/exited-with-1.json" "${disrupted_log}"
# Expects the ended check to fail with STATUS for the CURRENT inspection and the shutdown LOG.
expect_ended_refusal() {
    local expected="$1"
    local case_name="$2"
    shift 2
    expect_restart_refusal "${expected}" "${case_name}" ended "${test_run_id}" "${test_project}" nervix-1 \
        "${test_image_id}" "${inspection_before}" "$1" "$2"
}
expect_ended_refusal 1 'an ineffective stop that a caller judges' "${inspection_before}" "${shutdown_log}"
expect_ended_refusal 3 'a forced SIGKILL that a caller judges' "${tmp_dir}/forced.json" "${disrupted_log}"
expect_ended_refusal 3 'status 1 after complete moves' "${tmp_dir}/exited-with-1.json" "${shutdown_log}"
expect_ended_refusal 3 'status 0 after disrupted moves' "${inspection_stopped}" "${disrupted_log}"
grep -v 'shutdown save phase' "${disrupted_log}" >"${tmp_dir}/unsaved-disrupted-shutdown.log"
expect_ended_refusal 3 'a disrupted stop without its save phase' \
    "${tmp_dir}/exited-with-1.json" "${tmp_dir}/unsaved-disrupted-shutdown.log"
{
    cat "${disrupted_log}"
    printf 'repeated termination signal received; abandoning graceful shutdown\n'
} >"${tmp_dir}/abandoned-shutdown.log"
expect_ended_refusal 3 'an abandoned stop that a caller judges' \
    "${tmp_dir}/exited-with-1.json" "${tmp_dir}/abandoned-shutdown.log"
printf '%s\n' 'shutdown move phase finished outcome=Disrupted' \
    >>"${shutdown_log}"
expect_restart_refusal 3 'disrupted moves' stopped "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_stopped}" "${shutdown_log}"
jq '.[0].Mounts[0].Name = "other-volume"' \
    "${inspection_started}" >"${tmp_dir}/wrong-volume.json"
expect_restart_failure 'changed volume' started "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${tmp_dir}/wrong-volume.json"

drain_verifier="${chaos_dir}/verify-drain-evidence.sh"
expect_drain_failure() {
    local case_name="$1"
    local shutdown_log_path="$2"
    local status=0
    "${drain_verifier}" nervix-2 "${shutdown_log_path}" >"${tmp_dir}/drain-failure.txt" 2>&1 \
        || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected failure 1"
}
printf '%s\n' \
    'INFO nervix_server::application::scheduling: drained local node before graceful shutdown node_id=node-2 leader=node-1' \
    'INFO nervix_server::application::shutdown: shutdown move phase finished outcome=Moved' \
    >"${tmp_dir}/completed-drain.log"
"${drain_verifier}" nervix-2 "${tmp_dir}/completed-drain.log"
printf '%s\n' \
    'WARN nervix_server::application::scheduling: failed to drain local node before graceful shutdown node_id=node-2 leader=node-1' \
    'INFO nervix_server::application::shutdown: shutdown move phase finished outcome=Disrupted' \
    >"${tmp_dir}/abandoned-drain.log"
expect_drain_failure 'disrupted moves' "${tmp_dir}/abandoned-drain.log"
grep -Fq 'failed to drain local node before graceful shutdown' "${tmp_dir}/drain-failure.txt" \
    || fail 'a disrupted move verdict did not name the drain record'
printf '%s\n' \
    'INFO nervix_server::application::scheduling: no other node can take this node'"'"'s units, so they stay saved here and a restart restores them node_id=node-2' \
    'INFO nervix_server::application::shutdown: shutdown move phase finished outcome=NowhereToMove' \
    >"${tmp_dir}/nowhere-drain.log"
expect_drain_failure 'nowhere to move' "${tmp_dir}/nowhere-drain.log"
printf '%s\n' 'INFO nervix_server::application::shutdown: shutdown admission phase finished outcome=Completed' \
    >"${tmp_dir}/missing-drain.log"
expect_drain_failure 'missing move phase' "${tmp_dir}/missing-drain.log"
cat "${tmp_dir}/completed-drain.log" "${tmp_dir}/completed-drain.log" >"${tmp_dir}/two-drains.log"
expect_drain_failure 'two move phases' "${tmp_dir}/two-drains.log"

crash_verifier="${chaos_dir}/verify-crash-evidence.sh"
inspection_killed="${tmp_dir}/killed.json"
crash_events="${tmp_dir}/crash-events.ndjson"
jq '.[0].State.Running = false | .[0].State.ExitCode = 137' \
    "${inspection_before}" >"${inspection_killed}"
printf '%s\n' \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"kill",Actor:{ID:$id,Attributes:{signal:"9"}}}')" \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"die",Actor:{ID:$id,Attributes:{exitCode:"137"}}}')" \
    >"${crash_events}"
"${crash_verifier}" before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_before}"
"${crash_verifier}" killed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_killed}" "${crash_events}"
"${crash_verifier}" started "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_started}"
"${crash_verifier}" recovered "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_started}" "${inspection_started}"

expect_crash_failure() {
    local case_name="$1"
    shift
    local status=0
    "${crash_verifier}" "$@" >"${tmp_dir}/crash-failure.txt" 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected failure 1"
}

expect_crash_failure 'ineffective kill' killed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_before}" "${crash_events}"
expect_crash_failure 'start kept the crashed process incarnation' started \
    "${test_run_id}" "${test_project}" nervix-1 "${test_image_id}" \
    "${inspection_before}" "${inspection_before}"
expect_crash_failure 'target restarted twice' recovered \
    "${test_run_id}" "${test_project}" nervix-1 "${test_image_id}" \
    "${inspection_started}" "${inspection_before}"
expect_crash_failure 'changed target' before "${test_run_id}" "${test_project}" nervix-2 \
    "${test_image_id}" "${inspection_before}" "${inspection_before}"
printf '%s\n' "$(head -n 1 "${crash_events}")" >"${tmp_dir}/missing-die.ndjson"
expect_crash_failure 'missing die event' killed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_killed}" "${tmp_dir}/missing-die.ndjson"
sed 's/"signal":"9"/"signal":"15"/' "${crash_events}" >"${tmp_dir}/wrong-signal.ndjson"
expect_crash_failure 'wrong signal' killed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${inspection_killed}" "${tmp_dir}/wrong-signal.ndjson"
jq '.[0].State.OOMKilled = true' "${inspection_killed}" >"${tmp_dir}/oom-killed.json"
expect_crash_failure 'OOM kill' killed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${inspection_before}" "${tmp_dir}/oom-killed.json" "${crash_events}"
jq '.[0].HostConfig.RestartPolicy.Name = "always"' "${inspection_before}" >"${tmp_dir}/auto-restart.json"
expect_crash_failure 'automatic restart' before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${tmp_dir}/auto-restart.json" "${tmp_dir}/auto-restart.json"

pause_verifier="${chaos_dir}/verify-pause-evidence.sh"
pause_before="${tmp_dir}/pause-before.json"
pause_active="${tmp_dir}/pause-active.json"
pause_resumed="${tmp_dir}/pause-resumed.json"
pause_events="${tmp_dir}/pause-events.ndjson"
pause_result="${tmp_dir}/pause-duration.json"
jq '.[0].Config.Env = [
    "NERVIX_RAFT_HEARTBEAT_INTERVAL=1500ms",
    "NERVIX_NODE_ID=node-1"
] | .[0].State.Paused = false' "${inspection_before}" >"${pause_before}"
pause_parameters="${tmp_dir}/pause-parameters.json"
cluster_parameter_publication_fixture 15s node-1 >"${tmp_dir}/pause-parameters.txt"
cluster_parameter_observation "${tmp_dir}/pause-parameters.txt" node-1 >"${pause_parameters}"
jq '.[0].State.Paused = true' "${pause_before}" >"${pause_active}"
cp "${pause_before}" "${pause_resumed}"
# These fixtures run the pause deployment, so the verifier checks them against its settings.
pause_deployment=(CHAOS_RAFT_HEARTBEAT_INTERVAL CHAOS_NODE_UNAVAILABILITY_TIMEOUT)
declare -A deployed_liveness=()
for setting in "${pause_deployment[@]}"; do
    if [[ -n "${!setting+set}" ]]; then
        deployed_liveness["${setting}"]="${!setting}"
    fi
done
export CHAOS_RAFT_HEARTBEAT_INTERVAL=1500ms CHAOS_NODE_UNAVAILABILITY_TIMEOUT=15s
printf '%s\n' \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"pause",Actor:{ID:$id},timeNano:1800000000000000000}')" \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"unpause",Actor:{ID:$id},timeNano:1800000006000000000}')" \
    >"${pause_events}"
"${pause_verifier}" before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_before}" "${pause_parameters}"
"${pause_verifier}" paused "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_active}" "${pause_parameters}"
"${pause_verifier}" resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}" \
    "${pause_events}" 5000 9999 "${pause_result}"
jq -e '.pause_verified == true and .unpause_verified == true and (.actual_pause_ms - 6000 | fabs) < 1' \
    "${pause_result}" >/dev/null || fail 'verified pause duration was incorrect'
printf '%s\n' \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"pause",Actor:{ID:$id},timeNano:1800000000000000000}')" \
    "$(jq -nc --arg id "${test_container_id}" '{Type:"container",Action:"unpause",Actor:{ID:$id},timeNano:1800000001000000000}')" \
    >"${tmp_dir}/short-pause-events.ndjson"
"${pause_verifier}" resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}" \
    "${tmp_dir}/short-pause-events.ndjson" 800 2000 "${tmp_dir}/short-pause-duration.json"
jq -e '.actual_pause_ms >= 800 and .actual_pause_ms <= 2000' \
    "${tmp_dir}/short-pause-duration.json" >/dev/null \
    || fail 'short pause duration missed its intended window'

expect_pause_failure() {
    local case_name="$1"
    shift
    local status=0
    "${pause_verifier}" "$@" >"${tmp_dir}/pause-failure.txt" 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected failure 1"
}

expect_pause_failure 'no paused state' paused "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}"
expect_pause_failure 'still paused after injector' resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_active}" "${pause_parameters}" \
    "${pause_events}" 5000 9999 "${pause_result}"
expect_pause_failure 'missed long fault window' resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}" \
    "${pause_events}" 15001 60000 "${pause_result}"
expect_pause_failure 'missed short fault window' resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}" \
    "${pause_events}" 800 2000 "${pause_result}"
jq '.[0].State.StartedAt = "2026-09-27T00:01:00Z"' \
    "${pause_resumed}" >"${tmp_dir}/pause-restarted.json"
expect_pause_failure 'restarted paused process' resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${tmp_dir}/pause-restarted.json" "${pause_parameters}" \
    "${pause_events}" 5000 9999 "${pause_result}"
sed 's/"Action":"unpause"/"Action":"stop"/' "${pause_events}" \
    >"${tmp_dir}/pause-missing-unpause.ndjson"
expect_pause_failure 'missing unpause event' resumed "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_resumed}" "${pause_parameters}" \
    "${tmp_dir}/pause-missing-unpause.ndjson" 5000 9999 "${pause_result}"
jq '.committed["node-unavailability-timeout"] = "10s" | .running["node-1"].values["node-unavailability-timeout"] = "10s"' \
    "${pause_parameters}" >"${tmp_dir}/pause-different-policy.json"
expect_pause_failure 'policy differs from the pause experiment' before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_before}" "${tmp_dir}/pause-different-policy.json"
jq '.running["node-1"].revision = "16"' "${pause_parameters}" >"${tmp_dir}/pause-pending-policy.json"
expect_pause_failure 'node has not installed the committed revision' before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_before}" "${tmp_dir}/pause-pending-policy.json"
jq '.revision = "0" | .running["node-1"].revision = "0"' \
    "${pause_parameters}" >"${tmp_dir}/pause-invalid-revision.json"
expect_pause_failure 'parameter revision is not positive' before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${pause_before}" "${pause_before}" "${tmp_dir}/pause-invalid-revision.json"
# The default experiment has its own installed policy and local heartbeat.
unset "${pause_deployment[@]}"
jq '.[0].Config.Env = [
    "NERVIX_RAFT_HEARTBEAT_INTERVAL=250ms",
    "NERVIX_NODE_ID=node-1"
]' "${pause_before}" >"${tmp_dir}/pause-default-deployment.json"
cluster_parameter_publication_fixture 10s node-1 >"${tmp_dir}/pause-default-parameters.txt"
cluster_parameter_observation "${tmp_dir}/pause-default-parameters.txt" node-1 >"${tmp_dir}/pause-default-parameters.json"
"${pause_verifier}" before "${test_run_id}" "${test_project}" nervix-1 \
    "${test_image_id}" "${tmp_dir}/pause-default-deployment.json" "${tmp_dir}/pause-default-deployment.json" "${tmp_dir}/pause-default-parameters.json"
expect_pause_failure 'settings other than the deployed ones' before "${test_run_id}" "${test_project}" \
    nervix-1 "${test_image_id}" "${pause_before}" "${pause_before}" "${tmp_dir}/pause-default-parameters.json"
for setting in "${!deployed_liveness[@]}"; do
    export "${setting}=${deployed_liveness[${setting}]}"
done

expected="${tmp_dir}/expected.ndjson"
observed="${tmp_dir}/observed.ndjson"
result="${tmp_dir}/result.json"

printf '%s\n' \
    '{"event_id":"run-0","branch_name":"alpha","sequence":0,"content":"payload-0"}' \
    '{"event_id":"run-1","branch_name":"beta","sequence":1,"content":"payload-1"}' \
    >"${expected}"
cp "${expected}" "${observed}"
"${chaos_dir}/verify-ledger.sh" "${expected}" "${observed}" "${result}"
jq -e '.verdict == "pass" and .expected_records == 2 and .observed_records == 2' \
    "${result}" >/dev/null || fail "matching ledgers did not pass"

head -n 1 "${expected}" >"${observed}"
expect_verification_failure \
    "missing record" "${expected}" "${observed}" "${result}" \
    '.verdict == "fail" and (.missing_ids | length) == 1 and .missing_ids[0] == "run-1"'

{
    head -n 1 "${expected}"
    head -n 1 "${expected}"
} >"${observed}"
expect_verification_failure \
    "duplicate cannot replace missing" "${expected}" "${observed}" "${result}" \
    '.verdict == "fail" and (.duplicates | length) == 1 and .duplicates[0].event_id == "run-0" and .duplicates[0].count == 2 and (.missing_ids | index("run-1")) != null'

cp "${expected}" "${observed}"
head -n 1 "${expected}" >>"${observed}"
expect_verification_failure \
    "strict duplicate" "${expected}" "${observed}" "${result}" \
    '.verdict == "fail" and .duplicate_records == 1 and (.missing_ids | length) == 0'
"${chaos_dir}/verify-ledger.sh" "${expected}" "${observed}" "${result}" --allow-replay-duplicates
jq -e '.verdict == "pass" and .duplicate_records == 1 and .duplicates[0].event_id == "run-0"' \
    "${result}" >/dev/null || fail "an exact replay duplicate was not reported separately"

printf '%s\n' \
    '{"event_id":"run-0","branch_name":"alpha","sequence":0,"content":"corrupt"}' \
    '{"event_id":"run-1","branch_name":"beta","sequence":1,"content":"payload-1"}' \
    >"${observed}"
expect_verification_failure \
    "corrupt record" "${expected}" "${observed}" "${result}" \
    '.verdict == "fail" and (.incorrect_content | length) == 1 and .incorrect_content[0].event_id == "run-0"'

printf '%s\n' \
    '{"event_id":"run-0","branch_name":"beta","sequence":0,"content":"payload-0"}' \
    '{"event_id":"run-1","branch_name":"beta","sequence":1,"content":"payload-1"}' \
    >"${observed}"
expect_verification_failure \
    "wrong branch" "${expected}" "${observed}" "${result}" \
    '.verdict == "fail" and (.incorrect_content | length) == 1 and .incorrect_content[0].event_id == "run-0"'

printf '%s\n' '{not-json}' >"${observed}"
status=0
"${chaos_dir}/verify-ledger.sh" "${expected}" "${observed}" "${result}" || status=$?
[[ "${status}" -eq 2 ]] || fail "invalid JSON returned ${status}, expected setup error 2"
jq -e '.verdict == "error" and .category == "invalid_observed_ledger"' "${result}" >/dev/null \
    || fail "invalid JSON was not classified as an observed-ledger setup error"

list_output="$("${chaos_dir}/chaos.sh" list)"
grep -Fq 'baseline' <<<"${list_output}" || fail "scenario list omits baseline"
grep -Fq 'one-node' <<<"${list_output}" || fail "scenario list omits one-node support"
grep -Fq 'three-node' <<<"${list_output}" || fail "scenario list omits three-node support"
grep -Fq 'rolling-restart' <<<"${list_output}" || fail "scenario list omits rolling-restart"
for scenario in leader-crash follower-crash ingestor-owner-crash emitter-owner-crash; do
    grep -Fq "${scenario}" <<<"${list_output}" || fail "scenario list omits ${scenario}"
done
grep -Fq 'pause-resume' <<<"${list_output}" || fail 'scenario list omits pause-resume'

expect_setup_rejection() {
    local case_name="$1" expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option"
}

expect_setup_rejection 'follower requires three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario follower-crash --image fixture --nodes 1
expect_setup_rejection 'outage is bounded' '--outage-seconds must be an integer from 5 through 120' \
    "${chaos_dir}/run-baseline.sh" --scenario leader-crash --image fixture --outage-seconds 4
expect_setup_rejection 'outage option is parsed' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario leader-crash --image fixture --nodes 2 --outage-seconds 8
expect_setup_rejection 'unknown scenario' 'unknown scenario: unknown-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario unknown-crash --image fixture
expect_setup_rejection 'pause requires three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario pause-resume --image fixture --nodes 1
expect_setup_rejection 'pause rejects crash outage' '--outage-seconds is for crash scenarios' \
    "${chaos_dir}/run-baseline.sh" --scenario pause-resume --image fixture --outage-seconds 8
grep -Fq 'partition-recovery' <<<"${list_output}" || fail 'scenario list omits partition-recovery'
for partition_case in follower asymmetric leader quorum-loss; do
    grep -Fq "${partition_case}" <<<"${list_output}" || fail "scenario list omits partition case ${partition_case}"
done
expect_setup_rejection 'partition requires three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario partition-recovery --image fixture --nodes 1
expect_setup_rejection 'partition case is validated' '--case must be all, follower, asymmetric, leader, or quorum-loss' \
    "${chaos_dir}/run-baseline.sh" --scenario partition-recovery --image fixture --case sideways
expect_setup_rejection 'partition window is bounded' '--partition-seconds must be an integer from 20 through 600' \
    "${chaos_dir}/run-baseline.sh" --scenario partition-recovery --image fixture --partition-seconds 5
expect_setup_rejection 'partition options need the partition scenario' 'apply only to partition-recovery' \
    "${chaos_dir}/run-baseline.sh" --scenario leader-crash --image fixture --case leader
expect_setup_rejection 'partition rejects crash outage' '--outage-seconds is for crash scenarios' \
    "${chaos_dir}/run-baseline.sh" --scenario partition-recovery --image fixture --outage-seconds 8
status=0
"${chaos_dir}/chaos.sh" run partition-recovery >"${tmp_dir}/partition-missing-image.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "partition-recovery missing --image returned ${status}, expected 2"

subnet_selector="${chaos_dir}/select-subnet.sh"
selected_subnet="$("${subnet_selector}" self-test </dev/null)"
[[ "${selected_subnet}" =~ ^10\.213\.[0-9]+\.0/24$ ]] || fail "subnet selector chose ${selected_subnet}"
next_subnet="$(printf '%s\n' "${selected_subnet}" 172.17.0.0/16 fd00::/64 | "${subnet_selector}" self-test)"
[[ "${next_subnet}" != "${selected_subnet}" && "${next_subnet}" =~ ^10\.213\.[0-9]+\.0/24$ ]] \
    || fail 'subnet selector reused a network already in use'
printf '%s\n' "${selected_subnet%.0/24}.200" | "${subnet_selector}" self-test >"${tmp_dir}/subnet.txt"
[[ "$(<"${tmp_dir}/subnet.txt")" != "${selected_subnet}" ]] \
    || fail 'subnet selector chose a network containing a used address'
status=0
printf '10.213.0.0/16\n' | "${subnet_selector}" self-test >/dev/null || status=$?
[[ "${status}" -eq 1 ]] || fail "exhausted subnet space returned ${status}, expected 1"

partition_verifier="${chaos_dir}/verify-partition-evidence.sh"
partition_plan="${tmp_dir}/partition-plan.json"
jq -n '{case:"leader",placement:"peers",isolated:["nervix-1"],
    addresses:{"nervix-1":"10.213.7.11","nervix-2":"10.213.7.12","nervix-3":"10.213.7.13"},
    intended_blocked:["nervix-1>nervix-2","nervix-2>nervix-1","nervix-1>nervix-3","nervix-3>nervix-1"],
    rules:{"nervix-1":{netem_targets:[],iptables_sources:[]},
           "nervix-2":{netem_targets:["10.213.7.11"],iptables_sources:["10.213.7.11"]},
           "nervix-3":{netem_targets:["10.213.7.11"],iptables_sources:["10.213.7.11"]}}}' \
    >"${partition_plan}"
"${partition_verifier}" plan "${partition_plan}"
jq '.rules["nervix-3"].iptables_sources = []' "${partition_plan}" >"${tmp_dir}/one-way-plan.json"
expect_partition_failure() {
    local case_name="$1"
    shift
    local status=0
    "${partition_verifier}" "$@" >"${tmp_dir}/partition-failure.txt" 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected failure 1"
}
expect_partition_failure 'rules leave an intended link open' plan "${tmp_dir}/one-way-plan.json"

installed_rules="${tmp_dir}/installed-rules.txt"
cat >"${installed_rules}" <<'EOF'
# qdisc
qdisc prio 504d: root refcnt 33 bands 3 priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1
qdisc sfq 504e: parent 504d:1 limit 127p quantum 1514b depth 127 divisor 1024
qdisc netem 5050: parent 504d:3 limit 1000 loss 100% seed 16883030988861588660
qdisc sfq 504f: parent 504d:2 limit 127p quantum 1514b depth 127 divisor 1024
# filter
filter protocol ip pref 1 u32 chain 0
filter protocol ip pref 1 u32 chain 0 fh 800: ht divisor 1
filter protocol ip pref 1 u32 chain 0 fh 800::800 order 2048 key ht 800 bkt 0 flowid 504d:3 not_in_hw
  match 0ad5070b/ffffffff at 16
# iptables
-P INPUT ACCEPT
-A INPUT -s 10.213.7.11/32 -i eth0 -m statistic --mode random --probability 1.00000000000 -j DROP
EOF
default_rules="${tmp_dir}/default-rules.txt"
printf '%s\n' '# qdisc' 'qdisc noqueue 0: root refcnt 2' '# filter' '# iptables' '-P INPUT ACCEPT' \
    >"${default_rules}"
"${partition_verifier}" rules "${partition_plan}" nervix-2 "${installed_rules}"
"${partition_verifier}" rules "${partition_plan}" nervix-1 "${default_rules}"
"${partition_verifier}" rules "${partition_plan}" nervix-2 "${default_rules}" --healed
expect_partition_failure 'missing peer rules' rules "${partition_plan}" nervix-2 "${default_rules}"
expect_partition_failure 'rules on the isolated node' rules "${partition_plan}" nervix-1 "${installed_rules}"
expect_partition_failure 'rules left after healing' rules "${partition_plan}" nervix-2 "${installed_rules}" --healed
grep -v '^-A INPUT' "${installed_rules}" >"${tmp_dir}/partial-rules.txt"
expect_partition_failure 'partial installation' rules "${partition_plan}" nervix-2 "${tmp_dir}/partial-rules.txt"
sed 's/0ad5070b/0ad5070c/' "${installed_rules}" >"${tmp_dir}/wrong-target-rules.txt"
expect_partition_failure 'wrong netem target' rules "${partition_plan}" nervix-2 "${tmp_dir}/wrong-target-rules.txt"
sed 's/^qdisc noqueue 0: root refcnt 2$/qdisc netem 1: root refcnt 2 limit 1000 delay 1ms/' "${default_rules}" \
    >"${tmp_dir}/foreign-rules.txt"
expect_partition_failure 'foreign qdisc before installation' rules "${partition_plan}" nervix-2 \
    "${tmp_dir}/foreign-rules.txt" --healed

isolated_links="${tmp_dir}/isolated-links.json"
jq -n '{links: [
    {from:"nervix-1",to:"nervix-2",sent:3,received:0},{from:"nervix-1",to:"nervix-3",sent:3,received:0},
    {from:"nervix-2",to:"nervix-1",sent:3,received:0},{from:"nervix-2",to:"nervix-3",sent:3,received:3},
    {from:"nervix-3",to:"nervix-1",sent:3,received:0},{from:"nervix-3",to:"nervix-2",sent:3,received:3},
    {from:"verifier",to:"nervix-1",sent:3,received:3},{from:"verifier",to:"nervix-2",sent:3,received:3},
    {from:"verifier",to:"nervix-3",sent:3,received:3},{from:"nervix-1",to:"broker",sent:3,received:3},
    {from:"nervix-2",to:"broker",sent:3,received:3},{from:"nervix-3",to:"broker",sent:3,received:3}]}' \
    >"${isolated_links}"
"${partition_verifier}" links "${partition_plan}" "${isolated_links}" "${tmp_dir}/links-verdict.json"
jq -e '.verdict == "pass"' "${tmp_dir}/links-verdict.json" >/dev/null || fail 'isolated links did not pass'
expect_partition_failure 'links still isolated after healing' links "${partition_plan}" "${isolated_links}" \
    "${tmp_dir}/links-verdict.json" --healed
jq '.links |= map(if .from == "nervix-2" and .to == "nervix-1" then .received = 1 else . end)' \
    "${isolated_links}" >"${tmp_dir}/leaking-links.json"
expect_partition_failure 'successful Pumba exit without effective isolation' links "${partition_plan}" \
    "${tmp_dir}/leaking-links.json" "${tmp_dir}/links-verdict.json"
jq -e '.mismatches == [{link:"nervix-2>nervix-1",expected:"blocked",observed:"open",received:1}]' \
    "${tmp_dir}/links-verdict.json" >/dev/null || fail 'leaking link was not reported'
jq '.links |= map(if .from == "verifier" and .to == "nervix-1" then .received = 0 else . end)' \
    "${isolated_links}" >"${tmp_dir}/verifier-cut-links.json"
expect_partition_failure 'fault reached the verifier route' links "${partition_plan}" \
    "${tmp_dir}/verifier-cut-links.json" "${tmp_dir}/links-verdict.json"
jq '.links |= map(select(.to != "broker"))' "${isolated_links}" >"${tmp_dir}/unobserved-links.json"
expect_partition_failure 'unobserved broker links' links "${partition_plan}" \
    "${tmp_dir}/unobserved-links.json" "${tmp_dir}/links-verdict.json"

status=0
"${chaos_dir}/chaos.sh" run rolling-restart >"${tmp_dir}/rolling-missing-image.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "rolling-restart missing --image returned ${status}, expected 2"
grep -Fq -- '--image is required' "${tmp_dir}/rolling-missing-image.out" \
    || fail "rolling-restart missing --image did not report the setup error"
status=0
"${chaos_dir}/chaos.sh" run pause-resume >"${tmp_dir}/pause-missing-image.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "pause-resume missing --image returned ${status}, expected 2"

status=0
"${chaos_dir}/chaos.sh" run baseline >"${tmp_dir}/missing-image.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "missing --image returned ${status}, expected setup error 2"
grep -Fq -- '--image is required' "${tmp_dir}/missing-image.out" \
    || fail "missing --image did not produce an explicit setup error"

# The runner's preflight checks run against copies of this bundle whose Kafka and kcat pins name
# the pinned probe image, so they need neither the broker nor the producer image. Tool images
# resolve before the Nervix image, so these runs need no Nervix image either.
preflight_bundle() {
    local bundle="$1"
    local kcat_image="$2"
    cp -R "${chaos_dir}" "${bundle}"
    printf 'chaos_kafka_image=%q\nchaos_kcat_image=%q\n' "${chaos_probe_image}" "${kcat_image}" \
        >>"${bundle}/tool-images.sh"
}

preflight_bundle "${tmp_dir}/probe-tools" "${chaos_probe_image}"
status=0
invalid_image_run_id="invalid-image-$$-${RANDOM}"
chaos_verifier_register_run "${invalid_image_run_id}"
"${tmp_dir}/probe-tools/chaos.sh" run baseline \
    --image 'not a valid image reference' \
    --nodes 1 \
    --artifacts "${tmp_dir}/artifacts" \
    --run-id "${invalid_image_run_id}" \
    --timeout 120 \
    >"${tmp_dir}/invalid-image.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "invalid image returned ${status}, expected setup error 2"
grep -Fq "could not be resolved" "${tmp_dir}/invalid-image.out" \
    || fail "invalid image did not produce an explicit setup error"
probe_image_id="$(docker image inspect --format '{{.Id}}' "${chaos_probe_image}")"
jq -e --arg probe "${chaos_probe_image}" --arg probe_id "${probe_image_id}" '
    .status == "failed" and .exit_code == 2 and .final_phase == "preflight"
    and (.setup_error | test("could not be resolved"))
    and .tool_images == {kafka: {reference: $probe, image_id: $probe_id},
                         kcat: {reference: $probe, image_id: $probe_id},
                         probe: {reference: $probe, image_id: $probe_id}}
' "${tmp_dir}/artifacts/${invalid_image_run_id}/manifest.json" >/dev/null \
    || fail "invalid image did not preserve a failed preflight manifest recording its tool images"

# A pinned tool image that cannot be pulled fails the run in preflight as a setup error naming it.
unpullable_image="localhost:1/nervix-chaos/unpullable@sha256:$(printf '0%.0s' {1..64})"
preflight_bundle "${tmp_dir}/unpullable-kcat" "${unpullable_image}"
status=0
unpullable_run_id="unpullable-tool-$$-${RANDOM}"
chaos_verifier_register_run "${unpullable_run_id}"
"${tmp_dir}/unpullable-kcat/chaos.sh" run baseline \
    --image 'not a valid image reference' \
    --nodes 1 \
    --artifacts "${tmp_dir}/artifacts" \
    --run-id "${unpullable_run_id}" \
    --timeout 120 \
    >"${tmp_dir}/unpullable-tool.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "an unpullable tool image returned ${status}, expected setup error 2"
grep -Fq "chaos setup error: pinned kcat image '${unpullable_image}' could not be pulled" \
    "${tmp_dir}/unpullable-tool.out" \
    || fail "an unpullable tool image did not produce a setup error naming it"
jq -e --arg image "${unpullable_image}" --arg probe "${chaos_probe_image}" '
    .status == "failed" and .exit_code == 2 and .final_phase == "preflight"
    and (.setup_error | contains($image))
    and (.tool_images | keys) == ["kafka"] and .tool_images.kafka.reference == $probe
' "${tmp_dir}/artifacts/${unpullable_run_id}/manifest.json" >/dev/null \
    || fail "an unpullable tool image did not preserve a failed preflight manifest naming it"
[[ -s "${tmp_dir}/artifacts/${unpullable_run_id}/diagnostics/tool-image-pull-kcat.txt" ]] \
    || fail "an unpullable tool image did not keep its pull output"

# A fault scenario also resolves and records its Pumba image, and its finding carries every tool. A
# three-node leader crash also records the Python image of its TLS probe.
status=0
crash_setup_run_id="crash-setup-$$-${RANDOM}"
chaos_verifier_register_run "${crash_setup_run_id}"
"${tmp_dir}/probe-tools/chaos.sh" run leader-crash \
    --image 'not a valid image reference' \
    --artifacts "${tmp_dir}/artifacts" \
    --run-id "${crash_setup_run_id}" \
    --timeout 120 \
    >"${tmp_dir}/crash-setup.out" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "a fault scenario with an invalid image returned ${status}, expected setup error 2"
crash_setup_dir="${tmp_dir}/artifacts/${crash_setup_run_id}"
pinned_pumba_image_id="$(docker image inspect --format '{{.Id}}' "${chaos_pumba_image}")"
pinned_python_image_id="$(docker image inspect --format '{{.Id}}' "${chaos_python_image}")"
jq -e --arg pumba "${chaos_pumba_image}" --arg pumba_id "${pinned_pumba_image_id}" \
    --arg python "${chaos_python_image}" --arg python_id "${pinned_python_image_id}" '
    (.tool_images | keys) == ["kafka", "kcat", "probe", "pumba", "python"]
    and .tool_images.pumba == {reference: $pumba, image_id: $pumba_id}
    and .tool_images.python == {reference: $python, image_id: $python_id}
' "${crash_setup_dir}/manifest.json" >/dev/null \
    || fail "a fault scenario did not record its Pumba image and its TLS probe's Python image with the other tool images"
jq -e --slurpfile manifest "${crash_setup_dir}/manifest.json" '
    .category == "setup" and .phase == "preflight" and .tool_images == $manifest[0].tool_images
' "${crash_setup_dir}/results/finding.json" >/dev/null \
    || fail "a fault scenario's setup finding did not carry the recorded tool images"

for script in "${chaos_dir}"/*.sh "${chaos_dir}"/tests/*.sh; do
    bash -n "${script}"
done
for script in continuous-load.sh follow-relay.sh mqtt-load.sh observe-nodes.sh observe-clock.sh node-launch.sh; do
    sh -n "${chaos_dir}/${script}"
done

# Every tool image a run starts is pinned in tool-images.sh by a registry-qualified digest.
qualified_digest_reference='^[a-z0-9-]+(\.[a-z0-9-]+)+(:[0-9]+)?(/[a-z0-9._-]+)+@sha256:[a-f0-9]{64}$'
mapfile -t pinned_image_variables < <(compgen -v chaos_ | grep -E '^chaos_[a-z_]+_image$' | LC_ALL=C sort)
[[ "${pinned_image_variables[*]}" == 'chaos_aws_cli_image chaos_grpc_client_image chaos_iceberg_catalog_image chaos_kafka_image chaos_kcat_image chaos_mosquitto_image chaos_name_server_image chaos_nettools_image chaos_object_store_image chaos_postgres_image chaos_probe_image chaos_pumba_image chaos_python_image chaos_snowflake_image chaos_storage_image' ]] \
    || fail "tool-images.sh does not pin exactly the AWS CLI, gRPC client, Iceberg catalog, Kafka, kcat, Mosquitto, name server, nettools, object store, PostgreSQL, probe, Pumba, Python, Snowflake and storage images: ${pinned_image_variables[*]}"
for pinned_image_variable in "${pinned_image_variables[@]}"; do
    [[ "${!pinned_image_variable}" =~ ${qualified_digest_reference} ]] \
        || fail "${pinned_image_variable} is not a registry-qualified digest reference: ${!pinned_image_variable}"
done

placeholder_image="sha256:0000000000000000000000000000000000000000000000000000000000000000"
compose_json="${tmp_dir}/compose.json"
NERVIX_IMAGE="${placeholder_image}" \
CHAOS_RUN_ID="self-test" \
CHAOS_CLUSTER_ID="chaos-self-test" \
CHAOS_TLS_DIR="${tmp_dir}" \
CHAOS_PASSWORD="self-test-password" \
CHAOS_KAFKA_IMAGE="${chaos_kafka_image}" \
CHAOS_KCAT_IMAGE="${chaos_kcat_image}" \
CHAOS_PROBE_IMAGE="${chaos_probe_image}" \
CHAOS_SCRIPT_DIR="${chaos_dir}" \
CHAOS_LOAD_FILE="${expected}" \
CHAOS_LOAD_INTERVAL_MS="750" \
CHAOS_STATE_LOAD_FILE="${expected}" \
CHAOS_STATE_LOAD_INTERVAL_MS="1000" \
CHAOS_PACED_LOAD_FILE="${expected}" \
CHAOS_PACED_LOAD_INTERVAL_MS="250" \
CHAOS_PYTHON_IMAGE="${chaos_python_image}" \
CHAOS_BINDING_IMAGE="${test_image_id}" \
CHAOS_POSTGRES_IMAGE="${chaos_postgres_image}" \
CHAOS_ENDPOINT_DIR="${tmp_dir}" \
CHAOS_ANSWERS_DIR="${tmp_dir}" \
CHAOS_RETRY_DIR="${tmp_dir}" \
CHAOS_LIFE_LOAD_FILE="${expected}" \
CHAOS_LIFE_LOAD_INTERVAL_MS="500" \
CHAOS_SUBSCRIBED_LOAD_FILE="${expected}" \
CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS="200" \
CHAOS_ENDPOINT_INTERVAL_MS="250" \
CHAOS_TRAFFIC_DIR="${tmp_dir}" \
CHAOS_NODE_COUNT="3" \
CHAOS_SUBNET="10.213.7.0/24" \
CHAOS_DYNAMIC_RANGE="10.213.7.128/25" \
CHAOS_NODE_1_ADDRESS="10.213.7.11" \
CHAOS_NODE_2_ADDRESS="10.213.7.12" \
CHAOS_NODE_3_ADDRESS="10.213.7.13" \
    docker compose -f "${chaos_dir}/compose.yaml" --profile tools --profile three-node --profile rolling \
    --profile stateful --profile paced --profile endpoints --profile paused-endpoint --profile late-switch \
    --profile stopped-requests --profile kept-connections --profile hostname-handover \
    --profile lifetimes --profile paused-subscriber --profile events --profile stopped-poll --profile stopped-retry \
    --profile credential-renewal config --format json \
    >"${compose_json}"

jq -e --arg image "${placeholder_image}" \
    --arg heartbeat "${CHAOS_RAFT_HEARTBEAT_INTERVAL:-250ms}" \
    --arg snapshot_entries "${CHAOS_RAFT_SNAPSHOT_ENTRY_THRESHOLD:-10000}" \
    --arg covered_entries "${CHAOS_RAFT_COVERED_LOG_ENTRIES_RETAINED:-1000}" '
    ([.services.admin, .services["nervix-1"], .services["nervix-2"], .services["nervix-3"]]
      | all(.image == $image))
    and ([.services[]] | all(has("build") | not))
    and ([.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value]
         | length == 3)
    and ([.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value]
         | all(.labels["io.nervix.chaos.run"] == "self-test"))
    and .services.load.labels["io.nervix.chaos.role"] == "load"
    and .services.load.environment.CHAOS_LOAD_INTERVAL_MS == "750"
    and .services["state-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["state-load"].environment.CHAOS_LOAD_INTERVAL_MS == "1000"
    and .services["paced-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["paced-load"].environment.CHAOS_LOAD_INTERVAL_MS == "250"
    and .services["life-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["life-load"].environment.CHAOS_LOAD_INTERVAL_MS == "500"
    and .services["life-load"].environment.CHAOS_LOAD_TOPIC == "chaos_life_input"
    and .services["subscribed-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["subscribed-load"].environment.CHAOS_LOAD_INTERVAL_MS == "200"
    and .services["subscribed-load"].environment.CHAOS_LOAD_TOPIC == "chaos_subscribed_input"
    and .services["endpoint-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["endpoint-websocket"].labels["io.nervix.chaos.role"] == "load"
    and .services["paused-endpoint-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["late-switch-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["late-switch-repeat"].labels["io.nervix.chaos.role"] == "load"
    and .services["stopped-requests-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["kept-connections-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["hostname-handover-held-load"].labels["io.nervix.chaos.role"] == "load"
    and .services["hostname-handover-connected-load"].labels["io.nervix.chaos.role"] == "load"
    and .services.prometheus.labels["io.nervix.chaos.role"] == "load"
    and ([.services["endpoint-load"], .services["endpoint-websocket"], .services["paused-endpoint-load"],
          .services["late-switch-load"], .services["late-switch-repeat"],
          .services["stopped-requests-load"], .services["kept-connections-load"],
          .services["hostname-handover-held-load"], .services["hostname-handover-connected-load"],
          .services.prometheus]
         | all(.volumes | all(.read_only == true)))
    and .services.observer.labels["io.nervix.chaos.role"] == "observer"
    and ([.services.admin, .services.probe, .services["certificate-probe"]]
         | all(.init == true and .command == ["sleep", "infinity"]))
    and .services["certificate-probe"].labels["io.nervix.chaos.role"] == "observer"
    and ([.services["certificate-probe"].volumes[] | .read_only] | all(. == true))
    and .services["clock-observer"].labels["io.nervix.chaos.role"] == "observer"
    and .services["clock-observer"].image == $image
    and .services["events-observer"].labels["io.nervix.chaos.role"] == "observer"
    and .services["events-observer"].image == $image
    and ([.services["events-observer"].volumes[] | .read_only] | all(. == true))
    and .services["relay-subscriber"].labels["io.nervix.chaos.role"] == "observer"
    and .services["relay-subscriber"].image == $image
    and ([.services["relay-subscriber"].volumes[] | .read_only] | all(. == true))
    and .services["nervix-1"].environment.NERVIX_RAFT_HEARTBEAT_INTERVAL == $heartbeat
    and .services["nervix-1"].environment.NERVIX_RAFT_SNAPSHOT_ENTRY_THRESHOLD == $snapshot_entries
    and .services["nervix-1"].environment.NERVIX_RAFT_COVERED_LOG_ENTRIES_RETAINED == $covered_entries
' "${compose_json}" >/dev/null || fail "Compose services differ in pinned images, run identity, pacing or node prerequisites"

jq -e --arg nervix "${placeholder_image}" \
    --arg kafka "${chaos_kafka_image}" \
    --arg kcat "${chaos_kcat_image}" \
    --arg probe "${chaos_probe_image}" \
    --arg python "${chaos_python_image}" \
    --arg postgres "${chaos_postgres_image}" '
    [.services.broker.image, .services["broker-admin"].image] == [$kafka, $kafka]
    and [.services.kcat.image, .services.load.image, .services["state-load"].image,
         .services["paced-load"].image, .services["life-load"].image, .services["subscribed-load"].image]
        == [$kcat, $kcat, $kcat, $kcat, $kcat, $kcat]
    and [.services.probe.image, .services.observer.image] == [$probe, $probe]
    and [.services["endpoint-load"].image, .services["endpoint-websocket"].image,
         .services["paused-endpoint-load"].image, .services["late-switch-load"].image,
         .services["late-switch-repeat"].image, .services["stopped-requests-load"].image,
         .services["kept-connections-load"].image, .services["hostname-handover-held-load"].image,
         .services["hostname-handover-connected-load"].image, .services.prometheus.image,
         .services["certificate-probe"].image]
        == [$python, $python, $python, $python, $python, $python, $python, $python, $python, $python, $python]
    and .services.postgres.image == $postgres
    and ([.services[].image] | all(. == $nervix or . == $kafka or . == $kcat or . == $probe or . == $python or . == $postgres))
' "${compose_json}" >/dev/null || fail "Compose does not start every tool service from its pinned image"

# Peer-side partition rules follow a node across its restart only if its address stays fixed, and
# no other container may be handed a node address while that node is stopped.
jq -e '
    .networks.chaos.ipam.config == [{subnet: "10.213.7.0/24", ip_range: "10.213.7.128/25"}]
    and .services["nervix-1"].networks.chaos.ipv4_address == "10.213.7.11"
    and .services["nervix-2"].networks.chaos.ipv4_address == "10.213.7.12"
    and .services["nervix-3"].networks.chaos.ipv4_address == "10.213.7.13"
    and ([.services | to_entries[] | select(.key | test("^nervix-[123]$") | not)
          | .value.networks // {} | to_entries[] | .value.ipv4_address // empty] | length == 0)
' "${compose_json}" >/dev/null || fail "Compose does not fix node addresses outside the dynamic range"

# An iceberg-commit-drop run binds each node's own staging filesystem as its temporary directory,
# and starts its Iceberg destination, catalog client and posts client from their pinned images.
iceberg_compose_json="${tmp_dir}/compose-iceberg.json"
NERVIX_IMAGE="${placeholder_image}" \
CHAOS_RUN_ID="self-test" \
CHAOS_CLUSTER_ID="chaos-self-test" \
CHAOS_TLS_DIR="${tmp_dir}" \
CHAOS_PASSWORD="self-test-password" \
CHAOS_KAFKA_IMAGE="${chaos_kafka_image}" \
CHAOS_KCAT_IMAGE="${chaos_kcat_image}" \
CHAOS_PROBE_IMAGE="${chaos_probe_image}" \
CHAOS_SCRIPT_DIR="${chaos_dir}" \
CHAOS_LOAD_FILE="${expected}" \
CHAOS_LOAD_INTERVAL_MS="1000" \
CHAOS_TRAFFIC_DIR="${tmp_dir}" \
CHAOS_NODE_COUNT="3" \
CHAOS_SUBNET="10.213.7.0/24" \
CHAOS_DYNAMIC_RANGE="10.213.7.128/25" \
CHAOS_NODE_1_ADDRESS="10.213.7.11" \
CHAOS_NODE_2_ADDRESS="10.213.7.12" \
CHAOS_NODE_3_ADDRESS="10.213.7.13" \
CHAOS_PYTHON_IMAGE="${chaos_python_image}" \
CHAOS_BINDING_IMAGE="${test_image_id}" \
CHAOS_POSTGRES_IMAGE="${chaos_postgres_image}" \
CHAOS_OBJECT_STORE_IMAGE="${chaos_object_store_image}" \
CHAOS_AWS_CLI_IMAGE="${chaos_aws_cli_image}" \
CHAOS_ICEBERG_CATALOG_IMAGE="${chaos_iceberg_catalog_image}" \
CHAOS_STORAGE_DIR="${tmp_dir}/storage" \
CHAOS_ENDPOINT_DIR="${tmp_dir}" \
CHAOS_ANSWERS_DIR="${tmp_dir}" \
CHAOS_RETRY_DIR="${tmp_dir}" \
CHAOS_ENDPOINT_INTERVAL_MS="250" \
CHAOS_STATE_LOAD_FILE="${expected}" \
CHAOS_STATE_LOAD_INTERVAL_MS="1000" \
CHAOS_PACED_LOAD_FILE="${expected}" \
CHAOS_PACED_LOAD_INTERVAL_MS="250" \
CHAOS_LIFE_LOAD_FILE="${expected}" \
CHAOS_LIFE_LOAD_INTERVAL_MS="500" \
CHAOS_SUBSCRIBED_LOAD_FILE="${expected}" \
CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS="200" \
    docker compose -f "${chaos_dir}/compose.yaml" --profile tools --profile three-node --profile rolling \
    -f "${chaos_dir}/compose.iceberg-commit-drop.yaml" --profile iceberg-commit-drop config --format json \
    >"${iceberg_compose_json}"
jq -e --arg image "${placeholder_image}" --arg staging "${tmp_dir}/storage" \
    --arg object_store "${chaos_object_store_image}" --arg aws_cli "${chaos_aws_cli_image}" \
    --arg catalog "${chaos_iceberg_catalog_image}" --arg python "${chaos_python_image}" '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$"))] as $nodes
    | ($nodes | length) == 3
    and all($nodes[];
        .value.image == $image
        and .value.environment.NERVIX_NODE_TEMP_DIRECTORY == "/var/lib/nervix-staging"
        and [.value.volumes[] | select(.target == "/var/lib/nervix-staging") | {type, source}]
            == [{type: "bind", source: ($staging + "/" + .key + "/node")}])
    and .services["object-store"].image == $object_store
    and .services["object-store-init"].image == $aws_cli
    and .services.catalog.image == $catalog
    and .services["iceberg-catalog-client"].image == $python
    and .services["iceberg-commit-drop-load"].image == $python
    and ([.services["object-store"], .services["object-store-init"], .services.catalog,
          .services["iceberg-catalog-client"], .services["iceberg-commit-drop-load"]]
         | all(.labels["io.nervix.chaos.run"] == "self-test"))
    and ([.services["object-store"], .services["object-store-init"], .services.catalog]
         | all(.labels["io.nervix.chaos.role"] == "destination"))
    and .services["iceberg-catalog-client"].labels["io.nervix.chaos.role"] == "observer"
    and .services["iceberg-commit-drop-load"].labels["io.nervix.chaos.role"] == "load"
    and ([.services["iceberg-catalog-client"], .services["iceberg-commit-drop-load"]]
         | all(.volumes | all(.read_only == true)))
' "${iceberg_compose_json}" >/dev/null \
    || fail "the iceberg-commit-drop overlay does not bind each node's staging or start its destination from pinned images"

# A snowflake-appends run starts its service, the front before it, the client of the tables and the
# posts client from their pinned images, on the run's network alone. The run's certificates and
# access tokens reach only the front and the client of the tables, which cannot change them.
snowflake_compose_json="${tmp_dir}/compose-snowflake.json"
NERVIX_IMAGE="${placeholder_image}" \
CHAOS_RUN_ID="self-test" \
CHAOS_CLUSTER_ID="chaos-self-test" \
CHAOS_TLS_DIR="${tmp_dir}" \
CHAOS_PASSWORD="self-test-password" \
CHAOS_KAFKA_IMAGE="${chaos_kafka_image}" \
CHAOS_KCAT_IMAGE="${chaos_kcat_image}" \
CHAOS_PROBE_IMAGE="${chaos_probe_image}" \
CHAOS_SCRIPT_DIR="${chaos_dir}" \
CHAOS_LOAD_FILE="${expected}" \
CHAOS_LOAD_INTERVAL_MS="1000" \
CHAOS_TRAFFIC_DIR="${tmp_dir}" \
CHAOS_NODE_COUNT="3" \
CHAOS_SUBNET="10.213.7.0/24" \
CHAOS_DYNAMIC_RANGE="10.213.7.128/25" \
CHAOS_NODE_1_ADDRESS="10.213.7.11" \
CHAOS_NODE_2_ADDRESS="10.213.7.12" \
CHAOS_NODE_3_ADDRESS="10.213.7.13" \
CHAOS_PYTHON_IMAGE="${chaos_python_image}" \
CHAOS_BINDING_IMAGE="${test_image_id}" \
CHAOS_POSTGRES_IMAGE="${chaos_postgres_image}" \
CHAOS_SNOWFLAKE_IMAGE="${chaos_snowflake_image}" \
CHAOS_SNOWFLAKE_DIR="${tmp_dir}/snowflake" \
CHAOS_ENDPOINT_DIR="${tmp_dir}" \
CHAOS_ENDPOINT_TARGETS="nervix-1:8080,nervix-2:8080" \
CHAOS_ANSWERS_DIR="${tmp_dir}" \
CHAOS_RETRY_DIR="${tmp_dir}" \
CHAOS_ENDPOINT_INTERVAL_MS="250" \
CHAOS_STATE_LOAD_FILE="${expected}" \
CHAOS_STATE_LOAD_INTERVAL_MS="1000" \
CHAOS_PACED_LOAD_FILE="${expected}" \
CHAOS_PACED_LOAD_INTERVAL_MS="250" \
CHAOS_LIFE_LOAD_FILE="${expected}" \
CHAOS_LIFE_LOAD_INTERVAL_MS="500" \
CHAOS_SUBSCRIBED_LOAD_FILE="${expected}" \
CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS="200" \
    docker compose -f "${chaos_dir}/compose.yaml" --profile tools --profile three-node --profile rolling \
    -f "${chaos_dir}/compose.snowflake-appends.yaml" --profile snowflake-appends config --format json \
    >"${snowflake_compose_json}"
jq -e --arg snowflake "${chaos_snowflake_image}" --arg python "${chaos_python_image}" \
    --arg secrets "${tmp_dir}/snowflake" '
    def option(name): .entrypoint | .[index(name) + 1];
    (.services | {"snowflake-engine", snowflake, "snowflake-tables", "snowflake-appends-load"}) as $added
    | $added["snowflake-engine"].image == $snowflake
    and ([$added.snowflake, $added["snowflake-tables"], $added["snowflake-appends-load"]]
         | all(.image == $python))
    and ($added | map_values(.labels["io.nervix.chaos.role"]))
        == {"snowflake-engine": "destination", snowflake: "destination", "snowflake-tables": "observer",
            "snowflake-appends-load": "load"}
    and all($added[]; .labels["io.nervix.chaos.run"] == "self-test"
                      and (.networks | keys) == ["chaos"] and (.ports // []) == []
                      and all((.volumes // [])[]; .read_only == true))
    and ([.services | to_entries[] | select(any((.value.volumes // [])[]; .source == $secrets)) | .key]
         | sort) == ["snowflake", "snowflake-tables"]
    and ($added["snowflake-appends-load"] | option("--targets")) == "nervix-1:8080,nervix-2:8080"
' "${snowflake_compose_json}" >/dev/null \
    || fail "the snowflake-appends overlay does not start its services from pinned images, or shows another one the run's secrets"

# A node-settings run starts every node through the launcher, which reads only its own node's
# directory, and changes nothing else of the deployment.
mkdir -p "${tmp_dir}/node-launch/nervix-1" "${tmp_dir}/node-launch/nervix-2" "${tmp_dir}/node-launch/nervix-3"
node_settings_compose_json="${tmp_dir}/compose-node-settings.json"
NERVIX_IMAGE="${placeholder_image}" \
CHAOS_RUN_ID="self-test" \
CHAOS_CLUSTER_ID="chaos-self-test" \
CHAOS_TLS_DIR="${tmp_dir}" \
CHAOS_PASSWORD="self-test-password" \
CHAOS_KAFKA_IMAGE="${chaos_kafka_image}" \
CHAOS_KCAT_IMAGE="${chaos_kcat_image}" \
CHAOS_PROBE_IMAGE="${chaos_probe_image}" \
CHAOS_SCRIPT_DIR="${chaos_dir}" \
CHAOS_LOAD_FILE="${expected}" \
CHAOS_LOAD_INTERVAL_MS="1000" \
CHAOS_TRAFFIC_DIR="${tmp_dir}" \
CHAOS_NODE_COUNT="3" \
CHAOS_NODE_LAUNCH_DIR="${tmp_dir}/node-launch" \
CHAOS_SUBNET="10.213.7.0/24" \
CHAOS_DYNAMIC_RANGE="10.213.7.128/25" \
CHAOS_NODE_1_ADDRESS="10.213.7.11" \
CHAOS_NODE_2_ADDRESS="10.213.7.12" \
CHAOS_NODE_3_ADDRESS="10.213.7.13" \
CHAOS_PYTHON_IMAGE="${chaos_python_image}" \
CHAOS_BINDING_IMAGE="${test_image_id}" \
CHAOS_POSTGRES_IMAGE="${chaos_postgres_image}" \
CHAOS_ENDPOINT_DIR="${tmp_dir}" \
CHAOS_ANSWERS_DIR="${tmp_dir}" \
CHAOS_RETRY_DIR="${tmp_dir}" \
CHAOS_ENDPOINT_INTERVAL_MS="250" \
CHAOS_STATE_LOAD_FILE="${expected}" \
CHAOS_STATE_LOAD_INTERVAL_MS="1000" \
CHAOS_PACED_LOAD_FILE="${expected}" \
CHAOS_PACED_LOAD_INTERVAL_MS="250" \
CHAOS_LIFE_LOAD_FILE="${expected}" \
CHAOS_LIFE_LOAD_INTERVAL_MS="500" \
CHAOS_SUBSCRIBED_LOAD_FILE="${expected}" \
CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS="200" \
    docker compose -f "${chaos_dir}/compose.yaml" --profile tools --profile three-node --profile rolling \
    --profile events -f "${chaos_dir}/compose.node-settings.yaml" \
    -f "${chaos_dir}/compose.capability-roll.yaml" config --format json \
    >"${node_settings_compose_json}"
jq -e --arg image "${placeholder_image}" --arg scripts "${chaos_dir}" --arg launch "${tmp_dir}/node-launch" '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$"))] as $nodes
    | ($nodes | length) == 3
    and all($nodes[];
        .key as $service
        | .value.image == $image
        and .value.init == true
        and .value.command == ["/bin/sh", "/opt/chaos/node-launch.sh", "/opt/chaos/node-launch/settings.env",
                               "/usr/local/bin/nervix-server"]
        and ([.value.volumes[] | select(.target == "/opt/chaos/node-launch.sh" or .target == "/opt/chaos/node-launch")
              | {source, target, read_only}]
             == [{source: ($scripts + "/node-launch.sh"), target: "/opt/chaos/node-launch.sh", read_only: true},
                 {source: ($launch + "/" + $service), target: "/opt/chaos/node-launch", read_only: true}])
        and ([.value.volumes[] | select(.target == "/var/lib/nervix")] | length) == 1
        and (.value.mem_limit | tonumber) == 4 * 1024 * 1024 * 1024)
' "${node_settings_compose_json}" >/dev/null \
    || fail "the overlays of the capability roll do not start each node through the launcher with its own read-only directory and a container memory limit"

# A controller killed while Pumba owns the pause cannot run its EXIT trap.
# The external cleanup path must unpause that exact labeled node before removal.
cleanup_run_id="pause-cleanup-$$-${RANDOM}"
chaos_verifier_register_run "${cleanup_run_id}"
cleanup_container="$(docker run --detach --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=node "${chaos_probe_image}" sleep 60)"
docker pause "${cleanup_container}" >/dev/null
[[ "$(docker inspect --format '{{.State.Paused}}' "${cleanup_container}")" == true ]] \
    || fail 'cleanup exercise did not pause its run-owned target'
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --quiet
if docker inspect "${cleanup_container}" >/dev/null 2>&1; then
    fail 'external cleanup left the paused target behind'
fi

# Cleanup after a controller that never ran its exit trap captures what the run left behind before
# it removes anything, then confirms that nothing carries the run's label.
cleanup_run_id="evidence-cleanup-$$-${RANDOM}"
chaos_verifier_register_run "${cleanup_run_id}"
evidence_container="$(docker run --detach --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=node "${chaos_probe_image}" sh -c 'echo left-behind-marker; sleep 60')"
docker network create --label "io.nervix.chaos.run=${cleanup_run_id}" "${cleanup_run_id}" >/dev/null
marker_logged=false
for _ in $(seq 1 50); do
    if docker logs "${evidence_container}" 2>&1 | grep -q left-behind-marker; then
        marker_logged=true
        break
    fi
    sleep 0.2
done
[[ "${marker_logged}" == true ]] || fail 'the evidence exercise container logged nothing'
docker pause "${evidence_container}" >/dev/null
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --evidence "${tmp_dir}/evidence" --quiet \
    || fail 'cleanup with evidence did not remove what the run left behind'
jq -e --arg run_id "${cleanup_run_id}" '. == {run_id: $run_id, containers: 1, pumba_sidecars: 0, networks: 1,
    volumes: 0, removal_rounds: 1, remaining: {containers: 0, networks: 0, volumes: 0}, exit_code: 0}' \
    "${tmp_dir}/evidence/cleanup.json" >/dev/null || fail 'cleanup did not record what it found and removed'
jq -e 'length == 1 and .[0].State.Paused == true' "${tmp_dir}/evidence/containers.json" >/dev/null \
    || fail 'cleanup did not inspect the container before removing it'
grep -q left-behind-marker "${tmp_dir}/evidence/logs/"*.log \
    || fail 'cleanup did not capture the log of the container it removed'
[[ -s "${tmp_dir}/evidence/networks.json" ]] || fail 'cleanup did not inspect the network before removing it'
if docker inspect "${evidence_container}" >/dev/null 2>&1 || docker network inspect "${cleanup_run_id}" >/dev/null 2>&1; then
    fail 'cleanup with evidence left a run-owned resource behind'
fi
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --evidence "${tmp_dir}/evidence-none" --quiet
[[ ! -e "${tmp_dir}/evidence-none" ]] || fail 'cleanup recorded evidence for a run that left nothing'

# A resource that removal cannot take is removed again in later rounds and, still there after the
# last one, fails the cleanup: a container the run does not own keeps the run's network in use.
cleanup_run_id="stuck-cleanup-$$-${RANDOM}"
chaos_verifier_register_run "${cleanup_run_id}"
docker network create --label "io.nervix.chaos.run=${cleanup_run_id}" "${cleanup_run_id}" >/dev/null
foreign_holder="$(docker run --detach --rm --network "${cleanup_run_id}" "${chaos_probe_image}" sleep 60)"
status=0
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --evidence "${tmp_dir}/evidence-stuck" --quiet \
    2>"${tmp_dir}/cleanup-stuck.txt" || status=$?
docker rm --force "${foreign_holder}" >/dev/null 2>&1 || true
docker network rm "${cleanup_run_id}" >/dev/null 2>&1 || true
[[ "${status}" -eq 1 ]] || fail "cleanup of a network another container holds returned ${status}, expected 1"
jq -e '.removal_rounds == 3 and .remaining == {containers: 0, networks: 1, volumes: 0} and .exit_code == 1' \
    "${tmp_dir}/evidence-stuck/cleanup.json" >/dev/null \
    || fail 'cleanup did not retry and report the network it could not remove'
grep -Fq "chaos cleanup left run=${cleanup_run_id} containers=0 networks=1 volumes=0" \
    "${tmp_dir}/cleanup-stuck.txt" || fail 'cleanup did not name what it left behind'

# A replay recognizes a recorded image through the repository digest its reference pins, which names
# the same content in an image store of either kind, and never through a tag or another digest.
# shellcheck source=../image-identity.sh
source "${chaos_dir}/image-identity.sh"
chaos_image_carries_digest "${chaos_probe_image}" "${chaos_probe_image}" \
    || fail 'the probe image does not carry the repository digest its pinned reference names'
if chaos_image_carries_digest "${chaos_probe_image}" "${chaos_probe_image%@*}@sha256:$(printf '0%.0s' {1..64})"; then
    fail 'an image was taken to carry a digest it was never pulled by'
fi
if chaos_image_carries_digest "${chaos_probe_image}" docker.io/library/alpine:3.22.6; then
    fail 'a tag was taken for a repository digest'
fi

cleanup_run_id="pause-injector-failure-$$-${RANDOM}"

chaos_verifier_register_run "${cleanup_run_id}"
cleanup_container="$(docker run --detach --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=node "${chaos_probe_image}" sleep 60)"
docker pause "${cleanup_container}" >/dev/null
injector_status=0
docker run --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=fault "${chaos_probe_image}" false \
    >"${tmp_dir}/injector-failure.txt" 2>&1 || injector_status=$?
[[ "${injector_status}" -ne 0 ]] || fail 'injector-failure exercise did not fail'
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --quiet
if docker inspect "${cleanup_container}" >/dev/null 2>&1; then
    fail 'injector-failure cleanup left the paused target behind'
fi

# An injector killed with SIGKILL cannot remove its own rules. Healing must remove exactly the
# rules Pumba owns, together with any sidecar left joined to a run-owned namespace.
network_faults="${chaos_dir}/network-faults.sh"
# The network preflight canary is created from the pinned probe image the runner passes in.
status=0
"${network_faults}" preflight --run-id "network-usage-$$" --pumba "${chaos_pumba_image}" \
    --nettools "${chaos_nettools_image}" --output "${tmp_dir}/network-usage" \
    >"${tmp_dir}/network-usage.txt" 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "network preflight without a probe image returned ${status}, expected usage error 2"
cleanup_run_id="network-heal-$$-${RANDOM}"
chaos_verifier_register_run "${cleanup_run_id}"
heal_target="$(docker run --detach --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=node "${chaos_probe_image}" sleep 120)"
heal_target_name="$(docker inspect --format '{{.Name}}' "${heal_target}")"
heal_injectors=()
for fault in "netem --duration 120s --tc-image ${chaos_nettools_image} --target 192.0.2.1 loss --percent 100" \
    "iptables --duration 120s --iptables-image ${chaos_nettools_image} --source 192.0.2.1 loss --probability 1.0"; do
    # shellcheck disable=SC2086
    heal_injectors+=("$(docker run --detach \
        --label "io.nervix.chaos.run=${cleanup_run_id}" \
        --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${chaos_pumba_image}" --label "io.nervix.chaos.run=${cleanup_run_id}" \
        ${fault} "${heal_target_name#/}")")
done
installed=false
for _ in $(seq 1 30); do
    "${network_faults}" inspect --run-id "${cleanup_run_id}" --container "${heal_target}" \
        --nettools "${chaos_nettools_image}" --output "${tmp_dir}/heal-installed.txt"
    if grep -q '^qdisc prio 504d: root' "${tmp_dir}/heal-installed.txt" \
        && grep -q '^-A INPUT -s 192.0.2.1/32' "${tmp_dir}/heal-installed.txt"; then
        installed=true
        break
    fi
    sleep 1
done
[[ "${installed}" == true ]] || fail 'the healing exercise could not install Pumba faults'
docker kill "${heal_injectors[@]}" >/dev/null
heal_sidecar="$(docker run --detach --label com.gaiaadm.pumba.skip=true \
    --network "container:${heal_target}" "${chaos_probe_image}" sleep 120)"
"${network_faults}" heal --run-id "${cleanup_run_id}" --nettools "${chaos_nettools_image}" \
    --output "${tmp_dir}/heal-report.txt" || fail 'healing did not clear faults left by a killed injector'
if ! grep -Fq 'removed Pumba root qdisc 504d:' "${tmp_dir}/heal-report.txt" \
    || ! grep -Fq 'removed Pumba INPUT rule' "${tmp_dir}/heal-report.txt"; then
    fail 'healing did not report the owned rules it removed'
fi
if docker inspect "${heal_sidecar}" >/dev/null 2>&1; then
    fail 'healing left a Pumba sidecar joined to a run-owned namespace'
fi
"${network_faults}" inspect --run-id "${cleanup_run_id}" --container "${heal_target}" \
    --nettools "${chaos_nettools_image}" --output "${tmp_dir}/heal-final.txt"
"${partition_verifier}" rules "${partition_plan}" nervix-1 "${tmp_dir}/heal-final.txt" \
    || fail 'healing left the namespace in a state other than its default'
docker rm --force "${heal_injectors[@]}" >/dev/null
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --quiet

# A qdisc Pumba does not own is never removed; healing reports it instead.
cleanup_run_id="network-foreign-$$-${RANDOM}"
chaos_verifier_register_run "${cleanup_run_id}"
foreign_target="$(docker run --detach --rm \
    --label "io.nervix.chaos.run=${cleanup_run_id}" \
    --label io.nervix.chaos.role=node "${chaos_probe_image}" sleep 120)"
docker run --rm --cap-add NET_ADMIN --network "container:${foreign_target}" --entrypoint sh \
    "${chaos_nettools_image}" -ec 'tc qdisc add dev eth0 root handle 1: netem delay 1ms' >/dev/null
status=0
"${network_faults}" heal --run-id "${cleanup_run_id}" --nettools "${chaos_nettools_image}" \
    --output "${tmp_dir}/foreign-report.txt" || status=$?
[[ "${status}" -eq 1 ]] || fail "healing a foreign qdisc returned ${status}, expected 1"
"${network_faults}" inspect --run-id "${cleanup_run_id}" --container "${foreign_target}" \
    --nettools "${chaos_nettools_image}" --output "${tmp_dir}/foreign-final.txt"
grep -q '^qdisc netem 1: root' "${tmp_dir}/foreign-final.txt" \
    || fail 'healing removed a qdisc Pumba does not own'

# External cleanup also removes a Pumba sidecar joined to a run-owned container.
foreign_sidecar="$(docker run --detach --label com.gaiaadm.pumba.skip=true \
    --network "container:${foreign_target}" "${chaos_probe_image}" sleep 120)"
"${chaos_dir}/cleanup.sh" --run-id "${cleanup_run_id}" --quiet
if docker inspect "${foreign_sidecar}" >/dev/null 2>&1 || docker inspect "${foreign_target}" >/dev/null 2>&1; then
    fail 'external cleanup left a run-owned container or its Pumba sidecar'
fi

printf 'chaos harness self-test passed\n'
"${script_dir}/degraded-self-test.sh"
"${script_dir}/rate-probe-self-test.sh"
"${script_dir}/docker-events-self-test.sh"
"${script_dir}/recovery-self-test.sh"
"${script_dir}/node-stop-self-test.sh"
"${script_dir}/node-settings-self-test.sh"
"${script_dir}/name-server-self-test.sh"
"${script_dir}/credential-renewal-self-test.sh"
"${script_dir}/stateful-self-test.sh"
"${script_dir}/database-failure-self-test.sh"
"${script_dir}/node-file-failure-self-test.sh"
"${script_dir}/repartition-self-test.sh"
"${script_dir}/state-inspection-self-test.sh"
"${script_dir}/endpoint-self-test.sh"
"${script_dir}/lifetimes-self-test.sh"
"${script_dir}/correctness-harness-self-test.sh"
"${script_dir}/graceful-stop-self-test.sh"
"${script_dir}/stopped-intake-self-test.sh"
"${script_dir}/stopped-poll-self-test.sh"
"${script_dir}/alteration-handover-self-test.sh"
"${script_dir}/relocate-leader-loss-self-test.sh"
"${script_dir}/acknowledgements-self-test.sh"
"${script_dir}/key-failures-self-test.sh"
"${script_dir}/correlator-comparison-self-test.sh"
"${script_dir}/correlator-takeover-self-test.sh"
"${script_dir}/window-terminal-self-test.sh"
"${script_dir}/returning-branch-self-test.sh"
"${script_dir}/drained-expiry-self-test.sh"
"${script_dir}/moved-branch-self-test.sh"
"${script_dir}/full-staging-self-test.sh"
"${script_dir}/missed-move-self-test.sh"
"${script_dir}/missed-inherited-move-self-test.sh"
"${script_dir}/missed-rows-self-test.sh"
"${script_dir}/lost-list-owner-self-test.sh"
"${script_dir}/wasm-replica-loss-self-test.sh"
"${script_dir}/wasm-reset-owner-loss-self-test.sh"
"${script_dir}/wasm-state-delete-self-test.sh"
"${script_dir}/wasm-change-before-failover-self-test.sh"
"${script_dir}/replaced-owner-self-test.sh"
"${script_dir}/returned-replica-self-test.sh"
"${script_dir}/restarted-replica-self-test.sh"
"${script_dir}/blocked-replica-self-test.sh"
"${script_dir}/stopped-owner-self-test.sh"
"${script_dir}/bound-group-stop-self-test.sh"
"${script_dir}/replaced-state-self-test.sh"
"${script_dir}/surviving-copy-self-test.sh"
"${script_dir}/missing-copy-self-test.sh"
"${script_dir}/equal-copies-self-test.sh"
"${script_dir}/replaced-replica-self-test.sh"
"${script_dir}/held-rows-self-test.sh"
"${script_dir}/resumed-owner-self-test.sh"
"${script_dir}/lost-relay-owner-self-test.sh"
"${script_dir}/moved-relay-order-self-test.sh"
"${script_dir}/relocated-chain-self-test.sh"
"${script_dir}/relay-holds-self-test.sh"
"${script_dir}/moved-timers-self-test.sh"
"${script_dir}/claimed-timers-self-test.sh"
"${script_dir}/unplaced-reader-self-test.sh"
"${script_dir}/prometheus-exposition-self-test.sh"
"${script_dir}/observed-handoff-self-test.sh"
"${script_dir}/moved-partition-self-test.sh"
"${script_dir}/moved-rows-self-test.sh"
"${script_dir}/interrupted-copy-self-test.sh"
"${script_dir}/stale-claim-self-test.sh"
"${script_dir}/interrupted-takeover-self-test.sh"
"${script_dir}/long-catalog-self-test.sh"
"${script_dir}/traded-keys-self-test.sh"
"${script_dir}/new-keys-self-test.sh"
"${script_dir}/late-switch-self-test.sh"
"${script_dir}/failed-swap-self-test.sh"
"${script_dir}/grown-topic-self-test.sh"
"${script_dir}/grown-topic-timers-self-test.sh"
"${script_dir}/second-growth-self-test.sh"
"${script_dir}/twice-grown-topic-self-test.sh"
"${script_dir}/grown-timers-self-test.sh"
"${script_dir}/restarted-partition-self-test.sh"
"${script_dir}/reset-moving-keys-self-test.sh"
"${script_dir}/backup-moving-keys-self-test.sh"
"${script_dir}/paused-endpoint-self-test.sh"
"${script_dir}/stopped-requests-self-test.sh"
"${script_dir}/stopped-confirmations-self-test.sh"
"${script_dir}/stopped-timers-self-test.sh"
"${script_dir}/stopped-retry-self-test.sh"
"${script_dir}/iceberg-commit-drop-self-test.sh"
"${script_dir}/snowflake-appends-self-test.sh"
"${script_dir}/bigquery-renewal-self-test.sh"
"${script_dir}/paused-subscriber-self-test.sh"
"${script_dir}/state-defaults-self-test.sh"
"${script_dir}/slow-replica-self-test.sh"
"${script_dir}/kept-connections-self-test.sh"
"${script_dir}/kept-records-self-test.sh"
"${script_dir}/altered-instances-self-test.sh"
"${script_dir}/crowded-relays-self-test.sh"
"${script_dir}/many-rows-self-test.sh"
"${script_dir}/crowded-links-self-test.sh"
"${script_dir}/binding-rate-limit-pause-self-test.sh"
"${script_dir}/crowded-sender-self-test.sh"
"${script_dir}/hostname-handover-self-test.sh"
python3 "${script_dir}/check_product_references.py"
"${script_dir}/backup-fault-self-test.sh"
"${script_dir}/restore-self-test.sh"
"${script_dir}/backup-state-self-test.sh"
"${script_dir}/load-self-test.sh"
"${script_dir}/mixed-self-test.sh"
"${script_dir}/diagnostic-self-test.sh"
"${script_dir}/suite-self-test.sh"
