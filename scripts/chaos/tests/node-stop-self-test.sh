#!/usr/bin/env bash
set -euo pipefail

# Self-test of the planned stop the scenarios inject through node-faults.sh: a node that ended in
# order, a node that ended any other way, whose stop is a product finding the run goes on after, and
# a stop that did not take effect, which ends the run. The evidence verifiers are the ones a run
# uses; Docker and Pumba are stand-ins, so every check runs without either.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'node-stop self-test failed: %s\n' "$*" >&2
    exit 1
}

script_dir="${chaos_dir}"
run_id=self-test
project_name=nervix-chaos-self-test
image_id="sha256:$(printf 'f%.0s' {1..64})"
pumba_image_id=pumba-fixture
fixture_id="$(printf 'a%.0s' {1..64})"
# shellcheck source=../node-faults.sh
source "${chaos_dir}/node-faults.sh"

# The harness functions the stop calls. INSPECTION is what Docker says about the node after the
# stop, and SHUTDOWN_LOG what the node wrote while it stopped.
owned_service_container() { printf '%s\n' "${fixture_id}"; }
epoch_ms() { date +%s%3N; }
trim_file() { :; }
record_node_volumes() { printf '[]\n' >"$1"; }
recovery_node_stopped() { :; }
node_fault_dry_run() { :; }
node_fault_pumba() { stopped=true; }
run_bounded() { cat "${shutdown_log}"; }
inspect_target() {
    if [[ "${stopped}" == true ]]; then
        cp "${inspection}" "$2"
    else
        cp "${tmp_dir}/running.json" "$2"
    fi
}
recovery_finding() { printf '%s\n' "$2" >>"${tmp_dir}/findings.txt"; }
recovery_fail() {
    printf '%s: %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
    return 1
}

jq -n --arg id "${fixture_id}" --arg image "${image_id}" --arg project "${project_name}" '
    [{Id: $id, Name: "/\($project)-nervix-2-1", Image: $image, Config: {Labels: {
        "io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "node",
        "io.nervix.chaos.target": "true", "com.docker.compose.project": $project,
        "com.docker.compose.service": "nervix-2"}},
      Mounts: [{Type: "volume", Name: "\($project)_node-2-data"}],
      State: {Running: true, ExitCode: 0, OOMKilled: false}}]' >"${tmp_dir}/running.json"
jq '.[0].State.Running = false' "${tmp_dir}/running.json" >"${tmp_dir}/ended.json"
jq '.[0].State.ExitCode = 1' "${tmp_dir}/ended.json" >"${tmp_dir}/ended-disrupted.json"
shutdown_records() {
    printf 'shutdown %s phase finished outcome=%s\n' admission Completed save Completed \
        move "$1" terminal-teardown Completed
}
shutdown_records Moved >"${tmp_dir}/moved.log"
shutdown_records NowhereToMove >"${tmp_dir}/nowhere.log"
shutdown_records Disrupted >"${tmp_dir}/disrupted.log"

# Stops the node as a scenario does and leaves its findings, its failure and its status behind.
stop_node() {
    local case_name="$1"
    inspection="${tmp_dir}/$2"
    shutdown_log="${tmp_dir}/$3"
    local replacements_live="$4"
    stopped=false
    failure_category=product
    : >"${tmp_dir}/findings.txt"
    : >"${tmp_dir}/failure.txt"
    mkdir -p "${tmp_dir}/${case_name}"
    node_fault_stop_inject "${tmp_dir}/${case_name}" nervix-2 5 '' "${replacements_live}"
}

stop_node moved ended.json moved.log true
[[ ! -s "${tmp_dir}/findings.txt" ]] || fail "a stop in order recorded: $(<"${tmp_dir}/findings.txt")"
[[ "${node_fault_stop_exit_code}" == 0 && "${failure_category}" == product ]] \
    || fail 'a stop in order did not leave its exit status'

stop_node nowhere ended.json nowhere.log false
[[ ! -s "${tmp_dir}/findings.txt" ]] \
    || fail "a stop with no other node recorded: $(<"${tmp_dir}/findings.txt")"

# A node whose units could not all move ends as a cluster disruption: the stop and the units that
# stayed are findings, and the caller goes on.
stop_node disrupted ended-disrupted.json disrupted.log true
[[ "$(wc -l <"${tmp_dir}/findings.txt")" -eq 2 ]] \
    || fail "a disrupted stop recorded: $(<"${tmp_dir}/findings.txt")"
grep -Fxq 'the stop did not end in order: nervix-2 did not exit cleanly: exit status 1' "${tmp_dir}/findings.txt" \
    || fail 'a disrupted stop did not name its exit status'
grep -Fq 'nervix-2 did not move all of its units while live replacement nodes existed' "${tmp_dir}/findings.txt" \
    || fail 'a disrupted stop did not name the units that stayed'
[[ "${node_fault_stop_exit_code}" == 1 && "${failure_category}" == product ]] \
    || fail 'a disrupted stop did not leave its exit status'
grep -Fq 'move phase finished outcome=Disrupted' "${tmp_dir}/disrupted/phase-outcomes.txt" \
    || fail 'a disrupted stop did not keep its phase outcomes'

# A node that is still running was never stopped, which says nothing about the product.
status=0
(stop_node running running.json moved.log true) >/dev/null 2>&1 || status=$?
((status != 0)) || fail 'a stop that did not take effect went on'
grep -Fxq 'injection: the stop of nervix-2 did not take effect: nervix-2 is still running after its stop' \
    "${tmp_dir}/failure.txt" || fail "a stop that did not take effect failed as: $(<"${tmp_dir}/failure.txt")"
[[ ! -s "${tmp_dir}/findings.txt" ]] || fail 'a stop that did not take effect recorded a finding'

printf 'node-stop self-test passed\n'
