#!/usr/bin/env bash
# Checks what the acknowledgements scenario observes in a node's log and metrics, and that a wait
# whose condition needs a program this host does not have stops the run as a setup error. Every
# observation runs with only the run tools the runner's preflight requires on its PATH, so one that
# calls any other program fails here on every host, not only on a worker that lacks it.
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'acknowledgements self-test failed: %s\n' "$*" >&2
    exit 1
}

# shellcheck disable=SC2034
script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/run"
# shellcheck source=../acknowledgements-scenario.sh
source "${chaos_dir}/acknowledgements-scenario.sh"
mkdir -p "${acknowledgements_dir}/metrics" "${artifact_dir}/diagnostics" "${tmp_dir}/bin"

run_tools="$(sed -n 's/^for command_name in \(.*\); do$/\1/p' "${chaos_dir}/run-baseline.sh")"
[[ " ${run_tools} " == *' docker '* && " ${run_tools} " == *' grep '* ]] \
    || fail "the run tools of the runner's preflight are not where this test reads them"
for tool in ${run_tools}; do
    tool_path="$(command -v "${tool}")" || fail "the required run tool ${tool} is unavailable"
    ln -s "${tool_path}" "${tmp_dir}/bin/${tool}"
done

# Runs an observation with only the run tools on its PATH.
observe() (
    PATH="${tmp_dir}/bin"
    hash -r
    "$@"
)

expect_observed() {
    local evidence="$1"
    local status=0
    observe "$2" 2>"${tmp_dir}/stderr.txt" || status=$?
    [[ "${status}" -eq 0 ]] \
        || fail "$2 did not observe ${evidence} (status ${status}): $(<"${tmp_dir}/stderr.txt")"
}

# An observation that does not hold returns 1. Any other failure means it could not be made.
expect_unobserved() {
    local evidence="$1"
    local status=0
    observe "$2" 2>"${tmp_dir}/stderr.txt" || status=$?
    [[ "${status}" -eq 1 ]] \
        || fail "$2 returned ${status}, expected 1, for ${evidence}: $(<"${tmp_dir}/stderr.txt")"
}

# The runner's own functions that the observations call, over the evidence of each case.
node_1_log=''
logs_status=0
owned_service_container() { printf 'container-of-%s\n' "$1"; }
run_bounded() { shift; "$@"; }
docker() {
    [[ "$*" == 'logs container-of-nervix-1' ]] || return 64
    printf '%s\n' "${node_1_log}"
    return "${logs_status}"
}
node_1_metrics=''
node_2_metrics=''
capture_all_metrics() {
    printf '%s\n' "${node_1_metrics}" >"$1/metrics-nervix-1.txt"
    printf '%s\n' "${node_2_metrics}" >"$1/metrics-nervix-2.txt"
}
output_end=0
topic_end_offset() {
    [[ "$1" == chaos_ack_output ]] || return 64
    printf '%s\n' "${output_end}"
}

# Node 1 logs the refusal: it knows the receive bound node 2 announced, so it refuses the row before
# it asks node 2 for a grant.
refusal() {
    printf "2026-12-17T10:54:55.498561Z  WARN nervix_server::runtime::relay_boundary::owner_delivery: failed to admit relay batch on its owner domain=\"chaos_acknowledgements\" relay=\"%s\" scope=unparametrized target_node=%s error=one relay row exceeds node '%s' receive bounds" \
        "$1" "$2" "$2"
}
unrelated='2026-12-17T10:53:21.104417Z  INFO nervix_server::application: node is ready'
node_1_log="${unrelated}"$'\n'"$(refusal chaos_ack_a_oversized node-2)"$'\n'"${unrelated}"
expect_observed 'the refused oversized row' acknowledgements_refusal_observed
logs_status=1
expect_unobserved 'a log Docker could not read' acknowledgements_refusal_observed
logs_status=0
node_1_log="${unrelated}"
expect_unobserved 'a log without a refusal' acknowledgements_refusal_observed
node_1_log="$(refusal chaos_ack_z_healthy node-2)"
expect_unobserved 'a refused row of the healthy relay' acknowledgements_refusal_observed
node_1_log="$(refusal chaos_ack_a_oversized node-3)"
expect_unobserved 'a row another node refused' acknowledgements_refusal_observed

junction_rows() {
    printf 'nervix_messages_total{direction="%s",domain="%s",instance="-",partition="-",peer="chaos_ack_input",peer_kind="RELAY",physical_node_id="node-1",relay="chaos_ack_input",target="chaos_ack_split",target_kind="JUNCTION"} %s' \
        "$1" "$2" "$3"
}
node_1_metrics="$(junction_rows received chaos_acknowledgements 1)"
node_2_metrics="$(junction_rows received chaos_acknowledgements 1)"
expect_observed 'one row at the junction on each of two nodes' acknowledgements_inputs_observed
node_2_metrics="$(junction_rows sent chaos_acknowledgements 1)"$'\n'"$(junction_rows received chaos_baseline 1)"
expect_unobserved 'one row at the junction' acknowledgements_inputs_observed

source_reads() {
    printf 'nervix_ingestor_read_payloads_total{connector="KAFKA",domain="chaos_acknowledgements",entity="TOPIC",ingestor="%s",instance="0",physical_node_id="node-1"} %s' \
        "$1" "$2"
}
node_2_metrics=''
node_1_metrics="$(source_reads chaos_ack_oversized_source 3)"
expect_observed 'a third read of the oversized row' acknowledgements_replay_observed
node_1_metrics="$(source_reads chaos_ack_oversized_source 2)"$'\n'"$(source_reads chaos_ack_healthy_source 3)"
expect_unobserved 'a second read of the oversized row' acknowledgements_replay_observed

ack_outcomes() {
    printf 'nervix_ingestor_ack_outcomes_total{connector="KAFKA",domain="chaos_acknowledgements",entity="TOPIC",ingestor="%s",instance="0",outcome="%s",physical_node_id="node-1"} %s' \
        "$1" "$2" "$3"
}
node_1_metrics="$(ack_outcomes chaos_ack_healthy_source acknowledged 1)"
expect_observed "the healthy source's acknowledgement" acknowledgements_healthy_ack_observed
node_1_metrics="$(ack_outcomes chaos_ack_healthy_source failed 1)"$'\n'"$(ack_outcomes chaos_ack_oversized_source acknowledged 1)"
expect_unobserved "a failed healthy row and the oversized source's acknowledgement" \
    acknowledgements_healthy_ack_observed

output_end=1
expect_observed 'one row on the output topic' acknowledgements_output_observed
output_end=0
expect_unobserved 'an empty output topic' acknowledgements_output_observed

# A wait reports a condition that never held, and only the runner can tell that apart from a
# condition it could not evaluate.
awk '/^(setup_error|command_not_found_handle|wait_for)\(\) \{$/,/^}$/' \
    "${chaos_dir}/run-baseline.sh" >"${tmp_dir}/waits.sh"
# shellcheck source=/dev/null
source "${tmp_dir}/waits.sh"
# shellcheck disable=SC2034
current_phase=self-test
# shellcheck disable=SC2034
overall_deadline=$((SECONDS + 60))

# Runs a wait of two seconds in its own shell and leaves its exit status in wait_status.
wait_status=0
run_wait() {
    wait_status=0
    (wait_for "$1" 2 "$2") >"${tmp_dir}/stdout.txt" 2>"${tmp_dir}/stderr.txt" || wait_status=$?
}
# A condition that a container answers with "command not found" says nothing about this host.
container_lacks_program() { return 127; }
run_wait 'a program missing in a container' container_lacks_program
[[ "${wait_status}" -eq 124 ]] \
    || fail "a condition a container failed ended its wait with ${wait_status}, expected the timeout 124"
host_lacks_program() { chaos-program-this-host-lacks || return 1; }
run_wait 'a condition this host cannot evaluate' host_lacks_program
[[ "${wait_status}" -eq 2 ]] \
    || fail "a wait that needs a missing program ended with ${wait_status}, expected the setup error 2: $(<"${tmp_dir}/stderr.txt")"
grep -q '^chaos setup error: .*chaos-program-this-host-lacks$' "${tmp_dir}/stderr.txt" \
    || fail "the setup error does not name the missing program: $(<"${tmp_dir}/stderr.txt")"

printf 'acknowledgements self-test passed\n'
