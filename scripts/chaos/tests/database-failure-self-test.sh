#!/usr/bin/env bash
set -euo pipefail

# Self-test of the database-failure scenario: its option checks, the deployment overlays that
# isolate one database of nervix-3 on a held tmpfs volume, what it observes of the state owner's
# durable progress, the verdict of its storage fault (verify-database-failure.sh) over recorded
# observations, and the expected failure a red run on an image that keeps the failed node alive
# records. Rendering the overlays needs the Docker CLI's Compose plugin but no daemon; nothing else
# needs Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'database-failure self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'database-failure' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits database-failure'
expect_setup_rejection 'database-failure needs three nodes' 'database-failure requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario database-failure --image fixture --nodes 1
expect_setup_rejection 'database-failure takes only storage faults' \
    '--fault for database-failure must be node-volume or consensus-volume, not owner-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario database-failure --image fixture --fault owner-crash
expect_setup_rejection 'the deployment fixes the fault node' '--fault-node requires a three-node stateful or lifetimes run' \
    "${chaos_dir}/run-baseline.sh" --scenario database-failure --image fixture --fault-node node-2
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'database-failure names no symptom missing-records' \
    "${chaos_dir}/run-baseline.sh" --scenario database-failure --image fixture \
    --expect-failure node-kept-running,missing-records
expect_setup_rejection 'storage faults belong to database-failure' '--fault for stateful must be' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --fault node-volume

# --- The deployment overlays ---------------------------------------------------------------------

render() {
    local overlay="$1"
    env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
        NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
        CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
        CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
        CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
        CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
        CHAOS_DATABASE_VOLUME_BYTES=256m CHAOS_DATABASE_RESOURCE_QUOTA=64MiB CHAOS_SCRIPT_DIR="${chaos_dir}" \
        CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" CHAOS_LOAD_INTERVAL_MS=1000 \
        CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
        CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
        CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
        CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
        CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
        docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/${overlay}" --profile tools \
        --profile three-node --profile rolling --profile stateful config --format json
}

render compose.database-failure.yaml >"${tmp_dir}/node-volume.json" \
    || fail 'the node-volume overlay does not render'
jq -e '
    .services["nervix-3"] as $node | .services["volume-holder"] as $holder
    | ([$node.volumes[] | select(.type == "volume") | {source, target}] | sort_by(.target))
      == [{source: "node-3-data", target: "/var/lib/nervix"},
          {source: "node-3-database", target: "/var/lib/nervix/db"},
          {source: "node-3-consensus", target: "/var/lib/nervix/db/consensus"},
          {source: "node-3-resources", target: "/var/lib/nervix/db/resources"}]
    and $node.depends_on["volume-holder"].condition == "service_healthy"
    and ([.services["nervix-1"], .services["nervix-2"]]
         | all(([.volumes[] | select(.type == "volume")] | length) == 1))
    and .services["nervix-1"].environment.NERVIX_RESOURCE_MAX_ARCHIVE_BYTES == "64MiB"
    and .services["nervix-1"].environment.NERVIX_RESOURCE_MAX_EXTRACTED_BYTES == "64MiB"
    and ([.services["nervix-2"], .services["nervix-3"]]
         | all(.environment | has("NERVIX_RESOURCE_MAX_ARCHIVE_BYTES") or has("NERVIX_RESOURCE_MAX_EXTRACTED_BYTES") | not))
    and $holder.image == "probe-image" and $holder.network_mode == "none"
    and $holder.labels == {"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "volume-holder"}
    and ([$holder.volumes[] | {source, target}] | sort_by(.target))
        == [{source: "node-3-consensus", target: "/held/consensus"},
            {source: "node-3-database", target: "/held/database"},
            {source: "node-3-resources", target: "/held/resources"}]
    and .volumes["node-3-database"].driver_opts
        == {type: "tmpfs", device: "tmpfs", o: "size=256m,uid=10001,gid=10001,mode=0750"}
    and ([.volumes["node-3-consensus", "node-3-resources"] | .driver_opts] | all(. == null))
    and ([.volumes[] | .labels["io.nervix.chaos.run"]] | all(. == "self-test"))
' "${tmp_dir}/node-volume.json" >/dev/null \
    || fail 'the node-volume overlay does not isolate the node database of nervix-3 alone on a held tmpfs volume'

render compose.consensus-failure.yaml >"${tmp_dir}/consensus-volume.json" \
    || fail 'the consensus-volume overlay does not render'
jq -e '
    .services["nervix-3"] as $node | .services["volume-holder"] as $holder
    | ([$node.volumes[] | select(.type == "volume") | {source, target}] | sort_by(.target))
      == [{source: "node-3-data", target: "/var/lib/nervix"},
          {source: "node-3-database", target: "/var/lib/nervix/db"},
          {source: "node-3-consensus", target: "/var/lib/nervix/db/consensus"}]
    and $node.depends_on["volume-holder"].condition == "service_healthy"
    and (.services["nervix-1"].environment | has("NERVIX_RESOURCE_MAX_ARCHIVE_BYTES") | not)
    and ([$holder.volumes[] | {source, target}] | sort_by(.target))
        == [{source: "node-3-consensus", target: "/held/consensus"},
            {source: "node-3-database", target: "/held/database"}]
    and .volumes["node-3-consensus"].driver_opts
        == {type: "tmpfs", device: "tmpfs", o: "size=256m,uid=10001,gid=10001,mode=0750"}
    and .volumes["node-3-database"].driver_opts == null
' "${tmp_dir}/consensus-volume.json" >/dev/null \
    || fail 'the consensus-volume overlay does not isolate the consensus database of nervix-3 alone on a held tmpfs volume'

# --- What the run observes of the durable progress -------------------------------------------------

# shellcheck source=wasm-state-records-controls.sh
source "${chaos_dir}/tests/wasm-state-records-controls.sh"
(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}/progress"
    fault=node-volume
    mkdir -p "${artifact_dir}/results"
    # shellcheck source=../stateful-scenario.sh
    source "${chaos_dir}/stateful-scenario.sh"
    # shellcheck source=../database-failure-scenario.sh
    source "${chaos_dir}/database-failure-scenario.sh"
    stateful_source_end() { printf '131\n'; }
    stateful_group_offset() { printf '104\n'; }
    epoch_ms() { printf '30000\n'; }
    domain_cli_command() {
        case "$1" in
            'DESCRIBE WASM PROCESSOR chaos_counter;') printf 'owner: node-3\nreplicas: node-1\n' ;;
            'SHOW WASM PROCESSOR chaos_counter STATE header FORMAT JSON;')
                cat "${saves_answer}"
                return "${saves_status}"
                ;;
            *) return 1 ;;
        esac
    }
    saves_answer="${tmp_dir}/saves-answer.json"
    # Requires the observation to hold CHECKPOINTS and how many of them the disk does not hold yet.
    expect_checkpoints() {
        local case_name="$1"
        database_failure_node_progress nervix-1 "${artifact_dir}/observed" || fail "${case_name}: no observation"
        jq -e --argjson checkpoints "$2" --argjson awaiting "$3" '
            . == {observed_ms: 30000, source_end: 131, committed_offset: 104, owner: "node-3",
                  checkpoints_awaiting_storage: $awaiting, checkpoints: $checkpoints}' \
            "${artifact_dir}/observed.json" >/dev/null || fail "${case_name}: $(cat "${artifact_dir}/observed.json")"
    }
    saves='[{"branch_name": "alpha", "published_revision": 9, "persisted_revision": 7},
            {"branch_name": "beta", "published_revision": 9, "persisted_revision": 9},
            {"branch_name": "gamma"}]'
    wasm_header_answer "${saves}" >"${saves_answer}"
    saves_status=0
    expect_checkpoints 'the newest save of each branch in memory and on the disk' \
        '[{"branch": "alpha", "published_revision": 9, "persisted_revision": 7},
          {"branch": "beta", "published_revision": 9, "persisted_revision": 9},
          {"branch": "gamma", "published_revision": null, "persisted_revision": null}]' 1
    # An owner that does not answer, or not for every branch, leaves the checkpoints unknown.
    saves_status=1
    expect_checkpoints 'an owner that refuses the read' null null
    saves_status=0
    wasm_header_answer "${saves}" '.continuation = "more-branches"' >"${saves_answer}"
    expect_checkpoints 'a table that left branches unread' null null
    wasm_header_answer "${saves}" >"${saves_answer}"
    check_unreadable_header_tables "${saves_answer}" database_failure_node_progress nervix-1 "${artifact_dir}/observed"
) || exit 1

# --- The verdict ---------------------------------------------------------------------------------

node_report='fatal failure requires immediate process exit: cause=local node database'
consensus_report='fatal failure requires immediate process exit: cause=local consensus database'

# Writes the observation of a node that ended by itself with exit status CODE.
ended_observation() {
    local mode="$1"
    local code="$2"
    local report="${node_report}"
    local database=node
    if [[ "${mode}" == consensus-volume ]]; then
        report="${consensus_report}"
        database=consensus
    fi
    jq -n --arg mode "${mode}" --arg report "${report}" --arg database "${database}" --argjson code "${code}" '
        {mode: $mode, node: "node-3", database: $database, expected_report: $report,
         exit_bound_seconds: 30, stall_seconds: 20, fault_started_ms: 1000, filled_ms: 1400,
         ended_by_itself: true,
         exit: {code: $code, oom_killed: false, finished_at: "2026-12-21T10:00:03Z",
                die_events: [{time_ns: "3000000000", exit_code: ($code | tostring)}], kill_events: []},
         progress_before: {}, progress_at_exit: null, stall: null}'
}

# A node-volume progress observation: SOURCE records, COMMITTED offset, OWNER and the persisted
# revision of both branch checkpoints.
node_progress() {
    jq -n --argjson source "$1" --argjson committed "$2" --arg owner "$3" --argjson revision "$4" --argjson ms "$5" '
        {observed_ms: $ms, source_end: $source, committed_offset: $committed, owner: $owner,
         checkpoints_awaiting_storage: 1,
         checkpoints: [{branch: "alpha", published_revision: $revision, persisted_revision: $revision},
                       {branch: "beta", published_revision: "9", persisted_revision: ($revision | tostring)}]}'
}

# The observation of a node-volume fault whose node kept running, with the stall window's two
# progress observations and the free blocks at its end.
running_observation() {
    jq -n --arg report "${node_report}" --argjson start "$1" --argjson end "$2" --argjson free "${3:-0}" '
        {mode: "node-volume", node: "node-3", database: "node", expected_report: $report,
         exit_bound_seconds: 30, stall_seconds: 20, fault_started_ms: 1000, filled_ms: 1400,
         ended_by_itself: false, exit: null, progress_before: {}, progress_at_exit: null,
         stall: {start: $start, end: $end, free_blocks_at_end: $free}}'
}

consensus_progress() {
    jq -n --argjson node "$1" --argjson cluster "$2" --argjson ms "$3" '
        {observed_ms: $ms, node: $node, cluster: {leader: "node-1", last_log_index: $cluster}}'
}

consensus_running_observation() {
    jq -n --arg report "${consensus_report}" --argjson start "$1" --argjson end "$2" '
        {mode: "consensus-volume", node: "node-3", database: "consensus", expected_report: $report,
         exit_bound_seconds: 30, stall_seconds: 20, fault_started_ms: 1000, filled_ms: 1400,
         ended_by_itself: false, exit: null, progress_before: {}, progress_at_exit: null,
         stall: {start: $start, end: $end, free_blocks_at_end: 0}}'
}

# Judges OBSERVATION with LOG, which must exit STATUS and name exactly SYMPTOMS (a space-separated,
# sorted list).
expect_verdict() {
    local case_name="$1"
    local observation="$2"
    local log="$3"
    local expected_status="$4"
    local expected_symptoms="$5"
    printf '%s\n' "${observation}" >"${tmp_dir}/observation.json"
    printf '%s\n' "${log}" >"${tmp_dir}/node.log"
    local status=0
    "${chaos_dir}/verify-database-failure.sh" --observation "${tmp_dir}/observation.json" \
        --log "${tmp_dir}/node.log" --result "${tmp_dir}/verdict.json" >"${tmp_dir}/verdict.txt" 2>&1 || status=$?
    [[ "${status}" -eq "${expected_status}" ]] \
        || fail "${case_name}: the verifier returned ${status}, expected ${expected_status}: $(cat "${tmp_dir}/verdict.txt")"
    [[ -s "${tmp_dir}/verdict.json" ]] || fail "${case_name}: the verifier wrote no result"
    local named
    named="$(jq -r '[.symptoms[].name] | sort | join(" ")' "${tmp_dir}/verdict.json")"
    [[ "${named}" == "${expected_symptoms}" ]] \
        || fail "${case_name}: the verdict named '${named}', expected '${expected_symptoms}'"
    jq -e 'all(.symptoms[]; (.detail | type == "string" and length > 0))' "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name}: a symptom carries no detail"
}

logged="2026-12-21T10:00:03Z ERROR ${node_report} status=1"
consensus_logged="2026-12-21T10:00:03Z ERROR ${consensus_report} status=1"

expect_verdict 'a node that ends at once with the fatal report passes' \
    "$(ended_observation node-volume 1)" "${logged}" 0 ''
[[ "$(jq -r '.verdict' "${tmp_dir}/verdict.json")" == pass ]] || fail 'the passing verdict is not pass'
expect_verdict 'an exit without the fatal report is unreported' \
    "$(ended_observation node-volume 1)" 'nervix ended' 1 'fatal-exit-unreported'
expect_verdict 'a clean exit is not the fatal exit' \
    "$(ended_observation node-volume 0)" "${logged}" 1 'fatal-exit-unreported'
expect_verdict 'an exit by signal is not the fatal exit' \
    "$(ended_observation node-volume 137)" "${logged}" 1 'fatal-exit-unreported'
expect_verdict 'the consensus fault needs the consensus report' \
    "$(ended_observation consensus-volume 1)" "${logged}" 1 'fatal-exit-unreported'
expect_verdict 'the consensus fault passes with the consensus report' \
    "$(ended_observation consensus-volume 1)" "${consensus_logged}" 0 ''

stall_start="$(node_progress 110 104 node-3 7 10000)"
expect_verdict 'a living node whose durable progress stopped shows both symptoms of the defect' \
    "$(running_observation "${stall_start}" "$(node_progress 131 104 node-3 7 30000)")" 'warn checkpoint failed' \
    1 'durable-progress-stalled node-kept-running'
jq -e '.verdict == "fail" and .stall.end.source_end == 131' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the failing verdict does not keep its stall window'
expect_verdict 'acknowledgements that go on while the disk takes no save are named' \
    "$(running_observation "${stall_start}" "$(node_progress 131 120 node-3 7 30000)")" '' \
    1 'acknowledged-after-failure node-kept-running'
expect_verdict 'work that left the living node is not judged there' \
    "$(running_observation "${stall_start}" "$(node_progress 131 125 node-2 9 30000)")" '' \
    1 'node-kept-running'
expect_verdict 'checkpoints that keep reaching the disk mean the fill did not take effect' \
    "$(running_observation "${stall_start}" "$(node_progress 131 125 node-3 9 30000)")" '' 2 ''
unread_end="$(node_progress 131 104 node-3 7 30000 | jq -c '.checkpoints = null | .checkpoints_awaiting_storage = null')"
expect_verdict 'an owner that no longer answers its checkpoints still shows a stalled offset' \
    "$(running_observation "${stall_start}" "${unread_end}")" '' 1 'durable-progress-stalled node-kept-running'
jq -e '.symptoms[] | select(.name == "durable-progress-stalled") | .detail | test("could not be read")' \
    "${tmp_dir}/verdict.json" >/dev/null || fail 'a stall with unread checkpoints does not say they were unread'
expect_verdict 'an advancing offset with unread checkpoints cannot be judged' \
    "$(running_observation "${stall_start}" "$(jq -c '.committed_offset = 120' <<<"${unread_end}")")" '' 2 ''
expect_verdict 'an idle source cannot show a stall' \
    "$(running_observation "${stall_start}" "$(node_progress 110 104 node-3 7 30000)")" '' 2 ''
expect_verdict 'a fill that did not hold cannot show a stall' \
    "$(running_observation "${stall_start}" "$(node_progress 131 104 node-3 7 30000)" 12)" '' 2 ''
[[ "$(jq -r '.verdict' "${tmp_dir}/verdict.json")" == unjudged ]] || fail 'unjudgeable evidence is not marked unjudged'

expect_verdict 'a living node whose Raft log stopped shows both symptoms of the defect' \
    "$(consensus_running_observation "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 40 10000)" \
        "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 46 30000)")" '' \
    1 'durable-progress-stalled node-kept-running'
expect_verdict 'a living node that no longer reports its Raft progress has stalled' \
    "$(consensus_running_observation "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 40 10000)" \
        "$(consensus_progress null 46 30000)")" '' 1 'durable-progress-stalled node-kept-running'
expect_verdict 'a Raft log that keeps growing means the fill did not take effect' \
    "$(consensus_running_observation "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 40 10000)" \
        "$(consensus_progress '{"last_log_index": 46, "last_applied": 46}' 46 30000)")" '' 2 ''
expect_verdict 'a cluster without appends cannot show a stall' \
    "$(consensus_running_observation "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 40 10000)" \
        "$(consensus_progress '{"last_log_index": 40, "last_applied": 40}' 40 30000)")" '' 2 ''

printf '%s\n' '{"mode": "node-volume"}' >"${tmp_dir}/incomplete.json"
status=0
"${chaos_dir}/verify-database-failure.sh" --observation "${tmp_dir}/incomplete.json" --log "${tmp_dir}/node.log" \
    --result "${tmp_dir}/incomplete-verdict.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "an incomplete observation returned ${status}, expected 2"
ended_observation node-volume 1 >"${tmp_dir}/complete.json"
status=0
"${chaos_dir}/verify-database-failure.sh" --observation "${tmp_dir}/complete.json" --log "${tmp_dir}/absent.log" \
    --result "${tmp_dir}/absent-verdict.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "a missing node log returned ${status}, expected 2"

# --- The expected failure of a red run -----------------------------------------------------------

# shellcheck source=../expected-failure.sh
source "${chaos_dir}/expected-failure.sh"
printf '%s\n' "$(running_observation "${stall_start}" "$(node_progress 131 104 node-3 7 30000)")" \
    >"${tmp_dir}/observation.json"
"${chaos_dir}/verify-database-failure.sh" --observation "${tmp_dir}/observation.json" --log "${tmp_dir}/node.log" \
    --result "${tmp_dir}/red-verdict.json" >/dev/null 2>&1 || true
jq '{scenario: "database-failure", verdict_file: "stateful/verdict-database-failure.json", verdict, symptoms}' \
    "${tmp_dir}/red-verdict.json" >"${tmp_dir}/symptoms.json"
expected_failure_record 1 product 'database-failure product findings' database-failure '' "${tmp_dir}/symptoms.json" \
    node-kept-running durable-progress-stalled \
    | jq -e '.outcome == "reproduced" and .missing == []' >/dev/null \
    || fail 'a living node with stalled durable progress does not reproduce the expected failure'
expected_failure_record 1 product 'database-failure product findings' database-failure '' "${tmp_dir}/symptoms.json" \
    node-kept-running fatal-exit-unreported \
    | jq -e '.outcome == "other-failure" and .missing == ["fatal-exit-unreported"]' >/dev/null \
    || fail 'an expected symptom the verdict did not name still reproduced the expected failure'

printf 'database-failure self-test passed\n'
