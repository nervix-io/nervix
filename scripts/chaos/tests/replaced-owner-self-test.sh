#!/usr/bin/env bash
set -euo pipefail

# Self-test of the replaced-owner scenario: its option checks, its deployment, its record generator,
# the part it gives each node, the lead it requires of the former owner's list, the results it expects
# from the accepted readings, the readings it names as lost, and its strict verdict over synthetic
# ledgers. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'replaced-owner self-test failed: %s\n' "$*" >&2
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

grep -Fq 'replaced-owner' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits replaced-owner'
expect_setup_rejection 'replaced-owner takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-owner --image fixture --fault owner-pause
expect_setup_rejection 'one node has no other to replace the owner' 'replaced-owner requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-owner --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'replaced-owner names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-owner --image fixture \
    --expect-failure readings-lost,change-unfinished

# --- The deployment ------------------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.replaced-owner.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the replaced-owner overlay does not render'
jq -e '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment] as $nodes
    | ($nodes | length) == 3
    and all($nodes[]; .NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN == "1h" and has("NERVIX_NODE_ID"))
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail 'the overlay does not give every node an hourly scan beside its own settings'

# --- The record generator ------------------------------------------------------------------------

steps=(first ahead beta completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-replaced-owner.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [range(1; 37)], beta: [range(1; 7)]}
    and (map(.event_id) | unique | length) == 42 and all(.value == .sequence)
    and .[0].event_id == "run-replaced-alpha-1"
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the steps do not send each branch its readings once and in order'
jq -e -s 'map([.branch_name, .sequence]) == [["beta", 1], ["beta", 2]]' "${tmp_dir}/beta.ndjson" >/dev/null \
    || fail 'the beta step does not leave its first window open'
jq -e -s 'map([.branch_name, .sequence])
    == [["beta", 3], ["beta", 4], ["beta", 5], ["beta", 6], ["alpha", 34], ["alpha", 35], ["alpha", 36]]
' "${tmp_dir}/completion.ndjson" >/dev/null || fail 'the completion step does not continue both branches'
for step in first ahead; do
    jq -e -s 'all(.branch_name == "alpha") and (last.sequence % 3) == 0' "${tmp_dir}/${step}.ndjson" >/dev/null \
        || fail "the ${step} step leaves a window of alpha open"
done

# --- The nodes' parts ----------------------------------------------------------------------------

(
    # The rules read metrics and one description, which the test writes in place of the nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=replaced-owner
    # shellcheck disable=SC2034
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../replaced-owner-scenario.sh
    source "${chaos_dir}/replaced-owner-scenario.sh"
    # The live branches and the window's batches each node counts, by host.
    declare -A branches=() batches=()
    capture_all_metrics() {
        local dir="$1"
        mkdir -p "${dir}"
        local host
        for host in "${node_hosts[@]}"; do
            {
                printf 'nervix_branches{domain="chaos_baseline",parametrizer="chaos_branch",physical_node_id="node-%s"} 3\n' \
                    "${host##*-}"
                if [[ -n "${branches[${host}]:-}" ]]; then
                    printf 'nervix_branches{domain="chaos_replaced",parametrizer="by_replaced_key",physical_node_id="node-%s"} %s\n' \
                        "${host##*-}" "${branches[${host}]}"
                fi
                printf 'nervix_batches_total{direction="sent",domain="chaos_replaced",instance="-",partition="-",peer="replaced_totals",peer_kind="RELAY",physical_node_id="node-%s",relay="replaced_totals",target="replaced_window",target_kind="WINDOW_PROCESSOR"} 2\n' \
                    "${host##*-}"
                if [[ -n "${batches[${host}]:-}" ]]; then
                    printf 'nervix_batches_total{direction="received",domain="chaos_replaced",instance="-",partition="-",peer="replaced_input",peer_kind="RELAY",physical_node_id="node-%s",relay="replaced_input",target="replaced_window",target_kind="WINDOW_PROCESSOR"} %s\n' \
                        "${host##*-}" "${batches[${host}]}"
                fi
            } >"${dir}/metrics-${host}.txt"
        done
    }
    wait_for() {
        shift 2
        "$@"
    }

    branches=([nervix-1]=0 [nervix-2]=1)
    cli_host=nervix-1
    replaced_owner_choose_nodes "${tmp_dir}"
    jq -e '. == {former_owner: "node-2", new_owner: "node-1", steady_node: "node-3"}' \
        "${tmp_dir}/nodes.json" >/dev/null || fail 'the owner of the partition is not the former owner'
    [[ "${cli_host}" == nervix-3 ]] || fail 'the steady node does not answer the CLI'
    branches=()
    branch_saves_partition_owned "${tmp_dir}/metrics" && fail 'a partition nobody owns passes for an owned one'
    branches=([nervix-1]=1 [nervix-3]=1)
    branch_saves_partition_owned "${tmp_dir}/metrics" && fail 'a partition two nodes own passes for an owned one'

    # --- The window's nodes ----------------------------------------------------------------------

    run_cli() {
        [[ "$1" == chaos_replaced && "$2" == 'DESCRIBE WINDOW PROCESSOR replaced_window;' ]] || return 1
        printf '%s\n' 'window processor: replaced_window' "owner: ${described_owner}" \
            "replicas: ${described_replicas}"
    }
    # True when a description that names the first two arguments as the window's owner and replicas
    # satisfies the rule for the others.
    window_on() {
        described_owner="$1"
        described_replicas="$2"
        shift 2
        replaced_owner_window_on "${tmp_dir}/window.txt" "$@"
    }
    window_on node-2 node-1 node-2 node-1 || fail 'the window on its planned nodes is not seen there'
    window_on node-1 - node-1 || fail 'the owner alone does not count when no replica is asked for'
    window_on node-1 node-2 node-2 node-1 && fail 'an owner and a replica that changed places pass'
    window_on node-2 - node-2 node-1 && fail 'a window without a copy passes for a copied one'
    window_on node-2 'node-1, node-3' node-2 node-1 && fail 'a copy on another node as well passes'

    # --- The former owner's lead -----------------------------------------------------------------

    [[ "$(wc -l <"${tmp_dir}/ahead.ndjson")" -eq "${replaced_owner_ahead}" ]] \
        || fail 'the lead the run requires is not the number of readings that make it'
    [[ "${replaced_owner_former}" == node-2 ]] || fail 'the former owner is not the one chosen above'
    # True when the former owner leads after a step of which its window makes TAKEN batches.
    leads_after() {
        local taken="$1"
        batches=([nervix-1]=4 [nervix-2]=6)
        local before after
        before="$(replaced_owner_batches "${tmp_dir}/placed")"
        [[ "${before}" == 6 ]] || fail "the batches of the window on its owner are read as ${before}"
        batches[nervix-2]=$((6 + taken))
        after="$(replaced_owner_batches "${tmp_dir}/ahead")"
        replaced_owner_leads "${before}" "${after}" "${tmp_dir}/ahead"
    }
    branches=([nervix-2]=1)
    leads_after 30 || fail 'one batch for each reading is no lead'
    leads_after 10 && fail 'readings that share a batch pass for the whole lead'
    batches=([nervix-1]=4)
    [[ "$(replaced_owner_batches "${tmp_dir}/placed")" == 0 ]] \
        || fail 'a window that took no batch on its owner is not read as one without batches'
    replaced_owner_leads 6 '' "${tmp_dir}/ahead" && fail 'a window nobody counted passes for one that leads'
    branches=([nervix-1]=1)
    leads_after 30 && fail 'a partition that left the former owner passes'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 14
    and (map(select(.branch_name == "beta") | [.sequence, .total]) == [[3, 6], [6, 15]])
    and (map(select(.branch_name == "alpha") | .sequence) == [range(3; 37; 3)])
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'the expected results are not three readings at a time'
for step in first ahead beta; do
    cat "${tmp_dir}/${step}.ndjson"
done | results | jq -e -s 'length == 11' >/dev/null || fail 'the steps before the loss do not make 11 results'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results.
verdict() {
    local observed="$1"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n -L "${chaos_dir}" --arg scenario replaced-owner --slurpfile totals "${tmp_dir}/ledger.json" \
        --slurpfile lost "${tmp_dir}/lost.json" -f "${chaos_dir}/verify-window-readings.jq"
}

verdict "${tmp_dir}/expected.ndjson" | jq -e '
    . == {scenario: "replaced-owner", verdict_file: "replaced-owner/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'the exact ledger did not pass'

# The former owner took over without beta's window and went on without its first two readings.
jq -c 'select(.event_id | test("^run-replaced-beta-[12]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/started-empty.ndjson"
verdict "${tmp_dir}/started-empty.ndjson" | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-replaced-beta-1", "run-replaced-beta-2"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'

# A result that never came is missing, but no reading was passed over.
jq -c 'select(.event_id != "run-replaced-beta-6")' "${tmp_dir}/expected.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a missing last result is not a window-results symptom'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .event_id == "run-replaced-beta-3" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

printf 'replaced-owner self-test passed\n'
