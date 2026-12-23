#!/usr/bin/env bash
set -euo pipefail

# Self-test of the relocated-chain scenario: its option checks, its burst generator, the results it
# expects from the accepted readings, the readings it names as lost, its strict verdict over
# synthetic ledgers and negative-outcome comparisons, and when it takes direct_input as full before a
# window moves alone. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'relocated-chain self-test failed: %s\n' "$*" >&2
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

grep -Fq 'relocated-chain' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits relocated-chain'
expect_setup_rejection 'relocated-chain runs on three nodes' 'relocated-chain requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture --nodes 1
expect_setup_rejection 'relocated-chain takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'relocated-chain names no symptom window-results' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture \
    --expect-failure chain-readings-lost,window-results

# --- The burst generator -------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        --argjson branches '["a", "b"]' \
        -f "${chaos_dir}/fixtures/generate-relocated-chain.jq"
}
generate ack 0 4 >"${tmp_dir}/ack.ndjson"
generate no_ack 0 4 >"${tmp_dir}/no_ack-0.ndjson"
generate no_ack 4 4 >"${tmp_dir}/no_ack-1.ndjson"
jq -e -s '
    map(.branch_name) == ["ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b"]
    and map(.sequence) == [0, 0, 1, 1, 2, 2, 3, 3]
    and all(.value == .sequence + 1)
' "${tmp_dir}/ack.ndjson" >/dev/null || fail 'a burst does not alternate its branches in sequence order'
jq -e -s 'map(.sequence) == [4, 4, 5, 5, 6, 6, 7, 7]' "${tmp_dir}/no_ack-1.ndjson" >/dev/null \
    || fail 'a later burst does not continue the sequences'
cat "${tmp_dir}/ack.ndjson" "${tmp_dir}/no_ack-0.ndjson" "${tmp_dir}/no_ack-1.ndjson" \
    >"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.event_id) | unique | length == 24' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two readings share an event id'

# --- The expected results ------------------------------------------------------------------------

# The results a window produces when it counts exactly the readings of STDIN.
results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 6
    and (map(select(.branch_name == "ack-a")) == [
        {event_id: "run-chain-ack-a-2", branch_name: "ack-a", sequence: 2,
         content: "run-chain-ack-a-0", samples: 3, total: 6,
         readings: ["run-chain-ack-a-0", "run-chain-ack-a-1", "run-chain-ack-a-2"]}])
    and (map(select(.branch_name == "no_ack-b") | .total) == [6, 15])
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not each branch three readings at a time, the incomplete window left out'

# --- The verdict ---------------------------------------------------------------------------------

clean_outcomes='{"negative_acknowledgements":0,"emitter_failures":0}'
: >"${tmp_dir}/refused.ndjson"
# The ledger and the lost readings of one window's OBSERVED results, as LABEL.
judge_window() {
    local label="$1"
    local observed="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/${label}-ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/${label}-lost.json"
}
# The verdict over the CHAIN window's results, the DIRECT window's and the negative OUTCOMES.
verdict() {
    judge_window chain "$1"
    judge_window direct "$2"
    printf '%s\n' "$3" >"${tmp_dir}/outcomes.json"
    jq -n --slurpfile chain "${tmp_dir}/chain-ledger.json" --slurpfile direct "${tmp_dir}/direct-ledger.json" \
        --slurpfile chain_lost "${tmp_dir}/chain-lost.json" --slurpfile direct_lost "${tmp_dir}/direct-lost.json" \
        --slurpfile refused "${tmp_dir}/refused.ndjson" --slurpfile outcomes "${tmp_dir}/outcomes.json" -f "${chaos_dir}/verify-relocated-chain.jq"
}
exact="${tmp_dir}/expected.ndjson"

verdict "${exact}" "${exact}" "${clean_outcomes}" | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'exact ledgers without negative outcomes did not pass'

# The moved window starts without two readings its former owner took in late.
jq -c 'select(.event_id != "run-chain-no_ack-a-3" and .event_id != "run-chain-no_ack-a-4")' \
    "${tmp_dir}/accepted.ndjson" | results >"${tmp_dir}/lossy.ndjson"
verdict "${tmp_dir}/lossy.ndjson" "${exact}" "${clean_outcomes}" | jq -e '
    .verdict == "fail"
    and (.symptoms | map(.name) == ["chain-readings-lost", "chain-results"])
    and .symptoms[0].count == 2
    and .symptoms[0].readings == ["run-chain-no_ack-a-3", "run-chain-no_ack-a-4"]
' >/dev/null || fail 'readings the chain window passed over are not named as lost'
verdict "${exact}" "${tmp_dir}/lossy.ndjson" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["direct-readings-lost", "direct-results"]' >/dev/null \
    || fail 'readings the direct window passed over are not named as lost'

# A branch whose last readings no result counted yet may still hold them in its open window.
jq -c 'select(.event_id != "run-chain-no_ack-a-5")' "${exact}" >"${tmp_dir}/short.ndjson"
verdict "${tmp_dir}/short.ndjson" "${exact}" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["chain-results"]' >/dev/null \
    || fail 'a missing last result names its readings as lost'

{ cat "${exact}"; head -1 "${exact}"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" "${exact}" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["chain-results"]' >/dev/null \
    || fail 'a result produced twice is not a chain-results symptom'

: >"${tmp_dir}/none.ndjson"
verdict "${exact}" "${tmp_dir}/none.ndjson" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["direct-results"]' >/dev/null \
    || fail 'a window without any result is not a direct-results symptom'

verdict "${exact}" "${exact}" '{"negative_acknowledgements":2,"emitter_failures":1}' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["negative-acknowledgements", "emitter-failures"])' \
    >/dev/null || fail 'negative outcomes are not symptoms'

printf '%s\n' '{"step":"relocate-0-direct","nodes":"WINDOW PROCESSOR direct_window"}' >"${tmp_dir}/refused.ndjson"
verdict "${exact}" "${exact}" "${clean_outcomes}" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "moves-refused", count: 1, moves: ["relocate-0-direct"]}]
' >/dev/null || fail 'a refused move is not a symptom'

# --- When direct_input is full -------------------------------------------------------------------

# The scenario's own rule, in a subshell so that nothing it defines meets the checks above.
(
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    # shellcheck disable=SC2034
    artifact_dir="${tmp_dir}/run"
    # shellcheck source=../relocated-chain-scenario.sh
    source "${chaos_dir}/relocated-chain-scenario.sh"

    # From an empty relay, sixteen readings entering it and sixteen more held back do not fill it yet;
    # a seventeenth on either side does.
    relocated_chain_fills_direct_input 0 32 16 17 && fail 'sixteen entered and sixteen held count as full'
    relocated_chain_fills_direct_input 0 17 17 17 || fail 'seventeen readings entering the relay do not fill it'
    relocated_chain_fills_direct_input 0 33 16 17 || fail 'seventeen readings held back do not fill the relay'
    # A round that starts with readings of earlier trickles still held back finds the relay full,
    # although fewer than seventeen enter it while the slow link takes one batch every few seconds:
    # these are the counts of round 2 of cu-1k5v1m78y2z-final3-release-3.
    relocated_chain_fills_direct_input 1732 3672 1747 17 || fail 'a relay behind a held backlog is not full'
    relocated_chain_fills_direct_input 1732 1747 1747 17 && fail 'fifteen readings entering an idle relay fill it'

    # The rule reads the readings the direct ingestor read and those it sent into direct_input, on
    # every node, and nothing else.
    ingestor_rows=''
    capture_all_metrics() {
        mkdir -p "$1"
        printf '%s\n' "${ingestor_rows}" >"$1/metrics-nervix-2.txt"
        printf '%s\n' 'nervix_messages_total{direction="received",domain="chaos_chain",instance="0",partition="-",peer="chain_input",peer_kind="RELAY",physical_node_id="node-1",relay="chain_input",target="chain_collect",target_kind="JUNCTION"} 9000' \
            >"$1/metrics-nervix-1.txt"
    }
    ingestor() {
        printf 'nervix_messages_total{direction="%s",domain="chaos_chain",instance="0",partition="-",peer="%s",peer_kind="%s",physical_node_id="node-2",relay="%s",target="chain_direct",target_kind="INGESTOR"} %s\n' \
            "$@"
    }
    ingestor_rows="$(
        ingestor received - - - 3672
        ingestor sent - - - 0
        ingestor sent direct_input RELAY direct_input 1747
    )"
    relocated_chain_direct_input_full "${tmp_dir}/full" 1732 17 \
        || fail 'the recorded counts of a relay behind a held backlog do not fill it'
    ingestor_rows="$(
        ingestor received - - - 1747
        ingestor sent direct_input RELAY direct_input 1747
    )"
    relocated_chain_direct_input_full "${tmp_dir}/idle" 1732 17 \
        && fail 'the recorded counts of fifteen readings entering an idle relay fill it'
    exit 0
) || exit 1

printf 'relocated-chain self-test passed\n'
