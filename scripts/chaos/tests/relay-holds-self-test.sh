#!/usr/bin/env bash
set -euo pipefail

# Self-test of the relay-holds scenario: its option checks, its burst generator, its choice of
# branches, when it takes a step as settled and a burst as running low, the refusals it counts in a
# node's log, and its verdict over strict delivery verdicts of synthetic ledgers. The shared harness
# it uses has its own controls in correctness-harness-self-test.sh. Every check runs without Docker or
# a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'relay-holds self-test failed: %s\n' "$*" >&2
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

grep -Fq 'relay-holds' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits relay-holds'
expect_setup_rejection 'relay-holds runs on three nodes' 'relay-holds requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario relay-holds --image fixture --nodes 1
expect_setup_rejection 'relay-holds takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario relay-holds --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'relay-holds names no symptom nacks' \
    "${chaos_dir}/run-baseline.sh" --scenario relay-holds --image fixture \
    --expect-failure missing-records,nacks

# --- The burst generator -------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        --argjson branches '["a", "b"]' \
        -f "${chaos_dir}/fixtures/generate-relay-holds.jq"
}
for source in acked unacked; do
    { generate "${source}" 0 4; generate "${source}" 4 4; } >"${tmp_dir}/${source}.ndjson"
done
jq -es '
    map(.sequence) == [range(8)]
    and map(.branch_name) == ["a", "b", "a", "b", "a", "b", "a", "b"]
    and all(.source == "acked")
' "${tmp_dir}/acked.ndjson" >/dev/null \
    || fail 'two bursts do not continue the sequences on interleaved branches'
# The scenario's alteration replaces the deduplicator's key event_id with content.
jq -es '(map(.event_id) | unique | length == 16) and (map(.content) | unique | length == 16)' \
    "${tmp_dir}/acked.ndjson" "${tmp_dir}/unacked.ndjson" >/dev/null \
    || fail 'two records share an event id or a content'

# --- The scenario's own rules --------------------------------------------------------------------

# In a subshell, so that nothing the scenario defines meets the other checks. The functions defined
# here stand in for the scenario's own and the harness's, which call them.
# shellcheck disable=SC2329
(
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    # shellcheck disable=SC2034
    artifact_dir="${tmp_dir}/run"
    # shellcheck source=../relay-holds-scenario.sh
    source "${chaos_dir}/relay-holds-scenario.sh"
    recovery_fail() {
        printf '%s: %s\n' "$1" "$2" >&2
        exit 3
    }
    case_dir="${tmp_dir}/run/relay-holds"
    mkdir -p "${case_dir}/relocate"

    grep -Eq "^CREATE PARAMETRIZER chaos_holds_branch .* PARTITIONS ${relay_holds_partitions} " \
        "${chaos_dir}/fixtures/relay-holds.plexus" \
        || fail 'the scenario and its fixture disagree about the number of partitions'

    # Every partition gets as many branches as every other, and neighbours lie in different ones.
    placed_partitions="${relay_holds_partitions}"
    relay_holds_cli() {
        local candidate
        candidate="$(sed -E "s/.*'branch-([0-9]+)'.*/\1/" <<<"$1")"
        printf 'relay: chaos_holds_incoming\npartition: %d\npartition_owner: node-2\n' \
            "$((candidate % placed_partitions))"
    }
    relay_holds_choose_branches "${case_dir}"
    jq -e '. == [range(16) | "branch-\(.)"]' <<<"${relay_holds_branches}" >/dev/null \
        || fail "the branches do not fill the partitions evenly: ${relay_holds_branches}"
    placed_partitions=$((relay_holds_partitions - 1))
    (relay_holds_choose_branches "${case_dir}") 2>"${tmp_dir}/choice.err" \
        && fail 'branches that leave a partition empty were chosen'
    grep -Fq 'do not fill every partition' "${tmp_dir}/choice.err" \
        || fail "an empty partition is not named as the reason: $(<"${tmp_dir}/choice.err")"

    # One observation of the topics, with OUTPUT records in the deduplicator's output of 100 produced.
    observed=''
    relay_holds_observe() {
        printf '%s\n' "${observed}" >>"$1"
    }
    observation() {
        jq -nc --argjson output "$1" --argjson confirmed "$2" \
            '{output: $output, copy: 100, confirmed: $confirmed, delivered: ($output >= 100)}'
    }
    settles_after() {
        local observations=0
        rm -f "${tmp_dir}/settle.ndjson"
        while ((observations < 6)); do
            observations=$((observations + 1))
            relay_holds_settled "${tmp_dir}/settle.ndjson" && break
        done
        printf '%d\n' "${observations}"
    }
    observed="$(observation 100 true)"
    [[ "$(settles_after)" == 1 ]] || fail 'a delivered and confirmed burst has not settled'
    observed="$(observation 99 true)"
    [[ "$(settles_after)" == 4 ]] || fail 'outputs that rest without a lost record settle at another observation than the fourth'
    observed="$(observation 100 false)"
    [[ "$(settles_after)" == 6 ]] || fail 'a burst its source has not confirmed has settled'

    # Of two bursts produced by each source, one is still on its way.
    relay_holds_produced=$((2 * relay_holds_burst_records))
    output_end="${relay_holds_produced}"
    topic_end_offset() {
        printf '%d\n' "${output_end}"
    }
    relay_holds_runs_low && fail 'a whole burst on its way runs low'
    output_end=$((output_end + 1))
    relay_holds_runs_low || fail 'less than a burst on its way does not run low'

    # A run without a symptom counts only when every operation met records on their way.
    exercised() {
        jq -n --argjson met "$1" '{steps: [{operations: [{on_their_way: {acked: 1, unacked: 1}}]},
            {operations: [{on_their_way: $met}]}]}' >"${tmp_dir}/exercised.json"
        relay_holds_exercised "${tmp_dir}/exercised.json"
    }
    exercised '{"acked": 0, "unacked": 3}' || fail 'an operation that met the records of one source does not count'
    exercised '{"acked": 0, "unacked": 0}' && fail 'an operation that met no record on its way counts'

    # What a node logs when it refuses a batch, one line of each kind, beside the reports of the same
    # refusals that every node with a session repeats.
    cat >"${tmp_dir}/refusals.log" <<'LOG'
2026-12-22T19:48:50.770473Z  WARN nervix_server::runtime::message_error: runtime node failed a batch domain="chaos_holds" node_kind="ingestor" node="chaos_holds_acked" error_class="internal" reason=failed to forward output to relay 'chaos_holds_incoming': relay owner buffer is unavailable
2026-12-22T19:48:50.771002Z  WARN nervix_server::application::session_service: server error reported to sessions error=ingestor 'chaos_holds_acked' batch failure in domain 'chaos_holds': failed to forward output to relay 'chaos_holds_incoming': relay owner buffer is unavailable kind=Runtime error_class="internal" node_kind="ingestor" node="chaos_holds_acked"
2026-12-22T19:51:31.905785Z  WARN nervix_server::runtime::relay_boundary::owner_delivery: failed to admit relay batch on its owner domain="chaos_holds" relay="chaos_holds_incoming" scope=branch cec1006b target_node=node-2 error=relay branch delivery 55 to node 'node-2' was evicted before admission: node 'node-2' cancelled relay delivery 55 before admission
2026-12-22T19:51:31.907649Z  WARN nervix_server::runtime::message_error: runtime node failed a batch domain="chaos_holds" node_kind="ingestor" node="chaos_holds_unacked" error_class="internal" reason=failed to forward output to relay 'chaos_holds_incoming': a delivery to another node was not admitted: relay branch delivery 55 to node 'node-2' was evicted before admission
2026-12-22T19:51:31.907702Z  WARN nervix_server::runtime::message_error: runtime node failed a batch domain="chaos_holds" node_kind="ingestor" node="chaos_holds_acked" error_class="internal" reason=failed to forward output to relay 'chaos_holds_incoming': relay channel was retired
2026-12-22T19:51:31.907981Z  WARN nervix_server::application::session_service: server error reported to sessions error=ingestor 'chaos_holds_acked' batch failure in domain 'chaos_holds': failed to forward output to relay 'chaos_holds_incoming': relay channel was retired kind=Runtime error_class="internal" node_kind="ingestor" node="chaos_holds_acked"
2026-12-22T19:53:07.699578Z  WARN nervix_server::application::interconnect_relay: failed to process remote relay payload error=failed to dispatch remote relay 'chaos_holds_incoming' in domain 'chaos_holds': the local relay boundary rejected the batch
2026-12-22T19:53:07.701000Z  WARN nervix_server::application::session_service: server error reported to sessions error=ingestor ACK chain failed for ingestor 'chaos_holds_acked' in domain 'chaos_holds': relay partition routing changed before owner fan-out kind=Runtime
LOG
    # shellcheck disable=SC2034
    node_hosts=(nervix-1 nervix-2)
    owned_service_container() {
        printf '%s\n' "$1"
    }
    # Stands for docker logs, whose last argument is the container.
    run_bounded() {
        if [[ "${*: -1}" == nervix-1 ]]; then cat "${tmp_dir}/refusals.log"; fi
    }
    epoch_ms() {
        printf '120\n'
    }
    relay_holds_produced=1000
    relay_holds_record_operation "${case_dir}/relocate" relocate-away 100 1000
    relay_holds_record_step "${case_dir}" relocate 2026-12-22T19:48:00Z 500
    jq -e '
        .step == "relocate" and .first_sequence == 500 and .end_sequence == 1000
        and .operations == [{operation: "relocate-away", requested_ms: 100, answered_ms: 120, end_sequence: 1000}]
        and (.refusals | keys)
            == ["channel_retired", "delivery_evicted", "owner_fan_out", "owner_moved", "routed_delivery"]
        and all(.refusals[]; . == {"nervix-1": 1, "nervix-2": 0})
    ' "${case_dir}/steps.ndjson" >/dev/null \
        || fail "the refusals of a step are not counted once each on the node that logged them: $(<"${case_dir}/steps.ndjson")"
    exit 0
) || exit 1

# --- The verdict ---------------------------------------------------------------------------------

# Two steps of four records from each source, each with one operation, and when the output took each
# record: the first operation had two acknowledged records and one other on their way, the second only
# acknowledged ones.
cat >"${tmp_dir}/steps.ndjson" <<'STEPS'
{"step":"relocate","first_sequence":0,"end_sequence":4,"operations":[{"operation":"relocate-away","requested_ms":100,"end_sequence":4}]}
{"step":"drain","first_sequence":4,"end_sequence":8,"operations":[{"operation":"drain-node","requested_ms":200,"end_sequence":7}]}
STEPS
jq -nc '
    def times($source; $at): $at | to_entries[] | {at_ms: .value, source: $source, sequence: .key};
    times("acked"; [50, 90, 110, 120, 150, 210, 220, 230]),
    times("unacked"; [60, 70, 80, 130, 160, 170, 180, 240])
' >"${tmp_dir}/times.ndjson"

# The strict delivery verdict of the records OUTPUT holds, as LABEL.
judge() {
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "$2" --result "${tmp_dir}/$1.json" \
        --source "acked=${tmp_dir}/acked.ndjson" --source "unacked=${tmp_dir}/unacked.ndjson" \
        >"${tmp_dir}/$1.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the records of $2 could not be judged: $(<"${tmp_dir}/$1.txt")"
}
verdict() {
    jq -n --slurpfile output "${tmp_dir}/output.json" --slurpfile copy "${tmp_dir}/copy.json" \
        --slurpfile steps "${tmp_dir}/steps.ndjson" --slurpfile delivered "${tmp_dir}/times.ndjson" \
        -f "${chaos_dir}/verify-relay-holds.jq"
}

cat "${tmp_dir}/acked.ndjson" "${tmp_dir}/unacked.ndjson" >"${tmp_dir}/exact.ndjson"
judge output "${tmp_dir}/exact.ndjson"
judge copy "${tmp_dir}/exact.ndjson"
verdict | jq -e '
    .verdict == "pass" and .symptoms == []
    and (.steps | map(.operations[0].on_their_way)) == [{acked: 2, unacked: 1}, {acked: 2, unacked: 0}]
    and all(.steps[]; [.missing[], .repeated[]] | all(. == {}))
' >/dev/null || fail "two exact outputs do not pass: $(verdict)"

# A refused batch of each source during the first step: one record is lost before both readers, and the
# source with acknowledgements sends two others again to the reader that publishes what it reads.
jq -c 'select(.source != "unacked" or .sequence != 2)' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/lost.ndjson"
{ cat "${tmp_dir}/lost.ndjson"; head -n 2 "${tmp_dir}/acked.ndjson"; } >"${tmp_dir}/lost-and-repeated.ndjson"
judge output "${tmp_dir}/lost.ndjson"
judge copy "${tmp_dir}/lost-and-repeated.ndjson"
verdict | jq -e '
    .verdict == "fail"
    and (.symptoms | map(.name)) == ["duplicate-records", "missing-records"]
    and (.symptoms[0].deliveries | keys) == ["chaos_holds_copy"]
    and (.symptoms[1].deliveries | keys) == ["chaos_holds_copy", "chaos_holds_output"]
    and .steps[0].missing == {chaos_holds_output: {unacked: 1}, chaos_holds_copy: {unacked: 1}}
    and .steps[0].repeated == {chaos_holds_output: {}, chaos_holds_copy: {acked: 2}}
    and all(.steps[1] | .missing[], .repeated[]; . == {})
' >/dev/null || fail "a lost and two repeated records are not named and given to their step: $(verdict)"

# What the counters and the observers report belongs to the whole graph and keeps its count.
judge copy "${tmp_dir}/exact.ndjson"
judge output "${tmp_dir}/exact.ndjson"
jq '.verdict = "fail" | .symptoms = [{name: "error-events", count: 3, distinct: 2}]' "${tmp_dir}/output.json" \
    >"${tmp_dir}/reported.json"
mv "${tmp_dir}/reported.json" "${tmp_dir}/output.json"
verdict | jq -e '.verdict == "fail" and .symptoms == [{name: "error-events", count: 3}]' >/dev/null \
    || fail "an error event is not a symptom of the whole graph: $(verdict)"

printf 'relay-holds self-test passed\n'
