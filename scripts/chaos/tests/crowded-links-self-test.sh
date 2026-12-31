#!/usr/bin/env bash
set -euo pipefail

# Self-test of the crowded-links scenario: its option checks, the graph it installs and where each part
# runs, and its strict verdict over synthetic client ledgers. The client program has its own controls
# in test_crowded_links.py. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'crowded-links self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "${chaos_dir}/run-baseline.sh" --scenario crowded-links --image fixture --binding-image fixture "$@" \
        >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'crowded-links' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits crowded-links'
expect_setup_rejection 'crowded-links needs a crowded server, a crowd and a client on three nodes' \
    'crowded-links requires --nodes 3' --nodes 1
expect_setup_rejection 'crowded-links takes no fault' '--fault applies only to' --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'crowded-links names no symptom lost-records' --expect-failure lost-confirmations,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/traffic"
# shellcheck source=../crowded-links-scenario.sh
source "${chaos_dir}/crowded-links-scenario.sh"

# --- The graph and its placement ------------------------------------------------------------------

grep -Fq 'write_small_data_settings 3 8MiB 1536KiB 1536KiB 768KiB 1MiB 32KiB' "${chaos_dir}/run-baseline.sh" \
    || fail 'the deployment does not size node-3 Data to 8 MiB through node-launch.sh'
# Captured verbatim from nervix-3 after a crowded-links run (PR #2151 release image).
cat >"${tmp_dir}/small-metrics.txt" <<'EOF'
# HELP nervix_data_limit_bytes Data: the limit on the node's total for every request without an extra.
# TYPE nervix_data_limit_bytes gauge
nervix_data_limit_bytes 8388608
# HELP nervix_data_requests_waiting Requests of one kind waiting for room in the node's total now, holding nothing.
# TYPE nervix_data_requests_waiting gauge
nervix_data_requests_waiting{kind="arriving"} 0
nervix_data_requests_waiting{kind="completion"} 0
nervix_data_requests_waiting{kind="emitting"} 0
nervix_data_requests_waiting{kind="quiesce"} 0
nervix_data_requests_waiting{kind="source"} 0
nervix_data_requests_waiting{kind="transfer"} 0
# HELP nervix_data_waits_total Requests of one kind granted room in the node's total after waiting for it.
# TYPE nervix_data_waits_total counter
nervix_data_waits_total{kind="arriving"} 60
nervix_data_waits_total{kind="completion"} 0
nervix_data_waits_total{kind="emitting"} 0
nervix_data_waits_total{kind="quiesce"} 0
nervix_data_waits_total{kind="source"} 56
nervix_data_waits_total{kind="transfer"} 0
# HELP nervix_held_memory_bytes Bytes this node's graphs hold, in motion and at rest, with every buffer that batches share counted once.
# TYPE nervix_held_memory_bytes gauge
nervix_held_memory_bytes 1584
# HELP nervix_interconnect_relay_grant_refusals_total Relay grants refused, by direction and reason: inbound grants this node refused its peers, and outbound refusals its peers answered this node's deliveries with.
# TYPE nervix_interconnect_relay_grant_refusals_total counter
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="admission_active"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_busy"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_unopened"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="content_conflict"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="foreign_registrar"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="memory"} 12
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="missing_admission"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="out_of_order"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="queue_item"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="receive_bounds"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="row_descriptions"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="sender_epoch"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="terminal_outcome"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="admission_active"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="channel_busy"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="channel_unopened"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="content_conflict"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="foreign_registrar"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="memory"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="missing_admission"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="out_of_order"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="queue_item"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="receive_bounds"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="row_descriptions"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="sender_epoch"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="terminal_outcome"} 0
EOF
small_mem="$(crowded_links_memory "${tmp_dir}/small-metrics.txt")"
jq -e '. == {data_limit: 8388608, held: 1584, waiting: 0, waits: 60, refused: 12}' <<<"${small_mem}" >/dev/null \
    || fail "the crowded server memory is misread as ${small_mem}"
crowded_links_small "${small_mem}" || fail 'a server with 8 MiB Data does not count as small'
! crowded_links_small '{"data_limit": 67108864}' || fail 'a server with 64 MiB Data counts as small'
! crowded_links_small '{"data_limit": 0}' || fail 'a server with no Data limit counts as small'
# One space between any two words, so the paths read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${chaos_dir}/fixtures/crowded-links.plexus")"
crowded_links_plan >"${tmp_dir}/plan.txt"
[[ "$(grep -Eo 'CREATE (RELAY|CLIENT PRODUCER INGESTOR|CLIENT CONSUMER EMITTER) ' <<<"${graph_words}" | wc -l)" \
    == "$(wc -l <"${tmp_dir}/plan.txt")" ]] || fail 'the plan does not place every entity of the graph'
planned_on() {
    grep -Fxq "$1 $2" "${tmp_dir}/plan.txt" || fail "$1 does not run on $2"
}
for ((path = 1; path <= crowded_links_paths; path++)); do
    grep -Fq "INGESTOR links_in_${path} FROM" <<<"${graph_words}" \
        && grep -Eq "INGESTOR links_in_${path} [^;]* TO links_relay_${path} INHERIT ALL" <<<"${graph_words}" \
        && grep -Eq "EMITTER links_out_${path} FROM links_relay_${path} ATTACHED [^;]* ACK TIMEOUT 1m [^;]* BATCH MAX MESSAGES 1 " \
            <<<"${graph_words}" || fail "path ${path} does not deliver its records one by one"
    planned_on "INGESTOR links_in_${path}" node-3
    planned_on "RELAY links_relay_${path}" node-3
    planned_on "EMITTER links_out_${path}" node-3
done
crowd_emitter="$(grep -o 'EMITTER links_crowd_out FROM .* ATTACHED ' <<<"${graph_words}")"
for ((relay = 1; relay <= crowded_links_crowd; relay++)); do
    grep -Fq "RELAY links_crowd_relay_${relay} SCHEMA links_record UNPARAMETRIZED CAPACITY 1;" <<<"${graph_words}" \
        && grep -Eq "INGESTOR links_crowd_in_${relay} [^;]* TO links_crowd_relay_${relay} INHERIT ALL" <<<"${graph_words}" \
        || fail "relay ${relay} of the crowd does not hold one batch of its own source"
    grep -Eq " links_crowd_relay_${relay}[, ]" <<<"${crowd_emitter}" \
        || fail "the crowd's emitter does not read relay ${relay}"
    planned_on "INGESTOR links_crowd_in_${relay}" node-2
    planned_on "RELAY links_crowd_relay_${relay}" node-3
done
planned_on 'EMITTER links_crowd_out' node-3

# --- The verdict ---------------------------------------------------------------------------------

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
# The ledger of a client that lost nothing: a held record confirmed quickly (Transfer keeps moving
# while arriving batches wait) and one submitted while Data was crowded and answered after five
# seconds, plus one record of the crowd.
jq -nc '
    def record($id): {event_id: $id, branch_name: "path", sequence: 0, content: "1 bytes sha256:0"};
    ({kind: "submitted", source: "observed", record: record("held")},
     {kind: "delivered", source: "observed", at_ms: 100, identity: "01", record: record("held")},
     {kind: "submitted", source: "crowd", record: record("crowd")},
     {kind: "delivered", source: "crowd", at_ms: 200, identity: "02", record: record("crowd")},
     {kind: "memory", phase: "filling", at_ms: 900, data_limit: 8, held: 1, waiting: 0, waits: 0, refused: 0},
     (range(4) | {kind: "memory", phase: "pressing", at_ms: (1000 + 250 * .), data_limit: 8, held: 5, waiting: 2, waits: 3, refused: 1}),
     {kind: "submitted", source: "observed", record: record("pressed")},
     {kind: "pressed", started_ms: 1000, released_ms: 6000},
     {kind: "confirmation", source: "observed", event_ids: ["held"], sent_ms: 1100, answered_ms: 1103, answer: "confirmed"},
     {kind: "delivered", source: "observed", at_ms: 6100, identity: "03", record: record("pressed")},
     {kind: "confirmation", source: "observed", event_ids: ["pressed"], sent_ms: 6100, answered_ms: 6101, answer: "confirmed"},
     {kind: "confirmation", source: "crowd", event_ids: ["crowd"], sent_ms: 6000, answered_ms: 6001, answer: "confirmed"},
     {kind: "submission", source: "observed", event_ids: ["held"], sent_ms: 50, answered_ms: 55, answer: "completed"},
     {kind: "submission", source: "crowd", event_ids: ["crowd"], sent_ms: 150, answered_ms: 6001, answer: "completed"},
     {kind: "submission", source: "observed", event_ids: ["pressed"], sent_ms: 1100, answered_ms: 6101, answer: "completed"},
     {kind: "finished", at_ms: 12000})' >"${tmp_dir}/healthy.ndjson"

# Judges the healthy ledger after the jq EDIT of its events.
judged() {
    jq -c -s "$1 | .[]" "${tmp_dir}/healthy.ndjson" >"${case_dir}/client.ndjson"
    crowded_links_judge "${case_dir}" 2>"${tmp_dir}/judge.stderr"
}
shows() {
    jq -e "$1" "${case_dir}/verdict.json" >/dev/null
}

judged '.' || fail 'the ledger of a healthy run cannot be judged'
shows '.verdict == "pass" and .symptoms == [] and .press.exercised and .confirmations == 3 and .submissions == 3
    and .press.memory == {data_limit: 8, observations: 4, full: 4, waits: 3, refused: 1}
    and .press.confirmations == {sent: 1, answered: 1, longest_ms: 3}
    and .press.submissions == {sent: 1, answered: 1, longest_ms: 5001}' \
    || fail "a run that lost nothing does not pass: $(cat "${case_dir}/verdict.json")"

# The defect: node-3 forgets a confirmation while it waits for memory. Its emitter gives the consumer
# up when the ACK TIMEOUT has passed, and hands the record out again.
judged 'map(if .kind == "confirmation" and .event_ids == ["held"] then .answered_ms = 60100 | .answer = "consumer_ended" else . end)
    + [.[] | select(.kind == "delivered" and .record.event_id == "held") | .at_ms = 60200]' \
    || fail 'the ledger of a lost confirmation cannot be judged'
shows '.verdict == "fail" and (.symptoms | map(.name)) == ["lost-confirmations", "duplicate-records"]
    and .symptoms[0].by_answer == [{answer: "consumer_ended", count: 1}] and .press.exercised' \
    || fail 'a lost confirmation and the repeated record are not named as their own symptoms'

# It forgets a batch instead: the client never learns what became of it.
judged 'map(select((.kind == "delivered" and .record.event_id == "pressed" | not)
                   and (.kind == "confirmation" and .event_ids == ["pressed"] | not))
        | if .kind == "submission" and .event_ids == ["pressed"] then .answered_ms = 121100 | .answer = null else . end)' \
    || fail 'the ledger of a lost batch cannot be judged'
shows '.verdict == "fail" and (.symptoms | map(.name)) == ["lost-submissions", "missing-records"]
    and .press.submissions == {sent: 1, answered: 0, longest_ms: 120000} and .press.exercised' \
    || fail 'a lost batch is not named as its own symptom'

judged 'map(if .kind == "delivered" and .record.event_id == "crowd" then .record.content = "1 bytes sha256:1" else . end)' \
    && shows '(.symptoms | map(.name)) == ["changed-records"]' || fail 'a changed record of the crowd goes unnoticed'

judged 'map(if .phase == "pressing" and .at_ms > 1000 then .held = 5 | .waiting = 0 else . end)' \
    && shows '.verdict == "pass" and (.press.exercised | not)' \
    || fail 'a run whose memory was hardly crowded counts as pressed'
judged 'map(if .kind == "submission" and .sent_ms == 1100 then .answered_ms = 3000 else . end)' \
    && shows '.verdict == "pass" and (.press.exercised | not)' \
    || fail 'a run in which no submission waited across a heartbeat counts as pressed'
judged 'map(if .kind == "confirmation" and .sent_ms == 1100 then .sent_ms = 50 | .answered_ms = 53 else . end)' \
    && shows '.verdict == "pass" and (.press.exercised | not)' \
    || fail 'a run that sent no confirmation during the press counts as pressed'
for kind in pressed finished; do
    ! judged "map(select(.kind != \"${kind}\"))" || fail "a ledger without its ${kind} event is judged"
done

printf 'crowded-links self-test passed\n'
