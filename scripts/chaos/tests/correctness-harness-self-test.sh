#!/usr/bin/env bash
set -euo pipefail

# Self-test of the shared harness of correctness reproductions: the expected-failure option's rules;
# the burst load's record keeping and ledger reconstruction (burst-load.sh); the negative-outcome
# counters (negative-outcomes.sh); the strict verdict over several sources with its counter and
# error-event inputs (verify-strict-delivery.sh); and the judgement of an expected failure
# (expected-failure.sh). Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'correctness harness self-test failed: %s\n' "$*" >&2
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

# Runs COMMAND..., which must exit STATUS.
expect_status() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/status.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] \
        || fail "${case_name} returned ${status}, expected ${expected}: $(cat "${tmp_dir}/status.out")"
}

# --- The expected-failure option -----------------------------------------------------------------

expect_setup_rejection 'an expected failure needs a scenario that names symptoms' \
    '--expect-failure applies only to a scenario whose verdict names symptoms' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --expect-failure missing-records
expect_setup_rejection 'an expected failure lists no empty symptom' '--expect-failure lists an empty symptom' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --expect-failure missing-records,,error-events

# --- The burst load ------------------------------------------------------------------------------

# Two payloads of a burst: a JSON array of eight records, which an ingestor's codec unfolds, and one
# record of its own.
jq -nc '[range(0; 8) as $sequence | {event_id: "run-\($sequence)", sequence: $sequence}]' >"${tmp_dir}/payloads.ndjson"
jq -nc '{event_id: "run-8", sequence: 8}' >>"${tmp_dir}/payloads.ndjson"
jq -nc '{event_id: "run-9", sequence: 9}' | jq -sc . >>"${tmp_dir}/payloads.ndjson"

# Stand-ins for the controller: a topic whose end offset advances by what the stand-in kcat produced,
# and a kcat that produces, or consumes back, the stand-in topic.
artifact_dir="${tmp_dir}/run"
mkdir -p "${artifact_dir}/traffic" "${artifact_dir}/fixtures"
printf '{"loads":[]}\n' >"${artifact_dir}/manifest.json"
topic_file="${tmp_dir}/topic.ndjson"
: >"${topic_file}"
kcat_takes=all
topic_end_offset() { wc -l <"${topic_file}" | tr -d ' '; }
epoch_ms() { printf '1000\n'; }
update_manifest() {
    local filter="$1"
    shift
    jq "$@" "${filter}" "${artifact_dir}/manifest.json" >"${artifact_dir}/manifest.json.tmp"
    mv "${artifact_dir}/manifest.json.tmp" "${artifact_dir}/manifest.json"
}
kcat() {
    if [[ " $* " == *" -P "* ]]; then
        if [[ "${kcat_takes}" == all ]]; then
            cat >>"${topic_file}"
        else
            head -n 1 >>"${topic_file}"
            return 1
        fi
    else
        cat "${topic_file}"
    fi
}
# shellcheck source=../burst-load.sh
source "${chaos_dir}/burst-load.sh"
burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" || fail 'a whole burst was refused'
jq -e '.loads == [{service: "stand-in", topic: "chaos_stand_in", shape: "burst",
                   bursts: "traffic/stand-in-bursts.ndjson"}]' "${artifact_dir}/manifest.json" >/dev/null \
    || fail 'the first burst did not declare a load of shape burst'
jq -e -s 'length == 1 and .[0].payloads == 3 and .[0].records == 10 and .[0].offset_before == 0
          and .[0].offset_after == 3 and .[0].producer_exit == 0' \
    "${artifact_dir}/traffic/stand-in-bursts.ndjson" >/dev/null || fail 'the burst record is wrong'
burst_load_accepted stand-in chaos_stand_in "${tmp_dir}/accepted.ndjson" || fail 'the accepted ledger was refused'
jq -e -s 'length == 10 and map(.sequence) == [range(0; 10)]' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the accepted ledger did not unfold every payload in order'
kcat_takes=one
status=0
burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" 2>"${tmp_dir}/burst.err" || status=$?
[[ "${status}" -eq 1 ]] || fail 'a burst whose producer failed was accepted'
jq -e -s 'length == 2 and .[1].burst == 2 and .[1].producer_exit == 1' \
    "${artifact_dir}/traffic/stand-in-bursts.ndjson" >/dev/null || fail 'the failed burst was not recorded'
jq -e '.loads | length == 1' "${artifact_dir}/manifest.json" >/dev/null || fail 'a second burst declared the load again'
# A one-by-one burst runs its loop in one container. The stand-in runs that loop here, with a kcat that
# notes each call, so the burst has to make one call for each payload and keep their order.
compose() {
    [[ "$1" == run && " $* " == *" --entrypoint /bin/sh kcat -c "* ]] || return 1
    while [[ "$1" != -c ]]; do shift; done
    local loop="$2"
    shift 3
    printf '#!/bin/sh\ncat >>"%s"\necho call >>"%s"\n' "${topic_file}" "${tmp_dir}/kcat-calls" >"${tmp_dir}/bin/kcat"
    chmod +x "${tmp_dir}/bin/kcat"
    PATH="${tmp_dir}/bin:${PATH}" sh -c "${loop}" producer "$@"
}
mkdir -p "${tmp_dir}/bin"
: >"${topic_file}"
burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" one-by-one || fail 'a one-by-one burst was refused'
[[ "$(wc -l <"${tmp_dir}/kcat-calls")" -eq 3 ]] || fail 'a one-by-one burst did not produce each payload with a call of its own'
cmp -s "${tmp_dir}/payloads.ndjson" "${topic_file}" || fail 'a one-by-one burst changed its payloads or their order'
jq -e -s '.[2].arrival == "one-by-one" and .[0].arrival == "at-once" and .[2].producer_exit == 0' \
    "${artifact_dir}/traffic/stand-in-bursts.ndjson" >/dev/null || fail 'a burst does not record how its payloads arrived'
# A held burst starts its producer at once and sends nothing until the scenario releases it. The
# stand-in's kcat now takes a whole call, and the producer says that it is up before it reads.
overall_deadline=$((SECONDS + 60))
: >"${topic_file}"
rm -f "${tmp_dir}/kcat-calls"
! burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" held 2>/dev/null \
    || fail 'a held burst that nothing can release was accepted'
! burst_load_holds stand-in || fail 'a burst that has not begun holds its payloads'
burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" held "${tmp_dir}/release" &
held="$!"
for ((try = 0; try < 200; try++)); do
    ! burst_load_holds stand-in || break
    sleep 0.05
done
burst_load_holds stand-in || fail 'a held burst does not say that its producer is up'
[[ ! -s "${topic_file}" ]] || fail 'a held burst sent payloads before its release'
: >"${tmp_dir}/release"
wait "${held}" || fail 'a released burst was refused'
[[ "$(wc -l <"${tmp_dir}/kcat-calls")" -eq 1 ]] || fail 'a held burst did not send its payloads with one call'
cmp -s "${tmp_dir}/payloads.ndjson" "${topic_file}" || fail 'a held burst changed its payloads or their order'
jq -e -s 'length == 4 and .[3].arrival == "held" and .[3].burst == 4 and .[3].producer_exit == 0' \
    "${artifact_dir}/traffic/stand-in-bursts.ndjson" >/dev/null || fail 'a held burst was not recorded'
! burst_load_holds stand-in || fail 'a burst that ended still holds its payloads'
# The run's end releases the producer without payloads, so the burst fails instead of waiting on.
overall_deadline="${SECONDS}"
! burst_load_produce stand-in chaos_stand_in "${tmp_dir}/payloads.ndjson" held "${tmp_dir}/never" 2>/dev/null \
    || fail 'a held burst outlasted its run'
# A topic is read whole or not at all.
burst_load_read_topic chaos_stand_in "${tmp_dir}/read.ndjson" || fail 'a whole topic was refused'
cmp -s "${topic_file}" "${tmp_dir}/read.ndjson" || fail 'a topic was read otherwise than it holds'
# What the broker's tool says of a group: the offset it committed, "-" for a reader that committed
# nothing yet, and one of two sentences for a group without readers that never committed. A tool that
# failed or said anything else tells nothing about the group.
broker_offset_query() {
    printf '%s\n' "${group_answer}"
    return "${group_status}"
}
group_status=0
group_rows() {
    printf '\nGROUP  TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID\n'
    printf 'readers  another  0  7  9  2  -  -  -\n'
    printf 'readers  chaos_stand_in  1  5  9  4  -  -  -\n'
    printf 'readers  chaos_stand_in  0  %s  9  -  -  -  -\n' "$1"
}
committed_as() {
    local expected="$1"
    local committed
    committed="$(burst_load_committed readers chaos_stand_in)" || fail "the position of a group was refused: ${group_answer}"
    [[ "${committed}" == "${expected}" ]] || fail "a group that committed ${expected} was read as ${committed}: ${group_answer}"
}
group_answer="$(group_rows 3)"
committed_as 3
group_answer="Consumer group 'readers' has no active members.$(group_rows 9)"
committed_as 9
group_answer="$(group_rows -)"
committed_as -1
group_answer=$'\nConsumer group \'readers\' has no active members.'
committed_as -1
group_answer=$'\nError: Consumer group \'readers\' does not exist.'
committed_as -1
for group_answer in '' "Error: Consumer group 'others' does not exist." 'Error: Executing consumer group command failed due to a timeout'; do
    ! burst_load_committed readers chaos_stand_in >/dev/null || fail "an answer that says nothing of the group was read: ${group_answer}"
done
group_answer="$(group_rows 3)"
group_status=1
! burst_load_committed readers chaos_stand_in >/dev/null || fail 'the position of a failed query was read'
unset -f kcat compose topic_end_offset epoch_ms update_manifest broker_offset_query

# --- The negative-outcome counters ---------------------------------------------------------------

outcomes="${chaos_dir}/negative-outcomes.sh"
metrics_series() {
    local outcome_failed="$1" shutdown="$2" unconfirmed="$3" unsent="$4"
    local ingestor
    for ingestor in stand_in_acked stand_in_unacked; do
        local labels="connector=\"KAFKA\",domain=\"stand_in\",entity=\"TOPIC\",ingestor=\"${ingestor}\",instance=\"0\""
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="acknowledged",physical_node_id="node-1"} 9\n' "${labels}"
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed",physical_node_id="node-1"} %s\n' "${labels}" "${outcome_failed}"
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="timed_out",physical_node_id="node-1"} 0\n' "${labels}"
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="shutdown",physical_node_id="node-1"} %s\n' "${labels}" "${shutdown}"
        printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject",outcome="succeeded",physical_node_id="node-1"} 0\n' "${labels}"
        printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="acknowledge",outcome="succeeded",physical_node_id="node-1"} 4\n' "${labels}"
        printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s,physical_node_id="node-1"} %s\n' "${labels}" "${unconfirmed}"
        # Another domain's ingestor of the same name never counts.
        printf 'nervix_ingestor_ack_outcomes_total{connector="KAFKA",domain="other",entity="TOPIC",ingestor="%s",instance="0",outcome="failed",physical_node_id="node-1"} 7\n' "${ingestor}"
    done
    local emitter_labels='connector="KAFKA",domain="stand_in",emitter="stand_in_emitter",entity="TOPIC",instance="-",physical_node_id="node-2"'
    printf 'nervix_emitter_records_failed_total{%s} 0\n' "${emitter_labels}"
    printf 'nervix_emitter_unsent_records_total{%s} %s\n' "${emitter_labels}" "${unsent}"
    printf 'nervix_emitter_records_rejected_total{%s,code="external"} 0\n' "${emitter_labels}"
    # An emitter whose name extends the selected one's never counts.
    printf 'nervix_emitter_unsent_records_total{connector="KAFKA",domain="stand_in",emitter="stand_in_emitter_extra",entity="TOPIC",instance="-",physical_node_id="node-2"} 5\n'
}
snapshot() {
    local output="$1"
    shift
    "${outcomes}" snapshot --domain stand_in --ingestor stand_in_acked --ingestor stand_in_unacked \
        --emitter stand_in_emitter --output "${output}" "$@"
}
printf '# HELP nervix_build_info a unit not yet started has no counters\nnervix_build_info{version="x"} 1\n' \
    >"${tmp_dir}/metrics-before.txt"
metrics_series 0 0 0 0 >"${tmp_dir}/metrics-clean.txt"
metrics_series 0 1 1 0 >"${tmp_dir}/metrics-cut.txt"
metrics_series 2 0 0 3 >"${tmp_dir}/metrics-failed.txt"
snapshot "${tmp_dir}/outcomes-before.json" "${tmp_dir}/metrics-before.txt"
snapshot "${tmp_dir}/outcomes-clean.json" "${tmp_dir}/metrics-clean.txt"
snapshot "${tmp_dir}/outcomes-cut.json" "${tmp_dir}/metrics-cut.txt"
snapshot "${tmp_dir}/outcomes-failed.json" "${tmp_dir}/metrics-failed.txt"
jq -e '.ingestors.stand_in_acked.ack_failed == {value: 0, series: 0}' "${tmp_dir}/outcomes-before.json" >/dev/null \
    || fail 'a counter that does not exist yet did not read as no series and zero'
jq -e '.ingestors.stand_in_acked.ack_failed == {value: 0, series: 1}
       and .ingestors.stand_in_acked.transport_rejections == {value: 0, series: 1}
       and .emitters.stand_in_emitter.records_unsent == {value: 0, series: 1}' \
    "${tmp_dir}/outcomes-clean.json" >/dev/null || fail 'the snapshot read another domain or entity'
expect_status 'unchanged counters pass' 0 "${outcomes}" compare --before "${tmp_dir}/outcomes-before.json" \
    --after "${tmp_dir}/outcomes-clean.json" --output "${tmp_dir}/compare.json"
expect_status 'a stop that ended waits fails' 1 "${outcomes}" compare --before "${tmp_dir}/outcomes-before.json" \
    --after "${tmp_dir}/outcomes-cut.json" --output "${tmp_dir}/compare.json"
jq -e '.negative_acknowledgements == 4 and .emitter_failures == 0
       and ([.increases[].counter] | unique == ["ack_shutdown", "unconfirmed_stop_positions"])' \
    "${tmp_dir}/compare.json" >/dev/null || fail 'the ended waits were not counted as negative acknowledgements'
expect_status 'failed trees and unsent records fail' 1 "${outcomes}" compare --before "${tmp_dir}/outcomes-clean.json" \
    --after "${tmp_dir}/outcomes-failed.json" --output "${tmp_dir}/compare.json"
jq -e '.negative_acknowledgements == 4 and .emitter_failures == 3' "${tmp_dir}/compare.json" >/dev/null \
    || fail 'failed trees and unsent records were not both counted'
expect_status 'a counter that went back cannot be judged' 2 "${outcomes}" compare \
    --before "${tmp_dir}/outcomes-cut.json" --after "${tmp_dir}/outcomes-clean.json" --output "${tmp_dir}/compare.json"
expect_status 'a counter missing after the run cannot be judged' 2 "${outcomes}" compare \
    --before "${tmp_dir}/outcomes-before.json" --after "${tmp_dir}/outcomes-before.json" --output "${tmp_dir}/compare.json"
printf 'nervix_ingestor_ack_outcomes_total{domain="stand_in",ingestor="stand_in_acked",outcome="failed"} lots\n' \
    >"${tmp_dir}/metrics-unreadable.txt"
expect_status 'an unreadable counter value is refused' 2 snapshot "${tmp_dir}/outcomes-unreadable.json" \
    "${tmp_dir}/metrics-unreadable.txt"

# --- The strict verdict --------------------------------------------------------------------------

strict="${chaos_dir}/verify-strict-delivery.sh"
record() {
    jq -nc --arg source "$1" --argjson sequence "$2" \
        '{event_id: ("run-\($source)-\($sequence)"), source: $source, lane: "deliver",
          branch_name: (if $sequence % 2 == 0 then "alpha" else "beta" end), sequence: $sequence,
          content: ("payload-\($sequence)")}'
}
for source in acked unacked; do
    for sequence in 0 1 2 3; do
        record "${source}" "${sequence}"
    done >"${tmp_dir}/accepted-${source}.ndjson"
done
cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/output-exact.ndjson"
# The observers attached at 100 and 110 and the window runs from 200 to 900.
for host in nervix-1 nervix-2; do
    {
        printf '100 created subscription '"'"'events_1'"'"' in domain '"'"'chaos_observer'"'"'\n'
        printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n'
    } >"${tmp_dir}/events-${host}.log"
done
cp "${tmp_dir}/events-nervix-1.log" "${tmp_dir}/quiet-nervix-1.log"
cp "${tmp_dir}/events-nervix-2.log" "${tmp_dir}/quiet-nervix-2.log"
printf '{"start_ns": 200, "end_ns": 900}\n' >"${tmp_dir}/window.json"
strict_verdict() {
    local output="$1"
    shift
    "${strict}" --output "${output}" --result "${tmp_dir}/strict.json" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" "$@"
}
events_inputs() {
    printf '%s\n' --events-window "${tmp_dir}/window.json" --events "${tmp_dir}/$1-nervix-1.log" \
        --events "${tmp_dir}/$1-nervix-2.log"
}
mapfile -t quiet < <(events_inputs quiet)
expect_status 'every record exactly once passes' 0 strict_verdict "${tmp_dir}/output-exact.ndjson" \
    --negative-outcomes "${tmp_dir}/outcomes-before.json" "${tmp_dir}/outcomes-clean.json" "${quiet[@]}"
jq -e '.verdict == "pass" and .symptoms == [] and .error_events.complete and .error_events.count == 0' \
    "${tmp_dir}/strict.json" >/dev/null || fail 'the exact delivery did not pass cleanly'

expect_symptom() {
    local case_name="$1"
    local symptom="$2"
    local check="$3"
    shift 3
    expect_status "${case_name}" 1 strict_verdict "$@"
    jq -e --arg symptom "${symptom}" "any(.symptoms[]; .name == \$symptom and (${check}))" \
        "${tmp_dir}/strict.json" >/dev/null \
        || fail "${case_name} did not name ${symptom}: $(jq -c '.symptoms' "${tmp_dir}/strict.json")"
}
# The acknowledged source sent two records again after a restart: replay duplicates are refused.
{ cat "${tmp_dir}/output-exact.ndjson"; record acked 1; record acked 2; } >"${tmp_dir}/output-replayed.ndjson"
expect_symptom 'replay duplicates fail' duplicate-records '.sources == [{source: "acked", count: 2}]' \
    "${tmp_dir}/output-replayed.ndjson"
grep -v '"run-unacked-3"' "${tmp_dir}/output-exact.ndjson" >"${tmp_dir}/output-lost.ndjson"
expect_symptom 'a lost record fails' missing-records '.sources == [{source: "unacked", count: 1}]' \
    "${tmp_dir}/output-lost.ndjson"
sed 's/"payload-2"/"payload-changed"/' "${tmp_dir}/output-exact.ndjson" >"${tmp_dir}/output-changed.ndjson"
expect_symptom 'a changed record fails' changed-records '.sources | length == 2' "${tmp_dir}/output-changed.ndjson"
{ cat "${tmp_dir}/output-exact.ndjson"; record other 9; } >"${tmp_dir}/output-unexpected.ndjson"
expect_symptom 'a record no source accepted fails' unexpected-records '.count == 1' "${tmp_dir}/output-unexpected.ndjson"
expect_symptom 'negative acknowledgements fail' negative-acknowledgements '.count == 4' \
    "${tmp_dir}/output-exact.ndjson" --negative-outcomes "${tmp_dir}/outcomes-before.json" "${tmp_dir}/outcomes-cut.json"
expect_symptom 'emitter failures fail' emitter-failures '.count == 3' \
    "${tmp_dir}/output-exact.ndjson" --negative-outcomes "${tmp_dir}/outcomes-clean.json" "${tmp_dir}/outcomes-failed.json"
printf '500 [events] runtime ERROR: processor branch '"'"'stand_in_forward'"'"' stopped without its clock\n' \
    >>"${tmp_dir}/events-nervix-1.log"
printf '950 [events] runtime ERROR: after the window\n' >>"${tmp_dir}/events-nervix-2.log"
printf '300 [events] membership INFO: node '"'"'node-3'"'"' joined\n' >>"${tmp_dir}/events-nervix-2.log"
mapfile -t noisy < <(events_inputs events)
expect_symptom 'a runtime error event inside the window fails' error-events '.count == 1' \
    "${tmp_dir}/output-exact.ndjson" "${noisy[@]}"
# A report the scenario injects is expected: it is counted apart, and any other event still fails.
expect_status 'an expected error event is counted apart' 0 strict_verdict "${tmp_dir}/output-exact.ndjson" \
    "${noisy[@]}" --expected-error-event "processor branch 'stand_in_forward' stopped"
jq -e '.symptoms == [] and .error_events.count == 0 and .error_events.expected_count == 1' \
    "${tmp_dir}/strict.json" >/dev/null || fail 'an expected error event was not counted apart'
expect_symptom 'an event no expected text names still fails' error-events '.count == 1' \
    "${tmp_dir}/output-exact.ndjson" "${noisy[@]}" --expected-error-event "processor branch 'other' stopped"
# A badly damaged run reports more error events, and loses more records, than one argument of a
# process can hold, 128 KiB on Linux. The verdict still names them.
for host in nervix-1 nervix-2; do
    {
        cat "${tmp_dir}/quiet-${host}.log"
        seq -f '500 [events] runtime ERROR: processor branch %g stopped and answered none of the records it held' 2000
    } >"${tmp_dir}/flood-${host}.log"
done
mapfile -t flood < <(events_inputs flood)
expect_symptom 'thousands of error events fail' error-events '.count == 4000 and (.distinct | length) == 2000' \
    "${tmp_dir}/output-exact.ndjson" "${flood[@]}"
jq -nc 'range(4000) | {event_id: "run-of-many-records-\(.)-lost", branch_name: "alpha", sequence: ., content: "payload"}' \
    >"${tmp_dir}/accepted-many.ndjson"
: >"${tmp_dir}/output-none.ndjson"
expect_status 'thousands of lost records fail' 1 "${strict}" --output "${tmp_dir}/output-none.ndjson" \
    --result "${tmp_dir}/strict.json" --source "many=${tmp_dir}/accepted-many.ndjson"
jq -e '.symptoms == [{name: "missing-records", sources: [{source: "many", count: 4000}]}]' "${tmp_dir}/strict.json" \
    >/dev/null || fail 'thousands of lost records were not named'
printf '400 observer: the notice follow ended\n' >>"${tmp_dir}/quiet-nervix-2.log"
expect_status 'a quiet window with a gap cannot be judged' 2 strict_verdict "${tmp_dir}/output-exact.ndjson" "${quiet[@]}"
printf '400 observer: the notice follow ended\n' >>"${tmp_dir}/events-nervix-2.log"
expect_symptom 'an error event stands despite a gap elsewhere' error-events '.count == 1' \
    "${tmp_dir}/output-exact.ndjson" "${noisy[@]}"
printf '{"start_ns": 105, "end_ns": 900}\n' >"${tmp_dir}/window.json"
grep -v 'runtime ERROR' "${tmp_dir}/events-nervix-1.log" >"${tmp_dir}/quiet-nervix-1.log"
grep -v 'runtime ERROR' "${tmp_dir}/events-nervix-1.log" >"${tmp_dir}/quiet-nervix-2.log"
expect_status 'an observer attached after the window opened cannot vouch for it' 2 \
    strict_verdict "${tmp_dir}/output-exact.ndjson" "${quiet[@]}"
cp "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-shared.ndjson"
expect_status 'sources sharing an event ID cannot be judged' 2 "${strict}" \
    --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/strict.json" \
    --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-shared.ndjson"
expect_status 'an empty accepted ledger cannot be judged' 2 "${strict}" \
    --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/strict.json" --source "acked=${tmp_dir}/none.ndjson"
# The sources are read at the same time, and the verdict still names the one that cannot be judged.
{ cat "${tmp_dir}/accepted-unacked.ndjson"; printf '{"sequence": 4}\n'; } >"${tmp_dir}/accepted-nameless.ndjson"
expect_status 'an accepted record without an event ID cannot be judged' 2 "${strict}" \
    --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/strict.json" \
    --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-nameless.ndjson"
jq -e '.verdict == "invalid" and .message == "the accepted ledger of unacked holds a record without an event_id"' \
    "${tmp_dir}/strict.json" >/dev/null || fail 'the verdict does not name the source it cannot judge'
# The event IDs of a whole lost burst are longer than one argument of a command may be.
jq -nc 'range(12000) | {event_id: "run-burst-\(.)", branch_name: "alpha", sequence: ., content: "r"}' \
    >"${tmp_dir}/accepted-burst.ndjson"
expect_status 'a whole lost burst fails' 1 strict_verdict "${tmp_dir}/output-exact.ndjson" \
    --source "burst=${tmp_dir}/accepted-burst.ndjson"
jq -e '.symptoms == [{name: "missing-records", sources: [{source: "burst", count: 12000}]}]
       and (.sources.burst.missing_ids | length) == 12000 and .sources.acked.verdict == "pass"' \
    "${tmp_dir}/strict.json" >/dev/null || fail 'the records of a lost burst are not all named as missing'

# --- The message-error counters ------------------------------------------------------------------

message_errors="${chaos_dir}/message-errors.sh"
# A node exposes a message-error series only once it counted one, so a scrape without it reads zero.
message_error_series() {
    local value="$1"
    printf 'nervix_message_errors_total{class="evaluation",domain="stand_in",node="stand_in_dedup",node_kind="deduplicator",operation="deduplicate",physical_node_id="node-3"} %s\n' "${value}"
    # Another domain's node, another kind's node of the same name and a longer name never count.
    printf 'nervix_message_errors_total{class="evaluation",domain="other",node="stand_in_dedup",node_kind="deduplicator",operation="deduplicate"} 7\n'
    printf 'nervix_message_errors_total{class="evaluation",domain="stand_in",node="stand_in_dedup",node_kind="reorderer",operation="reorder"} 7\n'
    printf 'nervix_message_errors_total{class="evaluation",domain="stand_in",node="stand_in_dedup_extra",node_kind="deduplicator",operation="deduplicate"} 7\n'
}
message_error_snapshot() {
    local output="$1"
    shift
    "${message_errors}" snapshot --domain stand_in --node deduplicator=stand_in_dedup --output "${output}" "$@"
}
message_error_series 2 >"${tmp_dir}/message-errors-two.txt"
message_error_series 1 >"${tmp_dir}/message-errors-one.txt"
message_error_series 3 >"${tmp_dir}/message-errors-three.txt"
message_error_snapshot "${tmp_dir}/message-errors-before.json" "${tmp_dir}/metrics-before.txt"
message_error_snapshot "${tmp_dir}/message-errors-two.json" "${tmp_dir}/message-errors-two.txt"
message_error_snapshot "${tmp_dir}/message-errors-one.json" "${tmp_dir}/message-errors-one.txt"
message_error_snapshot "${tmp_dir}/message-errors-three.json" "${tmp_dir}/message-errors-three.txt"
jq -e '.nodes["deduplicator=stand_in_dedup"] == {}' "${tmp_dir}/message-errors-before.json" >/dev/null \
    || fail 'a node that counted no error did not read as no series'
jq -e '.nodes["deduplicator=stand_in_dedup"]["evaluation/deduplicate"]
       == {class: "evaluation", operation: "deduplicate", value: 2, series: 1}' \
    "${tmp_dir}/message-errors-two.json" >/dev/null || fail 'the snapshot read another domain, kind or node'
expect_status 'rising message errors compare' 0 "${message_errors}" compare \
    --before "${tmp_dir}/message-errors-before.json" --after "${tmp_dir}/message-errors-two.json" \
    --output "${tmp_dir}/message-errors-compare.json"
jq -e '.total_increase == 2 and (.increases | length) == 1' "${tmp_dir}/message-errors-compare.json" >/dev/null \
    || fail 'the rise of the message errors was not reported'
expect_status 'a message-error counter that went back cannot be judged' 2 "${message_errors}" compare \
    --before "${tmp_dir}/message-errors-two.json" --after "${tmp_dir}/message-errors-before.json" \
    --output "${tmp_dir}/message-errors-compare.json"
printf 'nervix_message_errors_total{class="evaluation",domain="stand_in",node="stand_in_dedup",node_kind="deduplicator",operation="deduplicate"} many\n' \
    >"${tmp_dir}/message-errors-unreadable.txt"
expect_status 'an unreadable message-error value is refused' 2 message_error_snapshot \
    "${tmp_dir}/message-errors-unreadable.json" "${tmp_dir}/message-errors-unreadable.txt"

# --- The strict verdict with expected failures ---------------------------------------------------

# The source without acknowledgements accepted two records the graph must fail: they never reach the
# output, and the deduplicator reports each once.
jq -c 'select(.sequence % 2 == 1)' "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/failing-unacked.ndjson"
grep -v -e '"run-unacked-1"' -e '"run-unacked-3"' "${tmp_dir}/output-exact.ndjson" >"${tmp_dir}/output-failing.ndjson"
printf '{"start_ns": 200, "end_ns": 900}\n' >"${tmp_dir}/window.json"
expected_event='deduplicator '"'"'stand_in_dedup'"'"' message error in domain '"'"'stand_in'"'"': deduplicator '"'"'stand_in_dedup'"'"' DEDUPLICATE ON side error'
for host in nervix-1 nervix-2; do
    {
        printf '100 created subscription '"'"'events_1'"'"' in domain '"'"'chaos_observer'"'"'\n'
        printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n'
        printf '400 [events] runtime ERROR: %s division_by_zero: integer division by zero at 0..1\n' "${expected_event}"
        printf '410 [events] runtime ERROR: %s division_by_zero: integer division by zero at 0..1\n' "${expected_event}"
    } >"${tmp_dir}/reported-${host}.log"
done
mapfile -t reported < <(events_inputs reported)
failing_verdict() {
    local output="$1"
    local after="$2"
    shift 2
    strict_verdict "${output}" --negative-outcomes "${tmp_dir}/outcomes-before.json" "${tmp_dir}/outcomes-clean.json" \
        --expected-failures "unacked=${tmp_dir}/failing-unacked.ndjson" \
        --message-errors "${tmp_dir}/message-errors-before.json" "${after}" \
        --expected-error-event "${expected_event}" "$@"
}
expect_status 'expected failures reported once and never delivered pass' 0 failing_verdict \
    "${tmp_dir}/output-failing.ndjson" "${tmp_dir}/message-errors-two.json" "${reported[@]}"
jq -e '.verdict == "pass" and .expected_failures.expected == 2 and .expected_failures.reported == 2
       and .expected_failures.sources.unacked.delivered == 0
       and .sources.unacked.expected_records == 2 and .error_events.count == 0
       and .error_events.expected_count == 4' \
    "${tmp_dir}/strict.json" >/dev/null || fail "expected failures did not pass cleanly: $(jq -c '.' "${tmp_dir}/strict.json")"
expect_failing_symptom() {
    local case_name="$1"
    local symptom="$2"
    local check="$3"
    shift 3
    expect_status "${case_name}" 1 failing_verdict "$@"
    jq -e --arg symptom "${symptom}" "any(.symptoms[]; .name == \$symptom and (${check}))" \
        "${tmp_dir}/strict.json" >/dev/null \
        || fail "${case_name} did not name ${symptom}: $(jq -c '.symptoms' "${tmp_dir}/strict.json")"
}
# The base revision's deduplicator: the first failing record passes with a shared empty key and the
# second is dropped as its repeat, so neither is reported.
grep -v -e '"run-unacked-3"' "${tmp_dir}/output-exact.ndjson" >"${tmp_dir}/output-shared-key.ndjson"
expect_failing_symptom 'a delivered expected failure fails' failed-records-delivered \
    '.sources == [{source: "unacked", count: 1}]' \
    "${tmp_dir}/output-shared-key.ndjson" "${tmp_dir}/message-errors-before.json" "${quiet[@]}"
jq -e 'any(.symptoms[]; .name == "unreported-failures" and .count == 2 and .reported == 0)
       and all(.symptoms[]; .name != "missing-records" and .name != "unexpected-records")' \
    "${tmp_dir}/strict.json" >/dev/null || fail "unreported failures were not named: $(jq -c '.symptoms' "${tmp_dir}/strict.json")"
expect_failing_symptom 'a failure reported short fails' unreported-failures '.count == 1' \
    "${tmp_dir}/output-failing.ndjson" "${tmp_dir}/message-errors-one.json" "${reported[@]}"
expect_failing_symptom 'more message errors than expected failures fail' unexpected-message-errors '.count == 1' \
    "${tmp_dir}/output-failing.ndjson" "${tmp_dir}/message-errors-three.json" "${reported[@]}"
printf '500 [events] runtime ERROR: processor branch '"'"'stand_in_forward'"'"' stopped without its clock\n' \
    >>"${tmp_dir}/reported-nervix-1.log"
expect_failing_symptom 'another error event beside the expected ones fails' error-events '.count == 1' \
    "${tmp_dir}/output-failing.ndjson" "${tmp_dir}/message-errors-two.json" "${reported[@]}"
grep -v -e '"run-unacked-2"' "${tmp_dir}/output-failing.ndjson" >"${tmp_dir}/output-failing-lost.ndjson"
expect_failing_symptom 'a deliverable record lost beside expected failures fails' missing-records \
    '.sources == [{source: "unacked", count: 1}]' \
    "${tmp_dir}/output-failing-lost.ndjson" "${tmp_dir}/message-errors-two.json" "${quiet[@]}"
record other 9 >"${tmp_dir}/failing-stray.ndjson"
expect_status 'an expected failure no source accepted cannot be judged' 2 strict_verdict \
    "${tmp_dir}/output-failing.ndjson" --expected-failures "unacked=${tmp_dir}/failing-stray.ndjson" \
    --message-errors "${tmp_dir}/message-errors-before.json" "${tmp_dir}/message-errors-two.json"
expect_status 'expected failures need their message-error counters' 2 strict_verdict \
    "${tmp_dir}/output-failing.ndjson" --expected-failures "unacked=${tmp_dir}/failing-unacked.ndjson"
expect_status 'an expected error event needs an events window' 2 strict_verdict \
    "${tmp_dir}/output-exact.ndjson" --expected-error-event "${expected_event}"
expect_status 'message-error counters that went back cannot be judged' 2 failing_verdict \
    "${tmp_dir}/output-failing.ndjson" "${tmp_dir}/message-errors-before.json" "${quiet[@]}" \
    --message-errors "${tmp_dir}/message-errors-two.json" "${tmp_dir}/message-errors-before.json"

# --- The expected failure ------------------------------------------------------------------------

# shellcheck source=../expected-failure.sh
source "${chaos_dir}/expected-failure.sh"
jq -n '{scenario: "stand-in", symptoms: [{name: "duplicate-records"}, {name: "missing-records"},
        {name: "unexpected-records"}, {name: "error-events"}]}' >"${tmp_dir}/symptoms.json"
expect_outcome() {
    local case_name="$1"
    local outcome="$2"
    shift 2
    local record
    record="$(expected_failure_record "$@")"
    jq -e --arg outcome "${outcome}" '.outcome == $outcome' <<<"${record}" >/dev/null \
        || fail "${case_name}: expected ${outcome}, got ${record}"
}
expect_outcome 'named symptoms of the findings phase reproduce' reproduced \
    1 product 'stand-in product findings' stand-in '' "${tmp_dir}/symptoms.json" \
    duplicate-records missing-records error-events
expect_outcome 'a symptom the verdict did not name is not reproduced' other-failure \
    1 product 'stand-in product findings' stand-in '' "${tmp_dir}/symptoms.json" \
    missing-records negative-acknowledgements
expect_outcome 'a product failure in another phase is not reproduced' other-failure \
    1 product 'external ledger verification' stand-in '' "${tmp_dir}/symptoms.json" missing-records
expect_outcome 'an injection failure is not reproduced' other-failure \
    1 injection 'stand-in: the fault' stand-in '' "${tmp_dir}/symptoms.json" \
    missing-records
expect_outcome 'a passing run is not reproduced' not-reproduced \
    0 product complete stand-in '' "${tmp_dir}/symptoms.json" missing-records
expect_outcome 'an interrupted run is not judged' interrupted \
    130 product 'stand-in product findings' stand-in INT "${tmp_dir}/symptoms.json" missing-records
expect_outcome 'a run without symptoms is not reproduced' other-failure \
    1 product 'stand-in product findings' stand-in '' "${tmp_dir}/absent.json" missing-records
record="$(expected_failure_record 1 product 'stand-in product findings' stand-in '' \
    "${tmp_dir}/symptoms.json" unexpected-records missing-records)"
jq -e '.symptoms == ["missing-records", "unexpected-records"] and .missing == []
       and .observed == ["duplicate-records", "error-events", "missing-records", "unexpected-records"]
       and .failure == {category: "product", phase: "stand-in product findings", exit_code: 1}' \
    <<<"${record}" >/dev/null || fail "the expected-failure record is incomplete: ${record}"

printf 'correctness harness self-test passed\n'
