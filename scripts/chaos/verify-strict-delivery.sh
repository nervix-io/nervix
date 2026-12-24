#!/usr/bin/env bash
set -euo pipefail

# The strict verdict of an operation meant to lose and repeat nothing. It judges the records several
# sources accepted against what one output holds, each source by its own exact ledger, and admits
# no tolerance: no duplicate of any kind, replay duplicates included, and no missing, unexpected or
# changed record. Two optional inputs join the verdict: the negative-outcome counters of the
# domain's ingestors and emitters (negative-outcomes.sh), which may not increase, and the error-event
# observers' transcripts (events-observer.sh), which may hold no error event inside their window.
# An error event whose text contains an --expected-error-event TEXT is one the scenario expects, such
# as the report of a failure it injects: it is counted apart, and every other one still counts.
#
# A scenario that kills nodes gives the counters as the lifetimes of each node's series instead of a
# before and an after snapshot (--negative-outcome-lifetime, negative-outcomes.sh compare-lifetimes),
# because a killed process starts its counters again. It also declares each node it killed with
# --declared-kill HOST START_NS END_NS: from the kill until the observer of that node, whose
# transcript is named after it (events-HOST.log), attached again. The observer of a killed node loses
# its follow for that time, and a gap in its transcript inside its own declared kill is explained;
# any other gap still leaves a quiet window unjudged, and an error event inside a declared kill still
# counts.
#
# Each source's ledger is verify-ledger.sh without --allow-replay-duplicates, over the output records
# whose event_id the source accepted. An output record no source accepted is unexpected. The verdict
# names every violation as a symptom, which a scenario reports and an expected failure matches.
#
# A scenario whose graph must fail some of the records it accepted names them as expected failures:
# records of one source's accepted ledger that must never reach the output and that the graph must
# report, each exactly once, as a message error. Its source's exact ledger then holds the rest of its
# records. The message-error counters of the nodes that fail them (message-errors.sh) must rise by
# exactly the number of expected failures, and an error event whose text names their report is
# expected too, while every other error event still counts.
#
# Exit status: 0 pass, 1 fail, 2 evidence that cannot be judged.

usage() {
    cat >&2 <<'EOF'
usage: verify-strict-delivery.sh --output OBSERVED_NDJSON --result RESULT_JSON
           --source NAME=ACCEPTED_NDJSON [--source NAME=ACCEPTED_NDJSON]...
           [--negative-outcomes BEFORE_JSON AFTER_JSON
            | --negative-outcome-lifetime NODE FIRST_JSON LAST_JSON...]
           [--events-window WINDOW_JSON --events TRANSCRIPT [--events TRANSCRIPT]...
            [--expected-error-event TEXT]... [--declared-kill HOST START_NS END_NS]...]
           [--expected-failures NAME=FAILING_NDJSON]... [--message-errors BEFORE_JSON AFTER_JSON]
EOF
    exit 2
}

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
observed=""
result=""
sources=()
outcomes_before=""
outcomes_after=""
outcome_lifetimes=()
events_window=""
transcripts=()
expected_failures=()
message_errors_before=""
message_errors_after=""
expected_events=()
declared_kills=()
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --output) [[ "$#" -ge 2 ]] || usage; observed="$2"; shift 2 ;;
        --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
        --source) [[ "$#" -ge 2 ]] || usage; sources+=("$2"); shift 2 ;;
        --negative-outcomes) [[ "$#" -ge 3 ]] || usage; outcomes_before="$2"; outcomes_after="$3"; shift 3 ;;
        --negative-outcome-lifetime) [[ "$#" -ge 4 ]] || usage; outcome_lifetimes+=("$2" "$3" "$4"); shift 4 ;;
        --events-window) [[ "$#" -ge 2 ]] || usage; events_window="$2"; shift 2 ;;
        --events) [[ "$#" -ge 2 ]] || usage; transcripts+=("$2"); shift 2 ;;
        --expected-failures) [[ "$#" -ge 2 ]] || usage; expected_failures+=("$2"); shift 2 ;;
        --message-errors) [[ "$#" -ge 3 ]] || usage; message_errors_before="$2"; message_errors_after="$3"; shift 3 ;;
        --expected-error-event) [[ "$#" -ge 2 && -n "$2" ]] || usage; expected_events+=("$2"); shift 2 ;;
        --declared-kill) [[ "$#" -ge 4 ]] || usage; declared_kills+=("$2" "$3" "$4"); shift 4 ;;
        *) usage ;;
    esac
done
[[ -n "${observed}" && -n "${result}" && "${#sources[@]}" -gt 0 ]] || usage
if [[ -n "${events_window}" && "${#transcripts[@]}" -eq 0 ]] \
    || [[ -z "${events_window}" && "${#transcripts[@]}" -gt 0 ]]; then
    usage
fi
# The counters come either as one before and after pair or as the lifetimes of each node's series.
if [[ -n "${outcomes_before}" && "${#outcome_lifetimes[@]}" -gt 0 ]]; then
    usage
fi
# A declared kill explains only the gaps of an observer's transcript inside the window.
if [[ -z "${events_window}" && "${#declared_kills[@]}" -gt 0 ]]; then
    usage
fi
# Expected failures are judged by the counters that report them.
if [[ "${#expected_failures[@]}" -gt 0 && -z "${message_errors_before}" ]] \
    || [[ "${#expected_failures[@]}" -eq 0 && -n "${message_errors_before}" ]]; then
    usage
fi
# An expected error event is judged only among the events the observers saw inside their window.
if [[ -z "${events_window}" && "${#expected_events[@]}" -gt 0 ]]; then
    usage
fi

mkdir -p "$(dirname "${result}")"
work="${result%.json}"
invalid() {
    # Whatever still reads a ledger ends before the verdict does.
    wait
    jq -n --arg message "$*" '{verdict: "invalid", message: $message}' >"${result}"
    printf 'strict delivery evidence cannot be judged: %s\n' "$*" >&2
    exit 2
}

[[ -e "${observed}" ]] || invalid "the observed output ${observed} does not exist"
if [[ -s "${observed}" ]] && ! jq -e -s 'all(type == "object" and (.event_id | type == "string" and length > 0))' \
    "${observed}" >/dev/null 2>&1; then
    invalid 'the observed output holds a record without an event_id'
fi

# Runs STEP for every source at the same time, each in a process of its own: a ledger of some hundred
# thousand records takes seconds to read, and no source's needs another one's. A step that cannot
# judge its source leaves the reason in RESULT-NAME-invalid.txt and fails.
names=()
for_every_source() {
    local step="$1"
    local name
    local -A steps=()
    for name in "${names[@]}"; do
        "${step}" "${name}" &
        steps["${name}"]="$!"
    done
    local refused=""
    for name in "${names[@]}"; do
        wait "${steps[${name}]}" || refused="${refused:-${name}}"
    done
    [[ -n "${refused}" ]] || return 0
    local reason="${work}-${refused}-invalid.txt"
    [[ -s "${reason}" ]] || printf 'the records of %s could not be read\n' "${refused}" >"${reason}"
    invalid "$(<"${reason}")"
}

# Every source's accepted ledger, keyed by its name. Their event IDs must be disjoint, so every
# output record belongs to at most one source.
declare -A accepted_of=()
for source in "${sources[@]}"; do
    name="${source%%=*}"
    accepted="${source#*=}"
    [[ "${name}" =~ ^[a-z][a-z0-9-]*$ && "${accepted}" != "${source}" ]] \
        || invalid "a source is NAME=ACCEPTED_NDJSON with a lowercase name, not ${source}"
    [[ -z "${accepted_of[${name}]:-}" ]] || invalid "the source ${name} is named twice"
    [[ -s "${accepted}" ]] || invalid "the accepted ledger of ${name} is missing or empty"
    accepted_of["${name}"]="${accepted}"
    names+=("${name}")
done
# Lists the event IDs one source accepted, each once and in the order of their bytes.
list_accepted() {
    local name="$1"
    if ! jq -r 'if type == "object" and (.event_id | type == "string" and length > 0) then .event_id
                else error("a record without an event_id") end' "${accepted_of[${name}]}" 2>/dev/null \
        | LC_ALL=C sort -u >"${work}-${name}-ids.txt"; then
        printf 'the accepted ledger of %s holds a record without an event_id\n' "${name}" >"${work}-${name}-invalid.txt"
        return 1
    fi
}
for_every_source list_accepted
id_lists=("${names[@]/#/"${work}-"}")
id_lists=("${id_lists[@]/%/-ids.txt}")
shared="$(LC_ALL=C sort -m "${id_lists[@]}" | LC_ALL=C uniq -d | sed -n 1p)"
rm -f "${id_lists[@]}"
[[ -z "${shared}" ]] || invalid "the event_id ${shared} belongs to more than one source"

# The records each source must fail, keyed by its name: records that source accepted. The rest of
# its records are the ones it must deliver.
declare -A failing_of=()
declare -A deliverable_of=()
for failure in ${expected_failures[@]+"${expected_failures[@]}"}; do
    name="${failure%%=*}"
    failing="${failure#*=}"
    [[ "${failing}" != "${failure}" && -n "${accepted_of[${name}]:-}" ]] \
        || invalid "expected failures are NAME=FAILING_NDJSON of a named source, not ${failure}"
    [[ -z "${failing_of[${name}]:-}" ]] || invalid "the expected failures of ${name} are named twice"
    [[ -s "${failing}" ]] || invalid "the expected failures of ${name} are missing or empty"
    jq -e -s 'all(type == "object" and (.event_id | type == "string" and length > 0))' "${failing}" \
        >/dev/null 2>&1 || invalid "the expected failures of ${name} hold a record without an event_id"
    stray="$(jq -r -n --slurpfile accepted "${accepted_of[${name}]}" \
        '($accepted | map({key: .event_id, value: true}) | from_entries) as $ids
         | inputs | select($ids[.event_id] != true) | .event_id' "${failing}" | head -n 1)"
    [[ -z "${stray}" ]] || invalid "the expected failure ${stray} is no record the source ${name} accepted"
    failing_of["${name}"]="${failing}"
done
for name in "${names[@]}"; do
    if [[ -z "${failing_of[${name}]:-}" ]]; then
        deliverable_of["${name}"]="${accepted_of[${name}]}"
        continue
    fi
    deliverable_of["${name}"]="${work}-${name}-deliverable.ndjson"
    jq -c -n --slurpfile failing "${failing_of[${name}]}" \
        '($failing | map({key: .event_id, value: true}) | from_entries) as $ids
         | inputs | select($ids[.event_id] != true)' "${accepted_of[${name}]}" >"${deliverable_of[${name}]}"
done

# An output record no source accepted.
jq -c -n --slurpfile accepted <(for name in "${names[@]}"; do cat "${accepted_of[${name}]}"; done) \
    '($accepted | map({key: .event_id, value: true}) | from_entries) as $ids
     | inputs | select($ids[.event_id] != true)' "${observed}" >"${work}-unattributed.ndjson" &
unattributed_step="$!"

# Takes from the output the records whose event_id the ledger of one source holds, the records that
# source must fail apart from those it must deliver, and judges the latter by its exact ledger, strict.
judge_source() {
    local name="$1"
    jq -c -n --slurpfile accepted "${deliverable_of[${name}]}" \
        '($accepted | map({key: .event_id, value: true}) | from_entries) as $ids
         | inputs | select($ids[.event_id] == true)' "${observed}" >"${work}-${name}-observed.ndjson"
    if [[ -n "${failing_of[${name}]:-}" ]]; then
        jq -c -n --slurpfile failing "${failing_of[${name}]}" \
            '($failing | map({key: .event_id, value: true}) | from_entries) as $ids
             | inputs | select($ids[.event_id] == true)' "${observed}" >"${work}-${name}-failed-delivered.ndjson"
    fi
    local status=0
    "${script_dir}/verify-ledger.sh" "${deliverable_of[${name}]}" "${work}-${name}-observed.ndjson" \
        "${work}-${name}.json" >"${work}-${name}.txt" 2>&1 || status=$?
    if ((status > 1)); then
        printf 'the ledger of %s cannot be judged: %s\n' "${name}" \
            "$(jq -r '.message // empty' "${work}-${name}.json" 2>/dev/null)" >"${work}-${name}-invalid.txt"
        return 1
    fi
}
for_every_source judge_source
wait "${unattributed_step}" || invalid 'the output records no source accepted could not be read'

# The expected failures: how many each source must fail and how many of them reached the output,
# with the rise of the message-error counters that report them.
failures_json=null
if ((${#expected_failures[@]} > 0)); then
    status=0
    "${script_dir}/message-errors.sh" compare --before "${message_errors_before}" --after "${message_errors_after}" \
        --output "${work}-message-errors.json" 2>"${work}-message-errors.txt" || status=$?
    ((status == 0)) || invalid "the message-error counters cannot be judged: $(head -n 1 "${work}-message-errors.txt")"
    failure_sources='{}'
    for name in "${names[@]}"; do
        [[ -n "${failing_of[${name}]:-}" ]] || continue
        failure_sources="$(jq -c --arg name "${name}" --slurpfile failing "${failing_of[${name}]}" \
            --slurpfile delivered "${work}-${name}-failed-delivered.ndjson" \
            '.[$name] = {expected: ($failing | length),
                         delivered: ([$delivered[].event_id] | unique | length),
                         delivered_ids: ([$delivered[].event_id] | unique)}' <<<"${failure_sources}")"
    done
    failures_json="$(jq -c --slurpfile counters "${work}-message-errors.json" \
        '{sources: ., expected: ([.[].expected] | add), reported: $counters[0].total_increase,
          message_errors: $counters[0]}' <<<"${failure_sources}")"
fi

# The negative-outcome counters, which may not increase: over one window of the same processes, or
# summed over the lifetimes of each node's series.
outcomes_json=null
if [[ -n "${outcomes_before}" ]]; then
    status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${outcomes_before}" --after "${outcomes_after}" \
        --output "${work}-negative-outcomes.json" 2>"${work}-negative-outcomes.txt" || status=$?
    ((status <= 1)) || invalid "the negative-outcome counters cannot be judged: $(head -n 1 "${work}-negative-outcomes.txt")"
    outcomes_json="$(cat "${work}-negative-outcomes.json")"
elif ((${#outcome_lifetimes[@]} > 0)); then
    lifetime_args=()
    for ((index = 0; index < ${#outcome_lifetimes[@]}; index += 3)); do
        lifetime_args+=(--lifetime "${outcome_lifetimes[index]}" "${outcome_lifetimes[index + 1]}"
            "${outcome_lifetimes[index + 2]}")
    done
    status=0
    "${script_dir}/negative-outcomes.sh" compare-lifetimes "${lifetime_args[@]}" \
        --output "${work}-negative-outcomes.json" 2>"${work}-negative-outcomes.txt" || status=$?
    ((status <= 1)) || invalid "the negative-outcome counters cannot be judged: $(head -n 1 "${work}-negative-outcomes.txt")"
    outcomes_json="$(cat "${work}-negative-outcomes.json")"
fi

# The error events every observer saw inside the window. A seen event is conclusive. Seeing none
# needs complete observation: every observer attached before the window opened and kept following
# until it closed, without its follow ending or its CLI reporting notices it lost, except while a
# declared kill held its own node down. An event whose text names the report of an expected failure
# is expected and kept apart.
events_json=null
if [[ -n "${events_window}" ]]; then
    jq -e '(.start_ns | type == "number") and (.end_ns | type == "number") and .end_ns >= .start_ns' \
        "${events_window}" >/dev/null 2>&1 || invalid "the error-event window ${events_window} has no start and end"
    expected_texts="$(printf '%s\n' ${expected_events[@]+"${expected_events[@]}"} | jq -R . | jq -s -c 'map(select(length > 0))')"
    kills='[]'
    for ((index = 0; index < ${#declared_kills[@]}; index += 3)); do
        kill_host="${declared_kills[index]}"
        kill_start="${declared_kills[index + 1]}"
        kill_end="${declared_kills[index + 2]}"
        [[ "${kill_host}" =~ ^[A-Za-z0-9._-]+$ && "${kill_start}" =~ ^[0-9]+$ && "${kill_end}" =~ ^[0-9]+$ ]] \
            && ((kill_end >= kill_start)) \
            || invalid "a declared kill is HOST START_NS END_NS with END_NS at or after START_NS, not ${kill_host} ${kill_start} ${kill_end}"
        kills="$(jq -c --arg host "${kill_host}" --argjson start_ns "${kill_start}" --argjson end_ns "${kill_end}" \
            '. + [{host: $host, start_ns: $start_ns, end_ns: $end_ns}]' <<<"${kills}")"
    done
    observers='{}'
    for transcript in "${transcripts[@]}"; do
        [[ -e "${transcript}" ]] || invalid "the error-event transcript ${transcript} does not exist"
        observer="$(basename "${transcript}" .log)"
        observers="$(jq -c --arg observer "${observer}" --slurpfile window "${events_window}" \
            --argjson expected_texts "${expected_texts}" --argjson kills "${kills}" \
            --rawfile transcript "${transcript}" '
            $window[0] as $w
            | ($transcript | split("\n") | map(select(length > 0)
                | capture("^(?<ns>[0-9]+) (?<text>.*)$")? // {ns: null, text: .}
                | .ns |= (if . == null then null else tonumber end))) as $lines
            | ($lines | map(select(.ns != null and .ns >= $w.start_ns and .ns <= $w.end_ns))) as $inside
            | [$inside[] | select((.text | startswith("[events] runtime "))
                                  or (.text | test("^\\[events\\] control plane (WARN|ERROR): ")))] as $seen
            # The kills of the node this observer follows, which its transcript is named after, as
            # events-HOST.log.
            | [$kills[] | . as $kill | select($observer == $kill.host or ($observer | endswith("-" + $kill.host)))]
              as $own_kills
            | def expected: .text as $text | any($expected_texts[]; . as $named | $text | contains($named));
              def gap: (.text | startswith("observer: the notice follow ended"))
                       or (.text | startswith("[events] notice: "));
              def explained: .ns as $ns | any($own_kills[]; $ns >= .start_ns and $ns <= .end_ns);
            .[$observer] = {
                attached_before_window: any($lines[]; .ns != null and .ns <= $w.start_ns
                                            and (.text | contains("listening for events from relay"))),
                unstamped_lines: ($lines | map(select(.ns == null)) | length),
                gaps: [$inside[] | select(gap) | select(explained | not)],
                explained_gaps: ([$inside[] | select(gap) | select(explained)] | length),
                events: [$seen[] | select(expected | not)],
                expected_events: ([$seen[] | select(expected)] | length)
              }' <<<"${observers}")"
    done
    events_json="$(jq -c --slurpfile window "${events_window}" --argjson kills "${kills}" '
        {window: $window[0], observers: ., declared_kills: $kills,
         count: ([.[].events[]] | length),
         distinct: ([.[].events[].text] | unique),
         expected_count: ([.[].expected_events] | add // 0),
         explained_gaps: ([.[].explained_gaps] | add // 0),
         complete: all(.[]; .attached_before_window and (.gaps | length) == 0 and .unstamped_lines == 0)}
        ' <<<"${observers}")"
    if [[ "$(jq -r '.count' <<<"${events_json}")" -eq 0 && "$(jq -r '.complete' <<<"${events_json}")" != true ]]; then
        jq '{verdict: "invalid", message: "an error-event observer did not follow the whole window", error_events: .}' \
            <<<"${events_json}" >"${result}"
        printf 'strict delivery evidence cannot be judged: an error-event observer did not follow the whole window\n' >&2
        exit 2
    fi
fi

# The evidence grows with the damage: a run can report thousands of events and lose a whole burst of
# records, more than one argument of a process can hold. So the verdict reads it as files, the
# ledgers in the order of the names.
jq -n --slurpfile judged <(for name in "${names[@]}"; do cat "${work}-${name}.json"; done) \
    --slurpfile unattributed "${work}-unattributed.ndjson" \
    --slurpfile outcomes <(printf '%s' "${outcomes_json}") --slurpfile events <(printf '%s' "${events_json}") \
    --slurpfile failures <(printf '%s' "${failures_json}") '
    ([$ARGS.positional, $judged] | transpose | map({key: .[0], value: .[1]}) | from_entries) as $ledgers
    | $outcomes[0] as $outcomes | $events[0] as $events | $failures[0] as $failures
    | def per_source(f): [$ledgers | to_entries[] | {source: .key, count: (.value | f)} | select(.count > 0)];
    (per_source(.duplicate_records)) as $duplicates
    | (per_source(.missing_ids | length)) as $missing
    | (per_source(.incorrect_content | length)) as $changed
    | ([$unattributed[].event_id] | unique) as $unexpected
    | (if $failures == null then []
       else [$failures.sources | to_entries[] | {source: .key, count: .value.delivered} | select(.count > 0)] end)
      as $failed_delivered
    | ([if ($duplicates | length) > 0 then {name: "duplicate-records", sources: $duplicates} else empty end,
        if ($missing | length) > 0 then {name: "missing-records", sources: $missing} else empty end,
        if ($changed | length) > 0 then {name: "changed-records", sources: $changed} else empty end,
        if ($unexpected | length) > 0 then {name: "unexpected-records", count: ($unexpected | length)} else empty end,
        if ($failed_delivered | length) > 0
        then {name: "failed-records-delivered", sources: $failed_delivered} else empty end,
        if $failures != null and $failures.reported < $failures.expected
        then {name: "unreported-failures", count: ($failures.expected - $failures.reported),
              expected: $failures.expected, reported: $failures.reported} else empty end,
        if $failures != null and $failures.reported > $failures.expected
        then {name: "unexpected-message-errors", count: ($failures.reported - $failures.expected),
              expected: $failures.expected, reported: $failures.reported,
              increases: $failures.message_errors.increases} else empty end,
        if $outcomes != null and $outcomes.negative_acknowledgements > 0
        then {name: "negative-acknowledgements", count: $outcomes.negative_acknowledgements,
              increases: [$outcomes.increases[] | select(.kind == "ingestor")]} else empty end,
        if $outcomes != null and $outcomes.emitter_failures > 0
        then {name: "emitter-failures", count: $outcomes.emitter_failures,
              increases: [$outcomes.increases[] | select(.kind == "emitter")]} else empty end,
        if $events != null and $events.count > 0
        then {name: "error-events", count: $events.count, distinct: $events.distinct} else empty end
       ]) as $symptoms
    | {verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
       symptoms: $symptoms,
       sources: $ledgers,
       unexpected: {records: ($unattributed | length), ids: $unexpected},
       expected_failures: $failures,
       negative_outcomes: $outcomes,
       error_events: $events}
    ' --args "${names[@]}" >"${result}"

verdict="$(jq -r '.verdict' "${result}")"
printf 'strict delivery verdict: %s\n' "${verdict}"
jq -r '.sources | to_entries[] | "\(.key): expected \(.value.expected_records), observed \(.value.observed_records), duplicates \(.value.duplicate_records), missing \(.value.missing_ids | length), changed \(.value.incorrect_content | length)"' "${result}"
jq -r '"unexpected records: \(.unexpected.records)"' "${result}"
jq -r 'if .negative_outcomes == null then empty else "negative acknowledgements: \(.negative_outcomes.negative_acknowledgements), emitter failures: \(.negative_outcomes.emitter_failures)" end' "${result}"
jq -r 'if .expected_failures == null then empty else "expected failures: \(.expected_failures.expected), delivered \([.expected_failures.sources[].delivered] | add), reported \(.expected_failures.reported)" end' "${result}"
jq -r 'if .error_events == null then empty else "error events: \(.error_events.count), expected: \(.error_events.expected_count)" end' "${result}"
jq -r '.symptoms[] | "symptom: \(.name)"' "${result}"
[[ "${verdict}" == pass ]] || exit 1
