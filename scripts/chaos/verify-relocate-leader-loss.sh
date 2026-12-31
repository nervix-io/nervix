#!/usr/bin/env bash
set -euo pipefail

# The relocate-leader-loss scenario's verdict: the strict delivery verdict of its two sources
# (verify-strict-delivery.sh), the window processor's results over the same records, and the answer
# of every round's RELOCATE, whose leader the runner killed during the move. Every symptom of the
# strict verdict stands, and three more join it:
#
#   window-records-mismatch     the window results do not name every record the sources accepted
#                               exactly once, in pairs of its own branch that never repeat
#                               (verify-relocate-leader-loss-windows.jq)
#   relocation-answer-mismatch  a round's answer contradicts where its units ended: it answered
#                               "relocated N of N", N above zero, while they did not all end on the
#                               destination; it answered a failure while they did not all stay on the
#                               source; or it answered "relocated 0 of N" while they moved
#   relocation-unanswered       a round's RELOCATE gave no terminal answer within its bound: the CLI
#                               timed out or left the outcome unknown
#
# Each round is one JSON object of ROUNDS_NDJSON, as the scenario records it: its round number, the
# move's source and destination nodes, the owners of the deduplicator and the window processor
# before the move and after the cluster settled again, and the answer's text and exit status. What
# else a round records, such as where the leader's kill landed, is kept beside the verdict and judges
# nothing.
#
# Exit status: 0 pass, 1 fail, 2 evidence that cannot be judged.

usage() {
    cat >&2 <<'EOF'
usage: verify-relocate-leader-loss.sh --delivery STRICT_RESULT_JSON --windows WINDOWS_NDJSON
           --source NAME=ACCEPTED_NDJSON [--source NAME=ACCEPTED_NDJSON]... --rounds ROUNDS_NDJSON
           --result RESULT_JSON
EOF
    exit 2
}

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
delivery=""
windows=""
sources=()
rounds=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --delivery) [[ "$#" -ge 2 ]] || usage; delivery="$2"; shift 2 ;;
        --windows) [[ "$#" -ge 2 ]] || usage; windows="$2"; shift 2 ;;
        --source) [[ "$#" -ge 2 ]] || usage; sources+=("$2"); shift 2 ;;
        --rounds) [[ "$#" -ge 2 ]] || usage; rounds="$2"; shift 2 ;;
        --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
        *) usage ;;
    esac
done
[[ -n "${delivery}" && -n "${windows}" && -n "${rounds}" && -n "${result}" && "${#sources[@]}" -gt 0 ]] \
    || usage
mkdir -p "$(dirname "${result}")"
work="${result%.json}"

invalid() {
    jq -n --arg message "$*" '{verdict: "invalid", message: $message}' >"${result}"
    printf 'relocate-leader-loss evidence cannot be judged: %s\n' "$*" >&2
    exit 2
}

jq -e '(.verdict == "pass" or .verdict == "fail") and (.symptoms | type == "array")' "${delivery}" \
    >/dev/null 2>&1 || invalid "the strict delivery verdict ${delivery} was not reached"

# The records the sources accepted, which the window results must name.
: >"${work}-produced.ndjson"
for source in "${sources[@]}"; do
    accepted="${source#*=}"
    [[ "${accepted}" != "${source}" && -s "${accepted}" ]] \
        || invalid "a source is NAME=ACCEPTED_NDJSON with a ledger that holds records, not ${source}"
    jq -e -s 'all(type == "object" and (.event_id | type == "string" and length > 0)
                  and (.branch_name | type == "string"))' "${accepted}" >/dev/null 2>&1 \
        || invalid "the accepted ledger ${accepted} holds a record without an event_id or a branch"
    cat "${accepted}" >>"${work}-produced.ndjson"
done
[[ -e "${windows}" ]] || invalid "the window results ${windows} were not recorded"
if [[ -s "${windows}" ]] && ! jq -e -s 'all(type == "object" and (.event_id | type == "string")
        and (.content | type == "string") and (.branch_name | type == "string"))' "${windows}" >/dev/null 2>&1; then
    invalid 'a window result names no pair of records'
fi
jq -n --argjson limit 20 --slurpfile produced "${work}-produced.ndjson" --slurpfile windows "${windows}" \
    -f "${script_dir}/verify-relocate-leader-loss-windows.jq" >"${work}-windows.json" \
    || invalid "the window results ${windows} could not be judged"

[[ -s "${rounds}" ]] || invalid "no round was recorded in ${rounds}"
jq -e -s 'length > 0 and all(.[];
        (.round | type == "number")
        and (.source | type == "string" and test("^node-[0-9]+$"))
        and (.destination | type == "string" and test("^node-[0-9]+$"))
        and .source != .destination
        and (.owners_before | type == "object") and (.owners_after | type == "object")
        and (.answer.exit_code | type == "number") and (.answer.text | type == "string"))' \
    "${rounds}" >/dev/null 2>&1 || invalid "a round of ${rounds} does not record its nodes, owners and answer"

# Judges every round's answer against where its units ended.
jq -s '
    def members: ["deduplicator", "window_processor"];
    def counted_answer:
        .answer.text | split("\n")
        | map(capture("^relocated (?<moved>[0-9]+) of (?<total>[0-9]+) execution unit\\(s\\) onto node '"'"'(?<node>[^'"'"']+)'"'"'$")?)
        | first
        | if . == null then null else {moved: (.moved | tonumber), total: (.total | tonumber), node} end;
    [.[] | . as $round
     | ($round.owners_before) as $before | ($round.owners_after) as $after
     | ([members[] | select($after[.] == $round.destination and $before[.] != $round.destination)] | length)
       as $moved_units
     | all(members[]; $after[.] == $round.destination) as $on_destination
     | all(members[]; $after[.] == $round.source) as $on_source
     | $round.answer.exit_code as $exit
     | (if $exit == 0 then ($round | counted_answer) else null end) as $counted
     | (if $exit != 0 and $exit != 1
        then {outcome: "unanswered",
              reason: "the RELOCATE gave no terminal answer within its bound: exit \($exit)"}
        elif $exit == 0 and $counted == null
        then {outcome: "mismatched", reason: "the RELOCATE succeeded without saying how many units it relocated"}
        elif $exit == 0 and $counted.moved == 0 and ($on_destination or $moved_units > 0)
        then {outcome: "mismatched",
              reason: "the RELOCATE answered relocated 0 of \($counted.total) while its units moved"}
        elif $exit == 0 and $on_destination and $counted.moved > 0 and $counted.moved == $counted.total
             and $counted.moved >= $moved_units and $counted.node == $round.destination
        then {outcome: "matched", reason: "relocated \($counted.moved) of \($counted.total), and its units moved"}
        elif $exit == 0
        then {outcome: "mismatched",
              reason: "the RELOCATE answered relocated \($counted.moved) of \($counted.total) onto \($counted.node) while its units ended on \([members[] | $after[.]] | join(" and "))"}
        elif $on_source
        then {outcome: "matched", reason: "the RELOCATE failed, and its units stayed on the source"}
        else {outcome: "mismatched",
              reason: "the RELOCATE failed while its units ended on \([members[] | $after[.]] | join(" and ")), not on the source"}
        end) as $judgement
     | $round + {judgement: ($judgement + {answer: $counted, moved_units: $moved_units,
                                           on_destination: $on_destination, on_source: $on_source})}]
' "${rounds}" >"${work}-rounds.json" || invalid "the rounds ${rounds} could not be judged"

jq -n --slurpfile delivery "${delivery}" --slurpfile windows "${work}-windows.json" \
    --slurpfile rounds "${work}-rounds.json" --arg delivery_file "${delivery}" '
    $delivery[0] as $strict | $windows[0] as $window | $rounds[0] as $judged
    | [$judged[] | select(.judgement.outcome == "mismatched") | .round] as $mismatched
    | [$judged[] | select(.judgement.outcome == "unanswered") | .round] as $unanswered
    | ($strict.symptoms
       + [if $window.matched then empty
          else {name: "window-records-mismatch", missing: $window.missing.count,
                repeated: $window.repeated.count, unknown: $window.unknown.count,
                repeated_pairs: $window.repeated_pairs.count,
                crossed_branches: $window.crossed_branches.count} end,
          if ($mismatched | length) > 0
          then {name: "relocation-answer-mismatch", count: ($mismatched | length), rounds: $mismatched,
                reasons: [$judged[] | select(.judgement.outcome == "mismatched")
                          | {round, reason: .judgement.reason}]}
          else empty end,
          if ($unanswered | length) > 0
          then {name: "relocation-unanswered", count: ($unanswered | length), rounds: $unanswered,
                exit_codes: [$judged[] | select(.judgement.outcome == "unanswered") | .answer.exit_code]}
          else empty end]) as $symptoms
    | {verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
       symptoms: $symptoms,
       windows: $window,
       rounds: [$judged[] | {round, leader, source, destination, kill, owners_before, owners_after,
                             exit_code: .answer.exit_code, judgement: .judgement}],
       delivery: $delivery_file}
    ' >"${result}"

verdict="$(jq -r '.verdict' "${result}")"
printf 'relocate-leader-loss verdict: %s\n' "${verdict}"
jq -r '.rounds[] | "round \(.round): \(.judgement.outcome): \(.judgement.reason)"' "${result}"
jq -r '"window results: \(.windows.results) for \(.windows.produced) records, \(.windows.missing.count) missing, \(.windows.repeated.count) repeated, \(.windows.unknown.count) unknown"' "${result}"
jq -r '.symptoms[] | "symptom: \(.name)"' "${result}"
[[ "${verdict}" == pass ]] || exit 1
