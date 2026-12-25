#!/usr/bin/env bash
set -euo pipefail

# Judges the database-failure scenario's storage fault from the observation the scenario recorded
# and the failed node's log. A node whose local database could not write must end its process by
# itself within the exit bound, with status 1 and the fatal report that names that database. A node
# still running at the bound is the defect; what its durable progress did during the stall window
# that followed, while it still owned the stateful work and the fill still held, tells how:
#
#   node-kept-running          the node was still running when the exit bound expired
#   durable-progress-stalled   the source advanced while the node's durable progress did not: for
#                              --fault node-volume neither the stateful group's committed offset nor
#                              any persisted checkpoint revision, for --fault consensus-volume
#                              neither its Raft log nor its applied index, while the other nodes'
#                              log advanced
#   acknowledged-after-failure the committed offset advanced while no persisted checkpoint
#                              revision did, so the node went on answering inputs whose changes
#                              its disk never took
#   fatal-exit-unreported      the node ended by itself, but not with status 1 or without the fatal
#                              report naming its database
#
# Exits 0 when the node ended as it must, 1 when the verdict names symptoms, and 2 when the evidence
# cannot be judged: a fill that did not hold through the stall window, a source that did not
# advance, or a node that kept making durable progress on a full volume, which means the fault did
# not take effect. The result file is written in every case.

usage() {
    cat >&2 <<'EOF'
usage: verify-database-failure.sh --observation FILE --log FILE --result FILE
EOF
}

observation=""
log=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --observation | --log | --result)
            [[ "$#" -ge 2 ]] || { usage; exit 2; }
            case "$1" in
                --observation) observation="$2" ;;
                --log) log="$2" ;;
                --result) result="$2" ;;
            esac
            shift 2
            ;;
        *)
            printf 'unknown argument: %s\n' "$1" >&2
            usage
            exit 2
            ;;
    esac
done
[[ -n "${observation}" && -n "${log}" && -n "${result}" ]] || { usage; exit 2; }

unjudged() {
    jq -n --arg problem "$*" '{verdict: "unjudged", problems: [$problem], symptoms: []}' >"${result}"
    printf 'database-failure evidence cannot be judged: %s\n' "$*" >&2
    exit 2
}

[[ -s "${observation}" ]] || unjudged "the observation ${observation} is missing"
jq -e '
    (.mode == "node-volume" or .mode == "consensus-volume")
    and (.node | type == "string") and (.expected_report | type == "string" and length > 0)
    and (.ended_by_itself | type == "boolean")
    and (.exit_bound_seconds | type == "number") and (.stall_seconds | type == "number")
    and (if .ended_by_itself then (.exit | type == "object") and (.exit.code | type == "number")
         else (.stall | type == "object") and (.stall.start | type == "object")
              and (.stall.end | type == "object") end)
' "${observation}" >/dev/null 2>&1 || unjudged "the observation ${observation} does not hold a complete record"
[[ -f "${log}" ]] || unjudged "the node log ${log} is missing"

report_found=false
if grep -Fq -- "$(jq -r '.expected_report' "${observation}")" "${log}"; then
    report_found=true
fi

judged="$(jq -c --argjson report_found "${report_found}" '
    def number: if type == "string" then tonumber else . end;
    def revisions: map({key: (.branch // "-"), value: (.persisted_revision | if . == null then null else number end)})
                   | from_entries;
    . as $o
    | if $o.ended_by_itself then
        {problems: [],
         symptoms: [
           (if $o.exit.code != 1 or $o.exit.oom_killed == true then
              {name: "fatal-exit-unreported",
               detail: "\($o.node) ended with status \($o.exit.code)\(if $o.exit.oom_killed == true then ", killed for memory" else "" end), not the fatal exit status 1",
               exit_code: $o.exit.code}
            else empty end),
           (if $report_found | not then
              {name: "fatal-exit-unreported",
               detail: "\($o.node) ended without the report \"\($o.expected_report)\"",
               expected_report: $o.expected_report}
            else empty end)]}
      else
        $o.stall as $stall
        | [{name: "node-kept-running",
            detail: "\($o.node) was still running \($o.exit_bound_seconds)s after its \($o.database) database volume filled",
            exit_bound_seconds: $o.exit_bound_seconds}] as $running
        | if $stall.free_blocks_at_end != 0 then
            {problems: ["the fill did not hold through the stall window: \($stall.free_blocks_at_end) block(s) were free at its end"],
             symptoms: $running}
          elif $o.mode == "node-volume" then
            ($stall.start) as $start | ($stall.end) as $end
            | ($start.source_end < $end.source_end) as $source_advanced
            | ($start.owner == $o.node and $end.owner == $o.node) as $owned
            | ($start.committed_offset < $end.committed_offset) as $committed_advanced
            | ($start.checkpoints != null and $end.checkpoints != null) as $revisions_known
            | (if $revisions_known then
                 ($start.checkpoints | revisions) as $before
                 | ($end.checkpoints | revisions) as $after
                 | [$after | to_entries[] | select(.value != null and ($before[.key] == null or .value > $before[.key]))]
                 | length > 0
               else false end) as $revisions_advanced
            | if ($source_advanced | not) then
                {problems: ["the stateful source did not advance during the stall window, so a stall cannot be told from idleness"],
                 symptoms: $running}
              elif ($owned | not) then
                {problems: [], symptoms: $running,
                 note: "the stateful work left \($o.node) during the stall window, so its durable progress there was not judged"}
              elif $revisions_advanced then
                {problems: ["\($o.node) kept writing checkpoint revisions on a full volume, so the fill did not stop its writes"],
                 symptoms: $running}
              elif $committed_advanced and ($revisions_known | not) then
                {problems: ["the stateful group committed \($start.committed_offset) to \($end.committed_offset) while the checkpoints of \($o.node) could not be read, so whether its disk took what it acknowledged is unknown"],
                 symptoms: $running}
              elif $committed_advanced then
                {problems: [],
                 symptoms: ($running + [{name: "acknowledged-after-failure",
                    detail: "the stateful group committed \($start.committed_offset) to \($end.committed_offset) in \($o.stall_seconds)s while no persisted checkpoint revision of \($o.node) advanced",
                    committed_offsets: [$start.committed_offset, $end.committed_offset]}])}
              else
                {problems: [],
                 symptoms: ($running + [{name: "durable-progress-stalled",
                    detail: "the stateful source advanced from \($start.source_end) to \($end.source_end) records in \($o.stall_seconds)s while the committed offset stayed at \($end.committed_offset) and \(if $revisions_known then "no persisted checkpoint revision of \($o.node) advanced" else "the checkpoints of \($o.node) could not be read" end)",
                    source_ends: [$start.source_end, $end.source_end],
                    committed_offset: $end.committed_offset,
                    checkpoints_awaiting_storage: [$start.checkpoints_awaiting_storage, $end.checkpoints_awaiting_storage]}])}
              end
          else
            ($stall.start) as $start | ($stall.end) as $end
            | ($start.cluster.last_log_index < $end.cluster.last_log_index) as $cluster_advanced
            | (if $end.node == null then false
               elif $start.node == null then true
               else ($start.node.last_log_index < $end.node.last_log_index
                     or $start.node.last_applied < $end.node.last_applied) end) as $node_advanced
            | if ($cluster_advanced | not) then
                {problems: ["the other nodes did not append to their Raft log during the stall window, so a stall cannot be told from idleness"],
                 symptoms: $running}
              elif $node_advanced then
                {problems: ["\($o.node) kept appending to its Raft log on a full volume, so the fill did not stop its writes"],
                 symptoms: $running}
              else
                {problems: [],
                 symptoms: ($running + [{name: "durable-progress-stalled",
                    detail: "the other nodes appended through Raft index \($end.cluster.last_log_index) in \($o.stall_seconds)s while \($o.node) \(if $end.node == null then "no longer reported its Raft progress" else "stayed at log index \($end.node.last_log_index), applied \($end.node.last_applied)" end)",
                    cluster_log_index: [$start.cluster.last_log_index, $end.cluster.last_log_index],
                    node: $end.node}])}
              end
          end
      end
    | . + {mode: $o.mode, node: $o.node, ended_by_itself: $o.ended_by_itself, report_found: $report_found,
           exit: $o.exit, stall: $o.stall}
' "${observation}")" || unjudged "the observation ${observation} could not be evaluated"

if [[ "$(jq -r '.problems | length' <<<"${judged}")" != 0 ]]; then
    # Unjudgeable evidence names no symptom; what was seen stays beside the problems.
    jq '. + {verdict: "unjudged", observed_symptoms: .symptoms, symptoms: []}' <<<"${judged}" >"${result}"
    printf 'database-failure evidence cannot be judged: %s\n' "$(jq -r '.problems | join("; ")' <<<"${judged}")" >&2
    exit 2
fi
jq '. + {verdict: (if (.symptoms | length) == 0 then "pass" else "fail" end)} | del(.problems)' \
    <<<"${judged}" >"${result}"
if [[ "$(jq -r '.verdict' "${result}")" == pass ]]; then
    printf 'database-failure: %s ended by itself with the fatal report\n' "$(jq -r '.node' "${result}")"
    exit 0
fi
jq -r '.symptoms[] | "database-failure symptom \(.name): \(.detail)"' "${result}"
exit 1
