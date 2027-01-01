#!/usr/bin/env bash
set -euo pipefail

# Judges the state inspection evidence of a stateful run with --inspect-state. The evidence
# directory holds context.json and, for each of the milestone, the outage, the failover and the
# recovery, the observations state-inspection-observation.jq wrote under <phase>/reads; the
# failover and the recovery also hold the DESCRIBE placement (placement.json) at that time.
#
# Every table must agree with itself. A read of the outage is answered, or is refused as
# owner_unavailable, not_ready or deadline. After the fault, a relay profile, a deduplicator key, a
# guest checkpoint and the rows the reorderer held at the milestone are still reported, the
# reorderer and the correlator hold nothing their input never carried, the rows produced after
# recovery are held, and the milestone's continuation goes on after the last key its page returned:
# it leaves out none of the milestone's other keys and returns none of the page's keys again.
#
# Exit status: 0 when the evidence passes, 1 when it fails a check (the result lists every failure),
# 2 when the evidence is incomplete or unreadable.

usage() {
    printf 'usage: verify-inspection-evidence.sh --evidence DIRECTORY --result FILE\n' >&2
}

unusable() {
    printf 'inspection evidence is unusable: %s\n' "$*" >&2
    exit 2
}

evidence=""
result=""
while (($# > 0)); do
    case "$1" in
        --evidence)
            [[ $# -ge 2 ]] || { usage; exit 2; }
            evidence="$2"
            shift 2
            ;;
        --result)
            [[ $# -ge 2 ]] || { usage; exit 2; }
            result="$2"
            shift 2
            ;;
        *)
            usage
            exit 2
            ;;
    esac
done
[[ -n "${evidence}" && -n "${result}" ]] || { usage; exit 2; }

for required in context.json failover/placement.json recovered/placement.json; do
    [[ -s "${evidence}/${required}" ]] || unusable "missing ${required}"
done

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# Writes a JSON array of the observations under DIRECTORY to OUTPUT, leaving out the raw answers
# kept beside them.
collect_observations() {
    local dir="$1"
    local output="$2"
    local files=()
    local file
    if [[ -d "${dir}" ]]; then
        for file in "${dir}"/*.json; do
            [[ -e "${file}" && "${file}" != *.document.json ]] || continue
            files+=("${file}")
        done
    fi
    if ((${#files[@]} == 0)); then
        printf '[]\n' >"${output}"
    else
        jq -s '.' "${files[@]}" >"${output}"
    fi
}

for phase_dir in milestone outage failover recovered; do
    collect_observations "${evidence}/${phase_dir}/reads" "${work}/${phase_dir}.json" \
        || unusable "the ${phase_dir} observations could not be read"
done

jq -n \
    --slurpfile context "${evidence}/context.json" \
    --slurpfile milestone "${work}/milestone.json" \
    --slurpfile outage "${work}/outage.json" \
    --slurpfile failover "${work}/failover.json" \
    --slurpfile recovered "${work}/recovered.json" \
    --slurpfile failover_placement "${evidence}/failover/placement.json" \
    --slurpfile recovered_placement "${evidence}/recovered/placement.json" \
    '
    def families: ["relay", "deduplicator", "window", "reorderer", "correlator", "wasm", "inferencer"];
    def entity_name:
        {relay: "RELAY chaos_profiles", deduplicator: "DEDUPLICATOR chaos_dedup",
         window: "WINDOW PROCESSOR chaos_window", reorderer: "REORDERER chaos_reorderer",
         correlator: "CORRELATOR chaos_correlator", wasm: "WASM PROCESSOR chaos_counter",
         inferencer: "INFERENCER chaos_running"}[.];
    # The owner of each execution unit of FAMILY, or of its only one.
    def placed_owners($placement; $family):
        $placement[$family | entity_name]
        | if (.units | length) > 0 then (.units | map({unit, owner}) | sort_by(.unit)) else .owner end;
    def read_label: "\(.phase) read of \(.family)";
    def allowed_refusal: . == "owner_unavailable" or . == "not_ready" or . == "deadline";
    def pairs($section): [.rows[] | select(.section == $section) | {branch, sequence: .fields.sequence}] | unique;
    def batch_pairs: [.[] | {branch: .branch_name, sequence}] | unique;
    def pair_text: map("\(.branch)/\(.sequence)") | join(", ");
    def outcome_text:
        if .status == "table" then "a table"
        else .status + (if .rejection != null then " as " + .rejection else "" end)
             + (if .error != null then ": " + .error else "" end) end;

    # A state table agrees with itself: its rows match, every branch is one the graph created, and
    # nothing it selected was left unread.
    def table_failures:
        read_label as $label
        | if .status != "table" then ["the \($label) was \(outcome_text)"]
          else
            [ (if (.rows | length) != .rows_count
               then "the \($label) carries \(.rows | length) rows for a row count of \(.rows_count)" else empty end),
              (if any(.rows[]; .branch != null and .branch != "alpha" and .branch != "beta")
               then "the \($label) reports a branch the graph never created" else empty end),
              (if .continuation != null
               then "the \($label) left selected state unread" else empty end) ]
          end;

    def profile_failures($version):
        read_label as $label | . as $observation
        | [ ("alpha", "beta") as $branch
            | if any($observation.rows[]; .section == "record" and .branch == $branch
                      and .fields.branch_name == $branch
                      and (.fields.profile_version | type) == "number" and .fields.profile_version >= $version)
              then empty else "the \($label) holds no profile of version \($version) or later for \($branch)" end ];
    def listed_keys: [.rows[] | select(.section == "keys") | {branch, key: .fields.dedup_key}];
    def dedup_keys: listed_keys | unique;
    # The read of the milestone`s continuation after recovery, beside the milestone`s complete read
    # and the first page the continuation came with.
    def resumed_failures($milestone; $first_page):
        read_label as $label
        | listed_keys as $listed
        | (($milestone | dedup_keys) - ($first_page | dedup_keys) - $listed) as $left_out
        | ($first_page | dedup_keys | map(select(. as $key | $listed | index([$key]) != null))) as $again
        | (($listed | length) - ($listed | unique | length)) as $twice
        | [ (if ($left_out | length) > 0
             then "the \($label) left out \($left_out | length) keys of the milestone, such as \($left_out[0].branch)/\($left_out[0].key)" else empty end),
            (if ($again | length) > 0
             then "the \($label) returned \($again | length) keys of the first page again, such as \($again[0].branch)/\($again[0].key)" else empty end),
            (if $twice > 0 then "the \($label) returned \($twice) keys twice" else empty end) ];
    def durable_key_failures($milestone):
        read_label as $label
        | ((($milestone | dedup_keys) - dedup_keys)) as $lost
        | if ($lost | length) == 0 then []
          else ["the \($label) no longer remembers \($lost | length) keys durable at the milestone, such as \($lost[0].branch)/\($lost[0].key)"] end;
    def branch_failures($section; $what):
        read_label as $label | . as $observation
        | [ ("alpha", "beta") as $branch
            | if any($observation.rows[]; ($section == null or .section == $section) and .branch == $branch)
              then empty else "the \($label) reports no \($what) of \($branch)" end ];
    def guest_failures:
        read_label as $label
        | ([.rows[] | select(.section == "header")] | length) as $count
        | [ (if $count != 2 then "the \($label) lists the guest state of \($count) branches instead of both" else empty end),
            (if any(.rows[]; .section == "header" and .fields.latest_save_failed == true) then "the \($label) reports a failed guest save" else empty end) ];
    # A reorderer section or a correlator side holds all of REQUIRED and nothing outside ALLOWED.
    def held_failures($section; $required; $allowed):
        read_label as $label | pairs($section) as $held
        | (($required | batch_pairs) - $held) as $missing
        | ($held - ($allowed | batch_pairs)) as $foreign
        | [ (if ($missing | length) > 0 then "the \($label) does not hold \($missing | pair_text) in \($section)" else empty end),
            (if ($foreign | length) > 0 then "the \($label) holds \($foreign | pair_text) in \($section), which its input never carried" else empty end) ];

    # What a table must report of the graph`s state. At the milestone the state is known exactly; after
    # the fault, what the milestone made durable must remain and the held rows must come from the input.
    # The one state replica follows what the reorderer and the correlator hold, so the server that
    # took either over still holds every row of the milestone. A planned move after that cuts them, so
    # they are required after recovery only while the owners stay as the failover left them.
    def held_batch_failures($family; $section; $context; $stage):
        ($context.batches.held) as $held
        | ($held + $context.batches.recovered) as $carried
        | if $stage != "recovered" then held_failures($section; $held; $held)
          elif placed_owners($failover_placement[0]; $family) == placed_owners($recovered_placement[0]; $family)
          then held_failures($section; $carried; $carried)
          else held_failures($section; $context.batches.recovered; $carried) end;
    def content_failures($context; $milestone_reads; $stage):
        if .status != "table" then []
          elif .family == "relay" then profile_failures($context.profile_milestone)
          elif .family == "deduplicator" then
              if $stage == "milestone" then branch_failures("keys"; "remembered key")
              else durable_key_failures($milestone_reads.deduplicator) end
          elif .family == "window" then
              if $stage == "milestone" then branch_failures("rows"; "retained row") else [] end
          elif .family == "reorderer" then
              held_batch_failures("reorderer"; "pending"; $context; $stage)
          elif .family == "correlator" then
              held_batch_failures("correlator"; "left"; $context; $stage)
              + (if any(.rows[]; .section == "right") then ["the \(read_label) holds a right side that was never sent"] else [] end)
          elif .family == "wasm" then guest_failures
          elif .family == "inferencer" then
              if $stage == "milestone" then branch_failures(null; "carried state") else [] end
          else [] end;

    def reads_of($observations; $family; $phase):
        [$observations[] | select(.family == $family and .phase == $phase)] | sort_by(.started_ms);

    $context[0] as $context
    | $milestone[0] as $milestone_observations
    | (reduce families[] as $family ({}; .[$family] = (reads_of($milestone_observations; $family; "milestone") | first)))
        as $milestone_reads
    | (reads_of($milestone_observations; "deduplicator"; "continuation") | first) as $first_page
    | (reads_of($recovered[0]; "deduplicator"; "resumed") | first) as $resumed
    | [ (families[] as $family
          | (reads_of($milestone_observations; $family; "milestone") | length) as $count
          | if $count != 1 then "\($count) milestone reads of \($family)" else empty end),
        (families[] as $family
          | (reads_of($outage[0]; $family; "outage") | length) as $count
          | if $count != 1 then "\($count) outage reads of \($family)" else empty end),
        (families[] as $family
          | if (reads_of($failover[0]; $family; "failover") | length) == 0 then "no failover read of \($family)" else empty end),
        (families[] as $family
          | (reads_of($recovered[0]; $family; "recovered") | length) as $count
          | if $count != 1 then "\($count) recovery reads of \($family)" else empty end),
        (if $first_page == null then "no first page of the milestone deduplicator keys" else empty end) ]
      as $missing
    | if ($missing | length) > 0 then {verdict: "unusable", missing: $missing, failures: []}
      else
        [ # The milestone: every family is answered with exact, known state.
          (families[] as $family
           | $milestone_reads[$family]
           | table_failures + content_failures($context; $milestone_reads; "milestone")
           | .[]),
          (if $first_page.status != "table" or $first_page.continuation == null
           then "the first page of two deduplicator keys at the milestone carried no continuation" else empty end),
          # The outage: a typed refusal, or an answer.
          (families[] as $family
           | reads_of($outage[0]; $family; "outage")[0]
           | if .status == "rejected" then
                 (if (.rejection | allowed_refusal) then empty
                  else "the outage read of \($family) was refused as \(.rejection), not as owner_unavailable, not_ready or deadline" end)
             else table_failures[] end),
          # The failover: refusals until the survivors serve the state, then the new owner answers.
          (families[] as $family
           | reads_of($failover[0]; $family; "failover") as $attempts
           | ([$attempts[:-1][] | select(.status != "rejected" or (.rejection | allowed_refusal | not))
               | "a failover read of \($family) before its table was \(outcome_text)"] | .[]),
             ($attempts[-1]
              | table_failures + content_failures($context; $milestone_reads; "failover")
              | .[])),
          # The recovery: the current owner answers and still reports the durable state.
          (families[] as $family
           | reads_of($recovered[0]; $family; "recovered")[0]
           | table_failures + content_failures($context; $milestone_reads; "recovered")
           | .[]),
          (if $resumed == null then "the milestone continuation was not resumed after recovery"
           else $resumed
             | (table_failures
                + (if .status == "table" then resumed_failures($milestone_reads.deduplicator; $first_page) else [] end))
             | .[] end) ]
        as $failures
        | {verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
           state_owner: $context.state_owner,
           outage: (reduce families[] as $family ({};
               .[$family] = (reads_of($outage[0]; $family; "outage")[0] | {status, rejection}))),
           failover_refusals: (reduce families[] as $family ({};
               .[$family] = [reads_of($failover[0]; $family; "failover")[:-1][] | .rejection // .status])),
           resumed_continuation: ($resumed | {status, rejection, keys: (.rows_count // null)}),
           failures: $failures}
      end
    ' >"${result}" || unusable "the verdict could not be computed from the evidence"

verdict="$(jq -r '.verdict' "${result}")"
case "${verdict}" in
    pass) exit 0 ;;
    fail)
        jq -r '.failures[]' "${result}" >&2
        exit 1
        ;;
    *)
        jq -r '.missing[]' "${result}" >&2
        exit 2
        ;;
esac
