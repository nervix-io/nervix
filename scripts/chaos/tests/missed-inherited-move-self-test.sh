#!/usr/bin/env bash
set -euo pipefail

# Self-test of the missed-inherited-move scenario: its option checks, its record generator, when it
# takes a step's records for confirmed, what it waits for while the window node is away, the results
# it expects from the accepted records, and its strict verdict over synthetic ledgers. The nodes'
# parts, the moves a run waits for and the outage are the missed-move scenario's, and
# missed-move-self-test.sh covers them. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'missed-inherited-move self-test failed: %s\n' "$*" >&2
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

grep -Fq 'missed-inherited-move' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits missed-inherited-move'
expect_setup_rejection 'missed-inherited-move takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-inherited-move --image fixture --fault owner-partition
expect_setup_rejection 'one node cannot be cut off' 'missed-inherited-move requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-inherited-move --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'missed-inherited-move names no symptom branches-returned' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-inherited-move --image fixture \
    --expect-failure readings-lost,branches-returned

# --- The record generator ------------------------------------------------------------------------

steps=(first early late staying completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-missed-inherited-move.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/produced.ndjson"
# The branches in the order of their former partitions, 0 to 3.
early=(beta zeta alpha gamma)
late=(mu pi lambda delta)
staying=(omega acme epsilon chi)
jq -e -s --args '
    ($ARGS.positional | [.[:8], .[8:]]) as [$moving, $staying]
    | (map(.record | select(.content == "reading")) | group_by(.branch_name)
       | map({(.[0].branch_name): map(.sequence)}) | add)
        == (reduce $moving[] as $branch ({}; .[$branch] = [range(1; 6)])
            | reduce $staying[] as $branch (.; .[$branch] = [1, 2, 3]))
    and (map(.record.event_id) | unique | length) == 56 and all(.record.value == .record.sequence)
    and .[0].record.event_id == "run-grown-beta-1"
' "${early[@]}" "${late[@]}" "${staying[@]}" <"${tmp_dir}/produced.ndjson" >/dev/null \
    || fail 'the steps do not send each branch its readings once and in order'
# Whether STEP sends the record CONTENT with SEQUENCE of each of BRANCHES to the partition of its
# former one, or to the one OFFSET further on, and nothing else.
sends() {
    local step="$1"
    local content="$2"
    local sequence="$3"
    local offset="$4"
    shift 4
    jq -e -s --arg content "${content}" --argjson sequence "${sequence}" --argjson offset "${offset}" --args '
        map([.partition, .record.branch_name, .record.content, .record.sequence])
        == [$ARGS.positional | to_entries[] | [.key % 4 + $offset, .value, $content, $sequence]]' "$@" \
        <"${tmp_dir}/${step}.ndjson" >/dev/null
}
sends first reading 1 0 "${early[@]}" "${late[@]}" \
    || fail 'the first step does not open the window of every branch that moves in its former partition'
sends early reading 2 4 "${early[@]}" || fail 'the early step does not move one branch of each former partition'
sends late note 0 4 "${late[@]}" || fail 'the late step does not move the other branches with a note alone'
sends staying reading 1 0 "${staying[@]}" || fail 'the staying step does not open a new branch in each former partition'
jq -e -s --args '
    ($ARGS.positional | to_entries | map({(.value): (.key % 4 + (if .key < 8 then 4 else 0 end))}) | add) as $places
    | all(.partition == $places[.record.branch_name])
' "${early[@]}" "${late[@]}" "${staying[@]}" <"${tmp_dir}/completion.ndjson" >/dev/null \
    || fail 'the completion step does not send every branch its readings where it lies by then'

# --- The steps -----------------------------------------------------------------------------------

(
    # The steps read the broker's answers, which the test writes in its place.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-inherited-move
    unset CHAOS_STATE_SNAPSHOT_INTERVAL
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../missed-inherited-move-scenario.sh
    source "${chaos_dir}/missed-inherited-move-scenario.sh"
    case_dir="${tmp_dir}/case"
    mkdir -p "${case_dir}"
    [[ "${missed_move_look_seconds}" == 30 ]] || fail 'the scenario does not keep the default snapshot interval'
    epoch_ms() {
        printf '1000\n'
    }

    # A step is confirmed once the source's group has committed every partition to its end.
    broker_ends=''
    broker_group=''
    broker_offset_query() {
        case "$1" in
            */kafka-get-offsets.sh) [[ -n "${broker_ends}" ]] && printf '%s\n' "${broker_ends}" ;;
            */kafka-consumer-groups.sh) printf '%s\n' "${broker_group}" ;;
        esac
    }
    topic_end_offset() {
        [[ "$1" == chaos_grown_totals ]] && printf '3\n'
    }
    header='GROUP       TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID'
    settled() {
        branch_saves_settled "${case_dir}" step "$1"
    }
    broker_ends='chaos_grown_input:0:2'$'\n''chaos_grown_input:1:0'$'\n''chaos_grown_input:4:1'
    broker_group="${header}"$'\n''chaos_grown chaos_grown_input 0 2 2 0 a /1 b'$'\n''chaos_grown chaos_grown_input 1 - 0 - a /1 b'$'\n''chaos_grown chaos_grown_input 4 1 1 0 a /1 b'
    settled 3 || fail 'a source that confirmed every partition is not taken for settled'
    settled 4 && fail 'a step whose results are missing passes for settled'
    broker_group="${header}"$'\n''chaos_grown chaos_grown_input 0 2 2 0 a /1 b'$'\n''chaos_grown chaos_grown_input 4 - 1 - a /1 b'
    settled 3 && fail 'a source that has not confirmed a new partition passes for settled'
    broker_group=''
    settled 3 && fail 'a source without a group passes for settled'
    broker_ends=''
    settled 3 && fail 'a topic whose end is unknown passes for settled'
    jq -e -s 'length == 4 and .[0] == {at_ms: 1000, step: "step", input_end: 3, committed: 3, output_end: 3, expected_results: 3}
              and .[2].committed == 2 and .[3].committed == 0' "${case_dir}/settle.ndjson" >/dev/null \
        || fail 'the observations of a step are not kept'
    exit 0
) || exit 1

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-inherited-move
    # shellcheck source=../missed-inherited-move-scenario.sh
    source "${chaos_dir}/missed-inherited-move-scenario.sh"
    output="${tmp_dir}/observed"

    # The late branches are at their new partitions, and the former ones gave them up.
    missed_move_taken_over() {
        [[ "$2" == 2 && "${taken_over}" == true ]]
    }
    held() {
        jq -n --argjson held "$1" '{units: [range(0; 4) | {kind: "parametrizer", unit: ., held: (if . == 2 then $held else 0 end)},
                                            {kind: "parametrizer", unit: (. + 4), held: 0},
                                            {kind: "window_processor", unit: ., unavailable: "unavailable (owner_unavailable)"}]}' \
            >"${output}.json"
    }
    taken_over=true
    held 0
    missed_inherited_move_given_up "${output}" || fail 'late branches the former partitions gave up are not taken as such'
    held 1
    missed_inherited_move_given_up "${output}" && fail 'a late branch its former partition still has passes for one it gave up'
    taken_over=false
    held 0
    missed_inherited_move_given_up "${output}" && fail 'late branches that did not move pass for ones that did'

    # The late branches move with their notes, and a run whose late branches stay says so.
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    wait_for() {
        shift 2
        "$@"
    }
    branch_saves_send() {
        printf '%s\n' "$2" >"${tmp_dir}/sent.txt"
    }
    missed_inherited_move_given_up() {
        [[ "$1" == */late && "${given_up}" == true ]]
    }
    given_up=true
    (missed_inherited_move_late "${tmp_dir}") || fail 'late branches that moved with their notes are refused'
    [[ "$(<"${tmp_dir}/sent.txt")" == late ]] || fail 'the late branches do not send their notes'
    given_up=false
    (missed_inherited_move_late "${tmp_dir}") && fail 'late branches that stayed pass'
    grep -Fq 'product the late branches did not move' "${tmp_dir}/failure.txt" \
        || fail 'a run whose late branches stayed does not say why'
    exit 0
) || exit 1

# --- The ledgers and the verdict -----------------------------------------------------------------

jq -c '.record' "${tmp_dir}/produced.ndjson" >"${tmp_dir}/accepted.ndjson"
# The results the window makes of the readings in FILE.
results() {
    jq -c 'select(.content == "reading")' "$1" | jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/exact.ndjson"
jq -c 'select(.content == "note")' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/exact-notes.ndjson"

# The findings of a run whose window produced RESULTS, whose notes left as NOTES, and whose change
# FINISHED or not, one per line.
findings() (
    local results="$1"
    local notes="$2"
    local finished="$3"
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-inherited-move
    # shellcheck source=../missed-inherited-move-scenario.sh
    source "${chaos_dir}/missed-inherited-move-scenario.sh"
    recovery_fail() {
        fail "$2"
    }
    recovery_finding() {
        printf '%s\n' "$2"
    }
    branch_saves_phase() {
        return 0
    }
    missed_inherited_move_source_progress() {
        jq -n --argjson end "$(wc -l <"${tmp_dir}/accepted.ndjson")" '{end: $end, committed: $end}'
    }
    kcat() {
        [[ " $* " == *' -t chaos_grown_input -o beginning -c 56 '* ]] || return 1
        cat "${tmp_dir}/accepted.ndjson"
    }
    branch_saves_read_topic() {
        case "$1" in
            chaos_grown_totals) cp "${results}" "$2" ;;
            chaos_grown_notes) cp "${notes}" "$2" ;;
        esac
    }
    local judged="${tmp_dir}/judged"
    rm -rf "${judged}"
    mkdir -p "${judged}" "${tmp_dir}/results"
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${judged}/change.json"
    missed_inherited_move_verify "${judged}"
)
judged() {
    local case_name="$1"
    shift
    findings "$@" >"${tmp_dir}/findings.txt" || fail "${case_name} could not be judged"
    diff - "${tmp_dir}/findings.txt" || fail "${case_name} is not judged by what it shows"
}

judged 'an exact run' "${tmp_dir}/exact.ndjson" "${tmp_dir}/exact-notes.ndjson" true </dev/null
jq -e '. == {scenario: "missed-inherited-move", verdict_file: "missed-inherited-move/verdict.json", verdict: "pass", symptoms: []}' \
    "${tmp_dir}/judged/verdict.json" >/dev/null || fail 'the exact ledgers did not pass'
jq -e -s --args '
    map({branch_name, sequence, samples, total, readings: (.readings | length)})
    == [($ARGS.positional | sort)[] | {branch_name: ., sequence: 3, samples: 3, total: 6, readings: 3}]
' "${early[@]}" "${late[@]}" "${staying[@]}" <"${tmp_dir}/judged/expected-totals.ndjson" >/dev/null \
    || fail 'the expected results are not the first three readings of every branch'

# The window node deleted the windows of the late branches, which went on without their first reading.
jq -c 'select(.event_id | test("^run-grown-(mu|pi|lambda|delta)-1$") | not)' "${tmp_dir}/accepted.ndjson" \
    >"${tmp_dir}/remembered.ndjson"
results "${tmp_dir}/remembered.ndjson" >"${tmp_dir}/forgotten.ndjson"
[[ "$(wc -l <"${tmp_dir}/forgotten.ndjson")" -eq "$(wc -l <"${tmp_dir}/exact.ndjson")" ]] \
    || fail 'a branch that lost its first reading does not complete a window'
judged 'a run that lost readings' "${tmp_dir}/forgotten.ndjson" "${tmp_dir}/exact-notes.ndjson" false <<'FINDINGS'
window-results; see missed-inherited-move/verdict.json
readings-lost run-grown-mu-1 run-grown-pi-1 run-grown-lambda-1 run-grown-delta-1; see missed-inherited-move/verdict.json
change-unfinished; see missed-inherited-move/verdict.json
FINDINGS

sed 1d "${tmp_dir}/exact-notes.ndjson" >"${tmp_dir}/missing-note.ndjson"
judged 'a run that lost a note' "${tmp_dir}/exact.ndjson" "${tmp_dir}/missing-note.ndjson" true \
    <<<'note-results; see missed-inherited-move/verdict.json'
{ cat "${tmp_dir}/exact-notes.ndjson"; head -1 "${tmp_dir}/exact-notes.ndjson"; } >"${tmp_dir}/repeated-note.ndjson"
judged 'a run that sent a note twice' "${tmp_dir}/exact.ndjson" "${tmp_dir}/repeated-note.ndjson" true \
    <<<'note-results; see missed-inherited-move/verdict.json'
sed 1d "${tmp_dir}/exact.ndjson" >"${tmp_dir}/missing-result.ndjson"
judged 'a run that lost a result' "${tmp_dir}/missing-result.ndjson" "${tmp_dir}/exact-notes.ndjson" true \
    <<<'window-results; see missed-inherited-move/verdict.json'

printf 'missed-inherited-move self-test passed\n'
