#!/usr/bin/env bash
set -euo pipefail

# Self-test of the reset-moving-keys scenario: its option checks, its records and the customers its
# counts move, what it waits for, how it holds the readings until the reset begins, what it takes for a
# reset that succeeded and a change that ended, when a reset came, how the rounds correct that, the
# rounds without a reset, and its strict verdict over synthetic ledgers. Every check runs without Docker
# or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'reset-moving-keys self-test failed: %s\n' "$*" >&2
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

grep -Eq '^reset-moving-keys ' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'the scenario list omits reset-moving-keys'
expect_setup_rejection 'reset-moving-keys runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/chaos.sh" run reset-moving-keys --image fixture --nodes 2
expect_setup_rejection 'reset-moving-keys takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario reset-moving-keys --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'reset-moving-keys names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario reset-moving-keys --image fixture \
    --expect-failure kept-state,lost-records

# --- The functions under test --------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
scenario=reset-moving-keys
run_id=run
script_dir="${chaos_dir}"
cli_host=nervix-1
CHAOS_PASSWORD=secret
overall_deadline=$((SECONDS + 300))
case_dir="${artifact_dir}/reset-moving-keys"
mkdir -p "${artifact_dir}"/{results,fixtures,traffic} "${case_dir}"
# shellcheck source=../reset-moving-keys-scenario.sh
source "${chaos_dir}/reset-moving-keys-scenario.sh"
phase() { :; }
# Waits as run-baseline.sh does, for two tries.
wait_for() {
    shift 2
    "$@" || "$@"
}

# --- The records ---------------------------------------------------------------------------------

# What the run produces lands in produced.txt, and in its topic as FILE.ndjson of topics/.
mkdir -p "${tmp_dir}/topics"
burst_load_produce() {
    printf '%s %s %s %s\n' "$1" "$2" "$(wc -l <"$3")" "${4:-at-once}" >>"${tmp_dir}/produced.txt"
    cat "$3" >>"${tmp_dir}/topics/$2.ndjson"
}
burst_load_read_topic() {
    cat "${tmp_dir}/topics/$1.ndjson" >"$2"
}
reset_keys_send 4
: >"${tmp_dir}/topics/chaos_reset_greetings.ndjson"
! reset_keys_greet "${case_dir}" 1 6 || fail 'a round went on without its greetings'
cp "${tmp_dir}/topics/chaos_reset_greeting_input.ndjson" "${tmp_dir}/topics/chaos_reset_greetings.ndjson"
reset_keys_arrived chaos_reset_greetings "${case_dir}/greetings.ndjson" 384 || fail 'every greeting arrived, and the run waits on'
reset_keys_send 6
[[ "$(<"${tmp_dir}/produced.txt")" == 'reset-moving-keys-ack chaos_reset_ack_input 192 at-once
reset-moving-keys-no_ack chaos_reset_no_ack_input 192 at-once
reset-moving-keys-greeting chaos_reset_greeting_input 384 at-once
reset-moving-keys-ack chaos_reset_ack_input 192 at-once
reset-moving-keys-no_ack chaos_reset_no_ack_input 192 at-once' ]] || fail "the run sent other records: $(<"${tmp_dir}/produced.txt")"
[[ "${reset_keys_sequence} ${reset_keys_readings}" == '3 768' ]] \
    || fail "the run counts ${reset_keys_readings} readings under ${reset_keys_sequence} numbers"
cat "${tmp_dir}"/topics/chaos_reset_{ack,no_ack}_input.ndjson >"${tmp_dir}/readings.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 1152 and all(.source == (.branch_name | sub("-[0-9]+$"; "")))' \
    "${tmp_dir}/readings.ndjson" "${tmp_dir}/topics/chaos_reset_greetings.ndjson" >/dev/null \
    || fail 'the records of a run do not each have an event id and the source of their customer'
jq -e -s 'group_by(.branch_name) | length == 384 and all(map(.sequence) == [0, 2])
    and (map(select(.[0].placed_in != .[1].placed_in)) | length) == 256' "${tmp_dir}/readings.ndjson" >/dev/null \
    || fail 'the change from four to six partitions does not move two customers of three'
jq -e -s 'map(select(.sequence == 2 and .placed_in > 3)) | length == 128' "${tmp_dir}/readings.ndjson" >/dev/null \
    || fail 'the partitions that only the larger count has do not take a third of the customers'

# A record that came out twice does not stand for one that did not.
head -n 767 "${tmp_dir}/readings.ndjson" >"${tmp_dir}/topics/chaos_reset_counts.ndjson"
head -n 1 "${tmp_dir}/readings.ndjson" >>"${tmp_dir}/topics/chaos_reset_counts.ndjson"
! reset_keys_settle "${case_dir}" 1 || fail 'a repeated reading was taken for the missing one'
tail -n 1 "${tmp_dir}/readings.ndjson" >>"${tmp_dir}/topics/chaos_reset_counts.ndjson"
reset_keys_settle "${case_dir}" 1 || fail 'the run waits on although every reading was counted'

# --- The reset and the readings around it --------------------------------------------------------

[[ "$(reset_keys_seconds 1250) $(reset_keys_seconds 40) $(reset_keys_seconds -300)" == '1.250 0.040 0.000' ]] \
    || fail 'milliseconds were printed as other seconds'

# The admin container of these checks runs the shell the scenario gives it with a CLI that says
# CLI_SAYS and exits with CLI_STATUS.
mkdir -p "${tmp_dir}/bin"
cat >"${tmp_dir}/bin/nervix-cli" <<'CLI'
#!/bin/sh
date +%s%N >"${CLI_RAN}"
printf '%s\n' "$*" >"${CLI_RAN}.arguments"
printf '%s\n' "${CLI_SAYS}"
exit "${CLI_STATUS}"
CLI
chmod +x "${tmp_dir}/bin/nervix-cli"
helper_request() {
    [[ "$1" == admin ]] || return 1
    shift
    CLI_RAN="${tmp_dir}/cli-ran" CLI_SAYS="${cli_says}" CLI_STATUS="${cli_status}" PATH="${tmp_dir}/bin:${PATH}" "$@"
}
cli_says="resetting WASM processor 'reading_counter' state"
cli_status=0
reset_keys_reset "${case_dir}" 0.000 || fail 'a reset that succeeded was refused'
[[ "$(head -n 1 "${case_dir}/reset.txt")" == 'the readings may leave' ]] || fail 'the reset does not say when its CLI is up'
grep -Fxq -- '--server http://nervix-1:47391 --domain chaos_reset --password secret --command RESET WASM PROCESSOR reading_counter STATE FOR ALL BRANCHES;' \
    "${tmp_dir}/cli-ran.arguments" || fail "the CLI was asked for something else: $(<"${tmp_dir}/cli-ran.arguments")"
cli_status=1
! reset_keys_reset "${case_dir}" 0.000 || fail 'a CLI that failed counts as a reset'
cli_status=0
cli_says='Error: the reset was committed but is not usable'
! reset_keys_reset "${case_dir}" 0.000 || fail 'a reset that reports an error counts as one that succeeded'

# The producers of a crossing wait for the reset's CLI, and each side can be the first by a given time.
burst_load_produce() {
    [[ "${4:-}" == held ]] || return 1
    : >"${tmp_dir}/holds-$1"
    while [[ ! -e "$5" ]]; do sleep 0.01; done
    date +%s%N >"${tmp_dir}/left-$1"
}
burst_load_holds() {
    [[ -e "${tmp_dir}/holds-$1" ]]
}
wait_for() {
    shift 2
    until "$@"; do sleep 0.01; done
}
# Crosses with the reset DELAY_MS after the readings, and prints how much later it ran, in milliseconds.
crossed() {
    rm -f "${tmp_dir}"/holds-* "${tmp_dir}"/left-* "${case_dir}/reset.txt" "${case_dir}/release"
    reset_keys_cross "${case_dir}" 6 "$1" || return 1
    local left ran
    left="$(sort -n "${tmp_dir}"/left-* | tail -n 1)"
    ran="$(<"${tmp_dir}/cli-ran")"
    printf '%d\n' $(((ran - left) / 1000000))
}
cli_says="resetting WASM processor 'reading_counter' state"
later="$(crossed 700)" || fail 'a crossing with a reset that succeeded was refused'
((later > 300)) || fail "a reset 700 ms after the readings ran ${later} ms after them"
later="$(crossed -700)" || fail 'a crossing whose reset begins first was refused'
((later < -300)) || fail "a reset 700 ms before the readings ran ${later} ms after them"
cli_status=1
! crossed 0 >/dev/null || fail 'a crossing whose reset failed was accepted'

# --- The end of a change --------------------------------------------------------------------------

run_cli() {
    [[ "$1" == chaos_reset && "$2" == 'DESCRIBE PARAMETRIZER by_counter_key;' ]] || return 1
    printf '%s\n' "${description[@]}"
}
description=('partitions: 6' 'partition epoch: 2')
reset_keys_change_ended 6 "${tmp_dir}/answer.txt" || fail 'a change that ended goes on'
! reset_keys_change_ended 4 "${tmp_dir}/answer.txt" || fail 'a change to another count ended'
description+=('previous partitions: 4')
! reset_keys_change_ended 6 "${tmp_dir}/answer.txt" || fail 'a change that still has previous partitions ended'

# --- A round without a reset ---------------------------------------------------------------------

# Two readings of every customer were sent and counted so far, and everything the round sends is
# counted at once.
reset_keys_sequence=3
reset_keys_readings=768
run_cli() {
    printf '%s\n' "$2" >>"${tmp_dir}/asked.txt"
    [[ "$2" != DESCRIBE* ]] || printf '%s\n' "${description[@]}"
}
burst_load_produce() {
    printf '%s %s\n' "$1" "${4:-at-once}" >>"${tmp_dir}/sent.txt"
    cat "$3" >>"${tmp_dir}/topics/chaos_reset_counts.ndjson"
}
wait_for() {
    shift 2
    "$@"
}
description=('partitions: 4' 'partition epoch: 3')
: >"${case_dir}/rounds.ndjson"
reset_keys_round "${case_dir}" 4 4 null || fail 'a round without a reset broke'
[[ "$(<"${case_dir}/rounds.ndjson")" == '{"round":4,"count":4,"delay_ms":null,"greeting":null,"crossing":null,"after":3,"reset":null,"delivered":true,"ended":true}' ]] \
    || fail "a round without a reset left another record: $(<"${case_dir}/rounds.ndjson")"
[[ "$(<"${tmp_dir}/asked.txt")" == 'ALTER PARAMETRIZER by_counter_key SET PARTITIONS 4;
DESCRIBE PARAMETRIZER by_counter_key;' ]] || fail "a round without a reset asked for something else: $(<"${tmp_dir}/asked.txt")"
[[ "$(<"${tmp_dir}/sent.txt")" == 'reset-moving-keys-ack at-once
reset-moving-keys-no_ack at-once' ]] || fail "a round without a reset sent something else: $(<"${tmp_dir}/sent.txt")"
description+=('previous partitions: 6')
! reset_keys_round "${case_dir}" 5 4 null || fail 'a round whose change did not end counts as one that did'
[[ "$(jq -c '[.reset, .delivered, .ended]' "${case_dir}/rounds.ndjson" | tail -n 1)" == '[null,true,false]' ]] \
    || fail 'the record of a round does not say that its change did not end'

# --- The judge of the rounds ---------------------------------------------------------------------

# One round with the readings 0 before it, 2 across its reset and 3 after it. Every line names a
# customer, the partitions of its first two readings, and SEQUENCE:COUNT of each output in order.
outputs() {
    local customer from to entry
    while read -r customer from to entry; do
        local output
        for output in ${entry}; do
            jq -nc --arg customer "${customer}" --argjson sequence "${output%:*}" --argjson count "${output#*:}" \
                --argjson from "${from}" --argjson to "${to}" \
                '{event_id: "\($customer)-\($sequence)", branch_name: $customer, sequence: $sequence,
                  placed_in: (if $sequence == 0 then $from else $to end), branch_count: $count}'
        done
    done
}
round_record() {
    jq -nc --argjson reset "${1:-true}" --argjson delivered "${2:-true}" --argjson ended "${3:-true}" \
        '{round: 1, count: 6, delay_ms: 0, greeting: 1, crossing: 2, after: 3,
          reset: $reset, delivered: $delivered, ended: $ended}'
}
# Judges a round, RECORD, over the outputs of standard input into judged-rounds.json.
judged() {
    outputs >"${case_dir}/counts.ndjson"
    printf '%s\n' "${1:-$(round_record)}" >"${case_dir}/rounds.ndjson"
    reset_keys_judge "${case_dir}"
}
symptoms_of_customers() {
    jq -r '.[-1].customers[] | "\(.customer) \(.symptom)"' "${case_dir}/judged-rounds.json"
}
judged <<'OUTPUTS'
settled 0 4 0:7 2:8 3:1
on-the-way 0 4 0:7 2:1 3:2
stayed 1 1 0:7 2:8 3:1
kept 0 4 0:7 2:8 3:9
kept-without-its-crossing 0 4 0:7 3:8
kept-and-fell-back 0 4 0:7 2:8 3:8
kept-and-repeated 0 4 0:7 2:8 2:8
lost 0 4 0:7 2:1 3:1
lost-to-the-old-count 0 4 0:7 2:1 3:9
repeated 0 4 0:7 2:1 2:2 3:1
unheard 0 4 0:7 2:8
OUTPUTS
[[ "$(symptoms_of_customers)" == 'kept kept-state
kept-and-fell-back kept-state
kept-and-repeated kept-state
kept-without-its-crossing kept-state
lost lost-state
lost-to-the-old-count lost-state
on-the-way null
repeated lost-state
settled null
stayed null
unheard null' ]] || fail "the customers were judged otherwise: $(symptoms_of_customers)"
jq -e '.[0] | .moved_before_reset == 5 and .moved_after_reset == 4 and .reset_came == "while-moving"' \
    "${case_dir}/judged-rounds.json" >/dev/null || fail 'the judge counted other customers around the reset'
judged "$(round_record false)" <<'OUTPUTS'
kept 0 4 0:7 2:8 3:9
OUTPUTS
[[ "$(symptoms_of_customers)" == 'kept null' ]] || fail 'a reset that failed has to reset nothing'

# A round without a reset, with reading 3 after its change.
return_record() {
    jq -nc '{round: 1, count: 4, delay_ms: null, greeting: null, crossing: null, after: 3,
        reset: null, delivered: true, ended: true}'
}
judged "$(return_record)" <<'OUTPUTS'
returned 4 0 0:7 3:8
stayed 1 1 0:7 3:8
anew 4 0 0:7 3:1
stood-still 4 0 0:7 3:7
fell-back 4 0 0:7 3:5
unheard 4 0 0:7
OUTPUTS
[[ "$(symptoms_of_customers)" == 'anew lost-state
fell-back lost-state
returned null
stayed null
stood-still lost-state' ]] || fail "the customers of a round without a reset were judged otherwise: $(symptoms_of_customers)"
jq -e '.[0] | .moved == 4 and (has("reset_came") | not)' "${case_dir}/judged-rounds.json" >/dev/null \
    || fail 'the judge counted other customers in a round without a reset'

reset_came() {
    judged
    jq -r '.[0].reset_came' "${case_dir}/judged-rounds.json"
}
[[ "$(reset_came <<<$'a 0 4 0:7 2:8 3:1\nb 1 1 0:7 2:1 3:2')" == too-late ]] \
    || fail 'a reset that found every moved customer settled came in time'
[[ "$(reset_came <<<$'a 0 4 0:7 2:1 3:2\nb 1 1 0:7 2:8 3:1')" == too-early ]] \
    || fail 'a reset that no reading of a moved customer preceded came in time'

# --- The rounds ----------------------------------------------------------------------------------

# Rounds whose resets come as COMES lists. A round "broken" ends the run.
rounds_made() {
    read -r -a comes <<<"$1"
    : >"${tmp_dir}/rounds-made.txt"
    reset_keys_make_rounds "${case_dir}" >/dev/null || return 1
    tr '\n' ' ' <"${tmp_dir}/rounds-made.txt"
}
reset_keys_round() {
    printf '%s:%s:%s\n' "$2" "$3" "$4" >>"${tmp_dir}/rounds-made.txt"
    [[ "${comes[$2 - 1]}" != broken ]]
}
reset_keys_judge() {
    jq -n --arg came "${comes[$(wc -l <"${tmp_dir}/rounds-made.txt") - 1]}" '[{reset_came: $came}]' \
        >"$1/judged-rounds.json"
}
made="$(rounds_made 'while-moving while-moving while-moving')"
[[ "${made}" == '1:6:0 2:4:0 3:6:0 ' ]] || fail "a run whose resets came in time made the rounds ${made}"
made="$(rounds_made 'too-late too-late while-moving too-early while-moving while-moving')"
[[ "${made}" == '1:6:0 2:4:-300 3:6:-600 4:4:-600 5:6:-300 6:4:-300 ' ]] || fail "the rounds corrected their time as ${made}"
made="$(rounds_made 'too-early too-early too-early too-early too-early too-early')"
[[ "${made}" == '1:6:0 2:4:300 3:6:600 4:4:900 5:6:1200 6:4:1500 ' ]] || fail "a run without a meeting made the rounds ${made}"
made="$(rounds_made 'while-moving broken')"
[[ "${made}" == '1:6:0 2:4:0 ' ]] || fail "a run went on after a broken round: ${made}"

# The rounds without a reset after round NUMBER, which changed the count to COUNT and whose readings
# arrived when DELIVERED says so. The round BROKEN breaks.
returns_made() {
    jq -nc --argjson round "$1" --argjson count "$2" --argjson delivered "$3" \
        '{round: $round, count: $count, reset: true, delivered: $delivered, ended: true}' >"${case_dir}/rounds.ndjson"
    comes=(fine fine fine fine fine fine fine fine fine)
    [[ -z "${4:-}" ]] || comes[$4 - 1]=broken
    : >"${tmp_dir}/rounds-made.txt"
    reset_keys_make_returns "${case_dir}" || return 1
    tr '\n' ' ' <"${tmp_dir}/rounds-made.txt"
}
made="$(returns_made 3 6 true)"
[[ "${made}" == '4:4:null 5:6:null ' ]] || fail "after six partitions the customers returned in the rounds ${made}"
made="$(returns_made 4 4 true)"
[[ "${made}" == '5:6:null 6:4:null 7:6:null ' ]] || fail "after four partitions the customers returned in the rounds ${made}"
made="$(returns_made 4 4 true 5)"
[[ "${made}" == '5:6:null ' ]] || fail "a run went on after a broken round without a reset: ${made}"
made="$(returns_made 2 4 false)"
[[ -z "${made}" ]] || fail "a run whose resets ended with a broken round made the rounds ${made}"

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the rounds the judge left in judged-rounds.json and the strict delivery symptoms
# DELIVERY.
verdict() {
    printf '{"symptoms": %s}\n' "${1:-[]}" >"${case_dir}/delivery.json"
    jq -n --slurpfile judged "${case_dir}/judged-rounds.json" --slurpfile delivery "${case_dir}/delivery.json" \
        -f "${chaos_dir}/verify-reset-moving-keys.jq"
}
judge_rounds() {
    outputs >"${case_dir}/counts.ndjson"
    printf '%s\n' "$1" >"${case_dir}/rounds.ndjson"
    jq -n --slurpfile rounds "${case_dir}/rounds.ndjson" --slurpfile counts "${case_dir}/counts.ndjson" \
        -f "${chaos_dir}/judge-reset-rounds.jq" >"${case_dir}/judged-rounds.json"
}
judge_rounds "$(round_record)" <<<$'a 0 4 0:7 2:8 3:1\nb 0 4 0:7 2:1 3:2'
verdict | jq -e '.scenario == "reset-moving-keys" and .verdict_file == "reset-moving-keys/verdict.json"
    and .verdict == "pass" and .symptoms == [] and (.rounds | length) == 1
    and (.rounds[0] | has("customers") | not)' >/dev/null || fail 'a run whose counts begin again once did not pass'
judge_rounds "$(round_record true false null)" <<<$'a 0 4 0:7 2:8 3:9\nb 0 4 0:7 2:1 3:1\nc 0 4 0:7 2:8 3:1'
verdict '[{"name": "missing-records", "sources": []}]' | jq -e '.verdict == "fail"
    and (.symptoms | map([.name, .round])) == [["kept-state", 1], ["lost-state", 1], ["records-stalled", 1],
        ["missing-records", null]]
    and .symptoms[0].customers == [{customer: "a", before: 7, counts: [8, 9]}]
    and .symptoms[1].customers == [{customer: "b", before: 7, counts: [1, 1]}]' >/dev/null \
    || fail 'a reset that customers on the move escape is not named by what became of their counts'
judge_rounds "$(return_record)" <<<$'a 4 0 0:7 3:8\nb 1 1 0:7 3:8'
verdict | jq -e '.verdict == "pass" and .rounds[0].moved == 1' >/dev/null \
    || fail 'a round without a reset whose counts go on did not pass'
judge_rounds "$(return_record)" <<<$'a 4 0 0:7 3:7\nb 1 1 0:7 3:8'
verdict | jq -e '.verdict == "fail" and (.symptoms | map([.name, .round])) == [["lost-state", 1]]
    and .symptoms[0].customers == [{customer: "a", before: 7, counts: [7]}]' >/dev/null \
    || fail 'a customer whose count stands still after its return is not named'
judge_rounds "$(round_record false true false)" <<<$'a 0 4 0:7 2:8 3:9'
verdict | jq -e '.verdict == "fail"
    and (.symptoms | map([.name, .round])) == [["reset-failed", 1], ["change-not-ended", 1]]' >/dev/null \
    || fail 'a reset that failed and a change that did not end are not symptoms of their own'

printf 'reset-moving-keys self-test passed\n'
