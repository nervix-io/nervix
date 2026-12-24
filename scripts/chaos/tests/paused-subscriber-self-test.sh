#!/usr/bin/env bash
set -euo pipefail

# Self-test of the paused-subscriber scenario: its option checks, its record generator, the client
# that follows the relay, how the client's transcript splits into rows and gaps, when a run exercised
# what it is for, and its strict verdict over synthetic ledgers. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'paused-subscriber self-test failed: %s\n' "$*" >&2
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

grep -Fq 'paused-subscriber' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits paused-subscriber'
expect_setup_rejection 'paused-subscriber needs a node beside the relay owner' \
    'paused-subscriber requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-subscriber --image fixture --nodes 1
expect_setup_rejection 'paused-subscriber takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-subscriber --image fixture --fault owner-pause
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'paused-subscriber names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-subscriber --image fixture \
    --expect-failure missing-records,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 40 \
    -f "${chaos_dir}/fixtures/generate-paused-subscriber.jq" >"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.sequence) == [range(1; 41)] and (map(.event_id) | unique | length == 40)' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the generator does not number its records or repeats an event id'

# --- The client ----------------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/traffic" "${tmp_dir}/bin"
# shellcheck source=../paused-subscriber-scenario.sh
source "${chaos_dir}/paused-subscriber-scenario.sh"
for name in "${paused_subscriber_input_topic}" "${paused_subscriber_output_topic}"; do
    grep -Fq "TOPIC '${name}'" "${chaos_dir}/fixtures/paused-subscriber.plexus" \
        || fail "the graph does not use the topic ${name}"
done
grep -Fq "CREATE RELAY ${paused_subscriber_relay} " "${chaos_dir}/fixtures/paused-subscriber.plexus" \
    || fail "the graph does not create the relay ${paused_subscriber_relay}"

# A stand-in for the packaged CLI prints what the CLI prints for a subscription and then ends.
cat >"${tmp_dir}/bin/nervix-cli" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >"${FAKE_CLI_ARGUMENTS}"
cat "${FAKE_CLI_OUTPUT}"
EOF
chmod +x "${tmp_dir}/bin/nervix-cli"
follow() {
    cat >"${tmp_dir}/cli-output.txt"
    PATH="${tmp_dir}/bin:${PATH}" FAKE_CLI_OUTPUT="${tmp_dir}/cli-output.txt" \
        FAKE_CLI_ARGUMENTS="${tmp_dir}/cli-arguments.txt" NERVIX_PASSWORD=secret \
        CHAOS_SUBSCRIBER_HOST=nervix-3 CHAOS_SUBSCRIBER_DOMAIN="${paused_subscriber_domain}" \
        CHAOS_SUBSCRIBER_NAME="${paused_subscriber_name}" CHAOS_SUBSCRIBER_RELAY="${paused_subscriber_relay}" \
        sh "${chaos_dir}/follow-relay.sh" >"${tmp_dir}/subscriber.log"
}
row() {
    printf '[events] subscription [%s] from [%s]: %s\n' "${paused_subscriber_name}" "${paused_subscriber_relay}" "$1"
}
{
    printf "listening for events from relay '%s'\n" "${paused_subscriber_relay}"
    row "$(sed -n 1p "${tmp_dir}/accepted.ndjson")"
    printf '[events] server notice: cluster node left: node-3\n'
    row "$(sed -n 2p "${tmp_dir}/accepted.ndjson")"
} | follow
[[ "$(<"${tmp_dir}/cli-arguments.txt")" == "--server http://nervix-3:47391 --domain ${paused_subscriber_domain} --password secret subscribe ${paused_subscriber_name} ${paused_subscriber_relay} --blocking" ]] \
    || fail "the client does not follow the relay through the node it is given: $(<"${tmp_dir}/cli-arguments.txt")"
[[ "$(grep -Evc '^[0-9]{19} ' "${tmp_dir}/subscriber.log")" -eq 0 ]] || fail 'the client leaves a line without its time'

# --- The transcript ------------------------------------------------------------------------------

split() {
    paused_subscriber_split "${tmp_dir}/subscriber.log" "${tmp_dir}/received.ndjson" "${tmp_dir}/notices.txt"
}
split
cmp -s "${tmp_dir}/received.ndjson" <(head -n 2 "${tmp_dir}/accepted.ndjson") \
    || fail 'the rows of the transcript are not the records the client received'
[[ "$(<"${tmp_dir}/notices.txt")" == 'subscriber: the follow ended' ]] \
    || fail "a follow that ended is not the only gap of its transcript: $(<"${tmp_dir}/notices.txt")"

# What reports lost rows is a gap, and a notice about the cluster is not.
{
    printf '1 [events] subscription [%s] notice: 3 messages were skipped\n' "${paused_subscriber_name}"
    printf '2 [events] notice: 4 event lines were omitted\n'
    printf '3 [events] server notice: cluster node left: node-3\n'
} >"${tmp_dir}/subscriber.log"
split
[[ ! -s "${tmp_dir}/received.ndjson" && "$(wc -l <"${tmp_dir}/notices.txt")" -eq 2 ]] \
    || fail 'the gaps of a transcript are not exactly the lines that report lost rows'

# --- The freeze ----------------------------------------------------------------------------------

# Docker recorded the freeze from second 100 to second 110 of the run, and the source took a record
# every 200 ms.
base_ms=1800000000000
paused_subscriber_node=node-3
paused_subscriber_owner=node-2
exercise() {
    local left_ms="$1"
    mkdir -p "${tmp_dir}/case/pause"
    jq -n --argjson base "${base_ms}" \
        '{pause_started_ns: (($base + 100000) * 1000000), pause_ended_ns: (($base + 110000) * 1000000)}' \
        >"${tmp_dir}/case/pause/pause-duration.json"
    {
        printf '%s \033[32m INFO\033[0m nervix: cluster node joined node=node-3\n' \
            "$(date -u -d "@$((base_ms / 1000 + 90))" +%Y-%m-%dT%H:%M:%S.%NZ)"
        printf '%s \033[32m INFO\033[0m nervix: cluster node left \033[3mnode\033[0m\033[2m=\033[0mnode-1\n' \
            "$(date -u -d "@$((base_ms / 1000 + 102))" +%Y-%m-%dT%H:%M:%S.%NZ)"
        [[ -z "${left_ms}" ]] || printf '%s \033[32m INFO\033[0m nervix: cluster node left \033[3mnode\033[0m\033[2m=\033[0mnode-3\n' \
            "$(date -u -d "@$(((base_ms + left_ms) / 1000)).$(printf '%03d' $(((base_ms + left_ms) % 1000)))" +%Y-%m-%dT%H:%M:%S.%NZ)"
    } >"${tmp_dir}/case/node-owner.log"
    paused_subscriber_departures "${tmp_dir}/case/node-owner.log" node-3 >"${tmp_dir}/case/departures.txt"
    jq -rn --argjson base "${base_ms}" 'range(0; 600) | "\($base + . * 200) \(.)"' \
        >"${artifact_dir}/traffic/subscribed-load-timestamps.txt"
    paused_subscriber_exercise "${tmp_dir}/case"
}
exercise 105250
jq -e --argjson base "${base_ms}" '.left_gossip_ms == $base + 105250 and .left_gossip_after_ms == 5250
    and .records_taken_unheard == 24' "${tmp_dir}/case/exercise.json" >/dev/null \
    || fail "the freeze is not set against the owner's log and the source: $(<"${tmp_dir}/case/exercise.json")"
paused_subscriber_exercised "${tmp_dir}/case" || fail 'a freeze during which gossip gave the node up did not count'
exercise 109500
! paused_subscriber_exercised "${tmp_dir}/case" || fail 'a freeze with hardly a record after gossip gave the node up counted'
exercise ''
! paused_subscriber_exercised "${tmp_dir}/case" || fail 'a freeze gossip did not notice counted'
exercise 95000
! paused_subscriber_exercised "${tmp_dir}/case" || fail 'a node gossip had given up before the freeze counted'
exercise 111000
! paused_subscriber_exercised "${tmp_dir}/case" || fail 'a node gossip gave up after the freeze counted'
paused_subscriber_owner=node-3
exercise 105250
! paused_subscriber_exercised "${tmp_dir}/case" || fail 'a freeze of the node that owns the relay counted'

# --- The verdict ---------------------------------------------------------------------------------

judge() {
    local label="$1"
    local output="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${output}" --result "${tmp_dir}/${label}-delivery.json" \
        --source "reader=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/${label}-delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${output}: $(cat "${tmp_dir}/${label}-delivery.txt")"
}
verdict() {
    judge subscriber "$1"
    judge emitter "$2"
    printf '%s' "$3" >"${tmp_dir}/notices.txt"
    jq -n --slurpfile subscriber "${tmp_dir}/subscriber-delivery.json" \
        --slurpfile emitter "${tmp_dir}/emitter-delivery.json" --rawfile notices "${tmp_dir}/notices.txt" \
        -f "${chaos_dir}/verify-paused-subscriber.jq"
}
accepted="${tmp_dir}/accepted.ndjson"
verdict "${accepted}" "${accepted}" '' | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledgers did not pass'

# The defect: the rows published while gossip did not hear the client's node never reach the client,
# and nothing tells it.
sed '20,29d' "${accepted}" >"${tmp_dir}/holed.ndjson"
verdict "${tmp_dir}/holed.ndjson" "${accepted}" '' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]' >/dev/null \
    || fail 'rows the client never received are not a missing-records symptom'

{ cat "${accepted}"; sed -n 7p "${accepted}"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${accepted}" '' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a row delivered twice is not a duplicate-records symptom'

verdict "${tmp_dir}/holed.ndjson" "${tmp_dir}/holed.ndjson" '' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records", "emitter-missing-records"]' >/dev/null \
    || fail 'records the graph itself lost are not named apart from the lost rows of the client'

verdict "${accepted}" "${accepted}" $'subscriber: the follow ended\n' \
    | jq -e '.verdict == "fail" and (.symptoms | map([.name, .count])) == [["subscription-notices", 1]]' >/dev/null \
    || fail 'a subscription that ended is not a subscription-notices symptom'

# Every symptom the verdict can name is one an expected failure may name.
declared="$(sed -n "/\[paused-subscriber\]='/,/'\$/p" "${chaos_dir}/run-baseline.sh" | tr -d "'" | sed 's/.*=//' | xargs)"
for symptom in subscription-notices duplicate-records missing-records changed-records unexpected-records \
    emitter-duplicate-records emitter-missing-records emitter-changed-records emitter-unexpected-records; do
    [[ " ${declared} " == *" ${symptom} "* ]] || fail "the runner does not know the symptom ${symptom}: ${declared}"
done

printf 'paused-subscriber self-test passed\n'
