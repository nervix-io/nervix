#!/usr/bin/env bash
set -euo pipefail

# Self-test of the drained-expiry scenario: its option checks, its payload generator, its reading of
# the nodes' metrics, and its branch-lifetime verdict over synthetic readings. The strict delivery verdict it also takes has its
# own controls in correctness-harness-self-test.sh. Every check runs without Docker or a product
# image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'drained-expiry self-test failed: %s\n' "$*" >&2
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

grep -Fq 'drained-expiry' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits drained-expiry'
expect_setup_rejection 'drained-expiry needs three nodes' 'drained-expiry requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario drained-expiry --image fixture --nodes 1
expect_setup_rejection 'drained-expiry takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario drained-expiry --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'drained-expiry names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario drained-expiry --image fixture \
    --expect-failure missing-records,lost-records

# --- The payload generator ------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../drained-expiry-scenario.sh
source "${chaos_dir}/drained-expiry-scenario.sh"
drained_expiry_lanes='["deliver", "collector", "waiting"]'
drained_expiry_records=4
for source in acked unacked; do
    drained_expiry_fixture backlog "${tmp_dir}/backlog-${source}.ndjson" "${source}"
done
drained_expiry_fixture release "${tmp_dir}/release.ndjson" "${drained_expiry_sources[@]}"
jq -e -s '
    length == 1
    and (.[0] | map(.sequence) == [range(12)])
    and (.[0] | map(.lane) == ["deliver", "deliver", "deliver", "deliver", "collector", "collector",
                               "collector", "collector", "waiting", "waiting", "waiting", "waiting"])
    and (.[0] | map(.branch_name)[4:8] == ["acked-collector-alpha", "acked-collector-beta",
                                           "acked-collector-alpha", "acked-collector-beta"])
    and (.[0] | all(.source == "acked" and (.event_id | startswith("run-acked-"))))
' "${tmp_dir}/backlog-acked.ndjson" >/dev/null \
    || fail 'the backlog is not one payload of every lane whose records alternate between two branches'
jq -e -s '[.[][].event_id] | length == 24 and (unique | length) == 24' \
    "${tmp_dir}/backlog-acked.ndjson" "${tmp_dir}/backlog-unacked.ndjson" >/dev/null \
    || fail 'two records share an event id'
jq -e -s '[.[][].branch_name] | unique | length == 12' \
    "${tmp_dir}/backlog-acked.ndjson" "${tmp_dir}/backlog-unacked.ndjson" >/dev/null \
    || fail 'two lanes or two sources share a branch'
jq -e -s 'map(.branch_name) == ["acked-waiting-alpha", "acked-waiting-beta",
                               "unacked-waiting-alpha", "unacked-waiting-beta"]' \
    "${tmp_dir}/release.ndjson" >/dev/null \
    || fail 'the state does not name every branch of the waiting lane'
if drained_expiry_fixture elsewhere "${tmp_dir}/unknown-step.ndjson" acked 2>"${tmp_dir}/unknown-step.err"; then
    fail 'the generator accepted an unknown step'
fi

# --- The reading of the metrics -------------------------------------------------------------------

# With four records a lane and source, eight a lane: during the outage the lanes ingestor, collector,
# junction and reorderer have left their places and the emitter lane is in flight, while the publisher
# has delivered the deliver lanes. An emitter that reads one relay names it in its counters, and one
# that reads several does not.
scrape() {
    local publisher_delivered="$1"
    local holder_in_flight="$2"
    local holder_delivered="$3"
    local message='nervix_messages_total{domain="chaos_drained",instance="-",direction="sent"'
    cat <<METRICS
nervix_branches{domain="chaos_drained",parametrizer="chaos_drained_branch"} 24
nervix_branch_evictions_total{domain="chaos_drained",parametrizer="chaos_drained_branch",reason="ttl"} 4
nervix_emitter_work_messages{domain="chaos_drained",emitter="chaos_drained_holder",state="in_flight"} ${holder_in_flight}
${message},relay="-",target="chaos_drained_publisher",target_kind="EMITTER"} ${publisher_delivered}
${message},relay="-",target="chaos_drained_holder",target_kind="EMITTER"} 0
${message},relay="chaos_drained_outgoing",target="chaos_drained_holder",target_kind="EMITTER"} ${holder_delivered}
${message},relay="chaos_drained_held",target="chaos_drained_acked",target_kind="INGESTOR"} 4
${message},relay="chaos_drained_held",target="chaos_drained_unacked",target_kind="INGESTOR"} 4
${message},relay="chaos_drained_outgoing",target="chaos_drained_collector",target_kind="JUNCTION"} 8
${message},relay="chaos_drained_outgoing",target="chaos_drained_forward",target_kind="JUNCTION"} 24
${message},relay="chaos_drained_parked",target="chaos_drained_forward",target_kind="JUNCTION"} 8
${message},relay="chaos_drained_outgoing",target="chaos_drained_orderer",target_kind="REORDERER"} 8
METRICS
}
epoch_ms() { printf '1000\n'; }
capture_all_metrics() {
    mkdir -p "$1"
    scrape "${scraped[@]}" >"$1/metrics-fixture.txt"
}
# Reads one scrape of the counts given and prints what the scenario makes of it.
observed() {
    scraped=("$@")
    drained_expiry_observe "${tmp_dir}"
    jq -c '[.live, .expired, .held, .delivered]' "${tmp_dir}/observation.json"
}
[[ "$(observed 8 8 0)" == '[24,4,40,8]' ]] \
    || fail 'the records an outage keeps from the destination are not all counted as held'
[[ "$(observed 24 8 0)" == '[24,4,24,24]' ]] \
    || fail 'a record the publisher delivered still counts as held'
[[ "$(observed 40 0 8)" == '[24,4,0,48]' ]] \
    || fail 'the records of both emitters do not count as delivered'

# --- The branch-lifetime verdict ------------------------------------------------------------------

# A run with a TTL of 15 s, a scan of 1 s and 10 s of slack: 4 branches deliver at once, 20 wait for
# the destination, which returns at 70 s, and 4 wait for a state that is sent at 100 s.
plan='{"ttl_ms": 15000, "scan_ms": 1000, "slack_ms": 10000, "outage_records": 80,
       "steps": [{"name": "deliver", "after_ms": 0, "branches": 4, "delivered": 16},
                 {"name": "destination", "after_ms": 70000, "branches": 20, "delivered": 96},
                 {"name": "state", "after_ms": 100000, "branches": 4, "delivered": 112}]}'

# Writes READINGS, lines of "second live expired held delivered", as observations a second long.
readings() {
    jq -Rnc '[inputs | select(length > 0) | split(" ") | map(select(length > 0) | tonumber)]
        | .[] | {from_ms: (.[0] * 1000 - 500), to_ms: (.[0] * 1000 + 500), live: .[1], expired: .[2],
                 held: .[3], delivered: .[4]}'
}
verdict() {
    readings >"${tmp_dir}/observations.ndjson"
    jq -n --slurpfile observations "${tmp_dir}/observations.ndjson" --argjson plan "${plan}" \
        -f "${chaos_dir}/verify-branch-lifetimes.jq"
}

exact='
5 28 0 16 16
20 24 4 16 16
50 24 4 80 16
68 24 4 80 16
80 24 4 0 96
97 4 24 0 96
102 4 24 0 112
119 0 28 0 112'
verdict <<<"${exact}" >"${tmp_dir}/exact.json"
jq -e '.verdict == "pass" and .symptoms == [] and .outage_held_ms == 17000
    and (.steps | map([.name, .total, .drained_ms, .expired_ms])
         == [["deliver", 4, 5500, 20500], ["destination", 24, 80500, 97500], ["state", 28, 102500, 119500]])' \
    "${tmp_dir}/exact.json" >/dev/null \
    || fail "branches that expire one TTL after they drained did not pass: $(jq -c . "${tmp_dir}/exact.json")"

# The TTL counted from the last input: every branch expires at 20 s with its records at rest.
verdict <<<'
5 28 0 16 16
21 0 28 16 16' | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["branches-expired-holding-work"]
    and .symptoms[0].count == 24 and .symptoms[0].first.expired == 28 and .symptoms[0].first.free == 4' >/dev/null \
    || fail 'branches that expired while they held records are not named by branches-expired-holding-work'

# One branch expires a moment after the destination returned, before its TTL could pass.
verdict <<<"${exact/80 24 4 0 96/80 23 5 0 96}" \
    | jq -e '(.symptoms | map(.name)) == ["branches-expired-holding-work"] and .symptoms[0].count == 1' >/dev/null \
    || fail 'one branch that expired within a TTL of its drain is not named'

# A branch that came back and expired again counts twice.
verdict <<<"${exact/119 0 28 0 112/119 0 29 0 112}" \
    | jq -e '(.symptoms | map(.name)) == ["branches-expired-holding-work"]' >/dev/null \
    || fail 'a branch that expired twice is not named'

# A branch that never expires although it drained.
verdict <<<"${exact/119 0 28 0 112/140 1 27 0 112}" \
    | jq -e '(.symptoms | map(.name)) == ["drained-branches-not-expired"]
        and (.symptoms[0].steps | map(.step)) == ["state"]' >/dev/null \
    || fail 'a drained branch that did not expire is not named by drained-branches-not-expired'

# Readings without the outage's records say so, and the scenario refuses the run.
verdict <<<'
5 28 0 16 16
20 24 4 16 16
80 24 4 0 96' | jq -e '.verdict == "pass" and .outage_held_ms == 0' >/dev/null \
    || fail 'an outage that held no record is not reported'

printf 'drained-expiry self-test passed\n'
