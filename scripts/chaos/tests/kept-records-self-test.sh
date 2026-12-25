#!/usr/bin/env bash
set -euo pipefail

# Self-test of the kept-records scenario: its option checks, its record generator, the graph it alters,
# its deployment overlay, its load against a stub publisher, the node it slows and keeps the graph off,
# how it reads the pauses of an ingestor that runs on one node alone and what they kept, when a run
# exercised what it is for, and its verdict over synthetic ledgers. Rendering the overlay needs the Docker
# CLI's Compose plugin but no daemon; nothing else needs Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'kept-records self-test failed: %s\n' "$*" >&2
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

grep -Fq 'kept-records' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits kept-records'
expect_setup_rejection 'one node has no other to wait for' 'kept-records requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-records --image fixture --nodes 1
expect_setup_rejection 'kept-records takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-records --image fixture --fault owner-crash
expect_setup_rejection 'kept-records requires a known session' 'must be persistent or clean' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-records --image fixture --kept-records-session other
expect_setup_rejection 'only kept-records takes a session kind' 'applies only to kept-records' \
    "${chaos_dir}/run-baseline.sh" --scenario baseline --image fixture --kept-records-session clean
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'kept-records names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-records --image fixture \
    --expect-failure missing-records,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 8 -f "${chaos_dir}/fixtures/generate-kept-records.jq" \
    >"${tmp_dir}/input.ndjson"
jq -e -s 'map(.sequence) == [range(1; 9)]
          and map(.branch_name) == ["beta", "alpha", "beta", "alpha", "beta", "alpha", "beta", "alpha"]
          and (map(.event_id) | unique | length) == 8
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-kept-record-")))' \
    "${tmp_dir}/input.ndjson" >/dev/null || fail 'the generator does not number its records on two branches'

# --- The graph and its alterations ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
# shellcheck source=../kept-records-scenario.sh
source "${chaos_dir}/kept-records-scenario.sh"
case_dir="${artifact_dir}/kept-records"
mkdir -p "${case_dir}" "${artifact_dir}/results"

graph="${chaos_dir}/fixtures/kept-records.plexus"
[[ "$(kept_records_alteration chaos_kept_records_json)" \
    == 'ALTER MQTT TOPIC INGESTOR chaos_kept_records_source SET DECODE USING chaos_kept_records_json;' ]] \
    || fail "an alteration names more than the codec: $(kept_records_alteration chaos_kept_records_json)"
[[ "$(grep -oE 'INGESTOR [a-z_]+' "${graph}")" == "INGESTOR ${kept_records_ingestor}" ]] \
    || fail 'the graph has another ingestor than the one the alterations replace'
[[ "$(grep -oE 'CREATE WIRE JSON CODEC [a-z_]+' "${graph}" | cut -d ' ' -f 5 | sort)" \
    == "$(printf '%s\n' "${kept_records_codecs[@]}" | sort)" ]] || fail 'the alterations name codecs the graph does not have'
grep -Fq "DECODE USING ${kept_records_codecs[1]}" "${graph}" \
    || fail 'the first alteration does not name another codec than the graph'
grep -Fq "TOPIC '${kept_records_mqtt_topic}'" "${graph}" || fail 'the ingestor reads another topic than the load publishes to'
grep -Fq "TOPIC '${kept_records_output_topic}'" "${graph}" || fail 'the emitter writes another topic than the run reads'
# Only such a session makes the broker keep what no copy takes, and never send again what one took.
grep -Fq 'SESSION PERSISTENT QOS 1' "${graph}" || fail 'the broker would not keep the records a missing copy does not take'
grep -Fq 'ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST' "${graph}" \
    || fail 'the ingestor does not keep what arrives during a pause'
kept_records_session=clean kept_records_write_graph "${tmp_dir}/clean.plexus"
grep -Fq 'SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE BUFFER' "${tmp_dir}/clean.plexus" \
    || fail 'the clean session can keep a broker backlog'

# --- The deployment overlay ----------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_MOSQUITTO_IMAGE=mosquitto-image \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" \
    CHAOS_LOAD_FILE="${tmp_dir}/load" CHAOS_LOAD_INTERVAL_MS=1000 \
    CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    CHAOS_KEPT_RECORDS_LOAD_FILE="${tmp_dir}/input.ndjson" CHAOS_KEPT_RECORDS_LOAD_INTERVAL_MS=7 \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.kept-records.yaml" --profile tools \
    --profile three-node --profile rolling --profile kept-records config --format json >"${tmp_dir}/compose.json" \
    || fail 'the overlay does not render'
jq -e --arg topic "${kept_records_mqtt_topic}" --arg input "${tmp_dir}/input.ndjson" '
    [.services.mqtt, .services["kept-records-load"], .services["kept-records-observer"]] as $added
    | ($added | map(.image) | unique) == ["mosquitto-image"]
    and ($added | map(.labels)) == [{"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "broker"},
                                    {"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "load"},
                                    {"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "observer"}]
    and ($added | map(.volumes // [] | .[].read_only) | all(. == true))
    and ($added | all(.networks | keys == ["chaos"]))
    and .services.mqtt.hostname == "mqtt"
    and .services["kept-records-load"].environment.CHAOS_MQTT_TOPIC == $topic
    and .services["kept-records-load"].environment.CHAOS_MQTT_LOAD_INTERVAL_MS == "7"
    and any(.services["kept-records-load"].volumes[]; .source == $input and .target == "/opt/chaos/input.ndjson")
    and (.services["kept-records-observer"].command | index(["-t", $topic])) != null
    and (.services["kept-records-observer"].command | index(["-q", "1"])) != null
' "${tmp_dir}/compose.json" >/dev/null \
    || fail 'the overlay does not start the broker, the load and its observer from the pinned image'
[[ "$(jq -r '.services["kept-records-observer"].command | last' "${tmp_dir}/compose.json")" \
    == '{"arrived_s":%U,"record":%p}' ]] || fail 'the observer writes another ledger than the scenario reads'

# --- The load -------------------------------------------------------------------------------------

# A stub publisher keeps what the load gives it, asks the load to stop after the fifth record, and ends
# with the status the test chose. The load's paths move below the test's own directory.
mkdir -p "${tmp_dir}/bin" "${tmp_dir}/opt/traffic"
cp "${tmp_dir}/input.ndjson" "${tmp_dir}/opt/input.ndjson"
sed "s#/opt/chaos/#${tmp_dir}/opt/#g" "${chaos_dir}/mqtt-load.sh" >"${tmp_dir}/mqtt-load.sh"
cat >"${tmp_dir}/bin/mosquitto_pub" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >"${STUB_DIR}/arguments.txt"
count=0
while IFS= read -r record; do
    printf '%s\n' "${record}"
    count=$((count + 1))
    ((count != 5)) || touch "${STUB_DIR}/opt/traffic/stop-kept-records"
done >"${STUB_DIR}/published.ndjson"
exit "${STUB_STATUS}"
STUB
chmod 0755 "${tmp_dir}/bin/mosquitto_pub"
run_load() {
    rm -f "${tmp_dir}/opt/traffic/stop-kept-records"
    PATH="${tmp_dir}/bin:${PATH}" STUB_DIR="${tmp_dir}" STUB_STATUS="$1" CHAOS_MQTT_TOPIC="${kept_records_mqtt_topic}" \
        CHAOS_MQTT_LOAD_INTERVAL_MS=20 CHAOS_MQTT_LOAD_STOP_FILE=stop-kept-records \
        sh "${tmp_dir}/mqtt-load.sh" >"${tmp_dir}/load.json" 2>"${tmp_dir}/load.stderr"
}
run_load 0 || fail "the load failed although its publisher did not: $(cat "${tmp_dir}/load.stderr")"
published="$(jq -e -s 'if length == 1 then .[0].published else empty end' "${tmp_dir}/load.json")" \
    || fail "the load does not say how many records it published: $(cat "${tmp_dir}/load.json")"
((published >= 5 && published < 8)) || fail "the load published ${published} records and was told to stop after the fifth"
cmp -s "${tmp_dir}/published.ndjson" <(head -n "${published}" "${tmp_dir}/input.ndjson") \
    || fail 'the load did not publish the records it counted, in their order'
[[ "$(<"${tmp_dir}/arguments.txt")" == *"-q 1 -t ${kept_records_mqtt_topic} -l" ]] \
    || fail "the load publishes otherwise than at QoS 1: $(<"${tmp_dir}/arguments.txt")"
! run_load 1 || fail 'the load succeeded although its publisher failed'

# --- The slow node --------------------------------------------------------------------------------

# The statements and the injected delays, instead of a cluster and Docker.
node_names=(node-1 node-2 node-3)
node_hosts=(nervix-1 nervix-2 nervix-3)
export CHAOS_NODE_1_ADDRESS=10.213.7.11 CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13
project_name=nervix-chaos-self-test
overall_timeout=1800
wait_for() {
    "${@:3}"
}
cluster_settled() {
    printf '%s\n' "${elected}" >"$1/leader.txt"
}
cli_command() {
    printf '%s\n' "$1" >>"${tmp_dir}/statements.txt"
    [[ "$1" != 'SHOW CLUSTER STATUS;' ]] || cat "${tmp_dir}/cluster-status.txt"
}
node_fault_netem_start() {
    printf '%s\n' "start $*" >>"${tmp_dir}/injections.txt"
}
node_fault_netem_heal() {
    printf '%s\n' "heal $*" >>"${tmp_dir}/injections.txt"
}
for elected in node-1 node-3; do
    kept_records_place "${case_dir}"
    expected=node-3
    [[ "${elected}" != node-3 ]] || expected=node-2
    [[ "${kept_records_slow_node}" == "${expected}" ]] \
        || fail "${kept_records_slow_node} answers late while ${elected} leads, not ${expected}"
done
kept_records_slow_start "${case_dir}"
kept_records_slow_heal "${case_dir}"
[[ "$(<"${tmp_dir}/statements.txt")" == 'CORDON NODE node-3;
CORDON NODE node-2;
UNCORDON NODE node-2;' ]] || fail "the slow node is not cordoned and released: $(<"${tmp_dir}/statements.txt")"
[[ "$(<"${tmp_dir}/injections.txt")" == "start ${case_dir}/slow-node nervix-chaos-self-test-slow-node nervix-2 node 10.213.7.11 10.213.7.13 1800 delay 500ms delay --time 500 --jitter 0 --correlation 0
heal ${case_dir}/slow-node nervix-chaos-self-test-slow-node nervix-2" ]] \
    || fail "the delay is not on the packets of the slow node to the two others: $(<"${tmp_dir}/injections.txt")"

# The schedule lines of a cluster status whose relay has its second partition on NODE.
cluster_status() {
    cat <<STATUS
- domain=chaos_baseline kind=emitter name=chaos_emitter owner=node-2 replicas=-
- domain=${kept_records_domain} kind=codec name=chaos_kept_records_json owner=- replicas=-
- domain=${kept_records_domain} kind=ingestor name=${kept_records_ingestor} unit=instance:0 owner=node-1 replicas=-
- domain=${kept_records_domain} kind=relay name=chaos_kept_records_relay unit=partition:0 owner=node-3 replicas=-
- domain=${kept_records_domain} kind=relay name=chaos_kept_records_relay unit=partition:1 owner=$1 replicas=-
STATUS
}
# Whether the scenario accepts where the graph runs, by the cluster status on standard input.
placed() {
    cat >"${tmp_dir}/cluster-status.txt"
    (
        kept_records_fail() {
            printf '%s failure\n' "$1"
            exit 0
        }
        kept_records_placed "${case_dir}"
        printf 'placed\n'
    )
}
[[ "$(cluster_status node-1 | placed)" == placed ]] || fail 'a graph that keeps off the slow node is refused'
[[ "$(cluster_status node-2 | placed)" == 'injection failure' ]] || fail 'a relay partition on the slow node goes unnoticed'
[[ "$(cluster_status node-1 | grep -v "domain=${kept_records_domain} " | placed)" == 'injection failure' ]] \
    || fail 'a graph that runs nowhere goes unnoticed'

# --- The pauses of an ingestor that runs on one node ------------------------------------------------

# Reads alteration 4 from what nervix-2, the ingestor's owner, logged about it: lines of MOMENT EVENT on
# standard input. The other two nodes logged nothing about the ingestor, or what HOST=LINE says.
read_pause() {
    local extra host moment event
    for host in nervix-1 nervix-2 nervix-3; do
        : >"${tmp_dir}/node-${host}-4.log"
    done
    {
        while read -r moment event; do
            printf 'nervix-2 %s %s\n' "${moment}" "${event}"
        done
        for extra in "$@"; do
            printf '%s %s\n' "${extra%%=*}" "${extra#*=}"
        done
    } | while read -r host moment event; do
        printf '1970-01-01T00:00:%sZ  INFO nervix_server::runtime: %s domain="%s" ingestor="%s"\n' \
            "${moment}" "${event//_/ }" "${kept_records_domain}" "${kept_records_ingestor}" >>"${tmp_dir}/node-${host}-4.log"
    done
    jq -nRc --arg ingestor "${kept_records_ingestor}" --argjson statement 4 \
        --argjson hosts '["nervix-1", "nervix-2", "nervix-3"]' --argjson limit_ms 25 -f "${chaos_dir}/pause-limits.jq" \
        "${tmp_dir}"/node-nervix-{1,2,3}-4.log
}
outlasting='01.010 ingestor_entered_quiesce
01.030 stopped_ingestor_instance
01.035 ingestor_left_quiesce
01.045 started_ingestor_instance'
read_pause <<<"${outlasting}" >"${case_dir}/holds.ndjson"
jq -e -s 'map([.host, .outlasted]) == [["nervix-1", false], ["nervix-2", true], ["nervix-3", false]]
          and .[1] == {statement: 4, host: "nervix-2", limit_ms: 25, entered_ms: 1010, stopped_ms: 1030, left_ms: 1035,
                       started_ms: 1045, outlasted: true}' "${case_dir}/holds.ndjson" >/dev/null \
    || fail "the pause of an ingestor on one node is misread: $(cat "${case_dir}/holds.ndjson")"
[[ "$(pause_limits_gap_ms "${case_dir}" 4)" == 28 ]] || fail 'the gap of an ingestor on one node is not found'
sed 's/^01.035 /01.050 /' <<<"${outlasting}" | read_pause | jq -e -s 'all(.[]; .outlasted | not)' >/dev/null \
    || fail 'a pause that ended after the next copy had started counts'
sed 's/^01.035 /01.025 /' <<<"${outlasting}" | read_pause | jq -e -s 'all(.[]; .outlasted | not)' >/dev/null \
    || fail 'a pause that ended before its copy stopped counts'
sed '/started_/d' <<<"${outlasting}" | read_pause 'nervix-3=01.045 started_ingestor_instance' \
    | jq -e -s 'all(.[]; .outlasted | not)' >/dev/null \
    || fail 'a pause counts although its node started no next copy'

# --- What the pauses kept -------------------------------------------------------------------------

# What the observer wrote down: record SEQUENCE at MILLISECONDS of the epoch, on lines of standard input.
arrivals() {
    local sequence at_ms
    while read -r sequence at_ms; do
        jq -c --argjson at_ms "${at_ms}" --argjson sequence "${sequence}" \
            'select(.sequence == $sequence) | {arrived_s: ($at_ms / 1000), record: .}' "${tmp_dir}/input.ndjson"
    done
}
arrivals >"${tmp_dir}/arrivals.ndjson" <<'LEDGER'
1 1000
2 1009.9
3 1010.1
4 1017
5 1024.9
6 1025.1
7 1038
8 1050
LEDGER
endpoint_statement_read_ledger() {
    cp "${tmp_dir}/arrivals.ndjson" "$2"
}
kept_records_observe "${case_dir}"
# The copy stopped at 1030 ms and may have taken its last record five milliseconds earlier.
jq -e 'length == 1 and .[0].host == "nervix-2" and .[0].kept == [3, 4, 5] and .[0].between_copies == [7]' \
    "${case_dir}/pauses.json" >/dev/null \
    || fail "the records a pause kept are misjudged: $(cat "${case_dir}/pauses.json")"
kept_records_outlasting_pauses=1
! kept_records_outlasted "${case_dir}" || fail 'three records in a pause were enough'
kept_records_outlasting_records=3
kept_records_outlasted "${case_dir}" || fail 'as many records in a pause as the run needs were not enough'
kept_records_outlasting_pauses=2
! kept_records_outlasted "${case_dir}" || fail 'one pause was enough'
kept_records_outlasting_pauses=1
kept_records_all_arrived "${case_dir}" 8 || fail 'a whole ledger of the observer does not count as whole'
! kept_records_all_arrived "${case_dir}" 9 || fail 'a ledger that lacks a record counts as whole'
! kept_records_session=clean kept_records_outlasted "${case_dir}" || fail 'one record in the gap counts as three'
kept_records_session=clean kept_records_outlasting_records=1 kept_records_outlasted "${case_dir}" \
    || fail 'the record in the gap does not count in the clean session'

# --- The verdict ----------------------------------------------------------------------------------

# Alteration NUMBER, with its exit status and whether its limit passed before the domain had drained.
alteration() {
    jq -nc --argjson statement "$1" --argjson exit_code "$2" --argjson expired "$3" \
        '{statement: $statement, exit_code: $exit_code, expired: $expired}'
}
# Judges the output that holds the records SEQUENCE... in this order, of a run that published all eight.
verdict() {
    local sequence status=0
    for sequence in "$@"; do
        grep "\"sequence\":${sequence}," "${tmp_dir}/input.ndjson"
    done >"${case_dir}/delivered.ndjson"
    "${chaos_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" --result "${case_dir}/delivery.json" \
        --source "records=${tmp_dir}/input.ndjson" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge $*: $(cat "${case_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile delivered "${case_dir}/delivered.ndjson" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" --slurpfile pauses "${case_dir}/pauses.json" \
        -f "${chaos_dir}/verify-kept-records.jq" >"${case_dir}/verdict.json"
}
{
    alteration 1 0 false
    alteration 2 1 true
} >"${case_dir}/alterations.ndjson"
# The branches alternate, so records of the two may pass each other.
verdict 2 1 3 4 6 5 7 8
jq -e '.scenario == "kept-records" and .verdict == "pass" and .symptoms == []
       and .pauses == [{statement: 4, host: "nervix-2", limit_ms: 25, kept: 3, missing: 0,
                        between_copies: 1, missing_between_copies: 0}]' "${case_dir}/verdict.json" >/dev/null \
    || fail "a run that delivered every record once and in order did not pass: $(cat "${case_dir}/verdict.json")"
# The defect: the records the pause kept are gone.
verdict 1 2 6 7 8
jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]
       and .symptoms[0].sources[0].count == 3 and .pauses[0].missing == 3' \
    "${case_dir}/verdict.json" >/dev/null || fail "lost records are not named: $(cat "${case_dir}/verdict.json")"
verdict 1 2 3 4 5 6 8
jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]
       and .pauses[0].missing_between_copies == 1' "${case_dir}/verdict.json" >/dev/null \
    || fail "the record lost between copies is not counted: $(cat "${case_dir}/verdict.json")"
# Records 3 and 5 wait while record 7 of their branch passes them.
verdict 1 2 4 7 3 5 6 8
jq -e '.verdict == "fail" and .symptoms == [{name: "reordered-records", count: 1, sequences: [7]}]' "${case_dir}/verdict.json" >/dev/null \
    || fail "a record that overtook an earlier one is not named: $(cat "${case_dir}/verdict.json")"
verdict 1 2 3 4 5 6 7 8 3
jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' "${case_dir}/verdict.json" >/dev/null \
    || fail "a record delivered twice is not named: $(cat "${case_dir}/verdict.json")"
alteration 3 1 false >>"${case_dir}/alterations.ndjson"
verdict 1 2 3 4 5 6 7 8
jq -e '.verdict == "fail" and .symptoms == [{name: "alteration-refused", statement: 3}]' "${case_dir}/verdict.json" >/dev/null \
    || fail "an alteration refused for another reason than its limit is not named: $(cat "${case_dir}/verdict.json")"

# How a run concludes from its verdict. Prints each finding, and the category of a failure or the word
# `concluded`. In a subshell, which replaces what records them.
conclusion() {
    (
        kept_records_settled_within_bound="$1"
        kept_records_outlasting_records="$2"
        recovery_finding() {
            printf '%s\n' "$2"
        }
        kept_records_fail() {
            printf '%s failure\n' "$1"
            exit 0
        }
        kept_records_conclude "${case_dir}"
        printf 'concluded\n'
    )
}
[[ "$(conclusion false 99)" == 'alteration-refused: {"statement":3}; see kept-records/verdict.json
concluded' ]] || fail "a symptom of a run that did not meet everything is no finding: $(conclusion false 99)"
echo '{"verdict": "pass", "symptoms": []}' >"${case_dir}/verdict.json"
[[ "$(conclusion true 4)" == 'injection failure' ]] || fail "a run whose pauses kept too little passed: $(conclusion true 4)"
[[ "$(conclusion false 3)" == 'observation failure' ]] || fail "a run whose output did not settle passed: $(conclusion false 3)"
[[ "$(conclusion true 3)" == concluded ]] || fail "a run that met what it is for did not pass: $(conclusion true 3)"

printf 'kept-records self-test passed\n'
