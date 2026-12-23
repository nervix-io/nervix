#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-poll scenario: its option checks, its answer generator, its Prometheus
# server, the ledger of the samples that server gave out, and the verdict on an exact delivery and on
# one that lost the answer the stop met. The shared harness it uses has its own controls in
# correctness-harness-self-test.sh, and every other STOP answer in graceful-stop-self-test.sh. Every
# check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
server_pid=""
stop_server() {
    [[ -z "${server_pid}" ]] || kill "${server_pid}" 2>/dev/null || true
    rm -rf "${tmp_dir}"
}
trap stop_server EXIT

fail() {
    printf 'stopped-poll self-test failed: %s\n' "$*" >&2
    exit 1
}

for command_name in jq python3 timeout; do
    command -v "${command_name}" >/dev/null || fail "${command_name} is required"
done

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

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'stopped-poll' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stopped-poll'
expect_setup_rejection 'stopped-poll runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-poll --image fixture --nodes 2
expect_setup_rejection 'stopped-poll takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-poll --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-poll names no symptom lost-samples' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-poll --image fixture --expect-failure missing-records,lost-samples

# --- The answer generator ------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions and settings are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
overall_deadline=$((SECONDS + 600))
export CHAOS_ANSWERS_DIR="${tmp_dir}/answers"
mkdir -p "${artifact_dir}/results" "${CHAOS_ANSWERS_DIR}"
# shellcheck source=../stopped-poll-scenario.sh
source "${chaos_dir}/stopped-poll-scenario.sh"

# The server is judged on a small crowd; the scenario's own takes a decoder seconds.
stopped_poll_crowd_labels=50
stopped_poll_offer "${stopped_poll_first}" 0 0
stopped_poll_offer "${stopped_poll_held}" 8 3
jq -e -s '
    length == 2
    and ([.[].samples[]] | map(.sequence) == [range(0; 16) | tostring])
    and ([.[].samples[]] | map(.event_id) | unique | length == 16)
    and ([.[].samples[]] | all(.branch_name == (if (.sequence | tonumber) % 2 == 0 then "alpha" else "beta" end)))
    and (.[0] | keys == ["samples"])
    and .[1].crowd_labels == 50 and .[1].crowd_passes == 3
' "${CHAOS_ANSWERS_DIR}/1-first.json" "${CHAOS_ANSWERS_DIR}/2-held.json" >/dev/null \
    || fail 'the generator did not write distinct samples, with a crowd in the held answer alone'

# --- The Prometheus server -----------------------------------------------------------------------

python3 -I "${chaos_dir}/prometheus-answers.py" --port 0 --answers "${CHAOS_ANSWERS_DIR}" \
    >"${tmp_dir}/ledger.ndjson" 2>"${tmp_dir}/server.stderr" &
server_pid=$!
for _ in $(seq 1 100); do
    [[ -s "${tmp_dir}/ledger.ndjson" ]] && break
    sleep 0.1
done
port="$(jq -r 'select(.kind == "listening").port' "${tmp_dir}/ledger.ndjson")"
[[ "${port}" =~ ^[0-9]+$ ]] || fail "the server did not say its port: $(cat "${tmp_dir}/server.stderr")"

# Asks the server for PATH and writes the status it answers and its body.
cat >"${tmp_dir}/get.py" <<'EOF'
import http.client
import pathlib
import sys

connection = http.client.HTTPConnection("127.0.0.1", int(sys.argv[1]), timeout=30)
connection.request("GET", sys.argv[2])
response = connection.getresponse()
pathlib.Path(sys.argv[3]).write_bytes(response.read())
print(response.status)
EOF
query() {
    [[ "$(timeout 30 python3 -I "${tmp_dir}/get.py" "${port}" '/api/v1/query?query=chaos_orders&time=1' "$1")" == 200 ]] \
        || fail 'a query was not answered 200'
}
query "${tmp_dir}/first.json"
query "${tmp_dir}/held.json"
query "${tmp_dir}/none.json"
jq -e '.status == "success" and .data.resultType == "vector"
       and (.data.result | map(.metric.sequence) == [range(0; 8) | tostring])
       and all(.data.result[]; (.metric | keys == ["branch_name", "content", "event_id", "sequence"]) and .value[1] == "1")' \
    "${tmp_dir}/first.json" >/dev/null || fail 'the first query did not get the first answer'
jq -e '(.data.result | map(.metric.sequence) == [range(8; 16) | tostring])
       and (.data.result[0].metric | length == 54 and .event_id == "run-poll-8")
       and all(.data.result[1:][]; .metric | length == 4)' "${tmp_dir}/held.json" >/dev/null \
    || fail 'the second query did not get the held answer with the crowd in its first sample'
[[ "$(grep -o '"l7":"x"' "${tmp_dir}/held.json" | wc -l)" -eq 3 \
    && "$(grep -oE '"l[0-9a-f]+":"x"' "${tmp_dir}/held.json" | sort -u | wc -l)" -eq 50 ]] \
    || fail 'the held answer does not write each of its 50 labels three times over'
jq -e '.data.result == []' "${tmp_dir}/none.json" >/dev/null || fail 'a query without an answer file got samples'
[[ "$(timeout 30 python3 -I "${tmp_dir}/get.py" "${port}" /metrics "${tmp_dir}/other")" == 404 ]] \
    || fail 'a path other than the query API was not refused'

# A reader that leaves before the end is no poll that got the answer.
stopped_poll_crowd_labels=100000
stopped_poll_offer 3-cut 16 20
python3 -I - "${port}" <<'EOF' || fail 'the reader that leaves early could not read the start of an answer'
import socket
import sys

with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=30) as connection:
    connection.sendall(b"GET /api/v1/query?query=chaos_orders HTTP/1.1\r\nHost: prometheus\r\n\r\n")
    assert connection.recv(1024).startswith(b"HTTP/1.1 200")
EOF
for _ in $(seq 1 100); do
    [[ "$(wc -l <"${tmp_dir}/ledger.ndjson")" -ge 4 ]] && break
    sleep 0.1
done
jq -e -s --argjson first "$(wc -c <"${tmp_dir}/first.json")" --argjson held "$(wc -c <"${tmp_dir}/held.json")" '
    map([.kind, .name, .samples, .bytes])[1:3] == [["answered", "1-first", 8, $first], ["answered", "2-held", 8, $held]]
    and (.[3] | .kind == "cut" and .name == "3-cut" and (.error | length > 0))
    and length == 4 and all(.[]; .at_ms > 0)
' "${tmp_dir}/ledger.ndjson" >/dev/null || fail "the ledger does not say what each query got: $(cat "${tmp_dir}/ledger.ndjson")"

# --- The samples the server gave out --------------------------------------------------------------

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
stopped_poll_crowd_labels=50
stopped_poll_offer "${stopped_poll_last}" 16 0
# The scenario reads the ledger from the server's container; here it is a file.
stopped_poll_read_ledger() {
    cp "${tmp_dir}/given.ndjson" "$1/answers.ndjson"
}
given() {
    printf '{"kind":"listening","port":9090,"at_ms":1}\n'
    local name
    for name in "$@"; do
        printf '{"kind":"answered","name":"%s","samples":8,"bytes":1,"at_ms":2}\n' "${name}"
    done
}
given 1-first 2-held 3-last >"${tmp_dir}/given.ndjson"
stopped_poll_ledger_holds "${case_dir}" listening || fail 'a server that listens was not seen'
stopped_poll_ledger_holds "${case_dir}" answered 2-held || fail 'an answer a poll got was not seen'
stopped_poll_accepted "${case_dir}" "${tmp_dir}/accepted.ndjson" || fail 'the samples of three whole answers were not listed'
jq -e -s 'map(.sequence) == [range(0; 24)] and map(.event_id) == [range(0; 24) | "run-poll-\(.)"]' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the accepted ledger does not hold every sample once, in order'
given 1-first 3-last >"${tmp_dir}/given.ndjson"
expect_status 'an answer no poll got is not seen' 1 stopped_poll_ledger_holds "${case_dir}" answered 2-held
expect_status 'a run whose held answer reached no poll is not judged' 1 \
    stopped_poll_accepted "${case_dir}" "${tmp_dir}/unjudged.ndjson"
{
    given 1-first 2-held
    printf '{"kind":"cut","name":"3-last","samples":8,"bytes":1,"error":"BrokenPipeError","at_ms":3}\n'
} >"${tmp_dir}/given.ndjson"
expect_status 'a run with an answer that was cut is not judged' 1 \
    stopped_poll_accepted "${case_dir}" "${tmp_dir}/unjudged.ndjson"

# --- The verdict ---------------------------------------------------------------------------------

cp "${tmp_dir}/accepted.ndjson" "${tmp_dir}/output-exact.ndjson"
# What an image leaves that ends the domain under the answer the ingestor still reads.
jq -c 'select(.sequence < 8 or .sequence >= 16)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/output-lost.ndjson"

strict_verdict() {
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --result "$2" \
        --source "poll=${tmp_dir}/accepted.ndjson" >/dev/null
}
strict_verdict "${tmp_dir}/output-exact.ndjson" "${tmp_dir}/strict-exact.json" \
    || fail 'the exact delivery did not pass the strict verdict'
expect_status 'the lost answer fails the strict verdict' 1 \
    strict_verdict "${tmp_dir}/output-lost.ndjson" "${tmp_dir}/strict-lost.json"

printf "stopped domain 'chaos_poll': every message in motion finished\n" >"${tmp_dir}/answer.txt"
stop_verdict() {
    "${chaos_dir}/verify-graceful-stop.sh" --delivery "$1" --stop-answer "${tmp_dir}/answer.txt" \
        --stop-exit 0 --domain chaos_poll --entity chaos_poll_source --entity chaos_poll_records \
        --entity chaos_poll_publisher --result "${tmp_dir}/stop.json"
}
expect_status 'an exact delivery behind a plain answer passes' 0 stop_verdict "${tmp_dir}/strict-exact.json"
expect_status 'an answer lost behind a plain answer of STOP fails' 1 stop_verdict "${tmp_dir}/strict-lost.json"
jq -e '[.symptoms[].name] == ["missing-records", "silent-cut"] and .symptoms[0].sources == [{source: "poll", count: 8}]' \
    "${tmp_dir}/stop.json" >/dev/null \
    || fail "the lost answer was not named: $(jq -c '.symptoms' "${tmp_dir}/stop.json")"

printf 'stopped-poll self-test passed\n'
