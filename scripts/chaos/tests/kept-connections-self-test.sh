#!/usr/bin/env bash
set -euo pipefail

# Self-test of the kept-connections scenario: its option checks, its record generator, the statements
# it makes, its client's connections mode against a stub endpoint, what it reads from the client's
# ledger, when a run exercised what it is for, and its verdict over synthetic ledgers. Every check
# runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
stub_pid=""
cleanup() {
    if [[ -n "${stub_pid}" ]]; then
        kill "${stub_pid}" 2>/dev/null || true
        wait "${stub_pid}" 2>/dev/null || true
    fi
    rm -rf "${tmp_dir}"
}
trap cleanup EXIT

fail() {
    printf 'kept-connections self-test failed: %s\n' "$*" >&2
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

grep -Fq 'kept-connections' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits kept-connections'
expect_setup_rejection 'kept-connections runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-connections --image fixture --nodes 2
# One node passes the topology rule, so the next rule, the fault's, is the one that refuses.
expect_setup_rejection 'kept-connections runs on one node and takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-connections --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'kept-connections names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario kept-connections --image fixture \
    --expect-failure connection-closed,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-kept-connections.jq" \
    >"${tmp_dir}/input.ndjson"
jq -e -s 'map(.sequence) == [range(1; 7)]
          and map(.branch_name) == ["beta", "alpha", "beta", "alpha", "beta", "alpha"]
          and (map(.event_id) | unique | length) == 6
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-kept-")))' \
    "${tmp_dir}/input.ndjson" >/dev/null || fail 'the generator does not number its records on two branches'

# --- The statements ------------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../kept-connections-scenario.sh
source "${chaos_dir}/kept-connections-scenario.sh"

[[ "$(kept_connections_statement 4)" == 'ALTER PARAMETRIZER chaos_kept_branch SET MAX BRANCHES 1028;' \
    && "$(kept_connections_statement 5)" == 'DROP INGESTOR chaos_kept_extra_1;' \
    && "$(kept_connections_statement 10)" == 'BEGIN; DROP INGESTOR chaos_kept_extra_2; ALTER PARAMETRIZER chaos_kept_branch SET MAX BRANCHES 1034; COMMIT;' ]] \
    || fail 'the statements do not change the parametrizer, drop an ingestor and do both in one transaction'
for ((number = 1; number <= kept_connections_statements; number++)); do
    kept_connections_statement "${number}"
done >"${tmp_dir}/statements.txt"
# Every change names a value of its own, and every ingestor a statement drops is in the graph once and
# dropped once.
[[ -z "$(grep -oE 'MAX BRANCHES [0-9]+' "${tmp_dir}/statements.txt" | sort | uniq -d)" ]] \
    || fail 'two statements set the same MAX BRANCHES'
dropped="$(grep -oE 'DROP INGESTOR [a-z_0-9]+' "${tmp_dir}/statements.txt" | cut -d ' ' -f 3 | sort)"
installed="$(grep -oE 'INGESTOR chaos_kept_extra_[0-9]+' "${chaos_dir}/fixtures/kept-connections.plexus" | cut -d ' ' -f 2 | sort)"
[[ -n "${dropped}" && "${dropped}" == "${installed}" ]] \
    || fail 'the statements do not drop every extra ingestor of the graph exactly once'

# --- The client's connections mode ----------------------------------------------------------------

# The stub endpoints. /answered greets a client, waits until it is ready too and answers each frame
# `completed`, but frame 1 as failed, and closes the connection with 1013 instead of answering frame
# 10. /streamed answers nothing, sends a ping before it reads the first frame of a connection, and
# closes with 1013 after frame 8. The first upgrade of each path is refused with 503. A connection the
# client closes ends without a close frame on /answered, and with one on /streamed. The stub counts
# every frame it reads.
cat >"${tmp_dir}/stub.py" <<'PYTHON'
import base64
import hashlib
import json
import socketserver
import struct
import sys
import threading

lock = threading.Lock()
refused = set()


class Handler(socketserver.StreamRequestHandler):
    def send(self, opcode, payload):
        self.wfile.write(struct.pack("!BB", 0x80 | opcode, len(payload)) + payload)

    def receive(self):
        """The next frame that is no pong, as its opcode and its payload."""
        while True:
            first, second = self.rfile.read(2)
            length = second & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self.rfile.read(2))
            mask = self.rfile.read(4)
            payload = bytes(byte ^ mask[index % 4] for index, byte in enumerate(self.rfile.read(length)))
            if first & 0x0F != 0xA:
                return first & 0x0F, payload
            with lock:
                record("pong", payload.decode())

    def handle(self):
        path = self.rfile.readline().split()[1].decode()
        headers = {}
        while line := self.rfile.readline().strip():
            name, _, value = line.decode().partition(":")
            headers[name.lower()] = value.strip()
        with lock:
            first_upgrade = path not in refused
            refused.add(path)
        if first_upgrade:
            self.wfile.write(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            return
        accept = base64.b64encode(hashlib.sha1(
            (headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        self.wfile.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                         b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
        answered = path == "/answered"
        if answered:
            self.send(0x1, b'{"ready":true}')
            if json.loads(self.receive()[1]) != {"ready": True}:
                raise SystemExit("the client did not finish the signaling")
        else:
            self.send(0x9, b"alive")
        while True:
            opcode, payload = self.receive()
            if opcode == 0x8:
                if not answered:
                    self.send(0x8, payload)
                return
            sequence = json.loads(payload)["sequence"]
            with lock:
                record("frame", sequence, path=path, host=headers["host"])
            if sequence in (8, 10):
                self.send(0x8, struct.pack("!H", 1013) + b"no ingestor took this payload")
                return
            if answered:
                failed = sequence == 1
                self.send(0x1, json.dumps({"outcome": "processing_failed" if failed else "completed",
                                           "cause": "rejected" if failed else "none"}).encode())


def record(kind, value, **fields):
    with open(sys.argv[2], "a", encoding="utf-8") as received:
        received.write(json.dumps({"kind": kind, "value": value, **fields}) + "\n")


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


with Server(("127.0.0.1", 0), Handler) as server:
    with open(sys.argv[1], "w", encoding="utf-8") as port:
        port.write(str(server.server_address[1]))
    server.serve_forever()
PYTHON
python3 -I "${tmp_dir}/stub.py" "${tmp_dir}/stub.port" "${tmp_dir}/received.ndjson" 2>"${tmp_dir}/stub.stderr" &
stub_pid=$!
for _ in $(seq 1 50); do
    [[ -s "${tmp_dir}/stub.port" ]] && break
    sleep 0.1
done
[[ -s "${tmp_dir}/stub.port" ]] || fail 'the stub endpoint did not start'
stub="127.0.0.1:$(<"${tmp_dir}/stub.port")"

# Worker 0 keeps an answered connection and sends records 1, 4, 7 and so on, worker 1 streams 2, 5, 8,
# and worker 2 opens a connection for each of 3, 6, 9.
jq -nc --arg run_id run --argjson count 30 -f "${chaos_dir}/fixtures/generate-kept-connections.jq" \
    >"${tmp_dir}/frames-input.ndjson"
mkdir -p "${tmp_dir}/control"
connections() {
    python3 -I "${chaos_dir}/endpoint-client.py" connections --host chaos-kept.example \
        --answered-path /answered --streamed-path /streamed --targets "${stub}" --interval-ms 20 \
        --input "${tmp_dir}/frames-input.ndjson" --control "${tmp_dir}/control"
}
connections >"${tmp_dir}/ledger.ndjson" 2>"${tmp_dir}/client.stderr" \
    || fail "the client's connections mode failed: $(cat "${tmp_dir}/client.stderr")"
jq -e -s '
    [.[] | select(.kind == "frame")] as $frames
    | [.[] | select(.kind == "opened")] as $opened
    | [.[] | select(.kind == "closed")] as $closed
    | ($frames | map(.sequence) | sort) == [range(1; 31)]
      and all($frames[]; .worker == ((.sequence - 1) % 3)
              and .mode == ["answered", "streamed", "reopened"][.worker] and .started_ms <= .at_ms)
      and all($frames[] | select(.mode != "streamed");
              [.outcome, .cause] == (if .sequence == 1 then ["processing_failed", "rejected"]
                                     elif .sequence == 10 then [null, null] else ["completed", "none"] end))
      and all($frames[] | select(.mode == "streamed"); .outcome == null)
      and ([$opened[] | select(.status == 503)] | length) == 2
      and ([$opened[] | select(.mode == "reopened" and .status == 101)] | length) == 10
      and ([$closed[] | select(.by == "endpoint") | [.mode, .code]] | sort) == [["answered", 1013], ["streamed", 1013]]
      and ([$closed[] | select(.by == "client") | .mode] | group_by(.) | map([.[0], length]))
          == [["answered", 1], ["reopened", 10], ["streamed", 1]]
      and ([.[] | select(.kind == "connections_finished") | .sent] | sort) == [10, 10, 10]
' "${tmp_dir}/ledger.ndjson" >/dev/null \
    || fail "the connections mode did not record every opening, frame and end: $(cat "${tmp_dir}/ledger.ndjson")"
jq -e -s '([.[] | select(.kind == "frame") | .value] | length) == ([.[] | select(.kind == "frame") | .value] | unique | length)
          and all(.[] | select(.kind == "frame"); .host == "chaos-kept.example"
                  and (.path == "/streamed") == (.value % 3 == 2))
          and any(.[]; .kind == "pong" and .value == "alive")' "${tmp_dir}/received.ndjson" >/dev/null \
    || fail "the client sent a frame twice, to another endpoint or left a ping unanswered: $(cat "${tmp_dir}/received.ndjson")"

# A stop file ends every worker before its next frame.
touch "${tmp_dir}/control/stop-endpoint"
connections >"${tmp_dir}/stopped.ndjson" 2>"${tmp_dir}/stopped.stderr" \
    || fail "the stopped client failed: $(cat "${tmp_dir}/stopped.stderr")"
jq -e -s 'map(.kind) == ["connections_finished", "connections_finished", "connections_finished"] and all(.[]; .sent == 0)' \
    "${tmp_dir}/stopped.ndjson" >/dev/null || fail 'a stop file did not end the frames'

# --- What became of the frames, and whether the run exercised the statements ------------------------

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
kept_connections_ledger() {
    printf '%s\n' "${case_dir}/ledger.ndjson"
}
opened() {
    jq -nc --argjson worker "$1" --argjson connection "$2" --argjson at "$3" --argjson status "$4" \
        '{kind: "opened", worker: $worker, mode: ["answered", "streamed", "reopened"][$worker], target: "nervix-1:8080",
          connection: $connection, started_ms: ($at - 1), status: $status, at_ms: $at}'
}
frame() {
    jq -nc --argjson worker "$1" --argjson connection "$2" --argjson sequence "$3" --argjson started "$4" \
        --argjson ended "$5" --argjson outcome "$6" \
        '{kind: "frame", worker: $worker, mode: ["answered", "streamed", "reopened"][$worker], target: "nervix-1:8080",
          connection: $connection, sequence: $sequence, started_ms: $started, outcome: $outcome,
          cause: (if $outcome == null then null elif $outcome == "completed" then "none" else "rejected" end), at_ms: $ended}'
}
closed() {
    jq -nc --argjson worker "$1" --argjson connection "$2" --arg by "$3" --argjson code "$4" --argjson at "$5" \
        '{kind: "closed", worker: $worker, mode: ["answered", "streamed", "reopened"][$worker], target: "nervix-1:8080",
          connection: $connection, by: $by, closed: "frame", code: $code, reason: "", at_ms: $at}'
}
statement() {
    jq -nc --argjson number "$1" --arg text "$2" --argjson requested "$3" --argjson answered "$4" --argjson exit_code "$5" \
        --argjson paused "$6" \
        '{statement: $number, text: $text, requested_ms: $requested, answered_ms: $answered,
          duration_ms: ($answered - $requested), exit_code: $exit_code, domain_pause: $paused}'
}
change='ALTER PARAMETRIZER chaos_kept_branch SET MAX BRANCHES 1025;'
drop='DROP INGESTOR chaos_kept_extra_1;'
{
    opened 0 1 10 101
    opened 1 1 10 101
    frame 0 1 1 100 900 '"completed"'
    frame 1 1 2 100 100 null
    opened 2 1 110 101
    frame 2 1 3 120 130 '"completed"'
    closed 2 1 client 1000 131
    frame 0 1 4 1100 1110 '"processing_failed"'
    closed 1 1 endpoint 1013 1120
    opened 1 2 1130 503
    opened 1 3 1140 101
    frame 1 3 5 1200 1200 null
    frame 0 1 7 1210 1220 null
    closed 0 1 endpoint 1013 1220
    closed 1 3 client 1000 1230
} >"${case_dir}/ledger.ndjson"
statement 1 "${change}" 90 1000 0 true >"${case_dir}/statements.ndjson"
statement 2 "${drop}" 1010 1090 0 false >>"${case_dir}/statements.ndjson"
kept_connections_frames "${case_dir}"
jq -e '.frames == 6 and .by_mode == {answered: 3, streamed: 2, reopened: 1}
       and .answers == {completed: 2, processing_failed: 1, "null": 1}
       and .connections.opened == {answered: 1, reopened: 1, streamed: 2}
       and (.connections.ended_by_endpoint | map([.worker, .connection, .code])) == [[1, 1, 1013], [0, 1, 1013]]
       and (.refused_upgrades | map([.worker, .connection, .status])) == [[1, 2, 503]]
       and .taken == [1, 3, 5] and .failed == [{sequence: 4, outcome: "processing_failed", cause: "rejected"}]
       and .unanswered == [7] and .uncertain == [2]
       and .sent == [[1, 4, 7], [2], [5], [3]]
       and .statements_without_frames == [2] and .drops_without_connections == []' \
    "${case_dir}/frames.json" >/dev/null || fail "the ledger is not summarized: $(cat "${case_dir}/frames.json")"

# A run whose frames of every kind overlap each statement, and that sends one more after the drop on
# the connection that was open before it.
{
    opened 0 1 10 101
    opened 1 1 10 101
    opened 2 1 10 101
    frame 0 1 1 100 1050 '"completed"'
    frame 1 1 2 100 1050 null
    frame 2 1 3 100 1050 '"completed"'
    frame 0 1 4 1100 1110 '"completed"'
} >"${case_dir}/ledger.ndjson"
echo '{"ingestor_stops": 1, "ingestor_starts": 1}' >"${case_dir}/restarts.json"
kept_connections_frames "${case_dir}"
kept_connections_exercised "${case_dir}" || fail 'a run whose statements met frames of every kind did not count'
echo '{"ingestor_stops": 0, "ingestor_starts": 0}' >"${case_dir}/restarts.json"
! kept_connections_exercised "${case_dir}" || fail 'a run whose rebuilds never stopped the ingestor counted'
echo '{"ingestor_stops": 1, "ingestor_starts": 1}' >"${case_dir}/restarts.json"
statement 1 "${change}" 90 1000 0 false >"${case_dir}/statements.ndjson"
statement 2 "${drop}" 1010 1090 0 false >>"${case_dir}/statements.ndjson"
! kept_connections_exercised "${case_dir}" || fail 'a run whose change did not pause the domain counted'
statement 1 "${change}" 90 1000 0 true >"${case_dir}/statements.ndjson"
statement 2 "${drop}" 1010 1090 0 false >>"${case_dir}/statements.ndjson"
grep -v '"sequence":4,' "${case_dir}/ledger.ndjson" >"${case_dir}/ledger.next"
mv "${case_dir}/ledger.next" "${case_dir}/ledger.ndjson"
kept_connections_frames "${case_dir}"
jq -e '.drops_without_connections == [2]' "${case_dir}/frames.json" >/dev/null \
    || fail 'a drop that met no open connection is not named'
! kept_connections_exercised "${case_dir}" || fail 'a run with a drop that met no open connection counted'
# The endpoint's end of a connection that was open before the drop is a symptom, so the drop counts.
# The end of a connection that was opened since says nothing about it.
cp "${case_dir}/ledger.ndjson" "${case_dir}/ledger.next"
closed 0 1 endpoint 1013 1020 >>"${case_dir}/ledger.ndjson"
kept_connections_frames "${case_dir}"
kept_connections_exercised "${case_dir}" || fail 'a drop whose connection the endpoint ended did not count'
mv "${case_dir}/ledger.next" "${case_dir}/ledger.ndjson"
{
    opened 0 2 1015 101
    closed 0 2 endpoint 1013 1020
} >>"${case_dir}/ledger.ndjson"
kept_connections_frames "${case_dir}"
! kept_connections_exercised "${case_dir}" || fail 'the end of a connection opened after the drop counted for it'

# --- The verdict ---------------------------------------------------------------------------------

# Judges the output DELIVERED of a run whose client wrote ${case_dir}/ledger.ndjson, as the scenario
# does.
verdict() {
    local delivered="$1"
    kept_connections_frames "${case_dir}"
    jq -nc --slurpfile frames "${case_dir}/frames.json" --slurpfile delivered "${delivered}" '
        def keyed: map({key: tostring, value: true}) | from_entries;
        ($frames[0].taken | keyed) as $taken
        | ($frames[0] | [.failed[].sequence] + .unanswered + .uncertain | keyed) as $untaken
        | ($delivered | map(.sequence) | keyed) as $arrived
        | inputs | (.sequence | tostring) as $sequence
        | select($taken[$sequence] or ($untaken[$sequence] and $arrived[$sequence]))
    ' "${tmp_dir}/input.ndjson" >"${case_dir}/accepted.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${delivered}" --result "${case_dir}/delivery.json" \
        --source "frames=${case_dir}/accepted.ndjson" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${delivered}: $(cat "${case_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile frames "${case_dir}/frames.json" \
        --slurpfile delivered "${delivered}" --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${chaos_dir}/verify-kept-connections.jq"
}
records() {
    local sequence
    for sequence in "$@"; do
        grep "\"sequence\":${sequence}," "${tmp_dir}/input.ndjson"
    done
}

# The six records, sent in turn by the three workers on connections their client closed.
whole_ledger() {
    opened 0 1 10 101
    opened 1 1 10 101
    opened 2 1 10 101
    frame 0 1 1 100 110 '"completed"'
    frame 1 1 2 100 100 null
    frame 2 1 3 100 110 '"completed"'
    frame 0 1 4 120 130 '"completed"'
    frame 1 1 5 120 120 null
    frame 2 1 6 120 130 '"completed"'
    closed 0 1 client 1000 140
    closed 1 1 client 1000 140
    closed 2 1 client 1000 140
}
statement 1 "${change}" 90 1000 0 true >"${case_dir}/statements.ndjson"

whole_ledger >"${case_dir}/ledger.ndjson"
verdict "${tmp_dir}/input.ndjson" | jq -e '.scenario == "kept-connections" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'connections that lasted and records that arrived once did not pass'

# The defects: a frame answered as failed although its record arrived, after a drop, and connections
# the endpoint closed, after a rebuild, with a frame that was never answered.
{
    whole_ledger | grep -v '"sequence":4,' | grep -v '"kind":"closed","worker":0' | grep -v '"kind":"closed","worker":1'
    frame 0 1 4 120 130 '"processing_failed"'
    closed 0 1 endpoint 1013 140
    closed 1 1 endpoint 1013 140
    opened 0 2 150 503
} >"${case_dir}/ledger.ndjson"
records 1 2 3 4 6 >"${tmp_dir}/defect.ndjson"
verdict "${tmp_dir}/defect.ndjson" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "connection-closed", count: 2, codes: [1013]},
                          {name: "upgrade-refused", count: 1, statuses: [503]},
                          {name: "failed-but-delivered", count: 1, sequences: [4]}]' >/dev/null \
    || fail 'closed connections, a refused upgrade and an untrue answer are not named as their own symptoms'

{
    whole_ledger | grep -v '"sequence":4,' | grep -v '"sequence":3,'
    frame 0 1 4 120 130 '"not_admitted"'
    frame 2 1 3 100 110 null
} >"${case_dir}/ledger.ndjson"
records 1 2 5 6 >"${tmp_dir}/failed.ndjson"
verdict "${tmp_dir}/failed.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map([.name, .sequences])) == [["failed-frames", [4]], ["unanswered-frames", [3]]]' >/dev/null \
    || fail 'a frame that failed and one without an answer are not symptoms'

whole_ledger >"${case_dir}/ledger.ndjson"
records 1 2 3 4 6 >"${tmp_dir}/lost.ndjson"
verdict "${tmp_dir}/lost.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]' >/dev/null \
    || fail 'a frame read before its client closed the connection and never delivered is not missing'
records 1 2 3 4 5 6 1 >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

# Records 1 and 7 are of one branch and one connection. Records 2 and 1 are not, so either may come
# first.
jq -nc --arg run_id run --argjson count 7 -f "${chaos_dir}/fixtures/generate-kept-connections.jq" \
    >"${tmp_dir}/input.ndjson"
{
    whole_ledger
    frame 0 1 7 132 138 '"completed"'
} >"${case_dir}/ledger.ndjson"
records 2 1 3 4 5 6 7 >"${tmp_dir}/interleaved.ndjson"
verdict "${tmp_dir}/interleaved.ndjson" | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'records of different connections in another order did not pass'
records 7 2 3 1 4 5 6 >"${tmp_dir}/reordered.ndjson"
verdict "${tmp_dir}/reordered.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "reordered-records", count: 1, sequences: [7]}]' >/dev/null \
    || fail 'a record that overtook one of its connection and branch is not a symptom'

statement 1 "${change}" 90 1000 1 false >"${case_dir}/statements.ndjson"
verdict "${tmp_dir}/input.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "statement-refused", statement: 1}]' >/dev/null \
    || fail 'a statement that failed is not a symptom'

printf 'kept-connections self-test passed\n'
