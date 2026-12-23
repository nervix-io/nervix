#!/usr/bin/env bash
set -euo pipefail

# Self-test of the kept-connections scenario: its option checks, its record generator, the statements
# and alterations it makes, its client's connections mode against a stub endpoint, what it reads from
# the client's ledger and the node logs, how it limits the pause of an alteration, when a run exercised
# what it is for, and its verdict over synthetic ledgers. Every check runs without Docker or a product
# image.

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
graph="${chaos_dir}/fixtures/kept-connections.plexus"
dropped="$(grep -oE 'DROP INGESTOR [a-z_0-9]+' "${tmp_dir}/statements.txt" | cut -d ' ' -f 3 | sort)"
installed="$(grep -oE 'INGESTOR chaos_kept_extra_[0-9]+' "${graph}" | cut -d ' ' -f 2 | sort)"
[[ -n "${dropped}" && "${dropped}" == "${installed}" ]] \
    || fail 'the statements do not drop every extra ingestor of the graph exactly once'

# An alteration names one codec for every ingestor of the clients, in one transaction. The first one
# names the codec that no ingestor of the graph has yet.
[[ "$(kept_connections_alteration chaos_kept_json)" == 'BEGIN; ALTER HTTP ENDPOINT INGESTOR chaos_kept_posted_source SET DECODE USING chaos_kept_json; ALTER WEBSOCKETS ENDPOINT INGESTOR chaos_kept_answered_source SET DECODE USING chaos_kept_json; '*' COMMIT;' ]] \
    || fail "an alteration is not one transaction: $(kept_connections_alteration chaos_kept_json)"
ingestor_heads() {
    grep -oE '(HTTP|WEBSOCKETS) ENDPOINT INGESTOR [a-z_0-9]+' | grep -v chaos_kept_extra | sort
}
[[ "$(kept_connections_alteration chaos_kept_json | ingestor_heads)" == "$(ingestor_heads <"${graph}")" ]] \
    || fail 'an alteration does not replace every ingestor of the clients'
[[ "$(grep -oE 'CREATE WIRE JSON CODEC [a-z_]+' "${graph}" | cut -d ' ' -f 5 | sort)" \
    == "$(printf '%s\n' "${kept_connections_codecs[@]}" | sort)" ]] || fail 'the alterations name codecs the graph does not have'
[[ "$(grep -oE 'DECODE USING [a-z_]+' "${graph}" | sort -u)" == "DECODE USING ${kept_connections_codecs[1]}" ]] \
    || fail 'the first alteration does not name another codec than the graph'

# --- The client's connections mode ----------------------------------------------------------------

# The stub endpoints. /answered and /ahead greet a client and wait until it is ready too. /answered
# answers each frame `completed`, but frame 1 as failed, and closes the connection with 1013 instead of
# answering frame 11. /ahead reads two frames before it answers the first, and closes with 1013 instead
# of answering frame 14, the first of two, and frame 29, the second of two. /streamed answers nothing,
# sends a ping before it reads the first frame of a connection, and closes with 1013 after frame 7. The
# first upgrade of each path is refused with 503. A connection the client closes ends without a close
# frame on the paths that answer, and with one on /streamed. /posted answers 202, but post 5 with 503,
# and post 10 with nothing. The stub counts every frame and post it reads.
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
closed_instead = (7, 11, 14, 29)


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

    def read_sequence(self, kind, path, headers, payload):
        sequence = json.loads(payload)["sequence"]
        with lock:
            record(kind, sequence, path=path, host=headers["host"])
        return sequence

    def answer_post(self, path, headers):
        body = self.rfile.read(int(headers["content-length"]))
        sequence = self.read_sequence("post", path, headers, body)
        if sequence == 5:
            self.wfile.write(b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 3\r\nContent-Length: 0\r\n\r\n")
        elif sequence != 10:
            self.wfile.write(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n")

    def handle(self):
        method, path = self.rfile.readline().decode().split()[:2]
        headers = {}
        while line := self.rfile.readline().strip():
            name, _, value = line.decode().partition(":")
            headers[name.lower()] = value.strip()
        if method == "POST":
            self.answer_post(path, headers)
            return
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
        answered = path != "/streamed"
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
            sequences = [self.read_sequence("frame", path, headers, payload)]
            if path == "/ahead":
                sequences.append(self.read_sequence("frame", path, headers, self.receive()[1]))
            for sequence in sequences:
                if sequence in closed_instead:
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

# Worker 0 keeps an answered connection and sends records 1, 6, 11 and so on, worker 1 streams 2, 7, 12,
# worker 2 opens a connection for each of 3, 8, 13, worker 3 sends 4 and 9 together, then 14 and 19, and
# worker 4 posts 5, 10, 15.
jq -nc --arg run_id run --argjson count 50 -f "${chaos_dir}/fixtures/generate-kept-connections.jq" \
    >"${tmp_dir}/frames-input.ndjson"
mkdir -p "${tmp_dir}/control"
connections() {
    python3 -I "${chaos_dir}/endpoint-client.py" connections --host chaos-kept.example \
        --answered-path /answered --streamed-path /streamed --ahead-path /ahead --posted-path /posted \
        --targets "${stub}" --interval-ms 20 --answer-timeout-seconds 10 \
        --input "${tmp_dir}/frames-input.ndjson" --control "${tmp_dir}/control"
}
connections >"${tmp_dir}/ledger.ndjson" 2>"${tmp_dir}/client.stderr" \
    || fail "the client's connections mode failed: $(cat "${tmp_dir}/client.stderr")"
jq -e -s '
    [.[] | select(.kind == "frame")] as $frames
    | [.[] | select(.kind == "post")] as $posts
    | [.[] | select(.kind == "opened")] as $opened
    | [.[] | select(.kind == "closed")] as $closed
    | ($frames + $posts | map(.sequence) | sort) == [range(1; 51)]
      and all(($frames + $posts)[]; .worker == ((.sequence - 1) % 5)
              and .mode == ["answered", "streamed", "reopened", "ahead", "posted"][.worker]
              and .started_ms <= .at_ms)
      and all($frames[] | select(.mode != "streamed");
              [.outcome, .cause] == (if .sequence == 1 then ["processing_failed", "rejected"]
                                     elif IN(.sequence; 11, 14, 19, 29) then [null, null]
                                     else ["completed", "none"] end))
      and all($frames[] | select(.mode == "streamed"); .outcome == null)
      and ($posts | sort_by(.sequence) | map([.status, .retry_after]))
          == [[503, "3"], [null, null], (range(8) | [202, null])]
      and ([$opened[] | select(.status == 503)] | length) == 3
      and ([$opened[] | select(.mode == "reopened" and .status == 101)] | length) == 10
      and ([$closed[] | select(.by == "endpoint") | [.mode, .code]] | sort)
          == [["ahead", 1013], ["ahead", 1013], ["answered", 1013], ["streamed", 1013]]
      and ([$closed[] | select(.by == "client") | .mode] | group_by(.) | map([.[0], length]))
          == [["ahead", 1], ["answered", 1], ["reopened", 10], ["streamed", 1]]
      and ([.[] | select(.kind == "connections_finished") | .sent] | sort) == [10, 10, 10, 10, 10]
' "${tmp_dir}/ledger.ndjson" >/dev/null \
    || fail "the connections mode did not record every opening, frame, post and end: $(cat "${tmp_dir}/ledger.ndjson")"
jq -e -s '[.[] | select(.kind != "pong")] as $read
          | ($read | length) == ($read | map(.value) | unique | length)
            and all($read[]; .host == "chaos-kept.example"
                    and .path == ["/posted", "/answered", "/streamed", "/answered", "/ahead"][.value % 5]
                    and (.kind == "post") == (.path == "/posted"))
            and any(.[]; .kind == "pong" and .value == "alive")' "${tmp_dir}/received.ndjson" >/dev/null \
    || fail "the client sent a record twice, to another endpoint or left a ping unanswered: $(cat "${tmp_dir}/received.ndjson")"

# A stop file ends every worker before its next record.
touch "${tmp_dir}/control/stop-endpoint"
connections >"${tmp_dir}/stopped.ndjson" 2>"${tmp_dir}/stopped.stderr" \
    || fail "the stopped client failed: $(cat "${tmp_dir}/stopped.stderr")"
jq -e -s 'map([.kind, .sent]) == [range(5) | ["connections_finished", 0]]' "${tmp_dir}/stopped.ndjson" >/dev/null \
    || fail 'a stop file did not end the client'

# --- What became of the records, and whether the run exercised the statements -----------------------

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
kept_connections_ledger() {
    printf '%s\n' "${case_dir}/ledger.ndjson"
}
# Every worker of the ledgers below sends to the first node.
mode_of() {
    local modes=(answered streamed reopened ahead posted)
    printf '%s\n' "${modes[$1]}"
}
opened() {
    jq -nc --argjson worker "$1" --arg mode "$(mode_of "$1")" --argjson connection "$2" --argjson at "$3" \
        --argjson status "$4" \
        '{kind: "opened", worker: $worker, mode: $mode, target: "nervix-1:8080", connection: $connection,
          started_ms: ($at - 1), status: $status, at_ms: $at}'
}
frame() {
    jq -nc --argjson worker "$1" --arg mode "$(mode_of "$1")" --argjson connection "$2" --argjson sequence "$3" \
        --argjson started "$4" --argjson ended "$5" --argjson outcome "$6" \
        '{kind: "frame", worker: $worker, mode: $mode, target: "nervix-1:8080", connection: $connection,
          sequence: $sequence, started_ms: $started, outcome: $outcome,
          cause: (if $outcome == null then null elif $outcome == "completed" then "none" else "rejected" end), at_ms: $ended}'
}
closed() {
    jq -nc --argjson worker "$1" --arg mode "$(mode_of "$1")" --argjson connection "$2" --arg by "$3" \
        --argjson code "$4" --argjson at "$5" \
        '{kind: "closed", worker: $worker, mode: $mode, target: "nervix-1:8080", connection: $connection, by: $by,
          closed: "frame", code: $code, reason: "", at_ms: $at}'
}
post() {
    jq -nc --argjson sequence "$1" --argjson started "$2" --argjson ended "$3" --argjson status "$4" \
        '{kind: "post", worker: 4, mode: "posted", target: "nervix-1:8080", sequence: $sequence, started_ms: $started,
          status: $status, outcome: null, retry_after: null, at_ms: $ended}'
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
    # The endpoint called one pair off during the first statement and one during the alteration. The
    # first frame of the second pair had its answer already, no statement was near the third, and the
    # end of the fourth names no code.
    opened 3 1 10 101
    frame 3 1 8 200 210 null
    frame 3 1 9 200 210 null
    closed 3 1 endpoint 1013 210
    opened 3 2 220 101
    frame 3 2 10 300 310 '"completed"'
    frame 3 2 11 300 320 null
    closed 3 2 endpoint 1013 320
    opened 3 3 330 101
    frame 3 3 12 1500 1510 null
    frame 3 3 13 1500 1510 null
    closed 3 3 endpoint 1013 1510
    opened 3 4 1520 101
    frame 3 4 14 2010 2020 null
    frame 3 4 15 2010 2020 null
    closed 3 4 endpoint null 2020
    opened 3 5 2030 101
    frame 3 5 16 2040 2050 null
    frame 3 5 17 2040 2050 null
    closed 3 5 endpoint 1013 2050
    post 18 500 510 202
    post 19 520 530 503
    post 20 540 550 null
} >"${case_dir}/ledger.ndjson"
statement 1 "${change}" 90 1000 0 true >"${case_dir}/statements.ndjson"
statement 2 "${drop}" 1010 1090 0 false >>"${case_dir}/statements.ndjson"
statement 1 'an alteration' 2000 2100 0 false >"${case_dir}/alterations.ndjson"
# The pause of a node, from the moment it began to its end, with the moments the ingestor's copy stopped
# and the next one started, and whether it ended between the two. The third one below did so on a node
# that no post went to.
hold() {
    jq -nc --argjson statement "$1" --arg host "$2" --argjson entered "$3" --argjson stopped "$4" --argjson left "$5" \
        --argjson started "$6" --argjson outlasted "$7" \
        '{statement: $statement, host: $host, limit_ms: 25, entered_ms: $entered, stopped_ms: $stopped,
          left_ms: $left, started_ms: $started, outlasted: $outlasted}'
}
{
    hold 1 nervix-1 400 505 515 530 true
    hold 2 nervix-1 400 520 515 530 false
    hold 3 nervix-2 400 505 515 530 true
} >"${case_dir}/holds.ndjson"
kept_connections_frames "${case_dir}"
jq -e '.frames == 16 and .by_mode == {answered: 3, streamed: 2, reopened: 1, ahead: 10, posted: 3}
       and .answers == {completed: 3, processing_failed: 1, "null": 10}
       and .posts == {"202": 1, "503": 1, "null": 1}
       and .connections.opened == {ahead: 5, answered: 1, reopened: 1, streamed: 2}
       and .connections.called_off == 2
       and (.connections.ended_by_endpoint | map([.worker, .connection, .code]) | sort)
           == [[0, 1, 1013], [1, 1, 1013], [3, 2, 1013], [3, 3, 1013], [3, 4, null]]
       and (.refused_upgrades | map([.worker, .connection, .status])) == [[1, 2, 503]]
       and (.refused_posts | map([.sequence, .status])) == [[19, 503]]
       and .taken == [1, 3, 5, 10, 18]
       and .failed == [{sequence: 4, outcome: "processing_failed", cause: "rejected"}]
       and (.unanswered | map([.sequence, .code]))
           == [[7, 1013], [11, 1013], [12, 1013], [13, 1013], [14, null], [15, null]]
       and .called_off == [8, 9, 16, 17] and .uncertain == [2] and .unanswered_posts == [20]
       and .sent == [[1, 4, 7], [2], [5], [3], [8, 9], [10, 11], [12, 13], [14, 15], [16, 17], [18, 19, 20]]
       and .statements_without_traffic == [2] and .drops_without_connections == []
       and (.outlasted_holds | map([.statement, .host, .limit_ms, .kept_posts]))
           == [[1, "nervix-1", 25, 1], [3, "nervix-2", 25, 0]]' \
    "${case_dir}/frames.json" >/dev/null || fail "the ledger is not summarized: $(cat "${case_dir}/frames.json")"

# --- The alterations and the limit of their pause --------------------------------------------------

# What a node logs about an alteration, from lines of MOMENT EVENT INGESTOR on standard input.
node_log() {
    local moment event ingestor
    while read -r moment event ingestor; do
        printf '1970-01-01T00:00:%sZ  INFO nervix_server::runtime: %s domain="chaos_kept" ingestor="%s" cause="entity hold"\n' \
            "${moment}" "${event//_/ }" "${ingestor}"
    done
}
# Two nodes. The first begins and ends its pause in two stages, and logs the same about another ingestor.
mkdir -p "${tmp_dir}/pauses"
cat >"${tmp_dir}/pauses/nervix-1.txt" <<'LOG'
01.010900 ingestor_entered_quiesce chaos_kept_ahead_source
01.011250 ingestor_entered_quiesce chaos_kept_posted_source
01.015000 ingestor_entered_quiesce chaos_kept_posted_source
01.015125 ingestor_left_quiesce chaos_kept_posted_source
01.030750 stopped_ingestor_instance chaos_kept_posted_source
01.036000 ingestor_left_quiesce chaos_kept_posted_source
01.036500 started_ingestor_instance chaos_kept_posted_source_too
01.044875 started_ingestor_instance chaos_kept_posted_source
LOG
cat >"${tmp_dir}/pauses/nervix-2.txt" <<'LOG'
01.011500 ingestor_entered_quiesce chaos_kept_posted_source
01.031000 stopped_ingestor_instance chaos_kept_posted_source
01.036500 ingestor_left_quiesce chaos_kept_posted_source
01.043000 started_ingestor_instance chaos_kept_posted_source
LOG
# Reads the pauses of alteration 7 on both nodes, after sed changed what one of them logged: NODE EDIT.
read_pauses() {
    local host
    for host in nervix-1 nervix-2; do
        sed -E "$([[ "${host}" == "$1" ]] && printf '%s' "$2")" "${tmp_dir}/pauses/${host}.txt" \
            | node_log >"${tmp_dir}/pauses/node-${host}-7.log"
    done
    read_pause_logs
}
read_pause_logs() {
    jq -nRc --arg ingestor chaos_kept_posted_source --argjson statement 7 --argjson hosts '["nervix-1", "nervix-2"]' \
        --argjson limit_ms 25 -f "${chaos_dir}/kept-connections-holds.jq" \
        "${tmp_dir}/pauses/node-nervix-1-7.log" "${tmp_dir}/pauses/node-nervix-2-7.log"
}
read_pauses none '' >"${tmp_dir}/pauses/log.ndjson"
sed -i -E 's/^([^ ]+)  INFO nervix_server::runtime: (.*) domain="([a-z_]+)" ingestor="([a-z_]+)".*/{"timestamp":"\1","level":"INFO","fields":{"message":"\2","domain":"\3","ingestor":"\4"}}/' \
    "${tmp_dir}/pauses/node-nervix-1-7.log" "${tmp_dir}/pauses/node-nervix-2-7.log"
read_pause_logs >"${tmp_dir}/pauses/json.ndjson"
for form in log json; do
    jq -e -s '. == [{statement: 7, host: "nervix-1", limit_ms: 25, entered_ms: 1011.25, stopped_ms: 1030.75,
                     left_ms: 1036, started_ms: 1044.875, outlasted: true},
                    {statement: 7, host: "nervix-2", limit_ms: 25, entered_ms: 1011.5, stopped_ms: 1031,
                     left_ms: 1036.5, started_ms: 1043, outlasted: true}]' "${tmp_dir}/pauses/${form}.ndjson" >/dev/null \
        || fail "the pauses are not read from the nodes' ${form}: $(cat "${tmp_dir}/pauses/${form}.ndjson")"
done
# A pause counts only if its limit must have ended it. One that ended before its copy stopped had one.
# One that ended after some node had started its next copy may have been ended by the alteration, and
# so may each one while the start on a node is not known.
read_pauses nervix-1 's/^01.036000 /01.030000 /' | jq -e -s 'map([.left_ms, .outlasted]) == [[1030, false], [1036.5, true]]' >/dev/null \
    || fail 'a pause that ended before its copy stopped counts as one that ended without a copy'
read_pauses nervix-1 's/^01.036000 /01.043500 /' | jq -e -s 'map([.left_ms, .outlasted]) == [[1043.5, false], [1036.5, true]]' >/dev/null \
    || fail 'a pause that ended after another node had started its next copy counts as one that its limit ended'
read_pauses nervix-2 '/^01.043000 /d' | jq -e -s 'map([.started_ms, .outlasted]) == [[1044.875, false], [null, false]]' >/dev/null \
    || fail 'a pause counts as one that its limit ended although a node did not start its next copy'

[[ "$(kept_connections_log_time 1797998408007)" == 1797998408.007 ]] || fail 'a moment of the node logs is written wrongly'
{
    hold 1 nervix-1 1000 1020 1050 1030 false
    hold 1 nervix-2 1000 1030 1050 1040 false
    hold 1 nervix-3 1000 1010 1050 1012 false
    hold 2 nervix-1 2000 null 2025 null false
    hold 3 nervix-1 3000 3000 3050 3000.25 false
} >"${case_dir}/holds.ndjson"
[[ "$(kept_connections_gap_ms "${case_dir}" 1)" == 25 ]] || fail 'the limit is not the middle of the gap most nodes showed'
[[ -z "$(kept_connections_gap_ms "${case_dir}" 2)" ]] || fail 'a limit was chosen although the alteration showed no gap'
[[ "$(kept_connections_gap_ms "${case_dir}" 3)" == 1 ]] || fail 'the shortest limit is not one millisecond'

# Five alterations of three nodes. The first shows the gap. The second is refused, because the limit
# passed while the domain drained, so the third runs without that limit and shows the gap again. The
# pauses of the fourth and the fifth end without a copy, after they kept two and three posts. In a
# subshell, which replaces what reaches the nodes.
(
    # shellcheck disable=SC2034 # the scenario reads it
    node_hosts=(nervix-1 nervix-2 nervix-3)
    altered=0
    cli_command() {
        printf '%s\n' "$1" >>"${case_dir}/limits.txt"
    }
    owned_service_container() {
        printf 'container-%s\n' "$1"
    }
    endpoint_statement_make() {
        local answer='altered' status=0
        altered="$3"
        if ((altered == 2)); then
            answer="Error: server parse error: timed out draining domain 'chaos_kept' for model alteration: pending_node=nervix-2"
            status=1
        fi
        printf '%s\n' "${answer}" >"$1/statement-$3.txt"
        statement "$3" "$4" "$((altered * 1000))" "$((altered * 1000 + 400))" "${status}" false >>"$1/statements.ndjson"
    }
    run_bounded() {
        printf '%s\n' "$*" >>"${case_dir}/log-reads.txt"
        local events=("${altered}:010 ingestor_entered_quiesce" "${altered}:030 stopped_ingestor_instance")
        case "${altered}" in
            1 | 3) events+=("${altered}:040 started_ingestor_instance" "${altered}:041 ingestor_left_quiesce") ;;
            2) events=("${altered}:010 ingestor_entered_quiesce" "${altered}:035 ingestor_left_quiesce") ;;
            *) events+=("${altered}:035 ingestor_left_quiesce" "${altered}:045 started_ingestor_instance") ;;
        esac
        printf '%s chaos_kept_posted_source\n' "${events[@]}" | sed 's/^\([0-9]\):/0\1./' | node_log
    }
    endpoint_statement_read_ledger() {
        printf '%s\n' "${altered}" >>"${case_dir}/ledger-reads.txt"
        {
            post 1 2005 2015 202
            post 2 4012 4014 202
            post 3 4020 4034 202
            post 4 4030 4035 202
            ((altered < 5)) || { post 5 5012 5014 202 && post 6 5016 5018 202 && post 7 5020 5022 202; }
        } >"$2"
    }
    : >"${case_dir}/alterations.ndjson"
    : >"${case_dir}/holds.ndjson"
    kept_connections_outlast_pauses "${case_dir}"
) >"${tmp_dir}/alterations.out" 2>&1 || fail "the alterations failed: $(cat "${tmp_dir}/alterations.out")"
jq -e -s 'map([.statement, .limit_ms, .exit_code, .expired])
              == [[1, 30000, 0, false], [2, 25, 1, true], [3, 30000, 0, false], [4, 25, 0, false], [5, 28, 0, false]]
          and map(.text | [scan("USING ([a-z_]+)")[0]] | unique)
              == [["chaos_kept_json_again"], ["chaos_kept_json"], ["chaos_kept_json"], ["chaos_kept_json_again"],
                  ["chaos_kept_json"]]' \
    "${case_dir}/alterations.ndjson" >/dev/null \
    || fail "the alterations do not follow the gap: $(cat "${case_dir}/alterations.ndjson")"
jq -e '[.outlasted_holds[] | select(.host == "nervix-1") | [.statement, .kept_posts]] == [[4, 2], [5, 3]]' \
    "${case_dir}/frames.json" >/dev/null \
    || fail "the posts of the pauses that ended without a copy are not counted: $(cat "${case_dir}/frames.json")"
[[ "$(<"${case_dir}/limits.txt")" == 'ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 25ms;
ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 30000ms;
ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 25ms;
ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 28ms;
ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 30000ms;' ]] || fail "the pauses were limited otherwise: $(cat "${case_dir}/limits.txt")"
[[ "$(sed -n 15p "${case_dir}/log-reads.txt")" == '30 docker logs --since 5.000 container-nervix-3' ]] \
    || fail "the node logs were read otherwise: $(cat "${case_dir}/log-reads.txt")"
[[ "$(<"${case_dir}/ledger-reads.txt")" == $'4\n5' ]] \
    || fail "the client's ledger was not read after exactly the pauses that ended without a copy: $(cat "${case_dir}/ledger-reads.txt")"
: >"${case_dir}/alterations.ndjson"
: >"${case_dir}/holds.ndjson"

# --- Whether the run exercised the statements ------------------------------------------------------

# One node runs no alterations.
node_hosts=(nervix-1)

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
node_hosts=(nervix-1 nervix-2 nervix-3)
! kept_connections_exercised "${case_dir}" || fail 'a run on three nodes counted although no pause ended without a copy'
cp "${case_dir}/ledger.ndjson" "${case_dir}/ledger.next"
{
    for sequence in 11 12 13 14 15; do
        post "${sequence}" 500 510 202
    done
    post 16 1020 1030 202
} >>"${case_dir}/ledger.ndjson"
hold 1 nervix-1 400 505 515 530 true >"${case_dir}/holds.ndjson"
kept_connections_frames "${case_dir}"
kept_connections_exercised "${case_dir}" || fail 'a run whose pauses kept enough posts and ended without a copy did not count'
node_hosts=(nervix-1)
: >"${case_dir}/holds.ndjson"
mv "${case_dir}/ledger.next" "${case_dir}/ledger.ndjson"
kept_connections_frames "${case_dir}"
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

# How a run concludes from its verdict. Prints each finding, and the category of a failure or the word
# `concluded`. In a subshell, which replaces what records them.
conclusion() {
    (
        kept_connections_settled_within_bound="$1"
        recovery_finding() {
            printf '%s\n' "$2"
        }
        kept_connections_fail() {
            printf '%s failure\n' "$1"
            exit 0
        }
        kept_connections_conclude "${case_dir}"
        printf 'concluded\n'
    )
}
echo '{"verdict": "fail", "symptoms": [{"name": "connection-closed", "count": 2, "codes": [1013]}]}' >"${case_dir}/verdict.json"
[[ "$(conclusion false)" == 'connection-closed: {"count":2,"codes":[1013]}; see kept-connections/verdict.json
concluded' ]] || fail "a symptom of a run that did not meet everything is no finding: $(conclusion false)"
echo '{"verdict": "pass", "symptoms": []}' >"${case_dir}/verdict.json"
[[ "$(conclusion true)" == 'injection failure' ]] || fail "a run that did not meet what it is for passed: $(conclusion true)"
closed 0 1 endpoint 1013 1021 >>"${case_dir}/ledger.ndjson"
kept_connections_frames "${case_dir}"
[[ "$(conclusion false)" == 'observation failure' ]] || fail "a run whose output did not settle passed: $(conclusion false)"
[[ "$(conclusion true)" == concluded ]] || fail "a run that met what it is for did not pass: $(conclusion true)"

# --- The verdict ---------------------------------------------------------------------------------

# Judges the output DELIVERED of a run whose client wrote ${case_dir}/ledger.ndjson, as the scenario
# does.
verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    kept_connections_frames "${case_dir}"
    kept_connections_accepted "${case_dir}" "${tmp_dir}/input.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" --result "${case_dir}/delivery.json" \
        --source "frames=${case_dir}/accepted.ndjson" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge $1: $(cat "${case_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile frames "${case_dir}/frames.json" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" -f "${chaos_dir}/verify-kept-connections.jq"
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

# Two frames sent together. The endpoint may end the connection on the second while a statement makes
# the first one wait, if it delivers neither.
jq -nc --arg run_id run --argjson count 10 -f "${chaos_dir}/fixtures/generate-kept-connections.jq" \
    >"${tmp_dir}/input.ndjson"
{
    whole_ledger
    opened 3 1 10 101
    frame 3 1 7 200 210 null
    frame 3 1 8 200 210 null
    closed 3 1 endpoint 1013 210
} >"${case_dir}/ledger.ndjson"
records 1 2 3 4 5 6 >"${tmp_dir}/called-off.ndjson"
verdict "${tmp_dir}/called-off.ndjson" | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'a pair the endpoint called off and did not deliver is a symptom'
records 1 2 3 4 5 6 7 >"${tmp_dir}/taken.ndjson"
verdict "${tmp_dir}/taken.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "refused-but-delivered", count: 1, sequences: [7]}]' >/dev/null \
    || fail 'a frame that was called off and delivered is not a symptom'
statement 1 "${change}" 90 190 0 true >"${case_dir}/statements.ndjson"
verdict "${tmp_dir}/called-off.ndjson" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "connection-closed", count: 1, codes: [1013]},
                          {name: "unanswered-frames", count: 2, sequences: [7, 8]}]' >/dev/null \
    || fail 'a pair called off while no statement ran is not a symptom'
# During an alteration, as during a statement.
statement 1 'an alteration' 195 220 0 false | jq -c '. + {limit_ms: 25, expired: false}' >"${case_dir}/alterations.ndjson"
verdict "${tmp_dir}/called-off.ndjson" | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'a pair the endpoint called off during an alteration is a symptom'
# The answer to the first frame says that the endpoint took it, so it may not refuse the second one.
{
    whole_ledger
    opened 3 1 10 101
    frame 3 1 7 200 205 '"completed"'
    frame 3 1 8 200 210 null
    closed 3 1 endpoint 1013 210
} >"${case_dir}/ledger.ndjson"
verdict "${tmp_dir}/taken.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["connection-closed", "unanswered-frames"]' >/dev/null \
    || fail 'a connection that ended after it answered the first of two frames is not a symptom'

# An alteration may be refused because its limit passed, and for no other reason.
whole_ledger >"${case_dir}/ledger.ndjson"
statement 1 'an alteration' 195 220 1 false | jq -c '. + {limit_ms: 25, expired: true}' >"${case_dir}/alterations.ndjson"
verdict "${tmp_dir}/called-off.ndjson" | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'an alteration that was refused at its limit is a symptom'
statement 1 'an alteration' 195 220 1 false | jq -c '. + {limit_ms: 25, expired: false}' >"${case_dir}/alterations.ndjson"
verdict "${tmp_dir}/called-off.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "alteration-refused", statement: 1}]' >/dev/null \
    || fail 'an alteration that failed is not a symptom'
: >"${case_dir}/alterations.ndjson"

# Posts: one refused, one refused although it arrived, and one without an answer.
{
    whole_ledger
    post 7 200 210 503
    post 8 220 230 503
    post 9 240 250 null
} >"${case_dir}/ledger.ndjson"
records 1 2 3 4 5 6 8 >"${tmp_dir}/posts.ndjson"
verdict "${tmp_dir}/posts.ndjson" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "post-refused", count: 2, statuses: [503]},
                          {name: "refused-but-delivered", count: 1, sequences: [8]},
                          {name: "unanswered-posts", count: 1, sequences: [9]}]' >/dev/null \
    || fail 'a refused post, one that arrived and one without an answer are not named as their own symptoms'
# A post answered 202 must arrive, and after the ones of its branch that the worker sent before it.
{
    whole_ledger
    post 7 200 210 202
    post 8 220 230 202
    post 9 240 250 202
} >"${case_dir}/ledger.ndjson"
records 1 2 3 4 5 6 9 7 >"${tmp_dir}/posts.ndjson"
verdict "${tmp_dir}/posts.ndjson" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "reordered-records", count: 1, sequences: [9]},
                          {name: "missing-records", sources: [{source: "frames", count: 1}]}]' >/dev/null \
    || fail 'a post that was taken and lost and one that overtook another are not symptoms'

# Records 1 and 7 are of one branch and one connection. Records 2 and 1 are not, so either may come
# first.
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
verdict "${tmp_dir}/interleaved.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "statement-refused", statement: 1}]' >/dev/null \
    || fail 'a statement that failed is not a symptom'

printf 'kept-connections self-test passed\n'
