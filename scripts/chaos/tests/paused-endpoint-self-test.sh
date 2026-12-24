#!/usr/bin/env bash
set -euo pipefail

# Self-test of the paused-endpoint scenario: its option checks, its record generator, the statement
# it repeats, its client's posts mode against a stub endpoint, its summary of the endpoint's answers,
# when a run exercised what it is for, its count of ingestor restarts in node logs, and its verdict
# over synthetic ledgers. Every check runs without Docker or a product image.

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
    printf 'paused-endpoint self-test failed: %s\n' "$*" >&2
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

grep -Fq 'paused-endpoint' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits paused-endpoint'
expect_setup_rejection 'paused-endpoint runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-endpoint --image fixture --nodes 2
# One node passes the topology rule, so the next rule, the fault's, is the one that refuses.
expect_setup_rejection 'paused-endpoint runs on one node and takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-endpoint --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'paused-endpoint names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario paused-endpoint --image fixture \
    --expect-failure refused-not-found,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-paused-endpoint.jq" \
    >"${tmp_dir}/input.ndjson"
jq -e -s 'map(.sequence) == [range(1; 7)]
          and map(.branch_name) == ["beta", "alpha", "beta", "alpha", "beta", "alpha"]
          and (map(.event_id) | unique | length) == 6
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-paused-")))' \
    "${tmp_dir}/input.ndjson" >/dev/null || fail 'the generator does not number its records on two branches'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../paused-endpoint-scenario.sh
source "${chaos_dir}/paused-endpoint-scenario.sh"

[[ "$(paused_endpoint_statement 1)" == 'ALTER PARAMETRIZER chaos_paused_branch SET MAX BRANCHES 1025;' \
    && "$(paused_endpoint_statement 2)" == 'ALTER PARAMETRIZER chaos_paused_branch SET MAX BRANCHES 1024;' \
    && "$(paused_endpoint_statement 3)" == "$(paused_endpoint_statement 1)" ]] \
    || fail 'consecutive statements do not change MAX BRANCHES each time'

# A node that writes its fields as key="value" and one that writes JSON both count, and another
# ingestor whose name starts the same does not.
cat >"${tmp_dir}/node.log" <<'EOF'
2026-12-21T10:00:00.000001Z  INFO nervix::runtime::ingestors::connector: stopped ingestor instance domain="chaos_paused" ingestor="chaos_paused_source" connector="http" instance=0
2026-12-21T10:00:00.000002Z  INFO nervix::runtime::ingestors::connector: started ingestor instance domain="chaos_paused" ingestor="chaos_paused_source" connector="http" instance=0
2026-12-21T10:00:00.000003Z  INFO nervix::runtime::ingestors::connector: stopped ingestor instance domain="chaos_paused" ingestor="chaos_paused_source_copy" connector="http" instance=0
{"level":"INFO","fields":{"message":"stopped ingestor instance","domain":"chaos_paused","ingestor":"chaos_paused_source","connector":"http","instance":0}}
EOF
[[ "$(endpoint_statement_ingestor_events "${tmp_dir}/node.log" 'stopped ingestor instance' chaos_paused_source)" == 2 \
    && "$(endpoint_statement_ingestor_events "${tmp_dir}/node.log" 'started ingestor instance' chaos_paused_source)" == 1 ]] \
    || fail 'the ingestor restarts in node logs are not counted'
: >"${tmp_dir}/empty.log"
[[ "$(endpoint_statement_ingestor_events "${tmp_dir}/empty.log" 'stopped ingestor instance' chaos_paused_source)" == 0 ]] \
    || fail 'a node log without a restart does not count zero'

# --- The client's posts mode ---------------------------------------------------------------------

# The stub endpoint answers a record whose sequence 7 divides with 404 and one 5 divides with 503,
# naming a retry delay, takes every other one with 202, and counts every request it receives. Only
# the 503 of an even sequence has a body, one that is no outcome.
cat >"${tmp_dir}/stub.py" <<'EOF'
import http.server
import json
import sys


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        record = json.loads(body)
        answer = b""
        with open(sys.argv[2], "a", encoding="utf-8") as received:
            received.write(json.dumps({"sequence": record["sequence"], "host": self.headers["Host"],
                                       "path": self.path}) + "\n")
        if record["sequence"] % 7 == 0:
            self.send_response(404)
        elif record["sequence"] % 5 == 0:
            self.send_response(503)
            self.send_header("Retry-After", "1")
            if record["sequence"] % 2 == 0:
                answer = b"busy"
        else:
            self.send_response(202)
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *arguments):
        pass


server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w", encoding="utf-8") as port:
    port.write(str(server.server_address[1]))
server.serve_forever()
EOF
python3 -I "${tmp_dir}/stub.py" "${tmp_dir}/stub.port" "${tmp_dir}/received.ndjson" &
stub_pid=$!
for _ in $(seq 1 50); do
    [[ -s "${tmp_dir}/stub.port" ]] && break
    sleep 0.1
done
[[ -s "${tmp_dir}/stub.port" ]] || fail 'the stub endpoint did not start'
stub="127.0.0.1:$(<"${tmp_dir}/stub.port")"

jq -nc --arg run_id run --argjson count 40 -f "${chaos_dir}/fixtures/generate-paused-endpoint.jq" \
    >"${tmp_dir}/posts-input.ndjson"
mkdir -p "${tmp_dir}/control"
python3 -I "${chaos_dir}/endpoint-client.py" posts --host chaos-paused.example --path /records \
    --targets "${stub},${stub}" --workers 2 --interval-ms 1 --input "${tmp_dir}/posts-input.ndjson" \
    --control "${tmp_dir}/control" >"${tmp_dir}/posts.ndjson" 2>"${tmp_dir}/posts.stderr" \
    || fail "the client's posts mode failed: $(cat "${tmp_dir}/posts.stderr")"
jq -e -s '
    [.[] | select(.kind == "post")] as $posts
    | ($posts | map(.sequence) | sort) == [range(1; 41)]
      and all($posts[]; .status == (if .sequence % 7 == 0 then 404
                                    elif .sequence % 5 == 0 then 503 else 202 end))
      and all($posts[] | select(.status == 503); .retry_after == "1")
      and all($posts[]; .outcome == null
                        and .body_bytes == (if .status == 503 and .sequence % 2 == 0 then 4 else 0 end))
      and all($posts[]; .target != null and .started_ms <= .at_ms)
      and ([.[] | select(.kind == "posts_finished") | .posted] | sort) == [20, 20]
' "${tmp_dir}/posts.ndjson" >/dev/null || fail 'the posts mode did not post every record exactly once with its answer'
jq -e -s 'map(.sequence) | sort == [range(1; 41)]' "${tmp_dir}/received.ndjson" >/dev/null \
    || fail 'the stub endpoint did not receive every record exactly once: the client sent one again'
jq -e -s 'all(.[]; .host == "chaos-paused.example" and .path == "/records")' "${tmp_dir}/received.ndjson" >/dev/null \
    || fail 'the posts did not name the endpoint host and path'

# A stop file ends both workers before their next post.
touch "${tmp_dir}/control/stop-endpoint"
python3 -I "${chaos_dir}/endpoint-client.py" posts --host chaos-paused.example --path /records \
    --targets "${stub}" --workers 2 --interval-ms 1 --input "${tmp_dir}/posts-input.ndjson" \
    --control "${tmp_dir}/control" >"${tmp_dir}/stopped.ndjson" 2>"${tmp_dir}/stopped.stderr" \
    || fail "the stopped client failed: $(cat "${tmp_dir}/stopped.stderr")"
jq -e -s 'map(select(.kind == "post")) == [] and ([.[] | select(.kind == "posts_finished") | .posted] == [0, 0])' \
    "${tmp_dir}/stopped.ndjson" >/dev/null || fail 'a stop file did not end the posts'

# --- The answers and whether the run exercised the pause ------------------------------------------

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
post() {
    jq -nc --argjson sequence "$1" --argjson started "$2" --argjson ended "$3" --argjson status "$4" \
        '{kind: "post", sequence: $sequence, worker: 0, target: "nervix-1:8080", started_ms: $started,
          at_ms: $ended, status: $status, retry_after: null}'
}
statement() {
    jq -nc --argjson number "$1" --argjson requested "$2" --argjson answered "$3" --argjson exit_code "$4" \
        --argjson paused "$5" \
        '{statement: $number, text: "ALTER", requested_ms: $requested, answered_ms: $answered,
          duration_ms: ($answered - $requested), exit_code: $exit_code, domain_pause: $paused}'
}
paused_endpoint_ledger() {
    printf '%s\n' "${case_dir}/posts.ndjson"
}
{
    post 1 100 110 202
    post 2 1000 1010 404
    post 3 1020 1030 503
    post 4 1040 1050 null
    post 5 1060 1070 500
    post 6 3000 3010 202
} >"${case_dir}/posts.ndjson"
statement 1 990 1100 0 true >"${case_dir}/statements.ndjson"
statement 2 2990 3100 0 true >>"${case_dir}/statements.ndjson"
paused_endpoint_answers "${case_dir}"
jq -e '.posts == 6 and .by_status == {"202": 2, "404": 1, "503": 1, "500": 1, "null": 1}
       and .taken == [1, 6] and .not_found == [2] and .unavailable == [3] and .unanswered == [4]
       and .unexpected == [{sequence: 5, status: 500}]
       and .during_statements == {posts: 5, refused: 2} and .statements_without_posts == []' \
    "${case_dir}/answers.json" >/dev/null || fail "the answers are not summarized by status: $(cat "${case_dir}/answers.json")"

echo '{"ingestor_stops": 2, "ingestor_starts": 2}' >"${case_dir}/restarts.json"
paused_endpoint_exercised "${case_dir}" || fail 'a run whose statements paused the domain under posts did not count'
echo '{"ingestor_stops": 0, "ingestor_starts": 0}' >"${case_dir}/restarts.json"
! paused_endpoint_exercised "${case_dir}" || fail 'a run whose rebuilds never stopped the ingestor counted'
echo '{"ingestor_stops": 2, "ingestor_starts": 2}' >"${case_dir}/restarts.json"
statement 3 5000 5100 0 true >>"${case_dir}/statements.ndjson"
paused_endpoint_answers "${case_dir}"
jq -e '.statements_without_posts == [3]' "${case_dir}/answers.json" >/dev/null \
    || fail 'a statement that met no post is not named'
! paused_endpoint_exercised "${case_dir}" || fail 'a run with a statement that met no post counted'
statement 1 990 1100 0 false >"${case_dir}/statements.ndjson"
paused_endpoint_answers "${case_dir}"
! paused_endpoint_exercised "${case_dir}" || fail 'a run whose committed statement did not pause the domain counted'
statement 1 990 1100 1 false >"${case_dir}/statements.ndjson"
statement 2 2990 3100 0 true >>"${case_dir}/statements.ndjson"
paused_endpoint_answers "${case_dir}"
paused_endpoint_exercised "${case_dir}" || fail 'a refused statement beside one that paused the domain did not count'

# --- The verdict ---------------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-paused-endpoint.jq" \
    >"${tmp_dir}/records.ndjson"
# Judges what OBSERVED holds of the records the endpoint took, after the answers ANSWERS and the
# statements STATEMENTS, as the scenario does.
verdict() {
    local observed="$1"
    local answers="$2"
    local statements="$3"
    jq -nc --argjson answers "${answers}" '
        ($answers.taken | map({key: tostring, value: true}) | from_entries) as $taken
        | inputs | select($taken[.sequence | tostring] == true)' "${tmp_dir}/records.ndjson" >"${tmp_dir}/accepted.ndjson"
    printf '%s\n' "${answers}" >"${tmp_dir}/answers.json"
    printf '%s\n' "${statements}" >"${tmp_dir}/statements.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "posts=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile answers "${tmp_dir}/answers.json" \
        --slurpfile statements "${tmp_dir}/statements.ndjson" -f "${chaos_dir}/verify-paused-endpoint.jq"
}
answers() {
    jq -nc --argjson taken "$1" --argjson not_found "$2" --argjson unavailable "$3" --argjson unanswered "$4" \
        --argjson unexpected "$5" \
        '{taken: $taken, not_found: $not_found, unavailable: $unavailable, unanswered: $unanswered,
          unexpected: $unexpected}'
}
committed="$(statement 1 0 10 0 true)"
all_taken="$(answers '[1,2,3,4,5,6]' '[]' '[]' '[]' '[]')"

verdict "${tmp_dir}/records.ndjson" "${all_taken}" "${committed}" \
    | jq -e '.scenario == "paused-endpoint" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every post taken and delivered exactly once did not pass'

# The defect: a post answered 404 while the domain's routes were rebuilt, one answered 503 while
# its ingestor was stopped, and a record taken with 202 that never arrived.
grep -v '"sequence":2,' "${tmp_dir}/records.ndjson" | grep -v '"sequence":3,' | grep -v '"sequence":6,' \
    >"${tmp_dir}/lost.ndjson"
verdict "${tmp_dir}/lost.ndjson" "$(answers '[1,4,5,6]' '[2]' '[3]' '[]' '[]')" "${committed}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map(.name)) == ["refused-not-found", "refused-unavailable", "missing-records"]
        and .symptoms[0].count == 1 and .symptoms[0].sequences == [2]' >/dev/null \
    || fail 'refused posts and a lost record are not named as their own symptoms'

{ cat "${tmp_dir}/records.ndjson"; head -n 1 "${tmp_dir}/records.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${all_taken}" "${committed}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

verdict "${tmp_dir}/records.ndjson" "$(answers '[1,2,3,5,6]' '[4]' '[]' '[]' '[]')" "${committed}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["refused-not-found", "unexpected-records"]' >/dev/null \
    || fail 'a refused record that arrived anyway is not unexpected'

grep -v '"sequence":4,' "${tmp_dir}/records.ndjson" | grep -v '"sequence":5,' >"${tmp_dir}/unanswered.ndjson"
verdict "${tmp_dir}/unanswered.ndjson" \
    "$(answers '[1,2,3,6]' '[]' '[]' '[4]' '[{"sequence":5,"status":500}]')" "${committed}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["unanswered-posts", "unexpected-answers"]
        and .symptoms[1].statuses == [500]' >/dev/null \
    || fail 'an unanswered post and an answer of another status are not symptoms'

verdict "${tmp_dir}/records.ndjson" "${all_taken}" "$(statement 1 0 10 1 false)" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "statement-refused", statement: 1}]' >/dev/null \
    || fail 'a statement that failed is not a symptom'

printf 'paused-endpoint self-test passed\n'
