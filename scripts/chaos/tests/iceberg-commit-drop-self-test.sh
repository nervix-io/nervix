#!/usr/bin/env bash
set -euo pipefail

# Self-test of the iceberg-commit-drop scenario: its option checks, its record generator, where it
# places the emitter, its summary of the endpoint's answers, its record of the drop's answer, when a
# run caught the commit, its verdict over synthetic evidence, the Iceberg catalog client against a
# stub catalog, and the argument rules of the storage stall. Every check runs without Docker or a
# product image.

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
    printf 'iceberg-commit-drop self-test failed: %s\n' "$*" >&2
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

grep -Fq 'iceberg-commit-drop' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits iceberg-commit-drop'
expect_setup_rejection 'iceberg-commit-drop runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario iceberg-commit-drop --image fixture --nodes 2
expect_setup_rejection 'iceberg-commit-drop runs on one node and takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario iceberg-commit-drop --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'iceberg-commit-drop names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario iceberg-commit-drop --image fixture \
    --expect-failure committed-records-refused,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-iceberg-commit-drop.jq" \
    >"${tmp_dir}/input.ndjson"
jq -e -s 'map(.sequence) == [range(1; 7)]
          and map(.branch_name) == ["beta", "alpha", "beta", "alpha", "beta", "alpha"]
          and (map(.event_id) | unique | length) == 6
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-iceberg-")))' \
    "${tmp_dir}/input.ndjson" >/dev/null || fail 'the generator does not number its records on two branches'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/iceberg-commit-drop"
# shellcheck source=../iceberg-commit-drop-scenario.sh
source "${chaos_dir}/iceberg-commit-drop-scenario.sh"
case_dir="${artifact_dir}/iceberg-commit-drop"

node_count=1
[[ "$(iceberg_drop_owner)" == node-1 ]] || fail 'one node does not run the emitter on node-1'
node_count=3
[[ "$(iceberg_drop_owner)" == node-3 ]] || fail 'three nodes do not run the emitter on node-3'
[[ "$(iceberg_drop_host node-3)" == nervix-3 ]] || fail 'node-3 is not the host nervix-3'

# Every answer the endpoint can give a post: the commit's 200, a downstream refusal, an answer of
# another kind, and a post that ended without one.
cat >"$(iceberg_drop_ledger)" <<'EOF'
{"kind":"post","sequence":1,"worker":0,"status":200,"outcome":{"outcome":"completed","cause":"none"}}
{"kind":"post","sequence":2,"worker":1,"status":503,"outcome":{"outcome":"processing_failed","cause":"rejected"}}
{"kind":"post","sequence":3,"worker":2,"status":503,"outcome":{"outcome":"not_admitted","cause":"busy"}}
{"kind":"post","sequence":4,"worker":3,"status":null,"error":"TimeoutError: timed out"}
{"kind":"posts_finished","worker":0,"posted":1}
EOF
iceberg_drop_answers "${case_dir}"
jq -e '.posts == 4 and .completed == [1] and .refused == [2] and .unanswered == [4]
       and .unexpected == [{sequence: 3, status: 503, outcome: {outcome: "not_admitted", cause: "busy"}}]
       and .by_status == {"200": 1, "503": 2, "null": 1}' "${case_dir}/answers.json" >/dev/null \
    || fail "the answers are not summarized by status and outcome: $(cat "${case_dir}/answers.json")"

# The drop's answer names what the emitter discarded: nothing, or its undelivered records.
printf 'quiesce level: DYNAMIC\nemitter %s discarded nothing, state removed\n' "'chaos_iceberg_rows'" \
    >"${case_dir}/drop.txt"
printf '0\n' >"${case_dir}/drop.exit"
iceberg_drop_drop_record "${case_dir}"
jq -e '. == {exit_code: 0, discarded: "nothing, state removed", discarded_nothing: true, undelivered: 0}' \
    "${case_dir}/drop.json" >/dev/null || fail "a drop that discarded nothing is misread: $(cat "${case_dir}/drop.json")"
printf 'emitter %s discarded undelivered records (3), state removed\n' "'chaos_iceberg_rows'" \
    >"${case_dir}/drop.txt"
iceberg_drop_drop_record "${case_dir}"
jq -e '.discarded_nothing == false and .undelivered == 3' "${case_dir}/drop.json" >/dev/null \
    || fail "undelivered records in the drop's answer are not counted: $(cat "${case_dir}/drop.json")"
rm -f "${case_dir}/drop.txt" "${case_dir}/drop.exit"
iceberg_drop_drop_record "${case_dir}"
jq -e '.exit_code == null and .discarded == null' "${case_dir}/drop.json" >/dev/null \
    || fail 'a drop that never answered has an exit status'

# A run judges only once it caught the commit while the staging was frozen.
exercise='{"staged_before_freeze": true, "freeze_proven": true, "table_empty_when_frozen": true,
           "committed_while_frozen": true, "drop_while_frozen": true, "thaw_proven": true}'
printf '%s\n' "${exercise}" >"${case_dir}/exercise.json"
iceberg_drop_exercised "${case_dir}" || fail 'a run that caught the commit is not exercised'
jq '.table_empty_when_frozen = false' <<<"${exercise}" >"${case_dir}/exercise.json"
if iceberg_drop_exercised "${case_dir}"; then
    fail 'a commit the catalog applied before the freeze counts as caught'
fi
jq '.drop_while_frozen = false' <<<"${exercise}" >"${case_dir}/exercise.json"
if iceberg_drop_exercised "${case_dir}"; then
    fail 'a drop after the thaw counts as caught'
fi

# --- The verdict ---------------------------------------------------------------------------------

# Judges ANSWERS, TABLE and DROP, given as JSON, for EXPECTED records posted.
verdict() {
    jq -n --slurpfile answers <(printf '%s\n' "$1") --slurpfile table <(printf '%s\n' "$2") \
        --slurpfile drop <(printf '%s\n' "$3") --argjson expected "$4" \
        -f "${chaos_dir}/verify-iceberg-commit-drop.jq"
}
all_completed='{"posts": 8, "completed": [1,2,3,4,5,6,7,8], "refused": [], "unanswered": [], "unexpected": []}'
all_refused='{"posts": 8, "completed": [], "refused": [1,2,3,4,5,6,7,8], "unanswered": [], "unexpected": []}'
table_full='{"snapshots": 1, "total_records": 8, "total_data_files": 1}'
dropped_nothing='{"exit_code": 0, "discarded": "nothing, state removed", "discarded_nothing": true, "undelivered": 0}'

verdict "${all_completed}" "${table_full}" "${dropped_nothing}" 8 >"${tmp_dir}/verdict.json"
jq -e '.verdict == "pass" and .symptoms == [] and .scenario == "iceberg-commit-drop"' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "every post answered 200 with every record held once does not pass: $(cat "${tmp_dir}/verdict.json")"

# The defect: the table holds every record, and every sender heard that its record failed.
verdict "${all_refused}" "${table_full}" "${dropped_nothing}" 8 >"${tmp_dir}/verdict.json"
jq -e '.verdict == "fail" and [.symptoms[].name] == ["committed-records-refused"]
       and .symptoms[0].count == 8' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "posts refused for records the table holds are not named: $(cat "${tmp_dir}/verdict.json")"

# A refusal for a record the table does not hold is true: the missing records are the symptom.
verdict "${all_refused}" '{"snapshots": 0, "total_records": 0, "total_data_files": 0}' "${dropped_nothing}" 8 \
    >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["missing-records"] and .symptoms[0].count == 8' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "a table without the records is not judged by what it misses: $(cat "${tmp_dir}/verdict.json")"

verdict "${all_completed}" '{"snapshots": 2, "total_records": 11, "total_data_files": 2}' "${dropped_nothing}" 8 \
    >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["duplicate-records"] and .symptoms[0].count == 3' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "records held more than once are not named: $(cat "${tmp_dir}/verdict.json")"

verdict "${all_completed}" "${table_full}" \
    '{"exit_code": 0, "discarded": "undelivered records (8), state removed", "discarded_nothing": false, "undelivered": 8}' 8 \
    >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["committed-records-discarded"] and .symptoms[0].undelivered == 8' \
    "${tmp_dir}/verdict.json" >/dev/null \
    || fail "a drop that counts committed records undelivered is not named: $(cat "${tmp_dir}/verdict.json")"

verdict "${all_completed}" "${table_full}" '{"exit_code": 1, "discarded": null, "discarded_nothing": false, "undelivered": 0}' 8 \
    >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["drop-refused"]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "a failed drop is not named: $(cat "${tmp_dir}/verdict.json")"

verdict '{"posts": 8, "completed": [1,2,3,4,5,6], "refused": [], "unanswered": [7],
          "unexpected": [{"sequence": 8, "status": 400, "outcome": null}]}' \
    "${table_full}" "${dropped_nothing}" 8 >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["unanswered-posts", "unexpected-answers"] and .symptoms[1].statuses == [400]' \
    "${tmp_dir}/verdict.json" >/dev/null \
    || fail "unanswered and unexpected posts are not named: $(cat "${tmp_dir}/verdict.json")"

# A post the client recorded no end for is unanswered too, however the others ended.
verdict '{"posts": 6, "completed": [1,2,4,5,6,8], "refused": [], "unanswered": [], "unexpected": []}' \
    "${table_full}" "${dropped_nothing}" 8 >"${tmp_dir}/verdict.json"
jq -e '[.symptoms[].name] == ["unanswered-posts"] and .symptoms[0].count == 2 and .symptoms[0].sequences == [3, 7]' \
    "${tmp_dir}/verdict.json" >/dev/null \
    || fail "posts without a recorded end are not judged unanswered: $(cat "${tmp_dir}/verdict.json")"

# Every symptom the verdict names is one the runner's table lists for the scenario.
symptoms="$(awk '/\[iceberg-commit-drop\]=/{flag=1} flag{print} flag && /'"'"'$/{exit}' "${chaos_dir}/run-baseline.sh" \
    | tr -d "'" | sed 's/.*=//' | tr -s ' \n' '\n' | grep -v '^$' | sort)"
named="$(grep -o '"[a-z-]*-[a-z-]*"' "${chaos_dir}/verify-iceberg-commit-drop.jq" | tr -d '"' \
    | grep -v '^iceberg-commit-drop$' | sort -u)"
[[ "${symptoms}" == "${named}" ]] \
    || fail "the verdict's symptoms differ from the runner's table: table [${symptoms//$'\n'/ }], verdict [${named//$'\n'/ }]"

# --- The Iceberg catalog client ------------------------------------------------------------------

# The stub catalog announces no prefix, takes a namespace and a table once and refuses the second
# of each as existing, and reports a table whose current snapshot holds eight records.
cat >"${tmp_dir}/catalog.py" <<'EOF'
import http.server
import json
import sys

created = set()


class Handler(http.server.BaseHTTPRequestHandler):
    def answer(self, status, body):
        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path.startswith("/v1/config"):
            self.answer(200, {"defaults": {}, "overrides": {}})
        elif self.path == "/v1/namespaces/ns/tables/records":
            self.answer(200, {"metadata": {"current-snapshot-id": 7, "snapshots": [
                {"snapshot-id": 6, "summary": {"total-records": "3", "total-data-files": "1"}},
                {"snapshot-id": 7, "summary": {"total-records": "8", "total-data-files": "2"}}]}})
        else:
            self.answer(404, {"error": {"message": self.path}})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with open(sys.argv[2], "a", encoding="utf-8") as requests:
            requests.write(json.dumps({"path": self.path, "body": body}) + "\n")
        key = self.path + json.dumps(body.get("name") or body.get("namespace"))
        if key in created:
            self.answer(409, {"error": {"message": "exists"}})
        else:
            created.add(key)
            self.answer(200, {})

    def log_message(self, *arguments):
        pass


server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w", encoding="utf-8") as port:
    port.write(str(server.server_address[1]))
server.serve_forever()
EOF
python3 -I "${tmp_dir}/catalog.py" "${tmp_dir}/catalog.port" "${tmp_dir}/catalog-requests.ndjson" &
stub_pid=$!
for _ in $(seq 1 50); do
    [[ -s "${tmp_dir}/catalog.port" ]] && break
    sleep 0.1
done
[[ -s "${tmp_dir}/catalog.port" ]] || fail 'the stub catalog did not start'
catalog="http://127.0.0.1:$(<"${tmp_dir}/catalog.port")"
client=(python3 -I "${chaos_dir}/iceberg-catalog.py")

"${client[@]}" ready --catalog "${catalog}" --warehouse s3://bucket/warehouse >"${tmp_dir}/ready.json" \
    || fail 'the catalog client does not find a serving catalog ready'
jq -e '.ready == true' "${tmp_dir}/ready.json" >/dev/null || fail 'the ready answer is not recorded'
for attempt in first second; do
    "${client[@]}" provision --catalog "${catalog}" --warehouse s3://bucket/warehouse --namespace ns \
        --table records --location s3://bucket/tables/records --column event_id:string --column sequence:long \
        >"${tmp_dir}/provision-${attempt}.json" || fail "the ${attempt} provisioning failed"
done
jq -e '.namespace_status == 200 and .table_status == 200' "${tmp_dir}/provision-first.json" >/dev/null \
    || fail 'the first provisioning did not create the namespace and the table'
jq -e '.namespace_status == 409 and .table_status == 409' "${tmp_dir}/provision-second.json" >/dev/null \
    || fail 'the second provisioning does not accept what exists'
jq -e -s '.[1].path == "/v1/namespaces/ns/tables" and .[1].body.location == "s3://bucket/tables/records"
          and .[1].body.schema.fields == [{id: 1, name: "event_id", required: false, type: "string"},
                                          {id: 2, name: "sequence", required: false, type: "long"}]' \
    "${tmp_dir}/catalog-requests.ndjson" >/dev/null || fail 'the table is not created with its location and columns'
"${client[@]}" snapshot --catalog "${catalog}" --warehouse s3://bucket/warehouse --namespace ns --table records \
    >"${tmp_dir}/snapshot.json" || fail 'the snapshot could not be read'
jq -e '. == {snapshots: 2, current_snapshot_id: 7, total_records: 8, total_data_files: 2}' "${tmp_dir}/snapshot.json" >/dev/null \
    || fail "the current snapshot is not the one read: $(cat "${tmp_dir}/snapshot.json")"
status=0
"${client[@]}" snapshot --catalog "${catalog}" --warehouse s3://bucket/warehouse --namespace ns --table absent \
    >/dev/null 2>"${tmp_dir}/absent.stderr" || status=$?
[[ "${status}" -eq 1 ]] && grep -Fq '404' "${tmp_dir}/absent.stderr" || fail 'an absent table is not a failure'
status=0
"${client[@]}" provision --catalog "${catalog}" --warehouse s3://bucket/warehouse --namespace ns --table t \
    --location s3://bucket/t --column event_id:binary >/dev/null 2>&1 || status=$?
[[ "${status}" -ne 0 ]] || fail 'a column type the client does not map is accepted'

# --- The storage stall's arguments ---------------------------------------------------------------

storage=("${chaos_dir}/storage-faults.sh")
expect_status() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/storage.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] || fail "${case_name} returned ${status}, expected ${expected}: $(cat "${tmp_dir}/storage.out")"
}
expect_status 'a storage command without a run id' 2 "${storage[@]}" heal --image ubuntu --directory /tmp/x --output /dev/null
expect_status 'an invalid run id' 2 "${storage[@]}" heal --run-id '../x' --image ubuntu --directory /tmp/x --output /dev/null
expect_status 'a relative storage directory' 2 "${storage[@]}" heal --run-id run --image ubuntu --directory x --output /dev/null
expect_status 'an invalid storage name' 2 "${storage[@]}" freeze --run-id run --image ubuntu --directory /tmp/x \
    --name 'Node_1' --output /dev/null
expect_status 'an unknown storage command' 2 "${storage[@]}" melt --run-id run --image ubuntu --directory /tmp/x --output /dev/null
# Healing or releasing a run that prepared no storage calls nothing: the directory does not exist.
expect_status 'healing no storage' 0 "${storage[@]}" heal --run-id run --image ubuntu \
    --directory "${tmp_dir}/no-storage" --output "${tmp_dir}/heal.txt"
expect_status 'releasing no storage' 0 "${storage[@]}" release --run-id run --image ubuntu \
    --directory "${tmp_dir}/no-storage" --output "${tmp_dir}/release.txt"

printf 'iceberg-commit-drop self-test passed\n'
