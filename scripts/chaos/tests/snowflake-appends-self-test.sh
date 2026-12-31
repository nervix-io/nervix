#!/usr/bin/env bash
set -euo pipefail

# Self-test of the snowflake-appends scenario: its option checks, its record generator, the files it
# signs in with, how it records a planned step, what it reads from the ledgers of its front and of
# its client while the run goes on, its summary of the inserts and of the answers, when a run
# exercised what it is for, what it measures, its search for access tokens, its comparison of the
# tables, and its verdict over synthetic evidence. The HTTPS front and the client of the tables run
# against a stub service in test_snowflake_front.py. Every check runs without Docker or a product
# image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(cd "${chaos_dir}/../.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'snowflake-appends self-test failed: %s\n' "$*" >&2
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

grep -Fq 'snowflake-appends' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits snowflake-appends'
expect_setup_rejection 'snowflake-appends runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario snowflake-appends --image fixture --nodes 2
# One node passes the topology rule, so the next rule, the fault's, is the one that refuses.
expect_setup_rejection 'snowflake-appends runs on one node and takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario snowflake-appends --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'snowflake-appends names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario snowflake-appends --image fixture \
    --expect-failure failed-answers,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 8 -f "${chaos_dir}/fixtures/generate-snowflake-appends.jq" \
    >"${tmp_dir}/records.ndjson"
jq -e -s 'map(.sequence) == [range(1; 9)]
          and map(.event_id) == [range(1; 9) | "run-appends-\(.)"]
          and map(.branch_name) == ["alpha", "beta", "beta", "alpha", "alpha", "beta", "beta", "alpha"]
          and map(.reading) == [1.25, 2.5, 3.75, 4, 5.25, 6.5, 7.75, 8]
          and (map(.note) | unique | length) == 6 and any(.[]; .note == "") and any(.[]; .note == "NULL")
          # The client sends even and odd numbers to different nodes, and each node gets both branches.
          and all(0, 1; . as $half | [range(1; 9) | select(. % 2 == $half)] | length == 4)' \
    "${tmp_dir}/records.ndjson" >/dev/null || fail 'the generator does not build the records of two branches'
jq -e -s 'all([map(select(.sequence % 2 == 0)), map(select(.sequence % 2 == 1))][];
              (map(.branch_name) | unique) == ["alpha", "beta"])' "${tmp_dir}/records.ndjson" >/dev/null \
    || fail 'a node of the client does not receive both branches'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}/run"
run_id=run
scenario=snowflake-appends
script_dir="${chaos_dir}"
node_count=3
node_hosts=(nervix-1 nervix-2 nervix-3)
CHAOS_NODE_1_ADDRESS=10.213.7.11
CHAOS_NODE_2_ADDRESS=10.213.7.12
CHAOS_NODE_3_ADDRESS=10.213.7.13
export CHAOS_SNOWFLAKE_DIR="${artifact_dir}/tls/snowflake"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/tls" "${artifact_dir}/endpoints"
# shellcheck source=../snowflake-appends-scenario.sh
source "${chaos_dir}/snowflake-appends-scenario.sh"
case_dir="${artifact_dir}/snowflake-appends"
mkdir -p "${case_dir}/statements"

epoch_ms() {
    local nanoseconds
    nanoseconds="$(date +%s%N)"
    printf '%d\n' "$((nanoseconds / 1000000))"
}

[[ "$(snowflake_appends_owner)" == nervix-3 && "$(snowflake_appends_targets)" == 'nervix-1:8080,nervix-2:8080' ]] \
    || fail 'three nodes do not keep the emitters away from the nodes that take the posts'
(
    node_count=1
    [[ "$(snowflake_appends_owner)" == nervix-1 && "$(snowflake_appends_targets)" == 'nervix-1:8080' ]]
) || fail 'one node does not run everything'
[[ "$(snowflake_appends_relocation nervix-3)" == \
    'RELOCATE EMITTER chaos_appends_readings, EMITTER chaos_appends_archive ONTO NODE node-3 IGNORE PREFERENCES;' ]] \
    || fail 'the relocation does not move both emitters to the node of the host'

# --- What the run signs in with ------------------------------------------------------------------

snowflake_appends_make_identity >"${tmp_dir}/identity.log" 2>&1 \
    || fail "the certificates and tokens could not be made: $(cat "${tmp_dir}/identity.log")"
identity="${CHAOS_SNOWFLAKE_DIR}"
openssl verify -x509_strict -purpose sslserver -verify_hostname snowflake -CAfile "${identity}/ca.pem" \
    "${identity}/front.pem" >"${tmp_dir}/verify.log" 2>&1 \
    || fail "the front's certificate does not prove its name: $(cat "${tmp_dir}/verify.log")"
[[ ! -e "${identity}/ca-key.pem" ]] || fail 'the key of the CA is kept'
for version in 1 2; do
    cmp -s "${identity}/ca.pem" "${identity}/version-${version}/ca.pem" || fail "version ${version} lacks the CA"
done
cmp -s "${identity}/tokens/first" "${identity}/version-1/pat" || fail 'version 1 lacks the first token'
cmp -s "${identity}/tokens/second" "${identity}/version-2/pat" || fail 'version 2 lacks the second token'
! cmp -s "${identity}/tokens/first" "${identity}/tokens/second" || fail 'both tokens are the same'
cmp -s "${identity}/keys/first.p8" "${identity}/version-1/writer.p8" || fail 'version 1 lacks the first signing key'
cmp -s "${identity}/keys/second.p8" "${identity}/version-2/writer.p8" || fail 'version 2 lacks the second signing key'
! cmp -s "${identity}/keys/first.p8" "${identity}/keys/second.p8" || fail 'both signing keys are the same'
[[ -s "${identity}/keys/first.spki.der" && -s "${identity}/keys/second.spki.der" ]] \
    || fail 'public SPKI DER keys are missing'
[[ "$(stat -c %a "${identity}" "${identity}/front-key.pem" "${identity}/tokens/first" "${identity}/keys/first.p8" | tr '\n' ' ')" == '700 600 600 600 ' ]] \
    || fail 'a secret of the run is readable for other users'
[[ "$(stat -c %a "${identity}/version-1" "${identity}/version-1/pat" "${identity}/version-1/writer.p8" | tr '\n' ' ')" == '755 644 644 ' ]] \
    || fail 'the CLI container could not read the files it uploads'
[[ "$(tr '\n' ' ' <"${identity}/control/accepted-tokens")" == 'first second ' ]] || fail 'a token is not accepted'
snowflake_appends_front_begin break-answers
[[ -e "${identity}/control/break-answers" ]] || fail 'the front is not asked to break answers'
snowflake_appends_front_end break-answers
[[ ! -e "${identity}/control/break-answers" ]] || fail 'the front is asked to break answers for good'

PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${repo_root}" \
    python3 -B -m unittest "${chaos_dir}/tests/test_snowflake_front.py" >"${tmp_dir}/front.log" 2>&1 \
    || fail "the front or the client of the tables: $(cat "${tmp_dir}/front.log")"

snowflake_appends_revoke_first_token
[[ "$(<"${identity}/control/accepted-tokens")" == second ]] || fail 'the first token is not revoked'

# --- The planned steps ---------------------------------------------------------------------------

run_cli() {
    [[ "$1" == chaos_appends ]] || return 9
    cat "${tmp_dir}/cli.txt"
    return "$(<"${tmp_dir}/cli.exit")"
}
# Makes a planned step of KIND whose statement exits with EXIT_CODE and answers with the lines ANSWER.
step() {
    local kind="$1"
    printf '%s' "$2" >"${tmp_dir}/cli.exit"
    shift 2
    printf '%s\n' "$@" >"${tmp_dir}/cli.txt"
    snowflake_appends_statement "${case_dir}" "${kind}" "${kind};" >/dev/null
}
waiting() {
    printf "STOP waits since %s under id 'stop-1': CANCEL 'stop-1' calls it off, ENFORCE 'stop-1' forces it through\n" "$1"
}
finished="stopped domain 'chaos_appends': every message in motion finished"
: >"${case_dir}/steps.ndjson"
step change 0 "relocated 2 of 2 execution unit(s) onto node 'node-1'" 'quiesce level: ENTITY_PAUSE' 'hold duration: 12ms'
snowflake_appends_made "${case_dir}" || fail 'a change that succeeded does not count as made'
step change 0 'altered; quiesce level: DOMAIN_PAUSE; planned relocations: 0'
step stop 0 "$(waiting 2023-11-14T22:13:20.083696249+00:00)" "${finished}"
step start 0 'started domain'
step stop 0 "$(waiting 2023-11-14T22:13:21+00:00)" \
    "stopped domain 'chaos_appends'; cut: node-3: emitter 'chaos_appends_archive': 2 records"
step start 1 'Error: the domain is stopping'
! snowflake_appends_made "${case_dir}" || fail 'a statement that failed counts as made'
step stop 1 'Error: the domain is stopping'
step end 0 "${finished}"
jq -e -s 'map({step, kind, text, level, stopping_ms, exit_code, finished}) == [
            {step: 1, kind: "change", text: "change;", level: "ENTITY_PAUSE", stopping_ms: null, exit_code: 0, finished: false},
            {step: 2, kind: "change", text: "change;", level: "DOMAIN_PAUSE", stopping_ms: null, exit_code: 0, finished: false},
            {step: 3, kind: "stop", text: "stop;", level: null, stopping_ms: 1700000000083, exit_code: 0, finished: true},
            {step: 4, kind: "start", text: "start;", level: null, stopping_ms: null, exit_code: 0, finished: false},
            {step: 5, kind: "stop", text: "stop;", level: null, stopping_ms: 1700000001000, exit_code: 0, finished: false},
            {step: 6, kind: "start", text: "start;", level: null, stopping_ms: null, exit_code: 1, finished: false},
            {step: 7, kind: "stop", text: "stop;", level: null, stopping_ms: null, exit_code: 1, finished: false},
            {step: 8, kind: "end", text: "end;", level: null, stopping_ms: null, exit_code: 0, finished: true}]
          and all(.[]; .requested_ms <= .answered_ms and .duration_ms == .answered_ms - .requested_ms)' \
    "${case_dir}/steps.ndjson" >/dev/null || fail "a planned step is not recorded: $(cat "${case_dir}/steps.ndjson")"
snowflake_appends_timed "${case_dir}" \
    || fail 'a STOP that failed, or that nothing waited for, owes the time the domain began to stop'
step stop 0 "${finished}"
! snowflake_appends_timed "${case_dir}" || fail 'a STOP whose answer names no time of its beginning counted as timed'

# --- What the ledgers say while the run goes on --------------------------------------------------

snowflake_appends_recent() {
    cat "${tmp_dir}/recent-$1.ndjson"
}
# One line of the front's ledger about the insert into TABLE under request ID REQUEST, received and
# answered at the two times, with the fields of EXTRA replaced: its submission, which the service took,
# or a status read that states the two rows it appended.
front_line() {
    jq -nc --argjson received "$1" --argjson ended "$2" --arg table "$3" --arg request "$4" \
        --argjson extra "${5:-null}" '
        {kind: "request", source: "10.213.7.13", received_ms: $received, ended_ms: $ended,
         operation: "submit", keyword: "INSERT", table: $table, request_id: $request, retry: false,
         handle: ("handle-" + $request), body_bytes: 100, body_sha256: ("body-" + $request),
         token: "first", broken: null, slow: false, status: 202, service_failure: null,
         appended_rows: null, ending: "sent"} + ($extra // {})'
}
front_read() {
    local read
    read="$(jq -nc --argjson extra "${5:-null}" '
        {operation: "read", keyword: null, request_id: null, status: 200, appended_rows: 2} + ($extra // {})')"
    front_line "$1" "$2" "$3" "$4" "${read}"
}
running='{"status":202,"appended_rows":null}'
elsewhere='{"source":"10.213.7.11"}'
{
    front_read 900 950 Archive early
    front_read 1000 1050 Readings one
    front_line 1100 1150 Archive taken
    front_read 1160 1170 Archive taken "${running}"
    front_read 1200 1250 Archive moved "${elsewhere}"
} >"${tmp_dir}/recent-snowflake.ndjson"
snowflake_appends_appended from nervix-3 900 || fail 'a node that appended to both tables counts as if it had not'
! snowflake_appends_appended from nervix-3 1000 \
    || fail 'an insert that still runs, came from another node or came too early counts as an append'
! snowflake_appends_appended elsewhere nervix-3 900 || fail 'the node itself counts as another one'
front_read 1300 1350 Readings moved-too "${elsewhere}" >>"${tmp_dir}/recent-snowflake.ndjson"
snowflake_appends_appended elsewhere nervix-3 900 || fail 'another node that appended to both tables does not count'

completed='{"outcome":"completed"}'
failed='{"outcome":"processing_failed","cause":"rejected"}'
suspended='{"outcome":"not_admitted","cause":"suspended"}'
interrupted='{"outcome":"outcome_unknown","cause":"interrupted"}'
# One post of the client. An answer with an outcome has that object's bytes as its body, and one
# without has an empty body unless BODY_BYTES says otherwise.
post() {
    jq -nc --argjson sequence "$1" --arg target "$2" --argjson started "$3" --argjson ended "$4" \
        --argjson status "$5" --argjson outcome "$6" --argjson body_bytes "${7:-0}" \
        '{kind: "post", sequence: $sequence, worker: 0, target: $target, started_ms: $started,
          at_ms: $ended, status: $status, retry_after: null,
          body_bytes: (if $outcome == null then $body_bytes else ($outcome | tojson | length) end),
          outcome: $outcome}'
}
{
    post 1 nervix-1:8080 900 1000 200 "${completed}"
    post 2 nervix-2:8080 1000 1100 200 "${completed}"
    post 3 nervix-1:8080 1000 1100 503 "${suspended}"
} >"${tmp_dir}/recent-snowflake-appends-load.ndjson"
snowflake_appends_serving 900 || fail 'two nodes that each completed a post do not count as serving'
! snowflake_appends_serving 1000 || fail 'a node that completed nothing since then counts as serving'
(
    node_count=1
    snowflake_appends_serving 1000
) || fail 'on one node, one completed post does not count as serving'

now_ms="$(epoch_ms)"
{
    front_line "$((now_ms - 60000))" "$((now_ms - 60000))" Readings long-ago '{"broken":"overdue"}'
    front_line "$((now_ms - 60000))" "$((now_ms - 60000))" Archive long-ago '{"slow":true}'
    front_line "$((now_ms + 60000))" "$((now_ms + 60000))" Readings another-break '{"broken":"lost"}'
} >"${tmp_dir}/recent-snowflake.ndjson"
for kind in overdue slow; do
    ! snowflake_appends_insert_begun "${kind}" 2000 || fail "an insert that began long ago counts as ${kind} now"
done
overall_deadline=$((SECONDS + 600))
(
    snowflake_appends_break_bound=1
    ! snowflake_appends_await_insert slow 500
) || fail 'the wait for an insert ended without one'
owned_service_container() {
    return 1
}
status=0
(
    snowflake_appends_break_bound=1
    snowflake_appends_meet overdue 2000
) >"${tmp_dir}/meet.log" 2>&1 || status=$?
[[ "${status}" -eq 1 ]] && grep -Fq 'sent no insert for the next step to meet' "${tmp_dir}/meet.log" \
    || fail 'a planned step without an insert to meet does not end the run'
front_line "$((now_ms + 60000))" "$((now_ms + 60000))" Readings now '{"broken":"overdue"}' \
    >>"${tmp_dir}/recent-snowflake.ndjson"
snowflake_appends_insert_begun overdue 2000 || fail 'an overdue insert that just began does not count'
! snowflake_appends_insert_begun slow 500 || fail 'an overdue insert counts as a slow one'
front_line "$((now_ms + 60000))" "$((now_ms + 60000))" Archive now '{"slow":true}' \
    >>"${tmp_dir}/recent-snowflake.ndjson"
snowflake_appends_await_insert slow 500 || fail 'a slow insert that just began does not count'

snowflake_appends_cli() {
    [[ "$1" == 'DESCRIBE EMITTER chaos_appends_'*';' ]] || return 9
    cat "${tmp_dir}/describe.txt"
}
printf 'emitter\nowner: node-3\nstatus: OK\n' >"${tmp_dir}/describe.txt"
snowflake_appends_placed "${tmp_dir}" nervix-3 || fail 'two emitters that are ready on a node do not count as placed'
! snowflake_appends_placed "${tmp_dir}" nervix-1 || fail 'an emitter on another node counts as placed'
printf 'emitter\nowner: node-3\nstatus: PENDING\n' >"${tmp_dir}/describe.txt"
! snowflake_appends_placed "${tmp_dir}" nervix-3 || fail 'an emitter that is not ready counts as placed'

cli_command() {
    printf '%s\n' "$1" >>"${tmp_dir}/cluster-statements.txt"
}
snowflake_appends_raise_limits "${tmp_dir}"
[[ "$(<"${tmp_dir}/cluster-statements.txt")" == \
    'ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 120s, DOMAIN_DRAIN_TIMEOUT = 120s;' ]] \
    || fail 'a change does not get the time that the records in motion can take'
((snowflake_appends_statement_bound > ${snowflake_appends_change_limit%s})) \
    || fail 'the run gives up on a change before the change gives up on the records in motion'

# --- The summary of the inserts ------------------------------------------------------------------

endpoint_statement_read_ledger() {
    [[ -s "$2" ]]
}
{
    printf '{"kind":"listening","port":8443,"at_ms":1}\n'
    # An insert whose emitter never heard of its statement is settled by the status read after its
    # repeat, although the table has answered another insert by then.
    front_line 100 110 Readings lost '{"broken":"lost","ending":"lost"}'
    front_line 112 114 Readings between
    front_read 120 130 Readings between
    front_line 140 150 Readings lost '{"retry":true}'
    front_read 160 170 Readings lost
    # An answer that states the rows settles nothing as long as no emitter has read all of it.
    front_line 200 210 Readings cut '{"broken":"cut"}'
    front_read 220 230 Readings cut '{"ending":"cut"}'
    front_read 232 234 Readings cut '{"ending":"abandoned"}'
    front_read 240 250 Readings cut
    # An insert the front refused is settled by the next one of its table that is settled.
    front_line 300 310 Readings throttled '{"broken":"throttled","status":429,"handle":null}'
    front_line 311 312 Archive other-table
    front_read 313 314 Archive other-table
    front_line 320 330 Readings unavailable '{"broken":"unavailable","status":503,"handle":null}'
    front_line 332 334 Readings again
    front_read 336 338 Readings again "${running}"
    front_read 340 350 Readings again
    # An insert that is said to run is settled by the status read that states its rows, not by the
    # answer to a cancellation.
    front_line 400 410 Readings pending '{"broken":"pending"}'
    front_read 420 430 Readings pending "${running}"
    front_read 440 450 Readings pending
    front_line 500 510 Readings overdue '{"broken":"overdue"}'
    front_read 512 514 Readings overdue "${running}"
    front_read 520 530 Readings overdue '{"operation":"cancel","appended_rows":null}'
    front_read 532 534 Readings overdue '{"operation":"cancel","status":422,"appended_rows":null}'
    front_read 540 550 Readings overdue
    # Whoever asks once more hears of the same rows again, which makes no second insert of them.
    front_read 560 570 Readings overdue
    # A statement that failed has ended as well, and appended nothing.
    front_line 580 582 Readings failed
    front_read 584 586 Readings failed '{"status":422,"appended_rows":null}'
    front_line 600 610 null parameter '{"keyword":"SHOW","table":null}'
    front_line 620 630 null facts '{"keyword":"SELECT","table":null}'
    front_line 640 650 null described '{"keyword":"DESCRIBE","table":null}'
} >"${case_dir}/front.ndjson"
snowflake_appends_read_writes "${case_dir}" || fail "the front's ledger is not summarized"
jq -e '.requests == 30
       and .tables == {Readings: {inserts: 6, rows: 12}, Archive: {inserts: 1, rows: 2}}
       and (.inserts | map({broken, received_ms, settled_ms, rows})) == [
            {broken: "lost", received_ms: 100, settled_ms: 170, rows: 2},
            {broken: null, received_ms: 112, settled_ms: 130, rows: 2},
            {broken: "cut", received_ms: 200, settled_ms: 250, rows: 2},
            {broken: "throttled", received_ms: 300, settled_ms: 350, rows: null},
            {broken: null, received_ms: 311, settled_ms: 314, rows: 2},
            {broken: "unavailable", received_ms: 320, settled_ms: 350, rows: null},
            {broken: null, received_ms: 332, settled_ms: 350, rows: 2},
            {broken: "pending", received_ms: 400, settled_ms: 450, rows: 2},
            {broken: "overdue", received_ms: 500, settled_ms: 550, rows: 2},
            {broken: null, received_ms: 580, settled_ms: 586, rows: null}]
       and all(.inserts[]; .table == (if .received_ms == 311 then "Archive" else "Readings" end)
                           and .source == "10.213.7.13")
       and .broken_by_kind == {Readings: {lost: 1, cut: 1, throttled: 1, unavailable: 1, pending: 1, overdue: 1}}
       and all(.unsettled, .reused_request_ids, .refused_tokens, .unexpected_statements, .service_failures; . == [])' \
    "${case_dir}/writes.json" >/dev/null || fail "the inserts are not summarized: $(cat "${case_dir}/writes.json")"
[[ "$(snowflake_appends_missing_breaks "${case_dir}" | jq -c 'map(.table) | group_by(.) | map([.[0], length])')" \
    == '[["Archive",6]]' ]] || fail 'the breaks a table did not see are not named'
! snowflake_appends_every_break "${case_dir}" || fail 'a run that broke no answer of one table counts as complete'
snowflake_appends_settled "${case_dir}" || fail 'inserts whose end is known count as open'
jq -c 'select(.kind == "request" and .table == "Readings")
       | .table = "Archive"
       | (.request_id, .handle) |= (if . == null then null else "archive-" + . end)' \
    "${case_dir}/front.ndjson" >"${tmp_dir}/archive.ndjson"
cat "${tmp_dir}/archive.ndjson" >>"${case_dir}/front.ndjson"
snowflake_appends_every_break "${case_dir}" || fail 'a run in which every answer of both tables broke does not count as complete'
cp "${case_dir}/front.ndjson" "${tmp_dir}/front-whole.ndjson"

front_line 660 670 Readings begun >>"${case_dir}/front.ndjson"
snowflake_appends_settled "${case_dir}" || fail 'an insert that just runs keeps the broken ones from being settled'
front_line 700 710 Readings open '{"broken":"lost","ending":"lost"}' >>"${case_dir}/front.ndjson"
! snowflake_appends_settled "${case_dir}" || fail 'an insert nobody asked about again counts as settled'
jq -e '(.unsettled | map({broken, received_ms})) == [{broken: null, received_ms: 660}, {broken: "lost", received_ms: 700}]' \
    "${case_dir}/writes.json" >/dev/null || fail 'an insert that stays open is not named'

# Everything the emitters must not do shows in the summary.
{
    front_line 100 110 Readings changed
    front_line 120 130 Readings changed '{"retry":true,"body_sha256":"another"}'
    front_line 140 150 Readings renewed
    front_line 160 170 Readings renewed
    front_line 180 190 Readings honest '{"broken":"lost","ending":"lost"}'
    front_line 200 210 Readings honest '{"retry":true}'
    front_line 220 230 Readings revoked '{"status":401,"handle":null}'
    front_line 240 250 Readings deleted '{"keyword":"DELETE","table":null}'
    front_line 260 270 null elsewhere '{"operation":"other","keyword":null,"table":null}'
    front_line 280 290 Readings unreachable '{"status":502,"service_failure":"ConnectionRefusedError","handle":null}'
} >"${case_dir}/front.ndjson"
snowflake_appends_read_writes "${case_dir}" || fail "the front's ledger is not summarized"
jq -e '(.reused_request_ids | map({request_id, sent})) == [{request_id: "changed", sent: 2}, {request_id: "renewed", sent: 2}]
       and .refused_tokens == [{token: "first", operation: "submit", received_ms: 220}]
       and (.unexpected_statements | map({operation, keyword})) == [{operation: "submit", keyword: "DELETE"}, {operation: "other", keyword: null}]
       and .service_failures == [{service_failure: "ConnectionRefusedError", received_ms: 280}]' \
    "${case_dir}/writes.json" >/dev/null \
    || fail "what the emitters must not do is not summarized: $(cat "${case_dir}/writes.json")"

# --- The answers and whether the run exercised its steps -----------------------------------------

# One planned step that began to stop the domain, or the node, at STOPPING_MS.
planned() {
    jq -nc --argjson step "$1" --arg kind "$2" --argjson requested "$3" --argjson stopping "$4" \
        --argjson answered "$5" --argjson exit_code "${6:-0}" \
        '{step: $step, kind: $kind, text: ($kind + ";"), level: null, requested_ms: $requested,
          stopping_ms: $stopping, answered_ms: $answered, duration_ms: ($answered - $requested),
          exit_code: $exit_code, finished: (if $kind == "stop" or $kind == "end" then true else false end)}
         + (if $kind == "restart" then {source: "10.213.7.13"} else {} end)'
}
{
    planned 1 change 1000 null 1200
    planned 2 stop 2000 2100 2300
    planned 3 start 2310 null 2350
    planned 4 restart 3000 3000 3400
    planned 5 end 4000 null 4100
} >"${case_dir}/steps.ndjson"
{
    post 1 nervix-1:8080 900 1100 200 "${completed}"
    post 2 nervix-2:8080 1210 1400 200 "${completed}"
    # Posts 3, 9 and 10 are in hand as the domain begins to stop, and post 4 had ended by then.
    post 3 nervix-1:8080 2050 2200 200 "${completed}"
    post 4 nervix-2:8080 1950 2090 200 "${completed}"
    # A refusal that ended before the STOP was requested belongs to none.
    post 5 nervix-1:8080 1500 1510 503 "${suspended}"
    # The answers to posts 7 and 12 prove that nodes 1 and 2 let posts in again. Post 18 began after
    # post 7, but it can have reached node 1 first.
    post 6 nervix-1:8080 2150 2160 404 null
    post 7 nervix-1:8080 2400 2500 200 "${completed}"
    post 8 nervix-1:8080 2501 2510 503 "${suspended}"
    post 9 nervix-1:8080 2080 2150 400 "${failed}"
    post 10 nervix-2:8080 2090 2290 503 "${interrupted}"
    post 11 nervix-2:8080 2450 2460 503 null
    post 12 nervix-2:8080 2600 2700 200 "${completed}"
    post 13 nervix-1:8080 2800 2900 null null
    post 14 nervix-1:8080 2800 2900 500 null
    post 15 nervix-1:8080 2800 2900 503 null 4
    post 16 nervix-2:8080 2950 3100 200 "${completed}"
    # No START follows the last STOP.
    post 17 nervix-1:8080 4050 4060 503 "${suspended}"
    post 18 nervix-1:8080 2450 2460 404 null
    printf '{"kind":"posts_finished","worker":0,"posted":18}\n'
} >"${case_dir}/posts.ndjson"
snowflake_appends_answers "${case_dir}"
jq -e '.posts == 18 and .completed == [1, 2, 3, 4, 7, 12, 16] and .refused == [5, 6, 8, 11, 17, 18]
       and .failed == [9] and .unknown == [10] and .unanswered == [13]
       and (.unexpected | map({sequence, status})) == [{sequence: 14, status: 500}, {sequence: 15, status: 503}]
       and .by_answer == {completed: 7, refused: 6, failed: 1, unknown: 1, unanswered: 1, unexpected: 2}
       and .refused_outside_stop == [5, 8]
       and .in_hand == [{step: 1, posts: 1, longest_ms: 200}, {step: 2, posts: 3, longest_ms: 200},
                        {step: 4, posts: 1, longest_ms: 150}]' \
    "${case_dir}/answers.json" >/dev/null || fail "the answers are not summarized: $(cat "${case_dir}/answers.json")"

# Step 1 meets the break that is open from 1100 to 1300, step 2 an insert whose rows are stated after
# 2100, and step 4 one of the stopped node's own.
{
    front_line 1100 1110 Readings open '{"broken":"lost","ending":"lost"}'
    front_line 1200 1210 Readings open '{"retry":true}'
    front_read 1290 1300 Readings open
    front_line 1305 1308 Readings whole
    front_read 1325 1330 Readings whole
    front_line 2050 2055 Readings slow
    front_read 2140 2150 Readings slow
    front_line 2990 2995 Readings slower
    front_read 3005 3010 Readings slower
} >"${case_dir}/front.ndjson"
snowflake_appends_read_writes "${case_dir}"
snowflake_appends_missing_breaks() {
    printf '%s\n' "${missing_breaks}"
}
missing_breaks='[]'
snowflake_appends_exercise "${case_dir}"
snowflake_appends_exercised "${case_dir}" \
    || fail "a run whose steps met what they are for left something out: $(cat "${case_dir}/exercise.json")"
# Expects that a run whose evidence FILE is changed by PROGRAM leaves out exactly EXPECTED.
expect_left_out() {
    local case_name="$1"
    local file="$2"
    local program="$3"
    local expected="$4"
    cp "${case_dir}/${file}" "${tmp_dir}/kept"
    jq -c "${program}" "${tmp_dir}/kept" >"${case_dir}/${file}"
    snowflake_appends_exercise "${case_dir}"
    cp "${tmp_dir}/kept" "${case_dir}/${file}"
    ! snowflake_appends_exercised "${case_dir}" || fail "${case_name} counts as exercised"
    jq -e --argjson expected "${expected}" 'with_entries(select(.value != [])) == $expected' \
        "${case_dir}/exercise.json" >/dev/null || fail "${case_name} is not named: $(cat "${case_dir}/exercise.json")"
}
expect_left_out 'a change after every broken answer was settled' steps.ndjson \
    'if .step == 1 then .requested_ms = 1310 | .answered_ms = 1320 else . end' '{"changes_without_broken_answer": [1]}'
# Expects that a run leaves out exactly EXPECTED when PROGRAM changes its insert that began at BEGAN.
expect_insert_left_out() {
    expect_left_out "$1" writes.json ".inserts |= map(if .received_ms == $2 then $3 else . end)" "$4"
}
expect_insert_left_out 'a STOP without an insert on the wire' 2050 '.settled_ms = 2090' '{"stops_without_insert": [2]}'
expect_insert_left_out 'a STOP that met only an insert with a broken answer' 2050 '.broken = "overdue"' \
    '{"stops_without_insert": [2]}'
expect_insert_left_out 'a node stopped without an insert of its own' 2990 '.source = "10.213.7.11"' \
    '{"stops_without_insert": [4]}'
expect_left_out 'a step no post waited through' answers.json \
    '.in_hand |= map(if .step == 2 then .posts = 0 else . end)' '{"steps_without_posts": [2]}'
expect_left_out "a failure of the run's own service" writes.json \
    '.service_failures = [{service_failure: "TimeoutError", received_ms: 1}]' \
    '{"service_failures": [{"service_failure": "TimeoutError", "received_ms": 1}]}'
missing_breaks='[{"table":"Archive","kind":"cut"}]'
expect_left_out 'a break one table never saw' answers.json . '{"missing_breaks": [{"table": "Archive", "kind": "cut"}]}'
missing_breaks='[]'
# A statement that failed is judged by its own symptom, not as a run that exercised nothing.
jq -c 'if .step <= 2 then .exit_code = 1 | .stopping_ms = null else . end' "${case_dir}/steps.ndjson" >"${tmp_dir}/refused.ndjson"
cp "${case_dir}/steps.ndjson" "${tmp_dir}/steps.ndjson"
cp "${tmp_dir}/refused.ndjson" "${case_dir}/steps.ndjson"
# An insert that is never settled is on the wire for as long as it takes.
front_line 2990 2995 Readings slower >"${case_dir}/front.ndjson"
snowflake_appends_read_writes "${case_dir}"
snowflake_appends_answers "${case_dir}"
snowflake_appends_exercise "${case_dir}"
snowflake_appends_exercised "${case_dir}" || fail 'a refused statement hid its symptom behind an injection failure'
cp "${tmp_dir}/steps.ndjson" "${case_dir}/steps.ndjson"

# --- What the run measures -----------------------------------------------------------------------

capture_all_metrics() {
    mkdir -p "$1"
    local host
    for host in "${node_hosts[@]}"; do
        cat >"$1/metrics-${host}.txt" <<'METRICS'
# TYPE nervix_emitter_pool_waits_total counter
nervix_emitter_pool_waits_total{domain="chaos_appends",emitter="chaos_appends_readings",connector="snowflake"} 5
nervix_emitter_pool_waits_total{domain="chaos_appends",emitter="chaos_appends_archive",connector="snowflake"} 2
nervix_emitter_pool_waits_total{domain="chaos_other",emitter="elsewhere",connector="postgres"} 100
nervix_emitter_pool_wait_seconds_total{domain="chaos_appends",emitter="chaos_appends_readings",connector="snowflake"} 0.25
nervix_emitter_records_unanswered_total{domain="chaos_appends",emitter="chaos_appends_readings",connector="snowflake"} 3
nervix_jemalloc_resident_bytes 1000
nervix_held_memory_bytes 400
METRICS
    done
}
: >"${case_dir}/samples.ndjson"
snowflake_appends_sample "${case_dir}" one-place-before || fail 'the metrics are not sampled'
jq -e '.sample == "one-place-before" and .place_waits == 21 and .place_wait_seconds == 0.75 and .unanswered_rows == 9
       and .memory_bytes == ({resident: 1000, held: 400} as $node | {"nervix-1": $node, "nervix-2": $node, "nervix-3": $node})' \
    "${case_dir}/samples.ndjson" >/dev/null || fail "the metrics are not summed up: $(cat "${case_dir}/samples.ndjson")"
capture_all_metrics() {
    mkdir -p "$1"
    local host
    for host in "${node_hosts[@]}"; do
        : >"$1/metrics-${host}.txt"
    done
}
! snowflake_appends_sample "${case_dir}" empty 2>/dev/null || fail 'metrics that say nothing count as a sample'

measures() {
    jq -n --slurpfile posts "${case_dir}/posts.ndjson" --slurpfile writes "${case_dir}/writes.json" \
        --slurpfile windows "${tmp_dir}/windows.ndjson" --slurpfile samples "${tmp_dir}/samples.ndjson" \
        --slurpfile steps "${case_dir}/steps.ndjson" -f "${chaos_dir}/snowflake-appends-measures.jq"
}
{
    front_line 1100 1110 Readings open '{"broken":"lost","ending":"lost"}'
    front_line 1200 1210 Readings open '{"retry":true}'
    front_read 1290 1300 Readings open
    front_line 1310 1320 Readings refused '{"broken":"throttled","status":429,"handle":null}'
    front_line 2050 2060 Readings slow
    front_read 2140 2150 Readings slow '{"appended_rows":5}'
    front_read 2160 2170 Readings slow '{"appended_rows":5}'
} >"${case_dir}/front.ndjson"
snowflake_appends_read_writes "${case_dir}"
printf '{"window":"one-place","from_ms":1000,"until_ms":3000}\n{"window":"idle","from_ms":5000,"until_ms":6000}\n' \
    >"${tmp_dir}/windows.ndjson"
for sample in one-place-before:1:0.5:0 one-place-after:4:1.75:2 idle-before:4:1.75:2 idle-after:4:1.75:2; do
    IFS=: read -r name waits seconds rows <<<"${sample}"
    printf '{"sample":"%s","at_ms":1,"place_waits":%s,"place_wait_seconds":%s,"unanswered_rows":%s,"memory_bytes":{"nervix-1":{"resident":9,"held":3}}}\n' \
        "${name}" "${waits}" "${seconds}" "${rows}"
done >"${tmp_dir}/samples.ndjson"
measures >"${tmp_dir}/measures.json"
jq -e '.windows == [
            {window: "one-place", seconds: 2, posts: 6, posts_per_second: 3, post_ms: {p50: 150, p95: 200, max: 200},
             inserts: 2, insert_ms: {p50: 200, p95: 200, max: 200}, rows_per_insert: 3.5, place_waits: 3,
             place_wait_seconds: 1.25,
             memory_bytes: {"nervix-1": {resident: 9, held: 3}}},
            {window: "idle", seconds: 1, posts: 0, posts_per_second: 0, post_ms: null, inserts: 0,
             insert_ms: null, rows_per_insert: null, place_waits: 0, place_wait_seconds: 0,
             memory_bytes: {"nervix-1": {resident: 9, held: 3}}}]
       and (.steps | map({step, duration_ms, longest_post_ms, broken_answers_met})) == [
            {step: 1, duration_ms: 200, longest_post_ms: 200, broken_answers_met: ["lost"]},
            {step: 2, duration_ms: 300, longest_post_ms: 150, broken_answers_met: ["throttled"]},
            {step: 3, duration_ms: 40, longest_post_ms: null, broken_answers_met: []},
            {step: 4, duration_ms: 400, longest_post_ms: 150, broken_answers_met: []},
            {step: 5, duration_ms: 100, longest_post_ms: null, broken_answers_met: []}]
       and .broken_answers == {Readings: {lost: 1, throttled: 1}} and .tables == {Readings: {inserts: 2, rows: 7}}
       and .unanswered_rows == 2' "${tmp_dir}/measures.json" >/dev/null \
    || fail "the measurements are wrong: $(cat "${tmp_dir}/measures.json")"

# --- The search for access tokens ----------------------------------------------------------------

owned_service_container() {
    printf '%s\n' "$1"
}
run_bounded() {
    shift
    "$@"
}
docker() {
    [[ "$1" == logs ]] || return 9
    cat "${tmp_dir}/log-$2.txt"
}
for host in "${node_hosts[@]}"; do
    printf 'an insert appended 2 rows\n' >"${tmp_dir}/log-${host}.txt"
done
snowflake_appends_count_tokens "${case_dir}" || fail 'clean logs are not searched'
jq -e -s 'length == 4 and all(.[]; .lines == 0)' "${case_dir}/tokens.ndjson" >/dev/null \
    || fail "a clean log counts as one that shows a token: $(cat "${case_dir}/tokens.ndjson")"
printf 'signed in with %s\nagain %s\n' "$(<"${identity}/tokens/first")" "$(<"${identity}/tokens/second")" \
    >>"${tmp_dir}/log-nervix-2.txt"
printf 'token_file: %s\n' "$(<"${identity}/tokens/first")" >"${case_dir}/statements/statement-90.txt"
snowflake_appends_count_tokens "${case_dir}" || fail 'logs that show a token are not searched'
jq -e -s 'map(select(.lines > 0)) == [{source: "the log of nervix-2", lines: 2},
                                      {source: "the answers of the CLI and the metrics", lines: 1}]' \
    "${case_dir}/tokens.ndjson" >/dev/null || fail "a shown token is not found: $(cat "${case_dir}/tokens.ndjson")"
[[ ! -e "${case_dir}/node.log.next" ]] || fail 'the evidence keeps a node log that shows a token'
rm "${case_dir}/statements/statement-90.txt"

# --- The tables and the verdict ------------------------------------------------------------------

snowflake_appends_records_of() {
    jq -c '{event_id, branch_name, sequence, reading: (.reading * 10000 | tostring | .[:-4] + "." + .[-4:]), note}' \
        "${tmp_dir}/records.ndjson"
}
# The client reads what a table holds: here every record but those that were refused.
snowflake_appends_tables_client() {
    [[ "$*" == 'rows --service http://snowflake-engine:64616 --database CHAOS --schema APPENDS --table '* ]] || return 9
    cat "${tmp_dir}/table-${*: -1}.ndjson"
}
printf '{"completed":[1,2,3,4,5,6],"refused":[7]}\n' >"${case_dir}/answers.json"
cp "${tmp_dir}/records.ndjson" "${artifact_dir}/endpoints/appends-input.ndjson"
# Record 8 was posted, and nobody knows whether it was written: the table may hold it.
snowflake_appends_records_of | jq -c 'select(.sequence != 7)' >"${tmp_dir}/table-Readings.ndjson"
{
    snowflake_appends_records_of | jq -c 'select(.sequence == 1 or .sequence == 2 or .sequence == 7)'
    snowflake_appends_records_of | jq -c 'select(.sequence == 2)'
    snowflake_appends_records_of | jq -c 'select(.sequence == 3) | .reading = "3.7501"'
    snowflake_appends_records_of | jq -c 'select(.sequence == 4) | .note = "another"'
    snowflake_appends_records_of | jq -c 'select(.sequence == 5) | .event_id = "run-appends-999" | .sequence = 999'
} >"${tmp_dir}/table-Archive.ndjson"
snowflake_appends_read_tables "${case_dir}" || fail 'the tables are not compared'
jq -e '. == {Readings: {held: 7, missing: [], duplicate: [], changed: [], unexpected: []},
             Archive: {held: 7, missing: [5, 6], duplicate: [2], changed: [3, 4], unexpected: [7, 999]}}' \
    "${case_dir}/rows.json" >/dev/null || fail "the tables are not compared: $(cat "${case_dir}/rows.json")"

evidence="${tmp_dir}/evidence.json"
clean='{"held":6,"missing":[],"duplicate":[],"changed":[],"unexpected":[]}'
jq -n --argjson clean "${clean}" --slurpfile steps "${case_dir}/steps.ndjson" '
    {answers: {completed: [1, 2, 3, 4, 5, 6], refused: [7], failed: [], unknown: [], unanswered: [],
               unexpected: [], refused_outside_stop: []},
     rows: {Readings: $clean, Archive: $clean},
     writes: {unsettled: [], reused_request_ids: [], refused_tokens: [], unexpected_statements: []},
     steps: $steps,
     tokens: [{source: "the log of nervix-1", lines: 0}]}' >"${evidence}"
# Judges the clean evidence after PROGRAM changed it.
verdict() {
    jq "$1" "${evidence}" >"${tmp_dir}/changed.json"
    local part
    for part in answers rows writes; do
        jq ".${part}" "${tmp_dir}/changed.json" >"${tmp_dir}/verdict-${part}.json"
    done
    for part in steps tokens; do
        jq -c ".${part}[]" "${tmp_dir}/changed.json" >"${tmp_dir}/verdict-${part}.ndjson"
    done
    jq -n --slurpfile answers "${tmp_dir}/verdict-answers.json" --slurpfile rows "${tmp_dir}/verdict-rows.json" \
        --slurpfile writes "${tmp_dir}/verdict-writes.json" --slurpfile steps "${tmp_dir}/verdict-steps.ndjson" \
        --slurpfile tokens "${tmp_dir}/verdict-tokens.ndjson" -f "${chaos_dir}/verify-snowflake-appends.jq"
}
verdict . | jq -e '. == {scenario: "snowflake-appends", verdict_file: "snowflake-appends/verdict.json",
                         verdict: "pass", symptoms: []}' >/dev/null || fail 'clean evidence does not pass'
: >"${tmp_dir}/judged"
expect_symptoms() {
    local program="$1"
    local expected="$2"
    verdict "${program}" >"${tmp_dir}/verdict.json"
    jq -e --argjson expected "${expected}" '.verdict == "fail" and .symptoms == $expected' "${tmp_dir}/verdict.json" >/dev/null \
        || fail "after ${program} the verdict is $(jq -c . "${tmp_dir}/verdict.json"), not ${expected}"
    jq -r '.symptoms[].name' "${tmp_dir}/verdict.json" >>"${tmp_dir}/judged"
}
expect_symptoms '.steps[0].exit_code = 1' '[{"name":"statement-refused","step":1,"text":"change;"}]'
expect_symptoms '.steps[4].exit_code = 1 | .steps[4].finished = false' \
    '[{"name":"statement-refused","step":5,"text":"end;"}]'
expect_symptoms '.steps[1].finished = false | .steps[4].finished = false' \
    '[{"name":"stop-reported-cut","step":2},{"name":"stop-reported-cut","step":5}]'
expect_symptoms '.steps[3].exit_code = 137' \
    '[{"name":"node-stop-failed","step":4,"text":"restart;","exit_code":137}]'
expect_symptoms '.answers.failed = [9, 3]' '[{"name":"failed-answers","count":2,"sequences":[3,9]}]'
expect_symptoms '.answers.unknown = [4]' '[{"name":"unknown-answers","count":1,"sequences":[4]}]'
expect_symptoms '.answers.unanswered = [5]' '[{"name":"unanswered-requests","count":1,"sequences":[5]}]'
expect_symptoms '.answers.unexpected = [{sequence: 6, status: 500, outcome: null}]' \
    '[{"name":"unexpected-answers","count":1,"first":[{"sequence":6,"status":500,"outcome":null}]}]'
expect_symptoms '.answers.refused_outside_stop = [7]' '[{"name":"refused-outside-stop","count":1,"sequences":[7]}]'
expect_symptoms '.rows.Readings.missing = [2]' '[{"name":"missing-rows","count":1,"sequences":[2],"table":"Readings"}]'
expect_symptoms '.rows.Readings.duplicate = [2] | .rows.Archive.duplicate = [1]' \
    '[{"name":"duplicate-rows","count":1,"sequences":[2],"table":"Readings"},
      {"name":"duplicate-rows","count":1,"sequences":[1],"table":"Archive"}]'
expect_symptoms '.rows.Archive.changed = [range(1; 31)]' \
    "$(jq -nc '[{name: "changed-rows", count: 30, sequences: [range(1; 21)], table: "Archive"}]')"
expect_symptoms '.rows.Archive.unexpected = [7]' \
    '[{"name":"unexpected-rows","count":1,"sequences":[7],"table":"Archive"}]'
expect_symptoms '.writes.unsettled = [{table: "Archive", broken: "cut"}]' \
    '[{"name":"unsettled-writes","count":1,"first":[{"table":"Archive","broken":"cut"}]}]'
expect_symptoms '.writes.reused_request_ids = [{request_id: "one"}]' \
    '[{"name":"request-id-reused","count":1,"first":[{"request_id":"one"}]}]'
expect_symptoms '.writes.refused_tokens = [{token: "first"}]' \
    '[{"name":"revoked-token-used","count":1,"first":[{"token":"first"}]}]'
expect_symptoms '.writes.unexpected_statements = [range(6) | {keyword: "DELETE"}]' \
    "$(jq -nc '[{name: "unexpected-statements", count: 6, first: [range(5) | {keyword: "DELETE"}]}]')"
expect_symptoms '.tokens += [{source: "the log of nervix-2", lines: 1}]' \
    '[{"name":"leaked-tokens","count":1,"first":[{"source":"the log of nervix-2","lines":1}]}]'

# The runner lists exactly the symptoms the verdict can name, and each of them was judged above.
listed="$(awk '/\[snowflake-appends\]=/{flag=1} flag{print} flag && /'"'"'$/{exit}' "${chaos_dir}/run-baseline.sh" \
    | tr -d "'" | sed 's/.*=//' | tr -s ' \n' '\n' | grep -v '^$' | LC_ALL=C sort)"
[[ -n "${listed}" && "${listed}" == "$(LC_ALL=C sort -u "${tmp_dir}/judged")" ]] \
    || fail "the runner lists other symptoms than the verdict names: ${listed//$'\n'/ }"

printf 'snowflake-appends self-test passed\n'
