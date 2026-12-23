#!/usr/bin/env bash
set -euo pipefail

# Self-test of the hostname-handover scenario: its option checks, its record generator, the graphs,
# plan and routes it derives, its client's routes mode against a stub endpoint, when a run exercised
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
    printf 'hostname-handover self-test failed: %s\n' "$*" >&2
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

grep -Fq 'hostname-handover' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits hostname-handover'
expect_setup_rejection 'hostname-handover runs on three nodes' 'hostname-handover requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario hostname-handover --image fixture --nodes 1
expect_setup_rejection 'hostname-handover takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario hostname-handover --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'hostname-handover names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario hostname-handover --image fixture \
    --expect-failure mixed-routes,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
# shellcheck disable=SC2034
run_id=run
# shellcheck disable=SC2034
script_dir="${chaos_dir}"
node_hosts=(nervix-1 nervix-2 nervix-3)
mkdir -p "${artifact_dir}/results" "${artifact_dir}/endpoints"
# shellcheck source=../hostname-handover-scenario.sh
source "${chaos_dir}/hostname-handover-scenario.sh"
hostname_handover_fail() {
    fail "the scenario refused its own setup: $*"
}
# shellcheck disable=SC2034
hostname_handover_leader=node-1
# shellcheck disable=SC2034
hostname_handover_held=node-3

# Each domain gets its own hostnames, path, node and topic, and nothing of the fixture's is left.
hostname_handover_graph chaos_handover_parcels depot /claimed node-1 >"${tmp_dir}/parcels.plexus"
grep -Fq 'CREATE VHOST chaos_handover_host chaos-depot.example, chaos-depot-alias.example;' "${tmp_dir}/parcels.plexus" \
    && grep -Fq "PATH '/shared'" "${tmp_dir}/parcels.plexus" && grep -Fq "PATH '/claimed'" "${tmp_dir}/parcels.plexus" \
    && grep -Fq "node.name = 'node-1'" "${tmp_dir}/parcels.plexus" \
    && grep -Fq "TOPIC 'chaos_handover_parcels'" "${tmp_dir}/parcels.plexus" \
    || fail 'the graph of a domain does not carry its hostnames, paths, node and topic'
! grep -Eq "chaos_handover_orders|chaos-shop|/given|node-3" "${tmp_dir}/parcels.plexus" \
    || fail 'the graph of a domain keeps a value of the fixture'

case_dir="${tmp_dir}/hostname-handover"
mkdir -p "${case_dir}/status"
hostname_handover_plan >"${case_dir}/plan.json"
jq -e '.held == "nervix-3:8080" and .survivors == ["nervix-1:8080", "nervix-2:8080"]
       and .paths == {shared: "/shared", given: "/given", claimed: "/claimed"}
       and .hostnames == [
         {name: "shop", hosts: ["chaos-shop.example", "chaos-shop-alias.example"],
          giver: "chaos_handover_orders", taker: "chaos_handover_billing"},
         {name: "depot", hosts: ["chaos-depot.example", "chaos-depot-alias.example"],
          giver: "chaos_handover_catalog", taker: "chaos_handover_parcels"}]
       and .hostnames[0].taker < .hostnames[0].giver and .hostnames[1].taker > .hostnames[1].giver' \
    "${case_dir}/plan.json" >/dev/null \
    || fail "the plan does not name both owners of each hostname in either order: $(cat "${case_dir}/plan.json")"

# Every worker of a client has one route, and every client asks every path of its nodes.
# shellcheck disable=SC2034,SC2154
hostname_handover_records=([held]=96 [connected]=64)
hostname_handover_write_input "${case_dir}" held
hostname_handover_write_input "${case_dir}" connected
jq -e 'length == 24 and (unique | length) == 8 and all(.[]; .target == "nervix-3:8080")
       and (group_by([.host, .path]) | all(.[]; length == 3))
       and (map(select(.host == "chaos-shop.example") | .path) | unique) == ["/claimed", "/given", "/shared"]
       and (map(select(.host == "chaos-depot-alias.example") | .path) | unique) == ["/shared"]' \
    "${case_dir}/routes-held.json" >/dev/null || fail 'the held node is not asked on every route'
jq -e 'length == 16 and (unique | length) == 16
       and (map(.target) | unique) == ["nervix-1:8080", "nervix-2:8080"]' \
    "${case_dir}/routes-connected.json" >/dev/null || fail 'the connected nodes are not asked on every route'
jq -e -s --slurpfile routes "${case_dir}/routes-connected.json" '
    map(.sequence) == [range(100001; 100065)] and (map(.event_id) | unique | length) == 64
    and .[0].event_id == "run-handover-100001"
    and (map({target, host, path}) == ([range(4) | $routes[0][]]))' \
    "${artifact_dir}/endpoints/handover-connected-input.ndjson" >/dev/null \
    || fail 'the records of a client do not take turns over its routes'
jq -e -n '[inputs.sequence] | length == 160 and length == (unique | length)' \
    "${artifact_dir}/endpoints/handover-held-input.ndjson" "${artifact_dir}/endpoints/handover-connected-input.ndjson" \
    >/dev/null || fail 'two clients post records of the same number'

# --- The client's routes mode --------------------------------------------------------------------

# The stub endpoint answers /claimed with 404, a record whose sequence 5 divides with 503 and a retry
# delay, and every other one with 200, and keeps what it received.
cat >"${tmp_dir}/stub.py" <<'PYTHON'
import http.server
import json
import sys


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        record = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with open(sys.argv[2], "a", encoding="utf-8") as received:
            received.write(json.dumps({"sequence": record["sequence"], "record": record,
                                       "host": self.headers["Host"], "path": self.path}) + "\n")
        if self.path == "/claimed":
            self.send_response(404)
        elif record["sequence"] % 5 == 0:
            self.send_response(503)
            self.send_header("Retry-After", "1")
        else:
            self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *arguments):
        pass


class Server(http.server.ThreadingHTTPServer):
    # Every worker may connect at once; the default queue of five would reset the rest.
    request_queue_size = 128


server = Server(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w", encoding="utf-8") as port:
    port.write(str(server.server_address[1]))
server.serve_forever()
PYTHON
python3 -I "${tmp_dir}/stub.py" "${tmp_dir}/stub.port" "${tmp_dir}/received.ndjson" &
stub_pid=$!
for _ in $(seq 1 50); do
    [[ -s "${tmp_dir}/stub.port" ]] && break
    sleep 0.1
done
[[ -s "${tmp_dir}/stub.port" ]] || fail 'the stub endpoint did not start'
jq -c --arg target "127.0.0.1:$(<"${tmp_dir}/stub.port")" '.target = $target' \
    "${artifact_dir}/endpoints/handover-held-input.ndjson" >"${tmp_dir}/posts-input.ndjson"
mkdir -p "${tmp_dir}/control"
python3 -I "${chaos_dir}/endpoint-client.py" routes --workers 24 --interval-ms 1 --attempt-timeout-seconds 10 \
    --input "${tmp_dir}/posts-input.ndjson" --control "${tmp_dir}/control" \
    >"${tmp_dir}/posts.ndjson" 2>"${tmp_dir}/posts.stderr" \
    || fail "the client's routes mode failed: $(cat "${tmp_dir}/posts.stderr")"
jq -e -s --slurpfile input "${tmp_dir}/posts-input.ndjson" '
    [.[] | select(.kind == "post")] as $posts
    | ($posts | map(.sequence) | sort) == [range(1; 97)]
      and ($posts | sort_by(.sequence) | map({target, host, path})) == ($input | map({target, host, path}))
      and all($posts[]; .status == (if .path == "/claimed" then 404 elif .sequence % 5 == 0 then 503 else 200 end)
                        and .started_ms <= .ended_ms)
      and ([.[] | select(.kind == "posts_finished") | .posted] == [range(24) | 4])' \
    "${tmp_dir}/posts.ndjson" >/dev/null \
    || fail 'the routes mode did not post every record exactly once to its own route'
jq -e -s --slurpfile input "${tmp_dir}/posts-input.ndjson" '
    (sort_by(.sequence) | map(.record)) == $input
    and all(.[]; .host == .record.host and .path == .record.path)' "${tmp_dir}/received.ndjson" >/dev/null \
    || fail 'the stub endpoint did not receive every record once, on the host and path the record names'

# --- The verdict ---------------------------------------------------------------------------------

# One hostname passes from orders to billing at 300 on the held node n3. The connected node n1
# installed the release at 110 and the claim at 210. Each turn of the routes is one round of posts.
jq -nc '{held: "n3", survivors: ["n1"], paths: {shared: "/shared", given: "/given", claimed: "/claimed"},
         hostnames: [{name: "shop", hosts: ["shop", "alias"], giver: "orders", taker: "billing"}]}' >"${tmp_dir}/plan.json"
statements='[{"hostname":"shop","kind":"release","requested_ms":100,"answered_ms":110,"exit_code":0},
             {"hostname":"shop","kind":"claim","requested_ms":200,"answered_ms":210,"exit_code":0}]'
jq -nc --arg run_id run --argjson first 1 --argjson count 40 --argjson routes "$(jq -nc '
    ["n3", "n1"] | [.[] as $target | ({host: "shop", path: ("/shared", "/given", "/claimed")}, {host: "alias", path: "/shared"})
                    | {target: $target} + .]')" \
    -f "${chaos_dir}/fixtures/generate-hostname-handover.jq" >"${tmp_dir}/records.ndjson"
# Posts of one run: [sequence, started, ended, status, the domains that delivered it]. Sequences 1 to 4
# ask n3 before the switch and 9 to 12 after it, on /shared, /given, /claimed and the alias's /shared.
# Sequences 5 to 8 ask n1 after the release and 13 to 16 after the claim, in the same order.
clean='[[1,280,290,200,["orders"]],  [2,281,291,200,["orders"]],  [3,282,292,404,[]],  [4,283,293,200,["orders"]],
        [9,310,320,200,["billing"]], [10,311,321,404,[]], [11,312,322,200,["billing"]], [12,313,323,200,["billing"]],
        [5,150,160,404,[]], [6,151,161,404,[]], [7,152,162,404,[]], [8,153,163,404,[]],
        [13,250,260,200,["billing"]], [14,251,261,404,[]], [15,252,262,200,["billing"]], [16,253,263,200,["billing"]]]'
# Prints the clean run with the posts CHANGED in place of those of the same number, or added to them.
with() {
    jq -nc --argjson clean "${clean}" --argjson changed "$1" '
        ($changed | map(.[0])) as $numbers
        | [$clean[] | select(.[0] as $number | $numbers | index([$number]) | not)] + $changed'
}
# Judges POSTS and STATEMENTS as the scenario does, and checks the verdict against CHECK.
expect_verdict() {
    local case_name="$1"
    local posts="$2"
    local judged_statements="$3"
    local check="$4"
    jq -c --argjson posts "${posts}" '
        .sequence as $sequence | first($posts[] | select(.[0] == $sequence)) as $post
        | {kind: "post", sequence, target, host, path, started_ms: $post[1], ended_ms: $post[2], status: $post[3]}' \
        "${tmp_dir}/records.ndjson" >"${tmp_dir}/answers.ndjson"
    jq -c --argjson posts "${posts}" '
        .sequence as $sequence | first($posts[] | select(.[0] == $sequence and .[3] == 200)) as $post | .' \
        "${tmp_dir}/records.ndjson" >"${tmp_dir}/accepted.ndjson"
    jq -c --argjson posts "${posts}" '
        .sequence as $sequence | first($posts[] | select(.[0] == $sequence)) as $post | . as $record | $post[4][] | $record' \
        "${tmp_dir}/records.ndjson" >"${tmp_dir}/observed.ndjson"
    jq -nc --argjson posts "${posts}" '$posts[] | . as $post | $post[4][] | {sequence: $post[0], domain: .}' \
        >"${tmp_dir}/delivered.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/observed.ndjson" --result "${tmp_dir}/delivery.json" \
        --source "posts=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${case_name}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile plan "${tmp_dir}/plan.json" --argjson statements "${judged_statements}" \
        --slurpfile posts "${tmp_dir}/answers.ndjson" --slurpfile delivered "${tmp_dir}/delivered.ndjson" \
        --slurpfile strict "${tmp_dir}/delivery.json" -f "${chaos_dir}/verify-hostname-handover.jq" \
        >"${tmp_dir}/verdict.json" || fail "the verdict could not judge ${case_name}"
    jq -e "${check}" "${tmp_dir}/verdict.json" >/dev/null || fail "${case_name}: $(cat "${tmp_dir}/verdict.json")"
}

expect_verdict 'one whole set before one instant and the other after it did not pass' "${clean}" "${statements}" '
    .scenario == "hostname-handover" and .verdict == "pass" and .symptoms == []
    and .switches[0].last_giver_start_ms == 283 and .switches[0].first_taker_end_ms == 320
    and .switches[0].window_ms == 37 and (.switches[0].routes | length) == 4
    and .survivors[0].absent_routes == 4'

# A post that reached the former owner as its intake ended is refused, and one post alone cannot tell
# that apart from a gap.
expect_verdict 'posts under way at the switch were not excused' \
    "$(with '[[17,298,302,503,[]], [18,299,303,503,[]], [20,300,304,200,["orders"]]]')" "${statements}" '
    .verdict == "pass" and .switches[0].refused_in_window == 2 and .switches[0].instant_ms <= 304'
expect_verdict 'two refusals no single instant explains are a gap' \
    "$(with '[[17,296,297,503,[]], [20,301,302,503,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["hostname-gap"] and .symptoms[0].count == 1'

# What the unfixed node does: the former owner keeps its own path after the switch, and it had
# published the next owner's path before it.
expect_verdict 'a path of the former owner that outlives the switch is not a mix' \
    "$(with '[[10,330,331,503,[]], [18,340,341,503,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["mixed-routes"] and .symptoms[0].count == 2
    and .symptoms[0].statuses == {"/given 503": 2}'
expect_verdict 'a path of the next owner served before the switch is not a mix' \
    "$(with '[[19,270,271,503,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["mixed-routes"]
    and .symptoms[0].statuses == {"/claimed 503": 1}'
expect_verdict 'a shared path the former owner answers after the next one began is not a mix' \
    "$(with '[[17,340,341,200,["orders"]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["mixed-routes"]'
expect_verdict 'a shared path no domain served around the switch is not a gap' \
    "$(with '[[17,330,331,503,[]], [20,332,333,404,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["hostname-gap"]
    and .symptoms[0].statuses == {"/shared 404": 1, "/shared 503": 1}'
expect_verdict 'a hostname the next owner never served is not named' \
    "$(with '[[9,310,320,200,["orders"]], [10,311,321,200,["orders"]], [11,312,322,404,[]], [12,313,323,200,["orders"]]]')" \
    "${statements}" '.verdict == "fail" and (.symptoms | map(.name)) == ["hostname-not-taken-over"]'

# The connected nodes installed the release alone, so the hostname has to be gone there.
expect_verdict 'routes a connected node kept after the release are not named' \
    "$(with '[[6,151,161,503,[]], [14,251,261,503,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["released-routes-kept"] and .symptoms[0].count == 2'
expect_verdict 'a connected node that refuses after the claim is not a gap' \
    "$(with '[[13,250,260,503,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["hostname-gap"]'

expect_verdict 'a record another domain took is not a cross-delivery' \
    "$(with '[[2,281,291,200,["billing"]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name) | index(["cross-delivery"])) != null'
expect_verdict 'a refused record that arrived anyway is not unexpected' \
    "$(with '[[3,282,292,404,["orders"]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name) | index(["unexpected-records"])) != null'
expect_verdict 'a record that arrived twice is not a duplicate' \
    "$(with '[[1,280,290,200,["orders","orders"]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name) | index(["duplicate-records"])) != null'
expect_verdict 'a record answered 200 that never arrived is not missing' \
    "$(with '[[1,280,290,200,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]'
expect_verdict 'an unanswered post and an answer of another status are not named' \
    "$(with '[[17,284,285,null,[]], [18,286,287,500,[]]]')" "${statements}" '
    .verdict == "fail" and (.symptoms | map(.name)) == ["unanswered-posts", "unexpected-answers"]'
expect_verdict 'a refused statement is not named' "${clean}" "$(jq -c '.[1].exit_code = 1' <<<"${statements}")" '
    .verdict == "fail" and .symptoms == [{name: "statement-refused", hostname: "shop", kind: "claim"}]'

# --- Whether the held node caught up at once -------------------------------------------------------

# A node log as Docker keeps it, colours included: one line for every REVISION@SECOND, between lines
# that name no installation.
node_log() {
    local file="$1"
    shift
    local installation
    for installation in "$@"; do
        printf '\033[2m2026-01-01T00:00:%s.250999Z\033[0m \033[32m INFO\033[0m \033[2mnervix_server::application::runtime_admission\033[0m\033[2m:\033[0m published the registry view of an admitted revision \033[3mrevision\033[0m\033[2m=\033[0m%s \033[3mdomains\033[0m\033[2m=\033[0m5\n' \
            "${installation#*@}" "${installation%@*}"
        printf '  [RELAY:RELAY:chaos_handover_records]\n\n domain="chaos_handover_orders" revision=999 node_count=7\n'
    done >"${case_dir}/${file}"
}
second_ms="$(jq -n '"2026-01-01T00:00:00Z" | fromdateiso8601 * 1000')"
jq -nc --argjson start "${second_ms}" '
    {hostname: "shop", kind: "release", requested_ms: ($start + 10000), answered_ms: ($start + 11000), exit_code: 0},
    {hostname: "depot", kind: "release", requested_ms: ($start + 11000), answered_ms: ($start + 12000), exit_code: 0},
    {hostname: "shop", kind: "claim", requested_ms: ($start + 15000), answered_ms: ($start + 16000), exit_code: 0},
    {hostname: "depot", kind: "claim", requested_ms: ($start + 17000), answered_ms: ($start + 18000), exit_code: 0}' \
    >"${case_dir}/statements.ndjson"
node_log node-nervix-1.log 140@05 157@10 168@11 172@15 175@17 180@25
node_log node-nervix-3.log 140@05 175@25 180@26
hostname_handover_read_catch_up "${case_dir}" || fail 'the installations of the held node could not be read'
jq -e --argjson start "${second_ms}" '
    . == {claimed_revision: 175, held: [{at_ms: ($start + 25250), revision: 175}, {at_ms: ($start + 26250), revision: 180}]}' \
    "${case_dir}/catch-up.json" >/dev/null || fail "the catch-up was misread: $(cat "${case_dir}/catch-up.json")"
hostname_handover_caught_up_at_once "${case_dir}" || fail 'a node that installed every change at once did not count'
for held in '168@25 175@26' '172@25 175@26' '140@05'; do
    # shellcheck disable=SC2086
    node_log node-nervix-3.log ${held}
    hostname_handover_read_catch_up "${case_dir}" || fail "the installations ${held} could not be read"
    ! hostname_handover_caught_up_at_once "${case_dir}" || fail "a node that installed ${held} counted as catching up at once"
done
node_log node-nervix-1.log 140@05 157@10
node_log node-nervix-3.log 175@25
hostname_handover_read_catch_up "${case_dir}" || fail 'the installations without a claim could not be read'
! hostname_handover_caught_up_at_once "${case_dir}" || fail 'a claim no log shows counted'

# --- Whether the run exercised the catch-up --------------------------------------------------------

status_of() {
    printf '{"last_applied": %d}\n' "$2" >"${case_dir}/status/$1.json"
}
# The scenario counts routes over its own plan; here one hostname has the four routes of the ledger.
# shellcheck disable=SC2034
hostname_handover_names=(shop)
# shellcheck disable=SC2034
node_hosts=(n1 n3)
jq -nc '[{host: "shop", path: "/shared"}, {host: "shop", path: "/given"}, {host: "shop", path: "/claimed"},
         {host: "alias", path: "/shared"}]' >"${case_dir}/routes-held.json"
exercised_verdict() {
    expect_verdict 'the verdict of an exercised run' "$1" "${statements}" "$2"
    cp "${tmp_dir}/verdict.json" "${case_dir}/verdict.json"
}
status_of lost 500
status_of held-behind 498
status_of leader-claimed 520
exercised_verdict "${clean}" '.verdict == "pass"'
hostname_handover_exercised "${case_dir}" || fail 'a node that caught up on both changes under posts did not count'
status_of held-behind 501
! hostname_handover_exercised "${case_dir}" || fail 'a node that already had the first release counted as behind'
status_of held-behind 498
status_of leader-claimed 500
! hostname_handover_exercised "${case_dir}" || fail 'a run whose leader committed nothing counted'
status_of leader-claimed 520
exercised_verdict "$(with '[[7,0,1,200,["orders"]]]')" '.verdict == "fail"'
! hostname_handover_exercised "${case_dir}" || fail 'a connected node not asked on every route of the gap counted'
exercised_verdict "$(with '[[1,270,271,200,["orders"]], [17,3000,3001,200,["billing"]]]' | jq -c 'map(select(.[0] != 9))')" 'true'
! hostname_handover_exercised "${case_dir}" || fail 'a route asked only long after the switch counted'
# No refused post and too wide a window: a gap no post met could hide in it.
exercised_verdict "$(jq -c 'map(if .[0] >= 9 and .[0] <= 12 then .[1] += 600 | .[2] += 600 else . end)' <<<"${clean}")" \
    '.verdict == "pass" and .switches[0].window_ms > 500'
! hostname_handover_exercised "${case_dir}" || fail 'a window wide enough to hide a gap counted'

printf 'hostname-handover self-test passed\n'
