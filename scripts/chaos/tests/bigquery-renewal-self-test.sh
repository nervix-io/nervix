#!/usr/bin/env bash
set -euo pipefail

# Self-test of the bigquery-renewal scenario: its option checks, the certificate and the deployment
# that lead Google's names to the run, what it reads from its ledgers while the run goes on, its search
# for tokens, and its verdict over synthetic evidence. The identity services and the client of the
# tables run in test_google_identity.py. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(cd "${chaos_dir}/../.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'bigquery-renewal self-test failed: %s\n' "$*" >&2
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

grep -Fq 'bigquery-renewal' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits bigquery-renewal'
expect_setup_rejection 'bigquery-renewal moves its emitters between nodes' 'bigquery-renewal requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario bigquery-renewal --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'bigquery-renewal names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario bigquery-renewal --image fixture \
    --expect-failure missing-rows,lost-records

PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${repo_root}" \
    python3 -B -m unittest "${chaos_dir}/tests/test_google_identity.py" >"${tmp_dir}/identity.log" 2>&1 \
    || fail "the identity services or the client of the tables: $(cat "${tmp_dir}/identity.log")"

# --- Google's names ------------------------------------------------------------------------------

artifact_dir="${tmp_dir}/run"
mkdir -p "${artifact_dir}/tls" "${artifact_dir}/results"
# shellcheck source=../fixtures/bigquery.sh
source "${chaos_dir}/fixtures/bigquery.sh"
prepare_bigquery_fixture "${artifact_dir}/tls"
prepare_google_identity "${artifact_dir}/tls"
for name in iamcredentials.googleapis.com bigquery.googleapis.com bigquerystorage.googleapis.com; do
    openssl verify -x509_strict -purpose sslserver -verify_hostname "${name}" \
        -CAfile "${CHAOS_BIGQUERY_TLS_DIR}/ca.pem" "${CHAOS_BIGQUERY_TLS_DIR}/google.pem" \
        >"${tmp_dir}/verify.log" 2>&1 \
        || fail "the run's certificate does not prove ${name}: $(cat "${tmp_dir}/verify.log")"
done
[[ ! -e "${CHAOS_BIGQUERY_TLS_DIR}/ca-key.pem" ]] || fail 'the key of the authority is kept'
[[ "$(stat -c %a "${CHAOS_BIGQUERY_TLS_DIR}/ca.pem" "${CHAOS_BIGQUERY_TLS_DIR}/google-key.pem" \
    "${CHAOS_GOOGLE_DIR}/mark" | tr '\n' ' ')" == '644 600 600 ' ]] \
    || fail 'a node cannot read the authority, or a secret of the run is readable for other users'

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    CHAOS_BIGQUERY_FILES="${CHAOS_BIGQUERY_FILES}" CHAOS_BIGQUERY_TLS_DIR="${CHAOS_BIGQUERY_TLS_DIR}" \
    CHAOS_BIGQUERY_EMULATOR_IMAGE=emulator CHAOS_BIGQUERY_PROXY_IMAGE=proxy CHAOS_GRPC_CLIENT_IMAGE=grpc-client \
    CHAOS_GOOGLE_DIR="${CHAOS_GOOGLE_DIR}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.bigquery.yaml" \
    -f "${chaos_dir}/compose.bigquery-renewal.yaml" --profile tools --profile three-node --profile rolling \
    --profile bigquery --profile bigquery-renewal config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the overlay does not render'
jq -e '
    .services as $services
    | all("nervix-1", "nervix-2", "nervix-3"; $services[.]
          | .environment.SSL_CERT_FILE == "/opt/chaos/google-ca.pem"
            and (.environment | has("NERVIX_NODE_ID"))
            and any(.volumes[]; .target == "/etc/nervix/interconnect/ca.pem")
            and any(.volumes[]; .target == "/opt/chaos/google-ca.pem" and .read_only))
    and ($services["google-identity"].networks.chaos.aliases
         == ["metadata.google.internal", "iamcredentials.googleapis.com"])
    and ($services["google-bigquery"].networks.chaos.aliases
         == ["bigquery.googleapis.com", "bigquerystorage.googleapis.com"])
    and ($services["bigquery-tables"].networks | keys == ["bigquery-private"])
    and all($services["google-identity", "google-bigquery", "bigquery-tables"];
            .ports == null and .labels["io.nervix.chaos.run"] == "self-test"
            and all(.volumes[]; .read_only))
' "${tmp_dir}/deployment.json" >/dev/null || fail "the deployment does not lead Google's names to the run"

# --- The scenario's own functions ----------------------------------------------------------------

run_id=run
scenario=bigquery-renewal
script_dir="${chaos_dir}"
node_hosts=(nervix-1 nervix-2 nervix-3)
CHAOS_NODE_1_ADDRESS=10.213.7.11
CHAOS_NODE_2_ADDRESS=10.213.7.12
CHAOS_NODE_3_ADDRESS=10.213.7.13
# shellcheck source=../bigquery-renewal-scenario.sh
source "${chaos_dir}/bigquery-renewal-scenario.sh"
case_dir="${artifact_dir}/bigquery-renewal"
mkdir -p "${case_dir}"

# A container's log, which nginx begins with lines of its own.
owned_service_container() {
    printf '%s\n' "$1"
}
run_bounded() {
    [[ "$2 $3" == 'docker logs' ]] || return 9
    cat "${tmp_dir}/$4.log"
}
cat >"${tmp_dir}/google-identity.log" <<'LEDGER'
/docker-entrypoint.sh: ready for start up
{"kind": "account_token", "at_ms": 1000, "machine": "10.213.7.12", "token": 2, "machine_token": 1, "left": 240}
{"kind": "account_token", "at_ms": 16000, "machine": "10.213.7.12", "token": 3, "machine_token": 1, "left": 240}
{"kind": "refused", "at_ms": 31000, "machine": "10.213.7.12", "reason": "unavailable"}
LEDGER
bigquery_renewal_signed_in nervix-2 2 0 || fail 'two sign-ins of a node do not count as two'
! bigquery_renewal_signed_in nervix-2 2 2000 || fail 'a sign-in from before the moment counts'
! bigquery_renewal_signed_in nervix-3 1 0 || fail 'the sign-in of another node counts'
bigquery_renewal_refused unavailable 1 || fail 'a refusal by the unavailable service does not count'
! bigquery_renewal_refused denied 1 || fail 'a refusal for another reason counts'

printf '%s\n' '{"kind": "post", "sequence": 1, "status": 200}' '{"kind": "post", "sequence": 2, "status": 503}' \
    >"${case_dir}/posts.ndjson"
printf '{"kind": "post", "sequ' >>"${case_dir}/posts.ndjson"
[[ "$(bigquery_renewal_answered "${case_dir}/posts.ndjson")" == 1 ]] \
    || fail 'the answered posts of a ledger whose last line is on its way are not counted'

run_cli() {
    [[ "$1" == chaos_bigquery ]] || return 9
    printf 'owner: node-2\nstatus: ERROR\nmisconfigured: access to service account '\''%s'\'' was refused: this machine\n' \
        "${bigquery_renewal_account}"
}
bigquery_renewal_described "${case_dir}" denied 'owner: node-[12]$' \
    "misconfigured: access to service account '${bigquery_renewal_account}' was refused" \
    || fail 'a description that names the withdrawn permission does not count'
! bigquery_renewal_described "${case_dir}" placed 'owner: node-3$' || fail 'an emitter on another node counts as placed'
! bigquery_renewal_described "${case_dir}" ready 'status: OK$' || fail 'an emitter that is not ready counts as ready'

[[ "$(bigquery_renewal_marked_files "${CHAOS_GOOGLE_DIR}/mark" "${case_dir}" | jq -c .)" == '[]' ]] \
    || fail 'evidence without a token is reported'
mkdir "${case_dir}/node-logs"
printf 'the token ya29.%s.7 was refused\n' "$(<"${CHAOS_GOOGLE_DIR}/mark")" >"${case_dir}/node-logs/nervix-2.log"
[[ "$(bigquery_renewal_marked_files "${CHAOS_GOOGLE_DIR}/mark" "${case_dir}" | jq -c .)" == '["node-logs/nervix-2.log"]' ]] \
    || fail 'a token in the log of a node is not found'

# --- The verdict ---------------------------------------------------------------------------------

# Judges the evidence of a clean run after CHANGE, a jq program over it, and prints the verdict.
judge() {
    jq -nc '
        {input: [range(1; 9) | {sequence: ., reading: (. * 2)}],
         posts: ([range(1; 5) | {kind: "post", sequence: ., status: 200}]
                 + [{kind: "posts_finished", worker: 0, posted: 4}]),
         rows: {Readings: [range(1; 5) | {sequence: ., reading: (. * 2)}],
                Archive: [range(1; 5) | {sequence: ., reading: (. * 2)}]},
         identity: [{kind: "listening"},
                    {kind: "machine_token", machine: "a", token: 1, at_ms: 0},
                    {kind: "account_token", machine: "a", token: 2, machine_token: 1, at_ms: 1000},
                    {kind: "refused", machine: "a", reason: "unavailable", at_ms: 9000},
                    {kind: "account_token", machine: "a", token: 3, machine_token: 1, at_ms: 16000},
                    {kind: "account_token", machine: "b", token: 4, machine_token: 1, at_ms: 17000}],
         requests: [{path: "/bigquery/v2/projects/p", token: "2", token_left: "239.5", seconds: 0.02},
                    {path: "/google.BigQueryWrite/AppendRows", token: "2", token_left: "239.1", seconds: 15.5}],
         leaks: []}' | jq -c "$1" >"${tmp_dir}/evidence.json"
    jq -n \
        --argjson input "$(jq .input "${tmp_dir}/evidence.json")" \
        --argjson posts "$(jq .posts "${tmp_dir}/evidence.json")" \
        --argjson rows "$(jq .rows "${tmp_dir}/evidence.json")" \
        --argjson identity "$(jq .identity "${tmp_dir}/evidence.json")" \
        --argjson requests "$(jq .requests "${tmp_dir}/evidence.json")" \
        --argjson leaks "$(jq .leaks "${tmp_dir}/evidence.json")" \
        --argjson seconds 10 -f "${chaos_dir}/verify-bigquery-renewal.jq"
}

judge . | jq -e '. == {verdict: "passed", symptoms: [], accepted: 4, stored: {Archive: 4, Readings: 4},
                       sign_ins: {a: 2, b: 1}, machine_tokens: 1, streams: 1, refused_sign_ins: {unavailable: 1}}' \
    >/dev/null || fail 'the evidence of a clean run does not pass'

expect_symptom() {
    local symptoms="$1"
    local change="$2"
    judge "${change}" | jq -e --argjson symptoms "${symptoms}" '
        .verdict == "failed" and (.symptoms | map({name} + (if .table then {table} else {} end)
                                                  + (if .node then {node} else {} end))) == $symptoms
    ' >/dev/null || fail "the verdict of '${change}' is not ${symptoms}"
}
expect_symptom '[{"name": "failed-answers"}, {"name": "unexpected-rows", "table": "Archive"}]' \
    '.posts[3].status = 503 | .rows.Readings |= .[:3]'
expect_symptom '[{"name": "missing-rows", "table": "Archive"}]' '.rows.Archive |= .[1:]'
expect_symptom '[{"name": "duplicate-rows", "table": "Readings"}]' '.rows.Readings += [.rows.Readings[0]]'
expect_symptom '[{"name": "changed-rows", "table": "Readings"}]' '.rows.Readings[2].reading = 1'
expect_symptom '[{"name": "unexpected-rows", "table": "Archive"}]' '.rows.Archive += [{sequence: 7, reading: 14}]'
expect_symptom '[{"name": "misdirected-tokens"}]' '.identity += [{kind: "violation", machine: "a", what: "x"}]'
expect_symptom '[{"name": "refused-tokens"}]' '.identity += [{kind: "expired", machine: "a", token: 2}]'
expect_symptom '[{"name": "overdue-streams"}]' '.requests[1].seconds = 240'
expect_symptom '[{"name": "crowded-sign-ins", "node": "a"}]' \
    '.identity += [{kind: "account_token", machine: "a", token: 5, machine_token: 1, at_ms: 16200}]'
expect_symptom '[{"name": "leaked-tokens"}]' '.leaks = ["node-logs/nervix-1.log"]'

printf 'bigquery-renewal self-test passed\n'
