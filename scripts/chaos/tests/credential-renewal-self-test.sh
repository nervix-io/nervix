#!/usr/bin/env bash
set -euo pipefail

# Self-test of the credential-renewal scenario without Docker or a product image: its option rules;
# the in-place replacement of a mounted file and the certificate digest it compares (credential-files.sh);
# certificate-probe.py against local TLS 1.3 servers that ask for a client certificate the probe never
# presents, as a node's interconnect listener does; and verify-credential-renewal.sh on fixture
# evidence that passes and on evidence that names each symptom it judges, with the strict delivery
# verdict's symptoms beside them, and on evidence it cannot judge. The logs below are written the way
# the packaged server writes them.

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chaos_dir="$(cd "${script_dir}/.." && pwd)"
# shellcheck source=../require-jq.sh
source "${chaos_dir}/require-jq.sh"
# shellcheck source=../credential-files.sh
source "${chaos_dir}/credential-files.sh"

fail() {
    printf 'credential-renewal self-test failed: %s\n' "$*" >&2
    exit 1
}

chaos_jq_supported || fail "the chaos scripts need jq 1.8 or later, not $(chaos_jq_found)"
for command_name in openssl python3 timeout stat; do
    command -v "${command_name}" >/dev/null 2>&1 || fail "required command is unavailable: ${command_name}"
done

verifier="${chaos_dir}/verify-credential-renewal.sh"
probe="${chaos_dir}/certificate-probe.py"
tmp_dir="$(mktemp -d)"
server_pids=()
self_test_cleanup() {
    local pid
    for pid in ${server_pids[@]+"${server_pids[@]}"}; do
        kill "${pid}" 2>/dev/null || true
    done
    rm -rf "${tmp_dir}"
}
trap self_test_cleanup EXIT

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

grep -Eq '^credential-renewal ' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'the scenario list omits credential-renewal'
expect_setup_rejection 'credential-renewal runs on three nodes' 'credential-renewal requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario credential-renewal --image fixture --nodes 1
expect_setup_rejection 'credential-renewal takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario credential-renewal --image fixture --fault owner-crash
expect_setup_rejection 'credential-renewal holds no outage' '--outage-seconds is for crash' \
    "${chaos_dir}/run-baseline.sh" --scenario credential-renewal --image fixture --outage-seconds 8
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'credential-renewal names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario credential-renewal --image fixture \
    --expect-failure renewal-presented-early,lost-records
"${chaos_dir}/run-baseline.sh" --scenario credential-renewal --help >"${tmp_dir}/help.txt" 2>&1 \
    || fail 'the credential-renewal help did not print'
grep -Fq 'credential-renewal names reload-outcome-missing' <<<"$(tr -s ' \n' ' ' <"${tmp_dir}/help.txt")" \
    || fail 'the credential-renewal help does not list the symptoms an expected failure can name'

# --- Files replaced in place ---------------------------------------------------------------------

# A hard link shares the target's inode, as the single-file mount of a node's container does, so it
# sees what that mount sees.
mount_dir="${tmp_dir}/mount"
mkdir -p "${mount_dir}"
printf 'previous key\n' >"${mount_dir}/node-key.pem"
chmod 0644 "${mount_dir}/node-key.pem"
ln "${mount_dir}/node-key.pem" "${mount_dir}/mounted-view.pem"
printf 'renewed key, longer than the previous one\n' >"${mount_dir}/renewed-key.pem"
inode="$(stat -c %i "${mount_dir}/node-key.pem")"
credential_file_replace "${mount_dir}/renewed-key.pem" "${mount_dir}/node-key.pem" "${mount_dir}/files.ndjson" \
    || fail 'an existing file was not replaced in place'
[[ "$(stat -c %i "${mount_dir}/node-key.pem")" == "${inode}" ]] || fail 'the replacement changed the inode'
[[ "$(stat -c %a "${mount_dir}/node-key.pem")" == 644 ]] || fail 'the replacement changed the mode'
[[ "$(cat "${mount_dir}/mounted-view.pem")" == 'renewed key, longer than the previous one' ]] \
    || fail 'the view that follows the inode does not see the replacement'
jq -e -s --argjson inode "${inode}" 'length == 1 and .[0].inode_before == $inode and .[0].inode_after == $inode
    and .[0].in_place and .[0].holds_source and .[0].bytes == 42' "${mount_dir}/files.ndjson" >/dev/null \
    || fail "the replacement record is wrong: $(cat "${mount_dir}/files.ndjson")"
printf 'shorter\n' >"${mount_dir}/shorter.pem"
credential_file_replace "${mount_dir}/shorter.pem" "${mount_dir}/node-key.pem" "${mount_dir}/files.ndjson" \
    || fail 'a shorter replacement was refused'
[[ "$(cat "${mount_dir}/mounted-view.pem")" == shorter ]] || fail 'a shorter replacement left bytes of the previous file'
# The control: a rename puts a new inode under the name, and the view keeps the previous content.
printf 'renamed\n' >"${mount_dir}/renamed.pem"
mv "${mount_dir}/renamed.pem" "${mount_dir}/node-key.pem"
[[ "$(cat "${mount_dir}/mounted-view.pem")" == shorter ]] || fail 'the control lost what a rename leaves behind'
if credential_file_replace "${mount_dir}/shorter.pem" "${mount_dir}/absent.pem" "${mount_dir}/refused.ndjson" 2>/dev/null; then
    fail 'a replacement of a file that does not exist was accepted'
fi
[[ ! -e "${mount_dir}/absent.pem" && ! -e "${mount_dir}/refused.ndjson" ]] \
    || fail 'a refused replacement created a file'
ln -s "${mount_dir}/node-key.pem" "${mount_dir}/link.pem"
if credential_file_replace "${mount_dir}/shorter.pem" "${mount_dir}/link.pem" "${mount_dir}/refused.ndjson" 2>/dev/null; then
    fail 'a replacement through a symbolic link was accepted'
fi
if credential_certificate_sha256 "${mount_dir}/shorter.pem" >/dev/null 2>&1; then
    fail 'a file without a certificate was given a digest'
fi

# --- The probe -----------------------------------------------------------------------------------

# An authority, the certificate a node was started with and its renewal from the same authority with
# the same identity, and one that names another host.
pki="${tmp_dir}/pki"
mkdir -p "${pki}"
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 1 -subj '/CN=credential-renewal-self-test' \
    -keyout "${pki}/ca-key.pem" -out "${pki}/ca.pem" >"${pki}/openssl.txt" 2>&1
issue() {
    local stem="$1"
    local name="$2"
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:%s,URI:nervix://cluster/self-test/node/node-2\n' \
        "${name}" >"${pki}/${stem}.ext"
    openssl req -newkey rsa:2048 -sha256 -nodes -subj "/CN=${name}" \
        -keyout "${pki}/${stem}-key.pem" -out "${pki}/${stem}.csr" >>"${pki}/openssl.txt" 2>&1
    openssl x509 -req -sha256 -days 1 -in "${pki}/${stem}.csr" -CA "${pki}/ca.pem" -CAkey "${pki}/ca-key.pem" \
        -CAcreateserial -extfile "${pki}/${stem}.ext" -out "${pki}/${stem}.pem" >>"${pki}/openssl.txt" 2>&1
}
issue issued localhost
issue renewed localhost
issue elsewhere elsewhere.example
issued_sha256="$(credential_certificate_sha256 "${pki}/issued.pem")" || fail 'the issued certificate has no digest'
renewed_sha256="$(credential_certificate_sha256 "${pki}/renewed.pem")" || fail 'the renewed certificate has no digest'
[[ "${issued_sha256}" != "${renewed_sha256}" ]] || fail 'a renewal from the same authority has the same digest'

# start_server NAME STEM PROTOCOL: a TLS server presenting STEM's certificate over PROTOCOL that asks
# for a client certificate and refuses a connection without one, as an interconnect listener does.
# Sets server_port.
start_server() {
    local name="$1"
    local stem="$2"
    local protocol="$3"
    local log="${tmp_dir}/server-${name}.log"
    : >"${log}"
    timeout 60 openssl s_server -www -accept 127.0.0.1:0 -naccept 1 "${protocol}" -Verify 1 \
        -CAfile "${pki}/ca.pem" -cert "${pki}/${stem}.pem" -key "${pki}/${stem}-key.pem" \
        >"${log}" 2>&1 </dev/null &
    server_pids+=("$!")
    server_port=""
    for _ in $(seq 1 100); do
        server_port="$(sed -n 's/^ACCEPT 127\.0\.0\.1:\([0-9][0-9]*\)$/\1/p' "${log}")"
        [[ -n "${server_port}" ]] && return 0
        sleep 0.1
    done
    fail "the ${name} server did not start: $(cat "${log}")"
}

run_probe() {
    local output="$1"
    shift
    timeout 30 python3 -I "${probe}" --ca "${pki}/ca.pem" --timeout 5 "$@" >"${output}" 2>"${output}.stderr"
}

expect_presented() {
    local case_name="$1"
    local stem="$2"
    local expected="$3"
    local status=0
    start_server "${case_name}" "${stem}" -tls1_3
    local before_ms
    before_ms="$(($(date +%s%N) / 1000000))"
    run_probe "${tmp_dir}/probe-${case_name}.json" --port "${server_port}" localhost || status=$?
    [[ "${status}" -eq 0 ]] \
        || fail "the ${case_name} probe exited ${status}: $(cat "${tmp_dir}/probe-${case_name}.json" "${tmp_dir}/probe-${case_name}.json.stderr")"
    jq -e --arg expected "${expected}" --argjson before "${before_ms}" '
        .client.version == "TLSv1.3" and (.targets | length == 1)
        and .targets[0].outcome == "presented" and .targets[0].sha256 == $expected
        and .targets[0].version == "TLSv1.3" and .targets[0].host == "localhost"
        and .targets[0].presented_at_ms >= $before' "${tmp_dir}/probe-${case_name}.json" >/dev/null \
        || fail "the ${case_name} probe did not name the presented certificate: $(cat "${tmp_dir}/probe-${case_name}.json")"
}

expect_failed() {
    local case_name="$1"
    local error_prefix="$2"
    shift 2
    local status=0
    run_probe "${tmp_dir}/probe-${case_name}.json" "$@" || status=$?
    [[ "${status}" -eq 1 ]] || fail "the ${case_name} probe exited ${status}, expected 1"
    jq -e --arg prefix "${error_prefix}" '.targets[0].outcome == "failed" and (.targets[0] | has("sha256") | not)
        and (.targets[0].error | startswith($prefix))' "${tmp_dir}/probe-${case_name}.json" >/dev/null \
        || fail "the ${case_name} probe was not a failed target: $(cat "${tmp_dir}/probe-${case_name}.json")"
}

# The probe reads the certificate of a listener that asks for a client certificate it never
# presents, and tells a renewal from the certificate it replaced by the same digest the controller
# computes from the file.
expect_presented issued issued "${issued_sha256}"
expect_presented renewed renewed "${renewed_sha256}"
grep -Fq 'peer did not return a certificate' "${tmp_dir}/server-issued.log" \
    || fail 'the server did not ask the probe for the client certificate it never presents'

start_server wrong-name elsewhere -tls1_3
expect_failed wrong-name 'certificate verification' --port "${server_port}" localhost
start_server tls12 issued -tls1_2
expect_failed tls12 '' --port "${server_port}" localhost
closed_port="$(python3 -I -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
expect_failed closed 'ConnectionRefusedError' --port "${closed_port}" localhost
status=0
timeout 30 python3 -I "${probe}" --ca "${tmp_dir}/absent-ca.pem" --port 9 localhost \
    >"${tmp_dir}/no-ca.json" 2>"${tmp_dir}/no-ca.stderr" || status=$?
[[ "${status}" -eq 2 && ! -s "${tmp_dir}/no-ca.json" ]] || fail "a probe without its authority exited ${status}, expected 2"

# --- The verdict ---------------------------------------------------------------------------------

digest() {
    printf "${1}%.0s" {1..64}
}
issued_1="$(digest 1)"
issued_2="$(digest 2)"
issued_3="$(digest 3)"
renewed_2="$(digest a)"
renewed_3="$(digest b)"
other="$(digest f)"

probe_document() {
    local host="$1"
    local sha256="$2"
    local presented_at_ms="${3:-100000}"
    if [[ "${sha256}" == failed ]]; then
        jq -nc --arg host "${host}" '{client: {openssl: "OpenSSL 3.5.9", version: "TLSv1.3", offer: "default"},
            targets: [{host: $host, port: 47395, outcome: "failed", reason: "UNEXPECTED_EOF_WHILE_READING",
                       error: "EOF occurred in violation of protocol", elapsed_ms: 3}]}'
        return 0
    fi
    jq -nc --arg host "${host}" --arg sha256 "${sha256}" --argjson at "${presented_at_ms}" '
        {client: {openssl: "OpenSSL 3.5.9", version: "TLSv1.3", offer: "default"},
         targets: [{host: $host, port: 47395, outcome: "presented", sha256: $sha256, serial: "01",
                    not_before: "Dec 18 00:00:00 2026 GMT", not_after: "Dec 20 00:00:00 2026 GMT",
                    version: "TLSv1.3", cipher: "TLS_AES_256_GCM_SHA384", presented_at_ms: $at,
                    elapsed_ms: 4}]}'
}

receipt_line() {
    printf '2026-12-18T10:00:%02d.000100Z  INFO nervix::application::process_signals: file reload signal received; reloading the node'"'"'s files signal=SIGHUP\n' "$1"
}
no_change_line() {
    printf '2026-12-18T10:00:%02d.000200Z  INFO nervix::application::node_file_reload: node file reload found no change node_id=%s\n' "$1" "$2"
}
applied_line() {
    printf '2026-12-18T10:00:%02d.000200Z  INFO nervix::application::node_file_reload: node file reload applied node_id=%s changed=%s\n' "$1" "$2" "$3"
}
refused_line() {
    printf '2026-12-18T10:00:%02d.000200Z  WARN nervix::application::node_file_reload: node file reload refused; the node keeps every file it had node_id=%s refused=%s\n' "$1" "$2" "$3"
}
unrelated_line() {
    printf '2026-12-18T10:00:%02d.000300Z  INFO nervix::runtime: relay delivery resumed relay="chaos_records" node_id=%s\n' "$1" "$2"
}
mismatch_cause="interconnect credentials: the interconnect files do not form this node's credentials: the private key does not match the node certificate"

# step DIR ORDINAL NAME HOST EXPECT PREVIOUS RENEWED WRITTEN_MS HOLD_MS OUTPUT_ADVANCED
step() {
    mkdir -p "$1"
    jq -n --argjson ordinal "$2" --arg name "$3" --arg host "$4" --arg expect "$5" --arg previous "$6" \
        --arg renewed "$7" --argjson written_ms "${8:-null}" --argjson hold_ms "${9:-null}" \
        --argjson output_advanced "${10:-null}" '
        {ordinal: $ordinal, name: $name, host: $host, node: ("node-" + ($host | ltrimstr("nervix-"))),
         expect: $expect, previous_sha256: $previous,
         renewed_sha256: (if $renewed == "" then null else $renewed end),
         written_ms: $written_ms, hold_ms: $hold_ms,
         signal: {host: $host, container: ("container-" + $host), signal: "SIGHUP", sent_ms: 107000, docker_exit: 0},
         outcome_logged_ms: 107200, output_advanced: $output_advanced}' >"$1/step.json"
}

# Writes the evidence of a run that passes into DIRECTORY.
passing_evidence() {
    local base="$1"
    local dir="${base}/steps/1-unchanged-nervix-1"
    step "${dir}" 1 unchanged nervix-1 unchanged "${issued_1}" "" "" "" ""
    { unrelated_line 1 node-1; receipt_line 2; no_change_line 2 node-1; } >"${dir}/reload.log"
    probe_document nervix-1 "${issued_1}" >"${dir}/probe-before.json"
    probe_document nervix-1 "${issued_1}" >"${dir}/probe-after.json"

    dir="${base}/steps/2-renewal-nervix-2"
    step "${dir}" 2 renewal nervix-2 applied "${issued_2}" "${renewed_2}" 100000 5000 true
    { receipt_line 10; applied_line 10 node-2 'interconnect credentials'; unrelated_line 11 node-2; } >"${dir}/reload.log"
    unrelated_line 8 node-2 >"${dir}/hold.log"
    probe_document nervix-2 "${issued_2}" >"${dir}/probe-before.json"
    probe_document nervix-2 "${issued_2}" 105200 >"${dir}/probe-held.json"
    probe_document nervix-2 "${renewed_2}" >"${dir}/probe-after.json"

    dir="${base}/steps/3-refusal-nervix-3"
    step "${dir}" 3 refusal nervix-3 refused "${issued_3}" "" "" "" ""
    { receipt_line 20; refused_line 20 node-3 "${mismatch_cause}"; } >"${dir}/reload.log"
    probe_document nervix-3 "${issued_3}" >"${dir}/probe-before.json"
    probe_document nervix-3 "${issued_3}" >"${dir}/probe-after.json"

    dir="${base}/steps/4-correction-nervix-3"
    step "${dir}" 4 correction nervix-3 applied "${issued_3}" "${renewed_3}" 120000 "" true
    { receipt_line 30; applied_line 30 node-3 'interconnect credentials'; } >"${dir}/reload.log"
    probe_document nervix-3 "${renewed_3}" >"${dir}/probe-after.json"

    jq -n '[range(1; 4) as $n
            | {Id: ("container-nervix-\($n)"), Name: "/nervix-chaos-run-nervix-\($n)-1", RestartCount: 0,
               State: {Running: true, Paused: false, StartedAt: "2026-12-18T09:5\($n):00.000000000Z"},
               Config: {Labels: {"com.docker.compose.service": "nervix-\($n)", "io.nervix.chaos.role": "node"}}}]' \
        >"${base}/nodes-before.json"
    cp "${base}/nodes-before.json" "${base}/nodes-after.json"
    local container
    for container in container-nervix-1 container-nervix-2 container-nervix-3 container-nervix-3; do
        jq -nc --arg id "${container}" '{status: "kill", id: $id, Type: "container", Action: "kill",
            Actor: {ID: $id, Attributes: {name: ($id | ltrimstr("container-")), signal: "1",
                                          "io.nervix.chaos.role": "node"}},
            scope: "local", time: 107, timeNano: 107000000000}'
    done >"${base}/node-events.ndjson"
    jq -n '{leader: "node-1", follower: "node-2", ingestor_owner: "node-1", relay_owner: "node-2",
            emitter_owner: "node-3", settled: true, term: "3"}' >"${base}/roles-before.json"
    cp "${base}/roles-before.json" "${base}/roles-after.json"
}

passing="${tmp_dir}/passing"
passing_evidence "${passing}"
case_number=0

# fresh: a copy of the passing evidence, in case_dir, for one case to change.
fresh() {
    case_number=$((case_number + 1))
    case_dir="${tmp_dir}/case-${case_number}"
    cp -R "${passing}" "${case_dir}"
}

judge() {
    local base="$1"
    shift
    local step_args=()
    local dir
    for dir in "${base}"/steps/*/; do
        step_args+=(--step "${dir%/}")
    done
    "${verifier}" verdict "${step_args[@]}" --nodes-before "${base}/nodes-before.json" \
        --nodes-after "${base}/nodes-after.json" --node-events "${base}/node-events.ndjson" \
        --roles-before "${base}/roles-before.json" --roles-after "${base}/roles-after.json" \
        "$@" --result "${base}/verdict.json"
}

# expect_symptoms CASE BASE SYMPTOMS_JSON [VERDICT_OPTION...]: the verdict over BASE names exactly
# SYMPTOMS_JSON, in order, and exits 1 for them, or 0 when it names none.
expect_symptoms() {
    local case_name="$1"
    local base="$2"
    local expected="$3"
    shift 3
    local status=0 expected_status=1
    if [[ "${expected}" == '[]' ]]; then
        expected_status=0
    fi
    judge "${base}" "$@" >"${base}/verdict.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected_status}" ]] \
        || fail "${case_name} returned ${status}, expected ${expected_status}: $(cat "${base}/verdict.out")"
    jq -e --argjson expected "${expected}" '[.symptoms[].name] == $expected' "${base}/verdict.json" >/dev/null \
        || fail "${case_name} named $(jq -c '[.symptoms[].name]' "${base}/verdict.json"), not ${expected}"
}

expect_invalid() {
    local case_name="$1"
    local base="$2"
    local message="$3"
    shift 3
    local status=0
    judge "${base}" "$@" >"${base}/verdict.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected evidence that cannot be judged 2"
    grep -Fq -- "${message}" "${base}/verdict.out" \
        || fail "${case_name} did not say '${message}': $(cat "${base}/verdict.out")"
    jq -e '.verdict == "invalid"' "${base}/verdict.json" >/dev/null || fail "${case_name} left no invalid verdict"
}

expect_symptoms 'a passing run' "${passing}" '[]'
jq -e --arg renewed "${renewed_2}" '.verdict == "pass" and .delivery == null and (.steps | length == 4)
    and .steps[1].outcome == "applied" and .steps[1].presented_after_sha256 == $renewed
    and .steps[1].held_sha256 != null and .steps[1].hold_log_reload_lines == 0
    and .steps[2].outcome == "refused" and .cluster.settled_after
    and .cluster.restarted == [] and .cluster.unplanned_events == []' "${passing}/verdict.json" >/dev/null \
    || fail "a passing run did not record its steps and cluster: $(jq -c '.' "${passing}/verdict.json")"

# Each symptom, from the evidence of one way a run can show it.
fresh
grep -v 'node file reload' "${passing}/steps/2-renewal-nervix-2/reload.log" >"${case_dir}/steps/2-renewal-nervix-2/reload.log"
expect_symptoms 'a renewal without an outcome' "${case_dir}" '["reload-outcome-missing"]'
fresh
: >"${case_dir}/steps/1-unchanged-nervix-1/reload.log"
expect_symptoms 'a signal the node never logged' "${case_dir}" '["reload-outcome-missing"]'
fresh
no_change_line 3 node-1 >>"${case_dir}/steps/1-unchanged-nervix-1/reload.log"
expect_symptoms 'a reload logged twice' "${case_dir}" '["reload-outcome-repeated"]'
fresh
receipt_line 21 >>"${case_dir}/steps/3-refusal-nervix-3/reload.log"
expect_symptoms 'a signal received twice' "${case_dir}" '["reload-outcome-repeated"]'
fresh
{ receipt_line 2; applied_line 2 node-1 'name resolution'; } >"${case_dir}/steps/1-unchanged-nervix-1/reload.log"
expect_symptoms 'unchanged files applied as a change' "${case_dir}" '["unchanged-reload-changed"]'
fresh
{ receipt_line 2; refused_line 2 node-1 'name resolution: the resolver configuration cannot be read'; } \
    >"${case_dir}/steps/1-unchanged-nervix-1/reload.log"
expect_symptoms 'unchanged files refused' "${case_dir}" '["unchanged-reload-changed"]'
fresh
probe_document nervix-1 "${other}" >"${case_dir}/steps/1-unchanged-nervix-1/probe-after.json"
expect_symptoms 'unchanged files presenting another certificate' "${case_dir}" '["unchanged-reload-changed"]'
fresh
probe_document nervix-2 "${renewed_2}" 105200 >"${case_dir}/steps/2-renewal-nervix-2/probe-held.json"
expect_symptoms 'a renewal presented before its signal' "${case_dir}" '["renewal-presented-early"]'
fresh
applied_line 7 node-2 'interconnect credentials' >>"${case_dir}/steps/2-renewal-nervix-2/hold.log"
expect_symptoms 'a renewal applied before its signal' "${case_dir}" '["renewal-presented-early"]'
fresh
{ receipt_line 10; no_change_line 10 node-2; } >"${case_dir}/steps/2-renewal-nervix-2/reload.log"
probe_document nervix-2 "${issued_2}" >"${case_dir}/steps/2-renewal-nervix-2/probe-after.json"
expect_symptoms 'a renewal the node found no change in' "${case_dir}" '["renewal-not-applied", "renewal-not-presented"]'
fresh
{ receipt_line 30; applied_line 30 node-3 'interconnect credentials, name resolution'; } \
    >"${case_dir}/steps/4-correction-nervix-3/reload.log"
expect_symptoms 'a correction that changed more than the credentials' "${case_dir}" '["renewal-not-applied"]'
fresh
{ receipt_line 10; applied_line 10 node-1 'interconnect credentials'; } >"${case_dir}/steps/2-renewal-nervix-2/reload.log"
expect_symptoms 'a renewal applied by another node' "${case_dir}" '["renewal-not-applied"]'
fresh
probe_document nervix-2 "${issued_2}" >"${case_dir}/steps/2-renewal-nervix-2/probe-after.json"
expect_symptoms 'a renewal still presenting the previous certificate' "${case_dir}" '["renewal-not-presented"]'
fresh
probe_document nervix-3 failed >"${case_dir}/steps/4-correction-nervix-3/probe-after.json"
expect_symptoms 'a correction presenting nothing' "${case_dir}" '["renewal-not-presented"]'
fresh
{ receipt_line 20; applied_line 20 node-3 'interconnect credentials'; } >"${case_dir}/steps/3-refusal-nervix-3/reload.log"
expect_symptoms 'a mismatched key applied' "${case_dir}" '["refused-reload-not-reported"]'
fresh
{ receipt_line 20; no_change_line 20 node-3; } >"${case_dir}/steps/3-refusal-nervix-3/reload.log"
expect_symptoms 'a mismatched key unnoticed' "${case_dir}" '["refused-reload-not-reported"]'
fresh
{ receipt_line 20; refused_line 20 node-3 'name resolution: the resolver configuration cannot be read'; } \
    >"${case_dir}/steps/3-refusal-nervix-3/reload.log"
expect_symptoms 'a refusal that does not name the credentials' "${case_dir}" '["refused-reload-not-reported"]'
fresh
probe_document nervix-3 "${other}" >"${case_dir}/steps/3-refusal-nervix-3/probe-after.json"
expect_symptoms 'a refusal that changed the certificate' "${case_dir}" '["refusal-changed-certificate"]'
fresh
probe_document nervix-3 failed >"${case_dir}/steps/3-refusal-nervix-3/probe-after.json"
expect_symptoms 'a refusal after which the listener presents nothing' "${case_dir}" '["refusal-changed-certificate"]'
fresh
jq '.output_advanced = false' "${passing}/steps/4-correction-nervix-3/step.json" \
    >"${case_dir}/steps/4-correction-nervix-3/step.json"
expect_symptoms 'output that stalled after a renewal' "${case_dir}" '["output-stalled"]'
fresh
jq '.[1].State.StartedAt = "2026-12-18T10:00:11.000000000Z"' "${passing}/nodes-before.json" >"${case_dir}/nodes-after.json"
expect_symptoms 'a node that restarted' "${case_dir}" '["node-restarted"]'
fresh
jq '.[0].RestartCount = 1' "${passing}/nodes-before.json" >"${case_dir}/nodes-after.json"
expect_symptoms 'a node that Docker restarted' "${case_dir}" '["node-restarted"]'
fresh
jq '.[2].State.Running = false' "${passing}/nodes-before.json" >"${case_dir}/nodes-after.json"
expect_symptoms 'a node that stopped' "${case_dir}" '["node-restarted"]'
fresh
jq -nc '{status: "die", id: "container-nervix-1", Type: "container", Action: "die",
    Actor: {ID: "container-nervix-1", Attributes: {name: "nervix-1", exitCode: "129"}}, timeNano: 108000000000}' \
    >>"${case_dir}/node-events.ndjson"
expect_symptoms 'a node that the signal ended' "${case_dir}" '["node-restarted"]'
jq -e '.symptoms[0].events == [{container: "container-nervix-1", name: "nervix-1", event: "die:129"}]' \
    "${case_dir}/verdict.json" >/dev/null || fail 'a node that the signal ended was not named with its event'
fresh
jq -n '{settled: false}' >"${case_dir}/roles-after.json"
expect_symptoms 'a cluster that did not settle again' "${case_dir}" '["cluster-not-whole"]'
fresh
jq '.relay_owner = "node-3"' "${passing}/roles-before.json" >"${case_dir}/roles-after.json"
expect_symptoms 'a relay that moved' "${case_dir}" '["ownership-moved"]'
fresh
jq '.term = "4"' "${passing}/roles-before.json" >"${case_dir}/roles-after.json"
expect_symptoms 'an election through the reloads' "${case_dir}" '["leadership-changed"]'
fresh
jq '.leader = "node-2" | .term = "4"' "${passing}/roles-before.json" >"${case_dir}/roles-after.json"
expect_symptoms 'a leader that moved' "${case_dir}" '["leadership-changed"]'
fresh
probe_document nervix-2 "${renewed_2}" 105200 >"${case_dir}/steps/2-renewal-nervix-2/probe-held.json"
jq '.[1].State.StartedAt = "2026-12-18T10:00:11.000000000Z"' "${passing}/nodes-before.json" >"${case_dir}/nodes-after.json"
jq '.term = "5"' "${passing}/roles-before.json" >"${case_dir}/roles-after.json"
expect_symptoms 'several symptoms' "${case_dir}" '["renewal-presented-early", "node-restarted", "leadership-changed"]'

# The strict delivery verdict of the baseline path joins the scenario's own, symptoms and all.
ledger="${tmp_dir}/ledger"
mkdir -p "${ledger}"
jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-baseline.jq" >"${ledger}/accepted.ndjson"
delivery() {
    local name="$1"
    local observed="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --source "baseline=${ledger}/accepted.ndjson" \
        --result "${ledger}/${name}.json" >"${ledger}/${name}.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge the ${name} ledger: $(cat "${ledger}/${name}.txt")"
}
cp "${ledger}/accepted.ndjson" "${ledger}/exact.ndjson"
delivery exact "${ledger}/exact.ndjson"
expect_symptoms 'an exact ledger' "${passing}" '[]' --delivery "${ledger}/exact.json"
jq -e --arg file "${ledger}/exact.json" '.delivery == {verdict: "pass", file: $file}' "${passing}/verdict.json" >/dev/null \
    || fail 'a judged delivery was not recorded beside the verdict'
{ cat "${ledger}/accepted.ndjson"; sed -n '2p;5p' "${ledger}/accepted.ndjson"; } >"${ledger}/replayed.ndjson"
delivery replayed "${ledger}/replayed.ndjson"
expect_symptoms 'records repeated through the renewals' "${passing}" '["duplicate-records"]' \
    --delivery "${ledger}/replayed.json"
sed '3d' "${ledger}/accepted.ndjson" >"${ledger}/lost.ndjson"
delivery lost "${ledger}/lost.ndjson"
expect_symptoms 'a record lost through the renewals' "${passing}" '["missing-records"]' --delivery "${ledger}/lost.json"
jq -c 'if .sequence == 4 then .content = "changed" else . end' "${ledger}/accepted.ndjson" >"${ledger}/changed.ndjson"
delivery changed "${ledger}/changed.ndjson"
expect_symptoms 'a record changed through the renewals' "${passing}" '["changed-records"]' \
    --delivery "${ledger}/changed.json"
{ cat "${ledger}/accepted.ndjson"; jq -nc '{event_id: "never-accepted", branch_name: "alpha", sequence: 99,
    content: "chaos-baseline-payload-99"}'; } >"${ledger}/unexpected.ndjson"
delivery unexpected "${ledger}/unexpected.ndjson"
expect_symptoms 'a record no source accepted' "${passing}" '["unexpected-records"]' \
    --delivery "${ledger}/unexpected.json"
printf '%s\n' '{"verdict": "fail", "symptoms": [{"name": "negative-acknowledgements", "count": 2},
    {"name": "emitter-failures", "count": 1}, {"name": "error-events", "count": 1,
    "distinct": ["[events] runtime ERROR: relay delivery failed"]}]}' >"${ledger}/counters.json"
expect_symptoms 'negative outcomes and error events through the renewals' "${passing}" \
    '["negative-acknowledgements", "emitter-failures", "error-events"]' --delivery "${ledger}/counters.json"
# A strict verdict can name more error events than one argument of a process can hold.
jq -n '{verdict: "fail", symptoms: [{name: "error-events", count: 2000, distinct: [range(2000)
        | "[events] runtime ERROR: processor branch \(.) stopped and answered none of the records it held"]}]}' \
    >"${ledger}/flood.json"
expect_symptoms 'thousands of error events through the renewals' "${passing}" '["error-events"]' \
    --delivery "${ledger}/flood.json"
fresh
jq '.term = "4"' "${passing}/roles-before.json" >"${case_dir}/roles-after.json"
expect_symptoms 'the scenario and delivery symptoms together' "${case_dir}" \
    '["leadership-changed", "missing-records"]' --delivery "${ledger}/lost.json"

# Evidence that cannot be judged.
fresh
jq 'del(.previous_sha256)' "${passing}/steps/1-unchanged-nervix-1/step.json" >"${case_dir}/steps/1-unchanged-nervix-1/step.json"
expect_invalid 'a step record without its previous certificate' "${case_dir}" 'is not a complete step record'
fresh
jq '.renewed_sha256 = null' "${passing}/steps/2-renewal-nervix-2/step.json" >"${case_dir}/steps/2-renewal-nervix-2/step.json"
expect_invalid 'an applied step without its renewal' "${case_dir}" 'is not a complete step record'
fresh
rm "${case_dir}/steps/4-correction-nervix-3/probe-after.json"
expect_invalid 'a step without its last probe' "${case_dir}" 'kept no probe after its reload'
fresh
rm "${case_dir}/steps/2-renewal-nervix-2/hold.log"
expect_invalid 'a held renewal without its hold log' "${case_dir}" 'kept no probe-held.json and hold.log'
fresh
printf 'not json\n' >"${case_dir}/steps/3-refusal-nervix-3/probe-after.json"
expect_invalid 'a probe document that is not one' "${case_dir}" 'is not a certificate-probe.py document'
fresh
probe_document nervix-2 "${other}" >"${case_dir}/steps/2-renewal-nervix-2/probe-before.json"
expect_invalid 'a step whose node held another certificate' "${case_dir}" 'did not present the previous certificate'
fresh
probe_document nervix-2 "${issued_2}" 104999 >"${case_dir}/steps/2-renewal-nervix-2/probe-held.json"
expect_invalid 'a held probe before the hold passed' "${case_dir}" 'once the hold had passed'
fresh
probe_document nervix-2 failed >"${case_dir}/steps/2-renewal-nervix-2/probe-held.json"
expect_invalid 'a held probe that presented nothing' "${case_dir}" 'once the hold had passed'
fresh
jq '.settled = false' "${passing}/roles-before.json" >"${case_dir}/roles-before.json"
expect_invalid 'a cluster unsettled before the reloads' "${case_dir}" 'is not a settled cluster'
fresh
printf '{"verdict": "invalid", "message": "an error-event observer did not follow the whole window"}\n' \
    >"${ledger}/invalid.json"
expect_invalid 'a delivery verdict that was not reached' "${case_dir}" 'was not reached' --delivery "${ledger}/invalid.json"

# --- The signals and the outcome a step waits for ------------------------------------------------

signals="${tmp_dir}/signals"
mkdir -p "${signals}"
planned=(--planned container-nervix-1 --planned container-nervix-2 --planned container-nervix-3
    --planned container-nervix-3)
"${verifier}" signals --events "${passing}/node-events.ndjson" "${planned[@]}" --result "${signals}/exact.json" \
    >/dev/null 2>&1 || fail 'the signals the steps sent were not proven'
jq -e '.proven and .delivered == {"container-nervix-1": 1, "container-nervix-2": 1, "container-nervix-3": 2}' \
    "${signals}/exact.json" >/dev/null || fail "the proven signals are not recorded: $(cat "${signals}/exact.json")"
expect_signals_refused() {
    local case_name="$1"
    local events="$2"
    local status=0
    "${verifier}" signals --events "${events}" "${planned[@]}" --result "${signals}/refused.json" \
        >/dev/null 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected 1"
    jq -e '.proven == false' "${signals}/refused.json" >/dev/null || fail "${case_name} was recorded as proven"
}
sed '$d' "${passing}/node-events.ndjson" >"${signals}/missing.ndjson"
expect_signals_refused 'a signal that never reached its node' "${signals}/missing.ndjson"
{ cat "${passing}/node-events.ndjson"; sed -n '1p' "${passing}/node-events.ndjson" \
    | jq -c '.Actor.ID = "container-nervix-2"'; } >"${signals}/extra.ndjson"
expect_signals_refused 'a signal nobody sent' "${signals}/extra.ndjson"
jq -c 'if .Actor.ID == "container-nervix-1" then .Actor.Attributes.signal = "15" else . end' \
    "${passing}/node-events.ndjson" >"${signals}/terminate.ndjson"
expect_signals_refused 'a terminate signal in place of a hangup' "${signals}/terminate.ndjson"
printf 'not json\n' >"${signals}/malformed.ndjson"
status=0
"${verifier}" signals --events "${signals}/malformed.ndjson" "${planned[@]}" --result "${signals}/malformed.json" \
    >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "events that are not Docker event JSON returned ${status}, expected 2"

"${verifier}" logged --log "${passing}/steps/3-refusal-nervix-3/reload.log" \
    || fail 'a refused reload was not seen as an outcome'
receipt_line 40 >"${tmp_dir}/receipt-only.log"
if "${verifier}" logged --log "${tmp_dir}/receipt-only.log"; then
    fail 'a signal line alone was taken for an outcome'
fi
: >"${tmp_dir}/empty.log"
if "${verifier}" logged --log "${tmp_dir}/empty.log"; then
    fail 'an empty log was taken for an outcome'
fi

printf 'credential-renewal self-test passed\n'
