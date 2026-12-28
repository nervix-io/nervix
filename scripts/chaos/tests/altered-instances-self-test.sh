#!/usr/bin/env bash
set -euo pipefail

# Self-test of the altered-instances scenario: option checks, fixture graph, alteration sequence,
# and strict delivery verdict over synthetic ledgers. Needs no Docker daemon or product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'altered-instances self-test failed: %s\n' "$*" >&2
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

grep -Fq 'altered-instances' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits altered-instances'
expect_setup_rejection 'altered-instances requires three nodes' 'altered-instances requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario altered-instances --image fixture --nodes 1
expect_setup_rejection 'altered-instances takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario altered-instances --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'altered-instances names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario altered-instances --image fixture \
    --expect-failure missing-records,lost-records

# --- Fixture graph and alterations ---------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
# shellcheck source=../altered-instances-scenario.sh
source "${chaos_dir}/altered-instances-scenario.sh"

graph="${chaos_dir}/fixtures/altered-instances.plexus"
[[ "$(grep -oE 'INGESTOR [a-z_]+' "${graph}")" == "INGESTOR ${altered_instances_ingestor}" ]] \
    || fail 'the graph has another ingestor than the one the alterations change'
grep -Fq "TOPIC '${altered_instances_mqtt_topic}'" "${graph}" \
    || fail 'the ingestor reads another topic than the load publishes to'
grep -Fq "TOPIC '${altered_instances_output_topic}'" "${graph}" \
    || fail 'the emitter writes another topic than the run reads'
grep -Fq 'INSTANCES 3 SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST' "${graph}" \
    || fail 'the graph does not start with 3 clean-session QoS 0 buffering instances'
[[ "$(altered_instances_alteration 1)" \
    == "ALTER MQTT TOPIC INGESTOR ${altered_instances_ingestor} SET FROM chaos_altered_instances_mqtt TOPIC '${altered_instances_mqtt_topic}' INSTANCES 1 SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;" ]] \
    || fail "unexpected alteration statement: $(altered_instances_alteration 1)"

# --- Verdict over synthetic ledgers --------------------------------------------------------------

cat >"${tmp_dir}/pass-delivery.json" <<'EOF'
{"verdict":"pass","symptoms":[]}
EOF
cat >"${tmp_dir}/fail-delivery.json" <<'EOF'
{"verdict":"fail","symptoms":[{"name":"missing-records","count":3,"sources":["records"]}]}
EOF
cat >"${tmp_dir}/ok-alterations.ndjson" <<'EOF'
{"instances":2,"statement":"ALTER ...","duration_ms":400,"exit_code":0}
{"instances":1,"statement":"ALTER ...","duration_ms":350,"exit_code":0}
EOF
cat >"${tmp_dir}/failed-alterations.ndjson" <<'EOF'
{"instances":2,"statement":"ALTER ...","duration_ms":400,"exit_code":1}
EOF

jq -n --slurpfile delivery "${tmp_dir}/pass-delivery.json" \
    --slurpfile alterations "${tmp_dir}/ok-alterations.ndjson" \
    -f "${chaos_dir}/verify-altered-instances.jq" >"${tmp_dir}/pass-verdict.json"
jq -e '.verdict == "pass" and (.symptoms | length) == 0 and (.alterations | length) == 2' \
    "${tmp_dir}/pass-verdict.json" >/dev/null || fail 'clean ledger did not pass'

jq -n --slurpfile delivery "${tmp_dir}/fail-delivery.json" \
    --slurpfile alterations "${tmp_dir}/ok-alterations.ndjson" \
    -f "${chaos_dir}/verify-altered-instances.jq" >"${tmp_dir}/missing-verdict.json"
jq -e '.verdict == "fail" and ([.symptoms[].name] == ["missing-records"])' \
    "${tmp_dir}/missing-verdict.json" >/dev/null || fail 'missing records did not fail verdict'

jq -n --slurpfile delivery "${tmp_dir}/pass-delivery.json" \
    --slurpfile alterations "${tmp_dir}/failed-alterations.ndjson" \
    -f "${chaos_dir}/verify-altered-instances.jq" >"${tmp_dir}/refused-verdict.json"
jq -e '.verdict == "fail" and ([.symptoms[].name] == ["alteration-refused"])' \
    "${tmp_dir}/refused-verdict.json" >/dev/null || fail 'refused alteration did not fail verdict'

printf 'altered-instances self-test passed\n'
