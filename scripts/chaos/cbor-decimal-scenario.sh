#!/usr/bin/env bash
# Sourced by run-baseline.sh. A record with a price and float readings goes through the
# packaged server's Kafka ingestor and emitter. The independent fixture encodes price as tag 4,
# the two scalar floats as half and double precision, and both kinds of float in lists.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

run_cbor_decimal() {
    local evidence="${artifact_dir}/cbor-decimal"
    mkdir -p "${evidence}"
    recovery_traffic_startup "${evidence}"

    phase 'CBOR decimal: install graph'
    failure_category=product
    cli_command 'CREATE UNPACED DOMAIN chaos_cbor;' >"${evidence}/domain.txt" 2>&1
    local fixture="${artifact_dir}/fixtures/cbor-decimal.plexus"
    cp "${script_dir}/fixtures/cbor-decimal.plexus" "${fixture}"
    run_cli chaos_cbor "$(<"${fixture}")" >"${evidence}/configure.txt" 2>&1
    run_cli chaos_cbor 'START;' >"${evidence}/start.txt" 2>&1

    phase 'CBOR decimal: send one binary record'
    failure_category=controller
    python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.stdin.read()))' \
        <"${script_dir}/fixtures/cbor-decimal.hex" >"${evidence}/expected.cbor"
    kcat -q -b broker:9092 -P -t chaos_cbor_input -p 0 \
        <"${evidence}/expected.cbor" 2>"${evidence}/producer.stderr"
    local accepted
    accepted="$(topic_end_offset chaos_cbor_input)"
    [[ "${accepted}" == 1 ]] || recovery_fail observation 'the source did not receive exactly one fixture'
    kcat -q -b broker:9092 -C -t chaos_cbor_input -p 0 -o beginning -c 1 -f '%s' \
        >"${evidence}/input.cbor" 2>"${evidence}/input.stderr"
    cmp -s "${evidence}/expected.cbor" "${evidence}/input.cbor" \
        || recovery_fail observation 'the accepted source bytes differ from the fixture'

    phase 'CBOR decimal: verify the emitted record after draining'
    failure_category=product
    wait_for 'the CBOR emitter writes a record' 90 topic_progressed chaos_cbor_output 0
    run_cli chaos_cbor 'STOP;' >"${evidence}/stop.txt" 2>&1
    failure_category=observation
    local emitted
    emitted="$(topic_end_offset chaos_cbor_output)"
    kcat -q -b broker:9092 -C -t chaos_cbor_output -p 0 -o beginning -c 1 -f '%s' \
        >"${evidence}/output.cbor" 2>"${evidence}/output.stderr"
    local same_bytes=false
    if cmp -s "${evidence}/expected.cbor" "${evidence}/output.cbor"; then
        same_bytes=true
    fi
    jq -n --argjson emitted "${emitted}" --argjson same_bytes "${same_bytes}" '
        [
            if $emitted != 1 then {name: "cbor-record-count", expected: 1, actual: $emitted} else empty end,
            if $same_bytes then empty else {name: "cbor-values-changed"} end
        ] as $symptoms
        | {scenario: "cbor-decimal", verdict_file: "cbor-decimal/verdict.json",
           verdict: (if $symptoms == [] then "pass" else "fail" end), symptoms: $symptoms}
    ' >"${evidence}/verdict.json"
    cp "${evidence}/verdict.json" "${artifact_dir}/results/symptoms.json"
    while IFS= read -r symptom; do
        recovery_finding "${evidence}" "${symptom}; see cbor-decimal/verdict.json and output.cbor"
    done < <(jq -r '.symptoms[].name' "${evidence}/verdict.json")
    recovery_final_boundary
    cp "${evidence}/verdict.json" "${artifact_dir}/results/cbor-decimal-progress.json"
}
