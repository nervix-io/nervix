#!/usr/bin/env bash
# Sourced by the self-tests that answer a read of a WASM processor's `header` table: those of the
# stateful, restore, database-failure and slow-replica scenarios, whose own readers it also holds to
# what they owe an answer they cannot read, and that of the state inspection.

# Prints the header table with the rows BRANCHES, a JSON array, as FILTER changes it.
wasm_header_answer() {
    local branches="$1"
    local filter="${2:-.}"
    jq -n --argjson branches "${branches}" \
        --slurpfile columns "${chaos_dir}/tests/wasm-state-header-columns.json" \
        -f "${chaos_dir}/tests/wasm-state-record-fixture.jq" | jq "${filter}"
}

# Requires the remaining arguments, a scenario's read of the header table, to end the run as a
# controller failure for every answer it cannot read, and to say what is wrong with it. ANSWER is the
# file the scenario's stand-in for the CLI prints; the caller leaves a table in it that reads well.
check_unreadable_header_tables() {
    local answer="$1"
    shift
    local readable="${tmp_dir}/header-readable.json"
    cp "${answer}" "${readable}"
    local unreadable expected column status
    local answers=(
        'another table|not the header table'
        'fewer rows than it counts|does not hold the rows it counts'
        'no document|not one document'
        'two documents|not one document'
    )
    for column in partition branch_name published_revision persisted_revision confirmed_replicas \
        replica_count latest_save_failed; do
        answers+=("without ${column}|no column ${column}")
    done
    for unreadable in "${answers[@]}"; do
        expected="${unreadable#*|}"
        unreadable="${unreadable%%|*}"
        case "${unreadable}" in
            'another table') jq '.table = "counters"' "${readable}" ;;
            'fewer rows than it counts') jq '.rows += 1' "${readable}" ;;
            'no document') printf 'Container chaos-admin Started\n' ;;
            'two documents') cat "${readable}" "${readable}" ;;
            'without '*)
                jq --arg column "${unreadable#without }" '
                    (.columns | map(.name) | index($column)) as $at
                    | del(.columns[$at], .frames[].rows[][$at])' "${readable}"
                ;;
        esac >"${answer}"
        status=0
        (
            trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/header-category.txt"' EXIT
            failure_category=product
            "$@" || true
        ) >"${tmp_dir}/header-error.txt" 2>&1 || status=$?
        [[ "${status}" -eq 1 && "$(<"${tmp_dir}/header-category.txt")" == controller ]] \
            || fail "a header table read as product state: ${unreadable}"
        grep -Fq "${expected}" "${tmp_dir}/header-error.txt" \
            || fail "the run did not say why it could not read a header table (${unreadable}): $(<"${tmp_dir}/header-error.txt")"
    done
    cp "${readable}" "${answer}"
}
