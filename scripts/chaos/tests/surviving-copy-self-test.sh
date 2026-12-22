#!/usr/bin/env bash
set -euo pipefail

# Self-test of the surviving-copy scenario: its option checks, its record generator, the two domains
# its fixture installs, the predicates that decide whether its preconditions hold, and its strict
# verdict over synthetic rows and ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'surviving-copy self-test failed: %s\n' "$*" >&2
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

grep -Fq 'surviving-copy' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits surviving-copy'
expect_setup_rejection 'surviving-copy takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario surviving-copy --image fixture --fault owner-crash
expect_setup_rejection 'surviving-copy needs an owner and two replicas' 'surviving-copy requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario surviving-copy --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'surviving-copy names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario surviving-copy --image fixture \
    --expect-failure saved-rows-lost,lost-records

# --- The record generator ------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg kind "$1" --argjson version "$2" \
        -f "${chaos_dir}/fixtures/generate-surviving-copy.jq"
}
generate profiles 3 | jq -se '. == [{branch_name: "alpha", profile_version: 3},
        {branch_name: "beta", profile_version: 3}]' >/dev/null \
    || fail 'a version does not send one profile for each branch'
for version in 1 2 3 4; do generate record "${version}"; done >"${tmp_dir}/accepted.ndjson"
jq -se 'map(.sequence) == [1, 2, 3, 4] and map(.branch_name) == ["alpha", "beta", "alpha", "beta"]
    and (map(.event_id) | unique | length) == 4 and all(.[]; .content == "copied record \(.sequence)")' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the records do not take turns between the branches'
if generate readings 1 >/dev/null 2>&1; then fail 'the generator accepted an unknown kind'; fi

# --- The scenario's own functions ----------------------------------------------------------------

# What the controller supplies to the scenario it sources.
script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
mkdir -p "${artifact_dir}/fixtures" "${artifact_dir}/results"
# The sourced scenario and its shared helpers read these.
# shellcheck disable=SC2034
{
    scenario=surviving-copy
    current_phase=self-test
    failure_category=product
    node_count=3
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    recovery_findings_ledger="${artifact_dir}/results/recovery-findings.ndjson"
    cli_host=nervix-1
}
# shellcheck source=../surviving-copy-scenario.sh
source "${chaos_dir}/surviving-copy-scenario.sh"

# Every statement the scenario sends is recorded, and answered with the reply the check prepared.
reply_file="${tmp_dir}/reply.txt"
statements_file="${tmp_dir}/statements.txt"
run_cli() {
    printf '%s %s %s\n' "${cli_host}" "${1:--}" "$(tr -s ' \n' ' ' <<<"$2")" >>"${statements_file}"
    [[ -z "${3:-}" ]] || : >"$3"
    cat "${reply_file}"
}
cli_command() {
    run_cli '' "$1" "${2:-}"
}
# The controller's wait, asking once: every check here prepares its answer first.
wait_for() {
    shift 2
    "$@"
}

# A cluster status of one leader with the units of one domain. LOST names what raft.lost_nodes says.
status_of() {
    local lost="$1"
    shift
    printf '[raft]\nraft.id: node-2\nraft.current_leader: node-2\nraft.lost_nodes: %s\n\n[schedule]\n' "${lost}"
    printf -- '- domain=chaos_baseline kind=relay name=chaos_records owner=node-3 replicas=-\n'
    local domain owner replicas
    while (($# >= 3)); do
        domain="$1" owner="$2" replicas="$3"
        shift 3
        printf -- '- domain=%s kind=schema name=copied_profile owner=- replicas=-\n' "${domain}"
        printf -- '- domain=%s kind=ingestor name=profile_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=ingestor name=record_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=relay name=copied_profiles owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=relay name=copied_records owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=emitter name=records_out owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
    done
}

status_of '(none)' >"${reply_file}"
surviving_copy_choose_nodes "${tmp_dir}/nodes" || fail 'a leader with two followers did not give every node its part'
jq -e '. == {owner: "node-1", absent: "node-3", steady: "node-2"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail 'the parts of the nodes were not recorded'
[[ "${surviving_copy_steady} ${surviving_copy_owner} ${surviving_copy_absent} ${cli_host}" \
    == 'node-2 node-1 node-3 nervix-2' ]] \
    || fail 'the leader is not the steady replica that answers every statement'
sed 's/^raft.current_leader: .*/raft.current_leader: (none)/' "${reply_file}" >"${tmp_dir}/no-leader.txt"
mv "${tmp_dir}/no-leader.txt" "${reply_file}"
if surviving_copy_choose_nodes "${tmp_dir}/nodes"; then fail 'a cluster without a leader gave the nodes parts'; fi
surviving_copy_steady=node-2 surviving_copy_owner=node-1 surviving_copy_absent=node-3 cli_host=nervix-2

# Both domains read the same input. Each commits its profiles as its own group, delivers to its own
# topic, and prefers the owner before its graph exists.
printf '{"outcome": "table"}\n' >"${reply_file}"
: >"${statements_file}"
surviving_copy_install "${tmp_dir}" "${surviving_copy_judged}"
surviving_copy_install "${tmp_dir}" "${surviving_copy_control}"
[[ "${surviving_copy_domains[*]}" == 'chaos_copies chaos_copies_control' ]] || fail 'an installed domain is not judged'
cmp -s "${artifact_dir}/fixtures/surviving-copy-chaos_copies.plexus" "${chaos_dir}/fixtures/surviving-copy.plexus" \
    || fail 'the judged domain does not install the fixture as it is'
diff "${artifact_dir}/fixtures/surviving-copy-chaos_copies.plexus" \
    "${artifact_dir}/fixtures/surviving-copy-chaos_copies_control.plexus" >"${tmp_dir}/graphs.diff" || true
[[ "$(grep -c '^>' "${tmp_dir}/graphs.diff")" -eq 2 ]] \
    || fail "the control differs from the judged domain in more than its group and its output: $(cat "${tmp_dir}/graphs.diff")"
grep -Fq "OFFSET BY CONSUMER GROUP 'chaos_copies_control_rows'" "${tmp_dir}/graphs.diff" \
    || fail 'the control shares the consumer group of the judged domain'
grep -Fq "TOPIC 'chaos_copies_control_output'" "${tmp_dir}/graphs.diff" \
    || fail 'the control delivers to the topic of the judged domain'
for domain in chaos_copies chaos_copies_control; do
    grep -F "nervix-2 ${domain} " "${statements_file}" | cut -d' ' -f3 >"${tmp_dir}/order.txt"
    [[ "$(head -n 3 "${tmp_dir}/order.txt" | paste -sd' ')" == 'CREATE BEGIN; START;' ]] \
        || fail "${domain} is not placed before its graph is installed and started"
done
[[ "$(grep -c "CREATE PLACEMENT copies_on_owner DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';" "${statements_file}")" -eq 2 ]] \
    || fail 'a domain does not prefer the owner'

# The preconditions of the loss: the owner keeps every unit, both other nodes replicate them, and no
# node is recorded lost.
in_place=(chaos_copies node-1 'node-2,node-3' chaos_copies_control node-1 'node-3,node-2')
status_of '(none)' "${in_place[@]}" >"${reply_file}"
surviving_copy_in_place "${tmp_dir}/placement" || fail 'an owner with both replicas is not in place'
if surviving_copy_moved "${tmp_dir}/placement"; then fail 'units still on the owner count as recovered'; fi
status_of 'node-3 since 2026-12-22T00:00:00Z' "${in_place[@]}" >"${reply_file}"
if surviving_copy_in_place "${tmp_dir}/placement"; then fail 'a node recorded lost passes as in place'; fi
status_of '(none)' chaos_copies node-1 node-2 chaos_copies_control node-1 node-2,node-3 >"${reply_file}"
if surviving_copy_in_place "${tmp_dir}/placement"; then fail 'a missing replica passes as in place'; fi
status_of '(none)' chaos_copies node-1 node-2,node-3 chaos_copies_control node-3 node-1,node-2 >"${reply_file}"
if surviving_copy_in_place "${tmp_dir}/placement"; then fail 'units on another node pass as in place'; fi
if surviving_copy_moved "${tmp_dir}/placement"; then fail 'one domain still on the owner counts as recovered'; fi
status_of '(none)' chaos_copies node-1 node-2,node-3 >"${reply_file}"
if surviving_copy_in_place "${tmp_dir}/placement"; then fail 'a domain without units passes as in place'; fi
status_of 'node-1 since 2026-12-22T00:00:00Z' chaos_copies node-2 node-3 chaos_copies_control node-3 node-2 >"${reply_file}"
surviving_copy_moved "${tmp_dir}/placement" || fail 'units on the survivors do not count as recovered'

# The owner counts both branches of every domain when it owns the partitions of their parametrizers.
node_metrics() {
    [[ "$1" == nervix-1 ]] || fail "the partitions were read from $1, not from the owner"
    cp "${tmp_dir}/metrics.txt" "$2"
}
branches_of() {
    printf 'nervix_branches{domain="%s",parametrizer="by_copied_key",physical_node_id="node-1"} %s\n' "$@"
}
branches_of chaos_copies 2 chaos_copies_control 2 >"${tmp_dir}/metrics.txt"
surviving_copy_partitions_in_place "${tmp_dir}/owner-metrics.txt" || fail 'an owner of both partitions was refused'
branches_of chaos_copies 2 >"${tmp_dir}/metrics.txt"
if surviving_copy_partitions_in_place "${tmp_dir}/owner-metrics.txt"; then
    fail 'a partition another node owns passes as in place'
fi
branches_of chaos_copies 2 chaos_copies_control 1 >"${tmp_dir}/metrics.txt"
if surviving_copy_partitions_in_place "${tmp_dir}/owner-metrics.txt"; then
    fail 'a partition that misses a branch passes as in place'
fi

# The runs of the nodes: exactly the planned one is later, and exactly the planned loss is recorded.
nodes_of() {
    jq -nc --argjson runs "$1" --argjson lost "$2" '{nodes: [["node-1", "node-2", "node-3"], $runs]
        | transpose | map({name: .[0], live: true, lost: (.[0] as $name | if any($lost[]; . == $name) then {term: 1} else null end),
                           record: {revision: .[1]}})}'
}
{ printf 'a client notice\n'; nodes_of '[10, 11, 12]' '[]'; } >"${reply_file}"
surviving_copy_runs "${tmp_dir}/runs-before" || fail 'the runs of three nodes could not be read'
jq -e '. == {runs: {"node-1": 10, "node-2": 11, "node-3": 12}, lost: []}' "${tmp_dir}/runs-before.json" >/dev/null \
    || fail 'the runs of the nodes were not read from their records'
restarted() {
    surviving_copy_only_restarted "${tmp_dir}/runs-before" "${tmp_dir}/runs-after" "$1" "$2"
}
nodes_of '[40, 11, 12]' '[]' >"${reply_file}"
restarted node-1 '' || fail 'a later run of the owner alone was refused'
if restarted node-3 ''; then fail 'the restart of another node passed as the planned one'; fi
if restarted node-1 node-3; then fail 'a loss that never was recorded passed'; fi
nodes_of '[10, 11, 12]' '[]' >"${reply_file}"
if restarted node-1 ''; then fail 'a node that kept its run passed as restarted'; fi
nodes_of '[40, 41, 12]' '[]' >"${reply_file}"
if restarted node-1 ''; then fail 'a second restarted node was not noticed'; fi
nodes_of '[10, 11, 50]' '["node-1"]' >"${reply_file}"
restarted node-3 node-1 || fail 'the planned loss beside the planned restart was refused'
nodes_of '[10, 11, 50]' '["node-1", "node-3"]' >"${reply_file}"
if restarted node-3 node-1; then fail 'a replica that counted as lost was not noticed'; fi
printf '{"nodes": []}\n' >"${reply_file}"
if surviving_copy_runs "${tmp_dir}/runs-after"; then fail 'an answer without the nodes passed as their runs'; fi

# The rows of a domain other than the baseline one, through the shared reader.
surviving_copy_domains=(chaos_copies_control)
jq -n --arg relay copied_profiles --argjson branches '["alpha", "beta"]' --argjson partitions 1 --argjson lifetime false \
    -f "${chaos_dir}/tests/materialized-profile-fixture.jq" \
    | jq '.entity.domain = "chaos_copies_control"' >"${reply_file}"
: >"${statements_file}"
surviving_copy_rows_at "${tmp_dir}" 1 || fail 'both branches at version 1 do not count as version 1'
grep -Fxq 'nervix-2 chaos_copies_control SHOW RELAY copied_profiles MATERIALIZED STATE record FORMAT JSON; ' "${statements_file}" \
    || fail "the rows were not read from the control domain: $(cat "${statements_file}")"
if surviving_copy_rows_at "${tmp_dir}" 2; then fail 'rows at version 1 count as version 2'; fi
surviving_copy_rows_readable "${tmp_dir}" || fail 'a table of rows does not count as readable'
printf '{"outcome": "rejected", "rejection": "not_ready"}\n' >"${reply_file}"
if surviving_copy_rows_readable "${tmp_dir}"; then fail 'a refused read counts as readable'; fi

# --- The verdict ---------------------------------------------------------------------------------

rows() {
    jq -nc --argjson alpha "$1" --argjson beta "$2" '
        def row($branch; $version): if $version == null then empty else
            {key: {branch_name: $branch}, payload: {branch_name: $branch, profile_version: $version,
             ingested_at_low_watermark: ($version * 100), ingested_at_high_watermark: ($version * 100)}} end;
        [row("alpha"; $alpha), row("beta"; $beta)]'
}
verdict() {
    local shown="$1"
    local delivered="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${delivered}" --result "${tmp_dir}/delivery.json" \
        --source "records=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the delivery ledger ${delivered} cannot be judged: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --arg domain chaos_copies --arg verdict_file verdict.json \
        --slurpfile saved "${tmp_dir}/saved.json" --slurpfile shown "${shown}" \
        --slurpfile delivery "${tmp_dir}/delivery.json" -f "${chaos_dir}/verify-surviving-copy.jq"
}
expect_symptoms() {
    local case_name="$1"
    local symptoms="$2"
    local shown="$3"
    local delivered="$4"
    verdict "${shown}" "${delivered}" >"${tmp_dir}/verdict.json"
    jq -e --argjson symptoms "${symptoms}" '
        .scenario == "surviving-copy" and .symptoms == $symptoms
        and .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)' \
        "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{verdict, symptoms}' "${tmp_dir}/verdict.json")"
}

rows 3 3 >"${tmp_dir}/saved.json"
exact="${tmp_dir}/accepted.ndjson"
expect_symptoms 'complete rows and an exact ledger did not pass' '[]' "${tmp_dir}/saved.json" "${exact}"
jq -e '.rows == [{branch: "alpha", saved_version: 3, shown_version: 3},
        {branch: "beta", saved_version: 3, shown_version: 3}]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the verdict does not list the saved and the shown version of every branch'

# A recovery that continued from the older copy shows version 2 and reads record 3 again.
rows 2 2 >"${tmp_dir}/older.json"
sed -n '1,3p;3p;4p' "${exact}" >"${tmp_dir}/repeated.ndjson"
expect_symptoms 'the older copy is not named by the rows it lost and the record it repeats' '[
    {"name": "saved-rows-lost", "branch": "alpha", "saved_version": 3, "shown_version": 2},
    {"name": "saved-rows-lost", "branch": "beta", "saved_version": 3, "shown_version": 2},
    {"name": "duplicate-records", "sources": [{"source": "records", "count": 1}]}]' \
    "${tmp_dir}/older.json" "${tmp_dir}/repeated.ndjson"

# Each part of the verdict fails on its own, for one branch as for both.
rows 3 null >"${tmp_dir}/missing-row.json"
expect_symptoms 'a missing row is not a lost one' \
    '[{"name": "saved-rows-lost", "branch": "beta", "saved_version": 3, "shown_version": null}]' \
    "${tmp_dir}/missing-row.json" "${exact}"
expect_symptoms 'a repeated record alone does not fail the verdict' \
    '[{"name": "duplicate-records", "sources": [{"source": "records", "count": 1}]}]' \
    "${tmp_dir}/saved.json" "${tmp_dir}/repeated.ndjson"
sed '3d' "${exact}" >"${tmp_dir}/dropped.ndjson"
expect_symptoms 'a missing record is not named' \
    '[{"name": "missing-records", "sources": [{"source": "records", "count": 1}]}]' \
    "${tmp_dir}/saved.json" "${tmp_dir}/dropped.ndjson"

# A row at the saved version whose other fields differ, a later version and a row no owner showed
# are changes.
changed_branches() {
    verdict "$1" "${exact}" | jq -c '[.symptoms[] | [.name, .branch]]'
}
jq -c 'map(if .key.branch_name == "beta" then .payload.ingested_at_high_watermark += 1 else . end)' \
    "${tmp_dir}/saved.json" >"${tmp_dir}/changed-field.json"
[[ "$(changed_branches "${tmp_dir}/changed-field.json")" == '[["saved-rows-changed","beta"]]' ]] \
    || fail 'a row with another field changed passed'
rows 4 3 >"${tmp_dir}/later.json"
[[ "$(changed_branches "${tmp_dir}/later.json")" == '[["saved-rows-changed","alpha"]]' ]] \
    || fail 'a version nobody saved passed'
jq -c '. + [{key: {branch_name: "gamma"}, payload: {branch_name: "gamma", profile_version: 3}}]' \
    "${tmp_dir}/saved.json" >"${tmp_dir}/added.json"
[[ "$(changed_branches "${tmp_dir}/added.json")" == '[["saved-rows-changed","gamma"]]' ]] \
    || fail 'a row no owner showed passed'

# --- The judgement -------------------------------------------------------------------------------

# The controller's readers over the prepared evidence: what each topic holds and delivered.
phase() { current_phase="$1"; }
burst_load_accepted() { cp "${tmp_dir}/accepted.ndjson" "$3"; }
topic_end_offset() { wc -l <"${tmp_dir}/topic-$1"; }
kcat() {
    local topic=""
    while (($# > 0)); do
        if [[ "$1" == -t ]]; then topic="$2"; fi
        shift
    done
    cat "${tmp_dir}/topic-${topic}"
}
# Judges a run whose judged domain showed the rows $1 and delivered the ledger $2, and whose control
# showed $3 and delivered $4. Sets outcome to "judged", or to the category of the failure that ended
# the judgement. It has to be a command of its own, because bash ignores set -e inside a condition.
outcome=""
judge() {
    local case_dir="${artifact_dir}/surviving-copy"
    rm -rf "${case_dir}" "${artifact_dir}/results/symptoms.json"
    mkdir -p "${case_dir}"
    : >"${recovery_findings_ledger}"
    cp "${tmp_dir}/saved.json" "${case_dir}/chaos_copies-rows-version-3.json"
    cp "${tmp_dir}/saved.json" "${case_dir}/chaos_copies_control-rows-version-3.json"
    cp "$1" "${case_dir}/chaos_copies-rows-recovered.json"
    cp "$2" "${tmp_dir}/topic-chaos_copies_output"
    cp "$3" "${case_dir}/chaos_copies_control-rows-recovered.json"
    cp "$4" "${tmp_dir}/topic-chaos_copies_control_output"
    set +e
    (
        set -e
        trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/outcome.txt"' EXIT
        surviving_copy_verify "${case_dir}"
        failure_category=judged
    ) >"${tmp_dir}/judge.txt" 2>&1
    set -e
    outcome="$(<"${tmp_dir}/outcome.txt")"
}

judge "${tmp_dir}/saved.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
[[ "${outcome}" == judged ]] || fail "a clean run was not judged: $(cat "${tmp_dir}/judge.txt")"
jq -e '.verdict == "pass" and .domain == "chaos_copies" and .verdict_file == "surviving-copy/verdict.json"' \
    "${artifact_dir}/results/symptoms.json" >/dev/null || fail 'a clean run did not pass'
jq -e '.verdict == "pass" and .domain == "chaos_copies_control" and .verdict_file == "surviving-copy/control.json"' \
    "${artifact_dir}/surviving-copy/control.json" >/dev/null || fail 'the control has no verdict of its own'
[[ ! -s "${recovery_findings_ledger}" ]] || fail 'a clean run has a finding'

judge "${tmp_dir}/older.json" "${tmp_dir}/repeated.ndjson" "${tmp_dir}/saved.json" "${exact}"
[[ "${outcome}" == judged ]] || fail "a run whose control passed was not judged: $(cat "${tmp_dir}/judge.txt")"
jq -e '[.symptoms[].name] == ["saved-rows-lost", "saved-rows-lost", "duplicate-records"]' \
    "${artifact_dir}/results/symptoms.json" >/dev/null || fail 'the symptoms of the older copy were not recorded'
[[ "$(jq -sr 'map(.message) | join("|")' "${recovery_findings_ledger}")" \
    == 'saved-rows-lost in branch alpha: version 3 was saved, and version 2 is shown; see surviving-copy/verdict.json|saved-rows-lost in branch beta: version 3 was saved, and version 2 is shown; see surviving-copy/verdict.json|duplicate-records; see surviving-copy/verdict.json' ]] \
    || fail "the findings do not name each symptom: $(cat "${recovery_findings_ledger}")"

# A control that lost or repeated anything fails the run as a setup failure without any symptom,
# whatever the judged domain shows.
for control in older.json saved.json; do
    control_ledger="${exact}"
    [[ "${control}" == older.json ]] || control_ledger="${tmp_dir}/repeated.ndjson"
    for judged in older.json saved.json; do
        judge "${tmp_dir}/${judged}" "${exact}" "${tmp_dir}/${control}" "${control_ledger}"
        [[ "${outcome}" == setup ]] \
            || fail "a control with ${control} did not fail the setup: $(cat "${tmp_dir}/judge.txt")"
        [[ ! -e "${artifact_dir}/results/symptoms.json" && ! -s "${recovery_findings_ledger}" ]] \
            || fail 'a run that judges nothing recorded a symptom'
    done
done

printf 'surviving-copy self-test passed\n'
