#!/usr/bin/env bash
set -euo pipefail

# Self-test of the equal-copies scenario: its option checks, the parts it gives the nodes, the order
# of its steps with the replicas each of them needs, and its strict verdict over synthetic rows and
# ledgers. The graph, its input, its installation, the cordons and the verdict on rows and records are
# those of surviving-copy, whose own self-test checks them. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'equal-copies self-test failed: %s\n' "$*" >&2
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

grep -Fq 'equal-copies' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits equal-copies'
expect_setup_rejection 'equal-copies takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario equal-copies --image fixture --fault owner-crash
expect_setup_rejection 'equal-copies needs an owner and two replicas' 'equal-copies requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario equal-copies --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'equal-copies names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario equal-copies --image fixture \
    --expect-failure saved-rows-lost,lost-records

# --- The order of a run --------------------------------------------------------------------------

scenario=equal-copies
# shellcheck source=surviving-copy-fixture.sh
source "${chaos_dir}/tests/surviving-copy-fixture.sh"

# The owner is a follower, the other follower is the replica every domain has from its installation,
# and the leader is the one that joins later.
status_of '(none)' >"${reply_file}"
equal_copies_choose_nodes "${tmp_dir}/nodes" || fail 'a leader with two followers did not give every node its part'
jq -e '. == {owner: "node-1", first: "node-3", later: "node-2"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail "the parts of the nodes were not recorded: $(cat "${tmp_dir}/nodes.json")"

# Runs the scenario over a cluster whose graphs run on node-1 with the replicas CORDONED while a node
# is cordoned and JOINED otherwise. The steps of the run are left in steps_file: the statements that
# change something, a graph shortened to its first word, and what the run did between them. Sets
# outcome to "judged", or to the category of the failure that ended the run. It has to be a command of
# its own, because bash ignores set -e inside a condition.
steps_file="${tmp_dir}/steps.txt"
run_steps() {
    local cordoned="$1"
    local joined="$2"
    : >"${steps_file}"
    rm -rf "${artifact_dir:?}/${scenario}"
    set +e
    (
        step() {
            printf '%s\n' "$*" >>"${steps_file}"
        }
        run_cli() {
            local statement
            statement="$(request_line "$2")" || return 1
            statement="${statement% }"
            case "${statement}" in
                'SHOW CLUSTER STATUS;')
                    local domain replicas="${cordoned}" placed=()
                    [[ "${cordoned_nodes}" != '(none)' ]] || replicas="${joined}"
                    for domain in "${surviving_copy_domains[@]}"; do
                        placed+=("${domain}" node-1 "${replicas}")
                    done
                    status_of '(none)' "${placed[@]}"
                    ;;
                'SHOW RELAY '*) printf '{"outcome": "table"}\n' ;;
                *)
                    case "${statement}" in
                        'CORDON NODE '*) cordoned_nodes=node-2 ;;
                        'UNCORDON NODE '*) cordoned_nodes='(none)' ;;
                        BEGIN*) statement=BEGIN ;;
                    esac
                    step "${1:--}: ${statement}"
                    ;;
            esac
        }
        epoch_ms() { printf '0\n'; }
        recovery_traffic_startup() { :; }
        recovery_final_boundary() { step boundary; }
        surviving_copy_send() { step "version $2 in ${surviving_copy_domains[*]}"; }
        surviving_copy_await_rows() { step "rows of version $2 in ${surviving_copy_domains[*]}"; }
        surviving_copy_await_record() { step "record $2 of ${surviving_copy_domains[*]}"; }
        surviving_copy_hold() { step hold; }
        surviving_copy_require_partitions() { step partitions; }
        surviving_copy_lose_only_owner() { step "loss of ${surviving_copy_owner}"; }
        surviving_copy_read_recovered() { step recovery; }
        surviving_copy_return_owner() {
            shift
            step "return of $*"
        }
        surviving_copy_verify() {
            step verdict
            printf '{}\n' >"$1/control.json"
            printf '{}\n' >"$1/verdict.json"
        }
        set -e
        trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/outcome.txt"' EXIT
        run_equal_copies
        failure_category=judged
    ) >"${tmp_dir}/run.txt" 2>&1
    set -e
    outcome="$(<"${tmp_dir}/outcome.txt")"
}

run_steps node-3 node-2,node-3
[[ "${outcome}" == judged ]] || fail "a run whose replicas joined one after the other ended as ${outcome}: $(cat "${tmp_dir}/run.txt")"
diff - "${steps_file}" >"${tmp_dir}/steps.diff" <<'EOF' || fail "the run took other steps: $(cat "${tmp_dir}/steps.diff")"
-: CORDON NODE node-2;
-: CREATE UNPACED DOMAIN chaos_copies;
chaos_copies: CREATE PLACEMENT copies_on_owner DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
chaos_copies: CREATE PLACEMENT copies_together DOMAIN WIDE REQUIRE COLOCATION;
chaos_copies: BEGIN
chaos_copies: START;
version 1 in chaos_copies
-: UNCORDON NODE node-2;
-: CREATE UNPACED DOMAIN chaos_copies_control;
chaos_copies_control: CREATE PLACEMENT copies_on_owner DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
chaos_copies_control: CREATE PLACEMENT copies_together DOMAIN WIDE REQUIRE COLOCATION;
chaos_copies_control: BEGIN
chaos_copies_control: START;
rows of version 1 in chaos_copies chaos_copies_control
record 1 of chaos_copies chaos_copies_control
version 2 in chaos_copies chaos_copies_control
version 3 in chaos_copies chaos_copies_control
hold
partitions
loss of node-1
recovery
return of node-1
verdict
boundary
EOF
jq -e '. == {nodes: {owner: "node-1", first: "node-3", later: "node-2"}, control: {}, judged: {}}' \
    "${artifact_dir}/results/equal-copies-progress.json" >/dev/null \
    || fail "the run did not record its parts and verdicts: $(cat "${artifact_dir}/results/equal-copies-progress.json")"

# Replicas that joined together leave nothing to judge, and so does a second one that never came. The
# run ends before the owner is lost, as a failed injection.
expect_ended_after() {
    local case_name="$1"
    local last_step="$2"
    [[ "${outcome}" == injection ]] || fail "${case_name} ended as ${outcome}: $(cat "${tmp_dir}/run.txt")"
    [[ "$(tail -n 1 "${steps_file}")" == "${last_step}" ]] || fail "${case_name} went on: $(cat "${steps_file}")"
}
run_steps node-2,node-3 node-2,node-3
expect_ended_after 'a run whose replicas were both there from the start' 'version 1 in chaos_copies'
run_steps node-2 node-2,node-3
expect_ended_after 'a run whose later replica was the first one' 'version 1 in chaos_copies'
run_steps - node-2,node-3
expect_ended_after 'a run without any replica at first' 'version 1 in chaos_copies'
run_steps node-3 node-3
expect_ended_after 'a run whose second replica never came' '-: UNCORDON NODE node-2;'

# --- The judgement -------------------------------------------------------------------------------

judge() {
    judge_run surviving_copy_verify "$@"
}
expect_symptoms() {
    local case_name="$1"
    local symptoms="$2"
    [[ "${outcome}" == judged ]] || fail "${case_name} was not judged: $(cat "${tmp_dir}/judge.txt")"
    jq -e --argjson symptoms "${symptoms}" '
        .scenario == "equal-copies" and .domain == "chaos_copies" and .verdict_file == "equal-copies/verdict.json"
        and .symptoms == $symptoms and .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)' \
        "${artifact_dir}/results/symptoms.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{scenario, verdict, symptoms}' "${artifact_dir}/results/symptoms.json")"
    [[ "$(jq -s length "${recovery_findings_ledger}")" == "$(jq length <<<"${symptoms}")" ]] \
        || fail "${case_name}: the findings do not match the symptoms: $(cat "${recovery_findings_ledger}")"
}

judge "${tmp_dir}/saved.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a run that kept every row and record' '[]'
jq -e '.verdict == "pass" and .scenario == "equal-copies" and .domain == "chaos_copies_control"
    and .verdict_file == "equal-copies/control.json"' \
    "${artifact_dir}/equal-copies/control.json" >/dev/null || fail 'the control has no verdict of its own'

# A recovery that takes equal copies for contradicting ones uses neither, so the relay has no row left.
# The other source keeps its offsets in copies of its own, so its records still arrive once.
rows null null >"${tmp_dir}/no-rows.json"
judge "${tmp_dir}/no-rows.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a relay that came back empty' '[
    {"name": "saved-rows-lost", "branch": "alpha", "saved_version": 3, "shown_version": null},
    {"name": "saved-rows-lost", "branch": "beta", "saved_version": 3, "shown_version": null}]'
[[ "$(jq -sr 'map(.message) | join("|")' "${recovery_findings_ledger}")" \
    == 'saved-rows-lost in branch alpha: version 3 was saved, and no row is shown; see equal-copies/verdict.json|saved-rows-lost in branch beta: version 3 was saved, and no row is shown; see equal-copies/verdict.json' ]] \
    || fail "the findings do not name each lost row: $(cat "${recovery_findings_ledger}")"

# An older row and a repeated record fail the verdict too, each on its own.
judge "${tmp_dir}/older.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a relay that went on from an older copy' '[
    {"name": "saved-rows-lost", "branch": "alpha", "saved_version": 3, "shown_version": 2},
    {"name": "saved-rows-lost", "branch": "beta", "saved_version": 3, "shown_version": 2}]'
judge "${tmp_dir}/saved.json" "${tmp_dir}/repeated.ndjson" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a record delivered twice beside complete rows' \
    '[{"name": "duplicate-records", "sources": [{"source": "records", "count": 1}]}]'

# A control that lost or repeated anything fails the run as a setup failure without any symptom,
# whatever the judged domain shows.
for judged in no-rows.json saved.json; do
    for control in "no-rows.json ${exact}" "saved.json ${tmp_dir}/repeated.ndjson"; do
        read -r control_rows control_ledger <<<"${control}"
        judge "${tmp_dir}/${judged}" "${exact}" "${tmp_dir}/${control_rows}" "${control_ledger}"
        [[ "${outcome}" == setup ]] \
            || fail "a control with ${control_rows} did not fail the setup: $(cat "${tmp_dir}/judge.txt")"
        [[ ! -e "${artifact_dir}/results/symptoms.json" && ! -s "${recovery_findings_ledger}" ]] \
            || fail 'a run that judges nothing recorded a symptom'
    done
done

printf 'equal-copies self-test passed\n'
