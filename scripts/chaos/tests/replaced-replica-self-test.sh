#!/usr/bin/env bash
set -euo pipefail

# Self-test of the replaced-replica scenario: its option checks, its record generator, the cordon it
# sets and lifts, the two domains its graph is installed in, the predicates that decide whether its
# preconditions hold, and its strict verdict over synthetic ledgers. The surviving-copy self-test
# checks how the runs of the nodes are compared. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'replaced-replica self-test failed: %s\n' "$*" >&2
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

grep -Fq 'replaced-replica' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits replaced-replica'
expect_setup_rejection 'replaced-replica takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-replica --image fixture --fault owner-crash
expect_setup_rejection 'replaced-replica needs an owner, a replica and a node to replace it' \
    'replaced-replica requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-replica --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'replaced-replica names no symptom saved-rows-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-replica --image fixture \
    --expect-failure readings-lost,saved-rows-lost

# --- The scenario's own functions ----------------------------------------------------------------

scenario=replaced-replica
# shellcheck source=surviving-copy-fixture.sh
source "${chaos_dir}/tests/surviving-copy-fixture.sh"
# The run's name, which the record generator writes into every reading's id.
# shellcheck disable=SC2034
run_id=run

# The readings of each step, as the run writes them, and the accepted ledger they make.
for step in first completion; do
    branch_saves_fixture "${step}" "${artifact_dir}/fixtures/replaced-replica-${step}.ndjson"
done
jq -e -s 'map([.branch_name, .sequence]) == [["alpha", 1], ["beta", 1], ["alpha", 2], ["beta", 2]]' \
    "${artifact_dir}/fixtures/replaced-replica-first.ndjson" >/dev/null \
    || fail 'the first step does not interleave two readings of each branch'
jq -e -s 'map([.branch_name, .sequence]) == [["alpha", 3], ["beta", 3], ["alpha", 4], ["beta", 4], ["alpha", 5], ["beta", 5]]' \
    "${artifact_dir}/fixtures/replaced-replica-completion.ndjson" >/dev/null \
    || fail 'the completion step does not interleave three readings of each branch'
cat "${artifact_dir}"/fixtures/replaced-replica-{first,completion}.ndjson >"${exact}"
jq -e -s '(map(.event_id) | unique | length) == 10 and all(.value == .sequence)
    and .[0].event_id == "run-replaced-alpha-1"' "${exact}" >/dev/null \
    || fail 'two readings share an event id, or a value is not its sequence'

# The owner is a follower, the leader takes the place of the other one.
status_head '(none)' >"${reply_file}"
replaced_replica_choose_nodes "${tmp_dir}/nodes" || fail 'a leader with two followers did not give every node its part'
jq -e '. == {owner: "node-1", former: "node-3", spare: "node-2"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail "the parts of the nodes were not recorded: $(cat "${tmp_dir}/nodes.json")"

# The cordon reaches the spare alone and holds once the cluster lists exactly it, and it is lifted
# once the cluster lists none.
cordoned_nodes=node-2
status_head '(none)' >"${reply_file}"
: >"${statements_file}"
replaced_replica_set_cordon "${tmp_dir}" CORDON node-2
[[ "$(cut -d' ' -f3- "${statements_file}" | sed 's/ $//' | paste -sd'|')" == 'CORDON NODE node-2;|SHOW CLUSTER STATUS;' ]] \
    || fail "the cordon was not sent to the spare and checked: $(cat "${statements_file}")"
if replaced_replica_cordoned "${tmp_dir}/cordoned" '(none)'; then fail 'a cordoned node counts as none'; fi
cordoned_nodes=node-2,node-3
status_head '(none)' >"${reply_file}"
if replaced_replica_cordoned "${tmp_dir}/cordoned" node-2; then fail 'two cordoned nodes count as the spare'; fi
cordoned_nodes='(none)'
status_head '(none)' >"${reply_file}"
: >"${statements_file}"
replaced_replica_set_cordon "${tmp_dir}" UNCORDON '(none)'
[[ "$(cut -d' ' -f3- "${statements_file}" | sed 's/ $//' | paste -sd'|')" == 'UNCORDON NODE node-2;|SHOW CLUSTER STATUS;' ]] \
    || fail "the cordon was not lifted from the spare: $(cat "${statements_file}")"

# Both domains read the same input. Each confirms it as its own group, produces to its own topic, and
# prefers the owner before its graph exists.
printf 'done\n' >"${reply_file}"
: >"${statements_file}"
replaced_replica_install "${tmp_dir}" chaos_replaced
replaced_replica_install "${tmp_dir}" chaos_replaced_control
[[ "${surviving_copy_domains[*]}" == 'chaos_replaced chaos_replaced_control' ]] || fail 'an installed domain is not judged'
cmp -s "${artifact_dir}/fixtures/replaced-replica-chaos_replaced.plexus" "${chaos_dir}/fixtures/replaced-replica.plexus" \
    || fail 'the judged domain does not install the fixture as it is'
diff "${artifact_dir}/fixtures/replaced-replica-chaos_replaced.plexus" \
    "${artifact_dir}/fixtures/replaced-replica-chaos_replaced_control.plexus" >"${tmp_dir}/graphs.diff" || true
[[ "$(grep -c '^>' "${tmp_dir}/graphs.diff")" -eq 2 ]] \
    || fail "the control differs from the judged domain in more than its group and its output: $(cat "${tmp_dir}/graphs.diff")"
for domain in chaos_replaced chaos_replaced_control; do
    replaced_replica_select "${domain}"
    [[ "${branch_saves_domain}" == "${domain}" ]] || fail "the steps for ${domain} go to ${branch_saves_domain}"
    grep -Fq "OFFSET BY CONSUMER GROUP '${branch_saves_group}'" "${artifact_dir}/fixtures/replaced-replica-${domain}.plexus" \
        || fail "${domain} does not read as the group whose offsets the run waits for"
    grep -Fq "TOPIC '${branch_saves_output_topic}'" "${artifact_dir}/fixtures/replaced-replica-${domain}.plexus" \
        || fail "${domain} does not produce to the topic the run judges"
    grep -F "nervix-2 ${domain} " "${statements_file}" | cut -d' ' -f3 >"${tmp_dir}/order.txt"
    [[ "$(head -n 3 "${tmp_dir}/order.txt" | paste -sd' ')" == 'CREATE BEGIN; START;' ]] \
        || fail "${domain} is not placed before its graph is installed and started"
done
[[ "$(grep -c "CREATE PLACEMENT replaced_on_owner DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';" "${statements_file}")" -eq 2 ]] \
    || fail 'a domain does not prefer the owner'

# A cluster status with the units of each DOMAIN on OWNER, whose state REPLICA copies, and the
# metrics of node-1 with the COUNT of branches it owns in each DOMAIN.
replaced_status() {
    status_head "$1"
    shift
    local domain owner replica
    while (($# >= 3)); do
        domain="$1" owner="$2" replica="$3"
        shift 3
        printf -- '- domain=%s kind=schema name=replaced_reading owner=- replicas=-\n' "${domain}"
        printf -- '- domain=%s kind=ingestor name=reading_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replica}"
        printf -- '- domain=%s kind=relay name=replaced_input owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=relay name=replaced_totals owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=window_processor name=replaced_window owner=%s replicas=%s\n' "${domain}" "${owner}" "${replica}"
        printf -- '- domain=%s kind=emitter name=totals_out owner=%s replicas=%s\n' "${domain}" "${owner}" "${replica}"
    done
}
node_metrics() {
    [[ "$1" == nervix-1 ]] || fail "the partitions were read from $1, not from the owner"
    cp "${tmp_dir}/metrics.txt" "$2"
}
branches_of() {
    printf 'nervix_branches{domain="%s",parametrizer="by_replaced_key",physical_node_id="node-1"} %s\n' "$@"
}
lost_node='node-3 incarnation=1797997041346139131 since=2026-12-23T03:39:32.028182989Z leader_term=1'
both=(chaos_replaced node-1 node-2 chaos_replaced_control node-1 node-2)

# The owner keeps every unit and partition, one node keeps the copies, and the planned nodes are lost.
branches_of chaos_replaced 2 chaos_replaced_control 2 >"${tmp_dir}/metrics.txt"
in_place() {
    replaced_replica_in_place "${tmp_dir}/placement" "$1" "$2"
}
replaced_status '(none)' "${both[@]}" >"${reply_file}"
in_place node-2 '(none)' || fail 'an owner with the expected replica is not in place'
if in_place node-3 '(none)'; then fail 'another replica passes as the expected one'; fi
if in_place node-2 node-3; then fail 'a loss that was never recorded passes'; fi
replaced_status "${lost_node}" "${both[@]}" >"${reply_file}"
in_place node-2 node-3 || fail 'the planned loss of the former replica was refused'
if in_place node-2 '(none)'; then fail 'a node recorded lost passes as none'; fi
replaced_status "${lost_node}, ${lost_node/node-3/node-1}" "${both[@]}" >"${reply_file}"
if in_place node-2 node-3; then fail 'a second lost node was not noticed'; fi
replaced_status '(none)' chaos_replaced node-1 - chaos_replaced_control node-1 node-2 >"${reply_file}"
if in_place node-2 '(none)'; then fail 'a domain without a replica passes as in place'; fi
replaced_status '(none)' chaos_replaced node-1 node-2,node-3 chaos_replaced_control node-1 node-2 >"${reply_file}"
if in_place node-2 '(none)'; then fail 'a second replica passes as in place'; fi
replaced_status '(none)' chaos_replaced node-1 node-2 chaos_replaced_control node-3 node-2 >"${reply_file}"
if in_place node-2 '(none)'; then fail 'units on another node pass as in place'; fi
replaced_status '(none)' chaos_replaced node-1 node-2 >"${reply_file}"
if in_place node-2 '(none)'; then fail 'a domain without units passes as in place'; fi
replaced_status '(none)' "${both[@]}" >"${reply_file}"
branches_of chaos_replaced 2 >"${tmp_dir}/metrics.txt"
if in_place node-2 '(none)'; then fail 'a partition another node owns passes as in place'; fi
branches_of chaos_replaced 2 chaos_replaced_control 1 >"${tmp_dir}/metrics.txt"
if in_place node-2 '(none)'; then fail 'a partition that misses a branch passes as in place'; fi

# The windows hold exactly the first two readings of each branch, read from every domain.
window_answer() {
    printf 'a client notice\n'
    jq -sc '{outcome: "table", table: "rows", rows: length,
        columns: [{scope: "branch", name: "branch_name"}, {scope: "state", name: "event_id"}, {scope: "state", name: "sequence"}],
        frames: (map({rows: [[{type: "string", value: .branch_name}, {type: "string", value: .event_id}, {type: "i64", value: .sequence}]]})),
        continuation: null}' "$@"
}
mkdir -p "${tmp_dir}"/{chaos_replaced,chaos_replaced_control}
hold() {
    replaced_replica_windows_hold "${tmp_dir}" checked
}
# The readings of the whole run up to the sequence SEQUENCE.
readings_up_to() {
    jq -c --argjson sequence "$1" 'select(.sequence <= $sequence)' "${exact}"
}
first="${artifact_dir}/fixtures/replaced-replica-first.ndjson"
tac "${first}" | window_answer >"${reply_file}"
: >"${statements_file}"
hold || fail 'windows with both readings of each branch were refused'
[[ "$(cut -d' ' -f2 "${statements_file}" | paste -sd' ')" == 'chaos_replaced chaos_replaced_control' ]] \
    || fail "the window of a domain was not read: $(cat "${statements_file}")"
readings_up_to 3 | window_answer >"${reply_file}"
if hold; then fail 'a window with more than the first two readings passes'; fi
readings_up_to 1 | window_answer >"${reply_file}"
if hold; then fail 'a window that misses a reading passes'; fi
window_answer "${first}" "${first}" >"${reply_file}"
if hold; then fail 'a window that holds a reading twice passes'; fi
window_answer "${first}" | jq -Rrs 'split("\n")[1] | fromjson | .continuation = "more"' >"${tmp_dir}/page.txt"
mv "${tmp_dir}/page.txt" "${reply_file}"
if hold; then fail 'an incomplete page passes as the whole window'; fi
printf '{"outcome": "rejected", "rejection": "not_ready"}\n' >"${reply_file}"
if hold; then fail 'a refused read passes as a window'; fi

# --- The judgement -------------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${exact}" >"${tmp_dir}/exact-totals.ndjson"
jq -e -s 'map([.branch_name, .content, .event_id, .total]) == [
    ["alpha", "run-replaced-alpha-1", "run-replaced-alpha-3", 6],
    ["beta", "run-replaced-beta-1", "run-replaced-beta-3", 6]]' "${tmp_dir}/exact-totals.ndjson" >/dev/null \
    || fail 'the readings do not call for one result of the first three in each branch'

# Has the scenario judge a run whose judged domain produced JUDGED and whose control CONTROL.
judge() {
    judge_afresh
    mkdir -p "${artifact_dir}/replaced-replica"/{chaos_replaced,chaos_replaced_control}
    cp "$1" "${tmp_dir}/topic-chaos_replaced_totals"
    cp "$2" "${tmp_dir}/topic-chaos_replaced_control_totals"
    judge_evidence replaced_replica_verify
}
expect_symptoms() {
    local case_name="$1"
    local symptoms="$2"
    [[ "${outcome}" == judged ]] || fail "${case_name} was not judged: $(cat "${tmp_dir}/judge.txt")"
    jq -e --argjson symptoms "${symptoms}" '
        .scenario == "replaced-replica" and .domain == "chaos_replaced"
        and .verdict_file == "replaced-replica/verdict.json" and .symptoms == $symptoms
        and .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)' \
        "${artifact_dir}/results/symptoms.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{verdict, symptoms}' "${artifact_dir}/results/symptoms.json")"
    [[ "$(jq -s length "${recovery_findings_ledger}")" == "$(jq length <<<"${symptoms}")" ]] \
        || fail "${case_name}: the findings do not match the symptoms: $(cat "${recovery_findings_ledger}")"
}

judge "${tmp_dir}/exact-totals.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'windows that went on from both readings' '[]'
jq -e '.verdict == "pass" and .domain == "chaos_replaced_control" and .verdict_file == "replaced-replica/control.json"' \
    "${artifact_dir}/replaced-replica/control.json" >/dev/null || fail 'the control has no verdict of its own'

# A replica without any copy starts both windows from nothing.
jq -c 'select(.sequence > 2)' "${exact}" | results >"${tmp_dir}/started-empty.ndjson"
judge "${tmp_dir}/started-empty.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'windows that started from nothing' '[{"name": "window-results"}, {"name": "readings-lost",
    "readings": ["run-replaced-alpha-1", "run-replaced-beta-1", "run-replaced-alpha-2", "run-replaced-beta-2"]}]'
grep -Fq 'readings-lost run-replaced-alpha-1 run-replaced-beta-1 run-replaced-alpha-2 run-replaced-beta-2; see replaced-replica/verdict.json' \
    "${recovery_findings_ledger}" || fail "the finding does not name the lost readings: $(cat "${recovery_findings_ledger}")"

# A copy of one branch from before its second reading loses that reading alone.
jq -c 'select(.event_id != "run-replaced-beta-2")' "${exact}" | results >"${tmp_dir}/older-copy.ndjson"
judge "${tmp_dir}/older-copy.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'a window that went on from an older copy' \
    '[{"name": "window-results"}, {"name": "readings-lost", "readings": ["run-replaced-beta-2"]}]'

# A result produced twice, one that never came and one with another total each fail the ledger.
{ cat "${tmp_dir}/exact-totals.ndjson"; head -n 1 "${tmp_dir}/exact-totals.ndjson"; } >"${tmp_dir}/repeated-totals.ndjson"
judge "${tmp_dir}/repeated-totals.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'a result produced twice' '[{"name": "window-results"}]'
head -n 1 "${tmp_dir}/exact-totals.ndjson" >"${tmp_dir}/missing-total.ndjson"
judge "${tmp_dir}/missing-total.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'a result that never came' '[{"name": "window-results"}]'
jq -c 'if .branch_name == "beta" then .total += 1 else . end' "${tmp_dir}/exact-totals.ndjson" >"${tmp_dir}/changed-total.ndjson"
judge "${tmp_dir}/changed-total.ndjson" "${tmp_dir}/exact-totals.ndjson"
expect_symptoms 'a result with another total' '[{"name": "window-results"}]'

# A control that lost or repeated anything fails the run as a setup failure without any symptom,
# whatever the judged domain produced.
expect_setup_failure() {
    [[ "${outcome}" == setup ]] || fail "$1 did not fail the setup: $(cat "${tmp_dir}/judge.txt")"
    [[ ! -e "${artifact_dir}/results/symptoms.json" && ! -s "${recovery_findings_ledger}" ]] \
        || fail "$1: a run that judges nothing recorded a symptom"
}
judge "${tmp_dir}/started-empty.ndjson" "${tmp_dir}/started-empty.ndjson"
expect_setup_failure 'a control that lost its readings'
judge "${tmp_dir}/exact-totals.ndjson" "${tmp_dir}/repeated-totals.ndjson"
expect_setup_failure 'a control that produced a result twice'

printf 'replaced-replica self-test passed\n'
