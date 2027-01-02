#!/usr/bin/env bash
set -euo pipefail

# Self-test of the repartition scenario: its option checks and every verdict of
# verify-repartition-evidence.sh, on passing evidence, on a recovery that is not reported or that
# resets replicated state, on a reset a deployment without replicas does not report, and on a
# transition that was not open at the fault or did not retire.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
verifier="${chaos_dir}/verify-repartition-evidence.sh"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'repartition self-test failed: %s\n' "$*" >&2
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

expect_pass() {
    local case_name="$1"
    shift
    "$@" >"${tmp_dir}/pass.out" 2>&1 || fail "${case_name} was rejected: $(cat "${tmp_dir}/pass.out")"
}

expect_failure() {
    local case_name="$1"
    local failure="$2"
    local result="$3"
    shift 3
    local status=0
    "$@" >"${tmp_dir}/failure.out" 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected verdict 1: $(cat "${tmp_dir}/failure.out")"
    jq -e --arg failure "${failure}" 'any(.failures[]; contains($failure))' "${result}" >/dev/null \
        || fail "${case_name} did not report '${failure}': $(jq -c '.failures' "${result}")"
}

expect_usage_error() {
    local case_name="$1"
    shift
    local status=0
    "$@" >/dev/null 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected usage error 2"
}

grep -Fq repartition <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'the scenario list omits repartition'
expect_setup_rejection 'repartition fault is validated' \
    '--fault for repartition must be none, holder-crash, holder-crash-after-claim, claimant-crash or leader-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --fault owner-crash
expect_setup_rejection 'the growth is validated' '--growth must be together or sequential' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --partitioning inherited --growth staggered
expect_setup_rejection 'other scenarios reject the growth' '--growth applies only to repartition' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --growth sequential
expect_setup_rejection 'a declared change grows no Kafka source' \
    '--growth requires --partitioning inherited or inherited-group' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --growth sequential
expect_setup_rejection 'the leader is killed only while the sources disagree' \
    '--fault leader-crash for repartition requires --growth sequential' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --partitioning inherited --fault leader-crash
expect_setup_rejection 'repartition needs three nodes' 'repartition requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --nodes 1
expect_setup_rejection 'the partitioning is validated' '--partitioning must be declared, inherited or inherited-group' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --partitioning direct
expect_setup_rejection 'other scenarios reject the partitioning' '--partitioning applies only to repartition' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --partitioning inherited
expect_setup_rejection 'the state replicas are validated' '--state-replicas must be 0 or 1' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --state-replicas 2
expect_setup_rejection 'other scenarios reject state replicas' '--state-replicas applies only to repartition' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --state-replicas 0
expect_setup_rejection 'a lost state is judged only on a declared holder crash' \
    '--state-replicas 0 requires --partitioning declared and --fault holder-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --state-replicas 0 --fault claimant-crash
expect_setup_rejection 'a settled claim needs a replica to promote' \
    '--fault holder-crash-after-claim requires --partitioning declared and --state-replicas 1' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --state-replicas 0 --fault holder-crash-after-claim
expect_setup_rejection 'a settled claim uses the declared branch layout' \
    '--fault holder-crash-after-claim requires --partitioning declared and --state-replicas 1' \
    "${chaos_dir}/run-baseline.sh" --scenario repartition --image fixture --partitioning inherited --fault holder-crash-after-claim

# Recovery verdicts. Node-3 owned the holding units of both keys, partitions 0 and 2 of four, and
# node-2 their claimants, partitions 4 and 6 of eight. The materialized relay had already claimed
# its rows, so its claimants held them when node-3 was killed.
status_line() {
    printf -- '- domain=chaos_baseline kind=%s name=%s%s owner=%s replicas=%s%s\n' "$@"
}
{
    printf '[schedule]\n'
    status_line client chaos_kafka '' - - ''
    status_line deduplicator chaos_dedup ' unit=partition:0' node-3 node-1 ''
    status_line deduplicator chaos_dedup ' unit=partition:1' node-3 node-2 ''
    status_line deduplicator chaos_dedup ' unit=partition:2' node-3 node-1 ' transition_from=node-1 state_recovery=complete'
    status_line deduplicator chaos_dedup ' unit=partition:4' node-2 node-3 ' transition_from=node-3 state_recovery=complete'
    status_line deduplicator chaos_dedup ' unit=partition:6' node-2 node-3 ''
    status_line relay chaos_profiles ' unit=partition:0' node-3 node-1 ''
    status_line relay chaos_profiles ' unit=partition:2' node-3 node-1 ''
    status_line relay chaos_profiles ' unit=partition:4' node-2 node-3 ''
    status_line relay chaos_profiles ' unit=partition:6' node-2 node-3 ''
    status_line relay chaos_state_records ' unit=partition:2' node-3 - ''
    status_line emitter chaos_counted_emitter '' node-3 node-1 ''
} >"${tmp_dir}/before.txt"
replicated_after() {
    printf '[schedule]\n'
    status_line client chaos_kafka '' - - ''
    status_line deduplicator chaos_dedup ' unit=partition:0' node-1 node-2 ' transition_from=node-3 state_recovery=unverified'
    status_line deduplicator chaos_dedup ' unit=partition:1' node-2 node-1 ' transition_from=node-3 state_recovery=reset resets=branch_lifecycle:missing_checkpoint,deduplicator:expired_branch_metadata'
    status_line deduplicator chaos_dedup ' unit=partition:2' node-1 node-2 ' transition_from=node-3 state_recovery=unverified'
    status_line deduplicator chaos_dedup ' unit=partition:4' node-2 node-1 ' transition_from=node-3 state_recovery=complete'
    status_line deduplicator chaos_dedup ' unit=partition:6' node-2 node-1 ''
    status_line relay chaos_profiles ' unit=partition:0' node-1 node-2 ' transition_from=node-3 state_recovery=unverified'
    status_line relay chaos_profiles ' unit=partition:2' node-1 node-2 ' transition_from=node-3 state_recovery=unverified'
    status_line relay chaos_profiles ' unit=partition:4' node-2 node-1 ''
    status_line relay chaos_profiles ' unit=partition:6' node-2 node-1 ''
    status_line relay chaos_state_records ' unit=partition:2' node-1 - ' transition_from=node-3 state_recovery=reset'
    status_line emitter chaos_counted_emitter '' node-1 node-2 ' transition_from=node-3 state_recovery=unverified'
}
replicated_after >"${tmp_dir}/after.txt"
recovery_layout() {
    local role
    case "$1" in
        holder-crash) role=holder ;;
        claimant-crash) role=claimant ;;
        leader-crash) role=leader ;;
        *) role=none ;;
    esac
    jq -n --arg fault "$1" --arg target "$2" --argjson replicas "$3" --arg role "${role}" '
        {fault: $fault, target: $target, target_role: $role, replicas: $replicas, domain: "chaos_baseline",
         entities: [{kind: "deduplicator", name: "chaos_dedup"}, {kind: "relay", name: "chaos_profiles"},
                    {kind: "relay", name: "chaos_state_records"}, {kind: "emitter", name: "chaos_counted_emitter"}],
         holdings: {deduplicator: {kind: "deduplicator", name: "chaos_dedup",
                                   units: {alpha: "partition:2", beta: "partition:0"}},
                    materialized_relay: {kind: "relay", name: "chaos_profiles",
                                         units: {alpha: "partition:6", beta: "partition:4"}}}}'
}
recovery_layout holder-crash node-3 1 >"${tmp_dir}/recovery-replicated.json"
recovery_verdict() {
    "${verifier}" recovery --layout "$1" --before "${tmp_dir}/before.txt" --after "$2" \
        --result "${tmp_dir}/recovery.json"
}
expect_pass 'replicated holder crash reported every forced recovery' \
    recovery_verdict "${tmp_dir}/recovery-replicated.json" "${tmp_dir}/after.txt"
jq -e '.verdict == "pass" and .moved_units == 7 and .resets == {}
       and .outcomes == {reset: 2, unverified: 5}
       and (.resets_of_units_without_state | map(.unit)) == ["deduplicator chaos_dedup partition:1", "relay chaos_state_records partition:2"]
       and ([.holdings_at_fault[] | select(.on_target) | .unit] == ["deduplicator chaos_dedup partition:2",
                                                                    "deduplicator chaos_dedup partition:0"])' \
    "${tmp_dir}/recovery.json" >/dev/null \
    || fail "the recovery verdict misread a replicated holder crash: $(jq -c '{moved_units, outcomes, resets}' "${tmp_dir}/recovery.json")"
replicated_after | sed 's|partition:2 owner=node-1 replicas=node-2 transition_from=node-3 state_recovery=unverified|partition:2 owner=node-1 replicas=node-2|' \
    >"${tmp_dir}/after-unreported.txt"
expect_failure 'a moved unit without a recovery report' 'reports no forced recovery' "${tmp_dir}/recovery.json" \
    recovery_verdict "${tmp_dir}/recovery-replicated.json" "${tmp_dir}/after-unreported.txt"
replicated_after | sed 's|name=chaos_dedup unit=partition:2 owner=node-1 replicas=node-2 transition_from=node-3 state_recovery=unverified|name=chaos_dedup unit=partition:2 owner=node-1 replicas=node-2 transition_from=node-3 state_recovery=reset resets=branch_aggregated:missing_checkpoint,branch_lifecycle:missing_checkpoint,deduplicator:missing_checkpoint|' \
    >"${tmp_dir}/after-replicated-reset.txt"
expect_failure 'a replicated deployment reset a holding unit' 'reset a unit that held a moving key' \
    "${tmp_dir}/recovery.json" recovery_verdict "${tmp_dir}/recovery-replicated.json" "${tmp_dir}/after-replicated-reset.txt"
jq -e '.resets == {deduplicator: ["alpha"]}' "${tmp_dir}/recovery.json" >/dev/null \
    || fail 'the recovery verdict did not name the reset a replicated deployment reported'
# A holding unit that came back reset without naming its component lost the key all the same.
replicated_after | sed 's|name=chaos_dedup unit=partition:2 owner=node-1 replicas=node-2 transition_from=node-3 state_recovery=unverified|name=chaos_dedup unit=partition:2 owner=node-1 replicas=node-2 transition_from=node-3 state_recovery=reset resets=branch_lifecycle:missing_checkpoint|' \
    >"${tmp_dir}/after-replicated-lifecycle-reset.txt"
expect_failure 'a replicated holding unit reset without its component' 'reset a unit that held a moving key' \
    "${tmp_dir}/recovery.json" recovery_verdict "${tmp_dir}/recovery-replicated.json" \
    "${tmp_dir}/after-replicated-lifecycle-reset.txt"
replicated_after | sed 's|owner=node-1 replicas=node-2 transition_from=node-3|owner=node-3 replicas=node-2 transition_from=node-3|' \
    >"${tmp_dir}/after-stayed.txt"
expect_failure 'a unit still owned by the killed node' 'reports no forced recovery' "${tmp_dir}/recovery.json" \
    recovery_verdict "${tmp_dir}/recovery-replicated.json" "${tmp_dir}/after-stayed.txt"
recovery_layout claimant-crash node-1 1 >"${tmp_dir}/recovery-elsewhere.json"
expect_failure 'a fault on a node that owned no stateful unit' 'owned no stateful unit' "${tmp_dir}/recovery.json" \
    recovery_verdict "${tmp_dir}/recovery-elsewhere.json" "${tmp_dir}/after.txt"
recovery_layout none node-3 1 >"${tmp_dir}/recovery-none.json"
expect_pass 'a run without a fault' recovery_verdict "${tmp_dir}/recovery-none.json" "${tmp_dir}/before.txt"
jq -e '.verdict == "not exercised"' "${tmp_dir}/recovery.json" >/dev/null \
    || fail 'a run without a fault was judged as a recovery'
# The leader is killed for its leadership: when it owned no stateful unit nothing moved and nothing
# is judged, and a stateful unit it did own is judged like any other.
recovery_layout leader-crash node-1 1 >"${tmp_dir}/recovery-leader.json"
expect_pass 'a killed leader that owned no stateful unit' \
    recovery_verdict "${tmp_dir}/recovery-leader.json" "${tmp_dir}/after.txt"
jq -e '.verdict == "not exercised" and .moved_units == 0 and .target_role == "leader"' "${tmp_dir}/recovery.json" >/dev/null \
    || fail "a killed leader that owned nothing was judged: $(jq -c '{verdict, moved_units}' "${tmp_dir}/recovery.json")"
recovery_layout leader-crash node-3 1 >"${tmp_dir}/recovery-leader-owner.json"
expect_pass 'a killed leader whose stateful units reported their forced recovery' \
    recovery_verdict "${tmp_dir}/recovery-leader-owner.json" "${tmp_dir}/after.txt"
jq -e '.verdict == "pass" and .moved_units == 7' "${tmp_dir}/recovery.json" >/dev/null \
    || fail "the units a killed leader owned were not judged: $(jq -c '{verdict, moved_units}' "${tmp_dir}/recovery.json")"
expect_failure 'a killed leader whose moved unit reports no forced recovery' 'reports no forced recovery' \
    "${tmp_dir}/recovery.json" recovery_verdict "${tmp_dir}/recovery-leader-owner.json" "${tmp_dir}/after-unreported.txt"
expect_usage_error 'a recovery layout whose target role contradicts its fault' \
    "${verifier}" recovery --layout <(jq '.target_role = "holder"' "${tmp_dir}/recovery-none.json") \
    --before "${tmp_dir}/before.txt" --after "${tmp_dir}/before.txt" --result "${tmp_dir}/recovery.json"

# Without replicas the units node-3 owned that keep state come back reset: the holders of both keys
# name their deduplicator state, and the emptied holders of the materialized rows name theirs. A
# unit that keeps no state, such as a relay that is not materialized or an emitter, comes back
# unverified, and so may a materialized partition that held no row of a moving key.
lost_after() {
    printf '[schedule]\n'
    status_line deduplicator chaos_dedup ' unit=partition:0' node-1 - " transition_from=node-3 state_recovery=reset resets=branch_aggregated:missing_checkpoint,branch_lifecycle:missing_checkpoint,$1:missing_checkpoint"
    status_line deduplicator chaos_dedup ' unit=partition:1' node-2 - ' transition_from=node-3 state_recovery=reset resets=branch_lifecycle:missing_checkpoint,deduplicator:expired_branch_metadata'
    status_line deduplicator chaos_dedup ' unit=partition:2' node-1 - ' transition_from=node-3 state_recovery=reset resets=branch_aggregated:missing_checkpoint,branch_lifecycle:missing_checkpoint,deduplicator:missing_checkpoint'
    status_line deduplicator chaos_dedup ' unit=partition:4' node-2 - ''
    status_line deduplicator chaos_dedup ' unit=partition:6' node-2 - ''
    status_line relay chaos_profiles ' unit=partition:0' node-1 - ' transition_from=node-3 state_recovery=reset resets=materialized_relay:missing_checkpoint'
    status_line relay chaos_profiles ' unit=partition:2' node-1 - " transition_from=node-3 state_recovery=$2"
    status_line relay chaos_profiles ' unit=partition:4' node-2 - ''
    status_line relay chaos_profiles ' unit=partition:6' node-2 - ''
    status_line relay chaos_state_records ' unit=partition:2' node-1 - ' transition_from=node-3 state_recovery=unverified'
    status_line emitter chaos_counted_emitter '' node-1 - ' transition_from=node-3 state_recovery=unverified'
}
recovery_layout holder-crash node-3 0 >"${tmp_dir}/recovery-lost.json"
lost_after deduplicator 'reset resets=materialized_relay:missing_checkpoint' >"${tmp_dir}/after-lost.txt"
expect_pass 'a holder crash without replicas reported every reset' \
    recovery_verdict "${tmp_dir}/recovery-lost.json" "${tmp_dir}/after-lost.txt"
jq -e '.resets == {deduplicator: ["alpha", "beta"]} and .outcomes == {reset: 5, unverified: 2}' "${tmp_dir}/recovery.json" >/dev/null \
    || fail "the recovery verdict did not derive both reported resets: $(jq -c '{resets, outcomes}' "${tmp_dir}/recovery.json")"
lost_after branch_lifecycle 'reset resets=materialized_relay:missing_checkpoint' >"${tmp_dir}/after-silent.txt"
expect_failure 'a holder that lost a key without naming its component' 'lost it without reporting its reset' \
    "${tmp_dir}/recovery.json" recovery_verdict "${tmp_dir}/recovery-lost.json" "${tmp_dir}/after-silent.txt"
jq -e '.resets == {deduplicator: ["alpha"]}' "${tmp_dir}/recovery.json" >/dev/null \
    || fail 'the recovery verdict reported a reset the status did not name'
lost_after deduplicator unverified >"${tmp_dir}/after-unverified-row-holder.txt"
expect_pass 'a materialized partition without a moving row that came back unverified' \
    recovery_verdict "${tmp_dir}/recovery-lost.json" "${tmp_dir}/after-unverified-row-holder.txt"
sed 's|\(name=chaos_dedup unit=partition:2 owner=node-1 replicas=- transition_from=node-3 state_recovery=\)reset resets=[^ ]*|\1unverified|' \
    "${tmp_dir}/after-lost.txt" >"${tmp_dir}/after-promoted.txt"
grep -Fq 'name=chaos_dedup unit=partition:2 owner=node-1 replicas=- transition_from=node-3 state_recovery=unverified' \
    "${tmp_dir}/after-promoted.txt" || fail 'the promoted holder fixture did not replace the holder report'
expect_failure 'a holder without replicas that reported a promotion' 'lost it without reporting its reset' \
    "${tmp_dir}/recovery.json" recovery_verdict "${tmp_dir}/recovery-lost.json" "${tmp_dir}/after-promoted.txt"
expect_usage_error 'a recovery layout without holdings' \
    "${verifier}" recovery --layout <(jq 'del(.holdings)' "${tmp_dir}/recovery-replicated.json") \
    --before "${tmp_dir}/before.txt" --after "${tmp_dir}/after.txt" --result "${tmp_dir}/recovery.json"
expect_usage_error 'a recovery without a status before the fault' \
    "${verifier}" recovery --layout "${tmp_dir}/recovery-replicated.json" --before "${tmp_dir}/missing.txt" \
    --after "${tmp_dir}/after.txt" --result "${tmp_dir}/recovery.json"

# Transition verdicts. Four partitions grew to eight, both keys still lay in partitions 0 and 2 of
# every lazily claimed entity when the fault began at 10:00:00, and the leader retired the epoch at
# 10:02:30.
describe() {
    local previous="$1"
    local held="$2"
    printf 'parametrizer: chaos_state_branch\nschema: chaos_branch_key\nttl: 5m\nmax branches: 16\n'
    printf 'partitions: 8\npartition shares: 2 in partitions 0-7\npartition epoch: 2\n'
    if [[ -n "${previous}" ]]; then
        printf 'previous partitions: %s\nprevious partition shares: 4 in partitions 0-3\nlabels: {}\n' "${previous}"
        local kind
        for kind in 'deduplicator chaos_dedup' 'window_processor chaos_window'; do
            printf '%s partition 0: owner=node-3 held=%s claiming=0 waiting=0 claimed=0\n' "${kind}" "${held}"
            printf '%s partition 2: owner=node-3 held=1 claiming=0 waiting=0 claimed=0\n' "${kind}"
            printf '%s partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=0\n' "${kind}"
        done
        printf 'relay chaos_profiles partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=1\n'
        printf 'keys pending: %s\nkeys claimed: 1\n' "$((3 + held))"
    else
        printf 'labels: {}\n'
    fi
}
describe 4 1 >"${tmp_dir}/opened.txt"
cp "${tmp_dir}/opened.txt" "${tmp_dir}/at-fault.txt"
describe '' 1 >"${tmp_dir}/retired.txt"
mkdir -p "${tmp_dir}/metrics" "${tmp_dir}/logs"
for node in 1 2 3; do
    {
        printf '# TYPE nervix_parametrizer_partition_epoch gauge\n'
        printf 'nervix_parametrizer_partition_epoch{domain="chaos_baseline",parametrizer="chaos_branch",physical_node_id="node-%s"} 1\n' "${node}"
        printf 'nervix_parametrizer_partition_epoch{domain="chaos_baseline",parametrizer="chaos_state_branch",physical_node_id="node-%s"} 2\n' "${node}"
        printf 'nervix_parametrizer_partition_keys_pending{domain="chaos_baseline",parametrizer="chaos_state_branch",physical_node_id="node-%s"} 0\n' "${node}"
        printf 'nervix_parametrizer_partition_keys_claimed_total{domain="chaos_baseline",parametrizer="chaos_state_branch",physical_node_id="node-%s"} %s\n' "${node}" "$((node - 1))"
    } >"${tmp_dir}/metrics/metrics-nervix-${node}.txt"
    : >"${tmp_dir}/logs/nervix-${node}.log"
done
retirement_line='2026-12-14T10:02:30.806429Z  INFO nervix_server::application::partition_transition: retired a partition transition: every key lies in its partition domain="chaos_baseline" parametrizer="chaos_state_branch" epoch=2 claimed=11'
printf '%s\n' "${retirement_line}" >"${tmp_dir}/logs/nervix-1.log"
jq -n '[{key: {branch_name: "alpha"}, payload: {branch_name: "alpha", profile_version: 3}},
        {key: {branch_name: "beta"}, payload: {branch_name: "beta", profile_version: 3}}]' >"${tmp_dir}/profiles.json"
jq '[.[] | select(.key.branch_name == "alpha")]' "${tmp_dir}/profiles.json" >"${tmp_dir}/profiles-expired.json"
jq -n '{parametrizer: "chaos_state_branch", domain: "chaos_baseline", previous: 4, current: 8, epoch: 2,
        fault: "holder-crash", fault_started_at: "2026-12-14T10:00:00.000000000Z",
        branches: ["alpha", "beta"], profile_version: 3, growth: "together",
        held: [{kind: "deduplicator", name: "chaos_dedup", unit: 2, branch_name: "alpha"},
               {kind: "deduplicator", name: "chaos_dedup", unit: 0, branch_name: "beta"},
               {kind: "window_processor", name: "chaos_window", unit: 2, branch_name: "alpha"},
               {kind: "window_processor", name: "chaos_window", unit: 0, branch_name: "beta"}]}' \
    >"${tmp_dir}/transition.json"
transition_verdict() {
    "${verifier}" transition --layout "${4:-${tmp_dir}/transition.json}" --opened "${tmp_dir}/opened.txt" \
        --at-fault "$1" --retired "$2" --metrics "$3" --logs "${5:-${tmp_dir}/logs}" \
        --profiles "${6:-${tmp_dir}/profiles.json}" --result "${tmp_dir}/transition-result.json"
}
expect_pass 'a transition open at the fault that retired afterwards' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics"
jq -e '.at_fault.keys_pending == "4" and (.held_at_fault | map(.held) | unique) == [1]
       and (.metrics.keys_claimed_total | map(.value) | add) == 3 and .retirement_logs[0].epoch == 2' \
    "${tmp_dir}/transition-result.json" >/dev/null \
    || fail "the transition verdict misread its evidence: $(jq -c '{at_fault, held_at_fault}' "${tmp_dir}/transition-result.json")"
mkdir -p "${tmp_dir}/logs-takeover"
printf '%s\n' "${retirement_line}" >"${tmp_dir}/logs-takeover/nervix-1.log"
for stall in \
    'relay dispatch gate fence did not complete before the local node swap deadline' \
    'a processor this change ends still holds work and has made no progress' \
    "wasm_processor 'chaos_counter' cannot end on this node yet: relay 'chaos_enriched' further down let nothing through for as long as one batch may take, so the rows still held here have nowhere to go"; do
    printf '2026-12-14T10:00:30.000000000Z  WARN %s\n' "${stall}" >"${tmp_dir}/logs-takeover/nervix-2.log"
    expect_failure 'a takeover that used the entity gate deadline even though the transition retired' \
        'a takeover stalled' "${tmp_dir}/transition-result.json" \
        transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
        "${tmp_dir}/transition.json" "${tmp_dir}/logs-takeover"
done
printf '2026-12-14T09:59:30.000000000Z  WARN %s\n' "${stall}" >"${tmp_dir}/logs-takeover/nervix-2.log"
expect_pass 'a stall before the holder was lost does not invalidate the takeover' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    "${tmp_dir}/transition.json" "${tmp_dir}/logs-takeover"
describe 4 0 >"${tmp_dir}/at-fault-claimed.txt"
expect_failure 'a fault after a holding unit gave its key away' 'did not land inside the transition' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault-claimed.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics"
expect_failure 'a transition that never retired' 'did not retire once the cluster was whole' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/at-fault.txt" "${tmp_dir}/metrics"
expect_failure 'a fault after the transition retired' 'transition was not open when the fault began' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/retired.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics"
cp -r "${tmp_dir}/metrics" "${tmp_dir}/metrics-pending"
sed -i 's|^\(nervix_parametrizer_partition_keys_pending{.*chaos_state_branch.*}\) 0$|\1 1|' \
    "${tmp_dir}/metrics-pending/metrics-nervix-2.txt"
expect_failure 'a node that still counted a pending key' 'still reported pending keys' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics-pending"
cp -r "${tmp_dir}/metrics" "${tmp_dir}/metrics-epoch"
sed -i 's|^\(nervix_parametrizer_partition_epoch{.*chaos_state_branch.*}\) 2$|\1 1|' \
    "${tmp_dir}/metrics-epoch/metrics-nervix-3.txt"
expect_failure 'a node still in the previous epoch' 'did not report the retired partition epoch' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics-epoch"
mkdir -p "${tmp_dir}/logs-early"
printf '%s\n' "${retirement_line/10:02:30/09:59:30}" >"${tmp_dir}/logs-early/nervix-1.log"
expect_failure 'a retirement logged before the fault' 'no node logged the retirement' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    "${tmp_dir}/transition.json" "${tmp_dir}/logs-early"
jq '.current = 16 | .previous = 12' "${tmp_dir}/transition.json" >"${tmp_dir}/transition-other.json"
# The held row of beta expired by its TTL instead of moving, which is also how such a transition
# can retire.
expect_failure 'a materialized row lost while the transition retired' 'materialized row did not survive' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    "${tmp_dir}/transition.json" "${tmp_dir}/logs" "${tmp_dir}/profiles-expired.json"
expect_usage_error 'a transition without the rows read after it' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    "${tmp_dir}/transition.json" "${tmp_dir}/logs" "${tmp_dir}/missing-profiles.json"
expect_failure 'a change to another count' 'did not begin the expected partition epoch' \
    "${tmp_dir}/transition-result.json" \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    "${tmp_dir}/transition-other.json"
expect_usage_error 'a transition without metrics' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/missing-metrics"
expect_usage_error 'a transition layout without its fault time' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    <(jq 'del(.fault_started_at)' "${tmp_dir}/transition.json")
expect_usage_error 'a transition layout without its growth' \
    transition_verdict "${tmp_dir}/at-fault.txt" "${tmp_dir}/retired.txt" "${tmp_dir}/metrics" \
    <(jq 'del(.growth)' "${tmp_dir}/transition.json")
expect_usage_error 'the window transcripts of a change that grew together' \
    "${verifier}" transition --layout "${tmp_dir}/transition.json" --opened "${tmp_dir}/opened.txt" \
    --at-fault "${tmp_dir}/at-fault.txt" --retired "${tmp_dir}/retired.txt" --metrics "${tmp_dir}/metrics" \
    --logs "${tmp_dir}/logs" --profiles "${tmp_dir}/profiles.json" --before-close "${tmp_dir}/at-fault.txt" \
    --result "${tmp_dir}/transition-result.json"

# Sequential growth. Two co-producing sources of twelve partitions, read by two instances each for
# brevity, grew one after the other: the first at 09:59:00 and the second at 10:01:00. The leader
# was killed at 10:00:00 and restarted while every reader waited, the epoch of sixteen partitions
# began once the sources agreed, and the new leader retired it at 10:02:30.
sequential_dir="${tmp_dir}/sequential"
mkdir -p "${sequential_dir}/logs"
# DESCRIBE PARAMETRIZER of the previous epoch, which the parametrizer keeps while its sources
# disagree, of the begun epoch and of the retired one.
describe_inherited() {
    printf 'parametrizer: chaos_state_branch\nschema: chaos_branch_key\nttl: 5m\nmax branches: 16\n'
    printf 'partition declaration: INHERITED\n'
    case "$1" in
        previous) printf 'partitions: 12\nexternal partitions: 12\npartition epoch: 1\nlabels: {}\n' ;;
        begun)
            printf 'partitions: 16\nexternal partitions: 16\npartition epoch: 2\nprevious partitions: 12\nlabels: {}\n'
            printf 'deduplicator chaos_dedup partition 7: owner=node-3 held=1 claiming=0 waiting=0 claimed=0\n'
            printf 'keys pending: 1\nkeys claimed: 0\n'
            ;;
        retired) printf 'partitions: 16\nexternal partitions: 16\npartition epoch: 2\nlabels: {}\n' ;;
    esac
}
describe_inherited previous >"${sequential_dir}/at-fault.txt"
cp "${sequential_dir}/at-fault.txt" "${sequential_dir}/before-close.txt"
describe_inherited begun >"${sequential_dir}/opened.txt"
describe_inherited retired >"${sequential_dir}/retired.txt"
# DESCRIBE INGESTOR of both readers, one transcript after the other as the scenario reads them:
# every instance waiting for a coherent topology, except that instance 1 of the state reader reports
# READY and TRANSIENT_ERROR when they are given, or is left out with OMIT. A transcript's metric lines
# follow its last unit block.
readers_transcript() {
    local ready="${1:-false}" transient_error="${2:-waiting for a coherent external partition topology}"
    local omit="${3:-}"
    local reader instance unit_ready unit_error blocks
    for reader in chaos_state_ingestor chaos_profile_ingestor; do
        blocks=()
        for instance in 0 1; do
            unit_ready=false
            unit_error='waiting for a coherent external partition topology'
            if [[ "${reader}" == chaos_state_ingestor && "${instance}" == 1 ]]; then
                [[ "${omit}" != omit ]] || continue
                unit_ready="${ready}"
                unit_error="${transient_error}"
            fi
            blocks+=("$(printf 'ingestor: %s\nkind: INGESTOR\ninstance %s: node=node-%s status=running ready=%s\nstatus: running\nready: %s\nquiesce state: none\ntransient error: %s\nreconnect backoff: -' \
                "${reader}" "${instance}" "$((instance + 2))" "${unit_ready}" "${unit_ready}" "${unit_error}")")
        done
        printf '%s\n\n' "${blocks[0]}"
        if ((${#blocks[@]} > 1)); then
            printf '%s\n' "${blocks[1]}"
        fi
        printf 'messages_total direction=sent relay=chaos_state_records 104\n\n\n'
    done
}
readers_transcript >"${sequential_dir}/readers-at-fault.txt"
cp "${sequential_dir}/readers-at-fault.txt" "${sequential_dir}/readers-before-close.txt"
printf '%s\n' "${retirement_line}" >"${sequential_dir}/logs/nervix-1.log"
: >"${sequential_dir}/logs/nervix-2.log"
# The topology publication failure the new leader logged before the sources agreed counts for nothing.
publication_failure='2026-12-14T09:59:30.000000Z  WARN nervix_server::application::session_service: server error reported to sessions error=partition topology could not be published for domain '"'"'chaos_baseline'"'"': the ownership handoff did not complete kind=ControlPlane'
printf '%s\n' "${publication_failure}" >"${sequential_dir}/logs/nervix-3.log"
jq -n '{parametrizer: "chaos_state_branch", domain: "chaos_baseline", previous: 12, current: 16, epoch: 2,
        fault: "leader-crash", fault_started_at: "2026-12-14T10:00:00.000000000Z",
        branches: ["alpha", "beta"], profile_version: 3, held: [], growth: "sequential",
        window_opened_at: "2026-12-14T09:59:00.000000000Z", window_closed_at: "2026-12-14T10:01:00.000000000Z",
        readers: [{name: "chaos_state_ingestor", units: 2}, {name: "chaos_profile_ingestor", units: 2}]}' \
    >"${sequential_dir}/transition.json"
sequential_verdict() {
    "${verifier}" transition --layout "${sequential_dir}/transition.json" --opened "${sequential_dir}/opened.txt" \
        --at-fault "${1:-${sequential_dir}/at-fault.txt}" --retired "${sequential_dir}/retired.txt" \
        --metrics "${tmp_dir}/metrics" --logs "${5:-${sequential_dir}/logs}" --profiles "${tmp_dir}/profiles.json" \
        --readers-at-fault "${2:-${sequential_dir}/readers-at-fault.txt}" \
        --readers-before-close "${3:-${sequential_dir}/readers-before-close.txt}" \
        --before-close "${4:-${sequential_dir}/before-close.txt}" --result "${tmp_dir}/transition-result.json"
}
expect_pass 'a fault and restart while the sources disagreed, published once they agreed' sequential_verdict
jq -e '.growth == "sequential" and .held_at_fault == null
       and .window.at_fault.previous_layout and .window.at_fault.readers_suspended
       and .window.before_close.previous_layout and .window.before_close.readers_suspended
       and (.window.at_fault.readers | length) == 4 and .window.failed_publications_after_close == []
       and (.failed_publications | length) == 1' \
    "${tmp_dir}/transition-result.json" >/dev/null \
    || fail "the sequential transition verdict misread its evidence: $(jq -c '.window | del(.at_fault.readers, .before_close.readers)' "${tmp_dir}/transition-result.json")"
cp "${sequential_dir}/opened.txt" "${sequential_dir}/at-fault-agreed.txt"
expect_failure 'a fault after the sources agreed' 'had left its previous layout when the fault began' \
    "${tmp_dir}/transition-result.json" sequential_verdict "${sequential_dir}/at-fault-agreed.txt"
readers_transcript true - >"${sequential_dir}/readers-running.txt"
expect_failure 'a fault while a reader was still reading' 'was not waiting for a coherent external partition topology when the fault began' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' "${sequential_dir}/readers-running.txt"
expect_failure 'a reader that resumed before the second source grew' 'once the restarted node was back' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' '' "${sequential_dir}/readers-running.txt"
readers_transcript false 'the broker could not be reached' >"${sequential_dir}/readers-unreachable.txt"
expect_failure 'a reader that waited for something else' 'once the restarted node was back' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' '' "${sequential_dir}/readers-unreachable.txt"
readers_transcript false '' omit >"${sequential_dir}/readers-short.txt"
expect_failure 'a reader that listed fewer units than the layout names' 'when the fault began' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' "${sequential_dir}/readers-short.txt"
cp "${sequential_dir}/opened.txt" "${sequential_dir}/before-close-agreed.txt"
expect_failure 'a parametrizer that left its previous layout before the second source grew' \
    'left its previous layout before the second source grew' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' '' '' "${sequential_dir}/before-close-agreed.txt"
cp -r "${sequential_dir}/logs" "${sequential_dir}/logs-failed"
printf '%s\n' "${publication_failure/09:59:30/10:01:30}" >>"${sequential_dir}/logs-failed/nervix-2.log"
expect_failure 'a failed publication after the sources agreed' 'failed partition topology publication after the second source grew' \
    "${tmp_dir}/transition-result.json" sequential_verdict '' '' '' '' "${sequential_dir}/logs-failed"
expect_usage_error 'a sequential transition without the readers at the fault' \
    "${verifier}" transition --layout "${sequential_dir}/transition.json" --opened "${sequential_dir}/opened.txt" \
    --at-fault "${sequential_dir}/at-fault.txt" --retired "${sequential_dir}/retired.txt" --metrics "${tmp_dir}/metrics" \
    --logs "${sequential_dir}/logs" --profiles "${tmp_dir}/profiles.json" \
    --readers-before-close "${sequential_dir}/readers-before-close.txt" --before-close "${sequential_dir}/before-close.txt" \
    --result "${tmp_dir}/transition-result.json"
expect_usage_error 'a sequential layout without the moment the window closed' \
    "${verifier}" transition --layout <(jq 'del(.window_closed_at)' "${sequential_dir}/transition.json") \
    --opened "${sequential_dir}/opened.txt" --at-fault "${sequential_dir}/at-fault.txt" \
    --retired "${sequential_dir}/retired.txt" --metrics "${tmp_dir}/metrics" --logs "${sequential_dir}/logs" \
    --profiles "${tmp_dir}/profiles.json" --readers-at-fault "${sequential_dir}/readers-at-fault.txt" \
    --readers-before-close "${sequential_dir}/readers-before-close.txt" --before-close "${sequential_dir}/before-close.txt" \
    --result "${tmp_dir}/transition-result.json"

# The scenario's own layouts, reads and placement predicates, through stand-ins for the CLI.
scenario_checks() {
    local partitioning="$1"
    (
        script_dir="${chaos_dir}"
        artifact_dir="${tmp_dir}/scenario-${partitioning}"
        mkdir -p "${artifact_dir}/results"
        repartition_partitioning="${partitioning}"
        node_hosts=(nervix-1 nervix-2 nervix-3)
        cli_host=nervix-1
        # shellcheck source=../repartition-scenario.sh
        source "${chaos_dir}/repartition-scenario.sh"
        status_answer="${tmp_dir}/status-answer.txt"
        describe_answer="${tmp_dir}/describe-answer.txt"
        # The scenario calls these stand-ins through its reads.
        # shellcheck disable=SC2329
        cli_command() {
            [[ "$1" == 'SHOW CLUSTER STATUS;' ]] || fail "unexpected CLI command: $1"
            cat "${status_answer}"
        }
        # shellcheck disable=SC2329
        domain_cli_command() {
            local reader
            case "$1" in
                'DESCRIBE PARAMETRIZER chaos_state_branch;') cat "${describe_answer}" ;;
                'DESCRIBE INGESTOR '*';')
                    reader="${1#DESCRIBE INGESTOR }"
                    cat "${tmp_dir}/ingestor-answer-${reader%;}.txt"
                    ;;
                *) fail "unexpected domain command: $1" ;;
            esac
        }
        [[ "$(repartition_status_entity 'WINDOW PROCESSOR chaos_window')" == 'window_processor chaos_window' \
            && "$(repartition_status_entity 'WASM PROCESSOR chaos_counter')" == 'wasm_processor chaos_counter' \
            && "$(repartition_status_entity 'RELAY chaos_profiles')" == 'relay chaos_profiles' ]] \
            || fail 'the status spelling of an entity differs from SHOW CLUSTER STATUS'
        # Writes a SHOW CLUSTER STATUS answer with COUNT partitions of every stateful entity: the
        # units of CLAIMANT_UNITS on node-2, those at or above PREVIOUS on node-1, every other on
        # node-3, and the ingestors on node-1 or, when they follow their partitions, with them.
        status_with() {
            local count="$1" claimant_units="$2" previous="$3" readers_follow="$4"
            jq -rn --argjson entities "$(repartition_entities_json)" --argjson count "${count}" \
                --argjson claimant "${claimant_units}" --argjson previous "${previous}" \
                --argjson follow "${readers_follow}" '
                def owner($index): if any($claimant[]; . == $index) then "node-2"
                                   elif $index >= $previous then "node-1" else "node-3" end;
                "[schedule]",
                ($entities[] as $entity
                 | if $entity.kind == "ingestor" then
                     (if $follow then range(0; $count) | "- domain=chaos_baseline kind=ingestor name=\($entity.name) unit=instance:\(.) owner=\(owner(.)) replicas=-"
                      else "- domain=chaos_baseline kind=ingestor name=\($entity.name) unit=instance:0 owner=node-1 replicas=node-2" end)
                   elif $entity.kind == "emitter" and $entity.name != "chaos_partitioned_emitter" then
                     "- domain=chaos_baseline kind=emitter name=\($entity.name) owner=node-3 replicas=node-1"
                   elif $entity.kind == "emitter" then
                     (range(0; $count) | "- domain=chaos_baseline kind=emitter name=\($entity.name) unit=instance:\(.) owner=\(owner(.)) replicas=-")
                   else
                     (range(0; $count) | "- domain=chaos_baseline kind=\($entity.kind) name=\($entity.name) unit=partition:\(.) owner=\(owner(.)) replicas=node-1")
                   end)'
        }
        local follow=false claimant_units previous current
        [[ "${partitioning}" != inherited ]] || follow=true
        claimant_units="$(repartition_claimant_units)"
        if [[ "${partitioning}" == declared ]]; then
            previous=4
            current=8
            [[ "${claimant_units}" == '[4,6]' ]] || fail "the declared claimants were ${claimant_units}"
            jq -e '. == {alpha: [2, 6], beta: [0, 4]}' <<<"$(repartition_destinations_json)" >/dev/null \
                || fail "the declared destinations were $(repartition_destinations_json)"
            jq -e 'length == 8 and all(.[]; .kind != "relay")
                   and ([.[] | select(.kind == "deduplicator")] == [{kind: "deduplicator", name: "chaos_dedup", unit: 2, branch_name: "alpha"},
                                                                     {kind: "deduplicator", name: "chaos_dedup", unit: 0, branch_name: "beta"}])' \
                <<<"$(repartition_held_keys)" >/dev/null || fail "the declared held keys were $(repartition_held_keys)"
            jq -e '.materialized_relay.units == {alpha: "partition:6", beta: "partition:4"}
                   and .deduplicator.units == {alpha: "partition:2", beta: "partition:0"}
                   and (keys | length) == 5' <<<"$(repartition_holdings_json)" >/dev/null \
                || fail "the declared holdings were $(repartition_holdings_json)"
            repartition_partition_units 4 >"${tmp_dir}/units-4.txt"
            grep -Fxq 'RELAY chaos_state_records PARTITION 4' "${tmp_dir}/units-4.txt" \
                && grep -Fxq 'EMITTER chaos_partitioned_emitter INSTANCE 4' "${tmp_dir}/units-4.txt" \
                && ! grep -Fq 'chaos_unique_emitter' "${tmp_dir}/units-4.txt" \
                && ! grep -Fq 'INGESTOR' "${tmp_dir}/units-4.txt" \
                && [[ "$(wc -l <"${tmp_dir}/units-4.txt")" -eq 13 ]] \
                || fail "partition 4 was relocated as: $(tr '\n' ',' <"${tmp_dir}/units-4.txt")"
        else
            previous=12
            current=16
            [[ "${claimant_units}" == '[3]' ]] || fail "the inherited claimants were ${claimant_units}"
            jq -e '. == {alpha: [10], beta: [7, 3]}' <<<"$(repartition_destinations_json)" >/dev/null \
                || fail "the inherited destinations were $(repartition_destinations_json)"
            jq -e 'length == 10 and any(.[]; . == {kind: "relay", name: "chaos_profiles", unit: 10, branch_name: "alpha"})' \
                <<<"$(repartition_held_keys)" >/dev/null || fail "the inherited held keys were $(repartition_held_keys)"
            jq -e '.materialized_relay.units == {alpha: "partition:10", beta: "partition:7"}' \
                <<<"$(repartition_holdings_json)" >/dev/null || fail "the inherited holdings were $(repartition_holdings_json)"
            repartition_partition_units 3 >"${tmp_dir}/units-3.txt"
            if [[ "${partitioning}" == inherited ]]; then
                grep -Fxq 'INGESTOR chaos_state_ingestor INSTANCE 3' "${tmp_dir}/units-3.txt" \
                    && grep -Fxq 'INGESTOR chaos_profile_ingestor INSTANCE 3' "${tmp_dir}/units-3.txt" \
                    || fail 'a domain offsets reader instance did not move with its partition'
            elif grep -Fq 'INGESTOR' "${tmp_dir}/units-3.txt"; then
                fail 'a consumer-group reader moved with a partition'
            fi
            # Nothing can be placed before the parametrizer publishes the topology it observed.
            printf 'parametrizer: chaos_state_branch\npartition declaration: INHERITED\npartitions: awaiting topology\npartition shares: awaiting topology\npartition epoch: 1\n' \
                >"${describe_answer}"
            status_with "${previous}" '[]' "${previous}" "${follow}" >"${status_answer}"
            if repartition_topology_published "${tmp_dir}/topology-awaited"; then
                fail 'an inherited parametrizer awaiting its topology counted as published'
            fi
            printf 'parametrizer: chaos_state_branch\npartition declaration: INHERITED\npartitions: 12\nexternal partitions: 12\nidle partitions: none\npartition epoch: 1\n' \
                >"${describe_answer}"
            repartition_topology_published "${tmp_dir}/topology-published" \
                || fail 'a published inherited topology was not recognized'
            status_with $((previous - 1)) '[]' "${previous}" "${follow}" >"${status_answer}"
            if repartition_topology_published "${tmp_dir}/topology-units"; then
                fail 'a topology whose units had not all started counted as published'
            fi
            # A domain offsets reader runs one instance with each of the twelve partitions, a
            # consumer-group reader one unit.
            local reader_units=1
            [[ "${partitioning}" != inherited ]] || reader_units="${previous}"
            jq -e --argjson units "${reader_units}" \
                '. == [{name: "chaos_state_ingestor", units: $units}, {name: "chaos_profile_ingestor", units: $units}]' \
                <<<"$(repartition_readers_json)" >/dev/null || fail "the ${partitioning} readers were $(repartition_readers_json)"
            # Writes the DESCRIBE INGESTOR answer of both readers: every unit waits for a coherent
            # topology on node-3, except the state reader's unit 1, or its single unit, which reports
            # READY and TRANSIENT_ERROR on NODE.
            ingestor_answers() {
                local ready="$1" transient_error="$2" node="$3"
                local reader instance unit_ready unit_error unit_node
                for reader in chaos_state_ingestor chaos_profile_ingestor; do
                    for ((instance = 0; instance < reader_units; instance++)); do
                        unit_ready=false
                        unit_error='waiting for a coherent external partition topology'
                        unit_node=node-3
                        if [[ "${reader}" == chaos_state_ingestor && "${instance}" == $((reader_units == 1 ? 0 : 1)) ]]; then
                            unit_ready="${ready}"
                            unit_error="${transient_error}"
                            unit_node="${node}"
                        fi
                        printf 'ingestor: %s\nkind: INGESTOR\n' "${reader}"
                        if [[ "${partitioning}" == inherited ]]; then
                            printf 'instance %s: node=%s status=running ready=%s\n' "${instance}" "${unit_node}" "${unit_ready}"
                        fi
                        printf 'status: running\nready: %s\ntransient error: %s\n\n' "${unit_ready}" "${unit_error}"
                    done >"${tmp_dir}/ingestor-answer-${reader}.txt"
                done
            }
            ingestor_answers false 'waiting for a coherent external partition topology' node-3
            repartition_readers_waiting nervix-1 "${tmp_dir}/readers-waiting" \
                || fail "${partitioning} readers that all waited for a coherent topology were not recognized"
            grep -Fxq 'ingestor: chaos_profile_ingestor' "${tmp_dir}/readers-waiting.txt" \
                || fail 'the reader transcripts did not keep both readers'
            ingestor_answers true - node-3
            if repartition_readers_waiting nervix-1 "${tmp_dir}/readers-reading"; then
                fail "a ${partitioning} reader that was reading counted as waiting"
            fi
            ingestor_answers false 'waiting for a coherent external partition topology' node-2
            if [[ "${partitioning}" == inherited ]] \
                && repartition_readers_waiting nervix-1 "${tmp_dir}/readers-away" node-2; then
                fail 'an instance on the killed node counted as waiting on a live node'
            fi
            # The window is open while the parametrizer keeps the previous epoch's layout.
            ingestor_answers false 'waiting for a coherent external partition topology' node-3
            printf 'parametrizer: chaos_state_branch\npartition declaration: INHERITED\npartitions: 12\nexternal partitions: 12\npartition epoch: 1\n' \
                >"${describe_answer}"
            repartition_window_open "${tmp_dir}/window" || fail 'an open window was not recognized'
            printf 'parametrizer: chaos_state_branch\npartition declaration: INHERITED\npartitions: 16\nexternal partitions: 16\npartition epoch: 2\nprevious partitions: 12\n' \
                >"${describe_answer}"
            if repartition_window_open "${tmp_dir}/window-closed"; then
                fail 'a begun epoch counted as an open window'
            fi
        fi
        # Before the change: every unit on the holder node, the claimant partitions of an inherited
        # change already on the claimant node.
        local before_claimants='[]'
        [[ "${partitioning}" == declared ]] || before_claimants="${claimant_units}"
        status_with "${previous}" "${before_claimants}" "${previous}" "${follow}" >"${status_answer}"
        repartition_placed node-3 node-2 "${before_claimants}" node-1 "${previous}" "${previous}" \
            "${tmp_dir}/placed-before" || fail "the ${partitioning} placement before the change was refused"
        # After it: the units the change created may run anywhere.
        status_with "${current}" "${claimant_units}" "${previous}" "${follow}" >"${status_answer}"
        repartition_placed node-3 node-2 "${claimant_units}" node-1 "${current}" "${previous}" \
            "${tmp_dir}/placed-after" || fail "the ${partitioning} placement after the change was refused"
        if repartition_placed node-3 node-2 "${claimant_units}" node-1 $((current + 1)) "${previous}" \
            "${tmp_dir}/placed-short"; then
            fail 'a placement without every partition of the count was accepted'
        fi
        sed 's|\(name=chaos_dedup unit=partition:1 owner=\)node-3|\1node-1|' "${status_answer}" >"${tmp_dir}/misplaced.txt"
        cp "${tmp_dir}/misplaced.txt" "${status_answer}"
        if repartition_placed node-3 node-2 "${claimant_units}" node-1 "${current}" "${previous}" \
            "${tmp_dir}/placed-misplaced"; then
            fail 'a unit of a previous partition away from the holder node was accepted'
        fi
        printf 'repartition scenario checks passed for %s\n' "${partitioning}"
    )
}
scenario_checks declared
scenario_checks inherited
scenario_checks inherited-group

# DESCRIBE PARAMETRIZER as the scenario reads it, from the reply of a running declared change.
(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}/describe"
    mkdir -p "${artifact_dir}/results"
    repartition_partitioning=declared
    node_hosts=(nervix-1 nervix-2 nervix-3)
    cli_host=nervix-1
    # shellcheck source=../repartition-scenario.sh
    source "${chaos_dir}/repartition-scenario.sh"
    describe_answer="${tmp_dir}/describe-transition.txt"
    # shellcheck disable=SC2329
    domain_cli_command() {
        cat "${describe_answer}"
    }
    {
        printf 'parametrizer: chaos_state_branch\nschema: chaos_branch_key\nttl: 5m\nmax branches: 16\n'
        printf 'partitions: 8\npartition shares: 2 in partitions 0-7\npartition epoch: 2\n'
        printf 'previous partitions: 4\nprevious partition shares: 4 in partitions 0-3\nlabels: {}\n'
        local_kind=''
        for local_kind in 'deduplicator chaos_dedup' 'window_processor chaos_window' 'wasm_processor chaos_counter' \
            'inferencer chaos_running'; do
            printf '%s partition 0: owner=node-3 held=1 claiming=0 waiting=0 claimed=0\n' "${local_kind}"
            printf '%s partition 2: owner=node-3 held=1 claiming=0 waiting=0 claimed=0\n' "${local_kind}"
            printf '%s partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=0\n' "${local_kind}"
            printf '%s partition 6: owner=node-2 held=0 claiming=0 waiting=0 claimed=0\n' "${local_kind}"
        done
        printf 'relay chaos_profiles partition 0: owner=node-3 held=0 claiming=0 waiting=0 claimed=0\n'
        printf 'relay chaos_profiles partition 4: owner=node-2 held=0 claiming=0 waiting=0 claimed=1\n'
        printf 'parametrizer chaos_state_branch partition 6: owner=node-1 held=0 claiming=0 waiting=0 claimed=1\n'
        printf 'keys pending: 8\nkeys claimed: 3\n'
    } >"${describe_answer}"
    repartition_describe nervix-1 "${tmp_dir}/described" || fail 'the transition description was not read'
    jq -e '.partitions == 8 and .epoch == 2 and .previous == 4 and .keys_pending == 8 and .keys_claimed == 3
           and (.units | length) == 19 and .external_partitions == null
           and (.units[0] == {kind: "deduplicator", name: "chaos_dedup", unit: 0, owner: "node-3",
                              held: 1, claiming: 0, waiting: 0, claimed: 0})' "${tmp_dir}/described.json" >/dev/null \
        || fail "the transition description was misread: $(jq -c 'del(.units)' "${tmp_dir}/described.json")"
    repartition_opened "${tmp_dir}/opened" || fail 'an open transition of the expected counts was not recognized'
    repartition_rows_claimed "${tmp_dir}/rows" || fail 'claimed profile rows were not recognized'
    repartition_keys_in_place "${tmp_dir}/in-place" || fail 'keys still held in their previous partitions were not recognized'
    repartition_claimed_branch=beta
    if repartition_claimed_branch_forgotten "${tmp_dir}/described.json" true; then
        fail 'a branch still held in its previous partition counted as settled'
    fi
    jq '(.units[] | select(.unit == 0) | .held) = 0
        | (.units[] | select(.unit == 4) | .claimed) = 1' \
        "${tmp_dir}/described.json" >"${tmp_dir}/claim-settled.json"
    repartition_claimed_branch_forgotten "${tmp_dir}/claim-settled.json" true \
        || fail 'the settled claim was not recognized while another key remained held'
    jq '(.units[] | select(.name == "chaos_window" and .unit == 0) | .held) = 1' \
        "${tmp_dir}/claim-settled.json" >"${tmp_dir}/claim-resurrected.json"
    if repartition_claimed_branch_forgotten "${tmp_dir}/claim-resurrected.json" false; then
        fail 'a promoted holder that restored the moved branch passed'
    fi
    if repartition_retired "${tmp_dir}/retired"; then
        fail 'a transition with previous partitions counted as retired'
    fi
    sed -i 's|relay chaos_profiles partition 0: owner=node-3 held=0|relay chaos_profiles partition 0: owner=node-3 held=1|' \
        "${describe_answer}"
    if repartition_rows_claimed "${tmp_dir}/rows-held" || repartition_keys_in_place "${tmp_dir}/in-place-held"; then
        fail 'a profile row still held in its previous partition counted as claimed'
    fi
    sed -i 's|relay chaos_profiles partition 0: owner=node-3 held=1|relay chaos_profiles partition 0: owner=node-3 held=0|;
            s|wasm_processor chaos_counter partition 2: owner=node-3 held=1|wasm_processor chaos_counter partition 2: owner=node-3 held=0|' \
        "${describe_answer}"
    if repartition_keys_in_place "${tmp_dir}/in-place-claimed"; then
        fail 'a key already claimed from its previous partition counted as still held'
    fi
    sed -i 's|wasm_processor chaos_counter partition 2: owner=node-3 held=0 claiming=0 waiting=0 claimed=0|wasm_processor chaos_counter partition 2: owner=- unavailable (owner_unavailable)|' \
        "${describe_answer}"
    repartition_describe nervix-1 "${tmp_dir}/described-unavailable" || fail 'an unavailable unit was not read'
    jq -e 'any(.units[]; .name == "chaos_counter" and .unit == 2 and .unavailable == "unavailable (owner_unavailable)")' \
        "${tmp_dir}/described-unavailable.json" >/dev/null || fail 'an unavailable unit was misread'
    printf 'parametrizer: chaos_state_branch\npartitions: 8\npartition epoch: 2\nlabels: {}\n' >"${describe_answer}"
    repartition_retired "${tmp_dir}/retired-now" || fail 'a transition without previous partitions did not count as retired'
    # The SYNC between the change and its fault asks for the copies that take over from the killed
    # node, and for the owner's own where the cluster keeps none.
    CHAOS_REPLICA_COUNT=1
    [[ "$(repartition_change_level)" == 'IN MEMORY TO ALL REPLICAS' ]] \
        || fail "with a replica the change asked for $(repartition_change_level)"
    CHAOS_REPLICA_COUNT=0
    [[ "$(repartition_change_level)" == 'DURABLE TO OWNER' ]] \
        || fail "without replicas the change asked for $(repartition_change_level)"
)

printf 'repartition self-test passed\n'
