#!/usr/bin/env bash
set -eEuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compose_file="${script_dir}/compose.yaml"
fixture_file="${script_dir}/fixtures/baseline.plexus"
fixture_generator="${script_dir}/fixtures/generate-baseline.jq"
# shellcheck source=tool-images.sh
source "${script_dir}/tool-images.sh"
# shellcheck source=docker-event-recording.sh
source "${script_dir}/docker-event-recording.sh"
# shellcheck source=require-jq.sh
source "${script_dir}/require-jq.sh"
# shellcheck source=utc-time.sh
source "${script_dir}/utc-time.sh"
# shellcheck source=image-identity.sh
source "${script_dir}/image-identity.sh"
# shellcheck source=binding-image.sh
source "${script_dir}/binding-image.sh"
# shellcheck source=output-boundary.sh
source "${script_dir}/output-boundary.sh"
# shellcheck source=image-package-check.sh
source "${script_dir}/image-package-check.sh"
# shellcheck source=verifier-self-check.sh
source "${script_dir}/verifier-self-check.sh"
# shellcheck source=instance-owners.sh
source "${script_dir}/instance-owners.sh"
# shellcheck source=expected-failure.sh
source "${script_dir}/expected-failure.sh"

usage() {
    cat <<EOF
usage: just chaos run ${scenario} --image IMAGE [options]

Required:
  --image IMAGE          Already-built Nervix image reference or local image ID.

Options:
  --binding-image IMAGE  Already-built Python binding image of the same source revision;
                         required by the scenarios binding-endpoints and crowded-links.
  --nodes 1|3            Cluster topology (default: 3).
  --records N            Finite fixture size, 1..1000; mixed-instability 1..20000 and by default
                         twice its planned timeline plus 15 minutes of records (default: ${record_count}).
  --artifacts DIR        Artifact root (default: target/chaos).
  --run-id ID            Stable run identifier; generated when omitted.
  --timeout SECONDS      Whole-run bound, 120..3600 (default: ${overall_timeout}); mixed-instability
                         from its duration plus 600 through 21600, by default its duration plus the
                         larger of its duration and 1200, at most 21600.
  --outage-seconds N     Minimum held crash outage, 5..120 (default: ${outage_seconds}).
  --connector-metrics   Qualify zero registration and progress across a three-node
                        ingestor-owner-crash or emitter-owner-crash. Prepare its parser
                        first with just prepare-chaos-metrics.
  pause-resume uses configured 10s/12s Raft election and 15s node detection
  thresholds, with 1s short and 75s failover-length pauses.
  --case CASE            partition-recovery case: all, follower, asymmetric, leader,
                         or quorum-loss (default: ${partition_case}).
  --partition-seconds N  Minimum verified partition window, 20..600 (default: ${partition_seconds}).
  --isolation-seconds N  former-owner-restart window in which the restarted former owner stays
                         isolated before startup admission, 20..600 (default: ${isolation_seconds}).
  --fault FAULT          stateful fault: none, owner-crash, owner-restart-then-crash, owner-pause, owner-partition or
                         cluster-restart; endpoints and lifetimes fault: none, owner-crash,
                         owner-partition or cluster-restart; repartition fault: none,
                         holder-crash, holder-crash-after-claim, claimant-crash, or leader-crash with
                         --growth sequential; moved-branch: cluster-restart (default),
                         holder-crash, claimant-loss or row-claimant-loss;
                         database-failure: node-volume (default) or
                         consensus-volume; binding-endpoints: none, owner-crash,
                         owner-stop or cluster-restart; domain-time fault: none,
                         voter-crash, voter-pause, voter-partition, voter-stop or
                         cluster-restart. One node supports none and cluster-restart (default:
                         ${fault}). backup-fault requires one of owner-crash, leader-crash,
                         owner-partition or rolling-restart, and restore-fault one of
                         leader-crash, leader-partition, owner-crash or reclamation-owner-crash.
  --state-partitions N   Stateful fixture parametrizer partitions: 1 or 4 (default: 1).
  --partitioning KIND    How repartition changes its parametrizer's partitions: declared grows four
                         declared partitions to eight; inherited and inherited-group grow both
                         Kafka sources of inherited partitions from 12 to 16, read with OFFSET BY
                         DOMAIN INSTANCES PER TRANSPORT PARTITION or by one consumer-group reader
                         (default: declared).
  --replaces KIND        What the alteration-handover alteration replaces: a deduplicator holding
                         thousands of branches (deduplicator), or a junction together with the
                         reader of the relay its own error arm sends to (error-arm)
                         (default: deduplicator).
  --kept-records-session persistent|clean
                         Whether the MQTT broker keeps messages without a connected ingestor
                         during kept-records (default: persistent).
  --growth KIND          How an inherited repartition grows its two Kafka sources: together, in
                         one administration request, or sequential, one after the other, with the
                         fault and its restart while their partition counts disagree (default:
                         together).
  --state-replicas N     repartition runtime state replicas: 1, or 0 for a declared holder-crash
                         that loses the holding units' state (default: 1).
  --fault-node NODE      For a three-node stateful or lifetimes owner fault, place the affected
                         work on node-1, node-2 or node-3 before the fault.
  --inspect-state        Read every state inspection family of the stateful graph, beside a
                         reorderer and a correlator, before, during and after a three-node
                         owner-crash, and judge the state each answer holds.
  --fill-data            Give the node of the lifetimes ingestors a small Data, fill it before a
                         three-node owner-crash and hold it full through the fault, so its sources
                         wait for room, then require them to read again.
  --profile NAME         degraded-links profile: all, delay, jitter, random-loss,
                         burst-loss, rate-limit, combined (default: ${degradation_profile}).
  --load-interval-ms N   Fixed producer interval, 100..5000 (default: ${load_interval_ms}).
  --baseline-seconds N   Independent healthy measurement window, 10..120 (default: ${baseline_seconds}).
  --degrade-seconds N    Hold each fault for 10..120 seconds (default: ${degrade_seconds}).
  --drain-seconds N      Per-profile recovery deadline, 10..180 (default: ${drain_seconds}).
  --max-backlog N        Maximum accepted-minus-emitted records (default: ${max_backlog}).
  --max-recovery-backlog N  Maximum backlog after each heal (default: ${max_recovery_backlog}).
  --max-memory-bytes N   Maximum Docker memory per node (default: ${max_memory_bytes}).
  --max-pending N        Maximum public interconnect pending operations (default: ${max_pending}).
  --min-throughput-pct N Minimum recovered output rate as percent of healthy baseline
                         for three consecutive intervals (default: ${min_throughput_pct}).
  --seed N               mixed-instability seed that selects the action plan, and
                         relocate-leader-loss seed that selects where each move's leader kill
                         lands, 0..2147483646 (default: drawn and recorded).
                         relocate-leader-loss plays CHAOS_RELOCATE_LEADER_LOSS_ROUNDS rounds,
                         1..20 (default: 6).
  --duration D           mixed-instability planned fault timeline, as seconds or with an s, m or h
                         suffix, 60s..4h (default: 30m).
  --policy POLICY        mixed-instability quorum policy: preserve-quorum or temporary-quorum-loss
                         (default: preserve-quorum).
  --coverage LIST        mixed-instability FAMILY:ROLE items and quorum-loss the run must exercise
                         (default: every family against the leader and a follower, plus
                         quorum-loss under temporary-quorum-loss).
  --plan FILE            mixed-instability explicit action plan instead of a seeded one.
  --max-memory-bytes, --max-recovery-backlog and --max-pending also bound mixed-instability.
  --expect-failure SYMPTOM[,SYMPTOM...]
                         Record the run against an image that still has the defect as the
                         expected failure: exit 0 only when the scenario's verdict fails as a product
                         failure naming every listed symptom; repeatable. Only a scenario whose
                         verdict names symptoms takes it.$(scenario_symptom_usage)
  --verifier-self-check RECORD
                         Adopt the record of the verifier self-check a suite executed instead of
                         executing tests/self-test.sh; refused unless it passed on this worker,
                         during this boot, for these chaos scripts.
  --keep                 Retain labeled Docker resources after diagnostics.
  -h, --help             Show this help.
EOF
}

setup_error() {
    failure_category=setup
    setup_error_message="$*"
    printf 'chaos setup error: %s\n' "$*" >&2
    exit 2
}

# The symptoms each scenario's verdict can name, which --expect-failure may list. A scenario not
# named here has a verdict that names none, so it cannot be expected to fail.
declare -A scenario_verdict_symptoms=(
    [acknowledgements]='oversized-grant-not-refused source-replay-not-observed healthy-source-unacknowledged healthy-row-wrong-count'
    [graceful-stop]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events stop-not-acknowledged
        stop-reported-cut silent-cut'
    [stopped-intake]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events stop-not-acknowledged
        stop-reported-cut silent-cut'
    [stopped-rate-limit]='unreported-throttle stop-not-acknowledged wrong-orders'
    [rate-limit-skip]='stop-not-acknowledged alteration-refused missing-records
        both-delivered-and-throttled duplicate-records unexpected-records
        unexpected-pause unreported-throttle'
    [rate-limit-pause]='stop-not-acknowledged stop-offset-advanced relocate-refused
        alteration-refused missing-records duplicate-planned-records unexpected-records
        unexpected-throttle unreported-pause unreported-return'
    [stopped-poll]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events stop-not-acknowledged
        stop-reported-cut silent-cut'
    [alteration-handover]='duplicate-records missing-records changed-records unexpected-records
        failed-records-delivered unreported-failures unexpected-message-errors
        negative-acknowledgements emitter-failures error-events alteration-refused domain-rebuilt'
    [relocate-leader-loss]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events window-records-mismatch
        relocation-answer-mismatch relocation-unanswered'
    [key-failures]='duplicate-records missing-records changed-records unexpected-records
        failed-records-delivered unreported-failures unexpected-message-errors
        negative-acknowledgements emitter-failures error-events'
    [correlator-comparison]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events unreported-failures unexpected-message-errors'
    [correlator-takeover]='duplicate-records missing-records changed-records unexpected-records
        unexplained-second-matches'
    [window-result]='window-totals window-ratios window-error-records
        negative-acknowledgements emitter-failures source-replay source-unread'
    [cbor-decimal]='cbor-record-count cbor-values-changed'
    [window-terminal]='window-results negative-acknowledgements emitter-failures'
    [returning-branch]='window-results returning-row-lost'
    [drained-expiry]='branches-expired-holding-work drained-branches-not-expired
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
    [moved-branch]='window-results readings-lost branches-returned rows-lost change-unfinished node-recorded-lost'
    [full-staging]='relay-rows rows-lost lookup-answers lookups-lost'
    [replaced-owner]='window-results readings-lost'
    [returned-replica]='window-results readings-lost'
    [stopped-owner]='stop-disrupted window-results readings-lost'
    [bound-group-stop]='stop-outcome window-results readings-lost'
    [missed-move]='window-results readings-lost change-unfinished'
    [missed-inherited-move]='window-results readings-lost note-results change-unfinished'
    [missed-rows]='rows-hidden rows-changed read-failed rows-left delete-failed report-differs change-unfinished'
    [lost-list-owner]='rows-hidden rows-changed read-failed rows-left delete-failed report-differs change-unfinished'
    [restarted-replica]='window-results readings-lost records-stalled duplicate-records missing-records
        changed-records unexpected-records'
    [blocked-replica]='stale-rows records-stalled duplicate-records missing-records
        changed-records unexpected-records'
    [replaced-state]='window-results readings-lost deduplicator-results inferencer-results guest-results'
    [surviving-copy]='saved-rows-lost saved-rows-changed duplicate-records missing-records
        changed-records unexpected-records'
    [missing-copy]='copies-missing saved-rows-lost saved-rows-changed duplicate-records missing-records
        changed-records unexpected-records'
    [equal-copies]='saved-rows-lost saved-rows-changed duplicate-records missing-records
        changed-records unexpected-records'
    [replaced-replica]='window-results readings-lost'
    [wasm-replica-loss]='guest-total-went-back records-missing-from-total records-counted-twice
        processing-paused duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [wasm-reset-owner-loss]='guest-total-went-back reset-state-returned records-counted-twice
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [wasm-change-before-failover]='guest-total-went-back records-counted-twice no-change-during-outage
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [wasm-state-delete]='sibling-count-broken sibling-count-mismatch target-state-not-cleared
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [held-rows]='missing-records duplicate-records changed-records unexpected-records order-broken'
    [resumed-owner]='missing-records duplicate-records changed-records unexpected-records'
    [lost-relay-owner]='missing-records duplicate-records changed-records unexpected-records'
    [moved-relay-order]='missing-records duplicate-records changed-records unexpected-records
        order-broken move-waited-for-reader'
    [relocated-chain]='chain-readings-lost direct-readings-lost moves-refused chain-results
        direct-results negative-acknowledgements emitter-failures'
    [moved-timers]='duplicate-records missing-records changed-records unexpected-records
        moves-refused negative-acknowledgements emitter-failures'
    [claimed-timers]='duplicate-records missing-records changed-records unexpected-records
        move-refused negative-acknowledgements emitter-failures'
    [unplaced-reader]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [prometheus-exposition]='scrape-failures duplicate-family-exposure family-not-moved
        counter-reset-count-mismatch stale-owner-exposure no-pre-crash-exposure
        negative-acknowledgements emitter-failures'
    [observed-handoff]='change-reported-failed records-stalled duplicate-records missing-records
        changed-records unexpected-records'
    [moved-partition]='branches-forgotten drains-refused duplicate-records missing-records
        changed-records unexpected-records negative-acknowledgements emitter-failures'
    [relay-holds]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
    [moved-rows]='forgotten-rows drains-refused change-not-ended records-stalled
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [interrupted-copy]='payments-forgotten copy-abandoned duplicate-records missing-records
        changed-records unexpected-records negative-acknowledgements emitter-failures'
    [stale-claim]='payments-forgotten duplicate-records missing-records
        changed-records unexpected-records negative-acknowledgements emitter-failures'
    [interrupted-takeover]='payments-forgotten takeover-reset duplicate-records missing-records
        changed-records unexpected-records negative-acknowledgements emitter-failures'
    [long-catalog]='branches-forgotten duplicate-records missing-records changed-records
        unexpected-records negative-acknowledgements emitter-failures'
    [traded-keys]='records-stalled change-not-ended misplaced-records window-results
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [new-keys]='records-stalled change-not-ended misplaced-records window-results
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [late-switch]='branches-forgotten statement-refused change-not-ended refused-not-found
        refused-unavailable unanswered-posts unexpected-answers duplicate-records missing-records
        changed-records unexpected-records negative-acknowledgements emitter-failures'
    [failed-swap]='window-results unexpected-records change-not-ended
        negative-acknowledgements emitter-failures'
    [grown-topic]='forgotten-orders forgotten-rows records-stalled change-not-ended misplaced-records
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [grown-topic-timers]='lost-window-totals late-window-totals records-stalled change-not-ended
        misplaced-records duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [second-growth]='forgotten-orders forgotten-rows records-stalled change-not-ended misplaced-records
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [twice-grown-topic]='forgotten-orders forgotten-rows records-stalled change-not-ended misplaced-records
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [grown-timers]='forgotten-orders forgotten-rows missing-window-totals records-stalled change-not-ended
        misplaced-records misplaced-totals duplicate-records missing-records changed-records
        unexpected-records negative-acknowledgements emitter-failures'
    [restarted-partition]='forgotten-orders forgotten-rows held-after-restart records-stalled change-not-ended misplaced-records
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [reset-moving-keys]='kept-state lost-state reset-failed records-stalled change-not-ended
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [backup-moving-keys]='forgotten-orders forgotten-rows forgotten-rows-only change-not-ended records-stalled
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [paused-endpoint]='statement-refused refused-not-found refused-unavailable unanswered-posts
        unexpected-answers duplicate-records missing-records changed-records unexpected-records'
    [stopped-requests]='statement-refused stop-reported-cut failed-answers unknown-answers
        unanswered-requests unexpected-answers duplicate-records missing-records changed-records
        unexpected-records'
    [stopped-confirmations]='statement-refused stop-reported-cut unconfirmed-positions
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
    [stopped-timers]='statement-refused stop-reported-cut
        duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
    [stopped-retry]='statement-refused unconfirmed-stop-delivery unconfirmed-positions
        duplicate-records missing-records changed-records unexpected-records'
    [iceberg-commit-drop]='committed-records-refused unanswered-posts unexpected-answers missing-records
        duplicate-records drop-refused committed-records-discarded'
    [elasticsearch-rollover]='elasticsearch-ledger-mismatch'
    [bigquery-renewal]='failed-answers missing-rows duplicate-rows changed-rows unexpected-rows
        misdirected-tokens refused-tokens overdue-streams crowded-sign-ins leaked-tokens'
    [snowflake-appends]='statement-refused stop-reported-cut node-stop-failed failed-answers unknown-answers
        unanswered-requests unexpected-answers refused-outside-stop missing-rows duplicate-rows changed-rows
        unexpected-rows unsettled-writes request-id-reused revoked-token-used unexpected-statements
        leaked-tokens'
    [paused-subscriber]='subscription-notices duplicate-records missing-records changed-records
        unexpected-records emitter-duplicate-records emitter-missing-records emitter-changed-records
        emitter-unexpected-records'
    [kept-connections]='statement-refused alteration-refused connection-closed upgrade-refused post-refused
        failed-but-delivered failed-frames refused-but-delivered unanswered-frames unanswered-posts
        reordered-records duplicate-records missing-records changed-records unexpected-records'
    [kept-records]='alteration-refused reordered-records duplicate-records missing-records
        changed-records unexpected-records'
    [altered-instances]='alteration-refused duplicate-records missing-records
        changed-records unexpected-records'
    [crowded-relays]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [crowded-links]='lost-confirmations lost-submissions duplicate-records missing-records
        changed-records unexpected-records'
    [crowded-sender]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [many-rows]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [hostname-handover]='statement-refused mixed-routes hostname-gap released-routes-kept
        hostname-not-taken-over cross-delivery unanswered-posts unexpected-answers
        duplicate-records missing-records changed-records unexpected-records'
    [inferencer-errors]='inferencer-scores inferencer-audit inferencer-error-duplicates
        inferencer-error-records negative-acknowledgements emitter-failures'
    [database-failure]='node-kept-running durable-progress-stalled acknowledged-after-failure
        fatal-exit-unreported'
    [state-defaults]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
    [slow-replica]='duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures'
    [credential-renewal]='reload-outcome-missing reload-outcome-repeated unchanged-reload-changed
        renewal-presented-early renewal-not-applied renewal-not-presented refused-reload-not-reported
        refusal-changed-certificate output-stalled node-restarted cluster-not-whole ownership-moved
        leadership-changed duplicate-records missing-records changed-records unexpected-records
        negative-acknowledgements emitter-failures error-events'
)

# Prints the symptoms the verdict of SCENARIO can name, one per line, or nothing.
scenario_symptom_list() {
    local listed=()
    read -r -d '' -a listed <<<"${scenario_verdict_symptoms[$1]:-}" || true
    ((${#listed[@]} == 0)) || printf '%s\n' "${listed[@]}"
}

# The usage lines that list each scenario's symptoms, in the help's option column.
scenario_symptom_usage() {
    local named
    while IFS= read -r named; do
        [[ -n "${named}" ]] || continue
        printf '\n%s' "$(printf '%s names %s.' "${named}" "$(scenario_symptom_list "${named}" | paste -sd ' ' -)" \
            | fold -s -w 72 | sed 's/ *$//; s/^/                         /')"
    done < <(printf '%s\n' "${!scenario_verdict_symptoms[@]}" | sort)
}

image_ref=""
binding_image_ref=""
scenario="baseline"
node_count=3
nodes_option_set=false
record_count=24
artifact_root="target/chaos"
run_id=""
overall_timeout=900
outage_seconds=8
outage_option_set=false
connector_metrics=false
connector_metrics_python="${CHAOS_METRICS_PYTHON:-${script_dir}/../../target/chaos-metrics/bin/python}"
partition_case=all
partition_seconds=45
partition_option_set=false
isolation_seconds=45
isolation_option_set=false
fault=none
fault_node=""
stateful_partitions=1
stateful_partitions_set=false
repartition_partitioning=declared
repartition_partitioning_set=false
repartition_growth=together
repartition_growth_set=false
repartition_state_replicas=1
repartition_state_replicas_set=false
alteration_replaces=deduplicator
alteration_replaces_set=false
kept_records_session=persistent
kept_records_session_set=false
inspect_state=false
fill_data=false
# The Data of the node a --fill-data run fills, in bytes.
fill_data_bytes=1048576
fault_option_set=false
degradation_profile=all
degradation_option_set=false
load_interval_ms=750
baseline_seconds=15
degrade_seconds=20
drain_seconds=90
max_backlog=200
max_recovery_backlog=20
max_memory_bytes=1073741824
max_pending=128
min_throughput_pct=50
keep_resources=false
mixed_seed=""
mixed_duration=""
mixed_policy=""
mixed_coverage=""
mixed_plan_file=""
# No mixed-instability run, its default bound included, lasts longer than six hours.
mixed_max_timeout=21600
replay_dir=""
# The verifier self-check record of the suite that runs this entry; a standalone run has none and
# executes the check itself.
verifier_record=""
records_option_set=false
timeout_option_set=false
mixed_option_set=false
seed_option_set=false
# A relocate-leader-loss run plays this many rounds, each a move whose leader is killed at the point
# its seed draws; CHAOS_RELOCATE_LEADER_LOSS_ROUNDS chooses another count for a local run.
relocate_leader_loss_rounds=6
relocate_leader_loss_seed=""
limit_option_set=false
# The symptoms --expect-failure names: a run of an image that still has the defect passes as its
# expected failure only when the scenario's verdict fails with every one of them.
expected_failure_symptoms=()
# Every option the command line gave, so a replay can refuse the ones that would change the
# recorded experiment.
given_options=()

while [[ "$#" -gt 0 ]]; do
    given_options+=("$1")
    case "$1" in
        --image)
            [[ "$#" -ge 2 ]] || setup_error '--image requires a value'
            image_ref="$2"
            shift 2
            ;;
        --binding-image)
            [[ "$#" -ge 2 && -n "$2" ]] || setup_error '--binding-image requires a value'
            binding_image_ref="$2"
            shift 2
            ;;
        --scenario)
            [[ "$#" -ge 2 ]] || setup_error '--scenario requires a value'
            scenario="$2"
            if [[ "${scenario}" == degraded-links ]]; then
                record_count=1000
                overall_timeout=2400
            elif [[ "${scenario}" == backup ]]; then
                record_count=1000
                overall_timeout=1800
            elif [[ "${scenario}" == backup-fault || "${scenario}" == restore-fresh-cluster || "${scenario}" == backup-cycles || "${scenario}" == node-file-failure ]]; then
                record_count=1000
                overall_timeout=2400
            elif [[ "${scenario}" == restore-fault || "${scenario}" == restore-volume ]]; then
                record_count=1000
                overall_timeout=2400
            elif [[ "${scenario}" == stateful || "${scenario}" == domain-time || "${scenario}" == repartition \
                || "${scenario}" == database-failure ]]; then
                record_count=1000
                overall_timeout=2700
            elif [[ "${scenario}" == endpoints || "${scenario}" == binding-endpoints \
                || "${scenario}" == held-rows || "${scenario}" == resumed-owner \
                || "${scenario}" == drained-expiry || "${scenario}" == lost-relay-owner \
                || "${scenario}" == moved-relay-order ]]; then
                record_count=1000
                overall_timeout=1800
            elif [[ "${scenario}" == lifetimes ]]; then
                record_count=1000
                overall_timeout=2700
            elif [[ "${scenario}" == graceful-stop || "${scenario}" == stopped-intake \
                || "${scenario}" == stopped-rate-limit || "${scenario}" == rate-limit-skip || "${scenario}" == rate-limit-pause || "${scenario}" == stopped-poll || "${scenario}" == alteration-handover \
                || "${scenario}" == key-failures || "${scenario}" == correlator-comparison \
                || "${scenario}" == relay-holds \
                || "${scenario}" == correlator-takeover || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-timers || "${scenario}" == stopped-retry \
                || "${scenario}" == kept-connections || "${scenario}" == kept-records || "${scenario}" == altered-instances ]]; then
                record_count=1000
                overall_timeout=1800
            elif [[ "${scenario}" == window-result || "${scenario}" == inferencer-errors ]]; then
                record_count=180
                overall_timeout=600
            elif [[ "${scenario}" == relocate-leader-loss ]]; then
                record_count=1000
                overall_timeout=2400
            elif [[ "${scenario}" == window-terminal || "${scenario}" == relocated-chain \
                || "${scenario}" == full-staging \
                || "${scenario}" == backup-moving-keys || "${scenario}" == moved-rows \
                || "${scenario}" == surviving-copy \
                || "${scenario}" == missing-copy || "${scenario}" == equal-copies \
                || "${scenario}" == replaced-replica ]]; then
                record_count=180
                overall_timeout=1800
            elif [[ "${scenario}" == hostname-handover ]]; then
                record_count=1000
                overall_timeout=1800
            elif [[ "${scenario}" == returning-branch || "${scenario}" == moved-branch \
                || "${scenario}" == replaced-owner || "${scenario}" == returned-replica \
                || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move \
                || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica \
                || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop \
                || "${scenario}" == replaced-state \
                || "${scenario}" == observed-handoff || "${scenario}" == moved-partition \
                || "${scenario}" == traded-keys || "${scenario}" == moved-timers \
                || "${scenario}" == claimed-timers \
                || "${scenario}" == unplaced-reader || "${scenario}" == prometheus-exposition \
                || "${scenario}" == new-keys || "${scenario}" == late-switch || "${scenario}" == failed-swap || "${scenario}" == grown-topic \
                || "${scenario}" == grown-topic-timers \
                || "${scenario}" == second-growth || "${scenario}" == twice-grown-topic || "${scenario}" == grown-timers || "${scenario}" == restarted-partition \
                || "${scenario}" == paused-endpoint \
                || "${scenario}" == paused-subscriber || "${scenario}" == crowded-relays \
                || "${scenario}" == interrupted-copy || "${scenario}" == stale-claim \
                || "${scenario}" == interrupted-takeover || "${scenario}" == long-catalog \
                || "${scenario}" == wasm-replica-loss \
                || "${scenario}" == wasm-reset-owner-loss \
                || "${scenario}" == wasm-change-before-failover \
                || "${scenario}" == wasm-state-delete ]]; then
                record_count=180
                overall_timeout=1200
            elif [[ "${scenario}" == crowded-sender ]]; then
                # The load, one record a second, outlasts the routes' hold and the settle bound,
                # which a sender that stops asking uses up. The final boundary ends the load early.
                record_count=600
                overall_timeout=1200
            elif [[ "${scenario}" == stopped-requests ]]; then
                record_count=1000
            elif [[ "${scenario}" == iceberg-commit-drop ]]; then
                # The paced load must outlast the destination's start and the commit's wait.
                record_count=300
                overall_timeout=1200
            elif [[ "${scenario}" == snowflake-appends || "${scenario}" == elasticsearch-rollover \
                || "${scenario}" == bigquery-renewal ]]; then
                # Keep the baseline traffic running through destination setup and the planned changes.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == state-defaults ]]; then
                # The load, one record a second, outlasts the settle bound, which an image that
                # refuses the default uses up. The final boundary ends the load early.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == many-rows ]]; then
                # The load, one record a second, outlasts the settle bound, which an image that
                # loses the bursts uses up. The final boundary ends the load early.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == reset-moving-keys ]]; then
                # The load, one record a second, outlasts every round and the settle bound, which an
                # image that loses readings uses up. The final boundary ends the load early.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == crowded-links || "${scenario}" == binding-rate-limit-pause ]]; then
                # The load, one record a second, outlasts the client, which gives an answer that
                # never comes two minutes. The final boundary ends the load early.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == slow-replica ]]; then
                # The load, one record a second, outlasts the hold and both waits around it. The
                # final boundary ends the load early.
                record_count=1000
                overall_timeout=1200
            elif [[ "${scenario}" == capability-roll || "${scenario}" == parameter-return \
                || "${scenario}" == parameter-live || "${scenario}" == prerequisite-refusal \
                || "${scenario}" == credential-renewal ]]; then
                record_count=1000
                overall_timeout=1800
            fi
            shift 2
            ;;
        --replay)
            [[ "$#" -ge 2 ]] || setup_error '--replay requires a run directory'
            replay_dir="$2"
            shift 2
            ;;
        --nodes)
            [[ "$#" -ge 2 ]] || setup_error '--nodes requires 1, 3 or 4'
            node_count="$2"
            nodes_option_set=true
            shift 2
            ;;
        --records)
            [[ "$#" -ge 2 ]] || setup_error '--records requires a value'
            record_count="$2"
            records_option_set=true
            shift 2
            ;;
        --artifacts)
            [[ "$#" -ge 2 ]] || setup_error '--artifacts requires a directory'
            artifact_root="$2"
            shift 2
            ;;
        --run-id)
            [[ "$#" -ge 2 ]] || setup_error '--run-id requires a value'
            run_id="$2"
            shift 2
            ;;
        --timeout)
            [[ "$#" -ge 2 ]] || setup_error '--timeout requires seconds'
            overall_timeout="$2"
            timeout_option_set=true
            shift 2
            ;;
        --verifier-self-check)
            [[ "$#" -ge 2 && -n "$2" ]] || setup_error '--verifier-self-check requires a record'
            verifier_record="$2"
            shift 2
            ;;
        --seed | --duration | --policy | --coverage | --plan)
            [[ "$#" -ge 2 ]] || setup_error "$1 requires a value"
            case "$1" in
                --seed) mixed_seed="$2"; seed_option_set=true ;;
                --duration) mixed_duration="$2" ;;
                --policy) mixed_policy="$2" ;;
                --coverage) mixed_coverage="$2" ;;
                --plan) mixed_plan_file="$2" ;;
            esac
            mixed_option_set=true
            shift 2
            ;;
        --connector-metrics)
            connector_metrics=true
            shift
            ;;
        --expect-failure)
            [[ "$#" -ge 2 && -n "$2" ]] || setup_error '--expect-failure requires a symptom'
            IFS=, read -r -a listed_symptoms <<<"$2"
            for listed_symptom in "${listed_symptoms[@]}"; do
                [[ -n "${listed_symptom}" ]] || setup_error "--expect-failure lists an empty symptom: $2"
                expected_failure_symptoms+=("${listed_symptom}")
            done
            shift 2
            ;;
        --outage-seconds)
            [[ "$#" -ge 2 ]] || setup_error '--outage-seconds requires a value'
            outage_seconds="$2"
            outage_option_set=true
            shift 2
            ;;
        --case)
            [[ "$#" -ge 2 ]] || setup_error '--case requires a value'
            partition_case="$2"
            partition_option_set=true
            shift 2
            ;;
        --partition-seconds)
            [[ "$#" -ge 2 ]] || setup_error '--partition-seconds requires a value'
            partition_seconds="$2"
            partition_option_set=true
            shift 2
            ;;
        --isolation-seconds)
            [[ "$#" -ge 2 ]] || setup_error '--isolation-seconds requires a value'
            isolation_seconds="$2"
            isolation_option_set=true
            shift 2
            ;;
        --fault)
            [[ "$#" -ge 2 ]] || setup_error '--fault requires a value'
            fault="$2"
            fault_option_set=true
            shift 2
            ;;
        --fault-node)
            [[ "$#" -ge 2 ]] || setup_error '--fault-node requires a node name'
            fault_node="$2"
            shift 2
            ;;
        --state-partitions)
            [[ "$#" -ge 2 ]] || setup_error '--state-partitions requires a count'
            stateful_partitions="$2"
            stateful_partitions_set=true
            shift 2
            ;;
        --partitioning)
            [[ "$#" -ge 2 ]] || setup_error '--partitioning requires a kind'
            repartition_partitioning="$2"
            repartition_partitioning_set=true
            shift 2
            ;;
        --state-replicas)
            [[ "$#" -ge 2 ]] || setup_error '--state-replicas requires a count'
            repartition_state_replicas="$2"
            repartition_state_replicas_set=true
            shift 2
            ;;
        --replaces)
            [[ "$#" -ge 2 ]] || setup_error '--replaces requires a kind'
            alteration_replaces="$2"
            alteration_replaces_set=true
            shift 2
            ;;
        --kept-records-session)
            [[ "$#" -ge 2 ]] || setup_error '--kept-records-session requires a session kind'
            kept_records_session="$2"
            kept_records_session_set=true
            shift 2
            ;;
        --growth)
            [[ "$#" -ge 2 ]] || setup_error '--growth requires a kind'
            repartition_growth="$2"
            repartition_growth_set=true
            shift 2
            ;;
        --inspect-state)
            inspect_state=true
            shift
            ;;
        --fill-data)
            fill_data=true
            shift
            ;;
        --profile | --load-interval-ms | --baseline-seconds | --degrade-seconds | --drain-seconds | --max-backlog | --min-throughput-pct)
            [[ "$#" -ge 2 ]] || setup_error "$1 requires a value"
            case "$1" in
                --profile) degradation_profile="$2" ;;
                --load-interval-ms) load_interval_ms="$2" ;;
                --baseline-seconds) baseline_seconds="$2" ;;
                --degrade-seconds) degrade_seconds="$2" ;;
                --drain-seconds) drain_seconds="$2" ;;
                --max-backlog) max_backlog="$2" ;;
                --min-throughput-pct) min_throughput_pct="$2" ;;
            esac
            degradation_option_set=true
            shift 2
            ;;
        --max-recovery-backlog | --max-memory-bytes | --max-pending)
            [[ "$#" -ge 2 ]] || setup_error "$1 requires a value"
            case "$1" in
                --max-recovery-backlog) max_recovery_backlog="$2" ;;
                --max-memory-bytes) max_memory_bytes="$2" ;;
                --max-pending) max_pending="$2" ;;
            esac
            limit_option_set=true
            shift 2
            ;;
        --keep)
            keep_resources=true
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            setup_error "unknown ${scenario} argument: $1"
            ;;
    esac
done

for command_name in docker jq openssl timeout awk sed grep sort wc date; do
    command -v "${command_name}" >/dev/null 2>&1 \
        || setup_error "required command is unavailable: ${command_name}"
done
chaos_jq_supported || setup_error "the chaos scripts need jq 1.8 or later, not $(chaos_jq_found)"

sha256_of() {
    openssl dgst -sha256 -r "$1" | awk '{ print $1 }'
}

# Loads the experiment a mixed-instability run directory recorded: its Nervix and tool image
# identities, deployment, limits, plan and fixtures. A directory that does not record all of them,
# or whose plan or fixtures no longer match the digests its manifest records, is refused before the
# replay creates anything.
load_replay_settings() {
    [[ -d "${replay_dir}" ]] || setup_error "the replay run directory does not exist: ${replay_dir}"
    replay_dir="$(cd "${replay_dir}" && pwd)"
    local manifest="${replay_dir}/manifest.json"
    [[ -s "${manifest}" ]] || setup_error "the replay run directory has no manifest.json: ${replay_dir}"
    jq -e 'type == "object"' "${manifest}" >/dev/null 2>&1 \
        || setup_error "the replay manifest is not a JSON object: ${manifest}"
    [[ "$(jq -r '.scenario' "${manifest}")" == mixed-instability ]] \
        || setup_error "only mixed-instability runs can be replayed; ${replay_dir} recorded $(jq -r '.scenario // "no scenario"' "${manifest}")"
    local missing
    missing="$(jq -r '
        def digest: type == "string" and test("^[a-f0-9]{64}$");
        [ (if (.resolved_image_id | type == "string" and test("^sha256:[a-f0-9]{64}$")) | not then "the resolved Nervix image" else empty end),
          (if (.requested_image | type == "string" and length > 0) | not then "the requested Nervix image" else empty end),
          (if (.resolved_repo_digests | type == "string") | not then "the Nervix repository digests" else empty end),
          (["kafka", "kcat", "probe", "pumba", "nettools"][] as $tool
           | select(((.tool_images[$tool].reference | type == "string" and test("@sha256:[a-f0-9]{64}$"))
                     and (.tool_images[$tool].image_id | type == "string" and test("^sha256:[a-f0-9]{64}$"))) | not)
           | "the \($tool) image"),
          (if .topology_nodes != 3 then "a three-node topology" else empty end),
          (if (.timeout_seconds | type == "number") | not then "its timeout" else empty end),
          (if (.mixed.plan.sha256 | digest) | not then "the action plan digest" else empty end),
          (if (.mixed.limits | type == "object") | not then "the declared limits" else empty end),
          (if (.mixed.deployment.nodes | type == "object") | not then "the deployment" else empty end),
          (if (.mixed.deployment.load_interval_ms | type == "number" and . >= 1 and . == floor) | not
           then "the load interval" else empty end),
          (if ((.fixtures.input.sha256 | digest) and (.fixtures.input.records | type == "number")) | not
           then "the input fixture" else empty end),
          (if (.fixtures.graph.sha256 | digest) | not then "the Plexus graph" else empty end)
        ] | join(", ")' "${manifest}")"
    [[ -z "${missing}" ]] \
        || setup_error "the replay manifest ${manifest} does not record ${missing}, so the experiment cannot be reconstructed"
    local entry
    for entry in 'mixed/plan.json .mixed.plan.sha256' 'fixtures/input.ndjson .fixtures.input.sha256' \
        'fixtures/baseline.plexus .fixtures.graph.sha256'; do
        local path="${entry%% *}"
        local field="${entry#* }"
        [[ -s "${replay_dir}/${path}" ]] || setup_error "the replay run directory lacks its recorded ${path}"
        local recorded actual
        recorded="$(jq -r "${field}" "${manifest}")"
        actual="$(sha256_of "${replay_dir}/${path}")"
        [[ "${actual}" == "${recorded}" ]] \
            || setup_error "${path} in ${replay_dir} no longer matches the digest its manifest records"
    done
    replay_image_id="$(jq -r '.resolved_image_id' "${manifest}")"
    replay_repo_digests="$(jq -r '.resolved_repo_digests' "${manifest}")"
    image_ref="$(jq -r '.requested_image' "${manifest}")"
    node_count=3
nodes_option_set=false
    record_count="$(jq -r '.fixtures.input.records' "${manifest}")"
    mixed_duration="$(jq -r '.duration_seconds' "${replay_dir}/mixed/plan.json" 2>/dev/null)" || mixed_duration=""
    [[ "${mixed_duration}" =~ ^[0-9]{1,6}$ ]] \
        || setup_error "the recorded action plan of ${replay_dir} has no whole duration_seconds"
    if [[ "${timeout_option_set}" != true ]]; then
        overall_timeout="$(jq -r '.timeout_seconds' "${manifest}")"
    fi
    max_memory_bytes="$(jq -r '.mixed.limits.max_memory_bytes' "${manifest}")"
    max_recovery_backlog="$(jq -r '.mixed.limits.max_recovery_backlog' "${manifest}")"
    max_pending="$(jq -r '.mixed.limits.max_pending' "${manifest}")"
    # The recorded tool references replace the pins checked in now, and the recorded deployment the
    # Compose defaults.
    chaos_kafka_image="$(jq -r '.tool_images.kafka.reference' "${manifest}")"
    chaos_kcat_image="$(jq -r '.tool_images.kcat.reference' "${manifest}")"
    chaos_probe_image="$(jq -r '.tool_images.probe.reference' "${manifest}")"
    chaos_pumba_image="$(jq -r '.tool_images.pumba.reference' "${manifest}")"
    chaos_nettools_image="$(jq -r '.tool_images.nettools.reference' "${manifest}")"
    local tool
    for tool in kafka kcat probe pumba nettools; do
        replay_tool_image_ids["${tool}"]="$(jq -r --arg tool "${tool}" '.tool_images[$tool].image_id' "${manifest}")"
        replay_tool_references["${tool}"]="$(jq -r --arg tool "${tool}" '.tool_images[$tool].reference' "${manifest}")"
    done
    local setting value
    while IFS=$'\t' read -r setting value; do
        export "CHAOS_${setting#NERVIX_}=${value}"
    done < <(jq -r '.mixed.deployment.nodes | to_entries[] | "\(.key)\t\(.value)"' "${manifest}")
    replay_load_interval_ms="$(jq -r '.mixed.deployment.load_interval_ms' "${manifest}")"
    replay_of="$(jq -c --arg directory "${replay_dir}" '{run_id, directory: $directory, status, exit_code,
        final_phase, plan_sha256: .mixed.plan.sha256, seed: .mixed.seed}' "${manifest}")"
}

replay_image_id=""
replay_repo_digests=""
replay_load_interval_ms=""
replay_of=null
declare -A replay_tool_image_ids=()
declare -A replay_tool_references=()
# How a replay found its recorded Nervix image: by its image ID or through a repository digest.
replay_image_match=""
if [[ -n "${replay_dir}" ]]; then
    [[ "${scenario}" == mixed-instability ]] || setup_error 'only mixed-instability runs can be replayed'
    for option in "${given_options[@]}"; do
        case "${option}" in
            --replay | --scenario | --artifacts | --run-id | --timeout | --verifier-self-check | --keep) ;;
            *) setup_error "a replay reuses the experiment its run directory recorded, so ${option} cannot change it" ;;
        esac
    done
    load_replay_settings
fi

[[ -n "${image_ref}" ]] || setup_error '--image is required and must name an already-built Nervix image'
if binding_image_used_by "${scenario}"; then
    [[ -n "${binding_image_ref}" ]] || setup_error "${scenario} requires --binding-image"
elif [[ -n "${binding_image_ref}" ]]; then
    setup_error "--binding-image applies only to ${binding_image_scenarios[*]}"
fi
case "${scenario}" in
    hostname-handover) ;;
    drained-expiry) ;;
    baseline | rolling-restart | leader-crash | follower-crash | ingestor-owner-crash | ingestor-instances-owner-crash | emitter-owner-crash | pause-resume | partition-recovery | degraded-links | backup | backup-cycles | backup-fault | restore-fresh-cluster | restore-fault | restore-volume | stale-follower | former-owner-restart | cluster-restart | stateful | endpoints | binding-endpoints | lifetimes | domain-time | mixed-instability | graceful-stop | stopped-intake | stopped-rate-limit | rate-limit-skip | rate-limit-pause | stopped-poll | alteration-handover | key-failures) ;;
    correlator-comparison | correlator-takeover | window-result | cbor-decimal | window-terminal | returning-branch | relocate-leader-loss | moved-branch | full-staging | replaced-owner | returned-replica | replaced-state | surviving-copy | missing-copy | equal-copies | replaced-replica | observed-handoff | moved-partition | moved-rows | relocated-chain | relay-holds | traded-keys | new-keys | late-switch | failed-swap | grown-topic | grown-topic-timers | second-growth | twice-grown-topic | grown-timers | restarted-partition | paused-endpoint | stopped-requests | stopped-confirmations | stopped-retry | iceberg-commit-drop | paused-subscriber | acknowledgements | inferencer-errors | state-defaults | wasm-replica-loss | wasm-reset-owner-loss | wasm-change-before-failover | wasm-state-delete | crowded-relays | crowded-sender) ;;
    capability-roll | parameter-return | parameter-live | prerequisite-refusal | repartition | database-failure | credential-renewal | password-rotation | user-access | user-deletion) ;;
    slow-replica) ;;
    restarted-replica | blocked-replica) ;;
    stopped-owner | bound-group-stop) ;;
    moved-timers | claimed-timers | stopped-timers) ;;
    unplaced-reader) ;;
    prometheus-exposition) ;;
    many-rows) ;;
    reset-moving-keys) ;;
    crowded-links | binding-rate-limit-pause) ;;
    held-rows | resumed-owner | lost-relay-owner | moved-relay-order | backup-moving-keys | missed-move | missed-inherited-move | missed-rows | lost-list-owner) ;;
    interrupted-copy | stale-claim | interrupted-takeover | long-catalog) ;;
    snowflake-appends | elasticsearch-rollover | elasticsearch-rotation | bigquery-renewal) ;;
    kept-connections | kept-records | altered-instances | node-file-failure) ;;
    *) setup_error "unknown scenario: ${scenario}" ;;
esac
# The node-settings scenarios start every node through node-launch.sh, which applies the settings
# the controller chose for each node's next process. So does backup-moving-keys, whose nodes run with
# settings of their own from their first start.
node_settings_scenario=false
case "${scenario}" in
    capability-roll | parameter-return | parameter-live | prerequisite-refusal | backup-moving-keys) node_settings_scenario=true ;;
esac
# An expected failure names symptoms of the scenario's own verdict; a scenario whose verdict names
# none cannot be expected to fail.
if ((${#expected_failure_symptoms[@]} > 0)); then
    scenario_symptoms="$(scenario_symptom_list "${scenario}")"
    [[ -n "${scenario_symptoms}" ]] \
        || setup_error "--expect-failure applies only to a scenario whose verdict names symptoms, not ${scenario}"
    for expected_symptom in "${expected_failure_symptoms[@]}"; do
        grep -Fxq -- "${expected_symptom}" <<<"${scenario_symptoms}" \
            || setup_error "${scenario} names no symptom ${expected_symptom}; it names $(paste -sd ' ' - <<<"${scenario_symptoms}")"
    done
fi
if [[ "${scenario}" == interrupted-takeover ]]; then
    if [[ "${nodes_option_set}" != true ]]; then
        node_count=4
    fi
    [[ "${node_count}" == "4" ]] || setup_error 'interrupted-takeover requires --nodes 4'
else
    [[ "${node_count}" == "1" || "${node_count}" == "3" ]] \
        || setup_error '--nodes must be 1 or 3'
fi
if [[ "${connector_metrics}" == true ]]; then
    [[ "${node_count}" == 3 && "${record_count}" =~ ^[0-9]+$ && "${record_count}" -ge 3 ]] \
        || setup_error '--connector-metrics requires three nodes and at least three records'
    case "${scenario}" in
        ingestor-owner-crash | emitter-owner-crash) ;;
        *) setup_error '--connector-metrics requires an ingestor-owner-crash or emitter-owner-crash' ;;
    esac
    [[ -x "${connector_metrics_python}" ]] \
        || setup_error 'prepare the Prometheus parser first with just prepare-chaos-metrics'
    timeout --kill-after=5s 20s "${connector_metrics_python}" -c 'from importlib.metadata import version; assert version("prometheus-client") == "0.26.0"' \
        || setup_error 'the prepared Prometheus parser must be version 0.26.0'
fi
# The restart, recovery, stateful, endpoints, lifetimes, domain-time, mixed-instability, backup
# fault and restore scenarios share their traffic, findings and exit handling.
if [[ "${scenario}" == ingestor-instances-owner-crash ]]; then
    fixture_file="${script_dir}/fixtures/instances.plexus"
fi

recovery_scenario=false
if [[ "${stateful_partitions_set}" == true && "${scenario}" != stateful ]]; then
    setup_error '--state-partitions applies only to stateful'
fi
case "${stateful_partitions}" in
    1 | 4) ;;
    *) setup_error '--state-partitions must be 1 or 4' ;;
esac
if [[ "${repartition_partitioning_set}" == true && "${scenario}" != repartition ]]; then
    setup_error '--partitioning applies only to repartition'
fi
case "${repartition_partitioning}" in
    declared | inherited | inherited-group) ;;
    *) setup_error '--partitioning must be declared, inherited or inherited-group' ;;
esac
if [[ "${repartition_state_replicas_set}" == true && "${scenario}" != repartition ]]; then
    setup_error '--state-replicas applies only to repartition'
fi
if [[ "${alteration_replaces_set}" == true && "${scenario}" != alteration-handover ]]; then
    setup_error '--replaces applies only to alteration-handover'
fi
case "${alteration_replaces}" in
    deduplicator | error-arm) ;;
    *) setup_error '--replaces must be deduplicator or error-arm' ;;
esac
if [[ "${kept_records_session_set}" == true && "${scenario}" != kept-records ]]; then
    setup_error '--kept-records-session applies only to kept-records'
fi
case "${kept_records_session}" in
    persistent | clean) ;;
    *) setup_error '--kept-records-session must be persistent or clean' ;;
esac
if [[ "${repartition_growth_set}" == true && "${scenario}" != repartition ]]; then
    setup_error '--growth applies only to repartition'
fi
case "${repartition_growth}" in
    together | sequential) ;;
    *) setup_error '--growth must be together or sequential' ;;
esac
# Only Kafka sources grow, so only an inherited repartition says how.
if [[ "${repartition_growth_set}" == true && "${repartition_partitioning}" == declared ]]; then
    setup_error '--growth requires --partitioning inherited or inherited-group'
fi
case "${repartition_state_replicas}" in
    0 | 1) ;;
    *) setup_error '--state-replicas must be 0 or 1' ;;
esac
case "${scenario}" in
    hostname-handover) recovery_scenario=true ;;
    drained-expiry) recovery_scenario=true ;;
    stale-follower | former-owner-restart | cluster-restart | stateful | endpoints | binding-endpoints | lifetimes | domain-time | mixed-instability | backup-fault | restore-fresh-cluster | restore-fault | restore-volume | graceful-stop | stopped-intake | stopped-rate-limit | rate-limit-skip | rate-limit-pause | stopped-poll | alteration-handover | key-failures) recovery_scenario=true ;;
    correlator-comparison | correlator-takeover | window-result | cbor-decimal | window-terminal | returning-branch | relocate-leader-loss | moved-branch | full-staging | replaced-owner | returned-replica | replaced-state | surviving-copy | missing-copy | equal-copies | replaced-replica | observed-handoff | moved-partition | moved-rows | relocated-chain | relay-holds | traded-keys | new-keys | late-switch | failed-swap | grown-topic | grown-topic-timers | second-growth | twice-grown-topic | grown-timers | restarted-partition | paused-endpoint | stopped-requests | stopped-confirmations | stopped-retry | iceberg-commit-drop | paused-subscriber | acknowledgements | inferencer-errors | state-defaults | wasm-replica-loss | wasm-reset-owner-loss | wasm-change-before-failover | wasm-state-delete | crowded-relays | crowded-sender) recovery_scenario=true ;;
    repartition | database-failure | node-file-failure | credential-renewal | password-rotation | user-access | user-deletion) recovery_scenario=true ;;
    slow-replica) recovery_scenario=true ;;
    restarted-replica | blocked-replica) recovery_scenario=true ;;
    stopped-owner | bound-group-stop) recovery_scenario=true ;;
    moved-timers | claimed-timers | stopped-timers) recovery_scenario=true ;;
    unplaced-reader) recovery_scenario=true ;;
    prometheus-exposition) recovery_scenario=true ;;
    many-rows) recovery_scenario=true ;;
    reset-moving-keys) recovery_scenario=true ;;
    crowded-links | binding-rate-limit-pause) recovery_scenario=true ;;
    held-rows | resumed-owner | lost-relay-owner | moved-relay-order | missed-move | missed-inherited-move | missed-rows | lost-list-owner) recovery_scenario=true ;;
    interrupted-copy | stale-claim | interrupted-takeover | long-catalog) recovery_scenario=true ;;
    snowflake-appends | elasticsearch-rollover | elasticsearch-rotation | bigquery-renewal) recovery_scenario=true ;;
    kept-connections | kept-records | altered-instances) recovery_scenario=true ;;
esac
if [[ "${node_settings_scenario}" == true ]]; then
    recovery_scenario=true
fi
# The backup scenarios install the backup form of the baseline graph, whose Kafka ingestor keeps
# domain-owned offsets instead of a consumer group.
backup_graph=false
case "${scenario}" in
    backup | backup-cycles | backup-fault | restore-fresh-cluster | restore-fault | restore-volume | node-file-failure) backup_graph=true ;;
esac
# The backup scenarios without node faults, and the restore scenarios, also install a deduplicator
# and a detached window on the backup graph's relay. Their archives carry that state, and the runs
# that crash no node judge its outputs exactly after backups and restores.
backup_state_graph=false
case "${scenario}" in
    backup-cycles | restore-fresh-cluster | restore-fault | restore-volume) backup_state_graph=true ;;
esac
# The restore scenarios also install fixtures/restore-state.plexus, a WASM processor whose guest
# saves this many padded bytes for every branch. A restore-fault archive holds its staging long
# enough to inject the fault. A restore-volume archive measures staging during concurrent restores
# of 40 MiB guest saves.
restore_guest_bytes=""
case "${scenario}" in
    restore-fault) restore_guest_bytes=$((2 * 1024 * 1024)) ;;
    restore-volume) restore_guest_bytes=$((40 * 1024 * 1024)) ;;
esac
# Every scenario that injects a fault drives Pumba through the local Docker daemon. A credential
# renewal only signals its nodes, through Docker itself.
uses_pumba=true
case "${scenario}" in
    password-rotation | user-access | user-deletion) uses_pumba=false ;;
    baseline | backup | backup-cycles | restore-fresh-cluster | restore-volume | stopped-intake | stopped-rate-limit | stopped-poll | alteration-handover | key-failures | correlator-comparison | window-result | cbor-decimal | traded-keys | new-keys | grown-topic | grown-topic-timers | second-growth | twice-grown-topic | grown-timers | restarted-partition | paused-endpoint | stopped-requests | iceberg-commit-drop | parameter-live | acknowledgements | inferencer-errors | state-defaults | credential-renewal | crowded-relays) uses_pumba=false ;;
    slow-replica) uses_pumba=false ;;
    moved-timers) uses_pumba=false ;;
    unplaced-reader) uses_pumba=false ;;
    many-rows) uses_pumba=false ;;
    reset-moving-keys) uses_pumba=false ;;
    crowded-links) uses_pumba=false ;;
    snowflake-appends | elasticsearch-rollover | elasticsearch-rotation | bigquery-renewal) uses_pumba=false ;;
    kept-connections | node-file-failure | moved-relay-order) uses_pumba=false ;;
esac
if [[ "${scenario}" != baseline && "${scenario}" != backup && "${scenario}" != backup-cycles && "${scenario}" != rolling-restart && "${scenario}" != leader-crash && "${scenario}" != cluster-restart && "${scenario}" != stateful && "${scenario}" != endpoints && "${scenario}" != binding-endpoints && "${scenario}" != lifetimes && "${scenario}" != domain-time && "${scenario}" != stopped-intake && "${scenario}" != stopped-rate-limit && "${scenario}" != stopped-poll && "${scenario}" != alteration-handover && "${scenario}" != correlator-comparison && "${scenario}" != correlator-takeover && "${scenario}" != returning-branch && "${scenario}" != moved-branch && "${scenario}" != traded-keys && "${scenario}" != grown-topic && "${scenario}" != grown-topic-timers && "${scenario}" != second-growth && "${scenario}" != twice-grown-topic && "${scenario}" != grown-timers && "${scenario}" != restarted-partition && "${scenario}" != reset-moving-keys && "${scenario}" != paused-endpoint && "${scenario}" != stopped-requests && "${scenario}" != iceberg-commit-drop && "${scenario}" != kept-connections \
    && "${scenario}" != full-staging && "${scenario}" != cbor-decimal && "${scenario}" != interrupted-takeover \
    && "${scenario}" != snowflake-appends && "${node_count}" != 3 ]]; then
    setup_error "${scenario} requires --nodes 3"
fi
# A database-failure run fills a database volume; without --fault it fills the node database's.
if [[ "${scenario}" == database-failure && "${fault_option_set}" != true ]]; then
    fault='node-volume'
fi
# A moved-branch run always crashes nodes; without --fault it crashes every one.
if [[ "${scenario}" == moved-branch && "${fault_option_set}" != true ]]; then
    fault='cluster-restart'
fi
# A drained-expiry run always cuts its destination off from the emitters' node.
if [[ "${scenario}" == drained-expiry ]]; then
    fault='destination-partition'
fi
case "${scenario}" in
    database-failure)
        case "${fault}" in
            node-volume | consensus-volume) ;;
            *) setup_error "--fault for database-failure must be node-volume or consensus-volume, not ${fault}" ;;
        esac
        ;;
    stateful)
        case "${fault}" in
            owner-restart-then-crash)
                [[ "${node_count}" == 3 ]] || setup_error 'owner-restart-then-crash requires three nodes' ;;
            none | owner-crash | owner-pause | owner-partition | cluster-restart) ;;
            *) setup_error "--fault for stateful must be none, owner-crash, owner-restart-then-crash, owner-pause, owner-partition or cluster-restart, not ${fault}" ;;
        esac
        ;;
    repartition)
        case "${fault}" in
            none | holder-crash | holder-crash-after-claim | claimant-crash | leader-crash) ;;
            *) setup_error "--fault for repartition must be none, holder-crash, holder-crash-after-claim, claimant-crash or leader-crash, not ${fault}" ;;
        esac
        # The leader is killed for the topology it observes and publishes while the sources disagree.
        [[ "${fault}" != leader-crash || "${repartition_growth}" == sequential ]] \
            || setup_error '--fault leader-crash for repartition requires --growth sequential'
        if [[ "${fault}" == holder-crash-after-claim ]]; then
            [[ "${repartition_partitioning}" == declared && "${repartition_state_replicas}" == 1 ]] \
                || setup_error '--fault holder-crash-after-claim requires --partitioning declared and --state-replicas 1'
        fi
        ;;
    moved-branch)
        case "${fault}" in
            cluster-restart | holder-crash | claimant-loss | row-claimant-loss) ;;
            *) setup_error "--fault for moved-branch must be cluster-restart, holder-crash, claimant-loss or row-claimant-loss, not ${fault}" ;;
        esac
        ;;
    binding-endpoints)
        case "${fault}" in
            none | owner-crash | owner-stop | cluster-restart) ;;
            *) setup_error "--fault for binding-endpoints must be none, owner-crash, owner-stop or cluster-restart, not ${fault}" ;;
        esac
        ;;
    endpoints | lifetimes)
        case "${fault}" in
            none | owner-crash | owner-partition | cluster-restart) ;;
            *) setup_error "--fault for ${scenario} must be none, owner-crash, owner-partition or cluster-restart, not ${fault}" ;;
        esac
        ;;
    domain-time)
        case "${fault}" in
            none | voter-crash | voter-pause | voter-partition | voter-stop | cluster-restart) ;;
            *) setup_error "--fault for domain-time must be none, voter-crash, voter-pause, voter-partition, voter-stop or cluster-restart, not ${fault}" ;;
        esac
        ;;
    backup-fault)
        case "${fault}" in
            owner-crash | leader-crash | owner-partition | rolling-restart) ;;
            *) setup_error "--fault for backup-fault must be owner-crash, leader-crash, owner-partition or rolling-restart, not ${fault}" ;;
        esac
        ;;
    restore-fault)
        case "${fault}" in
            leader-crash | leader-partition | owner-crash | reclamation-owner-crash) ;;
            *) setup_error "--fault for restore-fault must be leader-crash, leader-partition, owner-crash or reclamation-owner-crash, not ${fault}" ;;
        esac
        ;;
    *)
        [[ "${fault_option_set}" != true ]] \
            || setup_error '--fault applies only to stateful, repartition, moved-branch, database-failure, endpoints, binding-endpoints, lifetimes, domain-time, backup-fault and restore-fault'
        ;;
esac
if [[ "${node_count}" == 1 && "${fault}" != none && "${fault}" != cluster-restart ]]; then
    setup_error "${fault} requires --nodes 3; one node supports none and cluster-restart"
fi
if [[ -n "${fault_node}" ]]; then
    case "${fault_node}" in
        node-1 | node-2 | node-3) ;;
        *) setup_error '--fault-node must be node-1, node-2 or node-3' ;;
    esac
    [[ "${node_count}" == 3 && ( "${scenario}" == stateful || "${scenario}" == lifetimes ) ]] \
        || setup_error '--fault-node requires a three-node stateful or lifetimes run'
    [[ "${fault}" == owner-crash || "${fault}" == owner-partition ]] \
        || setup_error '--fault-node requires an owner-crash or owner-partition fault'
fi
# The database-failure deployment isolates nervix-3's database on its own volume, so the stateful
# work goes there, and the volume's holder and its other volumes are run-owned volumes too.
run_volume_count="${node_count}"
if [[ "${scenario}" == database-failure ]]; then
    fault_node='node-3'
    case "${fault}" in
        node-volume) run_volume_count=$((node_count + 3)) ;;
        consensus-volume) run_volume_count=$((node_count + 2)) ;;
    esac
elif [[ "${scenario}" == node-file-failure ]]; then
    run_volume_count=$((node_count * 3))
fi
# A moved-branch run that crashes all three nodes starts the last one late, once the others were told
# that its name does not exist. Its nodes ask a name server of the run's own, so what they are told
# never depends on the host's.
own_name_server=false
if [[ "${scenario}" == moved-branch && "${fault}" == cluster-restart && "${node_count}" == 3 ]]; then
    own_name_server=true
fi
# Without state replicas a repartition run loses the state of the units its fault kills, which only
# the holders of a declared change are judged for.
if [[ "${repartition_state_replicas}" == 0 ]]; then
    [[ "${repartition_partitioning}" == declared && "${fault}" == holder-crash ]] \
        || setup_error '--state-replicas 0 requires --partitioning declared and --fault holder-crash'
fi
# Inspection reads the stateful graph through a survivor while its owner is down, so it needs the
# three-node owner crash.
if [[ "${inspect_state}" == true ]]; then
    [[ "${scenario}" == stateful ]] || setup_error '--inspect-state applies only to stateful'
    [[ "${node_count}" == 3 && "${fault}" == owner-crash ]] \
        || setup_error '--inspect-state requires --nodes 3 and --fault owner-crash'
fi
# The filled node keeps its sources waiting while the owner of the state is down, so it must be
# another node than the crashed one.
if [[ "${fill_data}" == true ]]; then
    [[ "${scenario}" == lifetimes ]] || setup_error '--fill-data applies only to lifetimes'
    [[ "${node_count}" == 3 && "${fault}" == owner-crash ]] \
        || setup_error '--fill-data requires --nodes 3 and --fault owner-crash'
fi
if [[ "${scenario}" == pause-resume && "${outage_option_set}" == true ]]; then
    setup_error 'pause-resume selects its own finite durations; --outage-seconds is for crash scenarios'
fi
if [[ "${scenario}" == partition-recovery && "${outage_option_set}" == true ]]; then
    setup_error 'partition-recovery holds partitions, not outages; --outage-seconds is for crash scenarios'
fi
if [[ "${scenario}" != partition-recovery && "${partition_option_set}" == true ]]; then
    setup_error '--case and --partition-seconds apply only to partition-recovery'
fi
if [[ ( "${scenario}" == stale-follower || "${scenario}" == former-owner-restart ) && "${outage_option_set}" == true ]]; then
    setup_error "${scenario} holds its outage until its recovery conditions; --outage-seconds is for crash and cluster-restart scenarios"
fi
if [[ "${scenario}" == restore-volume && "${outage_option_set}" == true ]]; then
    setup_error 'restore-volume injects no fault; --outage-seconds is for crash scenarios'
fi
if [[ "${node_settings_scenario}" == true && "${outage_option_set}" == true ]]; then
    setup_error "${scenario} holds each node down until its own conditions; --outage-seconds is for crash and cluster-restart scenarios"
fi
if [[ "${scenario}" == credential-renewal && "${outage_option_set}" == true ]]; then
    setup_error 'credential-renewal stops no node; --outage-seconds is for crash and cluster-restart scenarios'
fi
if [[ "${scenario}" == restore-fault && "${fault}" == leader-partition && "${outage_option_set}" == true ]]; then
    setup_error 'leader-partition holds its isolation until the restore ends; --outage-seconds is for the crash faults'
fi
if [[ "${scenario}" != former-owner-restart && "${isolation_option_set}" == true ]]; then
    setup_error '--isolation-seconds applies only to former-owner-restart'
fi
[[ "${isolation_seconds}" =~ ^[0-9]+$ ]] \
    || setup_error '--isolation-seconds must be an integer from 20 through 600'
((isolation_seconds >= 20 && isolation_seconds <= 600)) \
    || setup_error '--isolation-seconds must be an integer from 20 through 600'
if [[ "${scenario}" != degraded-links && "${degradation_option_set}" == true ]]; then
    setup_error 'degradation profiles and thresholds apply only to degraded-links'
fi
if [[ "${scenario}" != degraded-links && "${scenario}" != mixed-instability && "${limit_option_set}" == true ]]; then
    setup_error '--max-memory-bytes, --max-recovery-backlog and --max-pending apply only to degraded-links and mixed-instability'
fi
if [[ "${scenario}" == relocate-leader-loss ]]; then
    [[ -z "${mixed_duration}${mixed_policy}${mixed_coverage}${mixed_plan_file}" ]] \
        || setup_error '--duration, --policy, --coverage and --plan apply only to mixed-instability'
elif [[ "${scenario}" != mixed-instability && "${mixed_option_set}" == true ]]; then
    setup_error '--seed applies only to mixed-instability and relocate-leader-loss, and --duration, --policy, --coverage and --plan apply only to mixed-instability'
fi
# A relocate-leader-loss run draws where each round's leader kill lands from its seed, drawn and
# recorded when not given, so the run can be repeated; a local run may choose its round count.
if [[ "${scenario}" == relocate-leader-loss ]]; then
    relocate_leader_loss_rounds="${CHAOS_RELOCATE_LEADER_LOSS_ROUNDS:-${relocate_leader_loss_rounds}}"
    if [[ ! "${relocate_leader_loss_rounds}" =~ ^[0-9]{1,2}$ ]] || ((10#${relocate_leader_loss_rounds} < 1 || 10#${relocate_leader_loss_rounds} > 20)); then
        setup_error "CHAOS_RELOCATE_LEADER_LOSS_ROUNDS must be an integer from 1 through 20, not ${relocate_leader_loss_rounds}"
    fi
    relocate_leader_loss_rounds=$((10#${relocate_leader_loss_rounds}))
    if [[ "${seed_option_set}" == true ]]; then
        relocate_leader_loss_seed="${mixed_seed}"
    else
        relocate_leader_loss_seed=$(((RANDOM << 15 | RANDOM) % 2147483647))
    fi
    if [[ ! "${relocate_leader_loss_seed}" =~ ^[0-9]{1,10}$ ]] || ((10#${relocate_leader_loss_seed} > 2147483646)); then
        setup_error '--seed must be an integer from 0 through 2147483646'
    fi
    relocate_leader_loss_seed=$((10#${relocate_leader_loss_seed}))
fi
if [[ "${scenario}" == mixed-instability ]]; then
    [[ "${outage_option_set}" != true ]] \
        || setup_error 'mixed-instability takes every hold from its action plan; --outage-seconds is for crash and recovery scenarios'
    if [[ -n "${mixed_plan_file}" ]]; then
        [[ -z "${mixed_seed}${mixed_duration}${mixed_policy}${mixed_coverage}" ]] \
            || setup_error '--plan carries its own seed, duration, policy and coverage'
        [[ -s "${mixed_plan_file}" ]] || setup_error "the action plan does not exist: ${mixed_plan_file}"
        mixed_duration="$(jq -r '.duration_seconds' "${mixed_plan_file}" 2>/dev/null)" || mixed_duration=""
        [[ "${mixed_duration}" =~ ^[0-9]{1,6}$ ]] \
            || setup_error "the action plan ${mixed_plan_file} records no whole duration_seconds"
    elif [[ -z "${replay_dir}" ]]; then
        mixed_policy="${mixed_policy:-preserve-quorum}"
        [[ "${mixed_policy}" == preserve-quorum || "${mixed_policy}" == temporary-quorum-loss ]] \
            || setup_error "--policy must be preserve-quorum or temporary-quorum-loss, not ${mixed_policy}"
        mixed_duration="${mixed_duration:-30m}"
        if [[ "${mixed_duration}" =~ ^([0-9]{1,6})(s|m|h)?$ ]]; then
            mixed_duration=$((10#${BASH_REMATCH[1]}))
            case "${BASH_REMATCH[2]}" in
                m) mixed_duration=$((mixed_duration * 60)) ;;
                h) mixed_duration=$((mixed_duration * 3600)) ;;
            esac
        else
            setup_error "--duration must be whole seconds, or minutes or hours with an m or h suffix, not ${mixed_duration}"
        fi
        if [[ -z "${mixed_seed}" ]]; then
            mixed_seed=$(((RANDOM << 15 | RANDOM) % 2147483647))
        fi
        if [[ ! "${mixed_seed}" =~ ^[0-9]{1,10}$ ]] || ((10#${mixed_seed} > 2147483646)); then
            setup_error '--seed must be an integer from 0 through 2147483646'
        fi
        mixed_seed=$((10#${mixed_seed}))
        if [[ -z "${mixed_coverage}" ]]; then
            mixed_coverage="$("${script_dir}/mixed-plan.sh" default-coverage --policy "${mixed_policy}")"
        fi
    fi
    mixed_duration=$((10#${mixed_duration}))
    ((mixed_duration >= 60 && mixed_duration <= 14400)) \
        || setup_error "a mixed-instability duration runs from 60 seconds through 4 hours, not ${mixed_duration} seconds"
    if [[ "${timeout_option_set}" != true && -z "${replay_dir}" ]]; then
        overall_timeout=$((mixed_duration + (mixed_duration > 1200 ? mixed_duration : 1200)))
        if ((overall_timeout > mixed_max_timeout)); then
            overall_timeout="${mixed_max_timeout}"
        fi
    fi
fi
case "${degradation_profile}" in
    all | delay | jitter | random-loss | burst-loss | rate-limit | combined) ;;
    *) setup_error "unknown degradation profile: ${degradation_profile}" ;;
esac
for numeric_setting in load_interval_ms baseline_seconds degrade_seconds drain_seconds max_backlog max_recovery_backlog max_memory_bytes max_pending min_throughput_pct; do
    [[ "${!numeric_setting}" =~ ^[0-9]+$ ]] || setup_error "${numeric_setting} must be an integer"
done
((load_interval_ms >= 100 && load_interval_ms <= 5000)) || setup_error '--load-interval-ms must be 100..5000'
((baseline_seconds >= 10 && baseline_seconds <= 120)) || setup_error '--baseline-seconds must be 10..120'
((degrade_seconds >= 10 && degrade_seconds <= 120)) || setup_error '--degrade-seconds must be 10..120'
((drain_seconds >= 10 && drain_seconds <= 180)) || setup_error '--drain-seconds must be 10..180'
((max_backlog >= 1 && max_backlog <= 1000)) || setup_error '--max-backlog must be 1..1000'
((max_recovery_backlog >= 0 && max_recovery_backlog <= max_backlog)) || setup_error '--max-recovery-backlog must be 0..max-backlog'
((max_memory_bytes >= 1048576)) || setup_error '--max-memory-bytes must be at least 1048576'
((max_pending >= 1)) || setup_error '--max-pending must be positive'
((min_throughput_pct >= 1 && min_throughput_pct <= 100)) || setup_error '--min-throughput-pct must be 1..100'
case "${partition_case}" in
    all | follower | asymmetric | leader | quorum-loss) ;;
    *) setup_error "--case must be all, follower, asymmetric, leader, or quorum-loss, not ${partition_case}" ;;
esac
[[ "${partition_seconds}" =~ ^[0-9]+$ ]] \
    || setup_error '--partition-seconds must be an integer from 20 through 600'
((partition_seconds >= 20 && partition_seconds <= 600)) \
    || setup_error '--partition-seconds must be an integer from 20 through 600'
max_records=1000
min_timeout=120
max_timeout=3600
if [[ "${scenario}" == mixed-instability ]]; then
    max_records=20000
    min_timeout=$((mixed_duration + 600))
    max_timeout="${mixed_max_timeout}"
fi
[[ "${record_count}" =~ ^[0-9]+$ ]] \
    || setup_error "--records must be an integer from 1 through ${max_records}"
((record_count >= 1 && record_count <= max_records)) \
    || setup_error "--records must be an integer from 1 through ${max_records}"
[[ "${overall_timeout}" =~ ^[0-9]+$ ]] \
    || setup_error "--timeout must be an integer from ${min_timeout} through ${max_timeout}"
((overall_timeout >= min_timeout && overall_timeout <= max_timeout)) \
    || setup_error "--timeout must be an integer from ${min_timeout} through ${max_timeout}"
[[ "${outage_seconds}" =~ ^[0-9]+$ ]] \
    || setup_error '--outage-seconds must be an integer from 5 through 120'
((outage_seconds >= 5 && outage_seconds <= 120)) \
    || setup_error '--outage-seconds must be an integer from 5 through 120'

if [[ -z "${run_id}" ]]; then
    run_id="run-$(date -u +%Y%m%dt%H%M%Sz)-$$-${RANDOM}"
fi
[[ "${run_id}" =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$ ]] \
    || setup_error '--run-id must be 1..96 letters, numbers, dots, underscores, or hyphens'
# A suite's verifier self-check stands in for this run's own only when it passed on this worker,
# during this boot, for exactly these scripts; any other record is refused before the run creates
# anything.
if [[ -n "${verifier_record}" ]]; then
    verifier_record_refusal="$(chaos_verifier_record_refusal "${verifier_record}" "${script_dir}")" \
        || setup_error "the verifier self-check record ${verifier_record} does not apply to this run: ${verifier_record_refusal}"
    verifier_record="$(cd "$(dirname "${verifier_record}")" && pwd)/$(basename "${verifier_record}")"
fi

mkdir -p "${artifact_root}"
artifact_root="$(cd "${artifact_root}" && pwd)"
artifact_dir="${artifact_root}/${run_id}"
if [[ -e "${artifact_dir}" ]]; then
    setup_error "artifact directory already exists: ${artifact_dir}"
fi
mkdir -p \
    "${artifact_dir}/diagnostics" \
    "${artifact_dir}/fixtures" \
    "${artifact_dir}/public" \
    "${artifact_dir}/results" \
    "${artifact_dir}/tls" \
    "${artifact_dir}/traffic"
chmod 0700 "${artifact_dir}" "${artifact_dir}/tls"

project_suffix="$(tr '[:upper:]_.' '[:lower:]--' <<<"${run_id}" | sed 's/[^a-z0-9-]/-/g; s/--*/-/g; s/^-//; s/-$//')"
project_name="nervix-chaos-${project_suffix}"
cluster_id="chaos-${project_suffix}"
password="nervix-chaos-${RANDOM}-${RANDOM}"
current_phase="preflight"
overall_deadline=$((SECONDS + overall_timeout))
compose_ready=false
image_id=""
image_digest=""
signal_name=""
failure_category="controller"
setup_error_message=""
declare -A tool_image_ids=()
# The live recording is the run's complete Docker event evidence and is never trimmed; a recording
# that outgrows this bound fails the run instead.
docker_event_bytes_limit=67108864
run_event_recording_covered=false
# Every teardown step after the run's timeout is bounded on its own, and together they fit this
# reserve, which the live event subscriber also outlives the timeout by.
teardown_reserve_seconds=900
# The Deloxide selection a diagnostic image declares in its io.nervix.diagnostic.selection label,
# and nothing for an ordinary image. Every process a diagnostic node starts records one evidence
# file; a node keeps at most this many files and the run at most this many bytes of evidence, and a
# run that recorded more fails instead of growing its artifacts.
diagnostic_selection=""
interconnect_key_algorithm="rsa:2048"
interconnect_digest_args=(-sha256)
interconnect_leaf_key_usage="digitalSignature,keyEncipherment"
deadlock_evidence_files_per_node=64
deadlock_evidence_bytes_limit=67108864
# Qualifying the evidence takes a second or two a file; within the teardown reserve it gets this
# long altogether, and a file it did not reach is not qualified, which fails the run.
deadlock_qualification_budget_seconds=300
# A restore-fresh-cluster run starts a second Compose project of fresh nodes. Its Compose arguments
# let the exit trap capture that project's diagnostics, and its evidence nodes join the diagnostic
# verdict; both stay empty for every other run.
fresh_cluster_compose_args=()
fresh_cluster_evidence_nodes=()

export CHAOS_RUN_ID="${run_id}"
export CHAOS_CLUSTER_ID="${cluster_id}"
export CHAOS_TLS_DIR="${artifact_dir}/tls"
export CHAOS_PASSWORD="${password}"
export CHAOS_KAFKA_IMAGE="${chaos_kafka_image}"
export CHAOS_KCAT_IMAGE="${chaos_kcat_image}"
export CHAOS_PROBE_IMAGE="${chaos_probe_image}"
export CHAOS_PUMBA_IMAGE="${chaos_pumba_image}"
export CHAOS_NETTOOLS_IMAGE="${chaos_nettools_image}"
export CHAOS_PYTHON_IMAGE="${chaos_python_image}"
# Compose validates even inactive services; a profile with a client service is enabled only with the
# binding image.
export CHAOS_BINDING_IMAGE="${image_ref}"
export CHAOS_POSTGRES_IMAGE="${chaos_postgres_image}"
export CHAOS_OBJECT_STORE_IMAGE="${chaos_object_store_image}"
export CHAOS_AWS_CLI_IMAGE="${chaos_aws_cli_image}"
export CHAOS_ICEBERG_CATALOG_IMAGE="${chaos_iceberg_catalog_image}"
export CHAOS_SNOWFLAKE_IMAGE="${chaos_snowflake_image}"
export CHAOS_GRPC_CLIENT_IMAGE="${chaos_grpc_client_image}"
export CHAOS_STORAGE_IMAGE="${chaos_storage_image}"
export CHAOS_MOSQUITTO_IMAGE="${chaos_mosquitto_image}"
export CHAOS_NAME_SERVER_IMAGE="${chaos_name_server_image}"
# The filesystems storage-faults.sh prepares, one directory for each node: the nodes' temporary files,
# which the iceberg-commit-drop overlay binds, or their databases, which the slow-replica overlay
# binds.
storage_dir="${artifact_dir}/storage"
export CHAOS_STORAGE_DIR="${storage_dir}"
export CHAOS_LOAD_FILE="${artifact_dir}/fixtures/input.ndjson"
export CHAOS_TRAFFIC_DIR="${artifact_dir}/traffic"
export CHAOS_SCRIPT_DIR="${script_dir}"
export CHAOS_NODE_COUNT="${node_count}"
if [[ "${scenario}" == pause-resume || "${scenario}" == replaced-owner \
    || "${scenario}" == returned-replica || "${scenario}" == interrupted-copy \
    || "${scenario}" == resumed-owner || "${scenario}" == stale-claim \
    || "${scenario}" == interrupted-takeover \
    || "${fault}" == *-pause ]]; then
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=15s
    if [[ "${scenario}" != domain-time ]]; then
        # Election timeouts are six to twelve heartbeats. This leaves room for short pauses
        # without an election. Domain-time uses the same election timing for every voter fault.
        export CHAOS_RAFT_HEARTBEAT_INTERVAL=1500ms
    fi
fi
if [[ "${scenario}" == former-owner-restart ]]; then
    # Hold the leader's next scheduling pass long enough after an early same-name restart that
    # the returning node catches up with Raft first and can be observed waiting before the
    # post-return scheduling decision.
    export CHAOS_SCHEDULING_INTERVAL="${CHAOS_SCHEDULING_INTERVAL:-15s}"
fi
if [[ "${scenario}" == lost-relay-owner ]]; then
    # Give the one-by-one burst after SIGKILL time to fill the upstream relay before failover commits.
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=20s
    export CHAOS_RAFT_HEARTBEAT_INTERVAL=1500ms
fi
if [[ "${scenario}" == moved-branch && "${fault}" == holder-crash ]]; then
    # The killed node is back well within this time, so no other node takes its partitions over and
    # each of them starts again from its own volume.
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=2m
fi
if [[ "${scenario}" == relocate-leader-loss || "${scenario}" == paused-subscriber ]]; then
    # Each relocate-leader-loss round holds back by one second everything the move's destination
    # sends the leader, until the leader's kill lands. A health probe waits a tenth of this timeout
    # for its answer, so the delayed answers arrive in time: the destination never looks lost, and no
    # forced recovery of its units takes the place of the move the round judges. A paused
    # subscriber's freeze ends well before the cluster would give the frozen node up, on a slow host
    # too.
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=30s
fi
# The continuous load produces one fixture record per interval.
case "${scenario}" in
    baseline)
        # The baseline produces its whole fixture with one call and starts no continuous load.
        ;;
    degraded-links)
        # --load-interval-ms declares the interval.
        ;;
    partition-recovery)
        # One record every two seconds keeps the bounded fixture flowing through all four cases.
        load_interval_ms=2000
        ;;
    relocate-leader-loss)
        # One record every three seconds keeps the bounded fixture flowing past the default bound.
        load_interval_ms=3000
        ;;
    kept-connections | kept-records | altered-instances)
        # One record a second keeps the bounded fixture flowing until the last statement.
        load_interval_ms=1000
        ;;
    pause-resume | stale-follower | former-owner-restart | cluster-restart | stateful | repartition | database-failure | endpoints | binding-endpoints | lifetimes | domain-time | backup-fault | restore-fresh-cluster | restore-fault | restore-volume | graceful-stop | stopped-intake | stopped-rate-limit | rate-limit-skip | rate-limit-pause | stopped-poll | alteration-handover | key-failures | correlator-comparison | correlator-takeover | window-result | cbor-decimal | window-terminal | returning-branch | moved-branch | full-staging | replaced-owner | returned-replica | replaced-state | surviving-copy | missing-copy | equal-copies | replaced-replica | observed-handoff | moved-partition | moved-rows | relocated-chain | relay-holds | traded-keys | new-keys | late-switch | failed-swap | grown-topic | grown-topic-timers | second-growth | twice-grown-topic | grown-timers | restarted-partition | paused-endpoint | stopped-requests | stopped-confirmations | stopped-retry | iceberg-commit-drop | snowflake-appends | elasticsearch-rollover | elasticsearch-rotation | bigquery-renewal | paused-subscriber | inferencer-errors | state-defaults | wasm-replica-loss | wasm-reset-owner-loss | wasm-change-before-failover | wasm-state-delete | crowded-relays | crowded-sender | capability-roll | parameter-return | parameter-live | prerequisite-refusal | credential-renewal | backup-moving-keys)
        # One record a second keeps the bounded fixture flowing through the slowest case.
        load_interval_ms=1000
        ;;
    slow-replica)
        # One record a second keeps the bounded fixture flowing through the hold.
        load_interval_ms=1000
        ;;
    restarted-replica | blocked-replica)
        # One record a second keeps the bounded fixture flowing until the owner is lost.
        load_interval_ms=1000
        ;;
    stopped-owner | bound-group-stop)
        # One record a second keeps the baseline fixture flowing until the node has stopped.
        load_interval_ms=1000
        ;;
    moved-timers | claimed-timers | stopped-timers)
        # One record a second keeps the fixture flowing through most of the rounds.
        load_interval_ms=1000
        ;;
    unplaced-reader)
        # One record a second keeps the baseline fixture flowing through the unplaced pause.
        load_interval_ms=1000
        ;;
    prometheus-exposition)
        # One record a second keeps the baseline fixture flowing through the owner kill and restart.
        load_interval_ms=1000
        ;;
    many-rows)
        # One record a second keeps the fixture flowing until the bursts have settled.
        load_interval_ms=1000
        ;;
    held-rows)
        # One record a second keeps the fixture flowing until the held notifications have left.
        load_interval_ms=1000
        ;;
    missed-move | missed-inherited-move | missed-rows | lost-list-owner)
        # One record a second keeps the fixture flowing until the partition change has finished.
        load_interval_ms=1000
        ;;
    reset-moving-keys)
        # One record a second keeps the fixture flowing through every round.
        load_interval_ms=1000
        ;;
    resumed-owner)
        # One record a second keeps the fixture flowing until the paused node has handed over.
        load_interval_ms=1000
        ;;
    lost-relay-owner)
        # One record a second keeps the fixture flowing until failover and STOP complete.
        load_interval_ms=1000
        ;;
    moved-relay-order)
        # One record a second keeps the baseline fixture flowing through both relay moves.
        load_interval_ms=1000
        ;;
    crowded-links | binding-rate-limit-pause)
        # One record a second keeps the bounded fixture flowing until the client has ended.
        load_interval_ms=1000
        ;;
    interrupted-copy | stale-claim | interrupted-takeover | long-catalog)
        # One record a second keeps the fixture flowing until every payment was sent again.
        load_interval_ms=1000
        ;;
    node-file-failure)
        # Keep new records flowing through each fault and recovery.
        load_interval_ms=1000
        ;;
    mixed-instability)
        # One record a second keeps the fixture flowing through a long timeline of disturbances; a
        # replay produces at the interval its run recorded.
        load_interval_ms="${replay_load_interval_ms:-1000}"
        ;;
    hostname-handover)
        # One record a second keeps the bounded fixture flowing until both hostnames passed.
        load_interval_ms=1000
        ;;
    drained-expiry)
        # One record a second keeps the bounded fixture flowing until the last branch expired.
        load_interval_ms=1000
        ;;
    *)
        load_interval_ms=500
        ;;
esac
export CHAOS_LOAD_INTERVAL_MS="${load_interval_ms}"
if [[ "${scenario}" == stale-follower ]]; then
    # Ordinary retention options small enough that acknowledged changes made while one follower is
    # offline snapshot and purge the survivors' logs past its position within a bounded run.
    export CHAOS_RAFT_SNAPSHOT_ENTRY_THRESHOLD=64
    export CHAOS_RAFT_COVERED_LOG_ENTRIES_RETAINED=16
fi
if [[ "${scenario}" == database-failure ]]; then
    # The size of the tmpfs volume that holds nervix-3's filled database, small enough to fill
    # cheaply, and the resource quotas the bootstrapping node seeds so that the node database's
    # volume holds them, as every node's must.
    export CHAOS_DATABASE_VOLUME_BYTES=256m
    export CHAOS_DATABASE_RESOURCE_QUOTA=64MiB
fi
if [[ "${scenario}" == slow-replica ]]; then
    # The size of the filesystem that holds each node's database, enough for a run's few checkpoints,
    # and the resource quotas the bootstrapping node seeds so that the database's filesystem holds
    # them, as every node's must. One state replica is the node whose database the run freezes.
    storage_size_mib=256
    export CHAOS_DATABASE_RESOURCE_QUOTA=64MiB
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == stateful || "${scenario}" == lifetimes || "${scenario}" == database-failure ]]; then
    # Ordinary state options: a one-second snapshot interval publishes runtime checkpoints several
    # times inside a held milestone, and on three nodes one state replica lets the loss of an owner
    # promote its replicated state instead of resetting it.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    if [[ "${node_count}" == 3 ]]; then
        export CHAOS_REPLICA_COUNT=1
    fi
elif [[ "${scenario}" == node-file-failure ]]; then
    # Checkpoint copies would also write to the staging volume. Leave them off so the restore
    # upload is the only stream writing there during its fault. Resource replicas are independent.
    export CHAOS_REPLICA_COUNT=0
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
fi
if [[ "${scenario}" == correlator-takeover ]]; then
    if [[ "${node_count}" == 3 ]]; then
        # One state replica takes over from the killed owner, and a ten-minute snapshot interval
        # keeps every periodic save out of the run, so the replica holds what the owner published.
        export CHAOS_REPLICA_COUNT=1
        export CHAOS_STATE_SNAPSHOT_INTERVAL=10m
    else
        # A single node starts again from its own saves, which it makes several times in the hold.
        export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    fi
fi
if [[ "${scenario}" == returning-branch || "${scenario}" == moved-branch ]]; then
    # A one-second snapshot interval saves the processors' branch lists and the branches' windows
    # within each hold of the scenario, before it raises the interval and after it lowers it again.
    # No state replica: every killed node restarts from its own volume.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    if [[ "${fault}" == claimant-loss || "${fault}" == row-claimant-loss ]]; then
        # One state replica, from which the partitions of the node that never comes back go on.
        export CHAOS_REPLICA_COUNT=1
    fi
fi
if [[ "${scenario}" == full-staging ]]; then
    # A one-second snapshot interval has every partition of the materialized relay save its rows
    # within the scenario's hold, so their saved copies meet in the small staging area. No state
    # replica: the rows come back from the node that owned them, or from where a stop moved them.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
fi
if [[ "${scenario}" == drained-expiry ]]; then
    # A one-second expiry scan ends a branch soon after its TTL, so a short TTL passes several times
    # within the run and the moment a branch expires tells when its TTL began.
    export CHAOS_BRANCH_EXPIRATION_SCAN=1s
fi
if [[ "${scenario}" == replaced-owner || "${scenario}" == returned-replica \
    || "${scenario}" == long-catalog ]]; then
    # An hour between two regular saves of a list of branches, so the list a node takes over is the
    # one its last new branch or its last move saved, and no node hears of a branch only because the
    # partition's maintenance was due. One state replica: the node that replaces the window's owner
    # goes on from its replica, and the former owner comes back as the replica of its successor.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1h
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == relay-holds ]]; then
    # One state replica: the node the scenario stops keeps the replica of the busy relay's reader, and
    # the cluster places it again on a node that stays.
    export CHAOS_REPLICA_COUNT=1
    # A source hands on as many rows at once as the scenario has branches, so every record travels in a
    # batch of its own and a small burst keeps a relay full, which holds a number of batches.
    export CHAOS_INGEST_GROUP_MAX_ROWS=16
fi
if [[ "${scenario}" == missed-move ]]; then
    # The owners of the change's partitions look after what they know two minutes after the change for
    # the first time, and the node that keeps the windows is cut off by then. The scenario reads the
    # interval in seconds. No state replica: a window lies only on the node that runs it.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=120s
fi
if [[ "${scenario}" == missed-rows ]]; then
    # The node with the rows is cut off from both others for some seconds, and the cluster must not take
    # it for lost by then. It keeps the one state replica of the new partition's list, and the list a
    # branch left names it until that replica knows where it went. A row that moves leaves its former
    # partition with the next save. The scenario reads the interval in seconds.
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=60s
    export CHAOS_REPLICA_COUNT=1
    export CHAOS_STATE_SNAPSHOT_INTERVAL=5s
elif [[ "${scenario}" == lost-list-owner ]]; then
    # Same cluster layout and cut as missed-rows, with an hourly branch expiration scan (via
    # compose.hourly-scan.yaml) and a 60-second state snapshot interval: short enough for moved rows
    # to leave their former relay partitions before the kill, and long enough that the promoted
    # owner of partition 4 does not reconcile delta on a periodic maintenance tick before DELETE.
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=60s
    export CHAOS_REPLICA_COUNT=1
    export CHAOS_STATE_SNAPSHOT_INTERVAL=60s
fi
if [[ "${scenario}" == restarted-replica ]]; then
    # One state replica, which follows what the owner saves every second. The cluster takes a node for
    # lost only after ten minutes, so the replica can be restarted without a change of the schedule;
    # the scenario lowers that before it takes the owner away.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=1
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=10m
fi
if [[ "${scenario}" == blocked-replica ]]; then
    # Two state replicas on three nodes, saving every second, with a ten-second unavailability
    # timeout so HTTP/2 pings close the cut owner->blocked link within seconds while gossip through
    # the leader keeps every node live until the owner is killed.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=2
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=10s
fi
if [[ "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop ]]; then
    # One state replica: the node a planned move leaves behind stays as the replica of what it ran.
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == replaced-state ]]; then
    # One state replica, which follows what the graph nodes save every second, so the node that
    # replaces their owner goes on from its own copies.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == surviving-copy ]]; then
    # Two state replicas put every state on all three nodes, and a one-second snapshot interval
    # saves each version within the holds of the scenario. No planned outage reaches the
    # unavailability timeout, which the scenario lowers once its owner is to be recorded lost.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=2
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=2m
fi
if [[ "${scenario}" == missing-copy || "${scenario}" == equal-copies ]]; then
    # Two state replicas promise a copy of every state on both other nodes, and a one-second
    # snapshot interval saves each version wherever a copy is kept within the scenario's hold.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=2
fi
if [[ "${scenario}" == replaced-replica ]]; then
    # One state replica leaves a node free to take its place, and a one-second snapshot interval
    # saves each reading on the owner and its replica within the scenario's holds. The restart of the
    # owner stays below the unavailability timeout, which the scenario then lowers for its two losses.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=1
    export CHAOS_NODE_UNAVAILABILITY_TIMEOUT=2m
fi
if [[ "${scenario}" == wasm-replica-loss || "${scenario}" == wasm-reset-owner-loss || "${scenario}" == wasm-change-before-failover || "${scenario}" == wasm-state-delete ]]; then
    # One state replica is the copy whose server the run takes away, or the one that takes the
    # processor over, and a one-second snapshot interval saves the state beside it.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == interrupted-copy || "${scenario}" == stale-claim || "${scenario}" == interrupted-takeover ]]; then
    # One state replica is the node whose copy the run interrupts or overwrites, and a one-second
    # snapshot interval saves the deduplicator's state before the run takes its node away.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == held-rows ]]; then
    # One state replica, which follows what the reorderer publishes every second. The owner saves its
    # state only every ten minutes, so no save falls between the burst and the kill.
    export CHAOS_REPLICA_COUNT=1
    export CHAOS_STATE_SNAPSHOT_INTERVAL=10m
fi
if [[ "${scenario}" == resumed-owner || "${scenario}" == lost-relay-owner ]]; then
    # One state replica, so the list of branches outlasts the node that may own it.
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == backup-moving-keys ]]; then
    # A node saves the rows it took over once every 20 seconds, and only then does their former owner
    # drop them. The rows taken over since a node copied its state are saved well before the slow node
    # copies its own.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=20s
fi
if [[ "${scenario}" == moved-rows ]]; then
    # A partition has its former holder forget the rows it took over once it saved them. With a save
    # every 400 ms, one comes between the copy and the switch of a partition's move.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=400ms
fi
if [[ "${scenario}" == repartition ]]; then
    # The stateful options, with the replica count the run chooses: without a replica the units its
    # fault kills come back through forced recovery with their state reset. Inherited partitions
    # follow the Kafka partition each record's key selects, so that load produces keyed records.
    export CHAOS_STATE_SNAPSHOT_INTERVAL=1s
    export CHAOS_REPLICA_COUNT="${repartition_state_replicas}"
    if [[ "${repartition_partitioning}" != declared ]]; then
        export CHAOS_STATE_LOAD_KEYED=true
    fi
fi
if [[ -n "${restore_guest_bytes}" ]]; then
    # One state replica, so every restore stages each guest save on an owner and a replica.
    export CHAOS_REPLICA_COUNT=1
fi
if [[ "${scenario}" == restore-fault && "${fault}" == reclamation-owner-crash ]]; then
    # A restore whose coordinator and client are both lost stays applying until the retry validity
    # of its execution reference ends; three minutes bound the run's wait for that failure.
    export CHAOS_COMMAND_RETRY_VALIDITY=3m
fi
# Each node of a node-settings scenario or a scenario that sizes a node's Data starts with the
# settings its own directory names: none, the deployment's own, until the controller chooses others
# for one of its processes. The node reads its directory through a read-only mount, so the directory
# and its file are readable by the image's user.
write_small_data_settings() {
    local node_number="$1"
    local data_bytes="$2"
    local relay_encoded="$3"
    local relay_decoded="$4"
    local relay_scratch="$5"
    local http_body="$6"
    local http1_buffer="$7"
    printf '%s\n' \
        "NERVIX_EXECUTION_DATA_MEMORY_BYTES=${data_bytes}" \
        "NERVIX_EXECUTION_RELAY_ENCODED_BYTES=${relay_encoded}" \
        "NERVIX_EXECUTION_RELAY_DECODED_BYTES=${relay_decoded}" \
        "NERVIX_EXECUTION_RELAY_SCRATCH_BYTES=${relay_scratch}" \
        "NERVIX_ENDPOINT_HTTP_MAX_REQUEST_BODY_BYTES=${http_body}" \
        "NERVIX_PUBLIC_LISTENER_HTTP1_BUFFER_BYTES=${http1_buffer}" \
        >"${node_launch_dir}/nervix-${node_number}/settings.env"
}

small_data_scenario=false
if [[ "${fill_data}" == true || "${scenario}" == crowded-relays || "${scenario}" == many-rows \
    || "${scenario}" == crowded-sender || "${scenario}" == crowded-links ]]; then
    small_data_scenario=true
fi
node_launch_dir=""
if [[ "${node_settings_scenario}" == true || "${small_data_scenario}" == true ]]; then
    node_launch_dir="${artifact_dir}/node-launch"
    for launch_number in 1 2 3; do
        mkdir -p "${node_launch_dir}/nervix-${launch_number}"
        : >"${node_launch_dir}/nervix-${launch_number}/settings.env"
        chmod 0755 "${node_launch_dir}" "${node_launch_dir}/nervix-${launch_number}"
        chmod 0644 "${node_launch_dir}/nervix-${launch_number}/settings.env"
    done
    if [[ "${scenario}" == backup-moving-keys ]]; then
        # A partition looks for the keys it has to take over once per branch scan. The partitions of
        # nervix-1 begin 15 seconds before the others, and the backup starts in between.
        printf 'NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN=5s\n' >"${node_launch_dir}/nervix-1/settings.env"
        for launch_number in 2 3; do
            printf 'NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN=20s\n' \
                >"${node_launch_dir}/nervix-${launch_number}/settings.env"
        done
    fi
    if [[ "${fill_data}" == true ]]; then
        # The lifetimes ingestors run on the first node that is not the state owner, which is nervix-1
        # unless the run places the state there. That node gets a small Data. The largest delivery
        # between nodes, the largest request body and a connection's read buffer must fit into it.
        launch_number=1
        if [[ "${fault_node}" == node-1 ]]; then
            launch_number=2
        fi
        write_small_data_settings "${launch_number}" "${fill_data_bytes}" 192KiB 192KiB 96KiB 64KiB 8KiB
        # Only the first node seeds the limits that all nodes use for WebSocket receives.
        printf '%s\n' \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES=64KiB \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES=64KiB \
            >>"${node_launch_dir}/nervix-1/settings.env"
    elif [[ "${scenario}" == crowded-relays || "${scenario}" == many-rows ]]; then
        # Node-3 gets a 64 MiB Data limit with 11/11/5 MiB relay operation bounds (pair 54 MiB <= 64 MiB).
        write_small_data_settings 3 64MiB 11MiB 11MiB 5MiB 4MiB 64KiB
        printf '%s\n' \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES=4MiB \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES=4MiB \
            >>"${node_launch_dir}/nervix-1/settings.env"
    elif [[ "${scenario}" == crowded-sender ]]; then
        # Both node-2 (sender) and node-3 (receiver) get a 64 MiB Data limit with 11/11/5 MiB relay bounds.
        write_small_data_settings 2 64MiB 11MiB 11MiB 5MiB 4MiB 64KiB
        write_small_data_settings 3 64MiB 11MiB 11MiB 5MiB 4MiB 64KiB
        printf '%s\n' \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES=4MiB \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES=4MiB \
            >>"${node_launch_dir}/nervix-1/settings.env"
    elif [[ "${scenario}" == crowded-links ]]; then
        # Node-3 gets an 8 MiB Data limit with 1536/1536/768 KiB relay operation bounds (pair 7680 KiB <= 8 MiB).
        write_small_data_settings 3 8MiB 1536KiB 1536KiB 768KiB 1MiB 32KiB
        printf '%s\n' \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES=1MiB \
            NERVIX_ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES=1MiB \
            >>"${node_launch_dir}/nervix-1/settings.env"
    fi
    export CHAOS_NODE_LAUNCH_DIR="${node_launch_dir}"
fi
export CHAOS_STATE_LOAD_FILE="${artifact_dir}/fixtures/state-input.ndjson"
export CHAOS_PACED_LOAD_FILE="${artifact_dir}/fixtures/paced-input.ndjson"
# The endpoint clients read their records and control files from this directory and write their
# ledgers to their logs.
export CHAOS_ENDPOINT_DIR="${artifact_dir}/endpoints"
# What the snowflake-appends destination and its client sign in and prove themselves with. It lies
# with the run's private keys, so it goes when they do.
export CHAOS_SNOWFLAKE_DIR="${artifact_dir}/tls/snowflake"
# The stopped-poll scenario's Prometheus server reads its answers from this directory and writes its
# ledger to its log.
export CHAOS_ANSWERS_DIR="${artifact_dir}/answers"
export CHAOS_RETRY_DIR="${artifact_dir}/retry-state"
mkdir -p "${CHAOS_RETRY_DIR}"
export CHAOS_LIFE_LOAD_FILE="${artifact_dir}/fixtures/life-input.ndjson"
export CHAOS_SUBSCRIBED_LOAD_FILE="${artifact_dir}/fixtures/subscribed-input.ndjson"
# The kept-records load publishes one record after another to its own MQTT broker, with a pause of this
# length after each. The ingestor it feeds takes them faster.
export CHAOS_KEPT_RECORDS_LOAD_FILE="${artifact_dir}/fixtures/kept-records-input.ndjson"
export CHAOS_KEPT_RECORDS_LOAD_INTERVAL_MS=10
# The stateful load produces one record a second, the paced load one every 250 ms, the endpoint
# client one HTTP record every 250 ms, the life load one record every 500 ms and the subscribed load
# one every 200 ms.
export CHAOS_LIFE_LOAD_INTERVAL_MS=500
export CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200
export CHAOS_STATE_LOAD_INTERVAL_MS=1000
if [[ "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop ]]; then
    # A replica can lag its owner by a second or two, and twenty readings arrive in each.
    export CHAOS_STATE_LOAD_INTERVAL_MS=50
fi
export CHAOS_PACED_LOAD_INTERVAL_MS=250
export CHAOS_ENDPOINT_INTERVAL_MS=250

jq -n \
    --arg run_id "${run_id}" \
    --arg project "${project_name}" \
    --arg image "${image_ref}" \
    --arg scenario "${scenario}" \
    --arg started_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --argjson connector_metrics "${connector_metrics}" \
    --argjson nodes "${node_count}" \
    --argjson records "${record_count}" \
    --argjson timeout_seconds "${overall_timeout}" \
    --argjson outage_seconds "${outage_seconds}" \
    --argjson docker_event_bytes "${docker_event_bytes_limit}" \
    --argjson fixture_records "${max_records}" \
    '{
      run_id: $run_id,
      compose_project: $project,
      status: "preflight",
      started_at: $started_at,
      requested_image: $image,
      tool_images: {},
      scenario: $scenario,
      connector_metrics: $connector_metrics,
      topology_nodes: $nodes,
      fixture_record_limit: $records,
      timeout_seconds: $timeout_seconds,
      outage_seconds: $outage_seconds,
      artifact_limits: {
        fixture_records: $fixture_records,
        compose_log_bytes: 2097152,
        docker_event_bytes: $docker_event_bytes,
        metrics_bytes_per_node: 1048576,
        restart_log_bytes: 2097152,
        observer_log_bytes_per_restart: 1048576,
        compose_log_files_per_container: 2,
        compose_log_bytes_per_file: 2097152
      }
    }' >"${artifact_dir}/manifest.json"

remaining_seconds() {
    local remaining=$((overall_deadline - SECONDS))
    if ((remaining < 0)); then
        remaining=0
    fi
    printf '%d\n' "${remaining}"
}

run_bounded() {
    local requested="$1"
    shift
    local remaining
    remaining="$(remaining_seconds)"
    if ((remaining == 0)); then
        printf 'overall timeout reached during phase %s\n' "${current_phase}" >&2
        return 124
    fi
    local limit="${requested}"
    if ((limit > remaining)); then
        limit="${remaining}"
    fi
    timeout --foreground --kill-after=5s "${limit}s" "$@"
}

# Executes the verifier self-check, tests/self-test.sh, within its bound and the run's remaining
# timeout. The check leads a session of its own in the background, so its deadline reaches every
# part of it, and a signal to the run interrupts the wait at once; the exit trap then ends the
# check. However the check ends, the run kills what is left of its session and removes what every
# run label the check recorded still owns before anything else. Returns the check's exit status, or
# 1 when the check passed but cleanup could not remove what such a label owns.
execute_verifier_self_check() {
    local remaining
    remaining="$(remaining_seconds)"
    if ((remaining == 0)); then
        printf 'overall timeout reached during phase %s\n' "${current_phase}" >&2
        return 124
    fi
    local limit="${chaos_verifier_self_check_seconds}"
    if ((limit > remaining)); then
        limit="${remaining}"
    fi
    local evidence="${artifact_dir}/diagnostics/verifier-self-test"
    chaos_verifier_start "${limit}" "${evidence}" "${artifact_dir}/results/verifier-self-test.txt" \
        "${script_dir}/tests/self-test.sh"
    local status=0
    wait "${chaos_verifier_pid}" || status=$?
    if ! chaos_verifier_end "${evidence}"; then
        printf 'cleanup could not remove what the verifier self-check left; see diagnostics/verifier-self-test/cleanup\n' >&2
        if ((status == 0)); then
            status=1
        fi
    fi
    if ((status == 0)); then
        chaos_verifier_forget "${evidence}"
    fi
    return "${status}"
}

phase() {
    current_phase="$1"
    printf '\n==> %s\n' "${current_phase}"
    jq -nc --arg phase "${current_phase}" --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        '{phase: $phase, at: $at}' >>"${artifact_dir}/phases.ndjson"
}

update_manifest() {
    local filter="$1"
    shift
    local tmp_path
    tmp_path="$(mktemp "${artifact_dir}/.manifest.XXXXXX")"
    if jq "$@" "${filter}" "${artifact_dir}/manifest.json" >"${tmp_path}"; then
        mv "${tmp_path}" "${artifact_dir}/manifest.json"
    else
        rm -f "${tmp_path}"
        return 1
    fi
}

# Fixes a mixed-instability experiment before the run alters anything: the validated action plan,
# the fixture records and the Plexus graph, each kept in the run directory with the digest a replay
# checks, and the limits the run judges. A seeded plan is generated here; a supplied or replayed one
# is copied. An invalid plan fails the run as a setup error before any container exists.
prepare_mixed_experiment() {
    local plan="${artifact_dir}/mixed/plan.json"
    mkdir -p "${artifact_dir}/mixed"
    local plan_source
    if [[ -n "${replay_dir}" ]]; then
        cp "${replay_dir}/mixed/plan.json" "${plan}"
        plan_source='replay'
    elif [[ -n "${mixed_plan_file}" ]]; then
        cp "${mixed_plan_file}" "${plan}"
        plan_source='file'
    else
        "${script_dir}/mixed-plan.sh" generate --seed "${mixed_seed}" --duration "${mixed_duration}" \
            --policy "${mixed_policy}" --coverage "${mixed_coverage}" --output "${plan}" \
            2>"${artifact_dir}/mixed/plan-generation.txt" \
            || setup_error "seed ${mixed_seed} selected no plan: $(tail -n 1 "${artifact_dir}/mixed/plan-generation.txt")"
        plan_source='seed'
    fi
    if ! "${script_dir}/mixed-plan.sh" validate --plan "${plan}" \
        --report "${artifact_dir}/mixed/plan-validation.json" 2>"${artifact_dir}/mixed/plan-validation.txt"; then
        setup_error "the action plan is invalid, so no container was altered: $(head -n 1 "${artifact_dir}/mixed/plan-validation.txt"); every reason is in mixed/plan-validation.json"
    fi
    mixed_seed="$(jq -r '.seed // empty' "${plan}")"
    mixed_policy="$(jq -r '.policy' "${plan}")"
    mixed_duration="$(jq -r '.duration_seconds' "${plan}")"
    local plan_end
    plan_end="$(jq -r '.steps[-1].at_seconds + .steps[-1].estimated_seconds' "${plan}")"
    if [[ -n "${replay_dir}" ]]; then
        cp "${replay_dir}/fixtures/input.ndjson" "${artifact_dir}/fixtures/input.ndjson"
        cp "${replay_dir}/fixtures/baseline.plexus" "${artifact_dir}/fixtures/baseline.plexus"
    else
        # The load produces one record a second until the run stops it, so the fixture lasts the
        # planned timeline and fifteen minutes of startup and final boundaries, and by default twice
        # the timeline for steps that outlast their estimates.
        local minimum_records=$((plan_end + 900))
        if [[ "${records_option_set}" == true ]]; then
            ((record_count >= minimum_records)) \
                || setup_error "${record_count} records cannot keep the load running through a plan that ends at ${plan_end}s; use at least ${minimum_records}"
        else
            record_count=$((2 * plan_end + 900))
            if ((record_count > max_records)); then
                record_count="${max_records}"
            fi
        fi
        jq -nc --arg run_id "${run_id}" --argjson count "${record_count}" \
            -f "${fixture_generator}" >"${artifact_dir}/fixtures/input.ndjson"
        cp "${script_dir}/fixtures/baseline.plexus" "${artifact_dir}/fixtures/baseline.plexus"
    fi
    [[ "$(wc -l <"${artifact_dir}/fixtures/input.ndjson")" -eq "${record_count}" ]] \
        || setup_error "the input fixture does not hold ${record_count} records"
    fixture_file="${artifact_dir}/fixtures/baseline.plexus"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixture_record_limit = $records
        | .mixed = {seed: (if $seed == "" then null else ($seed | tonumber) end), policy: $policy,
                    duration_seconds: ($duration | tonumber), coverage: $plan[0].coverage,
                    plan: {file: "mixed/plan.json", source: $source, sha256: $plan_sha256,
                           steps: ($plan[0].steps | length), planned_end_seconds: ($plan_end | tonumber)},
                    limits: {max_memory_bytes: $memory, max_recovery_backlog: $backlog, max_pending: $pending}}
        | .fixtures = {input: {file: "fixtures/input.ndjson", sha256: $input_sha256, records: $records},
                       graph: {file: "fixtures/baseline.plexus", sha256: $graph_sha256}}
        | .replay_of = $replay_of' \
        --argjson records "${record_count}" --arg seed "${mixed_seed}" --arg policy "${mixed_policy}" \
        --arg duration "${mixed_duration}" --slurpfile plan "${plan}" --arg source "${plan_source}" \
        --arg plan_sha256 "$(sha256_of "${plan}")" --arg plan_end "${plan_end}" \
        --argjson memory "${max_memory_bytes}" --argjson backlog "${max_recovery_backlog}" \
        --argjson pending "${max_pending}" \
        --arg input_sha256 "$(sha256_of "${artifact_dir}/fixtures/input.ndjson")" \
        --arg graph_sha256 "$(sha256_of "${fixture_file}")" --argjson replay_of "${replay_of}"
    printf 'mixed-instability plan: %s steps, %s policy, seed %s, ending at %ss of a %ss timeline\n' \
        "$(jq '.steps | length' "${plan}")" "${mixed_policy}" "${mixed_seed:-none}" "${plan_end}" "${mixed_duration}"
}

compose_args=(--project-name "${project_name}" --file "${compose_file}" --profile tools)
if ((node_count >= 3)); then
    compose_args+=(--profile three-node)
fi
if [[ "${node_count}" == "4" ]]; then
    compose_args+=(--file "${script_dir}/compose.four-node.yaml")
fi
if [[ "${scenario}" != "baseline" ]]; then
    compose_args+=(--profile rolling)
fi
if [[ "${scenario}" == stateful || "${scenario}" == repartition || "${scenario}" == database-failure \
    || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop ]]; then
    compose_args+=(--profile stateful)
elif [[ "${scenario}" == endpoints ]]; then
    compose_args+=(--profile endpoints)
elif [[ "${scenario}" == prometheus-exposition ]]; then
    compose_args+=(--profile prometheus-exposition)
elif [[ "${scenario}" == paused-endpoint ]]; then
    compose_args+=(--profile paused-endpoint)
elif [[ "${scenario}" == late-switch ]]; then
    compose_args+=(--profile late-switch)
elif [[ "${scenario}" == stopped-requests ]]; then
    compose_args+=(--profile stopped-requests)
elif [[ "${scenario}" == iceberg-commit-drop ]]; then
    compose_args+=(--file "${script_dir}/compose.iceberg-commit-drop.yaml" --profile iceberg-commit-drop)
elif [[ "${scenario}" == snowflake-appends ]]; then
    compose_args+=(--file "${script_dir}/compose.snowflake-appends.yaml" --profile snowflake-appends)
elif [[ "${scenario}" == elasticsearch-rollover || "${scenario}" == elasticsearch-rotation ]]; then
    # shellcheck source=fixtures/elasticsearch.sh
    source "${script_dir}/fixtures/elasticsearch.sh"
    prepare_elasticsearch_fixture "${artifact_dir}/tls" || setup_error 'cannot prepare the Elasticsearch TLS fixture'
    compose_args+=(--file "${script_dir}/compose.elasticsearch.yaml" --profile elasticsearch)
    if [[ "${scenario}" == elasticsearch-rollover ]]; then
        compose_args+=(--profile elasticsearch-rollover)
    fi
elif [[ "${scenario}" == bigquery-renewal ]]; then
    # shellcheck source=fixtures/bigquery.sh
    source "${script_dir}/fixtures/bigquery.sh"
    prepare_bigquery_fixture "${artifact_dir}/tls" || setup_error 'cannot prepare the BigQuery TLS fixture'
    prepare_google_identity "${artifact_dir}/tls" || setup_error 'cannot prepare the Google identity fixture'
    compose_args+=(--file "${script_dir}/compose.bigquery.yaml" --profile bigquery
        --file "${script_dir}/compose.bigquery-renewal.yaml" --profile bigquery-renewal)
elif [[ "${scenario}" == paused-subscriber ]]; then
    compose_args+=(--profile paused-subscriber)
elif [[ "${scenario}" == kept-connections ]]; then
    compose_args+=(--profile kept-connections)
elif [[ "${scenario}" == kept-records || "${scenario}" == altered-instances ]]; then
    compose_args+=(--file "${script_dir}/compose.kept-records.yaml" --profile kept-records)
elif [[ "${scenario}" == moved-relay-order ]]; then
    compose_args+=(--file "${script_dir}/compose.moved-relay-order.yaml" --profile moved-relay-order)
elif [[ "${scenario}" == binding-endpoints ]]; then
    compose_args+=(--profile binding)
elif [[ "${scenario}" == crowded-links ]]; then
    compose_args+=(--file "${script_dir}/compose.crowded-links.yaml" --profile crowded-links)
elif [[ "${scenario}" == binding-rate-limit-pause ]]; then
    compose_args+=(--file "${script_dir}/compose.binding-rate-limit-pause.yaml" --profile binding-rate-limit-pause)
elif [[ "${scenario}" == hostname-handover ]]; then
    compose_args+=(--profile hostname-handover)
elif [[ "${scenario}" == lifetimes ]]; then
    compose_args+=(--profile lifetimes)
elif [[ "${scenario}" == graceful-stop || "${scenario}" == stopped-intake \
    || "${scenario}" == stopped-timers || "${scenario}" == drained-expiry \
    || "${scenario}" == parameter-live ]]; then
    compose_args+=(--profile events)
elif [[ "${scenario}" == stopped-poll ]]; then
    compose_args+=(--profile events --profile stopped-poll)
elif [[ "${scenario}" == stopped-retry ]]; then
    compose_args+=(--profile stopped-retry)
elif [[ "${scenario}" == domain-time ]]; then
    compose_args+=(--profile paced)
elif [[ "${scenario}" == alteration-handover || "${scenario}" == key-failures \
    || "${scenario}" == correlator-comparison || "${scenario}" == state-defaults \
    || "${scenario}" == relay-holds || "${scenario}" == relocate-leader-loss ]]; then
    compose_args+=(--profile events)
elif [[ "${scenario}" == credential-renewal ]]; then
    # The error-event observers and the helper that probes the certificate each interconnect
    # listener presents.
    compose_args+=(--profile events --profile credential-renewal)
fi
if [[ -n "${node_launch_dir}" ]]; then
    compose_args+=(--file "${script_dir}/compose.node-settings.yaml")
fi
if [[ "${scenario}" == capability-roll ]]; then
    compose_args+=(--file "${script_dir}/compose.capability-roll.yaml")
fi
if [[ "${scenario}" == acknowledgements ]]; then
    compose_args+=(--file "${script_dir}/compose.acknowledgements.yaml")
fi
if [[ "${scenario}" == replaced-owner || "${scenario}" == returned-replica \
        || "${scenario}" == missed-move || "${scenario}" == lost-list-owner ]]; then
    compose_args+=(--file "${script_dir}/compose.hourly-scan.yaml")
elif [[ "${scenario}" == moved-branch && "${fault}" == claimant-loss ]]; then
    compose_args+=(--file "${script_dir}/compose.claimant-loss.yaml")
elif [[ "${scenario}" == grown-topic || "${scenario}" == grown-topic-timers || "${scenario}" == twice-grown-topic ]]; then
    compose_args+=(--file "${script_dir}/compose.grown-topic.yaml")
elif [[ "${scenario}" == restarted-replica ]]; then
    compose_args+=(--file "${script_dir}/compose.restarted-replica.yaml")
elif [[ "${scenario}" == stopped-owner ]]; then
    compose_args+=(--file "${script_dir}/compose.stopped-owner.yaml")
elif [[ "${scenario}" == bound-group-stop ]]; then
    compose_args+=(--file "${script_dir}/compose.bound-group-stop.yaml")
elif [[ "${scenario}" == long-catalog ]]; then
    compose_args+=(--file "${script_dir}/compose.long-catalog.yaml")
fi
if [[ "${scenario}" == full-staging ]]; then
    compose_args+=(--file "${script_dir}/compose.full-staging.yaml")
fi
# A database-failure run isolates one of nervix-3's databases on a held, size-limited volume.
if [[ "${scenario}" == database-failure && "${fault}" == node-volume ]]; then
    compose_args+=(--file "${script_dir}/compose.database-failure.yaml")
elif [[ "${scenario}" == database-failure ]]; then
    compose_args+=(--file "${script_dir}/compose.consensus-failure.yaml")
elif [[ "${scenario}" == node-file-failure ]]; then
    compose_args+=(--file "${script_dir}/compose.node-file-failure.yaml")
fi
# A slow-replica run keeps every node's database on a filesystem of its own, which it can freeze.
if [[ "${scenario}" == slow-replica ]]; then
    compose_args+=(--file "${script_dir}/compose.slow-replica.yaml")
fi
# A three-node leader crash also qualifies the committed outward TLS policy through its failover.
if [[ "${scenario}" == leader-crash && "${node_count}" == "3" ]]; then
    compose_args+=(--file "${script_dir}/compose.outward-tls.yaml" --profile outward-tls)
fi
if [[ "${own_name_server}" == true ]]; then
    compose_args+=(--file "${script_dir}/compose.name-server.yaml")
fi

compose() {
    run_bounded "${compose_call_timeout:-120}" docker compose "${compose_args[@]}" "$@"
}

# Keep an exec's remote process under the same bound as its Docker client. Ending the client alone
# does not end a process inside a reusable helper. Both tool images provide timeout's -k form.
helper_request() {
    local service="$1"
    shift
    local remaining limit="${compose_call_timeout:-120}"
    remaining="$(remaining_seconds)"
    if ((remaining == 0)); then return 124; fi
    if ((limit > remaining)); then limit="${remaining}"; fi
    compose exec -T --interactive=false "${service}" timeout -k 5s "${limit}s" "$@" </dev/null
}

# Runs COMMAND_TEXT through the packaged CLI in the administration helper, in DOMAIN when one is
# named, and prints what the CLI printed. Docker carries the CLI's stdout and stderr as two streams
# and keeps no order between them, so a caller that reads the answer names a STDERR file: only the
# CLI's stdout, which holds the answer, is then printed, and its stderr is kept in that file.
# Without one, both streams are printed as they arrived. Fails with the CLI's status, or with 1 when
# the CLI succeeded but either stream reports an error.
run_cli() {
    local domain="$1"
    local command_text="$2"
    local stderr_file="${3:-}"
    local cli_output
    cli_output="$(mktemp "${artifact_dir}/.cli.XXXXXX")"
    local cli_status=0
    local domain_args=()
    if [[ -n "${domain}" ]]; then
        domain_args=(--domain "${domain}")
    fi
    local user_args=()
    if [[ -n "${cli_username:-}" ]]; then
        user_args=(--username "${cli_username}")
    fi
    # The rotation run keeps credentials out of its evidence. Its admin helper reads
    # NERVIX_PASSWORD from its own environment, away from Docker's recorded exec arguments.
    if [[ "${scenario:-}" != elasticsearch-rotation || -n "${cli_password:-}" ]]; then
        user_args+=(--password "${cli_password:-${CHAOS_PASSWORD}}")
    fi
    local client=(nervix-cli --server "http://${cli_host}:47391" "${domain_args[@]}"
        "${user_args[@]}" --command "${command_text}")
    local transcripts=("${cli_output}")
    if [[ -n "${stderr_file}" ]]; then
        helper_request admin "${client[@]}" </dev/null >"${cli_output}" 2>"${stderr_file}" || cli_status=$?
        transcripts+=("${stderr_file}")
    else
        helper_request admin "${client[@]}" </dev/null >"${cli_output}" 2>&1 || cli_status=$?
    fi
    cat "${cli_output}"
    if [[ "${cli_status}" -eq 0 ]] \
        && ! grep -Fq 'Error:' "${transcripts[@]}" \
        && ! grep -Eq '^error:' "${transcripts[@]}"; then
        rm -f "${cli_output}"
        return 0
    fi
    rm -f "${cli_output}"
    if [[ "${cli_status}" -eq 0 ]]; then
        return 1
    fi
    return "${cli_status}"
}

# Runs COMMAND_TEXT outside any domain, as run_cli does, keeping the CLI's stderr in the optional
# STDERR file.
cli_command() {
    local command_text="$1"
    run_cli "" "${command_text}" "${2:-}"
}

# shellcheck source=cluster-parameters.sh
source "${script_dir}/cluster-parameters.sh"
# shellcheck source=name-server.sh
source "${script_dir}/name-server.sh"

# Runs COMMAND_TEXT in the baseline domain, as run_cli does, keeping the CLI's stderr in the
# optional STDERR file.
domain_cli_command() {
    local command_text="$1"
    run_cli chaos_baseline "${command_text}" "${2:-}"
}

broker_admin() {
    # Administration has no input stream. Closing it also keeps Compose's attach lifetime out of
    # the offset observation's deadline, including when its caller holds an open input pipe.
    compose run --rm --no-deps -T --interactive=false broker-admin "$@" </dev/null
}

broker_offset_query() {
    # The running broker already owns the CLI and network. An offset observation borrows one
    # command execution, with no per-poll container creation or removal in its deadline.
    compose exec -T broker "$@" </dev/null
}

kcat() {
    compose run --rm --no-deps -T kcat "$@"
}

# Bash calls this when a command names no program on the PATH. A condition can turn that failure into
# any status, and a container that lacks a program also answers 127, so the name left here is what
# tells wait_for that this host could not evaluate its condition.
command_not_found_handle() {
    printf '%s: line %s: %s: command not found\n' "${BASH_SOURCE[1]}" "${BASH_LINENO[0]}" "$1" >&2
    printf '%s\n' "$1" >"${artifact_dir}/diagnostics/missing-program.txt"
    return 127
}

# Polls a condition until it holds. A condition that needs a program this host does not have never
# holds, whatever the product did, so it ends the run as a setup error.
wait_for() {
    local description="$1"
    local seconds="$2"
    shift 2
    local deadline=$((SECONDS + seconds))
    while ((SECONDS < deadline && SECONDS < overall_deadline)); do
        if "$@"; then
            printf 'ready: %s\n' "${description}"
            return 0
        fi
        if [[ -s "${artifact_dir}/diagnostics/missing-program.txt" ]]; then
            setup_error "waiting for ${description} needs a program this host does not have: $(<"${artifact_dir}/diagnostics/missing-program.txt")"
        fi
        sleep 1
    done
    printf 'timed out waiting for %s during phase %s\n' "${description}" "${current_phase}" >&2
    return 124
}

trim_file() {
    local path="$1"
    local max_bytes="$2"
    [[ -f "${path}" ]] || return 0
    local size
    size="$(wc -c <"${path}")"
    if ((size <= max_bytes)); then
        return 0
    fi
    local trimmed="${path}.trimmed"
    tail -c "${max_bytes}" "${path}" >"${trimmed}"
    mv "${trimmed}" "${path}"
}

redact_elasticsearch_evidence() {
    python3 "${script_dir}/elasticsearch-rotation.py" redact "${CHAOS_ELASTICSEARCH_TLS_DIR:-}"
}

capture_service_diagnostic() {
    local destination="$1"
    shift
    if [[ "${scenario}" == elasticsearch-rotation ]]; then
        "$@" 2>&1 | redact_elasticsearch_evidence
    else
        "$@" 2>&1
    fi >"${destination}"
}

capture_diagnostics() {
    set +e
    mkdir -p "${artifact_dir}/diagnostics"
    if [[ "${compose_ready}" == true ]]; then
        capture_service_diagnostic "${artifact_dir}/diagnostics/compose-ps.json" \
            timeout --foreground --kill-after=5s 30s \
            docker compose "${compose_args[@]}" ps --all --format json
        capture_service_diagnostic "${artifact_dir}/diagnostics/compose.log" \
            timeout --foreground --kill-after=5s 30s \
            docker compose "${compose_args[@]}" logs --no-color --timestamps --tail 2000
        trim_file "${artifact_dir}/diagnostics/compose.log" 2097152
    fi
    if ((${#fresh_cluster_compose_args[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s \
            docker compose "${fresh_cluster_compose_args[@]}" ps --all --format json \
            >"${artifact_dir}/diagnostics/fresh-compose-ps.json" 2>&1
        timeout --foreground --kill-after=5s 30s \
            docker compose "${fresh_cluster_compose_args[@]}" logs --no-color --timestamps --tail 2000 \
            >"${artifact_dir}/diagnostics/fresh-compose.log" 2>&1
        trim_file "${artifact_dir}/diagnostics/fresh-compose.log" 2097152
    fi

    # The recording is closed only after every heal, so it holds the run's own recovery actions.
    if docker_event_recording_finish diagnostics/docker-events.recording.json \
        "${docker_event_bytes_limit}"; then
        run_event_recording_covered=true
    fi

    mapfile -t owned_containers < <(
        docker container ls --all --quiet \
            --filter "label=io.nervix.chaos.run=${run_id}" 2>/dev/null
    )
    if ((${#owned_containers[@]} > 0)); then
        capture_service_diagnostic "${artifact_dir}/diagnostics/containers.json" \
            timeout --foreground --kill-after=5s 20s docker inspect "${owned_containers[@]}"
    else
        printf '[]\n' >"${artifact_dir}/diagnostics/containers.json"
    fi
    set -e
}

# Reads the labels of the resolved image and records its revision. A FIPS image uses an ML-DSA-65
# authority and node keys. An image that declares a Deloxide
# diagnostic selection runs every node as a diagnostic node: the compose overlay mounts a directory
# of this run into each node, which records its deadlock evidence there, and the run judges that
# evidence with the image's own report tool before it removes anything.
prepare_image_evidence() {
    local labels
    labels="$(run_bounded 30 docker image inspect --format '{{json .Config.Labels}}' "${image_id}")" \
        || setup_error "image '${image_ref}' cannot be inspected for its labels"
    diagnostic_selection="$(jq -r '(. // {})["io.nervix.diagnostic.selection"] // ""' <<<"${labels}")"
    local crypto_module
    crypto_module="$(jq -r '(. // {})["io.nervix.crypto.module"] // ""' <<<"${labels}")"
    if [[ "${crypto_module}" == aws-lc-fips-sys\ * ]]; then
        interconnect_key_algorithm="ML-DSA-65"
        interconnect_digest_args=()
        interconnect_leaf_key_usage="digitalSignature"
    fi
    local revision
    revision="$(jq -r '(. // {})["org.opencontainers.image.revision"] // ""' <<<"${labels}")"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.image_revision = (if $revision == "" then null else $revision end)
        | .interconnect_key_algorithm = $key_algorithm | .diagnostic = null' \
        --arg revision "${revision}" --arg key_algorithm "${interconnect_key_algorithm}"
    case "${diagnostic_selection}" in
        "") return 0 ;;
        deloxide | deloxide-order | deloxide-stress) ;;
        *) setup_error "image '${image_ref}' declares the unknown diagnostic selection '${diagnostic_selection}'" ;;
    esac
    run_bounded 30 docker run --rm --entrypoint /bin/sh "${image_id}" -eu -c \
        'test -x /usr/local/bin/nervix-deadlock-report' \
        || setup_error "diagnostic image '${image_ref}' does not package an executable nervix-deadlock-report"
    local number deadlock_nodes=3
    if ((node_count > deadlock_nodes)); then
        deadlock_nodes="${node_count}"
    fi
    for ((number = 1; number <= deadlock_nodes; number++)); do
        mkdir -p "${artifact_dir}/deadlock/node-${number}"
        # The image's user records the evidence, and the controller reads it back.
        chmod 0777 "${artifact_dir}/deadlock/node-${number}"
    done
    export CHAOS_DEADLOCK_DIR="${artifact_dir}/deadlock"
    compose_args+=(--file "${script_dir}/compose.diagnostic.yaml")
    if [[ "${node_count}" == "4" ]]; then
        compose_args+=(--file "${script_dir}/compose.diagnostic.four-node.yaml")
    fi
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.diagnostic = {selection: $selection, evidence: "deadlock",
                                    qualification: "deadlock/qualification.ndjson",
                                    verdict: "results/diagnostic-evidence.json"}
        | .artifact_limits += {deadlock_evidence_files_per_node: $files, deadlock_evidence_bytes: $bytes}' \
        --arg selection "${diagnostic_selection}" \
        --argjson files "${deadlock_evidence_files_per_node}" \
        --argjson bytes "${deadlock_evidence_bytes_limit}"
    printf 'diagnostic image: %s selection; every node records deadlock evidence under %s\n' \
        "${diagnostic_selection}" "${artifact_dir}/deadlock"
}

# Freezes every node container that still runs, so no process records a finding after its evidence
# is read, then qualifies each evidence file the nodes recorded with the image's own report tool,
# in a container without a network whose only mount is the node's evidence directory, read-only.
# Writes one record per file to deadlock/qualification.ndjson: its size, the tool's exit status and
# output, and the first line of its inspection, which names the recorded selection. A node's files
# beyond the run's bound, or beyond the qualification budget, are listed unjudged, and partially
# written files are listed as such. The frozen nodes run again afterwards, for cleanup or a retained
# deployment.
qualify_deadlock_evidence() {
    local records="${artifact_dir}/deadlock/qualification.ndjson"
    : >"${records}"
    local qualification_deadline=$((SECONDS + deadlock_qualification_budget_seconds))
    local running=()
    mapfile -t running < <(timeout --foreground --kill-after=5s 20s docker container ls --quiet \
        --filter "label=io.nervix.chaos.run=${run_id}" --filter label=io.nervix.chaos.role=node \
        --filter status=running 2>/dev/null)
    if ((${#running[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s docker pause "${running[@]}" \
            >"${artifact_dir}/deadlock/pause.txt" 2>&1
    fi
    # Every node the run started has a directory: the run's numbered nodes and any fresh cluster's.
    local node_dir
    for node_dir in "${artifact_dir}/deadlock/"*/; do
        node_dir="${node_dir%/}"
        [[ -d "${node_dir}" ]] || continue
        local node="${node_dir##*/}"
        local judged=0
        local path
        while IFS= read -r path; do
            local name="${path##*/}"
            local file="deadlock/${node}/${name}"
            local bytes
            bytes="$(stat -c %s "${path}" 2>/dev/null || printf '0')"
            if [[ "${name}" == *.partial ]]; then
                jq -nc --arg node "${node}" --arg file "${file}" --argjson bytes "${bytes}" \
                    '{node: $node, kind: "partial", file: $file, bytes: $bytes}' >>"${records}"
                continue
            fi
            local skipped=""
            if ((judged >= deadlock_evidence_files_per_node)); then
                skipped="the node recorded more evidence files than the run keeps"
            elif ((SECONDS >= qualification_deadline)); then
                skipped="the qualification budget of ${deadlock_qualification_budget_seconds} seconds expired first"
            fi
            if [[ -n "${skipped}" ]]; then
                jq -nc --arg node "${node}" --arg file "${file}" --argjson bytes "${bytes}" \
                    --arg skipped "${skipped}" \
                    '{node: $node, kind: "evidence", file: $file, bytes: $bytes, qualify_exit: null,
                      skipped: $skipped}' >>"${records}"
                continue
            fi
            judged=$((judged + 1))
            local tool_status=0
            local tool_bound=$((qualification_deadline - SECONDS))
            if ((tool_bound > 60)); then
                tool_bound=60
            fi
            # The dollars in this script are the container shell's arguments, not shell expansion.
            # shellcheck disable=SC2016
            timeout --foreground --kill-after=5s "${tool_bound}s" docker run --rm --pull never --network none \
                --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=deadlock-report \
                --mount "type=bind,src=${node_dir},dst=/evidence,readonly" \
                --entrypoint /bin/sh "${image_id}" -c \
                'nervix-deadlock-report inspect "$1" >&2 && exec nervix-deadlock-report qualify "$1"' \
                qualify "/evidence/${name}" \
                >"${path}.qualify.txt" 2>"${path}.inspect.txt" || tool_status=$?
            trim_file "${path}.qualify.txt" 65536
            trim_file "${path}.inspect.txt" 1048576
            jq -nc --arg node "${node}" --arg file "${file}" --argjson bytes "${bytes}" \
                --argjson status "${tool_status}" --rawfile qualify "${path}.qualify.txt" \
                --arg inspect_head "$(head -n 1 "${path}.inspect.txt")" \
                '{node: $node, kind: "evidence", file: $file, bytes: $bytes, qualify_exit: $status,
                  qualify_output: $qualify, inspect_head: $inspect_head,
                  qualification: "\($file).qualify.txt", inspection: "\($file).inspect.txt"}' \
                >>"${records}"
        done < <(find "${node_dir}" -maxdepth 1 -type f \
            \( -name 'deadlock-*.rkyv' -o -name 'deadlock-*.partial' \) 2>/dev/null | sort)
    done
    if ((${#running[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s docker unpause "${running[@]}" \
            >>"${artifact_dir}/deadlock/pause.txt" 2>&1
    fi
}

remove_private_keys() {
    rm -f \
        "${artifact_dir}/tls/ca-key.pem" \
        "${artifact_dir}/tls/"*-key.pem \
        "${artifact_dir}/tls/"*.csr \
        "${artifact_dir}/tls/"*.ext
    # The snowflake-appends scenario keeps its access tokens and its front's key here.
    rm -rf "${CHAOS_SNOWFLAKE_DIR}"
    if [[ "${scenario}" == elasticsearch-rollover ]]; then
        rm -rf "${artifact_dir}/tls/elasticsearch-tls"
    elif [[ "${scenario}" == elasticsearch-rotation && -n "${CHAOS_ELASTICSEARCH_TLS_DIR:-}" ]]; then
        remove_elasticsearch_fixture_secrets
    elif [[ "${scenario}" == bigquery-renewal ]]; then
        rm -rf "${artifact_dir}/tls/bigquery-tls" "${artifact_dir}/tls/google"
    fi
}

finish() {
    local status=$?
    trap - EXIT INT TERM HUP
    set +e
    local teardown_started="${SECONDS}"
    # A signal during the verifier self-check leaves the check executing. It ends first, so its
    # records are final before evidence is gathered and nothing it started outlives the run.
    if [[ -n "${chaos_verifier_pid}" ]]; then
        chaos_verifier_end "${artifact_dir}/diagnostics/verifier-self-test" \
            || printf 'cleanup could not remove what the verifier self-check left; see diagnostics/verifier-self-test/cleanup\n' >&2
    fi
    if [[ "${scenario}" == iceberg-commit-drop || "${scenario}" == slow-replica ]]; then
        # A frozen filesystem holds every process that writes to it, so every node's storage is thawed
        # before anything else reads or stops the nodes. cleanup.sh unmounts it once the nodes are gone.
        if [[ -n "${iceberg_drop_pid:-}" ]]; then
            kill "${iceberg_drop_pid}" 2>/dev/null
            wait "${iceberg_drop_pid}" 2>/dev/null
        fi
        timeout --foreground --kill-after=5s 90s "${script_dir}/storage-faults.sh" heal --run-id "${run_id}" \
            --image "${CHAOS_STORAGE_IMAGE}" --directory "${storage_dir}" \
            --output "${artifact_dir}/diagnostics/storage-heal.txt" \
            >"${artifact_dir}/diagnostics/storage-heal-status.txt" 2>&1 \
            || printf 'the storage of a node could not be thawed; see diagnostics/storage-heal.txt\n' >&2
    fi
    if [[ "${scenario}" == mixed-instability ]]; then
        # The sampler and every pause the controller still waits for end before anything is healed.
        if declare -F mixed_stop_sampler >/dev/null; then
            mixed_stop_sampler
        fi
        if declare -F mixed_stop_pause_injectors >/dev/null; then
            mixed_stop_pause_injectors
        fi
        if declare -F mixed_summarize_interrupted >/dev/null; then
            mixed_summarize_interrupted
        fi
    fi
    if [[ "${scenario}" == pause-resume ]]; then
        if [[ -n "${pause_injector_pid:-}" ]]; then
            kill "${pause_injector_pid}" 2>/dev/null
            wait "${pause_injector_pid}" 2>/dev/null
        fi
        mapfile -t active_injectors < <(
            docker container ls --quiet \
                --filter "label=io.nervix.chaos.run=${run_id}" \
                --filter label=io.nervix.chaos.role=fault 2>/dev/null
        )
        if ((${#active_injectors[@]} > 0)); then
            timeout --foreground --kill-after=5s 20s docker container rm --force \
                "${active_injectors[@]}" >"${artifact_dir}/diagnostics/pause-injector-heal.txt" 2>&1
        fi
        if [[ -n "${pause_target_id:-}" ]]; then
            timeout --foreground --kill-after=5s 20s docker inspect "${pause_target_id}" \
                >"${artifact_dir}/diagnostics/target-before-unpause.json" 2>&1
            if [[ "$(timeout --foreground --kill-after=5s 20s docker inspect --format '{{.State.Paused}}' "${pause_target_id}" 2>/dev/null)" == true ]]; then
                timeout --foreground --kill-after=5s 20s docker unpause "${pause_target_id}" \
                    >"${artifact_dir}/diagnostics/target-unpause.txt" 2>&1
            fi
        fi
    fi
    if [[ -n "${cluster_restart_sampler_pid:-}" ]]; then
        kill "${cluster_restart_sampler_pid}" 2>/dev/null
        wait "${cluster_restart_sampler_pid}" 2>/dev/null
    fi
    if [[ -n "${relocated_chain_trickle_pid:-}" ]]; then
        kill "${relocated_chain_trickle_pid}" 2>/dev/null
        wait "${relocated_chain_trickle_pid}" 2>/dev/null
    fi
    if [[ -n "${moved_timers_trickle_pid:-}" ]]; then
        kill "${moved_timers_trickle_pid}" 2>/dev/null
        wait "${moved_timers_trickle_pid}" 2>/dev/null
    fi
    if [[ -n "${claimed_timers_move_pid:-}" ]]; then
        kill "${claimed_timers_move_pid}" 2>/dev/null
        wait "${claimed_timers_move_pid}" 2>/dev/null
    fi
    if [[ -n "${moving_keys_backup_pid:-}" ]]; then
        kill "${moving_keys_backup_pid}" 2>/dev/null
        wait "${moving_keys_backup_pid}" 2>/dev/null
    fi
    if [[ -n "${moved_rows_drain_pid:-}" ]]; then
        kill "${moved_rows_drain_pid}" 2>/dev/null
        wait "${moved_rows_drain_pid}" 2>/dev/null
    fi
    if [[ -n "${missed_rows_label_pid:-}" ]]; then
        kill "${missed_rows_label_pid}" 2>/dev/null
        wait "${missed_rows_label_pid}" 2>/dev/null
    fi
    if [[ -n "${missed_rows_delete_pid:-}" ]]; then
        kill "${missed_rows_delete_pid}" 2>/dev/null
        wait "${missed_rows_delete_pid}" 2>/dev/null
    fi
    if declare -F outward_tls_stop_commit >/dev/null; then
        outward_tls_stop_commit
    fi
    if [[ "${fault}" == *-pause || "${scenario}" == mixed-instability || "${scenario}" == paused-subscriber ]]; then
        # A pause fault ends with its injector; one that outlived the controller is removed, and
        # every run-owned node it left paused runs again before anything else is captured.
        mapfile -t active_injectors < <(
            docker container ls --quiet \
                --filter "label=io.nervix.chaos.run=${run_id}" \
                --filter label=io.nervix.chaos.role=fault 2>/dev/null
        )
        if ((${#active_injectors[@]} > 0)); then
            timeout --foreground --kill-after=5s 20s docker container rm --force \
                "${active_injectors[@]}" >"${artifact_dir}/diagnostics/pause-injector-heal.txt" 2>&1
        fi
        local paused_id
        while IFS= read -r paused_id; do
            [[ -n "${paused_id}" ]] || continue
            if [[ "$(timeout --foreground --kill-after=5s 20s docker inspect --format '{{.State.Paused}}' "${paused_id}" 2>/dev/null)" == true ]]; then
                timeout --foreground --kill-after=5s 20s docker unpause "${paused_id}" \
                    >>"${artifact_dir}/diagnostics/target-unpause.txt" 2>&1
            fi
        done < <(docker container ls --quiet --filter "label=io.nervix.chaos.run=${run_id}" \
            --filter label=io.nervix.chaos.role=node 2>/dev/null)
    fi
    if [[ "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${scenario}" == former-owner-restart || "${fault}" == *-partition || "${scenario}" == mixed-instability || "${scenario}" == graceful-stop || "${scenario}" == observed-handoff || "${scenario}" == moved-partition || "${scenario}" == moved-rows || "${scenario}" == relocated-chain || "${scenario}" == late-switch || "${scenario}" == failed-swap || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-timers || "${scenario}" == stopped-retry || "${scenario}" == hostname-handover || "${scenario}" == backup-moving-keys || "${scenario}" == kept-records || "${scenario}" == interrupted-copy || "${scenario}" == stale-claim || "${scenario}" == interrupted-takeover || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == crowded-sender || "${scenario}" == claimed-timers ]]; then
        local heal_prefix=network
        if [[ "${scenario}" == partition-recovery ]]; then
            heal_prefix=partition
        elif [[ "${scenario}" == former-owner-restart || "${fault}" == *-partition ]]; then
            heal_prefix=isolation
        fi
        # Heal before anything else so neither retained resources nor diagnostics stay partitioned.
        timeout --foreground --kill-after=5s 180s \
            "${script_dir}/network-faults.sh" heal --run-id "${run_id}" \
            --nettools "${CHAOS_NETTOOLS_IMAGE}" \
            --output "${artifact_dir}/diagnostics/${heal_prefix}-heal.txt" \
            >"${artifact_dir}/diagnostics/${heal_prefix}-heal-status.txt" 2>&1 \
            || printf 'network fault healing on exit reported a failure\n' \
                >>"${artifact_dir}/diagnostics/${heal_prefix}-heal-status.txt"
        if [[ -n "${partition_restart_id:-}" && "${partition_restart_started:-true}" != true \
            && "$(timeout --foreground --kill-after=5s 20s docker inspect --format '{{.State.Running}}' "${partition_restart_id}" 2>/dev/null)" == false ]]; then
            timeout --foreground --kill-after=5s 30s docker start "${partition_restart_id}" \
                >"${artifact_dir}/diagnostics/partition-restart-heal.txt" 2>&1
        fi
    fi
    # A storage-failure run can end while its volume is full. Empty it before any stopped node
    # starts again, so neither retained resources nor diagnostics keep the storage fault.
    if [[ "${scenario}" == database-failure || "${scenario}" == node-file-failure ]]; then
        local storage_holder
        storage_holder="$(timeout --foreground --kill-after=5s 20s docker container ls --quiet --no-trunc \
            --filter "label=io.nervix.chaos.run=${run_id}" --filter label=io.nervix.chaos.role=volume-holder \
            2>/dev/null)" || storage_holder=""
        if [[ -n "${storage_holder}" ]]; then
            timeout --foreground --kill-after=5s 30s docker exec "${storage_holder}" \
                sh -ec 'rm -f /held/*/.chaos-fill' \
                >"${artifact_dir}/diagnostics/storage-heal.txt" 2>&1 \
                || printf 'storage fault healing on exit reported a failure\n' \
                    >>"${artifact_dir}/diagnostics/storage-heal.txt"
        fi
    fi
    # A node-settings case can hold a node stopped with settings it chose for one process, such as a
    # heartbeat its peers refuse; every node starts again with the deployment's own.
    if [[ -n "${node_launch_dir}" ]]; then
        local launch_settings
        for launch_settings in "${node_launch_dir}"/nervix-*/settings.env; do
            [[ -f "${launch_settings}" ]] && : >"${launch_settings}"
        done
    fi
    # A recovery case can end while it holds nodes stopped; start them after every heal so retained
    # resources and diagnostics never leave a node down.
    local stopped_id
    for stopped_id in ${recovery_stopped_ids[@]+"${recovery_stopped_ids[@]}"}; do
        timeout --foreground --kill-after=5s 20s docker inspect "${stopped_id}" \
            >"${artifact_dir}/diagnostics/stopped-node-${stopped_id:0:12}.json" 2>&1
        if [[ "$(timeout --foreground --kill-after=5s 20s docker inspect --format '{{.State.Running}}' "${stopped_id}" 2>/dev/null)" == false ]]; then
            timeout --foreground --kill-after=5s 30s docker start "${stopped_id}" \
                >>"${artifact_dir}/diagnostics/stopped-node-heal.txt" 2>&1
        fi
    done
    if [[ "${scenario}" == *-crash && -n "${crash_target_id:-}" \
        && "${crash_restarted:-false}" != true ]]; then
        timeout --foreground --kill-after=5s 20s docker inspect "${crash_target_id}" \
            >"${artifact_dir}/diagnostics/target-before-heal.json" 2>&1
        if [[ "$(timeout --foreground --kill-after=5s 20s docker inspect --format '{{.State.Running}}' "${crash_target_id}" 2>/dev/null)" == false ]]; then
            timeout --foreground --kill-after=5s 30s docker start "${crash_target_id}" \
                >"${artifact_dir}/diagnostics/target-heal.txt" 2>&1
        fi
    fi
    capture_diagnostics
    # A run that otherwise passed still fails when its Docker event evidence is incomplete. A run
    # that already failed keeps its own classification, with the recording's bounds as evidence.
    if [[ "${status}" -eq 0 && "${run_event_recording_covered}" != true ]]; then
        status=1
        failure_category=controller
        current_phase='Docker event recording'
        if [[ -s "${artifact_dir}/diagnostics/docker-events.recording.json" ]]; then
            printf 'controller failure: %s; bounds in diagnostics/docker-events.recording.json\n' \
                "$(jq -r '.reason' "${artifact_dir}/diagnostics/docker-events.recording.json")" >&2
        else
            printf '%s\n' 'controller failure: the run has no live Docker event recording' >&2
        fi
    fi
    # The covered recording holds the creation of every run-owned container, so it shows whether
    # each came from the Nervix image or a pinned tool image that the manifest records.
    if [[ "${run_event_recording_covered}" == true ]]; then
        local images_status=0
        "${script_dir}/verify-docker-events.sh" images \
            --recording "${artifact_dir}/diagnostics/docker-events.ndjson" \
            --manifest "${artifact_dir}/manifest.json" \
            --output "${artifact_dir}/results/container-images.json" || images_status=$?
        if [[ "${status}" -eq 0 && "${images_status}" -ne 0 ]]; then
            status=1
            failure_category=controller
            current_phase='container image identity'
            printf '%s\n' 'controller failure: every run-owned container must come from a recorded image; see results/container-images.json' >&2
        fi
    fi
    # A diagnostic image's evidence is judged once the closed recording names every process the
    # nodes started, and before cleanup removes anything. An active deadlock or a failed diagnostic
    # execution ended a node, which explains whatever else the run observed, so it classifies a run
    # that already failed too; any other problem fails a run that otherwise passed.
    local diagnostic_failed=false
    if [[ -n "${diagnostic_selection}" && "${compose_ready}" == true ]]; then
        qualify_deadlock_evidence
        local diagnostic_status=0
        "${script_dir}/verify-diagnostic-evidence.sh" \
            --recording "${artifact_dir}/diagnostics/docker-events.ndjson" \
            --recording-covered "${run_event_recording_covered}" \
            --qualification "${artifact_dir}/deadlock/qualification.ndjson" \
            --selection "${diagnostic_selection}" --nodes "${node_count}" \
            ${fresh_cluster_evidence_nodes[@]+"${fresh_cluster_evidence_nodes[@]}"} \
            --max-files-per-node "${deadlock_evidence_files_per_node}" \
            --max-bytes "${deadlock_evidence_bytes_limit}" \
            --output "${artifact_dir}/results/diagnostic-evidence.json" \
            2>"${artifact_dir}/deadlock/verdict.txt" || diagnostic_status=$?
        if [[ "${diagnostic_status}" -ne 0 ]]; then
            local diagnostic_category=controller
            if [[ "${diagnostic_status}" -eq 1 ]]; then
                diagnostic_category="$(jq -r '.category // "controller"' \
                    "${artifact_dir}/results/diagnostic-evidence.json" 2>/dev/null || printf 'controller')"
            fi
            if [[ "${status}" -eq 0 ]]; then
                status=1
                diagnostic_failed=true
                failure_category="${diagnostic_category}"
                current_phase='diagnostic evidence'
            elif jq -e '.active_deadlock or .diagnostic_failure' \
                "${artifact_dir}/results/diagnostic-evidence.json" >/dev/null 2>&1; then
                diagnostic_failed=true
                failure_category=diagnostic
            fi
            printf 'diagnostic evidence did not qualify; see results/diagnostic-evidence.json:\n' >&2
            sed 's/^/  /' "${artifact_dir}/deadlock/verdict.txt" >&2
        fi
    fi

    if [[ "${status}" -ne 0 && ( "${scenario}" == *-crash || "${scenario}" == pause-resume || "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${recovery_scenario}" == true || "${diagnostic_failed}" == true ) ]]; then
        local reproducer_image="${image_id:-${image_ref}}"
        if [[ "${image_ref}" == *@sha256:* ]]; then
            reproducer_image="${image_ref}"
        elif [[ -n "${image_digest}" ]]; then
            reproducer_image="${image_digest%%,*}"
        fi
        local reproducer
        if [[ "${scenario}" == mixed-instability ]]; then
            # Once the run directory records the deployment, it holds everything a replay reuses.
            # Before then a replay of the run's own source reproduces a failed replay, and a run
            # command reproduces any other run with its plan or with what selects it, together with
            # every other option that shaped it.
            if mixed_replayable; then
                reproducer="$(printf 'just chaos replay %q' "${artifact_dir}")"
            elif [[ -n "${replay_dir}" ]]; then
                reproducer="$(printf 'just chaos replay %q' "${replay_dir}")"
            else
                if [[ -s "${artifact_dir}/mixed/plan.json" ]]; then
                    reproducer="$(printf 'just chaos run mixed-instability --image %q --plan %q' \
                        "${reproducer_image}" "${artifact_dir}/mixed/plan.json")"
                else
                    reproducer="$(printf 'just chaos run mixed-instability --image %q --seed %q --duration %q --policy %q --coverage %q' \
                        "${reproducer_image}" "${mixed_seed}" "${mixed_duration}" "${mixed_policy}" "${mixed_coverage}")"
                fi
                if [[ "${records_option_set}" == true ]]; then
                    reproducer+="$(printf ' --records %q' "${record_count}")"
                fi
                if [[ "${timeout_option_set}" == true ]]; then
                    reproducer+="$(printf ' --timeout %q' "${overall_timeout}")"
                fi
                if [[ "${limit_option_set}" == true ]]; then
                    reproducer+="$(printf ' --max-memory-bytes %q --max-recovery-backlog %q --max-pending %q' \
                        "${max_memory_bytes}" "${max_recovery_backlog}" "${max_pending}")"
                fi
            fi
        elif [[ "${scenario}" == pause-resume ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
        elif [[ "${scenario}" == partition-recovery ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --records %q --case %q --partition-seconds %q' \
                "${scenario}" "${reproducer_image}" "${record_count}" "${partition_case}" "${partition_seconds}")"
        elif [[ "${scenario}" == stale-follower ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
        elif [[ "${scenario}" == former-owner-restart ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --records %q --isolation-seconds %q' \
                "${scenario}" "${reproducer_image}" "${record_count}" "${isolation_seconds}")"
        elif [[ "${scenario}" == stateful || "${scenario}" == endpoints || "${scenario}" == binding-endpoints || "${scenario}" == lifetimes || "${scenario}" == domain-time ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --nodes %q --fault %q --records %q' \
                "${scenario}" "${reproducer_image}" "${node_count}" "${fault}" "${record_count}")"
            if [[ "${scenario}" == binding-endpoints ]]; then
                reproducer+="$(printf ' --binding-image %q' "${tool_image_ids[binding]:-${binding_image_ref}}")"
            fi
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
            if [[ "${stateful_partitions_set}" == true ]]; then
                reproducer+="$(printf ' --state-partitions %q' "${stateful_partitions}")"
            fi
            if [[ -n "${fault_node}" ]]; then
                reproducer+="$(printf ' --fault-node %q' "${fault_node}")"
            fi
            if [[ "${inspect_state}" == true ]]; then
                reproducer+=' --inspect-state'
            fi
            if [[ "${fill_data}" == true ]]; then
                reproducer+=' --fill-data'
            fi
        elif [[ "${scenario}" == database-failure ]]; then
            # The deployment fixes the node and its volume; an expected failure is part of the
            # reproduction of a red run.
            reproducer="$(printf 'just chaos run %q --image %q --fault %q --records %q' \
                "${scenario}" "${reproducer_image}" "${fault}" "${record_count}")"
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
            if ((${#expected_failure_symptoms[@]} > 0)); then
                reproducer+="$(printf ' --expect-failure %q' "$(IFS=,; printf '%s' "${expected_failure_symptoms[*]}")")"
            fi
        elif [[ "${scenario}" == repartition ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --fault %q --partitioning %q --state-replicas %q --records %q' \
                "${scenario}" "${reproducer_image}" "${fault}" "${repartition_partitioning}" \
                "${repartition_state_replicas}" "${record_count}")"
            if [[ "${repartition_partitioning}" != declared ]]; then
                reproducer+="$(printf ' --growth %q' "${repartition_growth}")"
            fi
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
        elif [[ "${scenario}" == alteration-handover || "${scenario}" == stopped-intake || "${scenario}" == stopped-rate-limit || "${scenario}" == rate-limit-skip || "${scenario}" == rate-limit-pause || "${scenario}" == stopped-poll \
            || "${scenario}" == hostname-handover \
            || "${scenario}" == correlator-comparison || "${scenario}" == correlator-takeover || "${scenario}" == window-result || "${scenario}" == cbor-decimal \
            || "${scenario}" == window-terminal || "${scenario}" == returning-branch || "${scenario}" == moved-branch \
            || "${scenario}" == full-staging \
            || "${scenario}" == surviving-copy || "${scenario}" == missing-copy \
            || "${scenario}" == equal-copies || "${scenario}" == replaced-replica \
            || "${scenario}" == relocated-chain || "${scenario}" == relay-holds \
            || "${scenario}" == traded-keys || "${scenario}" == new-keys \
            || "${scenario}" == late-switch \
            || "${scenario}" == grown-topic || "${scenario}" == grown-topic-timers || "${scenario}" == second-growth || "${scenario}" == twice-grown-topic || "${scenario}" == restarted-partition || "${scenario}" == reset-moving-keys \
            || "${scenario}" == paused-endpoint || "${scenario}" == stopped-requests \
            || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-retry || "${scenario}" == iceberg-commit-drop \
            || "${scenario}" == snowflake-appends || "${scenario}" == elasticsearch-rollover \
            || "${scenario}" == elasticsearch-rotation || "${scenario}" == bigquery-renewal \
            || "${scenario}" == kept-connections || "${scenario}" == kept-records || "${scenario}" == altered-instances \
            || "${scenario}" == moved-timers || "${scenario}" == claimed-timers || "${scenario}" == stopped-timers || "${scenario}" == unplaced-reader || "${scenario}" == prometheus-exposition \
            || "${scenario}" == inferencer-errors || "${scenario}" == backup-moving-keys ]]; then
            # These runs take no option beyond their records, which nodes moved-branch crashes and
            # what an alteration replaces; the restarts of window-terminal and full-staging are part
            # of their scenarios. An expected failure is part of their reproduction.
            reproducer="$(printf 'just chaos run %q --image %q --nodes %q --records %q' \
                "${scenario}" "${reproducer_image}" "${node_count}" "${record_count}")"
            if [[ "${scenario}" == moved-branch ]]; then
                reproducer+="$(printf ' --fault %q' "${fault}")"
            fi
            if [[ "${alteration_replaces_set}" == true ]]; then
                reproducer+="$(printf ' --replaces %q' "${alteration_replaces}")"
            fi
            if [[ "${kept_records_session_set}" == true ]]; then
                reproducer+="$(printf ' --kept-records-session %q' "${kept_records_session}")"
            fi
            if ((${#expected_failure_symptoms[@]} > 0)); then
                reproducer+="$(printf ' --expect-failure %q' "$(IFS=,; printf '%s' "${expected_failure_symptoms[*]}")")"
            fi
        elif [[ "${scenario}" == relocate-leader-loss ]]; then
            # The seed draws where each round's kill lands, and the round count is the run's own.
            # An expected failure is part of its reproduction.
            reproducer="$(printf 'just chaos run %q --image %q --records %q --seed %q' \
                "${scenario}" "${reproducer_image}" "${record_count}" "${relocate_leader_loss_seed}")"
            if ((relocate_leader_loss_rounds != 6)); then
                reproducer="$(printf 'CHAOS_RELOCATE_LEADER_LOSS_ROUNDS=%q %s' "${relocate_leader_loss_rounds}" "${reproducer}")"
            fi
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
            if ((${#expected_failure_symptoms[@]} > 0)); then
                reproducer+="$(printf ' --expect-failure %q' "$(IFS=,; printf '%s' "${expected_failure_symptoms[*]}")")"
            fi
        elif [[ "${scenario}" == degraded-links ]]; then
            reproducer="$(printf 'just chaos run %q --image %q --records %q --profile %q --load-interval-ms %q --baseline-seconds %q --degrade-seconds %q --drain-seconds %q --max-backlog %q --max-recovery-backlog %q --max-memory-bytes %q --max-pending %q --min-throughput-pct %q' \
                "${scenario}" "${reproducer_image}" "${record_count}" "${degradation_profile}" "${load_interval_ms}" "${baseline_seconds}" "${degrade_seconds}" "${drain_seconds}" "${max_backlog}" "${max_recovery_backlog}" "${max_memory_bytes}" "${max_pending}" "${min_throughput_pct}")"
        elif [[ "${scenario}" == backup-fault ]]; then
            # A backup fault runs only on three nodes and requires its fault.
            reproducer="$(printf 'just chaos run %q --image %q --fault %q --records %q' \
                "${scenario}" "${reproducer_image}" "${fault}" "${record_count}")"
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
        elif [[ "${scenario}" == restore-fresh-cluster || "${scenario}" == restore-volume || "${scenario}" == node-file-failure ]]; then
            # These scenarios run only on three nodes and choose their own fault timing.
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
        elif [[ "${scenario}" == restore-fault ]]; then
            # A restore fault runs only on three nodes and requires its fault.
            reproducer="$(printf 'just chaos run %q --image %q --fault %q --records %q' \
                "${scenario}" "${reproducer_image}" "${fault}" "${record_count}")"
            if [[ "${outage_option_set}" == true ]]; then
                reproducer+="$(printf ' --outage-seconds %q' "${outage_seconds}")"
            fi
        elif [[ "${scenario}" == graceful-stop || "${scenario}" == key-failures || "${scenario}" == observed-handoff \
            || "${scenario}" == moved-partition || "${scenario}" == moved-rows || "${scenario}" == replaced-owner \
            || "${scenario}" == returned-replica || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica \
            || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop \
            || "${scenario}" == replaced-state || "${scenario}" == missed-move \
            || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == paused-subscriber \
            || "${scenario}" == state-defaults || "${scenario}" == slow-replica \
            || "${scenario}" == credential-renewal || "${scenario}" == crowded-relays \
            || "${scenario}" == many-rows || "${scenario}" == crowded-links || "${scenario}" == binding-rate-limit-pause \
            || "${scenario}" == interrupted-copy || "${scenario}" == stale-claim \
            || "${scenario}" == interrupted-takeover || "${scenario}" == long-catalog \
            || "${scenario}" == wasm-replica-loss || "${scenario}" == wasm-reset-owner-loss \
            || "${scenario}" == wasm-change-before-failover \
            || "${scenario}" == wasm-state-delete \
            || "${scenario}" == crowded-sender ]]; then
            # A graceful stop, the key failures, an observed handoff, a moved partition, the moved
            # rows, a replaced owner, a returned replica, a restarted replica, a stopped owner,
            # replaced states, a missed move, a missed inherited move, a paused subscriber, the state
            # defaults, a slow replica, a credential renewal, the crowded relays, the many rows, the
            # crowded links, an interrupted copy, the loss of a WASM replica or of a reset
            # processor's owner and the crowded sender run only on three nodes, and an expected
            # failure is part of their run.
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
            if [[ "${scenario}" == crowded-links || "${scenario}" == binding-rate-limit-pause ]]; then
                reproducer+="$(printf ' --binding-image %q' "${tool_image_ids[binding]:-${binding_image_ref}}")"
            fi
            if ((${#expected_failure_symptoms[@]} > 0)); then
                reproducer+="$(printf ' --expect-failure %q' "$(IFS=,; printf '%s' "${expected_failure_symptoms[*]}")")"
            fi
        elif [[ "${scenario}" == held-rows || "${scenario}" == resumed-owner \
            || "${scenario}" == drained-expiry || "${scenario}" == lost-relay-owner \
            || "${scenario}" == moved-relay-order ]]; then
            # The held rows, a resumed owner, the drained expiry, a lost relay owner and the moved
            # relay order run only on three nodes, and an expected failure is part of their run.
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
            if ((${#expected_failure_symptoms[@]} > 0)); then
                reproducer+="$(printf ' --expect-failure %q' "$(IFS=,; printf '%s' "${expected_failure_symptoms[*]}")")"
            fi
        elif [[ "${node_settings_scenario}" == true ]]; then
            # A node-settings scenario runs only on three nodes and holds no fixed outage.
            reproducer="$(printf 'just chaos run %q --image %q --records %q' \
                "${scenario}" "${reproducer_image}" "${record_count}")"
        else
            reproducer="$(printf 'just chaos run %q --image %q --nodes %q --records %q --outage-seconds %q' \
                "${scenario}" "${reproducer_image}" "${node_count}" "${record_count}" "${outage_seconds}")"
        fi
        if [[ "${connector_metrics}" == true ]]; then
            reproducer+=' --connector-metrics'
        fi
        local evidence_path
        local evidence_paths=()
        for evidence_path in \
            diagnostics/docker-events.ndjson diagnostics/docker-events.stderr \
            diagnostics/containers.json \
            diagnostics/compose.log crash/fault-command.json crash/pumba.txt \
            diagnostics/image-package/result.json diagnostics/image-package/stdout.txt \
            diagnostics/image-package/stderr.txt diagnostics/image-package/inspect.json \
            diagnostics/image-package/inspect.stderr \
            diagnostics/binding-controls.txt diagnostics/binding-provenance.json \
            diagnostics/binding-provenance.stderr \
            diagnostics/startup-status/result.json diagnostics/startup-status/stdout.txt \
            diagnostics/startup-status/stderr.txt public/cluster-status.attempt.txt \
            crash/kill-events.ndjson crash/all-node-events.ndjson \
            crash/killed.json crash/held.json \
            crash/started.json crash/final.json crash/before-all-nodes.json \
            crash/status-nervix-1.attempt.txt \
            crash/status-nervix-2.attempt.txt crash/status-nervix-3.attempt.txt \
            crash/control-results.json traffic/accepted-input.ndjson \
            diagnostics/target-before-unpause.json diagnostics/target-unpause.txt \
            results/pause-progress.json \
            traffic/observed-output.ndjson results/crash-progress.json results/outward-tls.json \
            results/ledger.json results/ledger.txt results/load-pacing.json \
            results/output-boundary.json traffic/output-boundary.ndjson \
            results/state-load-pacing.json results/paced-load-pacing.json \
            results/container-images.json; do
            if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                evidence_paths+=("${evidence_path}")
            fi
        done
        if [[ -d "${artifact_dir}/traffic/offsets" ]]; then
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/traffic/offsets" -mindepth 2 -maxdepth 2 -type f \
                \( -name 'result.json' -o -name 'stdout.txt' -o -name 'stderr.txt' \) -size +0c | sort)
        fi
        # A failed self-check names its output, the probe records a failed or interrupted self-test
        # retained, the run labels its parts recorded and what cleanup found under them.
        if [[ "${current_phase}" == "verifier self-check" \
            && -s "${artifact_dir}/results/verifier-self-test.txt" ]]; then
            evidence_paths+=(results/verifier-self-test.txt)
        fi
        if [[ -d "${artifact_dir}/diagnostics/verifier-self-test" ]]; then
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/diagnostics/verifier-self-test" -type f \
                \( -name '*.probe.json' -o -name '*.helper-state.json' -o -name '*.helper-events.ndjson' \
                -o -name 'run-ids.txt' -o -name 'cleanup.json' \) \
                -size +0c | sort)
        fi
        if [[ -n "${diagnostic_selection}" ]]; then
            for evidence_path in results/diagnostic-evidence.json deadlock/qualification.ndjson \
                deadlock/verdict.txt; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/deadlock" -mindepth 2 -maxdepth 2 -type f -size +0c 2>/dev/null | sort)
        fi
        # Every Docker-event window records the bounds of the recording it was read from.
        while IFS= read -r evidence_path; do
            evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
        done < <(find "${artifact_dir}" -type f -name '*.recording.json' -size +0c 2>/dev/null | sort)
        # The outward TLS observations of a three-node leader crash: transcripts, probe documents,
        # verdicts and the commit attempts, judged or not.
        if [[ -d "${artifact_dir}/crash/outward-tls" ]]; then
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/crash/outward-tls" -type f -size +0c 2>/dev/null | sort)
        fi
        if [[ "${scenario}" == pause-resume ]]; then
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/pauses" -type f \
                \( -name 'result.json' -o -name 'duration.json' -o -name 'pause-events.ndjson' \
                -o -name 'all-node-events.ndjson' -o -name 'pumba.txt' \
                -o -name 'fault-command.json' -o -name 'observer.log' \) \
                -size +0c 2>/dev/null)
        fi
        if [[ "${scenario}" == partition-recovery ]]; then
            for evidence_path in results/partition-findings.ndjson results/partition-recovery.json \
                diagnostics/partition-heal.txt diagnostics/network-preflight.txt; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/partitions" -type f \
                \( -name 'plan.json' -o -name 'result.json' -o -name 'samples.ndjson' \
                -o -name 'links-*.json' -o -name '*-netem.json' -o -name '*-iptables.json' \
                -o -name '*-netem.log' -o -name '*-iptables.log' -o -name 'control-*.json' \
                -o -name 'consumer-group-*.json' -o -name 'node-events.ndjson' \
                -o -name 'kill-events.ndjson' \
                -o -name 'isolation-boundary.json' -o -name 'observer.log' \) \
                -size +0c 2>/dev/null | sort)
        fi
        if [[ "${recovery_scenario}" == true ]]; then
            for evidence_path in "results/${scenario}-progress.json" results/recovery-findings.ndjson \
                diagnostics/isolation-heal.txt diagnostics/network-preflight.txt \
                diagnostics/stopped-node-heal.txt; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            for evidence_path in manifest.json fixtures/input.ndjson fixtures/baseline.plexus \
                mixed/plan-validation.json results/mixed-trace.json results/mixed-resources.json \
                results/mixed-instability.json; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            if [[ -d "${artifact_dir}/mixed/steps" ]]; then
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/mixed/steps" -mindepth 2 -maxdepth 2 -type f \
                    \( -name 'result.json' -o -name 'recovered.json' -o -name 'hold-*.json' -o -name 'nodes.json' \) \
                    -size +0c 2>/dev/null | sort)
            fi
            # The symptoms a scenario's verdict named (expected-failure.sh).
            if [[ -s "${artifact_dir}/results/symptoms.json" ]]; then
                evidence_paths+=(results/symptoms.json)
            fi
            for evidence_path in graceful-stop/stop-answer.txt graceful-stop/stop.exit \
                stopped-intake/stop-answer.txt stopped-intake/stop.exit stopped-intake/describe-domain.txt \
                stopped-poll/stop-answer.txt stopped-poll/stop.exit stopped-poll/describe-domain.txt; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            local case_directory
            for case_directory in stale former-owner restart stateful stateful/database-failure repartition endpoints lifetimes domain-time mixed graceful-stop \
                stopped-intake stopped-rate-limit rate-limit-skip rate-limit-pause stopped-poll alteration-handover key-failures correlator-comparison correlator-takeover window-result cbor-decimal window-terminal returning-branch relocate-leader-loss moved-branch full-staging replaced-owner returned-replica surviving-copy missing-copy equal-copies replaced-replica replaced-state observed-handoff moved-partition moved-rows relocated-chain relay-holds traded-keys new-keys late-switch grown-topic grown-topic-timers second-growth twice-grown-topic restarted-partition reset-moving-keys backup-moving-keys paused-endpoint stopped-requests stopped-confirmations stopped-retry iceberg-commit-drop snowflake-appends elasticsearch-rollover elasticsearch-rotation bigquery-renewal paused-subscriber inferencer-errors state-defaults slow-replica wasm-replica-loss wasm-reset-owner-loss wasm-change-before-failover wasm-state-delete crowded-relays crowded-sender capability-roll parameter-return \
                restarted-replica blocked-replica stopped-owner stopped-owner/link stopped-owner/stop \
                bound-group-stop bound-group-stop/link bound-group-stop/stop \
                many-rows crowded-links interrupted-copy stale-claim interrupted-takeover long-catalog missed-move missed-move/away missed-inherited-move missed-inherited-move/away missed-rows missed-rows/away lost-list-owner lost-list-owner/away lost-list-owner/loss \
                parameter-live prerequisite-refusal credential-renewal kept-connections kept-records altered-instances resumed-owner moved-relay-order \
                resumed-owner/pause lost-relay-owner lost-relay-owner/kill \
                node-file-failure/upload node-file-failure/replica node-file-failure/restore moved-timers claimed-timers stopped-timers unplaced-reader prometheus-exposition prometheus-exposition/kill; do
                [[ -d "${artifact_dir}/${case_directory}" ]] || continue
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/${case_directory}" -maxdepth 1 -type f \
                    \( -name '*.json' -o -name '*.ndjson' -o -name 'pumba*.txt' -o -name '*.log' \) \
                    -size +0c 2>/dev/null | sort)
            done
            # What a held-rows run read of its reorderer and of both sources, and its verdict.
            if [[ "${scenario}" == held-rows ]]; then
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/held-rows" -maxdepth 1 -type f \
                    \( -name '*.json' -o -name '*.ndjson' \) -size +0c 2>/dev/null | sort)
            fi
            # What a drained-expiry run read of its branches and its outage, and its verdict.
            if [[ "${scenario}" == drained-expiry ]]; then
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/drained-expiry" -maxdepth 1 -type f \
                    \( -name '*.json' -o -name '*.ndjson' -o -name 'pumba*.txt' -o -name '*.log' \) \
                    -size +0c 2>/dev/null | sort)
            fi
            # A credential renewal's steps: each step's record, signal, logs and probe documents.
            if [[ -d "${artifact_dir}/credential-renewal/steps" ]]; then
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/credential-renewal/steps" -mindepth 2 -maxdepth 2 -type f \
                    \( -name '*.json' -o -name '*.ndjson' -o -name '*.log' \) -size +0c 2>/dev/null | sort)
            fi
            # A hostname hand-over's plan, routes, posts, revisions and network evidence.
            if [[ -d "${artifact_dir}/hostname-handover" ]]; then
                while IFS= read -r evidence_path; do
                    evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
                done < <(find "${artifact_dir}/hostname-handover" -maxdepth 1 -type f \
                    \( -name '*.json' -o -name '*.ndjson' -o -name 'pumba*.txt' -o -name '*.log' \) \
                    -size +0c 2>/dev/null | sort)
            fi
        fi
        if [[ "${scenario}" == degraded-links ]]; then
            for evidence_path in results/degraded-progress.json results/degraded-links.json \
                degraded/samples.ndjson degraded/actions.ndjson \
                degraded/findings.ndjson \
                degraded/baseline.json diagnostics/network-heal.txt; do
                if [[ -s "${artifact_dir}/${evidence_path}" ]]; then
                    evidence_paths+=("${evidence_path}")
                fi
            done
            while IFS= read -r evidence_path; do
                evidence_paths+=("${evidence_path#"${artifact_dir}/"}")
            done < <(find "${artifact_dir}/degraded" -type f \
                \( -name 'effect-verdict.txt' -o -name 'rules-installed.txt' \
                -o -name 'ping-fault.json' -o -name 'rate-fault.json' \
                -o -name 'recovery-deadline.json' \) \
                -size +0c 2>/dev/null | sort)
        fi
        local evidence_json
        evidence_json="$(printf '%s\n' "${evidence_paths[@]}" \
            | jq -Rsc 'split("\n") | map(select(length > 0))')"
        jq -n \
            --arg category "${failure_category}" \
            --arg phase "${current_phase}" \
            --arg reproducer "${reproducer}" \
            --arg image_id "${image_id}" \
            --arg image_reference "${reproducer_image}" \
            --argjson tool_images "$(jq -c '.tool_images' "${artifact_dir}/manifest.json")" \
            --argjson exit_code "${status}" \
            --argjson evidence "${evidence_json}" \
            '{category:$category,phase:$phase,exit_code:$exit_code,image_id:$image_id,image_reference:$image_reference,tool_images:$tool_images,reproducer:$reproducer,evidence:$evidence}' \
            >"${artifact_dir}/results/finding.json"
    fi

    # A run expected to fail records an image that still has the defect (expected-failure.sh). It
    # passes as that expected failure only when its scenario's verdict failed as a product failure
    # naming every expected symptom; the finding above keeps the evidence of that failure. A run that
    # passed shows the defect did not reproduce and fails, establishing no product failure; any other
    # failure keeps its own category and status.
    local expected_outcome=""
    local expected_record=null
    if ((${#expected_failure_symptoms[@]} > 0)); then
        expected_record="$(expected_failure_record "${status}" "${failure_category}" \
            "${current_phase}" "${scenario}" "${signal_name}" "${artifact_dir}/results/symptoms.json" \
            "${expected_failure_symptoms[@]}")" \
            || expected_record="$(jq -nc '{outcome: "other-failure", reason: "the expected failure could not be judged"}')"
        expected_outcome="$(jq -r '.outcome' <<<"${expected_record}")"
        case "${expected_outcome}" in
            reproduced)
                status=0
                printf 'expected failure reproduced: the %s verdict failed with %s\n' "${scenario}" \
                    "$(jq -r '.observed | join(", ")' <<<"${expected_record}")"
                ;;
            not-reproduced)
                status=1
                failure_category=unclassified
                current_phase='expected failure'
                printf 'expected failure not reproduced: the run passed, so the image did not show %s\n' \
                    "${expected_failure_symptoms[*]}" >&2
                ;;
            other-failure)
                printf 'expected failure not reproduced: the run failed as %s in phase %s; expected symptoms missing: %s\n' \
                    "${failure_category}" "${current_phase}" \
                    "$(jq -r '(.missing // []) | join(", ")' <<<"${expected_record}")" >&2
                ;;
        esac
    fi

    local cleanup_status=0
    local retained=false
    if [[ "${keep_resources}" == true ]]; then
        retained=true
    else
        timeout --foreground --kill-after=5s 90s \
            "${script_dir}/cleanup.sh" --run-id "${run_id}" --quiet \
            >"${artifact_dir}/diagnostics/cleanup.txt" 2>&1 || cleanup_status=$?
        if [[ "${status}" -eq 0 && "${cleanup_status}" -ne 0 ]]; then
            status=1
            current_phase="cleanup"
        fi
    fi
    if [[ "${scenario}" == elasticsearch-rotation && -n "${CHAOS_ELASTICSEARCH_TLS_DIR:-}" ]]; then
        if ! python3 "${script_dir}/elasticsearch-rotation.py" verify-evidence \
            "${CHAOS_ELASTICSEARCH_TLS_DIR}" "${artifact_dir}" \
            >"${artifact_dir}/results/elasticsearch-credential-evidence.txt" 2>&1; then
            status=1
            failure_category=controller
            current_phase='Elasticsearch evidence redaction'
        fi
    fi
    remove_private_keys

    local final_status="passed"
    if [[ "${status}" -ne 0 ]]; then
        final_status="failed"
    elif [[ "${expected_outcome}" == reproduced ]]; then
        final_status="expected-failure"
    fi
    if [[ -n "${signal_name}" ]]; then
        final_status="interrupted"
    fi
    local manifest_tmp
    manifest_tmp="$(mktemp "${artifact_dir}/.manifest.final.XXXXXX")"
    jq \
        --arg status "${final_status}" \
        --arg phase "${current_phase}" \
        --arg finished_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        --arg signal "${signal_name}" \
        --arg setup_error "${setup_error_message}" \
        --argjson exit_code "${status}" \
        --argjson resources_retained "${retained}" \
        --argjson teardown_seconds "$((SECONDS - teardown_started))" \
        --argjson teardown_reserve_seconds "${teardown_reserve_seconds}" \
        --argjson expected_failure "${expected_record}" \
        '.status = $status
         | .final_phase = $phase
         | .finished_at = $finished_at
         | .exit_code = $exit_code
         | .resources_retained = $resources_retained
         | .teardown_seconds = $teardown_seconds
         | .teardown_reserve_seconds = $teardown_reserve_seconds
         | if $signal == "" then . else .signal = $signal end
         | if $setup_error == "" then . else .setup_error = $setup_error end
         | if $expected_failure == null then . else .expected_failure = $expected_failure end' \
        "${artifact_dir}/manifest.json" >"${manifest_tmp}" \
        && mv "${manifest_tmp}" "${artifact_dir}/manifest.json"

    printf '\nchaos %s %s (exit %d)\n' "${scenario}" "${final_status}" "${status}"
    printf 'artifacts: %s\n' "${artifact_dir}"
    if [[ "${scenario}" == mixed-instability ]] && mixed_replayable; then
        printf 'replay: just chaos replay %s\n' "${artifact_dir}"
    fi
    if [[ "${retained}" == true ]]; then
        printf 'cleanup: just chaos cleanup --run-id %s\n' "${run_id}"
    fi
    exit "${status}"
}

# True once the run's manifest records the deployment, the last part of the experiment a replay needs.
mixed_replayable() {
    jq -e '.mixed.deployment.nodes | type == "object"' "${artifact_dir}/manifest.json" >/dev/null 2>&1
}

on_signal() {
    local code="$1"
    signal_name="$2"
    current_phase="signal-${signal_name,,}"
    exit "${code}"
}

trap finish EXIT
trap 'on_signal 130 INT' INT
trap 'on_signal 143 TERM' TERM
trap 'on_signal 129 HUP' HUP

cli_host=nervix-1

# Makes one pinned tool image local and records its reference and image ID under TOOL in the
# manifest. A missing image is pulled once within a bound; its digest-pinned reference cannot pull
# different content, and a pull that fails is a setup failure that names the image.
resolve_tool_image() {
    local tool="$1"
    local reference="$2"
    local pull_log="diagnostics/tool-image-pull-${tool}.txt"
    if ! run_bounded 20 docker image inspect "${reference}" >/dev/null 2>&1; then
        printf 'pulling pinned %s image %s\n' "${tool}" "${reference}"
        run_bounded 180 docker pull "${reference}" >"${artifact_dir}/${pull_log}" 2>&1 \
            || setup_error "pinned ${tool} image '${reference}' could not be pulled; see ${pull_log}"
    fi
    local tool_image_id
    tool_image_id="$(run_bounded 30 docker image inspect --format '{{.Id}}' "${reference}")" \
        || setup_error "pinned ${tool} image '${reference}' is local but cannot be inspected"
    [[ "${tool_image_id}" =~ ^sha256:[a-f0-9]{64}$ ]] \
        || setup_error "pinned ${tool} image '${reference}' did not resolve to an immutable local image ID"
    tool_image_ids["${tool}"]="${tool_image_id}"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.tool_images[$tool] = {reference: $reference, image_id: $image_id}' \
        --arg tool "${tool}" --arg reference "${reference}" --arg image_id "${tool_image_id}"
}

# Starts the run's live Docker event recording before the run creates its first container, so the
# recording holds every event of every run-owned container.
start_run_event_recording() {
    local owned
    owned="$(run_bounded 20 docker container ls --all --quiet \
        --filter "label=io.nervix.chaos.run=${run_id}")" \
        || setup_error 'could not list run-owned containers before recording Docker events'
    [[ -z "${owned}" ]] \
        || setup_error "containers labeled for run ${run_id} already exist; remove them with just chaos cleanup --run-id ${run_id}"
    local start_status=0
    docker_event_recording_start "${artifact_dir}" diagnostics/docker-events.ndjson "${run_id}" \
        "${CHAOS_PROBE_IMAGE}" "$((overall_timeout + teardown_reserve_seconds))" || start_status=$?
    if ((start_status == 3)); then
        setup_error 'the Docker daemon stamps events outside the time this controller measures around them; run chaos against the local Docker daemon'
    fi
    if ((start_status != 0)); then
        failure_category=controller
        printf '%s\n' 'the Docker event subscriber never recorded its start marker; see diagnostics/docker-events.stderr' >&2
        exit 1
    fi
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.docker_event_recording = {recording: "diagnostics/docker-events.ndjson", bounds: "diagnostics/docker-events.recording.json", subscriber_filter: $filter, covered_from_ns: $started}' \
        --arg filter "label=io.nervix.chaos.run=${run_id}" \
        --argjson started "${docker_event_recording_started_ns}"
}

# Chooses this run's network away from every Docker network and host route, then fixes the node
# addresses outside the range Docker hands to every other container.
select_run_network() {
    local networks=()
    mapfile -t networks < <(run_bounded 30 docker network ls --quiet)
    local used_file
    used_file="$(mktemp "${artifact_dir}/.used-networks.XXXXXX")"
    if ((${#networks[@]} > 0)); then
        run_bounded 30 docker network inspect \
            --format '{{range .IPAM.Config}}{{println .Subnet}}{{end}}' "${networks[@]}" \
            >>"${used_file}" 2>/dev/null || true
    fi
    if command -v ip >/dev/null 2>&1; then
        ip -4 -o address show 2>/dev/null | awk '{ print $4 }' >>"${used_file}"
        ip -4 route show 2>/dev/null | awk '$1 != "default" { print $1 }' >>"${used_file}"
    fi
    local subnet
    subnet="$("${script_dir}/select-subnet.sh" "${run_id}" <"${used_file}")" \
        || setup_error 'no free 10.213.N.0/24 network is available for this run'
    rm -f "${used_file}"
    local prefix="${subnet%.0/24}"
    export CHAOS_SUBNET="${subnet}"
    export CHAOS_DYNAMIC_RANGE="${prefix}.128/25"
    export CHAOS_NODE_1_ADDRESS="${prefix}.11"
    export CHAOS_NODE_2_ADDRESS="${prefix}.12"
    export CHAOS_NODE_3_ADDRESS="${prefix}.13"
    export CHAOS_NODE_4_ADDRESS="${prefix}.14"
    export CHAOS_NAME_SERVER_ADDRESS="${prefix}.10"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    if [[ "${node_count}" == "4" ]]; then
        update_manifest '.network = {subnet: $subnet, dynamic_range: $range, node_addresses: {"nervix-1": $one, "nervix-2": $two, "nervix-3": $three, "nervix-4": $four}}' \
            --arg subnet "${CHAOS_SUBNET}" --arg range "${CHAOS_DYNAMIC_RANGE}" \
            --arg one "${CHAOS_NODE_1_ADDRESS}" --arg two "${CHAOS_NODE_2_ADDRESS}" \
            --arg three "${CHAOS_NODE_3_ADDRESS}" --arg four "${CHAOS_NODE_4_ADDRESS}"
    else
        update_manifest '.network = {subnet: $subnet, dynamic_range: $range, node_addresses: {"nervix-1": $one, "nervix-2": $two, "nervix-3": $three}}' \
            --arg subnet "${CHAOS_SUBNET}" --arg range "${CHAOS_DYNAMIC_RANGE}" \
            --arg one "${CHAOS_NODE_1_ADDRESS}" --arg two "${CHAOS_NODE_2_ADDRESS}" \
            --arg three "${CHAOS_NODE_3_ADDRESS}"
    fi
    if [[ "${own_name_server}" == true ]]; then
        # shellcheck disable=SC2016
        update_manifest '.network.name_server_address = $address' \
            --arg address "${CHAOS_NAME_SERVER_ADDRESS}"
    fi
}

# Issues NODE_ID a key and a certificate from the run's authority that name HOSTNAME and the node's
# nervix://cluster/CLUSTER/node/NODE_ID identity, appending OpenSSL's output to DIAGNOSTICS. The key,
# request, extension and certificate are STEM-key.pem, STEM.csr, STEM.ext and STEM.pem in the run's
# TLS directory, STEM being NODE_ID unless a fifth argument names another, as a renewal of the same
# identity does.
issue_interconnect_certificate() {
    local cluster="$1" node_id="$2" hostname="$3" diagnostics="$4" stem="${5:-$2}"
    local tls_dir="${artifact_dir}/tls"
    local extension="${tls_dir}/${stem}.ext"
    cat >"${extension}" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,${interconnect_leaf_key_usage}
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:${hostname},URI:nervix://cluster/${cluster}/node/${node_id}
EOF
    run_bounded 30 openssl req -newkey "${interconnect_key_algorithm}" "${interconnect_digest_args[@]}" -nodes \
        -subj "/CN=${hostname}" \
        -keyout "${tls_dir}/${stem}-key.pem" \
        -out "${tls_dir}/${stem}.csr" >>"${diagnostics}" 2>&1
    run_bounded 30 openssl x509 -req "${interconnect_digest_args[@]}" -days 2 \
        -in "${tls_dir}/${stem}.csr" \
        -CA "${tls_dir}/ca.pem" \
        -CAkey "${tls_dir}/ca-key.pem" \
        -CAcreateserial \
        -extfile "${extension}" \
        -out "${tls_dir}/${stem}.pem" >>"${diagnostics}" 2>&1
}

generate_tls() {
    local tls_dir="${artifact_dir}/tls"
    # A subject attribute holds at most 64 characters and a run ID up to 96, so the CA names its run
    # by a digest of the run ID.
    local run_digest
    run_digest="$(printf '%s' "${run_id}" | openssl dgst -sha256 -r | cut -c1-16)"
    run_bounded 30 openssl req -x509 -newkey "${interconnect_key_algorithm}" "${interconnect_digest_args[@]}" -nodes -days 2 \
        -subj "/CN=Nervix Chaos CA ${run_digest}" \
        -keyout "${tls_dir}/ca-key.pem" \
        -out "${tls_dir}/ca.pem" \
        >"${artifact_dir}/diagnostics/openssl-ca.txt" 2>&1

    local number tls_nodes=3
    if ((node_count > tls_nodes)); then
        tls_nodes="${node_count}"
    fi
    for ((number = 1; number <= tls_nodes; number++)); do
        issue_interconnect_certificate "${cluster_id}" "node-${number}" "nervix-${number}" \
            "${artifact_dir}/diagnostics/openssl-nodes.txt"
    done
    chmod 0644 "${tls_dir}/"*.pem
}

probe_broker() {
    broker_admin /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server broker:9092 --list >/dev/null 2>&1
}

# The probe container's script that requires every listener of the node its first argument names to
# answer.
node_listener_probe="
    nc -z -w 2 \"\$1\" 47391
    nc -z -w 2 \"\$1\" 47395
    wget -q -T 3 -O /dev/null \"http://\$1:9090/livez\"
    wget -q -T 3 -O /dev/null \"http://\$1:9090/metrics\"
    wget -q -T 3 -O /dev/null \"http://\$1:47420/console/\"
"

# Requires every listener of HOSTNAME to answer and its /readyz to report it ready: it knows a leader
# and has loaded the committed graphs.
probe_node() {
    local hostname="$1"
    helper_request probe sh -eu -c "${node_listener_probe}
        wget -q -T 3 -O /dev/null \"http://\$1:9090/readyz\"
    " -- "${hostname}" </dev/null >/dev/null 2>&1
}

# Requires every listener of HOSTNAME to answer, whatever its /readyz reports: a node can know no
# leader for a moment during an election, which loss on a leader's link can start.
probe_node_listeners() {
    local hostname="$1"
    helper_request probe sh -eu -c "${node_listener_probe}" -- "${hostname}" </dev/null >/dev/null 2>&1
}

cluster_status_ready() {
    local attempt="${artifact_dir}/public/cluster-status.attempt.txt"
    if ! cli_command 'SHOW CLUSTER STATUS;' >"${attempt}" 2>&1; then
        return 1
    fi
    local node
    for node in "${node_names[@]}"; do
        grep -Fq "${node}" "${attempt}" || return 1
    done
}

describe_owner_ready() {
    local statement="$1"
    local owner="$2"
    local output="$3"
    domain_cli_command "${statement}" >"${output}" 2>&1 \
        && grep -Fq "owner: ${owner}" "${output}"
}

consumer_offsets_at_end() {
    local expected_end="$1"
    local attempt="${artifact_dir}/traffic/consumer-group.attempt.txt"
    if ! broker_admin /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server broker:9092 \
        --group chaos_baseline \
        --describe >"${attempt}" 2>&1; then
        return 1
    fi
    awk -v expected="${expected_end}" '
      $2 == "chaos_input" && $3 == "0" {
        found = 1
        if ($4 == expected && $5 == expected && $6 == 0) {
          correct = 1
        }
      }
      END { exit !(found && correct) }
    ' "${attempt}"
}

output_has_all_records() {
    local expected="$1"
    local end_offset
    end_offset="$(topic_end_offset chaos_output)" || return 1
    [[ "${end_offset}" =~ ^[0-9]+$ ]] || return 1
    ((end_offset >= expected))
}

# Records a continuous load the scenario starts: the Compose SERVICE that runs it, the TOPIC it
# produces to, its paced shape and interval and where the run will leave its pacing verdict. A burst
# load (burst-load.sh) declares the shape burst instead, with no interval and no pacing verdict.
manifest_load() {
    local service="$1" topic="$2" interval_ms="$3"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.loads += [{service: $service, topic: $topic, shape: "paced", interval_ms: $interval_ms, pacing: ("results/" + $service + "-pacing.json")}]' \
        --arg service "${service}" --arg topic "${topic}" --argjson interval_ms "${interval_ms}"
}

# Reads the create time the broker stored for each of the first COUNT records of TOPIC, in offset
# order, and judges the gaps between them against the INTERVAL_MS of the Compose SERVICE that
# produced them. The evidence is traffic/SERVICE-timestamps.txt and results/SERVICE-pacing.json. A
# verdict that did not pass is kept and applied after the ledger, so a run whose load was not paced
# still keeps its delivery evidence. Evidence that cannot be read is a controller failure at once.
load_pacing_failures=()
record_load_pacing() {
    local service="$1" topic="$2" count="$3" interval_ms="$4"
    local timestamps="${artifact_dir}/traffic/${service}-timestamps.txt"
    local scenario_category="${failure_category}"
    failure_category=controller
    kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${count}" -f '%T %o\n' \
        >"${timestamps}" 2>"${artifact_dir}/traffic/${service}-timestamps.stderr"
    local timestamp_count
    timestamp_count="$(wc -l <"${timestamps}")"
    if [[ "${timestamp_count}" -ne "${count}" ]]; then
        printf '%s timestamps cover %s records, expected %s\n' "${topic}" "${timestamp_count}" "${count}" >&2
        return 1
    fi
    failure_category="${scenario_category}"
    "${script_dir}/verify-load-pacing.sh" "${timestamps}" "${interval_ms}" \
        "${artifact_dir}/results/${service}-pacing.json" \
        >"${artifact_dir}/results/${service}-pacing.txt" 2>&1 \
        || load_pacing_failures+=("${service}")
}

capture_metrics() {
    local hostname="$1"
    local output="${artifact_dir}/public/metrics-${hostname}.txt"
    helper_request probe wget -q -T 5 -O - \
        "http://${hostname}:9090/metrics" </dev/null >"${output}" || return $?
    trim_file "${output}" 1048576
}

assert_metric_total() {
    local metrics_path="$1"
    local expected="$2"
    shift 2
    local line
    while IFS= read -r line; do
        [[ "${line}" == nervix_messages_total\{* ]] || continue
        local required
        local matches=true
        for required in "$@"; do
            if [[ "${line}" != *"${required}"* ]]; then
                matches=false
                break
            fi
        done
        if [[ "${matches}" == true && "${line##* }" == "${expected}" ]]; then
            return 0
        fi
    done <"${metrics_path}"
    printf 'metrics evidence in %s did not report total %s for %s\n' \
        "${metrics_path}" "${expected}" "$*" >&2
    return 1
}

traffic_metrics_ready() {
    local node_host
    for node_host in "${node_hosts[@]}"; do
        capture_metrics "${node_host}" >/dev/null 2>&1 || return 1
    done
    assert_metric_total "${artifact_dir}/public/metrics-nervix-1.txt" "${input_end}" \
        'direction="sent"' 'physical_node_id="node-1"' 'relay="chaos_records"' \
        'target="chaos_ingestor"' >/dev/null 2>&1 || return 1
    if ((node_count >= 3)); then
        assert_metric_total "${artifact_dir}/public/metrics-nervix-2.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-2"' 'relay="chaos_records"' \
            'target="chaos_records"' 'target_kind="RELAY"' >/dev/null 2>&1 || return 1
        assert_metric_total "${artifact_dir}/public/metrics-nervix-3.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-3"' 'relay="chaos_records"' \
            'target="chaos_emitter"' 'target_kind="EMITTER"' >/dev/null 2>&1 || return 1
    else
        assert_metric_total "${artifact_dir}/public/metrics-nervix-1.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-1"' 'relay="chaos_records"' \
            'target="chaos_emitter"' 'target_kind="EMITTER"' >/dev/null 2>&1 || return 1
    fi
}

# A replay starts exactly the Nervix image its run recorded: by that image ID when it is local, or
# through a recorded repository digest, pulled when it is not local. The image ID is the store's own
# name, so a run recorded on a worker whose image store is of another kind is found by its digest.
resolve_recorded_image() {
    if image_id="$(run_bounded 30 docker image inspect --format '{{.Id}}' "${replay_image_id}" 2>/dev/null)" \
        && [[ "${image_id}" == "${replay_image_id}" ]]; then
        replay_image_match='image ID'
        return 0
    fi
    local candidates=()
    IFS=, read -r -a candidates <<<"${replay_repo_digests}"
    if [[ "${image_ref}" == *@sha256:* ]]; then
        candidates+=("${image_ref}")
    fi
    local candidate
    for candidate in ${candidates[@]+"${candidates[@]}"}; do
        [[ -n "${candidate}" ]] || continue
        if ! run_bounded 30 docker image inspect "${candidate}" >/dev/null 2>&1; then
            printf 'the recorded image is not local; attempting bounded pull: %s\n' "${candidate}"
            run_bounded 180 docker pull "${candidate}" >>"${artifact_dir}/image-pull.txt" 2>&1 || continue
        fi
        if chaos_image_carries_digest "${candidate}" "${candidate}" \
            && image_id="$(run_bounded 30 docker image inspect --format '{{.Id}}' "${candidate}" 2>/dev/null)"; then
            replay_image_match="repository digest ${candidate}"
            return 0
        fi
    done
    setup_error "the recorded Nervix image ${replay_image_id} is unavailable: it is not local and no recorded repository digest pulled it"
}

if [[ "${scenario}" == mixed-instability ]]; then
    phase "action plan and fixtures"
    prepare_mixed_experiment
fi

phase "preflight"
run_bounded 30 docker info >/dev/null \
    || setup_error 'Docker daemon is unavailable'
run_bounded 30 docker compose version >"${artifact_dir}/docker-compose-version.txt"
select_run_network

# Every tool image the scenario starts is local and recorded before the run creates a container.
resolve_tool_image kafka "${CHAOS_KAFKA_IMAGE}"
resolve_tool_image kcat "${CHAOS_KCAT_IMAGE}"
resolve_tool_image probe "${CHAOS_PROBE_IMAGE}"
if [[ "${uses_pumba}" == true ]]; then
    resolve_tool_image pumba "${CHAOS_PUMBA_IMAGE}"
    pumba_image_id="${tool_image_ids[pumba]}"
fi
if [[ "${scenario}" == endpoints || "${scenario}" == late-switch || "${scenario}" == paused-endpoint || "${scenario}" == stopped-requests \
    || "${scenario}" == prometheus-exposition \
    || "${scenario}" == kept-connections \
    || "${scenario}" == stopped-poll || "${scenario}" == stopped-retry \
    || "${scenario}" == moved-relay-order \
    || "${scenario}" == iceberg-commit-drop || "${scenario}" == snowflake-appends || "${scenario}" == elasticsearch-rollover \
    || "${scenario}" == elasticsearch-rotation || "${scenario}" == bigquery-renewal \
    || "${scenario}" == hostname-handover \
    || ( "${scenario}" == leader-crash && "${node_count}" == "3" ) \
    || "${scenario}" == credential-renewal ]]; then
    resolve_tool_image python "${CHAOS_PYTHON_IMAGE}"
fi
if [[ "${scenario}" == iceberg-commit-drop ]]; then
    resolve_tool_image object_store "${CHAOS_OBJECT_STORE_IMAGE}"
    resolve_tool_image aws_cli "${CHAOS_AWS_CLI_IMAGE}"
    resolve_tool_image iceberg_catalog "${CHAOS_ICEBERG_CATALOG_IMAGE}"
fi
if [[ "${scenario}" == snowflake-appends ]]; then
    resolve_tool_image snowflake "${CHAOS_SNOWFLAKE_IMAGE}"
fi
if [[ "${scenario}" == elasticsearch-rollover || "${scenario}" == elasticsearch-rotation ]]; then
    resolve_tool_image elasticsearch "${CHAOS_ELASTICSEARCH_IMAGE}"
fi
if [[ "${scenario}" == bigquery-renewal ]]; then
    resolve_tool_image bigquery_emulator "${CHAOS_BIGQUERY_EMULATOR_IMAGE}"
    resolve_tool_image bigquery_proxy "${CHAOS_BIGQUERY_PROXY_IMAGE}"
    resolve_tool_image grpc_client "${CHAOS_GRPC_CLIENT_IMAGE}"
fi
if [[ "${scenario}" == elasticsearch-rollover ]]; then
    command -v curl >/dev/null || setup_error 'the secured Elasticsearch fixture requires curl'
elif [[ "${scenario}" == elasticsearch-rotation ]]; then
    command -v python3 >/dev/null || setup_error 'the Elasticsearch rotation fixture requires Python 3'
fi
if [[ "${scenario}" == iceberg-commit-drop || "${scenario}" == slow-replica ]]; then
    resolve_tool_image storage "${CHAOS_STORAGE_IMAGE}"
fi
if [[ "${scenario}" == kept-records || "${scenario}" == altered-instances ]]; then
    resolve_tool_image mosquitto "${CHAOS_MOSQUITTO_IMAGE}"
fi
if [[ -n "${binding_image_ref}" ]]; then
    command -v python3 >/dev/null || setup_error 'the binding controls require Python 3'
    resolve_tool_image binding "${binding_image_ref}"
    export CHAOS_BINDING_IMAGE="${tool_image_ids[binding]}"
fi
if [[ "${scenario}" == lifetimes ]]; then
    resolve_tool_image postgres "${CHAOS_POSTGRES_IMAGE}"
fi
if [[ "${own_name_server}" == true ]]; then
    resolve_tool_image name_server "${CHAOS_NAME_SERVER_IMAGE}"
fi
if [[ "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${scenario}" == former-owner-restart || "${fault}" == *-partition || "${scenario}" == mixed-instability || "${scenario}" == backup-fault || "${scenario}" == restore-fault || "${scenario}" == graceful-stop || "${scenario}" == observed-handoff || "${scenario}" == moved-partition || "${scenario}" == moved-rows || "${scenario}" == relocated-chain || "${scenario}" == late-switch || "${scenario}" == failed-swap || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-timers || "${scenario}" == stopped-retry || "${scenario}" == hostname-handover || "${scenario}" == backup-moving-keys || "${scenario}" == kept-records || "${scenario}" == interrupted-copy || "${scenario}" == stale-claim || "${scenario}" == interrupted-takeover || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == crowded-sender || "${scenario}" == claimed-timers || "${scenario}" == relocate-leader-loss ]]; then
    resolve_tool_image nettools "${CHAOS_NETTOOLS_IMAGE}"
fi
# A recorded tool image is the one its recorded image ID names in a store of the recording kind, or
# the one its recorded reference pins by repository digest in a store of the other kind.
for tool in "${!replay_tool_image_ids[@]}"; do
    if [[ "${tool_image_ids[${tool}]:-}" == "${replay_tool_image_ids[${tool}]}" ]]; then
        continue
    fi
    chaos_image_carries_digest "${replay_tool_references[${tool}]}" "${replay_tool_references[${tool}]}" \
        || setup_error "the recorded ${tool} image resolved to ${tool_image_ids[${tool}]:-nothing}, not the recorded ${replay_tool_image_ids[${tool}]}, and does not carry the digest of ${replay_tool_references[${tool}]}"
done

if [[ -n "${replay_dir}" ]]; then
    resolve_recorded_image
elif ! image_id="$(run_bounded 30 docker image inspect --format '{{.Id}}' "${image_ref}" 2>/dev/null)"; then
    printf 'image is not local; attempting bounded pull: %s\n' "${image_ref}"
    run_bounded 180 docker pull "${image_ref}" \
        >"${artifact_dir}/image-pull.txt" 2>&1 \
        || setup_error "image '${image_ref}' could not be resolved; build or pull it before running chaos"
    image_id="$(run_bounded 30 docker image inspect --format '{{.Id}}' "${image_ref}")" \
        || setup_error "image '${image_ref}' was pulled but cannot be inspected"
fi
[[ "${image_id}" =~ ^sha256:[a-f0-9]{64}$ ]] \
    || setup_error "image '${image_ref}' did not resolve to an immutable local image ID"

image_digest="$(run_bounded 30 docker image inspect \
    --format '{{join .RepoDigests ","}}' "${image_id}" 2>/dev/null || true)"
# The dollars in this jq filter are jq variables, not shell expansion.
# shellcheck disable=SC2016
update_manifest '.resolved_image_id = $image_id | .resolved_repo_digests = $digests
    | if $replay_match == "" then . else .replay_image_match = $replay_match end' \
    --arg image_id "${image_id}" --arg digests "${image_digest}" --arg replay_match "${replay_image_match}"
export NERVIX_IMAGE="${image_id}"
start_run_event_recording
image_package_status=0
verify_image_package || image_package_status=$?
if ((image_package_status != 0)); then
    setup_error "image-package probe for '${image_ref}' failed with status ${image_package_status}; see diagnostics/image-package"
fi
prepare_image_evidence
if [[ -n "${binding_image_ref}" ]]; then
    binding_revision="$(jq -r '.image_revision // ""' "${artifact_dir}/manifest.json")"
    binding_labels="$(run_bounded 30 docker image inspect --format '{{json .Config.Labels}}' "${CHAOS_BINDING_IMAGE}")"
    binding_image_labels_match "${binding_labels}" "${binding_revision}" \
        || setup_error 'the binding image does not declare the product source revision and Python client kind'
    run_bounded 30 docker run --rm --network none \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=probe \
        --entrypoint python3 "${CHAOS_BINDING_IMAGE}" -I -c \
        'import nervix_client; from pathlib import Path; print(Path("/opt/nervix-client/provenance.json").read_text(), end="")' \
        >"${artifact_dir}/diagnostics/binding-provenance.json" \
        2>"${artifact_dir}/diagnostics/binding-provenance.stderr" \
        || setup_error 'the binding image cannot load its prepared wheel and provenance offline'
    binding_image_provenance_matches "${artifact_dir}/diagnostics/binding-provenance.json" "${binding_revision}" \
        || setup_error 'the installed binding wheel provenance does not match the product source revision'
    update_manifest '.tool_images.binding.provenance = $provenance[0]' \
        --slurpfile provenance "${artifact_dir}/diagnostics/binding-provenance.json"
    # Keep the other scenarios independent of host Python. Each run with a binding image qualifies the
    # Python clients and their oracle even when it adopts the shared verifier record of a suite.
    run_bounded 30 env PYTHONDONTWRITEBYTECODE=1 \
        "PYTHONPATH=${script_dir}/../..${PYTHONPATH:+:${PYTHONPATH}}" \
        python3 -m unittest scripts.chaos.tests.test_binding scripts.chaos.tests.test_crowded_links \
        >"${artifact_dir}/diagnostics/binding-controls.txt" 2>&1 \
        || setup_error 'the binding verifier controls failed; see diagnostics/binding-controls.txt'
    update_manifest '.binding_verifier_self_check = {status: "passed", bound_seconds: 30,
            output: "diagnostics/binding-controls.txt", scripts_sha256: $scripts}' \
        --arg scripts "$(chaos_scripts_identity "${script_dir}")"
fi
if [[ "${uses_pumba}" == true ]]; then
    [[ -S /var/run/docker.sock ]] \
        || setup_error "${scenario} requires a local /var/run/docker.sock for Pumba"
    run_bounded 30 docker run --rm \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --version >"${artifact_dir}/pumba-version.txt"
    pumba_preflight=(stop --time 720 impossible-chaos-preflight-target)
    if [[ "${scenario}" == *-crash || "${scenario}" == former-owner-restart || "${scenario}" == cluster-restart \
        || "${scenario}" == relocate-leader-loss || "${fault}" == *-crash || "${fault}" == cluster-restart || "${fault}" == claimant-loss || "${fault}" == row-claimant-loss ]]; then
        pumba_preflight=(kill --signal SIGKILL impossible-chaos-preflight-target)
    elif [[ "${scenario}" == pause-resume || "${scenario}" == paused-subscriber || "${fault}" == *-pause ]]; then
        pumba_preflight=(pause --duration 1s impossible-chaos-preflight-target)
    elif [[ "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${fault}" == *-partition \
        || "${scenario}" == mixed-instability || "${scenario}" == graceful-stop || "${scenario}" == observed-handoff || "${scenario}" == moved-partition || "${scenario}" == moved-rows || "${scenario}" == relocated-chain \
        || "${scenario}" == late-switch || "${scenario}" == failed-swap || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-timers || "${scenario}" == stopped-retry || "${scenario}" == hostname-handover || "${scenario}" == kept-records \
        || "${scenario}" == interrupted-copy || "${scenario}" == stale-claim || "${scenario}" == interrupted-takeover \
        || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == crowded-sender || "${scenario}" == claimed-timers ]]; then
        pumba_preflight=(netem --duration 1s --target 192.0.2.1 loss --percent 100 impossible-chaos-preflight-target)
    fi
    run_bounded 30 docker run --rm \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --dry-run --label io.nervix.chaos.run="${run_id}" \
        "${pumba_preflight[@]}" \
        >"${artifact_dir}/diagnostics/pumba-docker-preflight.txt" 2>&1 \
        || setup_error 'Pumba cannot access the selected Docker daemon'
fi
if [[ "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${scenario}" == former-owner-restart || "${fault}" == *-partition || "${scenario}" == mixed-instability || "${scenario}" == backup-fault || "${scenario}" == restore-fault || "${scenario}" == graceful-stop || "${scenario}" == observed-handoff || "${scenario}" == moved-partition || "${scenario}" == moved-rows || "${scenario}" == relocated-chain || "${scenario}" == late-switch || "${scenario}" == failed-swap || "${scenario}" == restarted-replica || "${scenario}" == blocked-replica || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop || "${scenario}" == stopped-confirmations || "${scenario}" == stopped-timers || "${scenario}" == stopped-retry || "${scenario}" == hostname-handover || "${scenario}" == backup-moving-keys || "${scenario}" == kept-records || "${scenario}" == interrupted-copy || "${scenario}" == interrupted-takeover || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner || "${scenario}" == crowded-sender || "${scenario}" == claimed-timers ]]; then
    # Pumba's netem and iptables faults must take effect on this worker's kernel and heal on SIGTERM.
    network_preflight_status=0
    run_bounded 120 "${script_dir}/network-faults.sh" preflight --run-id "${run_id}" \
        --pumba "${pumba_image_id}" --nettools "${CHAOS_NETTOOLS_IMAGE}" \
        --probe "${CHAOS_PROBE_IMAGE}" \
        --output "${artifact_dir}/diagnostics/network-preflight" \
        >"${artifact_dir}/diagnostics/network-preflight.txt" 2>&1 \
        || network_preflight_status=$?
    if [[ "${network_preflight_status}" -ne 0 ]]; then
        network_preflight_reason="controller exited ${network_preflight_status}"
        if [[ -s "${artifact_dir}/diagnostics/network-preflight/result.json" ]]; then
            network_preflight_reason="$(jq -r '"\(.stage): \(.reason) (exit \(.exit_code))"' \
                "${artifact_dir}/diagnostics/network-preflight/result.json")"
        fi
        setup_error "network fault preflight failed: ${network_preflight_reason}; see ${artifact_dir}/diagnostics/network-preflight.txt and network-preflight/"
    fi
fi
if [[ "${scenario}" == iceberg-commit-drop || "${scenario}" == slow-replica ]]; then
    # The storage stall must take effect on this worker: a privileged helper mounts a loop-backed
    # filesystem that the host and an unprivileged container then see, and a removal there waits
    # while it is frozen and completes once it is thawed.
    run_bounded 180 "${script_dir}/storage-faults.sh" preflight --run-id "${run_id}" \
        --image "${tool_image_ids[storage]}" --probe "${tool_image_ids[probe]}" \
        --directory "${storage_dir}" --output "${artifact_dir}/diagnostics/storage-preflight" \
        >"${artifact_dir}/diagnostics/storage-preflight.txt" 2>&1 \
        || setup_error "storage fault preflight failed; see ${artifact_dir}/diagnostics/storage-preflight.txt and storage-preflight/"
    # What each node keeps on its filesystem belongs to the user the image runs its server as.
    storage_owner="$(run_bounded 30 docker run --rm --network none --label "io.nervix.chaos.run=${run_id}" \
        --label io.nervix.chaos.role=admin --entrypoint /bin/sh "${image_id}" -c 'printf "%s:%s\n" "$(id -u)" "$(id -g)"')" \
        || setup_error 'the user of the Nervix image could not be read'
    [[ "${storage_owner}" =~ ^[0-9]+:[0-9]+$ ]] || setup_error "the Nervix image runs as '${storage_owner}', not a numeric user"
    storage_hosts=(nervix-1)
    if [[ "${node_count}" == "3" ]]; then
        storage_hosts+=(nervix-2 nervix-3)
    fi
    for storage_host in "${storage_hosts[@]}"; do
        run_bounded 180 "${script_dir}/storage-faults.sh" prepare --run-id "${run_id}" \
            --image "${tool_image_ids[storage]}" --directory "${storage_dir}" --name "${storage_host}" \
            --owner "${storage_owner}" ${storage_size_mib:+--size-mib "${storage_size_mib}"} \
            --output "${artifact_dir}/diagnostics/storage-prepare-${storage_host}.txt" \
            >>"${artifact_dir}/diagnostics/storage-prepare.txt" 2>&1 \
            || setup_error "the storage of ${storage_host} could not be prepared; see ${artifact_dir}/diagnostics/storage-prepare.txt"
    done
fi

update_manifest '.status = "running"'
if [[ "${uses_pumba}" == true ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.pumba_image_id = $image_id | .pumba_image = $image' \
        --arg image_id "${pumba_image_id}" --arg image "${CHAOS_PUMBA_IMAGE}"
fi
if [[ "${scenario}" != baseline ]]; then
    manifest_load load chaos_input "${load_interval_ms}"
fi
if [[ "${scenario}" == stateful || "${scenario}" == repartition || "${scenario}" == database-failure \
    || "${scenario}" == stopped-owner || "${scenario}" == bound-group-stop ]]; then
    manifest_load state-load chaos_state_input "${CHAOS_STATE_LOAD_INTERVAL_MS}"
elif [[ "${scenario}" == lifetimes ]]; then
    manifest_load life-load chaos_life_input "${CHAOS_LIFE_LOAD_INTERVAL_MS}"
elif [[ "${scenario}" == domain-time ]]; then
    manifest_load paced-load chaos_paced_input "${CHAOS_PACED_LOAD_INTERVAL_MS}"
elif [[ "${scenario}" == paused-subscriber ]]; then
    manifest_load subscribed-load chaos_subscribed_input "${CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS}"
fi
if [[ "${scenario}" == partition-recovery ]]; then
    # shellcheck disable=SC2016
    update_manifest '.partition = {case: $case, minimum_window_seconds: ($seconds | tonumber)}' \
        --arg case "${partition_case}" --arg seconds "${partition_seconds}"
fi
if [[ "${scenario}" == relocate-leader-loss ]]; then
    # The seed and round count fix every round's kill point, so the run records them before it starts.
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.relocate_leader_loss = {seed: $seed, rounds: $rounds, seed_given: $given}' \
        --argjson seed "${relocate_leader_loss_seed}" --argjson rounds "${relocate_leader_loss_rounds}" \
        --argjson given "${seed_option_set}"
fi
if [[ "${scenario}" == stale-follower ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.recovery = {snapshot_entry_threshold: $entries, covered_log_entries_retained: $covered}' \
        --argjson entries "${CHAOS_RAFT_SNAPSHOT_ENTRY_THRESHOLD}" \
        --argjson covered "${CHAOS_RAFT_COVERED_LOG_ENTRIES_RETAINED}"
elif [[ "${scenario}" == former-owner-restart ]]; then
    # shellcheck disable=SC2016
    update_manifest '.recovery = {minimum_isolation_seconds: $seconds}' --argjson seconds "${isolation_seconds}"
elif [[ "${scenario}" == cluster-restart ]]; then
    # shellcheck disable=SC2016
    update_manifest '.recovery = {minimum_outage_seconds: $seconds}' --argjson seconds "${outage_seconds}"
elif [[ "${scenario}" == stateful || "${scenario}" == repartition || "${scenario}" == moved-branch || "${scenario}" == endpoints || "${scenario}" == binding-endpoints || "${scenario}" == lifetimes || "${scenario}" == domain-time ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fault = $fault | .deployment = {replica_count: ($replicas | tonumber), state_snapshot_interval: $interval}' \
        --arg fault "${fault}" --arg replicas "${CHAOS_REPLICA_COUNT:-0}" \
        --arg interval "${CHAOS_STATE_SNAPSHOT_INTERVAL:-30s}"
elif [[ "${scenario}" == held-rows || "${scenario}" == resumed-owner \
    || "${scenario}" == lost-relay-owner || "${scenario}" == moved-relay-order \
    || "${scenario}" == moved-rows \
    || "${scenario}" == missed-move || "${scenario}" == missed-inherited-move || "${scenario}" == missed-rows || "${scenario}" == lost-list-owner ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.deployment = {replica_count: ($replicas | tonumber), state_snapshot_interval: $interval}' \
        --arg replicas "${CHAOS_REPLICA_COUNT:-0}" --arg interval "${CHAOS_STATE_SNAPSHOT_INTERVAL:-30s}"
elif [[ "${scenario}" == database-failure ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fault = $fault | .deployment = {replica_count: ($replicas | tonumber), state_snapshot_interval: $interval,
        database_failure: {node: "node-3", volume_bytes: $volume, resource_quota_seeds: $quota}}' \
        --arg fault "${fault}" --arg replicas "${CHAOS_REPLICA_COUNT:-0}" \
        --arg interval "${CHAOS_STATE_SNAPSHOT_INTERVAL:-30s}" \
        --arg volume "${CHAOS_DATABASE_VOLUME_BYTES}" --arg quota "${CHAOS_DATABASE_RESOURCE_QUOTA}"
elif [[ "${scenario}" == slow-replica ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.deployment = {replica_count: ($replicas | tonumber),
        database_filesystem: {size_mib: ($size | tonumber), resource_quota_seeds: $quota}}' \
        --arg replicas "${CHAOS_REPLICA_COUNT}" --arg size "${storage_size_mib}" \
        --arg quota "${CHAOS_DATABASE_RESOURCE_QUOTA}"
elif [[ -n "${restore_guest_bytes}" ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fault = (if $fault == "none" then null else $fault end)
        | .deployment = {replica_count: ($replicas | tonumber), command_retry_validity: $validity}
        | .restore = {guest_save_bytes: ($bytes | tonumber), branches: 3}' \
        --arg fault "${fault}" --arg replicas "${CHAOS_REPLICA_COUNT:-0}" \
        --arg validity "${CHAOS_COMMAND_RETRY_VALIDITY:-15m}" --arg bytes "${restore_guest_bytes}"
fi
if [[ "${scenario}" == degraded-links ]]; then
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.degradation = $settings' \
        --argjson settings "$(jq -n \
            --arg profile "${degradation_profile}" \
            --argjson load_interval_ms "${load_interval_ms}" \
            --argjson baseline_seconds "${baseline_seconds}" \
            --argjson degrade_seconds "${degrade_seconds}" \
            --argjson drain_seconds "${drain_seconds}" \
            --argjson max_backlog "${max_backlog}" \
            --argjson max_recovery_backlog "${max_recovery_backlog}" \
            --argjson max_memory_bytes "${max_memory_bytes}" \
            --argjson max_pending "${max_pending}" \
            --argjson min_throughput_pct "${min_throughput_pct}" \
            '{profile:$profile,load_interval_ms:$load_interval_ms,baseline_seconds:$baseline_seconds,degrade_seconds:$degrade_seconds,drain_seconds:$drain_seconds,max_backlog:$max_backlog,max_recovery_backlog:$max_recovery_backlog,max_memory_bytes:$max_memory_bytes,max_pending:$max_pending,min_throughput_pct:$min_throughput_pct}')"
fi

phase "verifier self-check"
if [[ -n "${verifier_record}" ]]; then
    # The suite executed the full check once before its first run; the run keeps that check's
    # record and output as its own evidence instead of spending its budget on the same check.
    cp "${verifier_record}" "${artifact_dir}/results/verifier-self-check.json"
    cp "$(dirname "${verifier_record}")/$(jq -r '.output' "${verifier_record}")" \
        "${artifact_dir}/results/verifier-self-test.txt"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.verifier_self_check = ($record | {executed_by: "suite", source: $source,
            suite_id, finished_at, duration_seconds, scripts_sha256})' \
        --argjson record "$(cat "${verifier_record}")" --arg source "${verifier_record}"
    printf 'adopted the verifier self-check its suite executed: %s\n' "${verifier_record}"
else
    # The self-check drives Docker as a scenario does, so the worker's load stretches it: it takes
    # two and a half minutes on a CI worker and longer beside other chaos runs. The bound only ends a
    # self-check that hangs. A failed or interrupted check keeps its rate probes' records, the run
    # labels its parts recorded and what cleanup found under them in diagnostics/verifier-self-test.
    verifier_started="${SECONDS}"
    execute_verifier_self_check
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.verifier_self_check = {executed_by: "run", duration_seconds: $duration}' \
        --argjson duration "$((SECONDS - verifier_started))"
fi

if [[ "${connector_metrics}" == true ]]; then
    phase "connector metric verifier controls"
    run_bounded 60 env PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="${script_dir}/../.." \
        "${connector_metrics_python}" -m unittest scripts.chaos.tests.test_connector_metrics \
        >"${artifact_dir}/results/connector-metrics-self-test.txt" 2>&1
fi

phase "TLS generation"
generate_tls

phase "Compose validation"
compose config --quiet
if [[ "${scenario}" == mixed-instability ]]; then
    # The node settings and load interval Compose renders are part of the experiment, so a replay
    # deploys them again and refuses to start when its rendering differs.
    deployment="$(compose config --format json | jq -c \
        --argjson parameters "$(requested_cluster_parameters)" '
        {nodes: (.services["nervix-1"].environment
                 | with_entries(select(.key | startswith("NERVIX_RAFT_")))),
         parameters: $parameters,
         load_interval_ms: (.services.load.environment.CHAOS_LOAD_INTERVAL_MS | tonumber)}')"
    if [[ -n "${replay_dir}" ]]; then
        jq -e --argjson rendered "${deployment}" '.mixed.deployment == $rendered' \
            "${replay_dir}/manifest.json" >/dev/null \
            || setup_error "this controller renders the deployment ${deployment}, not the one ${replay_dir} recorded"
    fi
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.mixed.deployment = $deployment' --argjson deployment "${deployment}"
fi
if [[ "${scenario}" == elasticsearch-rotation ]]; then
    compose config | redact_elasticsearch_evidence >"${artifact_dir}/compose.rendered.yaml"
else
    compose config >"${artifact_dir}/compose.rendered.yaml"
fi
compose_ready=true

phase "broker startup and provisioning"
# The helpers live only for this run. Every exec still starts a fresh CLI or probe process with
# its own public request, while repeated observations avoid creating and attaching containers.
compose up --detach --no-deps broker admin probe
if [[ "${own_name_server}" == true ]]; then
    compose up --detach --no-deps name-server
    wait_for "the run's name server" 30 name_server_answers
fi
wait_for "Kafka broker" 90 probe_broker
broker_admin /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker:9092 \
    --create --topic chaos_input --partitions 1 --replication-factor 1 \
    >"${artifact_dir}/public/create-input-topic.txt"
broker_admin /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker:9092 \
    --create --topic chaos_output --partitions 1 --replication-factor 1 \
    >"${artifact_dir}/public/create-output-topic.txt"
broker_admin /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker:9092 --describe --topic chaos_input \
    >"${artifact_dir}/public/input-topic.txt"
broker_admin /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker:9092 --describe --topic chaos_output \
    >"${artifact_dir}/public/output-topic.txt"
scenario_topics=()
# A topic created with more than one partition; every other topic has one.
declare -A scenario_topic_partitions=()
if [[ "${scenario}" == stateful || "${scenario}" == database-failure ]]; then
    scenario_topics=(chaos_state_input chaos_profile_input chaos_unique_output chaos_window_output
        chaos_enriched_output chaos_counted_output chaos_inferred_output)
    if [[ "${inspect_state}" == true ]]; then
        scenario_topics+=(chaos_inspect_input)
    fi
elif [[ "${scenario}" == repartition ]]; then
    scenario_topics=(chaos_state_input chaos_profile_input chaos_unique_output chaos_window_output
        chaos_enriched_output chaos_counted_output chaos_inferred_output chaos_partitioned_output)
    # The per-partition emitter writes each parametrizer partition to the same Kafka partition, for
    # every count the run reaches. Inherited partitions start from twelve on both sources.
    scenario_topic_partitions[chaos_partitioned_output]=16
    if [[ "${repartition_partitioning}" != declared ]]; then
        scenario_topic_partitions[chaos_state_input]=12
        scenario_topic_partitions[chaos_profile_input]=12
    fi
elif [[ "${scenario}" == endpoints ]]; then
    scenario_topics=(chaos_edge_primary_http chaos_edge_frames)
elif [[ "${scenario}" == lifetimes ]]; then
    # chaos_life_late_output is missing on purpose until the scenario provisions it.
    scenario_topics=(chaos_life_input chaos_life_profile_input chaos_life_expiring_input
        chaos_life_expiring_profile_input chaos_life_late_input chaos_life_flush_input chaos_life_pool_input
        chaos_life_enriched_output chaos_life_generated_output chaos_life_window_output
        chaos_life_rotating_output chaos_life_buffered_output chaos_life_expiring_output)
    if [[ "${fill_data}" == true ]]; then
        scenario_topics+=(chaos_life_fill_input)
    fi
elif [[ "${scenario}" == domain-time ]]; then
    scenario_topics=(chaos_paced_input chaos_paced_output)
elif [[ "${scenario}" == graceful-stop ]]; then
    scenario_topics=(chaos_stop_acked_input chaos_stop_unacked_input chaos_stop_output)
elif [[ "${scenario}" == stopped-intake ]]; then
    scenario_topics=(chaos_intake_input chaos_intake_output)
elif [[ "${scenario}" == stopped-rate-limit ]]; then
    scenario_topics=(chaos_rate_input chaos_rate_output)
elif [[ "${scenario}" == rate-limit-skip ]]; then
    scenario_topics=(chaos_rate_skip_input chaos_rate_skip_output chaos_rate_skip_throttled)
elif [[ "${scenario}" == rate-limit-pause ]]; then
    scenario_topics=(chaos_rate_pause_input chaos_rate_pause_output)
elif [[ "${scenario}" == stopped-poll ]]; then
    # Its input comes from its own Prometheus server.
    scenario_topics=(chaos_poll_output)
elif [[ "${scenario}" == alteration-handover ]]; then
    scenario_topics=(chaos_alter_acked_input chaos_alter_unacked_input chaos_alter_output)
    if [[ "${alteration_replaces}" == error-arm ]]; then
        scenario_topics+=(chaos_alter_failures)
    fi
elif [[ "${scenario}" == relocate-leader-loss ]]; then
    scenario_topics=(chaos_move_acked_input chaos_move_unacked_input chaos_move_output chaos_move_windows)
elif [[ "${scenario}" == key-failures ]]; then
    scenario_topics=(chaos_keys_acked_input chaos_keys_unacked_input chaos_keys_output chaos_keys_ordered_output)
elif [[ "${scenario}" == correlator-comparison ]]; then
    scenario_topics=(chaos_correlate_orders_input chaos_correlate_unacked_orders_input chaos_correlate_payments_input
        chaos_correlate_output)
elif [[ "${scenario}" == correlator-takeover ]]; then
    scenario_topics=(chaos_takeover_orders_input chaos_takeover_unacked_orders_input
        chaos_takeover_unpaid_orders_input chaos_takeover_payments_input chaos_takeover_output)
elif [[ "${scenario}" == window-result ]]; then
    scenario_topics=(chaos_window_ack_input chaos_window_no_ack_input chaos_window_totals
        chaos_window_ratios chaos_window_failures)
elif [[ "${scenario}" == cbor-decimal ]]; then
    scenario_topics=(chaos_cbor_input chaos_cbor_output)
elif [[ "${scenario}" == window-terminal ]]; then
    scenario_topics=(chaos_terminal_ack_input chaos_terminal_no_ack_input chaos_terminal_totals)
elif [[ "${scenario}" == returning-branch ]]; then
    scenario_topics=(chaos_returning_input chaos_returning_totals)
elif [[ "${scenario}" == drained-expiry ]]; then
    scenario_topics=(chaos_drained_acked_input chaos_drained_unacked_input chaos_drained_release_input
        chaos_drained_output)
elif [[ "${scenario}" == moved-branch ]]; then
    scenario_topics=(chaos_moved_input chaos_moved_totals)
elif [[ "${scenario}" == full-staging ]]; then
    scenario_topics=(chaos_staging_rows chaos_staging_lookups chaos_staging_answers)
elif [[ "${scenario}" == replaced-owner || "${scenario}" == returned-replica ]]; then
    scenario_topics=(chaos_replaced_input chaos_replaced_totals)
elif [[ "${scenario}" == missed-move ]]; then
    scenario_topics=(chaos_missed_input chaos_missed_totals)
elif [[ "${scenario}" == missed-inherited-move ]]; then
    # The source's topic grows from these partitions to eight within the run.
    scenario_topics=(chaos_grown_input chaos_grown_notes chaos_grown_totals)
    scenario_topic_partitions[chaos_grown_input]=4
elif [[ "${scenario}" == missed-rows || "${scenario}" == lost-list-owner ]]; then
    # The source's topic grows from these partitions to five within the run.
    scenario_topics=(chaos_missed_rows_input)
    scenario_topic_partitions[chaos_missed_rows_input]=4
elif [[ "${scenario}" == restarted-replica ]]; then
    scenario_topics=(chaos_restarted_input chaos_restarted_totals chaos_restarted_passed)
elif [[ "${scenario}" == blocked-replica ]]; then
    scenario_topics=(chaos_blocked_input chaos_blocked_output)
elif [[ "${scenario}" == stopped-owner ]]; then
    scenario_topics=(chaos_state_input chaos_stopped_totals)
elif [[ "${scenario}" == bound-group-stop ]]; then
    scenario_topics=(chaos_state_input chaos_bound_totals)
elif [[ "${scenario}" == replaced-state ]]; then
    scenario_topics=(chaos_state_readings chaos_state_totals chaos_state_results)
elif [[ "${scenario}" == surviving-copy || "${scenario}" == missing-copy || "${scenario}" == equal-copies ]]; then
    scenario_topics=(chaos_copies_profiles chaos_copies_input chaos_copies_output chaos_copies_control_output)
elif [[ "${scenario}" == replaced-replica ]]; then
    scenario_topics=(chaos_replaced_input chaos_replaced_totals chaos_replaced_control_totals)
elif [[ "${scenario}" == wasm-replica-loss || "${scenario}" == wasm-reset-owner-loss || "${scenario}" == wasm-change-before-failover ]]; then
    scenario_topics=(chaos_replica_loss_no_ack_input chaos_replica_loss_ack_input chaos_replica_loss_reset_input chaos_replica_loss_counted)
elif [[ "${scenario}" == wasm-state-delete ]]; then
    scenario_topics=(chaos_wasm_delete_profiles chaos_wasm_delete_no_ack_input chaos_wasm_delete_ack_input chaos_wasm_delete_counted)
elif [[ "${scenario}" == held-rows ]]; then
    scenario_topics=(chaos_held_ack_input chaos_held_no_ack_input chaos_held_output)
elif [[ "${scenario}" == resumed-owner ]]; then
    scenario_topics=(chaos_resumed_input chaos_resumed_output)
elif [[ "${scenario}" == lost-relay-owner ]]; then
    scenario_topics=(chaos_lost_owner_input chaos_lost_owner_output)
elif [[ "${scenario}" == moved-relay-order ]]; then
    scenario_topics=(chaos_moved_order_input)
elif [[ "${scenario}" == relocated-chain ]]; then
    scenario_topics=(chaos_chain_ack_input chaos_chain_no_ack_input chaos_chain_direct_input
        chaos_chain_totals chaos_direct_totals)
elif [[ "${scenario}" == relay-holds ]]; then
    scenario_topics=(chaos_holds_acked_input chaos_holds_unacked_input chaos_holds_output chaos_holds_copy)
elif [[ "${scenario}" == moved-timers ]]; then
    scenario_topics=(chaos_timers_input chaos_timers_totals)
elif [[ "${scenario}" == claimed-timers ]]; then
    scenario_topics=(chaos_claimed_timers_input chaos_claimed_timers_totals)
elif [[ "${scenario}" == stopped-timers ]]; then
    scenario_topics=(chaos_stop_timers_input chaos_stop_timers_totals)
elif [[ "${scenario}" == unplaced-reader ]]; then
    scenario_topics=(chaos_unplaced_ack_input chaos_unplaced_no_ack_input chaos_unplaced_output)
elif [[ "${scenario}" == prometheus-exposition ]]; then
    scenario_topics=(chaos_prom_exposition_input)
elif [[ "${scenario}" == observed-handoff ]]; then
    # The reader runs one instance for each partition of its topic.
    scenario_topics=(chaos_observed_input chaos_observed_output chaos_observed_copy)
    scenario_topic_partitions[chaos_observed_input]=32
elif [[ "${scenario}" == moved-partition ]]; then
    scenario_topics=(chaos_moved_ack_input chaos_moved_no_ack_input chaos_moved_output)
elif [[ "${scenario}" == moved-rows ]]; then
    scenario_topics=(chaos_rows_input chaos_rows_output)
elif [[ "${scenario}" == interrupted-copy ]]; then
    scenario_topics=(chaos_interrupted_input chaos_interrupted_output)
elif [[ "${scenario}" == stale-claim ]]; then
    scenario_topics=(chaos_stale_claim_input chaos_stale_claim_trigger chaos_stale_claim_output)
elif [[ "${scenario}" == interrupted-takeover ]]; then
    scenario_topics=(chaos_takeover_input chaos_takeover_output)
elif [[ "${scenario}" == long-catalog ]]; then
    scenario_topics=(chaos_long_catalog_input chaos_long_catalog_output)
elif [[ "${scenario}" == traded-keys ]]; then
    scenario_topics=(chaos_traded_ack_input chaos_traded_no_ack_input chaos_traded_readings chaos_traded_pairs)
    # One partition for each partition of the parametrizer's larger count.
    scenario_topic_partitions[chaos_traded_readings]=6
elif [[ "${scenario}" == new-keys ]]; then
    # The graph of the traded-keys scenario, with a larger count.
    scenario_topics=(chaos_traded_ack_input chaos_traded_no_ack_input chaos_traded_readings chaos_traded_pairs)
    scenario_topic_partitions[chaos_traded_readings]=12
elif [[ "${scenario}" == late-switch ]]; then
    scenario_topics=(chaos_late_output)
elif [[ "${scenario}" == failed-swap ]]; then
    scenario_topics=(chaos_failed_swap_output)
elif [[ "${scenario}" == grown-topic ]]; then
    # The input grows from four partitions to eight, and the output has one for each of those.
    scenario_topics=(chaos_grown_input chaos_grown_output)
    scenario_topic_partitions[chaos_grown_input]=4
    scenario_topic_partitions[chaos_grown_output]=8
elif [[ "${scenario}" == grown-topic-timers ]]; then
    # The input grows from four partitions to eight, and the output has one for each of those.
    scenario_topics=(chaos_grown_timers_input chaos_grown_timers_output)
    scenario_topic_partitions[chaos_grown_timers_input]=4
    scenario_topic_partitions[chaos_grown_timers_output]=8
elif [[ "${scenario}" == second-growth ]]; then
    # The input grows from four partitions to eight and then twelve, and the output has twelve.
    scenario_topics=(chaos_second_growth_input chaos_second_growth_output)
    scenario_topic_partitions[chaos_second_growth_input]=4
    scenario_topic_partitions[chaos_second_growth_output]=12
elif [[ "${scenario}" == twice-grown-topic ]]; then
    # The input grows 4 -> 8 -> 16, and the output has one partition for each of the 16.
    scenario_topics=(chaos_grown_input chaos_grown_output)
    scenario_topic_partitions[chaos_grown_input]=4
    scenario_topic_partitions[chaos_grown_output]=16
elif [[ "${scenario}" == grown-timers ]]; then
    # The input grows from four partitions to eight; orders and window totals leave on eight each.
    scenario_topics=(chaos_grown_timers_input chaos_grown_timers_orders chaos_grown_timers_totals)
    scenario_topic_partitions[chaos_grown_timers_input]=4
    scenario_topic_partitions[chaos_grown_timers_orders]=8
    scenario_topic_partitions[chaos_grown_timers_totals]=8
elif [[ "${scenario}" == restarted-partition ]]; then
    # The input grows from four partitions to eight, and the output has one for each of those.
    scenario_topics=(chaos_restarted_partition_input chaos_restarted_partition_output)
    scenario_topic_partitions[chaos_restarted_partition_input]=4
    scenario_topic_partitions[chaos_restarted_partition_output]=8
elif [[ "${scenario}" == reset-moving-keys ]]; then
    scenario_topics=(chaos_reset_ack_input chaos_reset_no_ack_input chaos_reset_greeting_input
        chaos_reset_counts chaos_reset_greetings)
elif [[ "${scenario}" == backup-moving-keys ]]; then
    scenario_topics=(chaos_moving_input chaos_moving_accepted chaos_moving_recalled)
elif [[ "${scenario}" == paused-endpoint ]]; then
    scenario_topics=(chaos_paused_output)
elif [[ "${scenario}" == stopped-requests ]]; then
    scenario_topics=(chaos_requests_output)
elif [[ "${scenario}" == paused-subscriber ]]; then
    scenario_topics=(chaos_subscribed_input chaos_subscribed_output)
elif [[ "${scenario}" == stopped-confirmations ]]; then
    scenario_topics=(chaos_confirm_input chaos_confirm_output)
elif [[ "${scenario}" == stopped-retry ]]; then
    scenario_topics=(chaos_stop_retry_input)
elif [[ "${scenario}" == kept-connections ]]; then
    scenario_topics=(chaos_kept_output)
elif [[ "${scenario}" == kept-records ]]; then
    # Its input comes from its own MQTT broker.
    scenario_topics=(chaos_kept_records_output)
elif [[ "${scenario}" == altered-instances ]]; then
    # Its input comes from its own MQTT broker.
    scenario_topics=(chaos_altered_instances_output)
elif [[ "${scenario}" == crowded-relays ]]; then
    scenario_topics=(chaos_crowded_acked_input chaos_crowded_unacked_input chaos_crowded_output)
elif [[ "${scenario}" == many-rows ]]; then
    scenario_topics=(chaos_many_rows_acked_input chaos_many_rows_unacked_input chaos_many_rows_lists_input
        chaos_many_rows_output)
elif [[ "${scenario}" == crowded-sender ]]; then
    scenario_topics=(chaos_sender_acked_input chaos_sender_unacked_input chaos_sender_output)
elif [[ "${scenario}" == hostname-handover ]]; then
    # Every domain delivers to a topic of its own, named after it.
    scenario_topics=(chaos_handover_orders chaos_handover_billing chaos_handover_catalog chaos_handover_parcels)
elif [[ "${scenario}" == acknowledgements ]]; then
    scenario_topics=(chaos_ack_healthy_input chaos_ack_oversized_input chaos_ack_output)
elif [[ "${scenario}" == inferencer-errors ]]; then
    scenario_topics=(chaos_inferencer_ack_input chaos_inferencer_no_ack_input
        chaos_inferencer_score chaos_inferencer_audit chaos_inferencer_errors)
elif [[ "${scenario}" == state-defaults ]]; then
    scenario_topics=(chaos_defaults_acked_input chaos_defaults_unacked_input chaos_defaults_output)
elif [[ "${scenario}" == slow-replica ]]; then
    scenario_topics=(chaos_slow_input chaos_slow_output)
elif [[ "${backup_state_graph}" == true ]]; then
    scenario_topics=(chaos_unique_output chaos_window_output)
    if [[ -n "${restore_guest_bytes}" ]]; then
        scenario_topics+=(chaos_padded_input)
    fi
fi
for scenario_topic in ${scenario_topics[@]+"${scenario_topics[@]}"}; do
    broker_admin /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server broker:9092 \
        --create --topic "${scenario_topic}" --partitions "${scenario_topic_partitions[${scenario_topic}]:-1}" \
        --replication-factor 1 \
        >"${artifact_dir}/public/create-topic-${scenario_topic}.txt"
done
if [[ "${scenario}" == lifetimes ]]; then
    # The pooled emitters' database and both of their tables exist before the graph starts, as
    # Nervix creates no external entity.
    compose up --detach --no-deps postgres
    wait_for 'PostgreSQL accepting connections' 90 \
        compose exec -T postgres pg_isready -U postgres -h 127.0.0.1 -q </dev/null \
        || setup_error 'the PostgreSQL server did not accept connections'
    compose exec -T postgres psql -U postgres -h 127.0.0.1 -v ON_ERROR_STOP=1 -q -c \
        'CREATE TABLE chaos_life_pool_first (event_id text PRIMARY KEY, sequence bigint NOT NULL);
         CREATE TABLE chaos_life_pool_second (event_id text PRIMARY KEY, sequence bigint NOT NULL);' \
        </dev/null >"${artifact_dir}/public/create-postgres-tables.txt" 2>&1 \
        || setup_error 'the pooled tables could not be created'
    if [[ "${fill_data}" == true ]]; then
        # Without a key, so a record written twice shows as two rows.
        compose exec -T postgres psql -U postgres -h 127.0.0.1 -v ON_ERROR_STOP=1 -q -c \
            'CREATE TABLE chaos_life_fill (event_id text NOT NULL, sequence bigint NOT NULL, content text NOT NULL);' \
            </dev/null >>"${artifact_dir}/public/create-postgres-tables.txt" 2>&1 \
            || setup_error 'the fill table could not be created'
    fi
fi

phase "Nervix startup"
compose up --detach nervix-1
wait_for "nervix-1 readiness and listeners" 120 probe_node nervix-1
node_names=(node-1)
node_hosts=(nervix-1)
if ((node_count >= 3)); then
    compose up --detach nervix-2 nervix-3
    wait_for "nervix-2 readiness and listeners" 120 probe_node nervix-2
    wait_for "nervix-3 readiness and listeners" 120 probe_node nervix-3
    node_names+=(node-2 node-3)
    node_hosts+=(nervix-2 nervix-3)
fi
if [[ "${node_count}" == "4" ]]; then
    compose up --detach nervix-4
    wait_for "nervix-4 readiness and listeners" 120 probe_node nervix-4
    node_names+=(node-4)
    node_hosts+=(nervix-4)
fi
wait_for "public cluster status for ${node_count} node(s)" 120 cluster_status_ready
phase "committed cluster parameter installation"
configure_cluster_parameters >"${artifact_dir}/public/cluster-parameter-change.txt" 2>&1
wait_for "committed parameters installed on every node" 120 capture_cluster_parameters \
    "${artifact_dir}/public/cluster-parameters" "${node_names[@]}"
phase "startup status publication"
# shellcheck source=startup-status.sh
source "${script_dir}/startup-status.sh"
failure_category=controller
publish_startup_status
failure_category=unclassified

phase "image identity verification"
node_container_ids="$(
    run_bounded 20 docker container ls --quiet \
        --filter "label=io.nervix.chaos.run=${run_id}" \
        --filter 'label=io.nervix.chaos.role=node'
)"
mapfile -t node_containers < <(printf '%s' "${node_container_ids}")
[[ "${#node_containers[@]}" -eq "${node_count}" ]] \
    || { printf 'expected %d Nervix containers, found %d\n' "${node_count}" "${#node_containers[@]}" >&2; exit 1; }
for container_id in "${node_containers[@]}"; do
    running_image="$(run_bounded 20 docker inspect --format '{{.Image}}' "${container_id}")"
    [[ "${running_image}" == "${image_id}" ]] \
        || { printf 'container %s uses %s instead of %s\n' "${container_id}" "${running_image}" "${image_id}" >&2; exit 1; }
done

# Prints the stateful fixture GRAPH with each Kafka source read by domain offsets, one reader per
# Kafka partition, in place of its consumer group. Fails unless each source names its group once.
repartition_domain_readers() {
    local graph="$1"
    local group clause after_first
    for group in chaos_stateful chaos_profiles; do
        clause="OFFSET BY CONSUMER GROUP '${group}' START AT EARLIEST"
        after_first="${graph#*"${clause}"}"
        [[ "${after_first}" != "${graph}" && "${after_first}" != *"${clause}"* ]] || return 1
        graph="${graph/"${clause}"/OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION}"
    done
    printf '%s' "${graph}"
}

phase "Plexus graph installation"
plexus_fixture="$(<"${fixture_file}")"
if [[ "${backup_graph}" == true ]]; then
    # shellcheck source=backup-scenario.sh
    source "${script_dir}/backup-scenario.sh"
    plexus_fixture="$(backup_graph_fixture "${plexus_fixture}")" \
        || setup_error 'the backup fixture does not hold exactly one consumer-group Kafka offset clause to replace'
fi
cli_command 'CREATE UNPACED DOMAIN chaos_baseline;' \
    >"${artifact_dir}/public/create-domain.txt" 2>&1
if [[ "${scenario}" == stateful || "${scenario}" == repartition || "${scenario}" == database-failure ]]; then
    # The WASM guest is a prebuilt module in WebAssembly text, which the packaged server loads
    # directly; the run uploads exactly that file and records its identity.
    mkdir -p "${artifact_dir}/fixtures/wasm/processors"
    cp "${script_dir}/fixtures/wasm/processors/branch-counter.wat" \
        "${artifact_dir}/fixtures/wasm/processors/branch-counter.wat"
    chmod 0755 "${artifact_dir}/fixtures/wasm" "${artifact_dir}/fixtures/wasm/processors"
    chmod 0644 "${artifact_dir}/fixtures/wasm/processors/branch-counter.wat"
    wasm_fixture_digest="$(openssl dgst -sha256 -r \
        "${artifact_dir}/fixtures/wasm/processors/branch-counter.wat" | awk '{ print $1 }')"
    [[ "${wasm_fixture_digest}" =~ ^[a-f0-9]{64}$ ]] \
        || setup_error 'the WASM fixture digest could not be computed'
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.wasm = {resource: "chaos_counter_guest", resource_version: 1,
        file: "processors/branch-counter.wat", format: "WebAssembly text", sha256: $digest,
        bytes: ($bytes | tonumber), source: "scripts/chaos/fixtures/wasm/processors/branch-counter.wat"}' \
        --arg digest "${wasm_fixture_digest}" \
        --arg bytes "$(wc -c <"${artifact_dir}/fixtures/wasm/processors/branch-counter.wat")"
    domain_cli_command 'CREATE RESOURCE chaos_counter_guest;' \
        >"${artifact_dir}/public/create-wasm-resource.txt" 2>&1
    compose run --rm --no-deps -v "${artifact_dir}/fixtures/wasm:/chaos-wasm:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain chaos_baseline \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE chaos_counter_guest VERSION '/chaos-wasm';" \
        >"${artifact_dir}/public/upload-wasm-resource.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${artifact_dir}/public/upload-wasm-resource.txt" \
        || setup_error 'the packaged CLI did not upload the WASM fixture as resource version 1'
    # The stateful inferencer's model is a checked-in ONNX fixture, pinned to its generator by
    # scripts/tests/test_train_simple_onnx.py; the run uploads exactly that file and records its
    # identity.
    mkdir -p "${artifact_dir}/fixtures/onnx/models"
    cp "${script_dir}/fixtures/onnx/models/running_sum.onnx" \
        "${artifact_dir}/fixtures/onnx/models/running_sum.onnx"
    chmod 0755 "${artifact_dir}/fixtures/onnx" "${artifact_dir}/fixtures/onnx/models"
    chmod 0644 "${artifact_dir}/fixtures/onnx/models/running_sum.onnx"
    onnx_fixture_digest="$(openssl dgst -sha256 -r \
        "${artifact_dir}/fixtures/onnx/models/running_sum.onnx" | awk '{ print $1 }')"
    [[ "${onnx_fixture_digest}" =~ ^[a-f0-9]{64}$ ]] \
        || setup_error 'the ONNX fixture digest could not be computed'
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.onnx = {resource: "chaos_running_model", resource_version: 1,
        file: "models/running_sum.onnx", format: "ONNX", sha256: $digest,
        bytes: ($bytes | tonumber), source: "scripts/chaos/fixtures/onnx/models/running_sum.onnx"}' \
        --arg digest "${onnx_fixture_digest}" \
        --arg bytes "$(wc -c <"${artifact_dir}/fixtures/onnx/models/running_sum.onnx")"
    domain_cli_command 'CREATE RESOURCE chaos_running_model;' \
        >"${artifact_dir}/public/create-onnx-resource.txt" 2>&1
    compose run --rm --no-deps -v "${artifact_dir}/fixtures/onnx:/chaos-onnx:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain chaos_baseline \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE chaos_running_model VERSION '/chaos-onnx';" \
        >"${artifact_dir}/public/upload-onnx-resource.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${artifact_dir}/public/upload-onnx-resource.txt" \
        || setup_error 'the packaged CLI did not upload the ONNX fixture as resource version 1'
fi
domain_cli_command "${plexus_fixture}" \
    >"${artifact_dir}/public/configure-plexus.txt" 2>&1
if [[ "${scenario}" == stateful || "${scenario}" == database-failure ]]; then
    domain_cli_command "CREATE PARAMETRIZER chaos_state_branch SCHEMA chaos_branch_key TTL 5m PARTITIONS ${stateful_partitions} MAX BRANCHES 16 EVICT LRU;" \
        >"${artifact_dir}/public/configure-stateful-branch.txt" 2>&1
    update_manifest '.fixtures.stateful_partitions = $count' --argjson count "${stateful_partitions}"
    domain_cli_command "$(<"${script_dir}/fixtures/stateful.plexus")" \
        >"${artifact_dir}/public/configure-stateful-plexus.txt" 2>&1
    domain_cli_command "$(<"${script_dir}/fixtures/stateful-inference.plexus")" \
        >"${artifact_dir}/public/configure-stateful-inference-plexus.txt" 2>&1
    update_manifest '.fixtures.state_inspection = $inspect' --argjson inspect "${inspect_state}"
    if [[ "${inspect_state}" == true ]]; then
        domain_cli_command "$(<"${script_dir}/fixtures/stateful-inspection.plexus")" \
            >"${artifact_dir}/public/configure-stateful-inspection-plexus.txt" 2>&1
    fi
elif [[ "${scenario}" == repartition ]]; then
    # The stateful graph over four declared partitions, or over the twelve its Kafka sources hold;
    # an inherited run reads each source with domain offsets, one reader per Kafka partition, or
    # with its consumer group.
    repartition_declaration='PARTITIONS 4'
    repartition_graph="$(<"${script_dir}/fixtures/stateful.plexus")"
    if [[ "${repartition_partitioning}" != declared ]]; then
        repartition_declaration='PARTITIONS INHERITED'
    fi
    if [[ "${repartition_partitioning}" == inherited ]]; then
        repartition_graph="$(repartition_domain_readers "${repartition_graph}")" \
            || setup_error 'the stateful fixture does not hold exactly one consumer-group clause for each Kafka source'
    fi
    domain_cli_command "CREATE PARAMETRIZER chaos_state_branch SCHEMA chaos_branch_key TTL 5m ${repartition_declaration} MAX BRANCHES 16 EVICT LRU;" \
        >"${artifact_dir}/public/configure-stateful-branch.txt" 2>&1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.repartition = {partitioning: $partitioning, declaration: $declaration, growth: $growth}' \
        --arg partitioning "${repartition_partitioning}" --arg declaration "${repartition_declaration}" \
        --arg growth "${repartition_growth}"
    printf '%s\n' "${repartition_graph}" >"${artifact_dir}/public/repartition-stateful.plexus"
    domain_cli_command "${repartition_graph}" \
        >"${artifact_dir}/public/configure-stateful-plexus.txt" 2>&1
    domain_cli_command "$(<"${script_dir}/fixtures/stateful-inference.plexus")" \
        >"${artifact_dir}/public/configure-stateful-inference-plexus.txt" 2>&1
    domain_cli_command "$(<"${script_dir}/fixtures/repartition.plexus")" \
        >"${artifact_dir}/public/configure-repartition-plexus.txt" 2>&1
fi
if [[ "${scenario}" == lifetimes ]]; then
    domain_cli_command "$(<"${script_dir}/fixtures/lifetimes.plexus")" \
        >"${artifact_dir}/public/configure-lifetimes-plexus.txt" 2>&1
    update_manifest '.fixtures.fill_data = $fill' --argjson fill "${fill_data}"
    if [[ "${fill_data}" == true ]]; then
        domain_cli_command "$(<"${script_dir}/fixtures/lifetimes-fill.plexus")" \
            >"${artifact_dir}/public/configure-lifetimes-fill-plexus.txt" 2>&1
    fi
fi
if [[ "${backup_state_graph}" == true ]]; then
    domain_cli_command "$(<"${script_dir}/fixtures/backup-state.plexus")" \
        >"${artifact_dir}/public/configure-backup-state-plexus.txt" 2>&1
fi
if [[ -n "${restore_guest_bytes}" ]]; then
    # The padded guest is WebAssembly text generated for this run's save size, which the packaged
    # server loads directly; the run uploads exactly that file and records its identity.
    mkdir -p "${artifact_dir}/fixtures/padded-wasm/processors"
    "${script_dir}/fixtures/wasm/padded-state-wat.sh" "${restore_guest_bytes}" \
        >"${artifact_dir}/fixtures/padded-wasm/processors/padded-state.wat"
    chmod 0755 "${artifact_dir}/fixtures/padded-wasm" "${artifact_dir}/fixtures/padded-wasm/processors"
    chmod 0644 "${artifact_dir}/fixtures/padded-wasm/processors/padded-state.wat"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.padded_wasm = {resource: "chaos_padded_guest", resource_version: 1,
        file: "processors/padded-state.wat", format: "WebAssembly text", sha256: $digest,
        guest_save_bytes: ($bytes | tonumber), source: "scripts/chaos/fixtures/wasm/padded-state-wat.sh"}' \
        --arg digest "$(openssl dgst -sha256 -r "${artifact_dir}/fixtures/padded-wasm/processors/padded-state.wat" | awk '{ print $1 }')" \
        --arg bytes "${restore_guest_bytes}"
    domain_cli_command 'CREATE RESOURCE chaos_padded_guest;' \
        >"${artifact_dir}/public/create-padded-resource.txt" 2>&1
    compose run --rm --no-deps -v "${artifact_dir}/fixtures/padded-wasm:/chaos-wasm:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain chaos_baseline \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE chaos_padded_guest VERSION '/chaos-wasm';" \
        >"${artifact_dir}/public/upload-padded-resource.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${artifact_dir}/public/upload-padded-resource.txt" \
        || setup_error 'the packaged CLI did not upload the padded guest as resource version 1'
    domain_cli_command "$(<"${script_dir}/fixtures/restore-state.plexus")" \
        >"${artifact_dir}/public/configure-restore-state-plexus.txt" 2>&1
fi
domain_cli_command 'START;' >"${artifact_dir}/public/start-domain.txt" 2>&1
if [[ "${scenario}" == endpoints ]]; then
    # The endpoint domain serves the HTTP endpoint and the WebSocket endpoint of its VHOST.
    cli_command 'CREATE UNPACED DOMAIN chaos_edge_primary;' \
        >"${artifact_dir}/public/create-domain-chaos_edge_primary.txt" 2>&1
    run_cli chaos_edge_primary "$(<"${script_dir}/fixtures/endpoints.plexus")" \
        >"${artifact_dir}/public/configure-endpoints-chaos_edge_primary.txt" 2>&1
    run_cli chaos_edge_primary "$(<"${script_dir}/fixtures/endpoints-websocket.plexus")" \
        >"${artifact_dir}/public/configure-endpoints-websocket.txt" 2>&1
    run_cli chaos_edge_primary 'START;' >"${artifact_dir}/public/start-domain-chaos_edge_primary.txt" 2>&1
fi
if [[ "${scenario}" == binding-endpoints ]]; then
    cli_command 'CREATE UNPACED DOMAIN chaos_binding;' \
        >"${artifact_dir}/public/create-domain-chaos_binding.txt" 2>&1
    run_cli chaos_binding "$(<"${script_dir}/fixtures/binding-endpoints.plexus")" \
        >"${artifact_dir}/public/configure-binding-endpoints.txt" 2>&1
    run_cli chaos_binding 'START;' >"${artifact_dir}/public/start-domain-chaos_binding.txt" 2>&1
fi
if [[ "${scenario}" == domain-time ]]; then
    cli_command 'CREATE PACED DOMAIN chaos_paced WITH PERIOD 1s SKEW 1s;' \
        >"${artifact_dir}/public/create-paced-domain.txt" 2>&1
    run_cli chaos_paced "$(<"${script_dir}/fixtures/paced.plexus")" \
        >"${artifact_dir}/public/configure-paced-plexus.txt" 2>&1
    run_cli chaos_paced 'START AT NOW TIME RATE 4.0;' \
        >"${artifact_dir}/public/start-paced-domain.txt" 2>&1
fi

phase "public placement evidence"
if ((node_count >= 3)); then
    if [[ "${scenario}" != ingestor-instances-owner-crash ]]; then
        domain_cli_command \
            'RELOCATE INGESTOR chaos_ingestor ONTO NODE node-1 IGNORE PREFERENCES;' \
            >"${artifact_dir}/public/relocate-ingestor.txt" 2>&1
    fi
    domain_cli_command \
        'RELOCATE RELAY chaos_records ONTO NODE node-2 IGNORE PREFERENCES;' \
        >"${artifact_dir}/public/relocate-relay.txt" 2>&1
    domain_cli_command \
        'RELOCATE EMITTER chaos_emitter ONTO NODE node-3 IGNORE PREFERENCES;' \
        >"${artifact_dir}/public/relocate-emitter.txt" 2>&1
    expected_ingestor_owner="node-1"
    expected_relay_owner="node-2"
    expected_emitter_owner="node-3"
else
    expected_ingestor_owner="node-1"
    expected_relay_owner="node-1"
    expected_emitter_owner="node-1"
fi

if [[ "${scenario}" == ingestor-instances-owner-crash ]]; then
    wait_for 'three distinct ready ingestor instance owners' 60 \
        describe_spread_instances_ready "${artifact_dir}/public/describe-ingestor.txt" \
        "${artifact_dir}/public/instance-owners.json"
else
    wait_for "ingestor owner ${expected_ingestor_owner}" 60 \
        describe_owner_ready 'DESCRIBE INGESTOR chaos_ingestor;' \
        "${expected_ingestor_owner}" "${artifact_dir}/public/describe-ingestor.txt"
fi
wait_for "relay owner ${expected_relay_owner}" 60 \
    describe_owner_ready 'DESCRIBE RELAY chaos_records;' \
    "${expected_relay_owner}" "${artifact_dir}/public/describe-relay.txt"
wait_for "emitter owner ${expected_emitter_owner}" 60 \
    describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
    "${expected_emitter_owner}" "${artifact_dir}/public/describe-emitter.txt"
domain_cli_command 'SHOW PLACEMENTS;' >"${artifact_dir}/public/show-placements.txt" 2>&1

jq -n \
    --arg ingestor "${expected_ingestor_owner}" \
    --arg relay "${expected_relay_owner}" \
    --arg emitter "${expected_emitter_owner}" \
    --argjson crosses_nodes "$( ((node_count >= 3)) && printf true || printf false )" \
    '{
      ingestor_owner: $ingestor,
      relay_owner: $relay,
      emitter_owner: $emitter,
      crosses_nodes: $crosses_nodes,
      evidence: [
        "public/describe-ingestor.txt",
        "public/describe-relay.txt",
        "public/describe-emitter.txt"
      ]
    }' >"${artifact_dir}/results/remote-path.json"
if [[ "${scenario}" == ingestor-instances-owner-crash ]]; then
    remote_path_tmp="$(mktemp "${artifact_dir}/results/.remote-path.XXXXXX")"
    jq --slurpfile instances "${artifact_dir}/public/instance-owners.json" \
        'del(.ingestor_owner) | .ingestor_instances = $instances[0]
        | .evidence += ["public/instance-owners.json"]' \
        "${artifact_dir}/results/remote-path.json" >"${remote_path_tmp}"
    mv "${remote_path_tmp}" "${artifact_dir}/results/remote-path.json"
fi

if [[ "${scenario}" != "baseline" ]]; then
    # Fault scenarios use this setup and the shared final ledger verifier.
    # shellcheck source=rolling-restart-scenario.sh
    source "${script_dir}/rolling-restart-scenario.sh"
    if [[ "${scenario}" == "rolling-restart" ]]; then
        run_rolling_restart
    elif [[ "${scenario}" == "pause-resume" ]]; then
        # shellcheck source=pause-resume-scenario.sh
        source "${script_dir}/pause-resume-scenario.sh"
        run_pause_resume
    elif [[ "${scenario}" == "partition-recovery" ]]; then
        # The recovery helpers source partition-scenario.sh and the label probe the follower case
        # carries.
        # shellcheck source=recovery-scenario.sh
        source "${script_dir}/recovery-scenario.sh"
        run_partition_recovery
    elif [[ "${scenario}" == "degraded-links" ]]; then
        # shellcheck source=degraded-links-scenario.sh
        source "${script_dir}/degraded-links-scenario.sh"
        run_degraded_links
    elif [[ "${scenario}" == backup ]]; then
        # Graph installation sourced backup-scenario.sh.
        run_backup_scenario
    elif [[ "${scenario}" == backup-cycles ]]; then
        # Graph installation sourced backup-scenario.sh.
        run_backup_cycles
    elif [[ "${scenario}" == backup-fault ]]; then
        # Graph installation sourced backup-scenario.sh, whose archive steps this scenario reuses.
        # shellcheck source=backup-fault-scenario.sh
        source "${script_dir}/backup-fault-scenario.sh"
        run_backup_fault
    elif [[ "${scenario}" == restore-fresh-cluster ]]; then
        # Graph installation sourced backup-scenario.sh, whose archive steps this scenario reuses.
        # shellcheck source=restore-fresh-scenario.sh
        source "${script_dir}/restore-fresh-scenario.sh"
        run_restore_fresh_cluster
    elif [[ "${scenario}" == restore-volume ]]; then
        # Graph installation sourced backup-scenario.sh, whose archive steps this scenario reuses.
        # shellcheck source=restore-scenario.sh
        source "${script_dir}/restore-scenario.sh"
        run_restore_volume
    elif [[ "${scenario}" == node-file-failure ]]; then
        # shellcheck source=node-file-failure-scenario.sh
        source "${script_dir}/node-file-failure-scenario.sh"
        run_node_file_failure
    elif [[ "${scenario}" == restore-fault ]]; then
        # shellcheck source=restore-scenario.sh
        source "${script_dir}/restore-scenario.sh"
        # shellcheck source=restore-fault-scenario.sh
        source "${script_dir}/restore-fault-scenario.sh"
        run_restore_fault
    elif [[ "${scenario}" == stale-follower ]]; then
        # shellcheck source=stale-follower-scenario.sh
        source "${script_dir}/stale-follower-scenario.sh"
        run_stale_follower
    elif [[ "${scenario}" == former-owner-restart ]]; then
        # shellcheck source=former-owner-scenario.sh
        source "${script_dir}/former-owner-scenario.sh"
        run_former_owner_restart
    elif [[ "${scenario}" == cluster-restart ]]; then
        # shellcheck source=cluster-restart-scenario.sh
        source "${script_dir}/cluster-restart-scenario.sh"
        run_cluster_restart
    elif [[ "${scenario}" == stateful ]]; then
        # shellcheck source=stateful-scenario.sh
        source "${script_dir}/stateful-scenario.sh"
        run_stateful
        if [[ "${fault}" == owner-restart-then-crash ]]; then
            # This focused fault judges its own Kafka input, replicated branch state and output.
            # The generic tail below reads chaos_input, which this fault does not produce.
            current_phase="complete"
            exit 0
        fi
    elif [[ "${scenario}" == database-failure ]]; then
        # shellcheck source=stateful-scenario.sh
        source "${script_dir}/stateful-scenario.sh"
        # shellcheck source=database-failure-scenario.sh
        source "${script_dir}/database-failure-scenario.sh"
        run_stateful
    elif [[ "${scenario}" == repartition ]]; then
        # shellcheck source=repartition-scenario.sh
        source "${script_dir}/repartition-scenario.sh"
        run_repartition
    elif [[ "${scenario}" == binding-endpoints ]]; then
        # shellcheck source=endpoints-scenario.sh
        source "${script_dir}/endpoints-scenario.sh"
        # shellcheck source=binding-scenario.sh
        source "${script_dir}/binding-scenario.sh"
        run_binding_endpoints
    elif [[ "${scenario}" == binding-rate-limit-pause ]]; then
        # shellcheck source=endpoints-scenario.sh
        source "${script_dir}/endpoints-scenario.sh"
        # shellcheck source=binding-rate-limit-pause-scenario.sh
        source "${script_dir}/binding-rate-limit-pause-scenario.sh"
        run_binding_rate_limit_pause
    elif [[ "${scenario}" == endpoints ]]; then
        # shellcheck source=endpoints-scenario.sh
        source "${script_dir}/endpoints-scenario.sh"
        run_endpoints
    elif [[ "${scenario}" == lifetimes ]]; then
        # shellcheck source=lifetimes-scenario.sh
        source "${script_dir}/lifetimes-scenario.sh"
        run_lifetimes
    elif [[ "${scenario}" == domain-time ]]; then
        # shellcheck source=domain-time-scenario.sh
        source "${script_dir}/domain-time-scenario.sh"
        run_domain_time
    elif [[ "${scenario}" == graceful-stop ]]; then
        # shellcheck source=graceful-stop-scenario.sh
        source "${script_dir}/graceful-stop-scenario.sh"
        run_graceful_stop
    elif [[ "${scenario}" == stopped-intake ]]; then
        # shellcheck source=stopped-intake-scenario.sh
        source "${script_dir}/stopped-intake-scenario.sh"
        run_stopped_intake
    elif [[ "${scenario}" == stopped-rate-limit ]]; then
        # shellcheck source=stopped-rate-limit-scenario.sh
        source "${script_dir}/stopped-rate-limit-scenario.sh"
        run_stopped_rate_limit
    elif [[ "${scenario}" == rate-limit-skip ]]; then
        # shellcheck source=rate-limit-skip-scenario.sh
        source "${script_dir}/rate-limit-skip-scenario.sh"
        run_rate_limit_skip
    elif [[ "${scenario}" == rate-limit-pause ]]; then
        # shellcheck source=rate-limit-pause-scenario.sh
        source "${script_dir}/rate-limit-pause-scenario.sh"
        run_rate_limit_pause
    elif [[ "${scenario}" == stopped-poll ]]; then
        # shellcheck source=stopped-poll-scenario.sh
        source "${script_dir}/stopped-poll-scenario.sh"
        run_stopped_poll
    elif [[ "${scenario}" == alteration-handover ]]; then
        # shellcheck source=alteration-handover-scenario.sh
        source "${script_dir}/alteration-handover-scenario.sh"
        run_alteration_handover
    elif [[ "${scenario}" == relocate-leader-loss ]]; then
        # shellcheck source=relocate-leader-loss-scenario.sh
        source "${script_dir}/relocate-leader-loss-scenario.sh"
        run_relocate_leader_loss
    elif [[ "${scenario}" == key-failures ]]; then
        # shellcheck source=key-failures-scenario.sh
        source "${script_dir}/key-failures-scenario.sh"
        run_key_failures
    elif [[ "${scenario}" == correlator-comparison ]]; then
        # shellcheck source=correlator-comparison-scenario.sh
        source "${script_dir}/correlator-comparison-scenario.sh"
        run_correlator_comparison
    elif [[ "${scenario}" == correlator-takeover ]]; then
        # shellcheck source=correlator-takeover-scenario.sh
        source "${script_dir}/correlator-takeover-scenario.sh"
        run_correlator_takeover
    elif [[ "${scenario}" == window-result ]]; then
        # shellcheck source=window-result-scenario.sh
        source "${script_dir}/window-result-scenario.sh"
        run_window_result
    elif [[ "${scenario}" == cbor-decimal ]]; then
        # shellcheck source=cbor-decimal-scenario.sh
        source "${script_dir}/cbor-decimal-scenario.sh"
        run_cbor_decimal
    elif [[ "${scenario}" == window-terminal ]]; then
        # shellcheck source=window-terminal-scenario.sh
        source "${script_dir}/window-terminal-scenario.sh"
        run_window_terminal
    elif [[ "${scenario}" == returning-branch ]]; then
        # shellcheck source=returning-branch-scenario.sh
        source "${script_dir}/returning-branch-scenario.sh"
        run_returning_branch
    elif [[ "${scenario}" == drained-expiry ]]; then
        # shellcheck source=drained-expiry-scenario.sh
        source "${script_dir}/drained-expiry-scenario.sh"
        run_drained_expiry
    elif [[ "${scenario}" == moved-branch ]]; then
        # shellcheck source=moved-branch-scenario.sh
        source "${script_dir}/moved-branch-scenario.sh"
        run_moved_branch
    elif [[ "${scenario}" == full-staging ]]; then
        # shellcheck source=full-staging-scenario.sh
        source "${script_dir}/full-staging-scenario.sh"
        run_full_staging
    elif [[ "${scenario}" == replaced-owner ]]; then
        # shellcheck source=replaced-owner-scenario.sh
        source "${script_dir}/replaced-owner-scenario.sh"
        run_replaced_owner
    elif [[ "${scenario}" == returned-replica ]]; then
        # shellcheck source=returned-replica-scenario.sh
        source "${script_dir}/returned-replica-scenario.sh"
        run_returned_replica
    elif [[ "${scenario}" == missed-move ]]; then
        # shellcheck source=missed-move-scenario.sh
        source "${script_dir}/missed-move-scenario.sh"
        run_missed_move
    elif [[ "${scenario}" == missed-inherited-move ]]; then
        # shellcheck source=missed-inherited-move-scenario.sh
        source "${script_dir}/missed-inherited-move-scenario.sh"
        run_missed_inherited_move
    elif [[ "${scenario}" == missed-rows ]]; then
        # shellcheck source=missed-rows-scenario.sh
        source "${script_dir}/missed-rows-scenario.sh"
        run_missed_rows
    elif [[ "${scenario}" == lost-list-owner ]]; then
        # shellcheck source=lost-list-owner-scenario.sh
        source "${script_dir}/lost-list-owner-scenario.sh"
        run_lost_list_owner
    elif [[ "${scenario}" == restarted-replica ]]; then
        # shellcheck source=restarted-replica-scenario.sh
        source "${script_dir}/restarted-replica-scenario.sh"
        run_restarted_replica
    elif [[ "${scenario}" == blocked-replica ]]; then
        # shellcheck source=blocked-replica-scenario.sh
        source "${script_dir}/blocked-replica-scenario.sh"
        run_blocked_replica
    elif [[ "${scenario}" == stopped-owner ]]; then
        # shellcheck source=stopped-owner-scenario.sh
        source "${script_dir}/stopped-owner-scenario.sh"
        run_stopped_owner
    elif [[ "${scenario}" == bound-group-stop ]]; then
        # shellcheck source=bound-group-stop-scenario.sh
        source "${script_dir}/bound-group-stop-scenario.sh"
        run_bound_group_stop
    elif [[ "${scenario}" == replaced-state ]]; then
        # shellcheck source=replaced-state-scenario.sh
        source "${script_dir}/replaced-state-scenario.sh"
        run_replaced_state
    elif [[ "${scenario}" == surviving-copy ]]; then
        # shellcheck source=surviving-copy-scenario.sh
        source "${script_dir}/surviving-copy-scenario.sh"
        run_surviving_copy
    elif [[ "${scenario}" == missing-copy ]]; then
        # shellcheck source=missing-copy-scenario.sh
        source "${script_dir}/missing-copy-scenario.sh"
        run_missing_copy
    elif [[ "${scenario}" == equal-copies ]]; then
        # shellcheck source=equal-copies-scenario.sh
        source "${script_dir}/equal-copies-scenario.sh"
        run_equal_copies
    elif [[ "${scenario}" == replaced-replica ]]; then
        # shellcheck source=replaced-replica-scenario.sh
        source "${script_dir}/replaced-replica-scenario.sh"
        run_replaced_replica
    elif [[ "${scenario}" == wasm-replica-loss ]]; then
        # shellcheck source=wasm-replica-loss-scenario.sh
        source "${script_dir}/wasm-replica-loss-scenario.sh"
        run_wasm_replica_loss
    elif [[ "${scenario}" == wasm-reset-owner-loss ]]; then
        # shellcheck source=wasm-reset-owner-loss-scenario.sh
        source "${script_dir}/wasm-reset-owner-loss-scenario.sh"
        run_wasm_reset_owner_loss
    elif [[ "${scenario}" == wasm-change-before-failover ]]; then
        # shellcheck source=wasm-change-before-failover-scenario.sh
        source "${script_dir}/wasm-change-before-failover-scenario.sh"
        run_wasm_change_before_failover
    elif [[ "${scenario}" == wasm-state-delete ]]; then
        # shellcheck source=wasm-state-delete-scenario.sh
        source "${script_dir}/wasm-state-delete-scenario.sh"
        run_wasm_state_delete
    elif [[ "${scenario}" == held-rows ]]; then
        # shellcheck source=held-rows-scenario.sh
        source "${script_dir}/held-rows-scenario.sh"
        run_held_rows
    elif [[ "${scenario}" == resumed-owner ]]; then
        # shellcheck source=resumed-owner-scenario.sh
        source "${script_dir}/resumed-owner-scenario.sh"
        run_resumed_owner
    elif [[ "${scenario}" == lost-relay-owner ]]; then
        # shellcheck source=lost-relay-owner-scenario.sh
        source "${script_dir}/lost-relay-owner-scenario.sh"
        run_lost_relay_owner
    elif [[ "${scenario}" == moved-relay-order ]]; then
        # shellcheck source=moved-relay-order-scenario.sh
        source "${script_dir}/moved-relay-order-scenario.sh"
        run_moved_relay_order
    elif [[ "${scenario}" == relocated-chain ]]; then
        # shellcheck source=relocated-chain-scenario.sh
        source "${script_dir}/relocated-chain-scenario.sh"
        run_relocated_chain
    elif [[ "${scenario}" == relay-holds ]]; then
        # shellcheck source=relay-holds-scenario.sh
        source "${script_dir}/relay-holds-scenario.sh"
        run_relay_holds
    elif [[ "${scenario}" == moved-timers ]]; then
        # shellcheck source=moved-timers-scenario.sh
        source "${script_dir}/moved-timers-scenario.sh"
        run_moved_timers
    elif [[ "${scenario}" == claimed-timers ]]; then
        # shellcheck source=claimed-timers-scenario.sh
        source "${script_dir}/claimed-timers-scenario.sh"
        run_claimed_timers
    elif [[ "${scenario}" == stopped-timers ]]; then
        # shellcheck source=stopped-timers-scenario.sh
        source "${script_dir}/stopped-timers-scenario.sh"
        run_stopped_timers
    elif [[ "${scenario}" == unplaced-reader ]]; then
        # shellcheck source=unplaced-reader-scenario.sh
        source "${script_dir}/unplaced-reader-scenario.sh"
        run_unplaced_reader
    elif [[ "${scenario}" == prometheus-exposition ]]; then
        # shellcheck source=prometheus-exposition-scenario.sh
        source "${script_dir}/prometheus-exposition-scenario.sh"
        run_prometheus_exposition
    elif [[ "${scenario}" == observed-handoff ]]; then
        # shellcheck source=observed-handoff-scenario.sh
        source "${script_dir}/observed-handoff-scenario.sh"
        run_observed_handoff
    elif [[ "${scenario}" == moved-partition ]]; then
        # shellcheck source=moved-partition-scenario.sh
        source "${script_dir}/moved-partition-scenario.sh"
        run_moved_partition
    elif [[ "${scenario}" == moved-rows ]]; then
        # shellcheck source=moved-rows-scenario.sh
        source "${script_dir}/moved-rows-scenario.sh"
        run_moved_rows
    elif [[ "${scenario}" == interrupted-copy ]]; then
        # shellcheck source=interrupted-copy-scenario.sh
        source "${script_dir}/interrupted-copy-scenario.sh"
        run_interrupted_copy
    elif [[ "${scenario}" == stale-claim ]]; then
        # shellcheck source=stale-claim-scenario.sh
        source "${script_dir}/stale-claim-scenario.sh"
        run_stale_claim
    elif [[ "${scenario}" == interrupted-takeover ]]; then
        # shellcheck source=interrupted-takeover-scenario.sh
        source "${script_dir}/interrupted-takeover-scenario.sh"
        run_interrupted_takeover
    elif [[ "${scenario}" == long-catalog ]]; then
        # shellcheck source=long-catalog-scenario.sh
        source "${script_dir}/long-catalog-scenario.sh"
        run_long_catalog
    elif [[ "${scenario}" == traded-keys ]]; then
        # shellcheck source=traded-keys-scenario.sh
        source "${script_dir}/traded-keys-scenario.sh"
        run_traded_keys
    elif [[ "${scenario}" == new-keys ]]; then
        # shellcheck source=new-keys-scenario.sh
        source "${script_dir}/new-keys-scenario.sh"
        run_new_keys
    elif [[ "${scenario}" == late-switch ]]; then
        # shellcheck source=late-switch-scenario.sh
        source "${script_dir}/late-switch-scenario.sh"
        run_late_switch
    elif [[ "${scenario}" == failed-swap ]]; then
        # shellcheck source=failed-swap-scenario.sh
        source "${script_dir}/failed-swap-scenario.sh"
        run_failed_swap
    elif [[ "${scenario}" == grown-topic ]]; then
        # shellcheck source=grown-topic-scenario.sh
        source "${script_dir}/grown-topic-scenario.sh"
        run_grown_topic
    elif [[ "${scenario}" == grown-topic-timers ]]; then
        # shellcheck source=grown-topic-timers-scenario.sh
        source "${script_dir}/grown-topic-timers-scenario.sh"
        run_grown_topic_timers
    elif [[ "${scenario}" == second-growth ]]; then
        # shellcheck source=second-growth-scenario.sh
        source "${script_dir}/second-growth-scenario.sh"
        run_second_growth
    elif [[ "${scenario}" == twice-grown-topic ]]; then
        # shellcheck source=twice-grown-topic-scenario.sh
        source "${script_dir}/twice-grown-topic-scenario.sh"
        run_twice_grown_topic
    elif [[ "${scenario}" == grown-timers ]]; then
        # shellcheck source=grown-timers-scenario.sh
        source "${script_dir}/grown-timers-scenario.sh"
        run_grown_timers
    elif [[ "${scenario}" == restarted-partition ]]; then
        # shellcheck source=restarted-partition-scenario.sh
        source "${script_dir}/restarted-partition-scenario.sh"
        run_restarted_partition
    elif [[ "${scenario}" == reset-moving-keys ]]; then
        # shellcheck source=reset-moving-keys-scenario.sh
        source "${script_dir}/reset-moving-keys-scenario.sh"
        run_reset_moving_keys
    elif [[ "${scenario}" == backup-moving-keys ]]; then
        # shellcheck source=backup-moving-keys-scenario.sh
        source "${script_dir}/backup-moving-keys-scenario.sh"
        run_backup_moving_keys
    elif [[ "${scenario}" == paused-endpoint ]]; then
        # shellcheck source=paused-endpoint-scenario.sh
        source "${script_dir}/paused-endpoint-scenario.sh"
        run_paused_endpoint
    elif [[ "${scenario}" == stopped-requests ]]; then
        # shellcheck source=stopped-requests-scenario.sh
        source "${script_dir}/stopped-requests-scenario.sh"
        run_stopped_requests
    elif [[ "${scenario}" == stopped-confirmations ]]; then
        # shellcheck source=stopped-confirmations-scenario.sh
        source "${script_dir}/stopped-confirmations-scenario.sh"
        run_stopped_confirmations
    elif [[ "${scenario}" == stopped-retry ]]; then
        # shellcheck source=stopped-retry-scenario.sh
        source "${script_dir}/stopped-retry-scenario.sh"
        run_stopped_retry
    elif [[ "${scenario}" == iceberg-commit-drop ]]; then
        # shellcheck source=iceberg-commit-drop-scenario.sh
        source "${script_dir}/iceberg-commit-drop-scenario.sh"
        run_iceberg_commit_drop
    elif [[ "${scenario}" == snowflake-appends ]]; then
        # shellcheck source=snowflake-appends-scenario.sh
        source "${script_dir}/snowflake-appends-scenario.sh"
        run_snowflake_appends
    elif [[ "${scenario}" == elasticsearch-rollover ]]; then
        # shellcheck source=elasticsearch-rollover-scenario.sh
        source "${script_dir}/elasticsearch-rollover-scenario.sh"
        run_elasticsearch_rollover
    elif [[ "${scenario}" == elasticsearch-rotation ]]; then
        # shellcheck source=elasticsearch-rotation-scenario.sh
        source "${script_dir}/elasticsearch-rotation-scenario.sh"
        run_elasticsearch_rotation
    elif [[ "${scenario}" == bigquery-renewal ]]; then
        # shellcheck source=bigquery-renewal-scenario.sh
        source "${script_dir}/bigquery-renewal-scenario.sh"
        run_bigquery_renewal
    elif [[ "${scenario}" == paused-subscriber ]]; then
        # shellcheck source=paused-subscriber-scenario.sh
        source "${script_dir}/paused-subscriber-scenario.sh"
        run_paused_subscriber
    elif [[ "${scenario}" == kept-connections ]]; then
        # shellcheck source=kept-connections-scenario.sh
        source "${script_dir}/kept-connections-scenario.sh"
        run_kept_connections
    elif [[ "${scenario}" == kept-records ]]; then
        # shellcheck source=kept-records-scenario.sh
        source "${script_dir}/kept-records-scenario.sh"
        run_kept_records
    elif [[ "${scenario}" == altered-instances ]]; then
        # shellcheck source=altered-instances-scenario.sh
        source "${script_dir}/altered-instances-scenario.sh"
        run_altered_instances
    elif [[ "${scenario}" == crowded-relays ]]; then
        # shellcheck source=crowded-relays-scenario.sh
        source "${script_dir}/crowded-relays-scenario.sh"
        run_crowded_relays
    elif [[ "${scenario}" == many-rows ]]; then
        # shellcheck source=many-rows-scenario.sh
        source "${script_dir}/many-rows-scenario.sh"
        run_many_rows
    elif [[ "${scenario}" == crowded-links ]]; then
        # shellcheck source=crowded-links-scenario.sh
        source "${script_dir}/crowded-links-scenario.sh"
        run_crowded_links
    elif [[ "${scenario}" == crowded-sender ]]; then
        # shellcheck source=crowded-sender-scenario.sh
        source "${script_dir}/crowded-sender-scenario.sh"
        run_crowded_sender
    elif [[ "${scenario}" == hostname-handover ]]; then
        # shellcheck source=hostname-handover-scenario.sh
        source "${script_dir}/hostname-handover-scenario.sh"
        run_hostname_handover
    elif [[ "${scenario}" == acknowledgements ]]; then
        # shellcheck source=acknowledgements-scenario.sh
        source "${script_dir}/acknowledgements-scenario.sh"
        run_acknowledgements
    elif [[ "${scenario}" == inferencer-errors ]]; then
        # shellcheck source=inferencer-errors-scenario.sh
        source "${script_dir}/inferencer-errors-scenario.sh"
        run_inferencer_errors
    elif [[ "${scenario}" == state-defaults ]]; then
        # shellcheck source=state-defaults-scenario.sh
        source "${script_dir}/state-defaults-scenario.sh"
        run_state_defaults
    elif [[ "${scenario}" == slow-replica ]]; then
        # shellcheck source=slow-replica-scenario.sh
        source "${script_dir}/slow-replica-scenario.sh"
        run_slow_replica
    elif [[ "${node_settings_scenario}" == true ]]; then
        # shellcheck source=node-settings-scenario.sh
        source "${script_dir}/node-settings-scenario.sh"
        run_node_settings
    elif [[ "${scenario}" == credential-renewal ]]; then
        # shellcheck source=credential-renewal-scenario.sh
        source "${script_dir}/credential-renewal-scenario.sh"
        run_credential_renewal
    elif [[ "${scenario}" == password-rotation ]]; then
        # shellcheck source=password-rotation-scenario.sh
        source "${script_dir}/password-rotation-scenario.sh"
        run_password_rotation
    elif [[ "${scenario}" == user-access ]]; then
        # shellcheck source=user-access-scenario.sh
        source "${script_dir}/user-access-scenario.sh"
        run_user_access
    elif [[ "${scenario}" == user-deletion ]]; then
        # shellcheck source=user-deletion-scenario.sh
        source "${script_dir}/user-deletion-scenario.sh"
        run_user_deletion
    elif [[ "${scenario}" == mixed-instability ]]; then
        # shellcheck source=mixed-scenario.sh
        source "${script_dir}/mixed-scenario.sh"
        run_mixed_instability
    else
        # shellcheck source=crash-scenario.sh
        source "${script_dir}/crash-scenario.sh"
        run_crash
    fi
else
phase "fixture generation and production"
jq -nc \
    --arg run_id "${run_id}" \
    --argjson count "${record_count}" \
    -f "${fixture_generator}" >"${artifact_dir}/fixtures/input.ndjson"
generated_count="$(wc -l <"${artifact_dir}/fixtures/input.ndjson")"
[[ "${generated_count}" -eq "${record_count}" ]] \
    || { printf 'fixture generated %s records, expected %s\n' "${generated_count}" "${record_count}" >&2; exit 1; }

producer_status=0
kcat -b broker:9092 -P -t chaos_input \
    <"${artifact_dir}/fixtures/input.ndjson" \
    >"${artifact_dir}/traffic/producer.stdout" \
    2>"${artifact_dir}/traffic/producer.stderr" || producer_status=$?
jq -n --argjson exit_code "${producer_status}" \
    '{exit_code: $exit_code, accepted_input_is_reconstructed_from_broker: true}' \
    >"${artifact_dir}/traffic/producer-result.json"

input_end="$(topic_end_offset chaos_input)"
[[ "${input_end}" =~ ^[0-9]+$ ]] \
    || { printf '%s\n' 'could not read the source topic final boundary' >&2; exit 1; }
((input_end > 0)) \
    || { printf '%s\n' 'producer left no accepted records in the source topic' >&2; exit 1; }
((input_end <= record_count)) \
    || { printf 'source topic contains %s records, fixture limit was %s\n' "${input_end}" "${record_count}" >&2; exit 1; }

kcat -q -b broker:9092 -C -t chaos_input -p 0 -o beginning -c "${input_end}" \
    >"${artifact_dir}/traffic/accepted-input.ndjson" \
    2>"${artifact_dir}/traffic/source-consumer.stderr"
accepted_count="$(wc -l <"${artifact_dir}/traffic/accepted-input.ndjson")"
[[ "${accepted_count}" -eq "${input_end}" ]] \
    || { printf 'accepted-input ledger has %s records, expected %s\n' "${accepted_count}" "${input_end}" >&2; exit 1; }
fi

if [[ "${scenario}" != baseline ]]; then
    phase "load pacing"
    record_load_pacing load chaos_input "${input_end}" "${load_interval_ms}"
fi

phase "offset and output boundaries"
if [[ "${backup_graph}" != true ]]; then
    wait_for "Nervix consumer offsets at source boundary ${input_end}" 120 \
        consumer_offsets_at_end "${input_end}"
    cp "${artifact_dir}/traffic/consumer-group.attempt.txt" \
        "${artifact_dir}/traffic/consumer-group-final.txt"
fi
output_wait_timed_out=false
if [[ "${scenario}" == *-crash || "${scenario}" == pause-resume || "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${backup_graph}" == true || "${recovery_scenario}" == true ]]; then
    output_wait_seconds=120
    if [[ "${scenario}" == degraded-links ]]; then
        output_wait_seconds="${drain_seconds}"
    fi
    if ! wait_for "output topic to contain at least ${input_end} records" "${output_wait_seconds}" \
        output_has_all_records "${input_end}"; then
        output_wait_timed_out=true
    fi
    # Preserve an exact ledger even when the emitter stayed short of the accepted boundary.
    output_minimum=0
else
    wait_for "output topic to contain at least ${input_end} records" 120 \
        output_has_all_records "${input_end}"
    output_minimum="${input_end}"
fi
if output_end="$(wait_for_stable_output "${output_minimum}")"; then
    :
else
    boundary_status=$?
    if boundary_category="$(jq -er '.category | select(. == "controller" or . == "observation")' \
        "${artifact_dir}/results/output-boundary.json")"; then
        failure_category="${boundary_category}"
    else
        # An incomplete boundary record is a controller reporting failure; the original status
        # remains the outcome even when its category could not be recorded.
        failure_category=controller
    fi
    exit "${boundary_status}"
fi
[[ "${output_end}" =~ ^[0-9]+$ ]] \
    || { printf '%s\n' 'could not determine the output topic final boundary' >&2; exit 1; }

if ((output_end > 0)); then
    kcat -q -b broker:9092 -C -t chaos_output -p 0 -o beginning -c "${output_end}" \
        >"${artifact_dir}/traffic/observed-output.ndjson" \
        2>"${artifact_dir}/traffic/output-consumer.stderr"
else
    : >"${artifact_dir}/traffic/observed-output.ndjson"
fi
observed_count="$(wc -l <"${artifact_dir}/traffic/observed-output.ndjson")"
[[ "${observed_count}" -eq "${output_end}" ]] \
    || { printf 'observed-output ledger has %s records, expected %s\n' "${observed_count}" "${output_end}" >&2; exit 1; }

phase "external ledger verification"
ledger_args=()
# A drained expiry faults no node and holds records only in its own domain, so its baseline path
# keeps a strict ledger.
# The graceful stop, stopped intake, stopped poll, alteration handover, key failures, correlator
# comparison, inferencer errors, state defaults, slow replica, window result, observed handoff, moved
# partition, moved rows, relay holds, traded keys, new keys, grown topic, backup moving keys,
# paused endpoint, stopped requests, stopped confirmations, Iceberg commit drop, Snowflake appends,
# full staging, crowded relays and crowded sender scenarios use their own domains, so their
# baseline paths keep a strict ledger. The node a Snowflake appends run restarts stops in order. A
# paused subscriber's node may run part of the baseline graph, but its pause ends well before the
# cluster would give the node up, so it repeats nothing either. The node-settings scenarios crash no
# node. Their graceful stops or parameter changes retain every accepted payload, so their ledger is
# strict too, as is a credential renewal's, which only retires connections.
# The kept connections, kept records, many rows, reset moving keys and crowded links scenarios use
# their own domains as well. The relocate-leader-loss scenario also uses its own domain, but it
# kills the leader under the baseline path in every round, so that path keeps the replay allowance
# of the node-killing scenarios.
if [[ "${scenario}" == *-crash || "${scenario}" == pause-resume || "${scenario}" == partition-recovery || "${scenario}" == degraded-links || "${backup_graph}" == true || "${recovery_scenario}" == true ]] \
    && [[ "${scenario}" != graceful-stop && "${scenario}" != stopped-intake \
        && "${scenario}" != stopped-poll && "${scenario}" != stopped-rate-limit \
        && "${scenario}" != drained-expiry \
        && "${scenario}" != alteration-handover && "${scenario}" != key-failures \
        && "${scenario}" != correlator-comparison && "${scenario}" != window-result && "${scenario}" != cbor-decimal \
        && "${scenario}" != inferencer-errors && "${scenario}" != state-defaults \
        && "${scenario}" != slow-replica && "${scenario}" != observed-handoff && "${scenario}" != relay-holds \
        && "${scenario}" != moved-partition && "${scenario}" != moved-rows && "${scenario}" != traded-keys \
        && "${scenario}" != new-keys && "${scenario}" != late-switch && "${scenario}" != failed-swap \
        && "${scenario}" != grown-topic && "${scenario}" != grown-topic-timers && "${scenario}" != second-growth && "${scenario}" != twice-grown-topic && "${scenario}" != grown-timers && "${scenario}" != restarted-partition \
        && "${scenario}" != paused-endpoint && "${scenario}" != stopped-requests \
        && "${scenario}" != stopped-confirmations && "${scenario}" != stopped-timers && "${scenario}" != stopped-retry && "${scenario}" != iceberg-commit-drop \
        && "${scenario}" != snowflake-appends && "${scenario}" != elasticsearch-rollover \
        && "${scenario}" != elasticsearch-rotation && "${scenario}" != bigquery-renewal \
        && "${scenario}" != paused-subscriber && "${scenario}" != full-staging \
        && "${scenario}" != kept-connections && "${scenario}" != kept-records && "${scenario}" != altered-instances \
        && "${scenario}" != crowded-relays \
        && "${scenario}" != many-rows && "${scenario}" != crowded-links \
        && "${scenario}" != reset-moving-keys \
        && "${scenario}" != crowded-sender && "${scenario}" != claimed-timers \
        && "${node_settings_scenario}" != true \
        && "${scenario}" != credential-renewal && "${scenario}" != password-rotation && "${scenario}" != user-access && "${scenario}" != user-deletion ]]; then
    ledger_args+=(--allow-replay-duplicates)
fi
# A live parameter change also takes the strict verdict of the baseline path, with the counters and
# error events of its window as inputs, and records every symptom as a finding first.
if [[ "${scenario}" == parameter-live ]]; then
    parameter_live_delivery_verdict
fi
# So does a credential renewal, whose verdict, and the symptoms it names, join the strict verdict's.
if [[ "${scenario}" == credential-renewal ]]; then
    credential_renewal_delivery_verdict
fi
"${script_dir}/verify-ledger.sh" \
    "${artifact_dir}/traffic/accepted-input.ndjson" \
    "${artifact_dir}/traffic/observed-output.ndjson" \
    "${artifact_dir}/results/ledger.json" "${ledger_args[@]}" \
    >"${artifact_dir}/results/ledger.txt"
if [[ "${output_wait_timed_out}" == true ]]; then
    printf 'emitter output exceeded the %s-second accepted-input boundary\n' "${output_wait_seconds:-120}" >&2
    exit 124
fi

phase "public diagnostics"
cli_command 'SHOW CLUSTER STATUS;' >"${artifact_dir}/public/cluster-status-final.txt" 2>&1
domain_cli_command 'DESCRIBE INGESTOR chaos_ingestor;' \
    >"${artifact_dir}/public/describe-ingestor-final.txt" 2>&1
domain_cli_command 'DESCRIBE RELAY chaos_records;' \
    >"${artifact_dir}/public/describe-relay-final.txt" 2>&1
domain_cli_command 'DESCRIBE EMITTER chaos_emitter;' \
    >"${artifact_dir}/public/describe-emitter-final.txt" 2>&1
if [[ "${scenario}" == "baseline" ]]; then
    wait_for "public traffic metrics for every path owner" 45 traffic_metrics_ready
    assert_metric_total "${artifact_dir}/public/metrics-nervix-1.txt" "${input_end}" \
        'direction="sent"' 'physical_node_id="node-1"' 'relay="chaos_records"' \
        'target="chaos_ingestor"'
    if ((node_count >= 3)); then
        assert_metric_total "${artifact_dir}/public/metrics-nervix-2.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-2"' 'relay="chaos_records"' \
            'target="chaos_records"' 'target_kind="RELAY"'
        assert_metric_total "${artifact_dir}/public/metrics-nervix-3.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-3"' 'relay="chaos_records"' \
            'target="chaos_emitter"' 'target_kind="EMITTER"'
    else
        assert_metric_total "${artifact_dir}/public/metrics-nervix-1.txt" "${input_end}" \
            'direction="received"' 'physical_node_id="node-1"' 'relay="chaos_records"' \
            'target="chaos_emitter"' 'target_kind="EMITTER"'
    fi
fi

if [[ "${scenario}" == "baseline" ]]; then
    remote_path_tmp="$(mktemp "${artifact_dir}/results/.remote-path.XXXXXX")"
    jq \
        --argjson records "${input_end}" \
        --arg source_metrics "public/metrics-nervix-1.txt" \
        --arg relay_metrics "public/metrics-nervix-$( ((node_count >= 3)) && printf 2 || printf 1 ).txt" \
        --arg emitter_metrics "public/metrics-nervix-$( ((node_count >= 3)) && printf 3 || printf 1 ).txt" \
        '.traffic_records = $records
         | .traffic_evidence = [$source_metrics, $relay_metrics, $emitter_metrics]' \
        "${artifact_dir}/results/remote-path.json" >"${remote_path_tmp}"
    mv "${remote_path_tmp}" "${artifact_dir}/results/remote-path.json"
fi
if [[ "${backup_graph}" != true ]]; then
    broker_admin /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server broker:9092 --group chaos_baseline --describe \
        >"${artifact_dir}/public/consumer-group-final.txt"
fi

tool_images_json="$(jq -c '.tool_images' "${artifact_dir}/manifest.json")"
if [[ "${scenario}" == "baseline" ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg image_id "${image_id}" \
        --arg image_digest "${image_digest}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson nodes "${node_count}" \
        --argjson generated_records "${record_count}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --argjson producer_exit_code "${producer_status}" \
        --argjson remote_path "$( ((node_count >= 3)) && printf true || printf false )" \
        '{
          verdict: "pass",
          run_id: $run_id,
          image_id: $image_id,
          image_digest: $image_digest,
          tool_images: $tool_images,
          topology_nodes: $nodes,
          generated_records: $generated_records,
          accepted_source_records: $accepted_records,
          observed_output_records: $observed_records,
          producer_exit_code: $producer_exit_code,
          producer_outcome_was_ambiguous: ($producer_exit_code != 0),
          source_offsets_committed: true,
          remote_path_proven: $remote_path,
          ledger: "results/ledger.json",
          placement: "results/remote-path.json"
        }' >"${artifact_dir}/results/baseline.json"
elif [[ "${scenario}" == backup ]]; then
    jq -n \
        --arg run_id "${run_id}" --arg image_id "${image_id}" \
        --argjson nodes "${node_count}" \
        --argjson accepted_records "${input_end}" --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/backup-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        '{verdict:"pass",run_id:$run_id,image_id:$image_id,topology_nodes:$nodes,
          accepted_source_records:$accepted_records,observed_output_records:$observed_records,
          replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,
          ledger:"results/ledger.json",remote_path:"results/remote-path.json",
          backup:"backup/domain.nvxb",progress:$progress[0]}' \
        >"${artifact_dir}/results/backup.json"
elif [[ "${scenario}" == backup-cycles ]]; then
    jq -n \
        --arg run_id "${run_id}" --arg image_id "${image_id}" \
        --argjson nodes "${node_count}" \
        --argjson accepted_records "${input_end}" --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/backup-cycles-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        '{verdict:"pass",run_id:$run_id,image_id:$image_id,topology_nodes:$nodes,
          accepted_source_records:$accepted_records,observed_output_records:$observed_records,
          replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,
          ledger:"results/ledger.json",remote_path:"results/remote-path.json",
          progress:$progress[0]}' \
        >"${artifact_dir}/results/backup-cycles.json"
elif [[ "${scenario}" == "rolling-restart" ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson nodes "${node_count}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/rolling-progress.json" \
        '{verdict:"pass",run_id:$run_id,image_id:$image_id,tool_images:$tool_images,topology_nodes:$nodes,accepted_source_records:$accepted_records,observed_output_records:$observed_records,source_offsets_committed:true,ledger:"results/ledger.json",remote_path:"results/remote-path.json",progress:$progress[0]}' \
        >"${artifact_dir}/results/rolling-restart.json"
elif [[ "${scenario}" == "pause-resume" ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/pause-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        '{verdict:"pass",run_id:$run_id,image_id:$image_id,tool_images:$tool_images,topology_nodes:3,accepted_source_records:$accepted_records,observed_output_records:$observed_records,replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,ledger:"results/ledger.json",remote_path:"results/remote-path.json",progress:$progress[0]}' \
        >"${artifact_dir}/results/pause-resume.json"
elif [[ "${scenario}" == "partition-recovery" ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --arg case "${partition_case}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/partition-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        --slurpfile findings <(cat "${artifact_dir}/results/partition-findings.ndjson" 2>/dev/null || true) \
        '{verdict:(if ($findings | length) == 0 then "pass" else "fail" end),run_id:$run_id,image_id:$image_id,tool_images:$tool_images,case:$case,topology_nodes:3,accepted_source_records:$accepted_records,observed_output_records:$observed_records,replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,ledger:"results/ledger.json",remote_path:"results/remote-path.json",findings:$findings,progress:$progress[0]}' \
        >"${artifact_dir}/results/partition-recovery.json"
    if [[ "$(jq -r '.verdict' "${artifact_dir}/results/partition-recovery.json")" != pass ]]; then
        failure_category=product
        current_phase="partition product findings"
        printf 'partition-recovery recorded %d product finding(s):\n' \
            "$(jq '.findings | length' "${artifact_dir}/results/partition-recovery.json")" >&2
        jq -r '.findings[] | "- \(.case): \(.message)"' "${artifact_dir}/results/partition-recovery.json" >&2
        exit 1
    fi
elif [[ "${scenario}" == mixed-instability ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile manifest "${artifact_dir}/manifest.json" \
        --slurpfile trace "${artifact_dir}/results/mixed-trace.json" \
        --slurpfile resources "${artifact_dir}/results/mixed-resources.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        --slurpfile findings "${artifact_dir}/results/recovery-findings.ndjson" \
        '{verdict: (if $trace[0].verdict != "complete" or $resources[0].verdict == "gapped" then "incomplete"
                    elif ($findings | length) > 0 then "fail" else "pass" end),
          run_id: $run_id, image_id: $image_id, tool_images: $tool_images,
          seed: $manifest[0].mixed.seed, policy: $manifest[0].mixed.policy,
          plan: $manifest[0].mixed.plan, replay_of: $manifest[0].replay_of, topology_nodes: 3,
          coverage: $trace[0].coverage, action_trace: $trace[0].verdict, resources: $resources[0].verdict,
          accepted_source_records: $accepted_records, observed_output_records: $observed_records,
          replay_duplicates: $ledger[0].duplicate_records, source_offsets_committed: true,
          ledger: "results/ledger.json", remote_path: "results/remote-path.json", findings: $findings,
          progress: "results/mixed-instability-progress.json"}' \
        >"${artifact_dir}/results/mixed-instability.json"
    case "$(jq -r '.verdict' "${artifact_dir}/results/mixed-instability.json")" in
        incomplete)
            failure_category=controller
            current_phase='mixed-instability evidence'
            printf 'mixed-instability evidence is incomplete: action trace %s, resource sampling %s; see results/mixed-trace.json and results/mixed-resources.json\n' \
                "$(jq -r '.action_trace' "${artifact_dir}/results/mixed-instability.json")" \
                "$(jq -r '.resources' "${artifact_dir}/results/mixed-instability.json")" >&2
            exit 1
            ;;
        fail)
            failure_category=product
            current_phase='mixed-instability product findings'
            printf 'mixed-instability recorded %d product finding(s):\n' \
                "$(jq '.findings | length' "${artifact_dir}/results/mixed-instability.json")" >&2
            jq -r '.findings[] | "- \(.phase): \(.message)"' "${artifact_dir}/results/mixed-instability.json" >&2
            exit 1
            ;;
    esac
elif [[ "${recovery_scenario}" == true ]]; then
    jq -n \
        --arg run_id "${run_id}" \
        --arg scenario "${scenario}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson nodes "${node_count}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/${scenario}-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        --slurpfile findings "${artifact_dir}/results/recovery-findings.ndjson" \
        '{verdict:(if ($findings | length) == 0 then "pass" else "fail" end),run_id:$run_id,
          scenario:$scenario,image_id:$image_id,tool_images:$tool_images,topology_nodes:$nodes,
          accepted_source_records:$accepted_records,observed_output_records:$observed_records,
          replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,
          ledger:"results/ledger.json",remote_path:"results/remote-path.json",findings:$findings,
          progress:$progress[0]}' \
        >"${artifact_dir}/results/${scenario}.json"
    if [[ "$(jq -r '.verdict' "${artifact_dir}/results/${scenario}.json")" != pass ]]; then
        failure_category=product
        current_phase="${scenario} product findings"
        printf '%s recorded %d product finding(s):\n' "${scenario}" \
            "$(jq '.findings | length' "${artifact_dir}/results/${scenario}.json")" >&2
        jq -r '.findings[] | "- \(.phase): \(.message)"' "${artifact_dir}/results/${scenario}.json" >&2
        exit 1
    fi
elif [[ "${scenario}" == "degraded-links" ]]; then
    jq -n \
        --arg run_id "${run_id}" --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --arg profile "${degradation_profile}" \
        --argjson accepted_records "${input_end}" --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/degraded-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        --slurpfile findings <(cat "${artifact_dir}/degraded/findings.ndjson" 2>/dev/null || true) \
        '{verdict:(if ($findings|length)==0 then "pass" else "fail" end),run_id:$run_id,
          image_id:$image_id,tool_images:$tool_images,
          profile:$profile,topology_nodes:3,accepted_source_records:$accepted_records,
          observed_output_records:$observed_records,replay_duplicates:$ledger[0].duplicate_records,
          source_offsets_committed:true,ledger:"results/ledger.json",progress:$progress[0],findings:$findings}' \
        >"${artifact_dir}/results/degraded-links.json"
    if [[ "$(jq -r '.verdict' "${artifact_dir}/results/degraded-links.json")" != pass ]]; then
        failure_category=product
        current_phase='degraded-links threshold findings'
        jq -r '.findings[] | "\(.profile) \(.stage) \(.metric): \(.observed) > \(.limit) at \(.at_ms)"' \
            "${artifact_dir}/results/degraded-links.json" >&2
        exit 1
    fi
else
    jq -n \
        --arg run_id "${run_id}" \
        --arg scenario "${scenario}" \
        --arg image_id "${image_id}" \
        --argjson tool_images "${tool_images_json}" \
        --argjson nodes "${node_count}" \
        --argjson accepted_records "${input_end}" \
        --argjson observed_records "${output_end}" \
        --slurpfile progress "${artifact_dir}/results/crash-progress.json" \
        --slurpfile ledger "${artifact_dir}/results/ledger.json" \
        '{verdict:"pass",run_id:$run_id,scenario:$scenario,image_id:$image_id,tool_images:$tool_images,topology_nodes:$nodes,accepted_source_records:$accepted_records,observed_output_records:$observed_records,replay_duplicates:$ledger[0].duplicate_records,source_offsets_committed:true,ledger:"results/ledger.json",remote_path:"results/remote-path.json",progress:$progress[0]}' \
        >"${artifact_dir}/results/crash.json"
fi

# A run whose other verdicts passed still fails when a load has no passing pacing verdict: every
# timing the run reports was then measured under a load other than the declared one.
if ((${#load_pacing_failures[@]} > 0)); then
    failure_category=controller
    current_phase='load pacing'
    for unpaced_load in "${load_pacing_failures[@]}"; do
        printf 'controller failure: %s was not verified to keep its records an interval apart; see results/%s-pacing.json\n' \
            "${unpaced_load}" "${unpaced_load}" >&2
    done
    exit 1
fi

current_phase="complete"
