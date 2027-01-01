#!/usr/bin/env bash
set -euo pipefail

# Decides the verdicts of the restart and recovery scenarios from the public evidence their runs
# record: consensus metrics and status, Kafka consumer-group members, node metrics and listener
# probes, node log lines, and Docker start events. Every mode writes its verdict to --output and
# exits 1 when the evidence contradicts the product contract it checks.

usage() {
    cat >&2 <<'EOF'
usage:
  verify-recovery-evidence.sh snapshot-catch-up --evidence FILE --output FILE
  verify-recovery-evidence.sh pre-admission --samples FILE --address ADDRESS --isolated-at-ms MS
      --min-window-ms N --max-gap-ms N --output FILE
  verify-recovery-evidence.sh admission --log FILE --not-before-ns NS [--pre-admission FILE]
      --output FILE
  verify-recovery-evidence.sh early-reaffirmation --samples FILE --prior-group FILE --address ADDRESS
      --log FILE --not-before-ns NS --clock-log FILE --caught-up-index N --output FILE
  verify-recovery-evidence.sh ownership --before FILE --after FILE --samples FILE --output FILE
  verify-recovery-evidence.sh registry-reads --reads FILE --expected-reads N --expected-cut VALUE
      --log FILE --output FILE

snapshot-catch-up requires every survivor to have purged its log past the stopped follower's
last possible index before the follower restarted, the restarted follower to hold a snapshot
that covers that purged suffix, its applied index to reach the leader's restart boundary, and the
survivors to have answered snapshot transfer requests during the catch-up.

pre-admission requires every sample of a restarted node cut off from consensus to show all of its
public listeners answering, no Kafka consumer-group member at its address, no graph message on
its metrics, no applied entry past its first sample, and no runtime admission in its log. The
samples must run from --isolated-at-ms, when the isolation was verified, until at least
--min-window-ms later, with no gap longer than --max-gap-ms.

admission requires a runtime admission log with a committed index no earlier than --not-before-ns.
With --pre-admission, the observations must show that the node stayed inert through the isolation
and that the observations ended by the start of healing. Without observations, a preceding
catch-up warning proves the wait. Any logged catch-up warning must precede admission. The first
admission read can wait for the link to return and succeed without a warning.

ownership compares the owners before and after a whole-cluster restart with the verdicts the nodes
reported: an owner may lose its work only if a status sample reports its run recorded lost.

registry-reads judges the reads of graph definitions sent to a returning node, --expected-reads of
them in each phase. A read sent while the node was isolated must answer no graph definition before
the node's runtime admission: it is refused with the wait the node is in, or it answers after the
admission with the `registry_cut` label --expected-cut, the label the majority wrote while the node
was down. A read sent after the admission must answer with that label. The node's log must show no
load of locally stored Models and a publication of the registry view of an admitted revision after
its runtime admission.
EOF
}

fail_usage() {
    printf '%s\n' "$*" >&2
    usage
    exit 2
}

require_file() {
    [[ -s "$1" ]] || fail_usage "required evidence is missing or empty: $1"
}

# Writes the verdict document and turns its verdict into the exit status.
finish_verdict() {
    local output="$1"
    local description="$2"
    if [[ "$(jq -r '.verdict' "${output}")" != pass ]]; then
        printf '%s failed: %s\n' "${description}" "$(jq -c '.failures' "${output}")" >&2
        exit 1
    fi
}

snapshot_catch_up() {
    local evidence="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --evidence | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --evidence) evidence="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown snapshot-catch-up argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    require_file "${evidence}"
    jq -e '
        (.follower_log_bound | type == "number")
        and (.restart.leader_applied_index | type == "number")
        and (.restart.survivors | type == "array" and length > 0)
        and (.caught_up.survivors | type == "array" and length > 0)
        and (.caught_up.follower | type == "object")
    ' "${evidence}" >/dev/null 2>&1 \
        || fail_usage "snapshot catch-up evidence does not match its contract: ${evidence}"
    jq '
        .follower_log_bound as $bound
        | ([.restart.survivors[].purged_index] | min) as $purged
        | ([.restart.survivors[].snapshot_requests] | add) as $requests_before
        | ([.caught_up.survivors[].snapshot_requests] | add) as $requests_after
        | {
            log_suffix_purged: all(.restart.survivors[]; .purged_index > $bound),
            snapshot_installed: (.caught_up.follower.snapshot_index > $bound
                                 and .caught_up.follower.snapshot_index >= $purged),
            caught_up: (.caught_up.follower.last_applied >= .restart.leader_applied_index),
            transfer_observed: ($requests_after > $requests_before)
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            follower: .follower,
            follower_log_bound: $bound,
            survivors_purged_at_restart: $purged,
            leader_applied_index_at_restart: .restart.leader_applied_index,
            follower_snapshot_index: .caught_up.follower.snapshot_index,
            follower_last_applied: .caught_up.follower.last_applied,
            snapshot_requests_answered: ($requests_after - $requests_before),
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' "${evidence}" >"${output}"
    finish_verdict "${output}" 'snapshot catch-up'
}

pre_admission() {
    local samples="" address="" isolated_at_ms="" min_window_ms="" max_gap_ms="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --samples | --address | --isolated-at-ms | --min-window-ms | --max-gap-ms | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --samples) samples="$2" ;;
                    --address) address="$2" ;;
                    --isolated-at-ms) isolated_at_ms="$2" ;;
                    --min-window-ms) min_window_ms="$2" ;;
                    --max-gap-ms) max_gap_ms="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown pre-admission argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    [[ "${address}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail_usage "invalid node address: ${address}"
    [[ "${isolated_at_ms}" =~ ^[0-9]+$ ]] || fail_usage '--isolated-at-ms must be a millisecond Unix time'
    [[ "${min_window_ms}" =~ ^[0-9]+$ ]] || fail_usage '--min-window-ms must be a millisecond count'
    [[ "${max_gap_ms}" =~ ^[0-9]+$ ]] || fail_usage '--max-gap-ms must be a millisecond count'
    require_file "${samples}"
    jq -s -e '
        length > 0
        and all(.[]; (.at_ms | type == "number")
            and (.listeners | type == "object")
            and (.members | type == "array")
            and (.graph_messages | type == "number")
            and (.admitted_logged | type == "boolean")
            and (.last_applied | type == "number"))
    ' "${samples}" >/dev/null 2>&1 \
        || fail_usage "pre-admission samples do not match their contract: ${samples}"
    jq -s \
        --arg address "${address}" \
        --argjson isolated_at_ms "${isolated_at_ms}" \
        --argjson min_window_ms "${min_window_ms}" \
        --argjson max_gap_ms "${max_gap_ms}" '
        sort_by(.at_ms) as $samples
        | ($samples[-1].at_ms - $isolated_at_ms) as $window_ms
        | ([$isolated_at_ms] + [$samples[].at_ms]) as $times
        | ([range(1; $times | length) | $times[.] - $times[. - 1]] | max) as $longest_gap_ms
        | ($samples[0].last_applied) as $applied_boundary
        | {
            window_covered: ($samples[0].at_ms >= $isolated_at_ms and $window_ms >= $min_window_ms),
            observation_continuous: ($longest_gap_ms <= $max_gap_ms),
            listeners_answered: all($samples[]; .listeners | all(.[]; . == true)),
            no_consumer_membership: all($samples[]; all(.members[]; .address != $address)),
            no_graph_output: all($samples[]; .graph_messages == 0),
            applied_frozen: all($samples[]; .last_applied <= $applied_boundary),
            not_admitted: all($samples[]; .admitted_logged | not)
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            address: $address,
            samples: ($samples | length),
            isolated_at_ms: $isolated_at_ms,
            window_ms: $window_ms,
            minimum_window_ms: $min_window_ms,
            longest_gap_ms: $longest_gap_ms,
            maximum_gap_ms: $max_gap_ms,
            applied_boundary: $applied_boundary,
            readyz: ([$samples[].readyz] | unique),
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' "${samples}" >"${output}"
    finish_verdict "${output}" 'pre-admission observation'
}

# Prints the Unix nanosecond time of the first log line containing TEXT, or nothing.
first_log_ns() {
    local log="$1"
    local text="$2"
    local line
    line="$(grep -F -m 1 -- "${text}" "${log}" || true)"
    [[ -n "${line}" ]] || return 0
    date -d "${line%% *}" +%s%N
}

admission() {
    local log="" not_before_ns="" pre_admission="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --log | --not-before-ns | --pre-admission | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --log) log="$2" ;;
                    --not-before-ns) not_before_ns="$2" ;;
                    --pre-admission) pre_admission="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown admission argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    [[ "${not_before_ns}" =~ ^[0-9]+$ ]] || fail_usage '--not-before-ns must be a nanosecond Unix time'
    require_file "${log}"
    local observation=null
    if [[ -n "${pre_admission}" ]]; then
        require_file "${pre_admission}"
        observation="$(jq -ce 'select(
            (.verdict | type == "string") and (.checks | type == "object")
            and (.isolated_at_ms | type == "number") and (.window_ms | type == "number")
        )' "${pre_admission}")" || fail_usage "the pre-admission verdict does not match its contract: ${pre_admission}"
    fi
    local waiting_ns admitted_ns committed_index
    waiting_ns="$(first_log_ns "${log}" 'runtime execution is waiting for linearizable consensus catch-up')"
    admitted_ns="$(first_log_ns "${log}" 'runtime execution admitted after linearizable consensus catch-up')"
    committed_index="$(grep -F -m 1 'runtime execution admitted after linearizable consensus catch-up' "${log}" \
        | sed -n 's/.*committed_log_index=\([0-9][0-9]*\).*/\1/p' || true)"
    jq -n \
        --argjson observation "${observation}" \
        --argjson not_before "${not_before_ns}" \
        --argjson waiting "${waiting_ns:-null}" \
        --argjson admitted "${admitted_ns:-null}" \
        --argjson committed "${committed_index:-null}" '
        ($waiting != null and ($admitted == null or $waiting <= $admitted)) as $warned
        | ($observation.verdict == "pass"
            and ($observation.isolated_at_ms + $observation.window_ms) * 1000000 <= $not_before) as $observed_inert
        | {
            waited_for_catch_up: ($warned or $observed_inert),
            inert_before_healing: ($observation == null or $observed_inert),
            warning_precedes_admission: ($waiting == null or $warned),
            admitted: ($admitted != null),
            admitted_after_boundary: ($admitted != null and $admitted >= $not_before),
            admission_reports_committed_index: ($admitted == null or $committed != null)
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            not_before_ns: $not_before,
            waiting_logged_ns: $waiting,
            waiting_evidence: (if $warned then "warning"
                               elif $observed_inert then "inert through the isolation"
                               else null end),
            pre_admission_verdict: $observation.verdict,
            admitted_logged_ns: $admitted,
            admitted_after_boundary_ms: (if $admitted == null then null
                                         else (($admitted - $not_before) / 1000000 | floor) end),
            committed_log_index: $committed,
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' >"${output}"
    finish_verdict "${output}" 'startup admission'
}

registry_reads() {
    local reads="" expected_reads="" expected_cut="" log="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --reads | --expected-reads | --expected-cut | --log | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --reads) reads="$2" ;;
                    --expected-reads) expected_reads="$2" ;;
                    --expected-cut) expected_cut="$2" ;;
                    --log) log="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown registry-reads argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    [[ "${expected_reads}" =~ ^[1-9][0-9]*$ ]] || fail_usage '--expected-reads must be a positive count'
    [[ "${expected_cut}" =~ ^[a-z]+$ ]] || fail_usage '--expected-cut must be a lowercase label value'
    require_file "${log}"
    [[ -e "${reads}" ]] || fail_usage "required evidence is missing: ${reads}"
    jq -s -e '
        all(.[]; (.label | type == "string")
            and (.phase == "isolated" or .phase == "admitted")
            and (.started_ms | type == "number")
            and (.ended_ms | type == "number")
            and (.answered | type == "boolean")
            and (.cut == null or (.cut | type == "string"))
            and (.refusal == null or (.refusal | type == "string")))
    ' "${reads}" >/dev/null 2>&1 \
        || fail_usage "registry reads do not match their contract: ${reads}"
    local admitted_ns published_ns local_models_ns
    admitted_ns="$(first_log_ns "${log}" 'runtime execution admitted after linearizable consensus catch-up')"
    published_ns="$(first_log_ns "${log}" 'published the registry view of an admitted revision')"
    local_models_ns="$(first_log_ns "${log}" 'loaded persisted models from storage')"
    jq -s \
        --argjson expected "${expected_reads}" \
        --arg cut "${expected_cut}" \
        --argjson admitted "${admitted_ns:-null}" \
        --argjson published "${published_ns:-null}" \
        --argjson local_models "${local_models_ns:-null}" '
        # A node that has not caught up says which wait it is in rather than answering.
        def explains_wait:
            . != null
            and test("waiting for a live cluster parameter publication|catching up with its live cluster parameter publication|completing initialization with its live cluster parameters");
        def ended_after_admission: $admitted != null and .ended_ms * 1000000 >= $admitted;
        sort_by(.phase, .label) as $reads
        | [$reads[] | select(.phase == "isolated")] as $isolated
        | [$reads[] | select(.phase == "admitted")] as $current
        | {
            every_read_recorded: (($isolated | length) == $expected and ($current | length) == $expected),
            no_graph_answer_before_admission: all($isolated[];
                ((.answered | not) and (.refusal | explains_wait))
                or (.answered and ended_after_admission and .cut == $cut)),
            current_answers_after_admission: all($current[];
                .answered and ended_after_admission and .cut == $cut),
            no_local_models_loaded: ($local_models == null),
            view_published_after_admission: ($admitted != null and $published != null
                                             and $published >= $admitted)
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            expected_cut: $cut,
            reads: [$reads[] | {label, phase, answered, cut, refusal,
                                waited_ms: (.ended_ms - .started_ms),
                                ended_after_admission_ms: (if $admitted == null then null
                                    else ((.ended_ms * 1000000 - $admitted) / 1000000 | floor) end)}],
            admitted_logged_ns: $admitted,
            view_published_ns: $published,
            local_models_loaded_ns: $local_models,
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' "${reads}" >"${output}"
    finish_verdict "${output}" 'registry reads around admission'
}

ownership() {
    local before="" after="" samples="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --before | --after | --samples | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --before) before="$2" ;;
                    --after) after="$2" ;;
                    --samples) samples="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown ownership argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    require_file "${before}"
    require_file "${after}"
    [[ -f "${samples}" ]] || fail_usage "status samples are missing: ${samples}"
    jq -e '(.owners | type == "object" and length > 0) and (.voters | type == "array" and length > 0)' \
        "${before}" >/dev/null 2>&1 || fail_usage "owners before the restart do not match their contract: ${before}"
    jq -e '(.owners | type == "object" and length > 0) and (.live_voters | type == "array")' \
        "${after}" >/dev/null 2>&1 || fail_usage "owners after the restart do not match their contract: ${after}"
    jq -n \
        --slurpfile before "${before}" \
        --slurpfile after "${after}" \
        --slurpfile samples "${samples}" '
        $before[0] as $before
        | $after[0] as $after
        | [$samples[] | select(.answered)] as $answered
        | ([$answered[] | select(.state == "Leader") | .node] | unique) as $leaders
        | ([$answered[] | . as $sample | .lost[] | {node: ., at_ns: $sample.at_ns}]
            | group_by(.node)
            | map({key: .[0].node, value: (map(.at_ns) | min)})
            | from_entries) as $recorded_lost
        | ([$before.owners | to_entries[]
            | select($after.owners[.key] != .value)
            | {entity: .key, from: .value, to: $after.owners[.key],
               first_reported_lost_ns: $recorded_lost[.value]}]) as $moved
        | ([$after.owners | to_entries[] | .value as $owner
            | select(($after.live_voters | index($owner)) == null)
            | {entity: .key, owner: $owner}]) as $unavailable_owners
        | {
            owners_on_live_voters: (($unavailable_owners | length) == 0),
            owners_kept_unless_recorded_lost: all($moved[]; .first_reported_lost_ns != null)
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            contract: (if ($recorded_lost | length) == 0 then "owners keep their work" else "failover of lost runs permitted" end),
            leaders_observed: $leaders,
            recorded_lost_ns: $recorded_lost,
            owners_before: $before.owners,
            owners_after: $after.owners,
            moved: $moved,
            owners_on_unavailable_nodes: $unavailable_owners,
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' >"${output}"
    finish_verdict "${output}" 'whole-cluster restart ownership'
}

early_reaffirmation() {
    local samples="" prior_group="" address="" log="" not_before_ns="" clock_log="" caught_up_index="" output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --samples | --prior-group | --address | --log | --not-before-ns | --clock-log | --caught-up-index | --output)
                [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
                case "$1" in
                    --samples) samples="$2" ;;
                    --prior-group) prior_group="$2" ;;
                    --address) address="$2" ;;
                    --log) log="$2" ;;
                    --not-before-ns) not_before_ns="$2" ;;
                    --clock-log) clock_log="$2" ;;
                    --caught-up-index) caught_up_index="$2" ;;
                    --output) output="$2" ;;
                esac
                shift 2
                ;;
            *) fail_usage "unknown early-reaffirmation argument: $1" ;;
        esac
    done
    [[ -n "${output}" ]] || fail_usage '--output is required'
    [[ "${address}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail_usage "invalid node address: ${address}"
    [[ "${not_before_ns}" =~ ^[0-9]+$ ]] || fail_usage '--not-before-ns must be a nanosecond Unix time'
    [[ "${caught_up_index}" =~ ^[0-9]+$ ]] || fail_usage '--caught-up-index must be an integer'
    require_file "${samples}"
    require_file "${prior_group}"
    require_file "${log}"
    [[ -f "${clock_log}" ]] || fail_usage "clock observer log is missing: ${clock_log}"
    jq -e '(.members | type == "array")' "${prior_group}" >/dev/null 2>&1 \
        || fail_usage "prior consumer group snapshot does not match its contract: ${prior_group}"
    jq -s -e '
        length > 0
        and all(.[]; (.at_ms | type == "number")
            and (.listeners | type == "object")
            and (.members | type == "array")
            and (.graph_messages | type == "number")
            and (.emitter_messages | type == "number")
            and (.admitted_logged | type == "boolean")
            and (.scheduler_decision_logged | type == "boolean")
            and (.last_applied | type == "number"))
    ' "${samples}" >/dev/null 2>&1 \
        || fail_usage "early-reaffirmation samples do not match their contract: ${samples}"

    local admitted_ns request_index decision_index admission_gen
    admitted_ns="$(first_log_ns "${log}" 'runtime execution admitted after linearizable consensus catch-up')"
    request_index="$(grep -F -m 1 'runtime execution admitted after linearizable consensus catch-up' "${log}" \
        | sed -n 's/.*request_log_index=\([0-9][0-9]*\).*/\1/p' || true)"
    decision_index="$(grep -F -m 1 'runtime execution admitted after linearizable consensus catch-up' "${log}" \
        | sed -n 's/.*scheduler_decision_log_index=\([0-9][0-9]*\).*/\1/p' || true)"
    admission_gen="$(grep -F -m 1 'runtime execution admitted after linearizable consensus catch-up' "${log}" \
        | sed -n 's/.*admission_generation=\([0-9][0-9]*\).*/\1/p' || true)"
    local first_clock_tick_ns
    first_clock_tick_ns="$(awk -v start="${not_before_ns}" '$1 >= start && index($0, "] tick: generation ") { print $1; exit }' "${clock_log}" || true)"

    jq -s \
        --slurpfile prior "${prior_group}" \
        --arg address "${address}" \
        --argjson not_before "${not_before_ns}" \
        --argjson caught_up_index "${caught_up_index}" \
        --argjson admitted "${admitted_ns:-null}" \
        --argjson request_index "${request_index:-null}" \
        --argjson decision_index "${decision_index:-null}" \
        --argjson admission_gen "${admission_gen:-null}" \
        --argjson first_clock_tick "${first_clock_tick_ns:-null}" '
        sort_by(.at_ms) as $samples
        | [$prior[0].members[] | select(.address == $address) | .consumer] as $prior_consumers
        | [$samples[] | select(.scheduler_decision_logged | not)] as $before_decision
        | [$before_decision[] | select(.last_applied >= $caught_up_index)] as $caught_up_waiting
        | {
            admitted_with_scheduler_decision: (
                $admitted != null
                and $admitted >= $not_before
                and $request_index != null
                and $decision_index != null
                and $decision_index > $request_index
                and $admission_gen != null
                and $admission_gen >= 1
            ),
            observed_caught_up_before_decision: (($caught_up_waiting | length) > 0),
            never_admitted_without_decision: all($before_decision[]; .admitted_logged | not),
            zero_intake_before_decision: all($before_decision[]; .graph_messages == 0),
            zero_output_before_decision: all($before_decision[]; .emitter_messages == 0),
            no_kafka_membership_before_decision: all($before_decision[];
                all(.members[]; .address != $address or (.consumer as $c | ($prior_consumers | index($c)) != null))
            ),
            no_clock_publication_before_decision: (
                $decision_index != null
                and $admitted != null
                and ($first_clock_tick == null or $first_clock_tick >= $admitted)
            ),
            clock_published_after_decision: (
                $decision_index != null
                and $admitted != null
                and $first_clock_tick != null
                and $first_clock_tick >= $admitted
            )
          } as $checks
        | {
            verdict: (if all($checks[]; .) then "pass" else "fail" end),
            address: $address,
            prior_consumers: $prior_consumers,
            samples: ($samples | length),
            samples_before_decision: ($before_decision | length),
            caught_up_samples_before_decision: ($caught_up_waiting | length),
            caught_up_index: $caught_up_index,
            not_before_ns: $not_before,
            admitted_logged_ns: $admitted,
            request_log_index: $request_index,
            scheduler_decision_log_index: $decision_index,
            admission_generation: $admission_gen,
            first_clock_tick_ns: $first_clock_tick,
            checks: $checks,
            failures: [$checks | to_entries[] | select(.value | not) | .key]
          }
    ' "${samples}" >"${output}"
    finish_verdict "${output}" 'early same-name restart reaffirmation'
}

mode="${1:-}"
[[ -n "${mode}" ]] || { usage; exit 2; }
shift
case "${mode}" in
    snapshot-catch-up) snapshot_catch_up "$@" ;;
    pre-admission) pre_admission "$@" ;;
    admission) admission "$@" ;;
    early-reaffirmation) early_reaffirmation "$@" ;;
    ownership) ownership "$@" ;;
    registry-reads) registry_reads "$@" ;;
    -h | --help) usage ;;
    *) fail_usage "unknown verify-recovery-evidence mode: ${mode}" ;;
esac
