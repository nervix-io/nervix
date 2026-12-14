#!/usr/bin/env bash
set -euo pipefail

# Decides the repartition scenario's verdicts on its parametrizer's partition transition and on the
# forced recovery of every unit its fault moved, from public transcripts only: `SHOW CLUSTER STATUS`,
# `DESCRIBE PARAMETRIZER`, each node's metric exposition and each node's log. Every mode writes its
# verdict to --result and exits 1 when the evidence contradicts the contract it checks or does not
# exercise it, and 2 when its inputs do not match their contract.

usage() {
    cat >&2 <<'EOF'
usage:
  verify-repartition-evidence.sh recovery --layout FILE --before FILE --after FILE --result FILE
  verify-repartition-evidence.sh transition --layout FILE --opened FILE --at-fault FILE
      --retired FILE --profiles FILE --metrics DIR --logs DIR --result FILE

recovery reads SHOW CLUSTER STATUS immediately before the fault and after recovery. Every unit of the
layout's entities that the fault's target owned must have moved to a live node and report
`transition_from=<target>` with its state recovery. Without state replicas every such unit reports
`reset`, and each unit holding a moving key's state names that state's component among its resets.
With replicas no unit holding a moving key's state reports `reset`; a unit that never held a branch
has no checkpoint to promote and may, which the verdict lists apart. The verdict lists, by
component, the branches whose holding unit reported the reset, which the processor verdicts read as
`resets`. A run without a fault moves nothing and is not judged.

transition reads DESCRIBE PARAMETRIZER after the change began, immediately before the fault and after
the run's traffic ended. The change must have begun the layout's epoch with its previous and current
counts, every holding unit of a lazily claimed entity must still hold each moving key when the fault
began, and afterwards the transition must have retired: no previous partitions, every node's
nervix_parametrizer_partition_epoch at the epoch and nervix_parametrizer_partition_keys_pending at
zero, a positive sum of nervix_parametrizer_partition_keys_claimed_total, and a node log line
retiring the epoch after the fault began. The materialized relay's rows read after the retirement
must still hold every branch's profile at the layout's version: a key's move keeps its row.
EOF
}

fail_usage() {
    printf '%s\n' "$*" >&2
    usage
    exit 2
}

mode="${1:-}"
[[ -n "${mode}" ]] || fail_usage 'a verifier mode is required'
shift
layout=""
before=""
after=""
opened=""
at_fault=""
retired=""
profiles=""
metrics=""
logs=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --layout | --before | --after | --opened | --at-fault | --retired | --profiles | --metrics | --logs | --result)
            [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
            case "$1" in
                --layout) layout="$2" ;;
                --before) before="$2" ;;
                --after) after="$2" ;;
                --opened) opened="$2" ;;
                --at-fault) at_fault="$2" ;;
                --retired) retired="$2" ;;
                --profiles) profiles="$2" ;;
                --metrics) metrics="$2" ;;
                --logs) logs="$2" ;;
                --result) result="$2" ;;
            esac
            shift 2
            ;;
        *) fail_usage "unknown ${mode} argument: $1" ;;
    esac
done
[[ -n "${result}" ]] || fail_usage '--result is required'
[[ -s "${layout}" ]] || fail_usage "the layout is missing or empty: ${layout}"
mkdir -p "$(dirname "${result}")"

finish_verdict() {
    if [[ "$(jq -r '.verdict' "${result}")" == fail ]]; then
        printf '%s verdict failed: %s\n' "${mode}" "$(jq -c '.failures' "${result}")" >&2
        exit 1
    fi
}

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"


recovery() {
    jq -e '(.fault | type == "string") and (.target | type == "string") and (.domain | type == "string")
           and (.replicas | type == "number")
           and (.entities | type == "array" and length > 0
                and all(.[]; (.kind | type == "string") and (.name | type == "string")))
           and (.holdings | type == "object"
                and all(.[]; (.kind | type == "string") and (.name | type == "string")
                             and (.units | type == "object" and all(.[]; type == "string"))))' \
        "${layout}" >/dev/null 2>&1 || fail_usage "the recovery layout does not match its contract: ${layout}"
    [[ -s "${before}" ]] || fail_usage "the cluster status before the fault is missing or empty: ${before}"
    [[ -s "${after}" ]] || fail_usage "the cluster status after recovery is missing or empty: ${after}"
    jq -n -L "${script_dir}" --slurpfile layout "${layout}" --rawfile before "${before}" --rawfile after "${after}" '
        include "cluster-status-units";
        $layout[0] as $l
        | ($l.fault == "none") as $no_fault
        | def selected: select(.domain == $l.domain)
                        | . as $unit | select(any($l.entities[]; .kind == $unit.kind and .name == $unit.name));
          def unit_key: .kind + " " + .name + " " + .unit;
          [$before | status_units[] | selected] as $before_units
        | [$after | status_units[] | selected] as $after_units
        | ($after_units | map({key: unit_key, value: .}) | from_entries) as $after_by_key
        | ($before_units | length) as $observed_before
        | [$before_units[] | select(($no_fault | not) and .owner == $l.target) | unit_key as $key
           | {unit: $key, owner_before: .owner, replicas_before: .replicas}
             + ($after_by_key[$key] // {} | {owner, replicas, transition_from, state_recovery, resets})] as $moved
        | [$moved[] | select(.owner == null or .owner == "-" or .owner == $l.target
                             or .transition_from != $l.target)] as $unreported
        | [$moved[] | select(.owner != null and .owner != "-" and .owner != $l.target
                             and .transition_from == $l.target)] as $reported
        # Where each component held each moving key when the fault began, and what that unit reports.
        | [$l.holdings | to_entries[] | .key as $component | .value as $holding
           | $holding.units | to_entries[]
           | {component: $component, branch_name: .key,
              unit: ($holding.kind + " " + $holding.name + " " + .value)}
           | . as $key
           | . + {on_target: any($before_units[]; unit_key == $key.unit and .owner == $l.target)}
           | . as $held | ($after_by_key[$held.unit] // {}) as $now
           | . + {state_recovery: $now.state_recovery, transition_from: $now.transition_from,
                  reset_reported: ($now.state_recovery == "reset"
                                   and any($now.resets[]?; .component == $held.component))}] as $held
        | ($held | map(select(.reset_reported)) | group_by(.component)
           | map({key: .[0].component, value: (map(.branch_name) | unique)}) | from_entries) as $resets
        | [$held[] | select($l.replicas == 0 and .on_target and (.reset_reported | not))] as $silent
        | [$held[] | select($l.replicas > 0 and (.reset_reported or (.on_target and .state_recovery == "reset")))]
          as $reset_with_replicas
        # A unit that never held a branch wrote no checkpoint, so its recovery reports a reset of
        # nothing; it is listed, not judged.
        | ($held | map(.unit) | unique) as $held_units
        | [$reported[] | select(.state_recovery == "reset" and (.unit as $unit | $held_units | index([$unit]) == null))]
          as $empty_resets
        | [
            (if $observed_before == 0 then "the cluster status before the fault listed none of the stateful units" else empty end),
            (if ($no_fault | not) and ($moved | length) == 0
             then "the fault'"'"'s target owned no stateful unit, so recovery is unverified" else empty end),
            (if ($unreported | length) > 0
             then "a unit the fault moved off its node reports no forced recovery from it" else empty end),
            (if ($reset_with_replicas | length) > 0
             then "a replicated deployment reset a unit that held a moving key'"'"'s state" else empty end),
            (if ($silent | length) > 0
             then "a unit that held a moving key'"'"'s state lost it without reporting its reset" else empty end),
            (if ($no_fault | not) and $l.replicas == 0 and ($held | map(select(.on_target)) | length) == 0
             then "the fault'"'"'s target held no moving key, so a reported reset is unverified" else empty end)
          ] as $failures
        | {
            check: "forced recovery report",
            verdict: (if $no_fault and ($failures | length) == 0 then "not exercised"
                      elif ($failures | length) == 0 then "pass" else "fail" end),
            fault: $l.fault,
            target: $l.target,
            replicas: $l.replicas,
            units_before: $observed_before,
            moved_units: ($moved | length),
            outcomes: ($reported | group_by(.state_recovery)
                       | map({key: .[0].state_recovery, value: length}) | from_entries),
            holdings_at_fault: $held,
            resets: $resets,
            resets_of_units_without_state: [$empty_resets[] | {unit, state_recovery, resets}],
            moved: $moved,
            unreported: $unreported,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

transition() {
    jq -e '(.parametrizer | type == "string") and (.domain | type == "string")
           and (.previous | type == "number") and (.current | type == "number")
           and (.epoch | type == "number") and (.fault | type == "string")
           and (.fault_started_at | type == "string" and test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T"))
           and (.branches | type == "array" and length > 0 and all(.[]; type == "string"))
           and (.profile_version | type == "number")
           and (.held | type == "array"
                and all(.[]; (.kind | type == "string") and (.name | type == "string")
                             and (.unit | type == "number") and (.branch_name | type == "string")))' \
        "${layout}" >/dev/null 2>&1 || fail_usage "the transition layout does not match its contract: ${layout}"
    local transcript
    for transcript in "${opened}" "${at_fault}" "${retired}"; do
        [[ -s "${transcript}" ]] || fail_usage "a DESCRIBE PARAMETRIZER transcript is missing or empty: ${transcript}"
    done
    jq -e 'type == "array" and all(.[]; (.key.branch_name | type == "string") and (.payload | type == "object"))' \
        "${profiles}" >/dev/null 2>&1 || fail_usage "the materialized rows after the retirement are missing or malformed: ${profiles}"
    [[ -d "${metrics}" ]] || fail_usage "the metric directory is missing: ${metrics}"
    [[ -d "${logs}" ]] || fail_usage "the log directory is missing: ${logs}"
    local metric_files=("${metrics}"/metrics-*.txt)
    [[ -e "${metric_files[0]}" ]] || fail_usage "the metric directory holds no node exposition: ${metrics}"
    local log_files=("${logs}"/*.log)
    [[ -e "${log_files[0]}" ]] || fail_usage "the log directory holds no node log: ${logs}"
    local parametrizer domain
    parametrizer="$(jq -r '.parametrizer' "${layout}")"
    domain="$(jq -r '.domain' "${layout}")"
    # One line per node and metric: node, metric and value, for this parametrizer's series only.
    local samples="${result%.json}.samples.txt"
    : >"${samples}"
    local file node
    for file in "${metric_files[@]}"; do
        node="$(basename "${file}" .txt)"
        node="${node#metrics-}"
        awk -v node="${node}" -v parametrizer="${parametrizer}" -v domain="${domain}" '
            /^nervix_parametrizer_partition_(epoch|keys_pending|keys_claimed_total)\{/ {
                if (index($0, "parametrizer=\"" parametrizer "\"") == 0) next
                if (index($0, "domain=\"" domain "\"") == 0) next
                name = $0
                sub(/\{.*/, "", name)
                print node, name, $NF
            }' "${file}" >>"${samples}"
    done
    # Every retirement line of this parametrizer, from every node log.
    local retirements="${result%.json}.retirements.txt"
    grep -h 'retired a partition transition: every key lies in its partition' "${log_files[@]}" \
        | grep -F "parametrizer=\"${parametrizer}\"" | grep -F "domain=\"${domain}\"" \
        >"${retirements}" || true
    jq -n --slurpfile layout "${layout}" --rawfile opened "${opened}" --rawfile at_fault "${at_fault}" \
        --rawfile retired "${retired}" --rawfile samples "${samples}" --rawfile retirements "${retirements}" \
        --slurpfile profiles "${profiles}" '
        $layout[0] as $l
        | def field($text; $name): ($text | split("\n") | map(capture("^" + $name + ": (?<value>.*)$")? | .value) | first);
          def number($text; $name): (field($text; $name) // "" | tonumber? // null);
          def described($text):
            {partitions: number($text; "partitions"), epoch: number($text; "partition epoch"),
             previous: number($text; "previous partitions"),
             keys_pending: field($text; "keys pending"), keys_claimed: field($text; "keys claimed"),
             units: [$text | split("\n")[]
                     | capture("^(?<kind>[a-z_]+) (?<name>[^ ]+) partition (?<unit>[0-9]+): owner=(?<owner>[^ ]+) (?<counts>.*)$")?
                     | {kind, name, unit: (.unit | tonumber), owner}
                       + (if (.counts | startswith("unavailable")) then {unavailable: .counts}
                          else (.counts | capture("^held=(?<held>[0-9]+) claiming=(?<claiming>[0-9]+) waiting=(?<waiting>[0-9]+) claimed=(?<claimed>[0-9]+)$")
                                | map_values(tonumber)) end)]};
          described($opened) as $begun
        | described($at_fault) as $fault
        | described($retired) as $done
        | [$samples | split("\n")[] | select(length > 0) | split(" ")
           | {node: .[0], metric: .[1], value: (.[2] | tonumber)}] as $series
        | ($series | map(select(.metric == "nervix_parametrizer_partition_epoch"))) as $epochs
        | ($series | map(select(.metric == "nervix_parametrizer_partition_keys_pending"))) as $pending
        | ($series | map(select(.metric == "nervix_parametrizer_partition_keys_claimed_total"))) as $claimed
        | [$retirements | split("\n")[] | select(length > 0)
           | {at: (capture("^(?<at>[0-9TZ:.-]+) ")? | .at),
              epoch: (capture(" epoch=(?<epoch>[0-9]+)")? | .epoch | tonumber),
              claimed: (capture(" claimed=(?<claimed>[0-9]+)")? | .claimed | tonumber)}] as $retired_lines
        | [$retired_lines[] | select(.epoch == $l.epoch and .at != null and .at > $l.fault_started_at)] as $retired_after_fault
        | [$l.branches[] as $branch
           | {branch_name: $branch,
              versions: [$profiles[0][] | select(.key.branch_name == $branch and .payload.branch_name == $branch)
                         | .payload.profile_version]}
           | . + {kept: any(.versions[]; . == $l.profile_version)}] as $rows_after
        | [$l.held[] | . as $key
           | ($fault.units | map(select(.kind == $key.kind and .name == $key.name and .unit == $key.unit)) | first)
             as $unit
           | $key + {owner: $unit.owner, held: $unit.held, unavailable: $unit.unavailable}] as $held_at_fault
        | [
            (if $begun.partitions != $l.current or $begun.epoch != $l.epoch or $begun.previous != $l.previous
             then "the change did not begin the expected partition epoch with its previous and current counts" else empty end),
            (if $fault.previous != $l.previous or $fault.epoch != $l.epoch
             then "the transition was not open when the fault began" else empty end),
            (if ($fault.keys_pending | tonumber? // 0) < ($l.held | length)
             then "fewer keys were pending when the fault began than the held keys the layout names" else empty end),
            (if any($held_at_fault[]; (.held // 0) < 1)
             then "a holding unit no longer held a moving key when the fault began, so the fault did not land inside the transition" else empty end),
            (if $done.previous != null or $done.partitions != $l.current or $done.epoch != $l.epoch
             then "the transition did not retire once the cluster was whole" else empty end),
            (if ($epochs | length) == 0 or any($epochs[]; .value != $l.epoch)
             then "a node did not report the retired partition epoch" else empty end),
            (if ($pending | length) == 0 or any($pending[]; .value != 0)
             then "a node still reported pending keys after the transition" else empty end),
            (if ([$claimed[].value] | add // 0) < 1 then "no node counted a claimed key" else empty end),
            (if ($retired_after_fault | length) == 0
             then "no node logged the retirement of the epoch after the fault began" else empty end),
            (if any($rows_after[]; .kept | not)
             then "a branch'"'"'s materialized row did not survive the transition" else empty end)
          ] as $failures
        | {
            check: "partition transition",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $l.fault,
            parametrizer: $l.parametrizer,
            previous: $l.previous,
            current: $l.current,
            epoch: $l.epoch,
            opened: ($begun | del(.units)),
            at_fault: ($fault | del(.units)),
            held_at_fault: $held_at_fault,
            retired: ($done | del(.units)),
            metrics: {epoch: $epochs, keys_pending: $pending, keys_claimed_total: $claimed},
            retirement_logs: $retired_lines,
            materialized_rows_after: $rows_after,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

case "${mode}" in
    recovery) recovery ;;
    transition) transition ;;
    -h | --help) usage; exit 0 ;;
    *) fail_usage "unknown verifier mode: ${mode}" ;;
esac
