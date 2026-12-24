#!/usr/bin/env bash
set -euo pipefail

# The credential-renewal scenario's verifier. Every step of the scenario sends one node SIGHUP and
# keeps, in a directory of its own, what it did and expects, the node's log from just before the
# signal through the end of the step, and certificate-probe.py documents that name the certificate
# the node's interconnect listener presented to a new TLS handshake. The node logs one line when the
# signal arrives and one outcome line for the reload it asked for, as Node Settings' Reloading Node
# Files describes:
#
#   file reload signal received; reloading the node's files signal=SIGHUP
#   node file reload found no change node_id=NODE
#   node file reload applied node_id=NODE changed=PARTICIPANT[, PARTICIPANT]...
#   node file reload refused; the node keeps every file it had node_id=NODE refused=PARTICIPANT: CAUSE[; ...]
#   node file reload abandoned because the node is stopping node_id=NODE
#
# Three commands judge that evidence:
#
#   logged   exits 0 once a node's log holds the outcome line of a reload, which ends a step's wait
#   signals  exits 0 when the node events of the steps' window hold exactly the SIGHUPs the steps
#            sent, each a kill event with signal 1 of the container it named: the proof that every
#            signal reached its node
#   verdict  the scenario's verdict over every step, the node containers, their lifecycle events, the
#            cluster before and after the reloads and, once the shared ledger has read the whole
#            output, the strict delivery verdict of the baseline path (verify-strict-delivery.sh),
#            whose symptoms stand beside the scenario's own:
#
#   reload-outcome-missing       a SIGHUP's node logged no reload outcome
#   reload-outcome-repeated      a SIGHUP's node logged more than one signal line or outcome
#   unchanged-reload-changed     files that did not change did not end in found no change, or the
#                                node then presented a certificate other than the one it held
#   renewal-presented-early      a renewal written in place was presented, or a reload outcome
#                                logged, before the node was signalled
#   renewal-not-applied          a renewal's reload did not end in applied with exactly the
#                                interconnect credentials changed
#   renewal-not-presented        after a renewal's reload, the listener did not present the renewed
#                                certificate to a new handshake within the step's bound
#   refused-reload-not-reported  a key that does not match its certificate did not end in a refusal
#                                naming the interconnect credentials
#   refusal-changed-certificate  after a refused reload, the listener did not present the certificate
#                                the node held before it
#   output-stalled               the baseline output did not advance after an applied renewal
#   node-restarted               a node container stopped or restarted, or had a lifecycle event
#                                other than the SIGHUPs the steps sent
#   cluster-not-whole            the cluster did not settle afterwards with every voter connected
#                                and no warning
#   ownership-moved              the ingestor, relay or emitter owner changed
#   leadership-changed           the Raft leader or term changed
#
# A step directory holds:
#
#   step.json        {ordinal, name, host, node, expect: unchanged|applied|refused, previous_sha256,
#                     renewed_sha256 (an applied step's), written_ms and hold_ms (a held renewal's),
#                     signal: {sent_ms}, outcome_logged_ms, output_advanced (an applied step's)}
#   reload.log       the node's log from just before its SIGHUP through the end of the step
#   hold.log         a held renewal's: the node's log from just before the write until the signal
#   probe-before.json    optional: the probe at the step's start, which must present previous_sha256
#   probe-held.json      a held renewal's: the probe after the hold, before the signal
#   probe-after.json     the last probe after the reload
#
# Exit status: 0 pass, 1 fail, 2 evidence that cannot be judged or a usage error.

usage() {
    cat >&2 <<'EOF'
usage:
  verify-credential-renewal.sh logged --log LOG
  verify-credential-renewal.sh signals --events NODE_EVENTS_NDJSON --planned CONTAINER_ID
      [--planned CONTAINER_ID]... --result RESULT_JSON
  verify-credential-renewal.sh verdict --step DIRECTORY [--step DIRECTORY]...
      --nodes-before INSPECT_JSON --nodes-after INSPECT_JSON --node-events NODE_EVENTS_NDJSON
      --roles-before ROLES_JSON --roles-after ROLES_JSON [--delivery STRICT_RESULT_JSON]
      --result RESULT_JSON
EOF
    exit 2
}

# The texts of the lines a node file reload logs, as the node writes them.
receipt_text="file reload signal received; reloading the node's files"
no_change_text='node file reload found no change'
applied_text='node file reload applied'
refused_text='node file reload refused; the node keeps every file it had'
abandoned_text='node file reload abandoned because the node is stopping'

# The jq definitions that read those lines.
# The dollars in this jq program are jq variables, not shell expansion.
# shellcheck disable=SC2016
log_grammar='
    def log_lines: split("\n") | map(sub("\r$"; "") | select(length > 0));
    def receipt: contains($receipt_text);
    def outcome:
        . as $line
        | (if contains($no_change_text) then {kind: "no-change"}
           elif contains($applied_text)
           then {kind: "applied", changed: (($line | capture(" changed=(?<value>.*)$") | .value) // null)}
           elif contains($refused_text)
           then {kind: "refused", refused: (($line | capture(" refused=(?<value>.*)$") | .value) // null)}
           elif contains($abandoned_text) then {kind: "abandoned"}
           else empty end)
        | . + {node_id: (($line | capture(" node_id=(?<value>[^ ]+)") | .value) // null)};
'
grammar_args=(--arg receipt_text "${receipt_text}" --arg no_change_text "${no_change_text}"
    --arg applied_text "${applied_text}" --arg refused_text "${refused_text}"
    --arg abandoned_text "${abandoned_text}")

logged() {
    local log=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --log) [[ "$#" -ge 2 ]] || usage; log="$2"; shift 2 ;;
            *) usage ;;
        esac
    done
    [[ -n "${log}" && -f "${log}" ]] || usage
    jq -Rse "${grammar_args[@]}" "${log_grammar}"'
        [log_lines[] | outcome] | length > 0' "${log}" >/dev/null
}

signals() {
    local events="" result=""
    local planned=()
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --events) [[ "$#" -ge 2 ]] || usage; events="$2"; shift 2 ;;
            --planned) [[ "$#" -ge 2 && -n "$2" ]] || usage; planned+=("$2"); shift 2 ;;
            --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
            *) usage ;;
        esac
    done
    [[ -n "${events}" && -f "${events}" && -n "${result}" && "${#planned[@]}" -gt 0 ]] || usage
    local planned_json
    planned_json="$(printf '%s\n' "${planned[@]}" | jq -Rsc 'split("\n") | map(select(length > 0))')"
    if ! jq -s -c --argjson planned "${planned_json}" '
        def counts: group_by(.) | map({key: .[0], value: length}) | from_entries;
        ([.[] | select(.Action == "kill"
                       and ((.Actor.Attributes.signal // "") | tostring | IN("1", "SIGHUP", "HUP")))
              | .Actor.ID] | counts) as $delivered
        | ($planned | counts) as $expected
        | {planned: $expected, delivered: $delivered, proven: ($delivered == $expected)}
    ' "${events}" >"${result}" 2>/dev/null; then
        jq -n '{proven: false, problems: ["the node events are not Docker event JSON"]}' >"${result}"
        printf 'credential-renewal signals cannot be judged: the node events are not Docker event JSON\n' >&2
        exit 2
    fi
    if [[ "$(jq -r '.proven' "${result}")" != true ]]; then
        printf 'the node events do not hold exactly the SIGHUPs the steps sent: planned %s, delivered %s\n' \
            "$(jq -c '.planned' "${result}")" "$(jq -c '.delivered' "${result}")" >&2
        exit 1
    fi
}

verdict() {
    local nodes_before="" nodes_after="" node_events="" roles_before="" roles_after="" delivery="" result=""
    local steps=()
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --step) [[ "$#" -ge 2 ]] || usage; steps+=("$2"); shift 2 ;;
            --nodes-before) [[ "$#" -ge 2 ]] || usage; nodes_before="$2"; shift 2 ;;
            --nodes-after) [[ "$#" -ge 2 ]] || usage; nodes_after="$2"; shift 2 ;;
            --node-events) [[ "$#" -ge 2 ]] || usage; node_events="$2"; shift 2 ;;
            --roles-before) [[ "$#" -ge 2 ]] || usage; roles_before="$2"; shift 2 ;;
            --roles-after) [[ "$#" -ge 2 ]] || usage; roles_after="$2"; shift 2 ;;
            --delivery) [[ "$#" -ge 2 ]] || usage; delivery="$2"; shift 2 ;;
            --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
            *) usage ;;
        esac
    done
    [[ "${#steps[@]}" -gt 0 && -n "${nodes_before}" && -n "${nodes_after}" && -n "${node_events}" \
        && -n "${roles_before}" && -n "${roles_after}" && -n "${result}" ]] || usage
    mkdir -p "$(dirname "${result}")"

    invalid() {
        jq -n --arg message "$*" '{scenario: "credential-renewal", verdict: "invalid", message: $message}' >"${result}"
        printf 'credential-renewal evidence cannot be judged: %s\n' "$*" >&2
        exit 2
    }

    # The steps as the verdict reads them live beside the result while it is judged.
    verdict_work="$(mktemp -d "$(dirname "${result}")/.verify-credential-renewal.XXXXXX")"
    trap 'rm -rf "${verdict_work}"' EXIT
    local work="${verdict_work}"

    # Each step, read into one JSON object: its record, its logs and its probe documents.
    : >"${work}/steps.ndjson"
    local dir
    for dir in "${steps[@]}"; do
        [[ -d "${dir}" ]] || invalid "the step directory ${dir} does not exist"
        jq -e '
            (.ordinal | type == "number") and (.name | type == "string") and (.host | type == "string")
            and (.node | type == "string") and (.expect | IN("unchanged", "applied", "refused"))
            and (.previous_sha256 | type == "string" and test("^[a-f0-9]{64}$"))
            and (if .expect == "applied"
                 then (.renewed_sha256 | type == "string" and test("^[a-f0-9]{64}$"))
                      and (.output_advanced | type == "boolean")
                 else .renewed_sha256 == null end)
            and (.hold_ms == null or ((.hold_ms | type == "number") and (.written_ms | type == "number")))
        ' "${dir}/step.json" >/dev/null 2>&1 || invalid "${dir}/step.json is not a complete step record"
        [[ -f "${dir}/reload.log" ]] || invalid "${dir} kept no reload.log"
        local probe
        for probe in before held after; do
            [[ ! -e "${dir}/probe-${probe}.json" ]] \
                || jq -e '.targets | type == "array"' "${dir}/probe-${probe}.json" >/dev/null 2>&1 \
                || invalid "${dir}/probe-${probe}.json is not a certificate-probe.py document"
        done
        [[ -f "${dir}/probe-after.json" ]] || invalid "${dir} kept no probe after its reload"
        local held=false
        if jq -e '.hold_ms != null' "${dir}/step.json" >/dev/null; then
            held=true
            [[ -f "${dir}/probe-held.json" && -f "${dir}/hold.log" ]] \
                || invalid "${dir} held its renewal but kept no probe-held.json and hold.log"
        fi
        jq -nc \
            --arg dir "${dir}" \
            --slurpfile step "${dir}/step.json" \
            --rawfile reload_log "${dir}/reload.log" \
            --argjson held "${held}" \
            --rawfile hold_log "$(if [[ "${held}" == true ]]; then printf '%s' "${dir}/hold.log"; else printf '/dev/null'; fi)" \
            --slurpfile before "$(if [[ -f "${dir}/probe-before.json" ]]; then printf '%s' "${dir}/probe-before.json"; else printf '/dev/null'; fi)" \
            --slurpfile held_probe "$(if [[ "${held}" == true ]]; then printf '%s' "${dir}/probe-held.json"; else printf '/dev/null'; fi)" \
            --slurpfile after "${dir}/probe-after.json" \
            '{dir: $dir, step: $step[0], reload_log: $reload_log,
              hold_log: (if $held then $hold_log else null end),
              before: ($before[0] // null), held: ($held_probe[0] // null), after: $after[0]}' \
            >>"${work}/steps.ndjson"
    done

    jq -e 'type == "array" and all(.[]; (.Id | type == "string") and (.State | type == "object"))' \
        "${nodes_before}" >/dev/null 2>&1 || invalid "${nodes_before} is not a Docker inspection of the nodes"
    jq -e 'type == "array" and all(.[]; (.Id | type == "string") and (.State | type == "object"))' \
        "${nodes_after}" >/dev/null 2>&1 || invalid "${nodes_after} is not a Docker inspection of the nodes"
    jq -s -e 'all(.[]; type == "object" and (.Action | type == "string"))' "${node_events}" >/dev/null 2>&1 \
        || invalid "${node_events} is not Docker event JSON"
    jq -e '.settled == true and (.leader | type == "string") and (.term | type == "string")
           and (.ingestor_owner | type == "string") and (.relay_owner | type == "string")
           and (.emitter_owner | type == "string")' "${roles_before}" >/dev/null 2>&1 \
        || invalid "${roles_before} is not a settled cluster's leader, term and owners"
    jq -e '.settled == false
           or (.settled == true and (.leader | type == "string") and (.term | type == "string")
               and (.ingestor_owner | type == "string") and (.relay_owner | type == "string")
               and (.emitter_owner | type == "string"))' "${roles_after}" >/dev/null 2>&1 \
        || invalid "${roles_after} records neither a settled cluster nor one that did not settle"
    local delivery_json=null
    if [[ -n "${delivery}" ]]; then
        jq -e '(.verdict == "pass" or .verdict == "fail") and (.symptoms | type == "array")
               and all(.symptoms[]; .name | type == "string")' "${delivery}" >/dev/null 2>&1 \
            || invalid "the strict delivery verdict ${delivery} was not reached"
        delivery_json="$(jq -c '{verdict, symptoms}' "${delivery}")"
    fi

    # A step's evidence must describe the node it signalled: a probe at the step's start presented the
    # certificate the step names as the node's previous one, and a held probe ran after the hold.
    local problem
    problem="$(jq -r -s '
        [.[] | . as $entry | $entry.step as $step
         | ([($entry.before // {targets: []}).targets[] | select(.host == $step.host)] | first) as $before
         | ([($entry.held // {targets: []}).targets[] | select(.host == $step.host)] | first) as $held
         | (if $entry.before != null
               and ($before == null or $before.outcome != "presented" or $before.sha256 != $step.previous_sha256)
            then "\($entry.dir): the probe at the start of the step did not present the previous certificate of the node"
            else empty end),
           (if $step.hold_ms != null
               and ($held == null or $held.outcome != "presented"
                    or ($held.presented_at_ms | type != "number")
                    or ($held.presented_at_ms - $step.written_ms) < $step.hold_ms)
            then "\($entry.dir): the held probe did not observe the listener once the hold had passed"
            else empty end)]
        | first // empty' "${work}/steps.ndjson")"
    [[ -z "${problem}" ]] || invalid "${problem}"

    # The strict symptoms name every distinct error event, more than one argument of a process can
    # hold when a run reports thousands. So the verdict reads them as a file.
    jq -n "${grammar_args[@]}" \
        --slurpfile steps "${work}/steps.ndjson" \
        --slurpfile nodes_before "${nodes_before}" \
        --slurpfile nodes_after "${nodes_after}" \
        --slurpfile events "${node_events}" \
        --slurpfile roles_before "${roles_before}" \
        --slurpfile roles_after "${roles_after}" \
        --slurpfile delivery <(printf '%s' "${delivery_json}") \
        --arg delivery_file "${delivery}" \
        "${log_grammar}"'
        def target($document; $host): [($document // {targets: []}).targets[] | select(.host == $host)] | first;
        def presented($probe): if $probe != null and $probe.outcome == "presented" then $probe.sha256 else null end;
        def step_label: "\(.step.ordinal)-\(.step.name)-\(.step.host)";
        def lifecycle: .Action | IN("create", "start", "restart", "stop", "kill", "die", "oom", "pause",
                                    "unpause", "destroy");
        def hangup: .Action == "kill" and ((.Actor.Attributes.signal // "") | tostring | IN("1", "SIGHUP", "HUP"));
        def host_of: .Config.Labels["com.docker.compose.service"] // .Name // .Id;
        def symptom_order: ["reload-outcome-missing", "reload-outcome-repeated", "unchanged-reload-changed",
            "renewal-presented-early", "renewal-not-applied", "renewal-not-presented",
            "refused-reload-not-reported", "refusal-changed-certificate", "output-stalled",
            "node-restarted", "cluster-not-whole", "ownership-moved", "leadership-changed"];

        # Every step, judged.
        [$steps[] | . as $entry | $entry.step as $step
         | ($entry.reload_log | log_lines) as $lines
         | ([$lines[] | select(receipt)] | length) as $receipts
         | ([$lines[] | outcome]) as $outcomes
         | ($outcomes | first) as $outcome
         | (if $outcome == null then null
            elif $step.expect == "unchanged" then $outcome.kind == "no-change" and $outcome.node_id == $step.node
            elif $step.expect == "applied"
            then $outcome.kind == "applied" and $outcome.node_id == $step.node
                 and $outcome.changed == "interconnect credentials"
            else $outcome.kind == "refused" and $outcome.node_id == $step.node
                 and (($outcome.refused // "") | startswith("interconnect credentials: "))
            end) as $expected_outcome
         | presented(target($entry.after; $step.host)) as $after
         | presented(target($entry.held; $step.host)) as $held
         | (if $entry.hold_log == null then 0
            else [$entry.hold_log | log_lines[] | select(receipt or ([outcome] | length > 0))] | length
            end) as $hold_lines
         | {step: step_label, name: $step.name, host: $step.host, node: $step.node, expect: $step.expect,
            previous_sha256: $step.previous_sha256, renewed_sha256: $step.renewed_sha256,
            signal_sent_ms: $step.signal.sent_ms, outcome_logged_ms: $step.outcome_logged_ms,
            receipts: $receipts, outcomes: $outcomes,
            outcome: (if $outcome == null then "missing" else $outcome.kind end),
            held_sha256: (if $step.hold_ms == null then null else $held end),
            hold_log_reload_lines: (if $step.hold_ms == null then null else $hold_lines end),
            presented_after_sha256: $after,
            after_error: (target($entry.after; $step.host).error // null),
            output_advanced: $step.output_advanced,
            symptoms: [
                (if $outcome == null then "reload-outcome-missing" else empty end),
                (if ($outcomes | length) > 1 or $receipts > 1 then "reload-outcome-repeated" else empty end),
                (if $step.expect == "unchanged"
                    and (($outcome != null and ($expected_outcome | not)) or $after != $step.previous_sha256)
                 then "unchanged-reload-changed" else empty end),
                (if $step.hold_ms != null and ($held != $step.previous_sha256 or $hold_lines > 0)
                 then "renewal-presented-early" else empty end),
                (if $step.expect == "applied" and $outcome != null and ($expected_outcome | not)
                 then "renewal-not-applied" else empty end),
                (if $step.expect == "applied" and $after != $step.renewed_sha256
                 then "renewal-not-presented" else empty end),
                (if $step.expect == "refused" and $outcome != null and ($expected_outcome | not)
                 then "refused-reload-not-reported" else empty end),
                (if $step.expect == "refused" and $after != $step.previous_sha256
                 then "refusal-changed-certificate" else empty end),
                (if $step.expect == "applied" and $step.output_advanced == false
                 then "output-stalled" else empty end)
            ]}] as $judged

        # The node containers: none may stop or restart, and none may have a lifecycle event but the
        # SIGHUPs the steps sent.
        | [$nodes_before[0][] | . as $before
           | ([$nodes_after[0][] | select(.Id == $before.Id)] | first) as $after
           | select($after == null or $after.State.StartedAt != $before.State.StartedAt
                    or ($after.RestartCount // 0) != ($before.RestartCount // 0)
                    or ($after.State.Running != true))
           | {host: host_of, started_at_before: $before.State.StartedAt,
              started_at_after: ($after.State.StartedAt // null),
              restarts_before: ($before.RestartCount // 0), restarts_after: ($after.RestartCount // null),
              running_after: ($after.State.Running // false)}] as $restarted
        | [$events[] | select(lifecycle and (hangup | not))
           | {container: .Actor.ID, name: (.Actor.Attributes.name // .Actor.ID),
              event: (.Action + (if .Action == "kill" then ":" + ((.Actor.Attributes.signal // "") | tostring)
                                 elif .Action == "die" then ":" + ((.Actor.Attributes.exitCode // "") | tostring)
                                 else "" end))}] as $unplanned
        | $roles_before[0] as $rb | $roles_after[0] as $ra
        | {settled_after: ($ra.settled == true),
           leader: {before: $rb.leader, after: $ra.leader}, term: {before: $rb.term, after: $ra.term},
           owners: {before: {ingestor: $rb.ingestor_owner, relay: $rb.relay_owner, emitter: $rb.emitter_owner},
                    after: (if $ra.settled == true
                            then {ingestor: $ra.ingestor_owner, relay: $ra.relay_owner, emitter: $ra.emitter_owner}
                            else null end)},
           restarted: $restarted, unplanned_events: $unplanned} as $cluster

        # Every symptom, in the order the scenario names them, with what named it.
        | ([$judged[] | .step as $label | .symptoms[] | {name: ., step: $label}]
           | group_by(.name) | map({name: .[0].name, steps: map(.step)})) as $step_symptoms
        | ([if ($restarted | length) > 0 or ($unplanned | length) > 0
            then {name: "node-restarted", hosts: [$restarted[].host], events: $unplanned} else empty end,
            if $cluster.settled_after | not then {name: "cluster-not-whole"} else empty end,
            if $cluster.settled_after and $cluster.owners.before != $cluster.owners.after
            then {name: "ownership-moved", before: $cluster.owners.before, after: $cluster.owners.after}
            else empty end,
            if $cluster.settled_after and ($rb.leader != $ra.leader or $rb.term != $ra.term)
            then {name: "leadership-changed", before: {leader: $rb.leader, term: $rb.term},
                  after: {leader: $ra.leader, term: $ra.term}}
            else empty end]) as $cluster_symptoms
        | (($step_symptoms + $cluster_symptoms)
           | sort_by(.name as $name | symptom_order | index($name))) as $own
        | $delivery[0] as $delivery
        | ($own + (if $delivery == null then [] else $delivery.symptoms end)) as $symptoms
        | {scenario: "credential-renewal",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
           symptoms: $symptoms,
           steps: [$judged[] | del(.symptoms)],
           cluster: $cluster,
           delivery: (if $delivery == null then null
                      else {verdict: $delivery.verdict, file: $delivery_file} end)}
    ' >"${result}" || invalid 'the evidence could not be read'

    printf 'credential-renewal verdict: %s\n' "$(jq -r '.verdict' "${result}")"
    jq -r '.steps[] | "\(.step): \(.outcome), presented \(.presented_after_sha256 // "nothing")"' "${result}"
    jq -r 'if .delivery == null then "delivery: not judged yet" else "delivery: \(.delivery.verdict)" end' "${result}"
    jq -r '.symptoms[] | "symptom: \(.name)"' "${result}"
    [[ "$(jq -r '.verdict' "${result}")" == pass ]] || exit 1
}

command_name="${1:-}"
[[ -n "${command_name}" ]] || usage
shift
case "${command_name}" in
    logged) logged "$@" ;;
    signals) signals "$@" ;;
    verdict) verdict "$@" ;;
    -h | --help) usage ;;
    *) usage ;;
esac
