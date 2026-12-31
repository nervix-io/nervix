#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# relocate-leader-loss scenario: a deduplicator and a window processor relocated from one follower
# to the other, round after round, while bursts from an acknowledged and an unacknowledged Kafka
# source are in motion, and the runner kills the leader that executes each move at a seeded point of
# it; judged by a strict verdict. The baseline path keeps its own traffic in its own domain.
#
# The domain chaos_move installs fixtures/relocate-leader-loss.plexus: both sources read their own
# topic into one relay, a deduplicator keyed on the event id feeds an emitter and a window processor
# that pairs each branch's records two by two, and a second emitter writes the pairs. The window
# takes its rows from the relay's fan-out, DETACHED, and confirms each row as it admits it, so the
# rows the window holds live only in its saved state, which every move must carry.
#
# A leader that is killed fails over every unit it runs, which is at least once by contract and a
# strict verdict cannot judge, so no unit of any domain runs on the leader when it is killed: every
# round first relocates, without a fault, whatever runs on the current leader onto a follower, the
# baseline's units and the error-event observers' quiet relay included, and confirms just before the
# kill that the node it kills still leads. The deduplicator and the window processor then share one
# follower, the move's source, and each round:
#
#   1. produces one burst per source, the source without acknowledgements last, so records are in
#      motion during the move
#   2. requests RELOCATE DEDUPLICATOR ..., WINDOW PROCESSOR ... ONTO NODE <the other follower> FOLLOW
#      PREFERENCES through the destination's CLI, in the background
#   3. kills the leader at the round's point of relocate-leader-loss-plan.jq, drawn from the run's
#      seed: a delay of 0 to 400 ms after the request, or at once after the schedule shows a unit on
#      the destination, between the move's schedule commit and its answer
#   4. waits for the RELOCATE's one terminal answer, which the CLI gets by sending the same execution
#      reference to the next leader, and for the cluster to settle with the old leader back
#   5. records where the deduplicator and the window processor run and what the RELOCATE answered
#
# The verdict is strict (verify-relocate-leader-loss.sh over verify-strict-delivery.sh): every record
# delivered exactly once by both sources, no negative-outcome counter rising within any lifetime of a
# node's process, no error event, every record named exactly once by the window results, and every
# round's answer matching where its units ended. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

relocate_leader_loss_domain=chaos_move
relocate_leader_loss_deduplicator=chaos_move_dedup
relocate_leader_loss_window=chaos_move_window
relocate_leader_loss_output_topic=chaos_move_output
relocate_leader_loss_window_topic=chaos_move_windows
# The source without acknowledgements comes last, so its burst is the freshest when the move starts.
relocate_leader_loss_sources=(acked unacked)
relocate_leader_loss_ingestors=(chaos_move_acked chaos_move_unacked)
relocate_leader_loss_emitters=(chaos_move_output chaos_move_window_output)
# Every schedulable entity of the graph, as RELOCATE names it.
relocate_leader_loss_entities=('INGESTOR chaos_move_acked' 'INGESTOR chaos_move_unacked'
    'RELAY chaos_move_incoming' 'DEDUPLICATOR chaos_move_dedup' 'RELAY chaos_move_unique'
    'WINDOW PROCESSOR chaos_move_window' 'RELAY chaos_move_windows' 'EMITTER chaos_move_output'
    'EMITTER chaos_move_window_output')
# The records of each source's burst in every round, an even number on two alternating branches. Six
# rounds give each source 6,000 records, which the strict verdict's ledgers judge in about a minute.
relocate_leader_loss_records=1000
# The control-plane notices a leader loss produces by design, each by the text it starts with,
# "[events] control plane " included, so that none can match a data-plane notice. Every other error
# event counts. The leader runs no unit when it is killed and a leader loss of this graph produces no
# such notice today, so none is named.
relocate_leader_loss_expected_notices=()
# A RELOCATE whose outcome the CLI left unknown is sent again under its execution reference, in at
# most this many attempts in all.
relocate_leader_loss_answer_attempts=5
# External bounds, in seconds.
relocate_leader_loss_settle_bound=240
relocate_leader_loss_placement_bound=120
relocate_leader_loss_answer_bound=300
relocate_leader_loss_switch_bound=60
relocate_leader_loss_ledger_bound=300
# How long the destination's traffic toward the leader is held back during each round's move, in
# milliseconds, and the bound on the injector that holds it, in seconds. The move's switch commits
# with the leader and the source, while its answer waits for the destination to apply the switch, to
# activate the copy and to release its hold: three answers of the destination, so the switch and the
# answer lie about three seconds apart, wider than a kill's latency. The leader runs no unit, so no
# record waits on the delay. The delay is lifted as soon as the kill lands, and the run deploys a
# 30-second unavailability timeout (run-baseline.sh), whose probe timeout of 3 seconds leaves the
# delayed answers in time, so the leader's probes never judge the destination lost.
relocate_leader_loss_reply_delay_ms=1000
relocate_leader_loss_reply_delay_effect='delay 1s'
relocate_leader_loss_reply_delay_lifetime=600

relocate_leader_loss_fail() {
    recovery_fail "$@"
}

relocate_leader_loss_topic() {
    printf 'chaos_move_%s_input\n' "$1"
}

# The host of NODE, as Compose names its service.
relocate_leader_loss_host() {
    printf 'nervix-%s\n' "${1##*-}"
}

# The keyword RELOCATE names a runtime node of KIND with, as the schedule spells the kind.
relocate_leader_loss_keyword() {
    case "$1" in
        ingestor) printf 'INGESTOR\n' ;;
        reingestor) printf 'REINGESTOR\n' ;;
        generator) printf 'GENERATOR\n' ;;
        relay) printf 'RELAY\n' ;;
        lookup) printf 'HASH MAP\n' ;;
        junction) printf 'JUNCTION\n' ;;
        deduplicator) printf 'DEDUPLICATOR\n' ;;
        correlator) printf 'CORRELATOR\n' ;;
        reorderer) printf 'REORDERER\n' ;;
        window_processor) printf 'WINDOW PROCESSOR\n' ;;
        inferencer) printf 'INFERENCER\n' ;;
        wasm_processor) printf 'WASM PROCESSOR\n' ;;
        emitter) printf 'EMITTER\n' ;;
        *) return 1 ;;
    esac
}

# Runs STATEMENT in DOMAIN through HOST's own CLI route, never through a node the scenario may kill.
relocate_leader_loss_cli() {
    local domain="$1"
    local host="$2"
    local statement="$3"
    local previous_host="${cli_host}"
    local status=0
    cli_host="${host}"
    run_cli "${domain}" "${statement}" || status=$?
    cli_host="${previous_host}"
    return "${status}"
}

# Writes HOST's answer to SHOW CLUSTER STATUS to FILE.
relocate_leader_loss_status() {
    relocate_leader_loss_cli "" "$1" 'SHOW CLUSTER STATUS;' >"$2" 2>&1
}

# Prints the schedule of the SHOW CLUSTER STATUS answer in FILE as one JSON array: the domain, kind,
# name, unit, owner and state recovery of every scheduled unit that has an owner, and the phase of
# the move recorded for it, or "-" while none is.
relocate_leader_loss_schedule() {
    awk '
        /^\[schedule\]$/ { section = 1; next }
        /^\[/ { section = 0 }
        section && /^- domain=/ {
            domain = ""; kind = ""; name = ""; unit = "-"; owner = ""; recovery = "-"; move = "-"
            for (i = 2; i <= NF; i++) {
                separator = index($i, "=")
                if (separator == 0) { continue }
                key = substr($i, 1, separator - 1)
                value = substr($i, separator + 1)
                if (key == "domain") { domain = value }
                else if (key == "kind") { kind = value }
                else if (key == "name") { name = value }
                else if (key == "unit") { unit = value }
                else if (key == "owner") { owner = value }
                else if (key == "state_recovery") { recovery = value }
                else if (key == "move_phase") { move = value }
                else if (key == "move" && move == "-") { move = "recorded" }
            }
            if (domain != "" && kind != "" && name != "" && owner != "" && owner != "-") {
                print domain "\t" kind "\t" name "\t" unit "\t" owner "\t" recovery "\t" move
            }
        }' "$1" \
        | jq -R -s 'split("\n") | map(select(length > 0) | split("\t")
            | {domain: .[0], kind: .[1], name: .[2], unit: .[3], owner: .[4], recovery: .[5], move: .[6]})'
}

# Prints, as one JSON object, where the deduplicator and the window processor run in SCHEDULE: the
# node all units of each share, "split" when they do not share one, or null when it has none.
relocate_leader_loss_owners() {
    jq -c --arg domain "${relocate_leader_loss_domain}" --arg deduplicator "${relocate_leader_loss_deduplicator}" \
        --arg window "${relocate_leader_loss_window}" '
        def owner($kind; $name):
            [.[] | select(.domain == $domain and .kind == $kind and .name == $name) | .owner] | unique
            | if length == 0 then null elif length == 1 then .[0] else "split" end;
        {deduplicator: owner("deduplicator"; $deduplicator), window_processor: owner("window_processor"; $window)}
        ' "$1"
}

# True when every node answers SHOW CLUSTER STATUS through its own route with one agreed leader,
# term and log index and its whole log applied, every node a live voter, none cordoned or
# terminating, the scenario's and the baseline's domains running, no unit's state still being
# recovered and no move still recorded for a unit. Unlike cluster_settled it accepts a unit whose
# state recovery failed, which a round records, and it reads no baseline description. Writes
# OUTPUT_DIR/leader.txt and the schedule the nodes agree on to OUTPUT_DIR/schedule.json.
relocate_leader_loss_settled() {
    local output_dir="$1"
    mkdir -p "${output_dir}"
    local agreed=""
    local host
    for host in "${node_hosts[@]}"; do
        local file="${output_dir}/status-${host}.attempt.txt"
        relocate_leader_loss_status "${host}" "${file}" || return 1
        grep -Fxq "raft.id: node-${host##*-}" "${file}" || return 1
        grep -Fxq 'raft.cordoned_nodes: (none)' "${file}" || return 1
        ! grep -Fq 'terminating: true' "${file}" || return 1
        grep -Fq -- "- ${relocate_leader_loss_domain} status=Running" "${file}" || return 1
        grep -Fq -- '- chaos_baseline status=Running' "${file}" || return 1
        ! grep -Eq 'state_recovery=(pending|recovering)' "${file}" || return 1
        ! grep -Eq '^- domain=.* move=' "${file}" || return 1
        local leader term last_log last_applied
        leader="$(status_leader "${file}")"
        term="$(awk -F ': ' '$1 == "raft.current_term" {print $2}' "${file}")"
        last_log="$(awk -F ': ' '$1 == "raft.last_log_index" {print $2}' "${file}")"
        last_applied="$(awk -F ': ' '$1 == "raft.last_applied" {print $2}' "${file}")"
        [[ "${leader}" =~ ^node-[123]$ && "${term}" =~ ^[0-9]+$ && "${last_log}" =~ ^[0-9]+$ ]] || return 1
        [[ "${last_log}" == "${last_applied}" ]] || return 1
        local node
        for node in "${node_names[@]}"; do
            grep -Eq "^- ${node} \\[voter\\] nervix-[123]:47395$" "${file}" || return 1
            grep -Fq "node_id: ${node}" "${file}" || return 1
        done
        if [[ -n "${agreed}" && "${agreed}" != "${leader} ${term} ${last_log}" ]]; then
            return 1
        fi
        agreed="${leader} ${term} ${last_log}"
    done
    relocate_leader_loss_schedule "${output_dir}/status-${node_hosts[0]}.attempt.txt" \
        >"${output_dir}/schedule.json" || return 1
    printf '%s\n' "${agreed%% *}" >"${output_dir}/leader.txt"
}

# Settled as above, with LEADER still the leader, no unit of any domain on it, and the deduplicator
# and the window processor both on SOURCE.
relocate_leader_loss_placed() {
    local output_dir="$1"
    local leader="$2"
    local source="$3"
    relocate_leader_loss_settled "${output_dir}" || return 1
    [[ "$(<"${output_dir}/leader.txt")" == "${leader}" ]] || return 1
    jq -e --arg leader "${leader}" 'all(.[]; .owner != $leader)' "${output_dir}/schedule.json" >/dev/null \
        || return 1
    jq -e --arg source "${source}" '.deduplicator == $source and .window_processor == $source' \
        <<<"$(relocate_leader_loss_owners "${output_dir}/schedule.json")" >/dev/null
}

# Settled as above, with every unit of the scenario's domain on the follower NODE.
relocate_leader_loss_on_follower() {
    local output_dir="$1"
    local node="$2"
    relocate_leader_loss_settled "${output_dir}" || return 1
    [[ "$(<"${output_dir}/leader.txt")" != "${node}" ]] || return 1
    jq -e --arg domain "${relocate_leader_loss_domain}" --arg node "${node}" \
        '[.[] | select(.domain == $domain)] | length > 0 and all(.[]; .owner == $node)' \
        "${output_dir}/schedule.json" >/dev/null
}

# Reads every node's public metrics into DIR/metrics-LABEL and snapshots each node's own
# negative-outcome counters of the scenario's ingestors and emitters into
# DIR/negative-outcomes-LABEL-HOST.json. Fails when any node's metrics could not be read.
relocate_leader_loss_snapshot() {
    local dir="$1"
    local label="$2"
    local outcome_args=(--domain "${relocate_leader_loss_domain}")
    local name host
    for name in "${relocate_leader_loss_ingestors[@]}"; do outcome_args+=(--ingestor "${name}"); done
    for name in "${relocate_leader_loss_emitters[@]}"; do outcome_args+=(--emitter "${name}"); done
    mkdir -p "${dir}/metrics-${label}"
    for host in "${node_hosts[@]}"; do
        capture_metrics "${host}" || return 1
        cp "${artifact_dir}/public/metrics-${host}.txt" "${dir}/metrics-${label}/metrics-${host}.txt" || return 1
        "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
            --output "${dir}/negative-outcomes-${label}-${host}.json" "${dir}/metrics-${label}/metrics-${host}.txt" \
            || return 1
    done
}

# The lifetimes of each node's counter series: a node's process starts its series at zero again when
# it is killed, and a node withdraws an ingestor's series when the ingestor moves off it. Each
# lifetime runs from the snapshot that opened it to the one taken just before its end, and the
# verdict sums the increases within them (negative-outcomes.sh compare-lifetimes).
declare -A relocate_leader_loss_lifetime_first=()
relocate_leader_loss_lifetime_args=()

relocate_leader_loss_lifetime_open() {
    relocate_leader_loss_lifetime_first["$1"]="$2"
}

# Ends the current lifetime of HOST's series at SNAPSHOT for REASON, and records it in
# relocate-leader-loss/lifetimes.ndjson.
relocate_leader_loss_lifetime_close() {
    local host="$1"
    local snapshot="$2"
    local reason="$3"
    local first="${relocate_leader_loss_lifetime_first[${host}]:-}"
    [[ -n "${first}" ]] \
        || relocate_leader_loss_fail controller "no lifetime of the counters of ${host} was open to end at ${snapshot##*/}"
    relocate_leader_loss_lifetime_args+=(--negative-outcome-lifetime "${host}" "${first}" "${snapshot}")
    jq -nc --arg host "${host}" --arg first "${first#"${artifact_dir}/"}" \
        --arg last "${snapshot#"${artifact_dir}/"}" --arg ended_by "${reason}" \
        '{host: $host, first: $first, last: $last, ended_by: $ended_by}' \
        >>"${relocate_leader_loss_case_dir}/lifetimes.ndjson"
    relocate_leader_loss_lifetime_first["${host}"]=""
}

# Leaves the leader LEADER running no unit of any domain, and the deduplicator and the window
# processor together on one follower, the move's source: relocates, without a fault and through that
# follower, whatever is elsewhere onto it, one RELOCATE per domain, and requires each to succeed and
# its units to report their owners. A scenario ingestor that moves off LEADER withdraws its series
# there, which ends the lifetime of LEADER's counters around the move. Sets relocate_leader_loss_source
# and relocate_leader_loss_destination, and writes the schedule the round starts from to
# ROUND_DIR/round-schedule.json. SCHEDULE is the settled schedule the round began with.
relocate_leader_loss_place() {
    local round_dir="$1"
    local leader="$2"
    local schedule="$3"
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${leader}" ]] || followers+=("${node}")
    done
    ((${#followers[@]} == 2)) || relocate_leader_loss_fail controller "the leader ${leader} leaves no two followers"
    local owners dedup_owner window_owner
    owners="$(relocate_leader_loss_owners "${schedule}")"
    dedup_owner="$(jq -r '.deduplicator // ""' <<<"${owners}")"
    window_owner="$(jq -r '.window_processor // ""' <<<"${owners}")"
    local source="${followers[0]}"
    if [[ "${dedup_owner}" == "${followers[0]}" || "${dedup_owner}" == "${followers[1]}" ]]; then
        source="${dedup_owner}"
    elif [[ "${window_owner}" == "${followers[0]}" || "${window_owner}" == "${followers[1]}" ]]; then
        source="${window_owner}"
    fi
    local destination="${followers[0]}"
    if [[ "${destination}" == "${source}" ]]; then
        destination="${followers[1]}"
    fi
    relocate_leader_loss_source="${source}"
    relocate_leader_loss_destination="${destination}"
    cp "${schedule}" "${round_dir}/round-schedule.json"
    local source_host leader_host
    source_host="$(relocate_leader_loss_host "${source}")"
    leader_host="$(relocate_leader_loss_host "${leader}")"

    # One relocation for each domain that has a unit on the leader, or whose deduplicator or window
    # processor runs off the source.
    local domains=()
    local statements=()
    local domain
    mapfile -t domains < <(jq -r '[.[].domain] | unique[]' "${schedule}")
    for domain in "${domains[@]}"; do
        local members=()
        mapfile -t members < <(jq -r --arg domain "${domain}" --arg leader "${leader}" --arg source "${source}" \
            --arg scenario_domain "${relocate_leader_loss_domain}" \
            --arg deduplicator "${relocate_leader_loss_deduplicator}" --arg window "${relocate_leader_loss_window}" '
            [.[] | select(.domain == $domain)
             | select(.owner == $leader
                      or ($domain == $scenario_domain and .owner != $source
                          and ((.kind == "deduplicator" and .name == $deduplicator)
                               or (.kind == "window_processor" and .name == $window))))
             | "\(.kind) \(.name)"] | unique[]' "${schedule}")
        ((${#members[@]} > 0)) || continue
        local selection=""
        local member
        for member in "${members[@]}"; do
            local keyword
            keyword="$(relocate_leader_loss_keyword "${member%% *}")" \
                || relocate_leader_loss_fail controller "the schedule names a kind RELOCATE has no keyword for: ${member}"
            selection+="${selection:+, }${keyword} ${member#* }"
        done
        statements+=("${domain}"$'\t'"RELOCATE ${selection} ONTO NODE ${source} FOLLOW PREFERENCES;")
    done
    phase "relocate leader loss: units off the leader ${leader} onto ${source}"
    local ingestor_withdrawn=false
    if ((${#statements[@]} > 0)) && jq -e --arg domain "${relocate_leader_loss_domain}" --arg leader "${leader}" \
        'any(.[]; .domain == $domain and .kind == "ingestor" and .owner == $leader)' "${schedule}" >/dev/null; then
        ingestor_withdrawn=true
        failure_category=controller
        relocate_leader_loss_snapshot "${round_dir}" before-placement \
            || relocate_leader_loss_fail controller 'the counters before the placement could not be read'
        relocate_leader_loss_lifetime_close "${leader_host}" \
            "${round_dir}/negative-outcomes-before-placement-${leader_host}.json" "an ingestor moved off ${leader}"
    fi
    failure_category=product
    local entry
    for entry in "${statements[@]}"; do
        domain="${entry%%$'\t'*}"
        local statement="${entry#*$'\t'}"
        printf '%s\n' "${statement}" >"${round_dir}/place-${domain}-statement.txt"
        relocate_leader_loss_cli "${domain}" "${source_host}" "${statement}" >"${round_dir}/place-${domain}.txt" 2>&1 \
            && grep -Eq '^relocated [0-9]+ of [0-9]+ execution unit' "${round_dir}/place-${domain}.txt" \
            || relocate_leader_loss_fail product "the units of ${domain} could not be moved off the leader ${leader} onto ${source}; see ${round_dir#"${artifact_dir}/"}/place-${domain}.txt"
    done
    # DESCRIBE CLUSTER omits parametrizer partitions and RELOCATE cannot name them, so the leader
    # can still own a parametrizer partition after every reported unit left it. Draining and
    # uncordoning the leader moves any remaining parametrizer partition onto a follower without
    # disturbing the units RELOCATE already placed on SOURCE.
    relocate_leader_loss_cli "${relocate_leader_loss_domain}" "${source_host}" "DRAIN NODE ${leader};" \
        >"${round_dir}/drain-${leader}.txt" 2>&1 \
        && grep -Eq "^drained node '${leader}' " "${round_dir}/drain-${leader}.txt" \
        || relocate_leader_loss_fail product "the leader ${leader} could not be drained of remaining units; see ${round_dir#"${artifact_dir}/"}/drain-${leader}.txt"
    relocate_leader_loss_cli "${relocate_leader_loss_domain}" "${source_host}" "UNCORDON NODE ${leader};" \
        >"${round_dir}/uncordon-${leader}.txt" 2>&1 \
        && grep -Eq "^uncordoned node '${leader}'" "${round_dir}/uncordon-${leader}.txt" \
        || relocate_leader_loss_fail product "the leader ${leader} could not be uncordoned after drain; see ${round_dir#"${artifact_dir}/"}/uncordon-${leader}.txt"
    wait_for "nothing on the leader ${leader}, the moved units on ${source}" "${relocate_leader_loss_placement_bound}" \
        relocate_leader_loss_placed "${round_dir}/placed" "${leader}" "${source}" \
        || relocate_leader_loss_fail product "the units did not leave the leader ${leader} for ${source}; see ${round_dir#"${artifact_dir}/"}/placed"
    cp "${round_dir}/placed/schedule.json" "${round_dir}/round-schedule.json"
    if [[ "${ingestor_withdrawn}" == true ]]; then
        failure_category=controller
        relocate_leader_loss_snapshot "${round_dir}" after-placement \
            || relocate_leader_loss_fail controller 'the counters after the placement could not be read'
        relocate_leader_loss_lifetime_open "${leader_host}" \
            "${round_dir}/negative-outcomes-after-placement-${leader_host}.json"
    fi
    failure_category=product
}

# The burst fixture of SOURCE in ROUND.
relocate_leader_loss_fixture() {
    printf '%s/fixtures/relocate-leader-loss-%s-round-%s.ndjson\n' "${artifact_dir}" "$1" "$2"
}

# Writes each source's burst of ROUND: sequences that follow those of the round before.
relocate_leader_loss_fixtures() {
    local round="$1"
    local source
    for source in "${relocate_leader_loss_sources[@]}"; do
        local fixture
        fixture="$(relocate_leader_loss_fixture "${source}" "${round}")"
        jq -nc --arg run_id "${run_id}" --arg source "${source}" \
            --argjson first "$(((round - 1) * relocate_leader_loss_records))" \
            --argjson count "${relocate_leader_loss_records}" \
            -f "${script_dir}/fixtures/generate-relocate-leader-loss.jq" >"${fixture}"
        [[ "$(wc -l <"${fixture}")" -eq "${relocate_leader_loss_records}" ]] \
            || relocate_leader_loss_fail controller "the ${source} fixture of round ${round} was incomplete"
    done
}

# Sends STATEMENT through HOST's CLI until it has a terminal answer or DEADLINE, in SECONDS, passes.
# The CLI sends the same execution reference to the next leader after a lost session; when it still
# leaves the outcome unknown, it prints the reference that recovers it, and the statement is sent
# again under that reference, which returns the recorded outcome. Every attempt keeps its transcript
# and exit status in ROUND_DIR; the last one is the answer, relocate-answer.txt with relocate.exit,
# written last, and the moment it ended.
relocate_leader_loss_answer() {
    local round_dir="$1"
    local statement="$2"
    local host="$3"
    local deadline="$4"
    local attempt=0
    local reference=""
    local status=124
    while ((attempt < relocate_leader_loss_answer_attempts)); do
        local remaining=$((deadline - SECONDS))
        ((remaining > 0)) || break
        attempt=$((attempt + 1))
        local transcript="${round_dir}/relocate-attempt-${attempt}.txt"
        local repeat=()
        if [[ -n "${reference}" ]]; then
            repeat=(--execution-reference "${reference}")
        fi
        local compose_call_timeout="${remaining}"
        status=0
        helper_request admin nervix-cli --server "http://${host}:47391" \
            --domain "${relocate_leader_loss_domain}" --password "${CHAOS_PASSWORD}" \
            ${repeat[@]+"${repeat[@]}"} --command "${statement}" >"${transcript}" 2>&1 || status=$?
        printf '%s\n' "${status}" >"${round_dir}/relocate-attempt-${attempt}.exit"
        cp "${transcript}" "${round_dir}/relocate-answer.txt"
        ((status == 3)) || break
        reference="$(awk '{ for (i = 1; i < NF; i++) if ($i == "--execution-reference") { print $(i + 1); exit } }' \
            "${transcript}")" || reference=""
        [[ "${reference}" =~ ^[A-Za-z0-9._-]+$ ]] || break
        sleep 1
    done
    printf '%s\n' "${attempt}" >"${round_dir}/relocate.attempts"
    epoch_ms >"${round_dir}/relocate.answered-ms"
    printf '%s\n' "${status}" >"${round_dir}/relocate.exit"
}

# Requests the round's move in the background through the destination's CLI. Its answer, exit status
# and the moment it answered go to ROUND_DIR.
relocate_leader_loss_request() {
    local round_dir="$1"
    local statement="RELOCATE DEDUPLICATOR ${relocate_leader_loss_deduplicator}, WINDOW PROCESSOR ${relocate_leader_loss_window} ONTO NODE ${relocate_leader_loss_destination} FOLLOW PREFERENCES;"
    printf '%s\n' "${statement}" >"${round_dir}/relocate-statement.txt"
    : >"${round_dir}/relocate-answer.txt"
    local deadline=$((SECONDS + relocate_leader_loss_answer_bound))
    relocate_leader_loss_requested_ms="$(epoch_ms)"
    relocate_leader_loss_answer "${round_dir}" "${statement}" \
        "$(relocate_leader_loss_host "${relocate_leader_loss_destination}")" "${deadline}" &
    relocate_leader_loss_relocate_pid=$!
}

# Polls the schedule through the move's source until the deduplicator or the window processor runs
# on the destination: the move's schedule commit has switched a unit, and its answer is still to
# come. Ends early when the RELOCATE answered first, and at the switch bound. Sets
# relocate_leader_loss_reached to switched, answered-before-switch or switch-not-observed.
relocate_leader_loss_await_switch() {
    local round_dir="$1"
    local deadline=$((SECONDS + relocate_leader_loss_switch_bound))
    local host
    host="$(relocate_leader_loss_host "${relocate_leader_loss_source}")"
    relocate_leader_loss_reached=switch-not-observed
    relocate_leader_loss_polls=0
    while ((SECONDS < deadline)); do
        if [[ -s "${round_dir}/relocate.exit" ]]; then
            relocate_leader_loss_reached=answered-before-switch
            return 0
        fi
        relocate_leader_loss_polls=$((relocate_leader_loss_polls + 1))
        relocate_leader_loss_status "${host}" "${round_dir}/switch-poll.txt" || continue
        [[ "$(status_leader "${round_dir}/switch-poll.txt")" == "${relocate_leader_loss_leader}" ]] \
            || relocate_leader_loss_fail injection "the leader moved off ${relocate_leader_loss_leader} before round ${relocate_leader_loss_round}'s kill; see relocate-leader-loss/round-${relocate_leader_loss_round}/switch-poll.txt"
        relocate_leader_loss_schedule "${round_dir}/switch-poll.txt" >"${round_dir}/switch-poll.json" || continue
        if jq -e --arg destination "${relocate_leader_loss_destination}" \
            '.deduplicator == $destination or .window_processor == $destination' \
            <<<"$(relocate_leader_loss_owners "${round_dir}/switch-poll.json")" >/dev/null; then
            cp "${round_dir}/switch-poll.txt" "${round_dir}/switch-observed.txt"
            relocate_leader_loss_reached=switched
            return 0
        fi
    done
}

# node_fault_kill's BEFORE hook, which runs right before the kill: requires the node it kills to
# lead still, since killing a follower would fail its units over, then produces the round's bursts,
# requests the move, starts reading the output's end offset at the request, and waits for the
# round's kill point. The kill follows as soon as it returns.
relocate_leader_loss_before_kill() {
    local round_dir="${relocate_leader_loss_round_dir}"
    local round="${relocate_leader_loss_round}"
    failure_category=injection
    relocate_leader_loss_status "$(relocate_leader_loss_host "${relocate_leader_loss_source}")" \
        "${round_dir}/leader-before-kill.txt" \
        || relocate_leader_loss_fail injection "the leader could not be confirmed before round ${round}'s kill"
    [[ "$(status_leader "${round_dir}/leader-before-kill.txt")" == "${relocate_leader_loss_leader}" ]] \
        || relocate_leader_loss_fail injection "the leader moved off ${relocate_leader_loss_leader} before round ${round}'s kill; see relocate-leader-loss/round-${round}/leader-before-kill.txt"
    failure_category=controller
    local source
    for source in "${relocate_leader_loss_sources[@]}"; do
        burst_load_produce "relocate-leader-loss-${source}" "$(relocate_leader_loss_topic "${source}")" \
            "$(relocate_leader_loss_fixture "${source}" "${round}")" \
            || relocate_leader_loss_fail controller "the ${source} burst of round ${round} was not produced at once"
    done
    failure_category=product
    relocate_leader_loss_request "${round_dir}"
    (
        topic_end_offset "${relocate_leader_loss_output_topic}" >"${round_dir}/output-at-request.txt" \
            2>"${round_dir}/output-at-request.stderr" || true
    ) &
    relocate_leader_loss_output_pid=$!
    failure_category=injection
    case "${relocate_leader_loss_point}" in
        delay)
            sleep "$((relocate_leader_loss_delay_ms / 1000)).$(printf '%03d' $((relocate_leader_loss_delay_ms % 1000)))"
            relocate_leader_loss_reached=delay
            relocate_leader_loss_polls=0
            ;;
        switched)
            relocate_leader_loss_await_switch "${round_dir}"
            ;;
        *)
            relocate_leader_loss_fail controller "round ${round} has no kill point ${relocate_leader_loss_point}"
            ;;
    esac
    relocate_leader_loss_decided_ms="$(epoch_ms)"
}

# node_fault_kill's DURING hook, which runs once the kill landed: lifts the delay of the destination's
# traffic toward the leader, which only widened the window the kill had to land in, and requires the
# destination's interface back to its default state.
relocate_leader_loss_lift_delay() {
    node_fault_netem_heal "${relocate_leader_loss_round_dir}" "${relocate_leader_loss_reply_delay}" \
        "${relocate_leader_loss_destination_host}"
    failure_category=product
}

# One round: settle, take every unit off the leader, then burst, move and kill the leader at the
# round's point, and record what the move answered and where its units ended in
# relocate-leader-loss/rounds.ndjson. A cluster that does not settle after the leader loss records a
# finding and sets relocate_leader_loss_round_settled to false, which ends the rounds. The caller
# runs it as a plain command, so every failure inside it still ends the run.
relocate_leader_loss_round() {
    local case_dir="$1"
    local round="$2"
    local round_dir="${case_dir}/round-${round}"
    mkdir -p "${round_dir}"
    relocate_leader_loss_round_dir="${round_dir}"
    relocate_leader_loss_round="${round}"

    phase "relocate leader loss: round ${round} of ${relocate_leader_loss_rounds} settles"
    failure_category=product
    wait_for "settled cluster before round ${round}" "${relocate_leader_loss_settle_bound}" \
        relocate_leader_loss_settled "${round_dir}/before" \
        || relocate_leader_loss_fail product "the cluster did not settle before round ${round}; see relocate-leader-loss/round-${round}/before"
    # The moves that take every unit off this round's leader run with no record in flight: a relay
    # moved while a delivery to it is still on its way is not what this scenario judges.
    wait_for "every record of the rounds before round ${round} delivered" "${relocate_leader_loss_settle_bound}" \
        relocate_leader_loss_delivered_through "$((round - 1))" "${round_dir}/delivered.ndjson" \
        || relocate_leader_loss_fail product "the records of the rounds before round ${round} did not all reach the output and window topics within ${relocate_leader_loss_settle_bound}s; see relocate-leader-loss/round-${round}/delivered.ndjson"
    local leader
    leader="$(<"${round_dir}/before/leader.txt")"
    relocate_leader_loss_leader="${leader}"
    relocate_leader_loss_place "${round_dir}" "${leader}" "${round_dir}/before/schedule.json"
    local source="${relocate_leader_loss_source}"
    local destination="${relocate_leader_loss_destination}"
    local owners_before
    owners_before="$(relocate_leader_loss_owners "${round_dir}/round-schedule.json")"
    jq -e --arg source "${source}" '.deduplicator == $source and .window_processor == $source' \
        <<<"${owners_before}" >/dev/null \
        || relocate_leader_loss_fail controller "the deduplicator and the window processor are not both on ${source} before round ${round}: ${owners_before}"
    local leader_host
    leader_host="$(relocate_leader_loss_host "${leader}")"
    relocate_leader_loss_point="$(jq -r --argjson round "${round}" '.steps[] | select(.round == $round) | .point' \
        "${case_dir}/kill-plan.json")"
    relocate_leader_loss_delay_ms="$(jq -r --argjson round "${round}" \
        '.steps[] | select(.round == $round) | .delay_ms // 0' "${case_dir}/kill-plan.json")"

    failure_category=controller
    relocate_leader_loss_fixtures "${round}"
    relocate_leader_loss_snapshot "${round_dir}" before-kill \
        || relocate_leader_loss_fail controller "the counters before round ${round}'s kill could not be read"
    relocate_leader_loss_lifetime_close "${leader_host}" "${round_dir}/negative-outcomes-before-kill-${leader_host}.json" \
        "the SIGKILL of round ${round}"

    local destination_host leader_address
    destination_host="$(relocate_leader_loss_host "${destination}")"
    leader_address="$(container_address "$(owned_service_container "${leader_host}")")"
    [[ "${leader_address}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] \
        || relocate_leader_loss_fail controller "the leader ${leader} has no address on the run network"
    relocate_leader_loss_reply_delay="${run_id}-move-delay-${round}"
    relocate_leader_loss_destination_host="${destination_host}"
    node_fault_netem_start "${round_dir}" "${relocate_leader_loss_reply_delay}" "${destination_host}" node \
        "${leader_address}" "${relocate_leader_loss_reply_delay_lifetime}" \
        "${relocate_leader_loss_reply_delay_effect}" delay --time "${relocate_leader_loss_reply_delay_ms}"

    phase "relocate leader loss: round ${round}: RELOCATE from ${source} onto ${destination} and SIGKILL of the leader ${leader_host} (${relocate_leader_loss_point})"
    relocate_leader_loss_requested_ms=""
    relocate_leader_loss_decided_ms=""
    node_fault_kill "${round_dir}" "${leader_host}" "${outage_seconds}" relocate_leader_loss_before_kill \
        relocate_leader_loss_lift_delay
    local killed_ns
    killed_ns="$(jq -rs '[.[] | select(.Action == "kill") | .timeNano] | first // empty' \
        "${round_dir}/kill-events-${leader_host}.ndjson" 2>/dev/null)" || killed_ns=""
    [[ "${killed_ns}" =~ ^[0-9]+$ ]] || killed_ns="${node_fault_since_ns}"

    failure_category=controller
    wait "${relocate_leader_loss_output_pid}" || true
    relocate_leader_loss_snapshot "${round_dir}" after-restart \
        || relocate_leader_loss_fail controller "the counters after round ${round}'s restart could not be read"
    relocate_leader_loss_lifetime_open "${leader_host}" "${round_dir}/negative-outcomes-after-restart-${leader_host}.json"
    events_observer_restart "${case_dir}" "${leader_host}" "${killed_ns}" \
        || relocate_leader_loss_fail controller "the error-event observer of ${leader_host} did not attach again after round ${round}"

    phase "relocate leader loss: round ${round}: the RELOCATE's answer and the cluster settle"
    failure_category=product
    wait "${relocate_leader_loss_relocate_pid}" || true
    [[ -s "${round_dir}/relocate.exit" ]] \
        || relocate_leader_loss_fail controller "the RELOCATE of round ${round} recorded no outcome"
    local settled=true
    local after_schedule="${round_dir}/after/schedule.json"
    if ! wait_for "settled cluster after round ${round}" "${relocate_leader_loss_settle_bound}" \
        relocate_leader_loss_settled "${round_dir}/after"; then
        settled=false
        recovery_finding "${case_dir}" "the cluster did not settle within ${relocate_leader_loss_settle_bound}s of round ${round}'s leader loss; see relocate-leader-loss/round-${round}/after"
        # Where the units ended still judges the answer: read once more through the destination.
        after_schedule="${round_dir}/after/unsettled-schedule.json"
        if relocate_leader_loss_status "$(relocate_leader_loss_host "${destination}")" "${round_dir}/after/unsettled-status.txt"; then
            relocate_leader_loss_schedule "${round_dir}/after/unsettled-status.txt" >"${after_schedule}" \
                || printf '[]\n' >"${after_schedule}"
        else
            printf '[]\n' >"${after_schedule}"
        fi
    fi
    node_fault_check_events "${round_dir}"
    local owners_after
    owners_after="$(relocate_leader_loss_owners "${after_schedule}")"

    local output_at_request=null
    if [[ "$(<"${round_dir}/output-at-request.txt")" =~ ^[0-9]+$ ]]; then
        output_at_request="$(<"${round_dir}/output-at-request.txt")"
    fi
    local planned_delay_ms=null
    if [[ "${relocate_leader_loss_point}" == delay ]]; then
        planned_delay_ms="${relocate_leader_loss_delay_ms}"
    fi
    jq -nc --argjson round "${round}" --arg leader "${leader}" --arg source "${source}" \
        --arg destination "${destination}" --rawfile statement "${round_dir}/relocate-statement.txt" \
        --rawfile answer "${round_dir}/relocate-answer.txt" --argjson exit_code "$(<"${round_dir}/relocate.exit")" \
        --argjson attempts "$(<"${round_dir}/relocate.attempts")" \
        --argjson requested_ms "${relocate_leader_loss_requested_ms}" \
        --argjson answered_ms "$(<"${round_dir}/relocate.answered-ms")" \
        --argjson decided_ms "${relocate_leader_loss_decided_ms}" --argjson killed_ns "${killed_ns}" \
        --arg point "${relocate_leader_loss_point}" --argjson planned_delay_ms "${planned_delay_ms}" \
        --arg reached "${relocate_leader_loss_reached}" --argjson polls "${relocate_leader_loss_polls}" \
        --argjson owners_before "${owners_before}" --argjson owners_after "${owners_after}" \
        --argjson produced "$((round * ${#relocate_leader_loss_sources[@]} * relocate_leader_loss_records))" \
        --argjson output_at_request "${output_at_request}" --argjson settled "${settled}" '
        ($killed_ns / 1000000 | floor) as $killed_ms
        | {round: $round, leader: $leader, source: $source, destination: $destination,
           statement: ($statement | rtrimstr("\n")),
           kill: {point: $point, planned_delay_ms: $planned_delay_ms, reached: $reached, polls: $polls,
                  requested_ms: $requested_ms, decided_ms: $decided_ms, killed_ms: $killed_ms,
                  after_request_ms: ($killed_ms - $requested_ms),
                  during_move: ($killed_ms > $requested_ms and $killed_ms < $answered_ms),
                  after_switch: ($reached == "switched")},
           answer: {exit_code: $exit_code, attempts: $attempts, answered_ms: $answered_ms,
                    duration_ms: ($answered_ms - $requested_ms), text: $answer},
           owners_before: $owners_before, owners_after: $owners_after,
           records: {produced: $produced, output_at_request: $output_at_request,
                     in_motion_at_request: (if $output_at_request == null then null
                                            else $produced - $output_at_request end)},
           settled: $settled}' >>"${case_dir}/rounds.ndjson"
    printf 'round %s: RELOCATE onto %s answered %s with exit %s; the kill landed %sms after the request (%s); units now %s\n' \
        "${round}" "${destination}" "$(head -n 1 "${round_dir}/relocate-answer.txt")" \
        "$(<"${round_dir}/relocate.exit")" \
        "$(jq -r '.kill.after_request_ms' <<<"$(tail -n 1 "${case_dir}/rounds.ndjson")")" \
        "${relocate_leader_loss_reached}" "${owners_after}"
    relocate_leader_loss_round_settled="${settled}"
}

# True once both sources committed through their topic's end and every record of the first ROUNDS
# rounds reached the output topic, with the window result of every pair of them: a round sends
# RECORDS from each source, so it adds twice that many outputs and RECORDS window results.
relocate_leader_loss_delivered_through() {
    local rounds="$1"
    # Each observation is appended here when given, so a round that never sees its records delivered
    # shows which source or output stopped short.
    local observations="${2:-}"
    local source topic end committed
    local -A ends=() commits=()
    for source in acked unacked; do
        topic="chaos_move_${source}_input"
        end="$(topic_end_offset "${topic}")" || return 1
        ends[${source}]="${end}"
        # A source that sent nothing has nothing to confirm, and its group may not exist yet.
        if ((end > 0)); then
            committed="$(burst_load_committed "chaos_move_${source}" "${topic}")" || return 1
            commits[${source}]="${committed}"
        else
            commits[${source}]=0
        fi
    done
    local output_end windows_end
    output_end="$(topic_end_offset "${relocate_leader_loss_output_topic}")" || return 1
    windows_end="$(topic_end_offset "${relocate_leader_loss_window_topic}")" || return 1
    if [[ -n "${observations}" ]]; then
        jq -nc --argjson at_ms "$(epoch_ms)" --argjson rounds "${rounds}" \
            --argjson acked_end "${ends[acked]}" --argjson acked_committed "${commits[acked]}" \
            --argjson unacked_end "${ends[unacked]}" --argjson unacked_committed "${commits[unacked]}" \
            --argjson output_end "${output_end}" --argjson windows_end "${windows_end}" \
            '{at_ms: $at_ms, rounds: $rounds, acked_end: $acked_end, acked_committed: $acked_committed,
              unacked_end: $unacked_end, unacked_committed: $unacked_committed,
              output_end: $output_end, windows_end: $windows_end}' >>"${observations}"
    fi
    ((commits[acked] == ends[acked] && commits[unacked] == ends[unacked])) || return 1
    ((output_end >= rounds * 2 * relocate_leader_loss_records)) || return 1
    ((windows_end >= rounds * relocate_leader_loss_records))
}

# True once both sources committed through their topic's end and neither output has moved for three
# observations in a row, five seconds apart. Appends every observation to CASE_DIR/settle.ndjson.
relocate_leader_loss_settled_ends=()
relocate_leader_loss_ledgers_settled() {
    local case_dir="$1"
    local acked_end unacked_end acked_committed unacked_committed output_end windows_end
    acked_end="$(topic_end_offset chaos_move_acked_input)" || return 1
    unacked_end="$(topic_end_offset chaos_move_unacked_input)" || return 1
    acked_committed="$(burst_load_committed chaos_move_acked chaos_move_acked_input)" || return 1
    unacked_committed="$(burst_load_committed chaos_move_unacked chaos_move_unacked_input)" || return 1
    output_end="$(topic_end_offset "${relocate_leader_loss_output_topic}")" || return 1
    windows_end="$(topic_end_offset "${relocate_leader_loss_window_topic}")" || return 1
    relocate_leader_loss_settled_ends+=("${output_end}/${windows_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson acked_end "${acked_end}" --argjson unacked_end "${unacked_end}" \
        --argjson acked_committed "${acked_committed}" --argjson unacked_committed "${unacked_committed}" \
        --argjson output_end "${output_end}" --argjson windows_end "${windows_end}" \
        '{at_ms: $at_ms, acked_end: $acked_end, acked_committed: $acked_committed,
          unacked_end: $unacked_end, unacked_committed: $unacked_committed, output_end: $output_end,
          windows_end: $windows_end}' >>"${case_dir}/settle.ndjson"
    local count="${#relocate_leader_loss_settled_ends[@]}"
    if ((acked_committed != acked_end || unacked_committed != unacked_end || count < 3)); then
        sleep 4
        return 1
    fi
    if [[ "${relocate_leader_loss_settled_ends[$((count - 1))]}" != "${relocate_leader_loss_settled_ends[$((count - 2))]}" \
        || "${relocate_leader_loss_settled_ends[$((count - 2))]}" != "${relocate_leader_loss_settled_ends[$((count - 3))]}" ]]; then
        sleep 4
        return 1
    fi
}

# Keeps what every node logged since the scenario began, its runs before and after each kill.
relocate_leader_loss_node_logs() {
    local case_dir="$1"
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 30 docker logs --since "${relocate_leader_loss_since}" "${container_id}" \
            >"${case_dir}/node-${host}.log" 2>&1 || return 1
    done
}

# Reads all of TOPIC into OUTPUT, which must then hold exactly its end offset of records.
relocate_leader_loss_read_topic() {
    local topic="$1"
    local output="$2"
    local end
    end="$(topic_end_offset "${topic}")" || return 1
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end}" \
            >"${output}" 2>"${output%.ndjson}.stderr" || return 1
    else
        : >"${output}"
    fi
    [[ "$(wc -l <"${output}")" -eq "${end}" ]]
}

# Judges the scenario and records every symptom as a recovery finding.
relocate_leader_loss_verify() {
    local case_dir="$1"
    phase 'relocate leader loss: verdict'
    local source
    for source in "${relocate_leader_loss_sources[@]}"; do
        burst_load_accepted "relocate-leader-loss-${source}" "$(relocate_leader_loss_topic "${source}")" \
            "${artifact_dir}/traffic/relocate-leader-loss-${source}-accepted.ndjson" \
            || relocate_leader_loss_fail controller "the accepted-input ledger of the ${source} source could not be read"
    done
    relocate_leader_loss_read_topic "${relocate_leader_loss_output_topic}" \
        "${artifact_dir}/traffic/${relocate_leader_loss_output_topic}.ndjson" \
        || relocate_leader_loss_fail controller 'the relocate-leader-loss output could not be read whole'
    relocate_leader_loss_read_topic "${relocate_leader_loss_window_topic}" \
        "${artifact_dir}/traffic/${relocate_leader_loss_window_topic}.ndjson" \
        || relocate_leader_loss_fail controller 'the relocate-leader-loss window results could not be read whole'
    local event_args=(--events-window "${case_dir}/events-window.json")
    local host
    for host in "${node_hosts[@]}"; do
        event_args+=(--events "${case_dir}/events-${host}.log")
    done
    if [[ -s "${case_dir}/events-kills.ndjson" ]]; then
        local kill_host kill_start kill_end
        while IFS=$'\t' read -r kill_host kill_start kill_end; do
            event_args+=(--declared-kill "${kill_host}" "${kill_start}" "${kill_end}")
        done < <(jq -r '"\(.host)\t\(.start_ns)\t\(.end_ns)"' "${case_dir}/events-kills.ndjson")
    fi
    local notice
    for notice in ${relocate_leader_loss_expected_notices[@]+"${relocate_leader_loss_expected_notices[@]}"}; do
        event_args+=(--expected-error-event "${notice}")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" \
        --output "${artifact_dir}/traffic/${relocate_leader_loss_output_topic}.ndjson" \
        --source "acked=${artifact_dir}/traffic/relocate-leader-loss-acked-accepted.ndjson" \
        --source "unacked=${artifact_dir}/traffic/relocate-leader-loss-unacked-accepted.ndjson" \
        ${relocate_leader_loss_lifetime_args[@]+"${relocate_leader_loss_lifetime_args[@]}"} "${event_args[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || relocate_leader_loss_fail observation "the strict delivery evidence cannot be judged; see relocate-leader-loss/delivery.txt"
    status=0
    "${script_dir}/verify-relocate-leader-loss.sh" --delivery "${case_dir}/delivery.json" \
        --windows "${artifact_dir}/traffic/${relocate_leader_loss_window_topic}.ndjson" \
        --source "acked=${artifact_dir}/traffic/relocate-leader-loss-acked-accepted.ndjson" \
        --source "unacked=${artifact_dir}/traffic/relocate-leader-loss-unacked-accepted.ndjson" \
        --rounds "${case_dir}/rounds.ndjson" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || relocate_leader_loss_fail controller "the relocate-leader-loss verdict cannot be judged; see relocate-leader-loss/verdict.txt"
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "relocate-leader-loss/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, rounds, missing, repeated, unknown,
            repeated_pairs, crossed_branches, exit_codes} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)); then
        if [[ "${relocate_leader_loss_settled_within_bound}" != true ]]; then
            relocate_leader_loss_fail observation "the sources did not settle within ${relocate_leader_loss_ledger_bound}s after the rounds; see relocate-leader-loss/settle.ndjson"
        fi
        # A pass establishes something only when a kill met a move that had not answered yet.
        jq -e -s 'any(.[]; .kill.during_move)' "${case_dir}/rounds.ndjson" >/dev/null \
            || relocate_leader_loss_fail injection 'no round killed the leader before its RELOCATE answered; see relocate-leader-loss/rounds.ndjson'
    fi
}

run_relocate_leader_loss() {
    local case_dir="${artifact_dir}/relocate-leader-loss"
    relocate_leader_loss_case_dir="${case_dir}"
    mkdir -p "${case_dir}"
    [[ "${node_count}" == 3 ]] || relocate_leader_loss_fail setup 'relocate-leader-loss requires three nodes'
    recovery_traffic_startup "${case_dir}"
    relocate_leader_loss_settled_within_bound=false
    relocate_leader_loss_since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

    failure_category=controller
    phase 'relocate leader loss: kill plan'
    jq -n --argjson seed "${relocate_leader_loss_seed}" --argjson rounds "${relocate_leader_loss_rounds}" \
        -f "${script_dir}/relocate-leader-loss-plan.jq" >"${case_dir}/kill-plan.json" \
        || relocate_leader_loss_fail controller 'the kill plan could not be drawn from the seed'
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.relocate_leader_loss.plan = {file: "relocate-leader-loss/kill-plan.json", steps: $plan[0].steps}' \
        --slurpfile plan "${case_dir}/kill-plan.json"
    printf 'relocate-leader-loss plan: seed %s, %s rounds: %s\n' "${relocate_leader_loss_seed}" \
        "${relocate_leader_loss_rounds}" "$(jq -c '[.steps[] | .point + (if .delay_ms == null then "" else " \(.delay_ms)ms" end)]' "${case_dir}/kill-plan.json")"
    local notice
    for notice in ${relocate_leader_loss_expected_notices[@]+"${relocate_leader_loss_expected_notices[@]}"}; do
        [[ "${notice}" == '[events] control plane '* ]] \
            || relocate_leader_loss_fail controller "an expected notice must name a control-plane notice, never a data-plane one: ${notice}"
    done

    phase 'relocate leader loss: error-event observers'
    events_observer_prepare "${case_dir}" \
        || relocate_leader_loss_fail controller 'the error-event observers'"'"' quiet domain could not be created; see relocate-leader-loss/observer-*.txt'
    events_observer_start "${case_dir}" \
        || relocate_leader_loss_fail controller 'the error-event observers did not attach'

    failure_category=product
    phase 'relocate leader loss: graph installation and START'
    cli_command "CREATE UNPACED DOMAIN ${relocate_leader_loss_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || relocate_leader_loss_fail product "the domain ${relocate_leader_loss_domain} could not be created"
    run_cli "${relocate_leader_loss_domain}" "$(<"${script_dir}/fixtures/relocate-leader-loss.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || relocate_leader_loss_fail product 'the relocate-leader-loss graph could not be installed; see relocate-leader-loss/configure-plexus.txt'
    cp "${script_dir}/fixtures/relocate-leader-loss.plexus" "${artifact_dir}/fixtures/relocate-leader-loss.plexus"
    run_cli "${relocate_leader_loss_domain}" 'START;' >"${case_dir}/start.txt" 2>&1 \
        || relocate_leader_loss_fail product "START of ${relocate_leader_loss_domain} was not acknowledged; see relocate-leader-loss/start.txt"

    phase 'relocate leader loss: the graph on one follower'
    wait_for 'settled cluster before the placement' "${relocate_leader_loss_settle_bound}" \
        relocate_leader_loss_settled "${case_dir}/placement-before" \
        || relocate_leader_loss_fail product 'the cluster did not settle before the placement; see relocate-leader-loss/placement-before'
    local leader follower=""
    leader="$(<"${case_dir}/placement-before/leader.txt")"
    local node
    for node in "${node_names[@]}"; do
        if [[ "${node}" != "${leader}" ]]; then
            follower="${node}"
            break
        fi
    done
    local selection
    selection="$(printf '%s, ' "${relocate_leader_loss_entities[@]}")"
    relocate_leader_loss_cli "${relocate_leader_loss_domain}" "$(relocate_leader_loss_host "${follower}")" \
        "RELOCATE ${selection%, } ONTO NODE ${follower} FOLLOW PREFERENCES;" >"${case_dir}/placement.txt" 2>&1 \
        || relocate_leader_loss_fail product "the graph could not be placed on ${follower}; see relocate-leader-loss/placement.txt"
    wait_for "every unit of ${relocate_leader_loss_domain} on ${follower}" "${relocate_leader_loss_placement_bound}" \
        relocate_leader_loss_on_follower "${case_dir}/placement" "${follower}" \
        || relocate_leader_loss_fail product "the graph did not report ${follower} as the owner of every unit; see relocate-leader-loss/placement"

    phase 'relocate leader loss: counters at the start'
    failure_category=controller
    relocate_leader_loss_snapshot "${case_dir}" start \
        || relocate_leader_loss_fail controller 'the counters at the start could not be read'
    local host
    for host in "${node_hosts[@]}"; do
        relocate_leader_loss_lifetime_open "${host}" "${case_dir}/negative-outcomes-start-${host}.json"
    done

    local round
    for ((round = 1; round <= relocate_leader_loss_rounds; round++)); do
        relocate_leader_loss_round "${case_dir}" "${round}"
        [[ "${relocate_leader_loss_round_settled}" == true ]] || break
    done

    phase 'relocate leader loss: both ledgers settle'
    failure_category=product
    relocate_leader_loss_settled_ends=()
    if wait_for 'both sources confirmed and both outputs settled' "${relocate_leader_loss_ledger_bound}" \
        relocate_leader_loss_ledgers_settled "${case_dir}"; then
        relocate_leader_loss_settled_within_bound=true
    fi

    failure_category=controller
    relocate_leader_loss_snapshot "${case_dir}" end \
        || relocate_leader_loss_fail controller 'the counters at the end could not be read'
    for host in "${node_hosts[@]}"; do
        relocate_leader_loss_lifetime_close "${host}" "${case_dir}/negative-outcomes-end-${host}.json" 'the end of the run'
    done
    events_observer_collect "${case_dir}" \
        || relocate_leader_loss_fail controller 'the error-event observers'"'"' transcripts could not be read'
    relocate_leader_loss_node_logs "${case_dir}" \
        || relocate_leader_loss_fail controller 'the node logs could not be read'
    check_support_containers

    failure_category=product
    relocate_leader_loss_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${relocate_leader_loss_domain}" --argjson seed "${relocate_leader_loss_seed}" \
        --argjson rounds "${relocate_leader_loss_rounds}" --argjson records "${relocate_leader_loss_records}" \
        --argjson settled "${relocate_leader_loss_settled_within_bound}" \
        --slurpfile plan "${case_dir}/kill-plan.json" --slurpfile played "${case_dir}/rounds.ndjson" \
        --slurpfile verdict "${case_dir}/verdict.json" '
        {domain: $domain, seed: $seed, rounds: $rounds, rounds_played: ($played | length),
         records_per_source_per_round: $records, plan: $plan[0].steps,
         kills_during_move: ([$played[] | select(.kill.during_move)] | length),
         kills_after_switch_during_move: ([$played[] | select(.kill.during_move and .kill.after_switch)] | length),
         round_summaries: [$played[] | {round, leader, source, destination, point: .kill.point,
                                         reached: .kill.reached, after_request_ms: .kill.after_request_ms,
                                         during_move: .kill.during_move, exit_code: .answer.exit_code,
                                         owners_after, settled}],
         settled: $settled, verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
         evidence: {verdict: "relocate-leader-loss/verdict.json", delivery: "relocate-leader-loss/delivery.json",
                    rounds: "relocate-leader-loss/rounds.ndjson", lifetimes: "relocate-leader-loss/lifetimes.ndjson",
                    declared_kills: "relocate-leader-loss/events-kills.ndjson", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/relocate-leader-loss-progress.json"
}
