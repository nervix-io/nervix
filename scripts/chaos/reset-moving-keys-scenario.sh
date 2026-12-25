#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# reset-moving-keys scenario: resets of a WASM processor's state while the partitions of its
# parametrizer take customers over from each other, judged by what the processor counts from then on.
#
# The domain chaos_reset installs fixtures/reset-moving-keys.plexus. An acknowledged Kafka source and
# one without acknowledgements each feed 192 customers into one parametrizer, and a WASM guest counts
# every customer's readings. Each round changes the partition count between four and six, which moves
# two customers of three, and resets the counter while its partitions take them over:
#
#   change     ALTER PARAMETRIZER to the round's count
#   greetings  one greeting of every customer, through a relay of its own
#   crossing   one reading of every customer, all of them at once, and RESET WASM PROCESSOR for all
#              branches at about the same moment
#   after      one more reading of every customer, once the reset reported success
#   end        the change ends
#
# The first record of a moved customer waits for two partitions. The parametrizer's new partition
# takes the customer over first, one customer after another, and the counter's follows, so a reset
# would rarely find the counter behind. The greetings settle the first half beforehand. The crossing
# readings then reach the counter together, and most of the moved customers are still on their way to
# its new partitions when it prepares the reset.
#
# When that is depends on the host. The producers and the CLI are up before either begins, so only
# the time between the readings and the reset counts, and each round corrects it by what the reset of
# the one before it found: one that found every moved customer settled comes earlier next time, and
# one that found none later. The resets go on until three came while customers moved, for six rounds at
# most.
#
# Rounds without a reset follow. The count changes to six, to four and to six again, and every
# customer sends one reading after each change. Partitions 4 and 5 exist only under the larger count,
# and each change to it makes them anew. So a third of the customers go to a younger partition, come
# back to an older one and go to a younger one again, and what they count on the way goes along.
#
# The verdict is strict. In each round with a reset every customer's count begins again at one exactly
# once, with the crossing reading or with the one after it, and otherwise goes up by one with every
# reading. A count that does not begin again has kept the state from before the reset. A count that
# begins again more than once, or in a round without a reset, has lost state the counter had kept.
# Every reading and every greeting arrives exactly once, no record is negatively acknowledged, and
# every change ends. A round that breaks one of these in a way that keeps readings from arriving is
# the last one the run makes.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

reset_keys_domain=chaos_reset
reset_keys_sources=(ack no_ack)
reset_keys_counts_topic=chaos_reset_counts
reset_keys_greetings_topic=chaos_reset_greetings
# The customers of both sources together.
reset_keys_customers=384
# The two partition counts the rounds change between. The graph starts with the first.
reset_keys_counts=(4 6)
# The counts the rounds without a reset change to, except for one that is already in force.
reset_keys_return_counts=(6 4 6)
# How many resets have to come while customers move, and how many rounds the run makes for that.
reset_keys_meetings=3
reset_keys_round_limit=6
# How long after the crossing readings the first round's reset begins, and by how much a round corrects
# that, in milliseconds. A negative time lets the reset begin first.
reset_keys_first_delay_ms=0
reset_keys_correction_ms=300
# The longest records may take to arrive, a reset to answer, and a change to end after its readings
# arrived. A healthy domain needs a few seconds for each, and on a busy host half a minute.
reset_keys_settle_bound=120
reset_keys_reset_bound=120
reset_keys_end_bound=60
# A description waits for the owner of every partition.
reset_keys_describe_bound=20
# How long the run waits for a late repetition after the last reading, and for the readings after a
# reset when the crossing ones did not all arrive.
reset_keys_quiet_seconds=10
# The number of the next record every customer sends, and the readings sent so far.
reset_keys_sequence=0
reset_keys_readings=0

reset_keys_fail() {
    recovery_fail "$@"
}

reset_keys_cli() {
    run_cli "${reset_keys_domain}" "$1"
}

reset_keys_phase() {
    phase "reset moving keys: $1"
}

# Creates the domain, installs and starts its graph, and reads the counters the verdict begins with.
reset_keys_install() {
    local case_dir="$1"
    reset_keys_phase 'install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${reset_keys_domain};" >"${case_dir}/create-domain.txt" 2>&1
    reset_keys_cli 'CREATE RESOURCE chaos_counter_guest;' >"${case_dir}/create-resource.txt" 2>&1
    recovery_upload_resource "${case_dir}" "${reset_keys_domain}" chaos_counter_guest \
        wasm processors/branch-counter.wat 1
    cp "${script_dir}/fixtures/reset-moving-keys.plexus" "${artifact_dir}/fixtures/reset-moving-keys.plexus"
    reset_keys_cli "$(<"${artifact_dir}/fixtures/reset-moving-keys.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || reset_keys_fail product 'the reset-moving-keys graph could not be installed; see reset-moving-keys/configure-plexus.txt'
    reset_keys_cli 'START;' >"${case_dir}/start.txt" 2>&1
    reset_keys_negative_snapshot "${case_dir}" before
}

reset_keys_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || reset_keys_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${reset_keys_domain}" \
        --ingestor counter_ack --ingestor counter_no_ack --ingestor greeting_in \
        --emitter counted_readings_out --emitter greetings_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || reset_keys_fail observation "could not read the negative-outcome counters ${label}"
}

# Prints the next record of every customer of SOURCE, while the parametrizer has COUNT partitions. The
# customers are those of the traded-keys scenario, whose partitions are known. The counter's guest
# reads one more column, which names the source.
reset_keys_records() {
    local source="$1"
    local count="$2"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" --arg customers all \
        --argjson sequence "${reset_keys_sequence}" --argjson partitions "${count}" \
        -f "${script_dir}/fixtures/generate-traded-keys.jq" | jq -c --arg source "${source}" '. + {source: $source}'
}

# Writes the next reading of every customer of SOURCE to its fixture and prints the fixture's path.
reset_keys_fixture() {
    local fixture="${artifact_dir}/fixtures/reset-moving-keys-$1-${reset_keys_sequence}.ndjson"
    reset_keys_records "$1" "$2" >"${fixture}"
    printf '%s\n' "${fixture}"
}

# Counts the readings every customer just sent.
reset_keys_sent() {
    reset_keys_sequence=$((reset_keys_sequence + 1))
    reset_keys_readings=$((reset_keys_readings + reset_keys_customers))
}

# Produces the next reading of every customer, while the parametrizer has COUNT partitions.
reset_keys_send() {
    local count="$1"
    local source
    for source in "${reset_keys_sources[@]}"; do
        burst_load_produce "reset-moving-keys-${source}" "chaos_reset_${source}_input" \
            "$(reset_keys_fixture "${source}" "${count}")"
    done
    reset_keys_sent
}

# True once FILE, which it reads from TOPIC, holds EXPECTED different records. A record can come out
# more than once, so the end of the topic says nothing about how many arrived.
reset_keys_arrived() {
    local topic="$1"
    local file="$2"
    local expected="$3"
    burst_load_read_topic "${topic}" "${file}" 2>/dev/null || return 1
    jq -es --argjson expected "${expected}" 'map(.event_id) | unique | length >= $expected' "${file}" >/dev/null
}

# Waits until every reading so far came out of the counter, for BOUND seconds at most.
reset_keys_settle() {
    local case_dir="$1"
    local bound="$2"
    wait_for "the ${reset_keys_readings} readings so far counted" "${bound}" \
        reset_keys_arrived "${reset_keys_counts_topic}" "${case_dir}/counts.ndjson" "${reset_keys_readings}"
}

# Sends a greeting of every customer and waits until all of them passed their relay.
reset_keys_greet() {
    local case_dir="$1"
    local round="$2"
    local count="$3"
    local fixture="${artifact_dir}/fixtures/reset-moving-keys-greeting-${reset_keys_sequence}.ndjson"
    local source
    for source in "${reset_keys_sources[@]}"; do
        reset_keys_records "${source}" "${count}"
    done >"${fixture}"
    burst_load_produce reset-moving-keys-greeting chaos_reset_greeting_input "${fixture}"
    reset_keys_sequence=$((reset_keys_sequence + 1))
    wait_for "the greetings of round ${round}" "${reset_keys_settle_bound}" \
        reset_keys_arrived "${reset_keys_greetings_topic}" "${case_dir}/greetings.ndjson" \
        $((round * reset_keys_customers))
}

# Prints MS milliseconds in the seconds sleep takes, and no time for a negative number of them.
reset_keys_seconds() {
    local ms="$1"
    ((ms > 0)) || ms=0
    printf '%d.%03d\n' $((ms / 1000)) $((ms % 1000))
}

# Resets the counter for all branches, SECONDS after it printed to ROUND_DIR/reset.txt that the CLI is
# up. Fails unless the reset reports success.
reset_keys_reset() {
    local round_dir="$1"
    local seconds="$2"
    local compose_call_timeout="${reset_keys_reset_bound}"
    # The expansions belong to the shell in the container.
    # shellcheck disable=SC2016
    helper_request admin sh -c '
        printf "the readings may leave\n"
        sleep "$1"
        shift
        exec nervix-cli "$@"
    ' reset "${seconds}" --server "http://${cli_host}:47391" --domain "${reset_keys_domain}" \
        --password "${CHAOS_PASSWORD}" --command 'RESET WASM PROCESSOR reading_counter STATE FOR ALL BRANCHES;' \
        >"${round_dir}/reset.txt" 2>&1 || return 1
    ! grep -Fq 'Error:' "${round_dir}/reset.txt"
}

reset_keys_producers_hold() {
    local source
    for source in "${reset_keys_sources[@]}"; do
        burst_load_holds "reset-moving-keys-${source}" || return 1
    done
}

# Sends the crossing reading of every customer, while the parametrizer has COUNT partitions, and resets
# the counter DELAY_MS milliseconds after they left. Returns nonzero when the reset did not succeed.
reset_keys_cross() {
    local round_dir="$1"
    local count="$2"
    local delay_ms="$3"
    local release="${round_dir}/release"
    local producers=()
    local source
    for source in "${reset_keys_sources[@]}"; do
        (
            trap - EXIT INT TERM HUP
            burst_load_produce "reset-moving-keys-${source}" "chaos_reset_${source}_input" \
                "$(reset_keys_fixture "${source}" "${count}")" held "${release}"
        ) &
        producers+=("$!")
    done
    wait_for 'the producers of the crossing readings' 60 reset_keys_producers_hold \
        || reset_keys_fail controller 'the producers of the crossing readings did not start'
    (
        trap - EXIT INT TERM HUP
        reset_keys_reset "${round_dir}" "$(reset_keys_seconds "${delay_ms}")"
    ) &
    local reset="$!"
    until grep -Fxqs 'the readings may leave' "${round_dir}/reset.txt"; do
        kill -0 "${reset}" 2>/dev/null \
            || reset_keys_fail controller "the reset's CLI did not start; see ${round_dir#"${artifact_dir}/"}/reset.txt"
        sleep 0.02
    done
    sleep "$(reset_keys_seconds $((-delay_ms)))"
    : >"${release}"
    local producer
    for producer in "${producers[@]}"; do
        wait "${producer}" || reset_keys_fail controller 'the crossing readings could not be sent'
    done
    reset_keys_sent
    wait "${reset}"
}

# True once the parametrizer reports COUNT partitions and that the change to them ended. FILE keeps
# the answer.
reset_keys_change_ended() {
    local count="$1"
    local file="$2"
    local compose_call_timeout="${reset_keys_describe_bound}"
    reset_keys_cli 'DESCRIBE PARAMETRIZER by_counter_key;' >"${file}" 2>&1 || return 1
    recovery_count_change_ended "${file}" "${count}"
}

# Makes round ROUND: the change to COUNT partitions and the reset, DELAY_MS milliseconds after the
# crossing readings. A round whose DELAY_MS is null has no reset, and so neither greetings nor crossing
# readings. Appends to CASE_DIR/rounds.ndjson the numbers of its records and what the verdict judges the
# round by: whether the reset succeeded, whether all readings arrived, and whether the change ended.
# Returns nonzero when one of the three did not, which ends the rounds.
reset_keys_round() {
    local case_dir="$1"
    local round="$2"
    local count="$3"
    local delay_ms="$4"
    local round_dir="${case_dir}/round-${round}"
    mkdir -p "${round_dir}"
    reset_keys_phase "round ${round}, change to ${count} partitions"
    failure_category=product
    reset_keys_cli "ALTER PARAMETRIZER by_counter_key SET PARTITIONS ${count};" >"${round_dir}/alter.txt" 2>&1 \
        || reset_keys_fail product "the change to ${count} partitions was refused; see reset-moving-keys/round-${round}/alter.txt"
    local greeting=null
    local crossing=null
    local reset=null
    local delivered=true
    if [[ "${delay_ms}" == null ]]; then
        reset_keys_phase "round ${round}, readings after the change"
    else
        greeting="${reset_keys_sequence}"
        reset_keys_greet "${case_dir}" "${round}" "${count}" \
            || reset_keys_fail product "the greetings of round ${round} did not arrive; see reset-moving-keys/greetings.ndjson"

        reset_keys_phase "round ${round}, reset"
        failure_category=product
        crossing="${reset_keys_sequence}"
        reset=true
        reset_keys_cross "${round_dir}" "${count}" "${delay_ms}" || reset=false
        reset_keys_settle "${case_dir}" "${reset_keys_settle_bound}" || delivered=false

        reset_keys_phase "round ${round}, readings after the reset"
    fi
    local after="${reset_keys_sequence}"
    reset_keys_send "${count}"
    local ended=true
    if [[ "${delivered}" == true ]]; then
        reset_keys_settle "${case_dir}" "${reset_keys_settle_bound}" || delivered=false
        wait_for "the change to ${count} partitions ended" "${reset_keys_end_bound}" \
            reset_keys_change_ended "${count}" "${round_dir}/parametrizer.txt" || ended=false
    else
        # The readings after the reset still show what became of the customers they can reach.
        reset_keys_settle "${case_dir}" "${reset_keys_quiet_seconds}" || true
        ended=null
    fi
    jq -nc --argjson round "${round}" --argjson count "${count}" --argjson delay_ms "${delay_ms}" \
        --argjson greeting "${greeting}" --argjson crossing "${crossing}" --argjson after "${after}" \
        --argjson reset "${reset}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        '{round: $round, count: $count, delay_ms: $delay_ms, greeting: $greeting, crossing: $crossing,
          after: $after, reset: $reset, delivered: $delivered, ended: $ended}' >>"${case_dir}/rounds.ndjson"
    [[ "${reset}" != false && "${delivered}" == true && "${ended}" == true ]]
}

# Judges the rounds so far into CASE_DIR/judged-rounds.json, from the readings the run last read.
reset_keys_judge() {
    local case_dir="$1"
    jq -n --slurpfile rounds "${case_dir}/rounds.ndjson" --slurpfile counts "${case_dir}/counts.ndjson" \
        -f "${script_dir}/judge-reset-rounds.jq" >"${case_dir}/judged-rounds.json" \
        || reset_keys_fail observation 'could not judge the rounds of the reset-moving-keys evidence'
}

# Makes rounds with a reset until enough of them came while customers moved, a round broke, or the run
# made as many as it may.
reset_keys_make_rounds() {
    local case_dir="$1"
    local delay_ms="${reset_keys_first_delay_ms}"
    local round=0
    local meetings=0
    local came
    while ((meetings < reset_keys_meetings && round < reset_keys_round_limit)); do
        round=$((round + 1))
        reset_keys_round "${case_dir}" "${round}" "${reset_keys_counts[round % 2]}" "${delay_ms}" || return 0
        reset_keys_judge "${case_dir}"
        came="$(jq -r '.[-1].reset_came' "${case_dir}/judged-rounds.json")"
        printf 'the reset of round %d came %s\n' "${round}" "${came}"
        case "${came}" in
            while-moving) meetings=$((meetings + 1)) ;;
            too-early) delay_ms=$((delay_ms + reset_keys_correction_ms)) ;;
            too-late) delay_ms=$((delay_ms - reset_keys_correction_ms)) ;;
        esac
    done
}

# Makes the rounds without a reset, unless a round broke before them.
reset_keys_make_returns() {
    local case_dir="$1"
    local last
    last="$(tail -n 1 "${case_dir}/rounds.ndjson")"
    jq -e '.reset and .delivered and .ended' <<<"${last}" >/dev/null || return 0
    local round
    round="$(jq '.round' <<<"${last}")"
    local in_force
    in_force="$(jq '.count' <<<"${last}")"
    local count
    for count in "${reset_keys_return_counts[@]}"; do
        ((count != in_force)) || continue
        round=$((round + 1))
        reset_keys_round "${case_dir}" "${round}" "${count}" null || return 0
        in_force="${count}"
    done
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
reset_keys_verify() {
    local case_dir="$1"
    reset_keys_phase 'verdict'
    failure_category=observation
    local source
    local arguments=()
    for source in "${reset_keys_sources[@]}" greeting; do
        burst_load_accepted "reset-moving-keys-${source}" "chaos_reset_${source}_input" \
            "${case_dir}/accepted-${source}.ndjson" \
            || reset_keys_fail observation "the accepted-input ledger of the ${source} source could not be read"
        arguments+=(--source "${source//_/-}=${case_dir}/accepted-${source}.ndjson")
    done
    burst_load_read_topic "${reset_keys_counts_topic}" "${case_dir}/counts.ndjson" \
        || reset_keys_fail observation 'the counted readings could not be read'
    burst_load_read_topic "${reset_keys_greetings_topic}" "${case_dir}/greetings.ndjson" \
        || reset_keys_fail observation 'the greetings could not be read'
    jq -c 'del(.branch_count)' "${case_dir}/counts.ndjson" "${case_dir}/greetings.ndjson" \
        >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" "${arguments[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || reset_keys_fail observation 'the delivery ledger could not be verified'
    reset_keys_judge "${case_dir}"
    jq -n --slurpfile judged "${case_dir}/judged-rounds.json" --slurpfile delivery "${case_dir}/delivery.json" \
        -f "${script_dir}/verify-reset-moving-keys.jq" >"${case_dir}/verdict.json" \
        || reset_keys_fail observation 'could not judge the reset-moving-keys evidence'
    jq -e '.verdict == "fail" or any(.rounds[]; .reset_came == "while-moving")' "${case_dir}/verdict.json" >/dev/null \
        || reset_keys_fail observation 'no reset came while customers moved, so the run shows nothing; see reset-moving-keys/verdict.json'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see reset-moving-keys/verdict.json"
    done < <(jq -r '.symptoms[]
        | .name + (if .round then " in round \(.round)" else "" end)
          + (if .customers then " for \(.customers | length) customers" else "" end)' "${case_dir}/verdict.json")
}

run_reset_moving_keys() {
    local case_dir="${artifact_dir}/reset-moving-keys"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    reset_keys_install "${case_dir}"

    reset_keys_phase 'the first readings'
    failure_category=product
    reset_keys_send "${reset_keys_counts[0]}"
    reset_keys_settle "${case_dir}" "${reset_keys_settle_bound}" \
        || reset_keys_fail product 'the first readings were not counted; see reset-moving-keys/counts.ndjson'
    reset_keys_make_rounds "${case_dir}"
    reset_keys_make_returns "${case_dir}"
    sleep "${reset_keys_quiet_seconds}"
    reset_keys_negative_snapshot "${case_dir}" after

    reset_keys_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/reset-moving-keys-progress.json"
}
