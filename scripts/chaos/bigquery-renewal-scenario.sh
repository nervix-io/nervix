#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# bigquery-renewal scenario: two BigQuery emitters share a client that names a service account, and
# their nodes renew its short-lived access while a caller posts readings and waits for each answer.
#
# The domain chaos_bigquery installs fixtures/bigquery-renewal.plexus: an HTTP ENDPOINT ingestor in
# MODE ACK, a relay, and two attached emitters that append the same readings to the tables Readings and
# Archive, so a post is answered once both tables hold its reading. The nodes reach Google's services
# by their own names (compose.bigquery-renewal.yaml). The account's token is due for renewal every
# fifteen seconds, and the machine's own token is a new one every half minute.
#
# While the posts go on, the run
#
#   1. waits for several renewals on node-2;
#   2. makes the IAM service unavailable until a renewal has failed several times;
#   3. takes the machines' permission to act as the account away until DESCRIBE EMITTER says so;
#   4. moves both emitters to node-3, which signs in as its own machine;
#   5. drains node-3.
#
# After each step the posts have to be answered again. The caller must notice nothing but a wait. The
# verdict (verify-bigquery-renewal.jq) requires that both tables hold every answered reading once and
# unchanged, that no token reached a service or came from a node it is not for, that no append stream
# outlived its token, that the emitters of a node shared each renewal, and that no node log, no metric
# and no answer of the CLI shows a token.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"
# shellcheck source=consumer-group.sh
source "${script_dir}/consumer-group.sh"

bigquery_renewal_domain=chaos_bigquery
bigquery_renewal_account=writer@nervix-test.iam.gserviceaccount.com
bigquery_renewal_emitters=(renewal_readings_out renewal_archive_out)
bigquery_renewal_tables=(Readings Archive)
# The caller's workers, and the readings it may post. The workers post at most sixteen readings a
# second and stop on the runner's word long before their input ends.
bigquery_renewal_workers=4
bigquery_renewal_records=16384
# Two emitters that renewed on their own would sign in within moments of each other. One shared renewal
# leaves fifteen seconds between two sign-ins of a node.
bigquery_renewal_spacing_seconds=10
# External bounds, in seconds.
bigquery_renewal_destination_bound=120
bigquery_renewal_placement_bound=60
bigquery_renewal_renewals_bound=120
bigquery_renewal_report_bound=60
bigquery_renewal_serving_bound=60
bigquery_renewal_load_bound=900

bigquery_renewal_cli() {
    run_cli "${bigquery_renewal_domain}" "$1"
}

# Runs a command of bigquery-tables.py.
bigquery_renewal_tables_client() {
    compose run --rm --no-deps -T bigquery-tables "$@" </dev/null
}

# Makes the local service take appends to the default stream of TABLE, and prints its answer.
bigquery_renewal_open_stream() {
    jq -cn --arg name "projects/nervix-test/datasets/chaos/tables/$1/streams/_default" '{name: $name}' \
        | compose run --rm --no-deps -T bigquery-streams
}

bigquery_renewal_service_ready() {
    bigquery_renewal_tables_client ready >/dev/null 2>&1
}

# --- What the ledgers say while the run goes on --------------------------------------------------

# Prints the NDJSON lines that SERVICE has written to its log so far. nginx logs its own start there.
bigquery_renewal_ledger() {
    local container_id
    container_id="$(owned_service_container "$1")" || return 1
    run_bounded 30 docker logs "${container_id}" 2>/dev/null | grep '^{'
}

bigquery_renewal_names_listening() {
    bigquery_renewal_ledger google-identity | jq -e -s 'any(.[]; .kind == "listening")' >/dev/null || return 1
    local container_id
    container_id="$(owned_service_container google-bigquery)" || return 1
    [[ "$(run_bounded 20 docker inspect --format '{{.State.Running}}' "${container_id}")" == true ]]
}

# True once the node of HOST has signed in COUNT times since SINCE_MS.
bigquery_renewal_signed_in() {
    bigquery_renewal_ledger google-identity \
        | jq -e -s --arg machine "$(node_address "$1")" --argjson count "$2" --argjson since "$3" '
            [.[] | select(.kind == "account_token" and .machine == $machine and .at_ms >= $since)]
            | length >= $count
        ' >/dev/null
}

# True once the IAM service has refused COUNT requests for REASON.
bigquery_renewal_refused() {
    bigquery_renewal_ledger google-identity \
        | jq -e -s --arg reason "$1" --argjson count "$2" '
            [.[] | select(.kind == "refused" and .reason == $reason)] | length >= $count
        ' >/dev/null
}

# How many posts the ledger FILE says were answered. Its last line may still be on its way.
bigquery_renewal_answered() {
    jq -nR '[inputs | fromjson? | select(.kind == "post" and .status == 200)] | length' "$1"
}

bigquery_renewal_progressed() {
    local answered
    answered="$(bigquery_renewal_answered "$1")" || return 1
    ((answered >= $2))
}

# Waits until the posts go on: eight more than until now have been answered.
bigquery_renewal_await_progress() {
    local posts="$1"
    local after="$2"
    local answered
    answered="$(bigquery_renewal_answered "${posts}")"
    wait_for "answered posts ${after}" "${bigquery_renewal_serving_bound}" \
        bigquery_renewal_progressed "${posts}" "$((answered + 8))" \
        || recovery_fail product "no post was answered ${after}"
}

# Keeps what DESCRIBE EMITTER says about both emitters in CASE_DIR/describe-LABEL-EMITTER.txt, and is
# true when each description has a line that begins with one of the TEXTs, for every TEXT.
bigquery_renewal_described() {
    local case_dir="$1"
    local label="$2"
    shift 2
    local emitter output text
    for emitter in "${bigquery_renewal_emitters[@]}"; do
        output="${case_dir}/describe-${label}-${emitter}.txt"
        bigquery_renewal_cli "DESCRIBE EMITTER ${emitter};" >"${output}" 2>&1 || return 1
        for text in "$@"; do
            grep -Eq "^${text}" "${output}" || return 1
        done
    done
}

# --- The run -------------------------------------------------------------------------------------

bigquery_renewal_start_services() {
    local case_dir="$1"
    phase 'bigquery renewal: start the local Google services'
    failure_category=controller
    compose up --detach google-bigquery >"${case_dir}/services-up.txt" 2>&1 \
        || recovery_fail controller 'the local Google services could not start; see bigquery-renewal/services-up.txt'
    wait_for 'the local BigQuery service' "${bigquery_renewal_destination_bound}" bigquery_renewal_service_ready \
        || recovery_fail controller 'the local BigQuery service carried out no query'
    wait_for "Google's names" "${bigquery_renewal_destination_bound}" bigquery_renewal_names_listening \
        || recovery_fail controller "the services behind Google's names did not start"
    bigquery_renewal_tables_client provision "${bigquery_renewal_tables[@]}" \
        || recovery_fail controller 'the tables could not be created'
    local table
    for table in "${bigquery_renewal_tables[@]}"; do
        bigquery_renewal_open_stream "${table}" >"${case_dir}/stream-${table}.txt" 2>&1 \
            || recovery_fail controller "the local service did not open the default stream; see bigquery-renewal/stream-${table}.txt"
    done
}

bigquery_renewal_install() {
    local case_dir="$1"
    phase 'bigquery renewal: configure the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${bigquery_renewal_domain};" >"${case_dir}/domain.txt"
    bigquery_renewal_cli "$(<"${script_dir}/fixtures/bigquery-renewal.plexus")" >"${case_dir}/configure.txt" 2>&1
    bigquery_renewal_cli 'START;' >"${case_dir}/start.txt" 2>&1
    bigquery_renewal_move "${case_dir}" first-placement node-2
}

# Moves both emitters to NODE and waits until they run there.
bigquery_renewal_move() {
    local case_dir="$1"
    local label="$2"
    local node="$3"
    local emitters
    printf -v emitters 'EMITTER %s, ' "${bigquery_renewal_emitters[@]}"
    bigquery_renewal_cli "RELOCATE ${emitters%, } ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${label}.txt" 2>&1
    wait_for "both emitters on ${node}" "${bigquery_renewal_placement_bound}" \
        bigquery_renewal_described "${case_dir}" "${label}" "owner: ${node}$" 'status: OK$' \
        || recovery_fail product "the emitters did not run on ${node}"
}

# Renews under load, holds the readings while the IAM service refuses, and goes on after each repair.
bigquery_renewal_through_refusals() {
    local case_dir="$1"
    local posts="$2"
    local control="${CHAOS_GOOGLE_DIR}/control"
    phase 'bigquery renewal: renew under load'
    wait_for 'four sign-ins of node-2' "${bigquery_renewal_renewals_bound}" bigquery_renewal_signed_in nervix-2 4 0 \
        || recovery_fail product 'node-2 did not renew its sign-in while the posts went on'
    bigquery_renewal_await_progress "${posts}" 'after the first renewals'

    phase 'bigquery renewal: renew while the IAM service is unavailable'
    : >"${control}/unavailable"
    wait_for 'renewals the unavailable service refused' "${bigquery_renewal_renewals_bound}" \
        bigquery_renewal_refused unavailable 4 \
        || recovery_fail product 'node-2 did not try to renew its sign-in again'
    wait_for 'the outage in DESCRIBE EMITTER' "${bigquery_renewal_report_bound}" \
        bigquery_renewal_described "${case_dir}" unavailable \
        "transient error: could not verify service account '${bigquery_renewal_account}'" \
        || recovery_fail product 'DESCRIBE EMITTER did not name the unavailable service'
    rm -f "${control}/unavailable"
    bigquery_renewal_await_progress "${posts}" 'after the IAM service answered again'

    phase 'bigquery renewal: renew while the machine may not act as the account'
    : >"${control}/denied"
    wait_for 'the refusal in DESCRIBE EMITTER' "${bigquery_renewal_renewals_bound}" \
        bigquery_renewal_described "${case_dir}" denied \
        "misconfigured: access to service account '${bigquery_renewal_account}' was refused" \
        || recovery_fail product 'DESCRIBE EMITTER did not name the withdrawn permission'
    rm -f "${control}/denied"
    bigquery_renewal_await_progress "${posts}" 'after the permission was given back'
}

# Moves both emitters to node-3 under load and drains it.
bigquery_renewal_through_moves() {
    local case_dir="$1"
    local posts="$2"
    phase 'bigquery renewal: move both emitters to node-3 under load'
    bigquery_renewal_move "${case_dir}" on-node-3 node-3
    wait_for 'two sign-ins of node-3' "${bigquery_renewal_renewals_bound}" bigquery_renewal_signed_in nervix-3 2 0 \
        || recovery_fail product 'node-3 did not sign in as its own machine'
    bigquery_renewal_await_progress "${posts}" 'after the move'

    phase 'bigquery renewal: drain node-3 under load'
    cli_command 'DRAIN NODE node-3;' >"${case_dir}/drain.txt" 2>&1
    wait_for 'both emitters off the drained node' "${bigquery_renewal_placement_bound}" \
        bigquery_renewal_described "${case_dir}" drained 'owner: node-[12]$' 'status: OK$' \
        || recovery_fail product 'the emitters did not leave the drained node'
    bigquery_renewal_await_progress "${posts}" 'after the drain'
}

# --- The evidence and the verdict ----------------------------------------------------------------

# Names the evidence that shows the mark of a token into CASE_DIR/leaks.json: the log of a node, what
# its metrics said, or an answer of the CLI.
bigquery_renewal_find_leaks() {
    local case_dir="$1"
    local logs="${case_dir}/node-logs"
    mkdir -p "${logs}"
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 60 docker logs "${container_id}" >"${logs}/${host}.log" 2>&1 || return 1
    done
    capture_all_metrics "${case_dir}/metrics" || return 1
    bigquery_renewal_marked_files "${CHAOS_GOOGLE_DIR}/mark" "${case_dir}" >"${case_dir}/leaks.json" || return 1
    rm -r "${logs}"
}

# Prints the files of DIRECTORY that hold the line of the file MARK, as a JSON array of their paths.
bigquery_renewal_marked_files() {
    local mark="$1"
    local directory="$2"
    local status=0
    local files
    [[ -s "${mark}" ]] || return 1
    files="$(grep -rlF -f "${mark}" "${directory}")" || status=$?
    ((status <= 1)) || return 1
    jq -n --arg files "${files}" --arg directory "${directory}/" \
        '$files | split("\n") | map(select(. != "") | ltrimstr($directory))'
}

# Reads both tables into CASE_DIR/rows.json.
bigquery_renewal_read_tables() {
    local case_dir="$1"
    local table rows='{}'
    for table in "${bigquery_renewal_tables[@]}"; do
        bigquery_renewal_tables_client rows "${table}" \
            >"${case_dir}/rows-${table}.ndjson" 2>"${case_dir}/rows-${table}.stderr" || return 1
        rows="$(jq -c --arg table "${table}" --slurpfile held "${case_dir}/rows-${table}.ndjson" \
            '.[$table] = $held' <<<"${rows}")" || return 1
    done
    printf '%s\n' "${rows}" >"${case_dir}/rows.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
bigquery_renewal_verify() {
    local case_dir="$1"
    local input="$2"
    local posts="$3"
    phase 'bigquery renewal: verdict'
    failure_category=observation
    bigquery_renewal_ledger google-identity >"${case_dir}/identity.ndjson" \
        || recovery_fail observation 'the ledger of the sign-ins could not be read'
    bigquery_renewal_ledger google-bigquery >"${case_dir}/requests.ndjson" \
        || recovery_fail observation 'the ledger of the BigQuery requests could not be read'
    bigquery_renewal_read_tables "${case_dir}" \
        || recovery_fail observation 'a table could not be read; see bigquery-renewal/rows-Readings.stderr and rows-Archive.stderr'
    bigquery_renewal_find_leaks "${case_dir}" \
        || recovery_fail observation 'the logs, metrics and answers could not be searched for tokens'
    jq -n --slurpfile input "${input}" --slurpfile posts "${posts}" \
        --slurpfile identity "${case_dir}/identity.ndjson" --slurpfile requests "${case_dir}/requests.ndjson" \
        --argjson rows "$(<"${case_dir}/rows.json")" --argjson leaks "$(<"${case_dir}/leaks.json")" \
        --argjson seconds "${bigquery_renewal_spacing_seconds}" \
        -f "${script_dir}/verify-bigquery-renewal.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the bigquery-renewal evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see bigquery-renewal/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/verdict.json")
}

run_bigquery_renewal() {
    local case_dir="${artifact_dir}/bigquery-renewal"
    local input="${CHAOS_ENDPOINT_DIR}/bigquery-renewal-input.ndjson"
    local posts="${case_dir}/posts.ndjson"
    local load_pid
    mkdir -p "${case_dir}" "${CHAOS_ENDPOINT_DIR}/control"
    recovery_traffic_startup "${case_dir}"
    bigquery_renewal_start_services "${case_dir}"
    bigquery_renewal_install "${case_dir}"

    jq -nc --argjson records "${bigquery_renewal_records}" \
        'range(1; $records + 1) | {sequence: ., reading: (. * 2)}' >"${input}"
    : >"${posts}"
    compose_call_timeout="${bigquery_renewal_load_bound}" compose run --rm -T --no-deps --entrypoint python3 \
        endpoint-load -I /opt/chaos/endpoint-client.py posts --host chaos-bigquery.example --path /readings \
        --targets nervix-1:8080 --workers "${bigquery_renewal_workers}" --interval-ms 250 \
        --attempt-timeout-seconds 600 --input /opt/chaos/endpoints/bigquery-renewal-input.ndjson \
        --control /opt/chaos/endpoints/control --stop-file stop-bigquery-renewal \
        </dev/null >"${posts}" 2>"${case_dir}/load.txt" &
    load_pid=$!
    bigquery_renewal_await_progress "${posts}" 'under the first sign-in'
    bigquery_renewal_through_refusals "${case_dir}" "${posts}"
    bigquery_renewal_through_moves "${case_dir}" "${posts}"

    phase 'bigquery renewal: the posts end'
    : >"${CHAOS_ENDPOINT_DIR}/control/stop-bigquery-renewal"
    wait "${load_pid}"
    jq -e -s --argjson workers "${bigquery_renewal_workers}" \
        '[.[] | select(.kind == "posts_finished")] | length == $workers' "${posts}" >/dev/null \
        || recovery_fail controller 'a worker of the caller did not record its end; see bigquery-renewal/load.txt'
    bigquery_renewal_cli 'STOP;' >"${case_dir}/stop.txt" 2>&1
    cli_command 'UNCORDON NODE node-3;' >"${case_dir}/uncordon.txt" 2>&1

    bigquery_renewal_verify "${case_dir}" "${input}" "${posts}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/bigquery-renewal-progress.json"
    recovery_final_boundary
}
