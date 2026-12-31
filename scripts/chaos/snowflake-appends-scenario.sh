#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# snowflake-appends scenario: two Snowflake emitters that each append every record to a table, while
# the answers of their inserts break and the emitters are moved, altered, given another access token,
# stopped and carried through the orderly restart of their node, judged by the endpoint's answer to
# every post and by what both tables hold.
#
# The domain chaos_appends installs fixtures/snowflake-appends.plexus: an HTTP ENDPOINT ingestor in
# MODE ACK, a relay parametrized by branch, and two attached emitters that append the same records to
# the tables Readings and Archive. Both use one client, which starts with a single request place, so
# their inserts take turns, and a post is answered once both tables hold its record. The run's
# Snowflake is the pinned Fakesnow behind snowflake-front.py, an HTTPS server that knows the access
# tokens of the run and breaks the answers of inserts while the run asks for it. endpoint-client.py
# posts every record once, from sixteen workers that each wait for their answer. On three nodes the
# emitters run on node-3, the relay runs on node-2, and the posts go to nodes 1 and 2.
#
# No broken answer means a broken insert. The connection ends before an insert's emitter hears that
# the service took it, or halfway through the answer that states its rows. The front turns an insert
# away for a moment. Or it says that an insert still runs that was applied long ago, in one case for so
# long that the emitter cancels it. The run waits until each of these happened to both tables, and then
# makes every planned change of the emitters while such a long insert is open:
#
#   1. on three nodes, both emitters move to node-1 and back to node-3;
#   2. one emitter gets smaller batches, and the client a second request place;
#   3. the client is bound to a new version of its files with another access token, and the first
#      token is revoked once the statement has answered.
#
# The answers are whole again before the run stops and starts the domain three times and, on three
# nodes, stops node-3 in order and starts it again. The inserts are only slow then, so each stop meets
# one on the wire. An answer that got lost there would leave the stop with a write whose outcome it
# cannot learn: its sender would hear that the record failed, whether the table holds it or not.
# The last STOP comes after the posts have ended, so nothing can write any more once the tables are
# read. The run also measures two steady windows, one with each number of request places.
#
# The senders must notice nothing but a wait, and a refusal while the domain is stopped. The verdict
# (verify-snowflake-appends.jq) requires that both tables hold the record of every completed post
# once and unchanged, and none of a refused one, that every request ID belongs to one insert, that
# the emitters settled every broken answer and never used the revoked token, and that no node log, no
# metric and no answer of the CLI shows a token. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"
# shellcheck source=consumer-group.sh
source "${script_dir}/consumer-group.sh"

snowflake_appends_domain=chaos_appends
snowflake_appends_resource=chaos_appends_identity
snowflake_appends_client=chaos_appends_writer
snowflake_appends_emitters=(chaos_appends_readings chaos_appends_archive)
snowflake_appends_tables=(Readings Archive)
# The breaks of snowflake-front.py. Each has to happen to both tables before the run changes anything.
snowflake_appends_breaks='["lost", "cut", "throttled", "unavailable", "pending", "overdue"]'
# The workers of the client's Compose service, and the records it may post. The workers post about
# three hundred records a second at most, while the domain refuses them, and stop on the controller's
# word long before their input ends.
snowflake_appends_workers=16
snowflake_appends_records=60000
# The STOPs under traffic. Each one is followed by a START.
snowflake_appends_stops=3
# How long each steady window lasts, in seconds.
snowflake_appends_window_seconds=20
# How long ago, in milliseconds, an insert may have begun that a planned step has to meet. A change
# meets an overdue one, which its emitter gives up after five seconds, and a stop a slow one, which
# runs for two. The CLI needs less than one to send a statement.
snowflake_appends_overdue_age_ms=2000
snowflake_appends_slow_age_ms=500
# How long a change may wait for the records in motion, as ENTITY_GATE_DEADLINE and
# DOMAIN_DRAIN_TIMEOUT. Up to sixteen records are in motion, each of them goes to both tables, and
# every overdue insert holds the only request place for five seconds. So the wait can be longer than
# the thirty seconds that both limits have by default. A STOP waits without a limit.
snowflake_appends_change_limit=120s
# External bounds, in seconds.
snowflake_appends_destination_bound=120
snowflake_appends_placement_bound=60
snowflake_appends_serving_bound=60
snowflake_appends_break_bound=180
snowflake_appends_settle_bound=90
snowflake_appends_statement_bound=180
snowflake_appends_restart_bound=180
snowflake_appends_client_bound=120
# The number of the last planned step.
snowflake_appends_step=0

# Fails the run, and keeps what the ledgers of the front and of the client say until now. A function
# that calls it is never part of a condition, where its status would not end the run.
snowflake_appends_fail() {
    local case_dir="${artifact_dir}/snowflake-appends"
    endpoint_statement_read_ledger snowflake "${case_dir}/front.ndjson" 2>/dev/null || true
    endpoint_statement_read_ledger snowflake-appends-load "${case_dir}/posts.ndjson" 2>/dev/null || true
    recovery_fail "$@"
}

snowflake_appends_cli() {
    run_cli "${snowflake_appends_domain}" "$1"
}

# The container host the emitters run on: nervix-3 of three nodes, or the one node.
snowflake_appends_owner() {
    if ((node_count == 3)); then
        printf 'nervix-3\n'
    else
        printf 'nervix-1\n'
    fi
}

# The nodes the client posts to: on three nodes the two that run no emitter, or the one node.
snowflake_appends_targets() {
    if ((node_count == 3)); then
        printf 'nervix-1:8080,nervix-2:8080\n'
    else
        printf 'nervix-1:8080\n'
    fi
}

# The statement that moves both emitters to the node of HOST.
snowflake_appends_relocation() {
    printf 'RELOCATE EMITTER %s, EMITTER %s ONTO NODE node-%s IGNORE PREFERENCES;\n' \
        "${snowflake_appends_emitters[@]}" "${1##*-}"
}

# --- The destination -----------------------------------------------------------------------------

# Makes what the run signs in and proves itself with: a CA, the front's certificate for the name the
# nodes connect to, two access tokens, and the two versions of the client's files, which hold the CA
# and one token each. Nothing outside the run trusts any of it. Only the files the packaged CLI
# uploads are readable for other users, and the runner removes the directory when the run ends.
snowflake_appends_make_identity() (
    umask 077
    mkdir -p "${CHAOS_SNOWFLAKE_DIR}"/{tokens,keys,control,version-1,version-2} || exit
    cd "${CHAOS_SNOWFLAKE_DIR}" || exit
    # The client of the tables checks certificates strictly, so the CA says what it may sign.
    openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=Nervix chaos Snowflake CA' \
        -addext 'keyUsage=critical,keyCertSign' -keyout ca-key.pem -out ca.pem || exit
    openssl req -new -newkey rsa:2048 -nodes -subj '/CN=snowflake' \
        -addext 'subjectAltName=DNS:snowflake' -addext 'extendedKeyUsage=serverAuth' \
        -keyout front-key.pem -out front.csr || exit
    openssl x509 -req -in front.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
        -copy_extensions copy -days 1 -out front.pem || exit
    rm -f ca-key.pem front.csr ca.srl || exit
    openssl rand -hex 24 >tokens/first || exit
    openssl rand -hex 24 >tokens/second || exit
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out keys/first.p8 || exit
    openssl pkey -in keys/first.p8 -pubout -outform DER -out keys/first.spki.der || exit
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out keys/second.p8 || exit
    openssl pkey -in keys/second.p8 -pubout -outform DER -out keys/second.spki.der || exit
    cp tokens/first version-1/pat || exit
    cp tokens/second version-2/pat || exit
    cp keys/first.p8 version-1/writer.p8 || exit
    cp keys/second.p8 version-2/writer.p8 || exit
    cp ca.pem version-1/ca.pem || exit
    cp ca.pem version-2/ca.pem || exit
    chmod -R a+rX version-1 version-2 || exit
    printf 'first\nsecond\n' >control/accepted-tokens
)

# Asks the front to break the answers to inserts (break-answers), or to let inserts run for long
# (slow-inserts).
snowflake_appends_front_begin() {
    : >"${CHAOS_SNOWFLAKE_DIR}/control/$1"
}

snowflake_appends_front_end() {
    rm -f "${CHAOS_SNOWFLAKE_DIR}/control/$1"
}

# Revokes the first access token: the front accepts only the second one from now on.
snowflake_appends_revoke_first_token() {
    printf 'second\n' >"${CHAOS_SNOWFLAKE_DIR}/control/accepted-tokens.next"
    mv "${CHAOS_SNOWFLAKE_DIR}/control/accepted-tokens.next" "${CHAOS_SNOWFLAKE_DIR}/control/accepted-tokens"
}

# Runs a command of snowflake-tables.py, with its options.
snowflake_appends_tables_client() {
    compose run --rm --no-deps -T snowflake-tables "$@" </dev/null
}

# True once the service carries out a statement.
snowflake_appends_engine_ready() {
    snowflake_appends_tables_client ready --service http://snowflake-engine:64616 >/dev/null 2>&1
}

# True once the front does, for a client that trusts the run's CA and signs in with the first token.
snowflake_appends_front_ready() {
    snowflake_appends_tables_client ready --service https://snowflake:8443 --ca /opt/chaos/snowflake/ca.pem \
        --token-file /opt/chaos/snowflake/tokens/first >/dev/null 2>&1
}

# Uploads version VERSION of the client's files through the packaged CLI.
snowflake_appends_upload() {
    local case_dir="$1"
    local version="$2"
    local answer="${case_dir}/upload-version-${version}.txt"
    compose run --rm --no-deps -T -v "${CHAOS_SNOWFLAKE_DIR}/version-${version}:/chaos-resource:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${snowflake_appends_domain}" \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE ${snowflake_appends_resource} VERSION '/chaos-resource';" \
        </dev/null >"${answer}" 2>&1 || true
    grep -Fxq "uploaded resource version ${version}" "${answer}"
}

# --- What the ledgers say while the run goes on --------------------------------------------------

# Prints the newest LINES lines of the ledger that SERVICE writes to its log.
snowflake_appends_recent() {
    local container_id
    container_id="$(owned_service_container "$1")" || return 1
    run_bounded 30 docker logs --tail "$2" "${container_id}" 2>/dev/null
}

# True once the node of HOST, or another node when WHERE is elsewhere, has asked after SINCE_MS for an
# answer that states appended rows, for each table.
snowflake_appends_appended() {
    local where="$1"
    local address since_ms="$3"
    address="$(node_address "$2")"
    snowflake_appends_recent snowflake 1000 \
        | jq -e -s --arg where "${where}" --arg address "${address}" --argjson since "${since_ms}" \
            --argjson tables "${#snowflake_appends_tables[@]}" '
            [.[] | select(.status == 200 and .appended_rows != null and .received_ms >= $since
                          and ((.source == $address) == ($where == "from"))) | .table]
            | unique | length == $tables
        ' >/dev/null
}

# True once every node the client posts to has completed a request posted after SINCE_MS, so the domain
# serves again.
snowflake_appends_serving() {
    local targets
    IFS=, read -ra targets <<<"$(snowflake_appends_targets)"
    snowflake_appends_recent snowflake-appends-load 4000 \
        | jq -e -s --argjson since "$1" --argjson targets "${#targets[@]}" '
            [.[] | select(.kind == "post" and .status == 200 and .started_ms >= $since) | .target]
            | unique | length == $targets
        ' >/dev/null
}

# True when an insert has begun within the last AGE_MS that the front lets run for long: until its
# emitter cancels it when KIND is overdue, or for two seconds when KIND is slow.
snowflake_appends_insert_begun() {
    local kind="$1"
    local since_ms
    since_ms=$(($(epoch_ms) - $2))
    snowflake_appends_recent snowflake 200 \
        | jq -e -s --arg kind "${kind}" --argjson since "${since_ms}" '
            any(.[]; .received_ms >= $since
                     and (if $kind == "overdue" then .broken == "overdue" else .slow end))
        ' >/dev/null
}

# Waits until such an insert has begun. It counts for no longer than wait_for pauses between two looks,
# so this one looks again almost at once.
snowflake_appends_await_insert() {
    local deadline=$((SECONDS + snowflake_appends_break_bound))
    while ((SECONDS < deadline && SECONDS < overall_deadline)); do
        if snowflake_appends_insert_begun "$@"; then
            return 0
        fi
        sleep 0.1
    done
    return 1
}

# Reads the front's whole ledger and summarizes its inserts into CASE_DIR/writes.json.
snowflake_appends_read_writes() {
    local case_dir="$1"
    endpoint_statement_read_ledger snowflake "${case_dir}/front.ndjson" || return 1
    jq -n -f "${script_dir}/snowflake-appends-writes.jq" "${case_dir}/front.ndjson" >"${case_dir}/writes.json"
}

# Prints the breaks that have not happened to a table yet, as a JSON array.
snowflake_appends_missing_breaks() {
    local case_dir="$1"
    jq -c --argjson breaks "${snowflake_appends_breaks}" \
        '[$ARGS.positional[] as $table | $breaks[] as $kind
          | select((.broken_by_kind[$table][$kind] // 0) == 0) | {table: $table, kind: $kind}]' \
        "${case_dir}/writes.json" --args "${snowflake_appends_tables[@]}"
}

# True once every break has happened to both tables.
snowflake_appends_every_break() {
    local case_dir="$1"
    snowflake_appends_read_writes "${case_dir}" || return 1
    [[ "$(snowflake_appends_missing_breaks "${case_dir}")" == '[]' ]]
}

# True once the emitters know how every insert with a broken answer ended. While posts arrive, an
# insert without one is always open.
snowflake_appends_settled() {
    local case_dir="$1"
    snowflake_appends_read_writes "${case_dir}" || return 1
    jq -e 'all(.unsettled[]; .broken == null)' "${case_dir}/writes.json" >/dev/null
}

# True once DESCRIBE EMITTER names the node of HOST as the owner of both emitters and reports each OK.
snowflake_appends_placed() {
    local case_dir="$1"
    local host="$2"
    local emitter output
    for emitter in "${snowflake_appends_emitters[@]}"; do
        output="${case_dir}/describe-${emitter}.txt"
        snowflake_appends_cli "DESCRIBE EMITTER ${emitter};" >"${output}" 2>&1 || return 1
        grep -Fxq "owner: node-${host##*-}" "${output}" || return 1
        grep -Fxq 'status: OK' "${output}" || return 1
    done
}

# --- The planned steps ---------------------------------------------------------------------------

# Makes TEXT as the next planned step and appends its record to CASE_DIR/steps.ndjson: what
# endpoint-statements.sh records of a statement, and the quiesce level its answer names, when the
# domain began to stop, and whether the answer says that every message in motion finished. KIND is
# change, stop, start, or end for the STOP after the posts.
snowflake_appends_statement() {
    local case_dir="$1"
    local kind="$2"
    local text="$3"
    snowflake_appends_step=$((snowflake_appends_step + 1))
    local statements="${case_dir}/statements"
    endpoint_statement_make "${statements}" "${snowflake_appends_domain}" "${snowflake_appends_step}" "${text}" \
        "${snowflake_appends_statement_bound}"
    local answer="${statements}/statement-${snowflake_appends_step}.txt"
    local level stopping_ms=null finished=false
    level="$(awk 'match($0, /quiesce level: [A-Z_]+/) { print substr($0, RSTART + 15, RLENGTH - 15); exit }' \
        "${answer}")"
    if [[ "${kind}" == stop || "${kind}" == end ]]; then
        stopping_ms="$(endpoint_statement_stopping_ms "${answer}")"
    fi
    if grep -Fq 'every message in motion finished' "${answer}"; then
        finished=true
    fi
    tail -n 1 "${statements}/statements.ndjson" \
        | jq -c --arg kind "${kind}" --arg level "${level}" --argjson stopping_ms "${stopping_ms}" \
            --argjson finished "${finished}" \
            '{step: .statement, kind: $kind, text, level: (if $level == "" then null else $level end),
              requested_ms, stopping_ms: $stopping_ms, answered_ms, duration_ms, exit_code,
              finished: $finished}' >>"${case_dir}/steps.ndjson"
}

# True when the last planned step succeeded.
snowflake_appends_made() {
    tail -n 1 "$1/steps.ndjson" | jq -e '.exit_code == 0' >/dev/null
}

# Waits until an insert has begun that runs for long (snowflake_appends_insert_begun).
snowflake_appends_meet() {
    failure_category=product
    snowflake_appends_await_insert "$@" \
        || snowflake_appends_fail product "the emitters sent no insert for the next step to meet within ${snowflake_appends_break_bound}s; see snowflake-appends/front.ndjson"
}

# Makes the planned change TEXT while an insert that was applied long ago is said to run.
snowflake_appends_change() {
    local case_dir="$1"
    local text="$2"
    phase "snowflake appends: ${text}"
    snowflake_appends_meet overdue "${snowflake_appends_overdue_age_ms}"
    snowflake_appends_statement "${case_dir}" change "${text}"
}

# Moves both emitters to the node of HOST and waits until it appends to both tables.
snowflake_appends_move() {
    local case_dir="$1"
    local host="$2"
    snowflake_appends_change "${case_dir}" "$(snowflake_appends_relocation "${host}")"
    snowflake_appends_made "${case_dir}" || return 0
    local answered_ms
    answered_ms="$(epoch_ms)"
    wait_for "${host} appends to both tables" "${snowflake_appends_break_bound}" \
        snowflake_appends_appended from "${host}" "${answered_ms}" \
        || snowflake_appends_fail product "${host} appended nothing to a table within ${snowflake_appends_break_bound}s of the move; see snowflake-appends/front.ndjson"
}

# Stops the domain while posts wait and an insert is on the wire, starts it again, and waits until it
# serves.
snowflake_appends_stop_round() {
    local case_dir="$1"
    local round="$2"
    phase "snowflake appends: STOP ${round} of ${snowflake_appends_stops} with an insert on the wire"
    snowflake_appends_meet slow "${snowflake_appends_slow_age_ms}"
    snowflake_appends_statement "${case_dir}" stop 'STOP;'
    snowflake_appends_statement "${case_dir}" start 'START;'
    local since_ms
    since_ms="$(epoch_ms)"
    wait_for 'the domain serves again' "${snowflake_appends_serving_bound}" snowflake_appends_serving "${since_ms}" \
        || snowflake_appends_fail product "a node completed no request within ${snowflake_appends_serving_bound}s of the domain's start; see snowflake-appends/posts.ndjson"
}

# Stops the node of HOST in order while it runs both emitters and has an insert on the wire, waits
# until another node appends to both tables, starts it again, and waits until the cluster has settled.
# The planned step it records is the stop: it ends with the node's process, and names the address that
# the insert on the wire has to come from.
snowflake_appends_restart_node() {
    local case_dir="$1"
    local host="$2"
    local node_dir="${case_dir}/restart"
    mkdir -p "${node_dir}"
    phase "snowflake appends: orderly restart of ${host} with an insert on the wire"
    failure_category=product
    # The STARTs before may have placed the emitters on other nodes.
    snowflake_appends_cli "$(snowflake_appends_relocation "${host}")" >"${node_dir}/place-emitters.txt" 2>&1 \
        || snowflake_appends_fail product "the emitters could not be placed on ${host}; see snowflake-appends/restart/place-emitters.txt"
    wait_for "both emitters ready on ${host}" "${snowflake_appends_placement_bound}" \
        snowflake_appends_placed "${node_dir}" "${host}" \
        || snowflake_appends_fail product "an emitter did not become ready on ${host}; see snowflake-appends/restart"
    local container_id
    container_id="$(owned_service_container "${host}")" \
        || snowflake_appends_fail setup "the container of ${host} is gone"
    snowflake_appends_step=$((snowflake_appends_step + 1))
    local requested_ms stopped_ms exit_code
    snowflake_appends_meet slow "${snowflake_appends_slow_age_ms}"
    requested_ms="$(epoch_ms)"
    recovery_node_stopped "${container_id}"
    run_bounded 135 docker stop --time 120 "${container_id}" >"${node_dir}/stop.txt" 2>&1 \
        || snowflake_appends_fail product "${host} did not stop; see snowflake-appends/restart/stop.txt"
    stopped_ms="$(epoch_ms)"
    exit_code="$(run_bounded 20 docker inspect --format '{{.State.ExitCode}}' "${container_id}")"
    jq -nc --argjson step "${snowflake_appends_step}" --arg text "orderly stop of ${host}" \
        --arg source "$(node_address "${host}")" --argjson requested_ms "${requested_ms}" \
        --argjson stopped_ms "${stopped_ms}" --argjson exit_code "${exit_code}" \
        '{step: $step, kind: "restart", text: $text, level: null, source: $source,
          requested_ms: $requested_ms, stopping_ms: $requested_ms, answered_ms: $stopped_ms,
          duration_ms: ($stopped_ms - $requested_ms), exit_code: $exit_code, finished: null}' \
        >>"${case_dir}/steps.ndjson"
    wait_for 'another node appends to both tables' "${snowflake_appends_restart_bound}" \
        snowflake_appends_appended elsewhere "${host}" "${stopped_ms}" \
        || snowflake_appends_fail product "no other node took over the emitters of ${host}; see snowflake-appends/front.ndjson"
    run_bounded 30 docker start "${container_id}" >"${node_dir}/start.txt" 2>&1 \
        || snowflake_appends_fail setup "docker start of ${host} failed; see snowflake-appends/restart/start.txt"
    recovery_node_started "${container_id}"
    wait_for "${host} listeners restored" "${snowflake_appends_restart_bound}" probe_node "${host}" \
        || snowflake_appends_fail product "the listeners of ${host} did not return after its restart"
    wait_for "cluster settled after the restart of ${host}" "${snowflake_appends_restart_bound}" \
        cluster_settled_and_connected "${node_dir}" \
        || snowflake_appends_fail product "the cluster did not settle after the restart of ${host}"
}

# --- What the run measures -----------------------------------------------------------------------

# The sum of the values that the series of FAMILY have for the scenario's emitters in the metrics of
# every node under DIR.
snowflake_appends_total() {
    local dir="$1"
    local family="$2"
    awk -v family="${family}{" -v domain="domain=\"${snowflake_appends_domain}\"" '
        index($0, family) == 1 && index($0, domain) > 0 { total += $NF }
        END { printf "%.6f\n", total }
    ' "${dir}"/metrics-*.txt
}

# Appends sample NAME to CASE_DIR/samples.ndjson: the emitters' waits for a request place so far, the
# rows of attempts that ended without an answer, and what each node holds in memory.
snowflake_appends_sample() {
    local case_dir="$1"
    local name="$2"
    local dir="${case_dir}/samples/${name}"
    capture_all_metrics "${dir}" || return 1
    local memory='{}'
    local host file
    for host in "${node_hosts[@]}"; do
        file="${dir}/metrics-${host}.txt"
        memory="$(jq -c --arg host "${host}" \
            --argjson resident "$(metric_value "${file}" nervix_jemalloc_resident_bytes)" \
            --argjson held "$(metric_value "${file}" nervix_held_memory_bytes)" \
            '.[$host] = {resident: $resident, held: $held}' <<<"${memory}")" || return 1
    done
    jq -nc --arg sample "${name}" --argjson at_ms "$(epoch_ms)" \
        --argjson place_waits "$(snowflake_appends_total "${dir}" nervix_emitter_pool_waits_total)" \
        --argjson place_wait_seconds "$(snowflake_appends_total "${dir}" nervix_emitter_pool_wait_seconds_total)" \
        --argjson unanswered_rows "$(snowflake_appends_total "${dir}" nervix_emitter_records_unanswered_total)" \
        --argjson memory "${memory}" \
        '{sample: $sample, at_ms: $at_ms, place_waits: $place_waits, place_wait_seconds: $place_wait_seconds,
          unanswered_rows: $unanswered_rows, memory_bytes: $memory}' >>"${case_dir}/samples.ndjson"
}

# Measures the steady window NAME.
snowflake_appends_measure() {
    local case_dir="$1"
    local name="$2"
    phase "snowflake appends: a steady window with ${name}"
    failure_category=observation
    snowflake_appends_sample "${case_dir}" "${name}-before" \
        || snowflake_appends_fail observation "the metrics could not be read before the window ${name}"
    local from_ms
    from_ms="$(epoch_ms)"
    sleep "${snowflake_appends_window_seconds}"
    jq -nc --arg window "${name}" --argjson from_ms "${from_ms}" --argjson until_ms "$(epoch_ms)" \
        '{window: $window, from_ms: $from_ms, until_ms: $until_ms}' >>"${case_dir}/windows.ndjson"
    snowflake_appends_sample "${case_dir}" "${name}-after" \
        || snowflake_appends_fail observation "the metrics could not be read after the window ${name}"
}

# --- The evidence and the verdict ----------------------------------------------------------------

# Summarizes the endpoint's answer to every post into CASE_DIR/answers.json, by what the answer says
# (endpoint-answers.jq). A refusal belongs to a STOP when the post ended after the STOP was requested
# and began before its node had completed a post sent since the START. Only a completed post's answer
# proves that the node lets posts in again, not the moment the client began it: that post can reach
# the node behind later ones that found the route still closed. Each step that met posts is listed
# with how many the endpoint had let in and not answered yet: while a change was made, and at the
# moment a stop began.
snowflake_appends_answers() {
    local case_dir="$1"
    jq -s -L "${script_dir}" --slurpfile steps "${case_dir}/steps.ndjson" '
        include "endpoint-answers";
        [.[] | select(.kind == "post") | . + {answer: answer}] as $posts
        | def sequences($answer): [$posts[] | select(.answer == $answer) | .sequence] | sort;
        def serving_from($since):
            [$posts[] | select(.answer == "completed" and .started_ms >= $since)]
            | group_by(.target) | map({key: .[0].target, value: (map(.at_ms) | min)}) | from_entries;
        [$steps | to_entries[] | select(.value.kind == "stop" or .value.kind == "end")
         | (first($steps[.key + 1:][] | select(.kind == "start")) // null) as $start
         | {from_ms: .value.requested_ms,
            serving: (if $start == null then {} else serving_from($start.requested_ms) end)}] as $stops
        | def stopped: . as $post
            | any($stops[]; $post.at_ms >= .from_ms
                            and ((.serving[$post.target] // null) as $served
                                 | $served == null or $post.started_ms <= $served));
        {posts: ($posts | length),
         by_answer: ($posts | group_by(.answer) | map({key: .[0].answer, value: length}) | from_entries),
         completed: sequences("completed"),
         refused: sequences("refused"),
         failed: sequences("failed"),
         unknown: sequences("unknown"),
         unanswered: sequences("unanswered"),
         unexpected: [$posts[] | select(.answer == "unexpected") | {sequence, status, outcome}],
         refused_outside_stop: ([$posts[] | select(.answer == "refused" and (stopped | not)) | .sequence] | sort),
         in_hand: [$steps[] | select(.kind == "change" or .kind == "stop" or .kind == "restart")
                   | select(.exit_code == 0 or .kind == "restart")
                   | . as $step
                   | (if .kind == "change" then {from: .requested_ms, until: .answered_ms}
                      else {from: .stopping_ms, until: .stopping_ms} end) as $moment
                   | [$posts[] | select(admitted and .started_ms < $moment.until and .at_ms > $moment.from)]
                   | {step: $step.step, posts: length, longest_ms: (map(.at_ms - .started_ms) | max)}]}
    ' "${case_dir}/posts.ndjson" >"${case_dir}/answers.json"
}

# Records what the run exercised in CASE_DIR/exercise.json, as what it left out: a break that never
# happened to a table, a change that met no insert with a broken answer, a STOP that met no insert on
# the wire, a node that was stopped without one of its own, a step no post waited through, and a
# failure of the run's own Snowflake. An insert without a broken answer is on the wire from its
# submission until its emitter has read how many rows it appended.
snowflake_appends_exercise() {
    local case_dir="$1"
    jq -n --argjson missing_breaks "$(snowflake_appends_missing_breaks "${case_dir}")" \
        --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile writes "${case_dir}/writes.json" \
        --slurpfile answers "${case_dir}/answers.json" '
        [$steps[] | select(.kind == "change" and .exit_code == 0)] as $changes
        | [$steps[] | select((.kind == "stop" and .exit_code == 0) or .kind == "restart")] as $stops
        | {missing_breaks: $missing_breaks,
           changes_without_broken_answer:
               [$changes[] | . as $change
                | select(any($writes[0].inserts[];
                             .broken != null and .received_ms <= $change.answered_ms
                             and (.settled_ms == null or .settled_ms >= $change.requested_ms)) | not)
                | .step],
           stops_without_insert:
               [$stops[] | . as $stop
                | select(any($writes[0].inserts[];
                             .broken == null
                             and ($stop.kind != "restart" or .source == $stop.source)
                             and .received_ms <= $stop.stopping_ms
                             and (.settled_ms == null or .settled_ms >= $stop.stopping_ms)) | not)
                | .step],
           steps_without_posts: [$answers[0].in_hand[] | select(.posts == 0) | .step],
           service_failures: $writes[0].service_failures}
    ' >"${case_dir}/exercise.json"
}

# True when the run left nothing out.
snowflake_appends_exercised() {
    local case_dir="$1"
    jq -e 'all(.[]; . == [])' "${case_dir}/exercise.json" >/dev/null
}

# True when every STOP under traffic that succeeded says when the domain began to stop. The CLI names
# that time once a statement has to wait, which the STOP after the posts may not have to.
snowflake_appends_timed() {
    local case_dir="$1"
    jq -e -s 'all(.[]; .kind != "stop" or .exit_code != 0 or .stopping_ms != null)' \
        "${case_dir}/steps.ndjson" >/dev/null
}

# Counts the lines that show one of the run's access tokens into CASE_DIR/tokens.ndjson, for the log of
# every node, and for everything the CLI answered and the nodes' metrics said. The evidence keeps the
# counts and never such a line.
snowflake_appends_count_tokens() {
    local case_dir="$1"
    local patterns="${CHAOS_SNOWFLAKE_DIR}/token-patterns"
    {
        cat "${CHAOS_SNOWFLAKE_DIR}/tokens/first" "${CHAOS_SNOWFLAKE_DIR}/tokens/second"
        sed -n '2p' "${CHAOS_SNOWFLAKE_DIR}/keys/first.p8"
        sed -n '2p' "${CHAOS_SNOWFLAKE_DIR}/keys/second.p8"
        printf 'BEGIN PRIVATE KEY\n'
    } >"${patterns}" || return 1
    [[ "$(grep -c . "${patterns}")" -eq 5 ]] || return 1
    : >"${case_dir}/tokens.ndjson"
    local host container_id lines
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 60 docker logs "${container_id}" >"${case_dir}/node.log.next" 2>&1 || return 1
        lines="$(grep -c -F -f "${patterns}" "${case_dir}/node.log.next" || true)"
        rm -f "${case_dir}/node.log.next"
        snowflake_appends_token_count "${case_dir}" "the log of ${host}" "${lines}"
    done
    lines="$(find "${case_dir}" -name '*.txt' -exec cat {} + | grep -c -F -f "${patterns}" || true)"
    snowflake_appends_token_count "${case_dir}" 'the answers of the CLI and the metrics' "${lines}"
}

snowflake_appends_token_count() {
    jq -nc --arg source "$2" --argjson lines "$3" '{source: $source, lines: $lines}' >>"$1/tokens.ndjson"
}

# Reads both tables, compares each with the records of the posts, and writes CASE_DIR/rows.json.
snowflake_appends_read_tables() {
    local case_dir="$1"
    local table rows='{}'
    for table in "${snowflake_appends_tables[@]}"; do
        snowflake_appends_tables_client rows --service http://snowflake-engine:64616 \
            --database CHAOS --schema APPENDS --table "${table}" \
            >"${case_dir}/rows-${table}.ndjson" 2>"${case_dir}/rows-${table}.stderr" || return 1
        jq -n --slurpfile answers "${case_dir}/answers.json" \
            --slurpfile records "${artifact_dir}/endpoints/appends-input.ndjson" \
            -f "${script_dir}/snowflake-appends-rows.jq" "${case_dir}/rows-${table}.ndjson" \
            >"${case_dir}/table-${table}.json" || return 1
        rows="$(jq -c --arg table "${table}" --slurpfile compared "${case_dir}/table-${table}.json" \
            '.[$table] = $compared[0]' <<<"${rows}")" || return 1
    done
    printf '%s\n' "${rows}" >"${case_dir}/rows.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
snowflake_appends_verify() {
    local case_dir="$1"
    phase 'snowflake appends: verdict'
    failure_category=controller
    snowflake_appends_read_writes "${case_dir}" \
        || snowflake_appends_fail controller "the front's ledger could not be read from its log"
    snowflake_appends_timed "${case_dir}" \
        || snowflake_appends_fail controller 'the answer of a STOP does not say when the domain began to stop; see snowflake-appends/steps.ndjson'
    snowflake_appends_answers "${case_dir}" \
        || snowflake_appends_fail controller 'the answers to the posts could not be read from the client ledger'
    failure_category=injection
    snowflake_appends_exercise "${case_dir}" \
        || snowflake_appends_fail controller 'what the run exercised could not be read from its ledgers'
    snowflake_appends_exercised "${case_dir}" \
        || snowflake_appends_fail injection 'the run left out something it is for; see snowflake-appends/exercise.json'
    failure_category=observation
    snowflake_appends_count_tokens "${case_dir}" \
        || snowflake_appends_fail observation 'the logs and answers could not be searched for access tokens'
    snowflake_appends_read_tables "${case_dir}" \
        || snowflake_appends_fail observation 'a table could not be read or compared; see snowflake-appends/rows-Readings.stderr and rows-Archive.stderr'
    jq -n --slurpfile answers "${case_dir}/answers.json" --slurpfile rows "${case_dir}/rows.json" \
        --slurpfile writes "${case_dir}/writes.json" --slurpfile steps "${case_dir}/steps.ndjson" \
        --slurpfile tokens "${case_dir}/tokens.ndjson" \
        -f "${script_dir}/verify-snowflake-appends.jq" >"${case_dir}/verdict.json" \
        || snowflake_appends_fail observation 'could not judge the snowflake-appends evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see snowflake-appends/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/verdict.json")
}

# --- The run -------------------------------------------------------------------------------------

snowflake_appends_start_destination() {
    local case_dir="$1"
    phase 'snowflake appends: the destination'
    failure_category=setup
    snowflake_appends_make_identity >"${case_dir}/identity.log" 2>&1 \
        || snowflake_appends_fail setup "the run's certificates could not be made; see snowflake-appends/identity.log"
    compose up --detach --no-deps snowflake-engine snowflake \
        || snowflake_appends_fail setup 'the Snowflake destination could not be started'
    wait_for 'the Snowflake service carries out a statement' "${snowflake_appends_destination_bound}" \
        snowflake_appends_engine_ready \
        || snowflake_appends_fail setup 'the Snowflake service did not start'
    wait_for 'its HTTPS front does' "${snowflake_appends_destination_bound}" snowflake_appends_front_ready \
        || snowflake_appends_fail setup 'the HTTPS front of the Snowflake service did not start'
    local table table_options=()
    for table in "${snowflake_appends_tables[@]}"; do
        table_options+=(--table "${table}")
    done
    snowflake_appends_tables_client provision --service http://snowflake-engine:64616 \
        --database CHAOS --schema APPENDS "${table_options[@]}" >"${case_dir}/provision.log" 2>&1 \
        || snowflake_appends_fail setup 'the Snowflake tables could not be created; see snowflake-appends/provision.log'
}

# Gives every change the time that the records in motion can take.
snowflake_appends_raise_limits() {
    local case_dir="$1"
    cli_command "ALTER CLUSTER SET ENTITY_GATE_DEADLINE = ${snowflake_appends_change_limit}, DOMAIN_DRAIN_TIMEOUT = ${snowflake_appends_change_limit};" \
        >"${case_dir}/limits.txt" 2>&1 \
        || snowflake_appends_fail product "ENTITY_GATE_DEADLINE and DOMAIN_DRAIN_TIMEOUT could not be set to ${snowflake_appends_change_limit}; see snowflake-appends/limits.txt"
}

snowflake_appends_install() {
    local case_dir="$1"
    phase 'snowflake appends: install the graph'
    failure_category=product
    snowflake_appends_raise_limits "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${snowflake_appends_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || snowflake_appends_fail product "the domain ${snowflake_appends_domain} could not be created; see snowflake-appends/create-domain.txt"
    snowflake_appends_cli "CREATE RESOURCE ${snowflake_appends_resource};" >"${case_dir}/create-resource.txt" 2>&1 \
        || snowflake_appends_fail product "the resource ${snowflake_appends_resource} could not be created; see snowflake-appends/create-resource.txt"
    snowflake_appends_upload "${case_dir}" 1 \
        || snowflake_appends_fail product "the client's files were not uploaded; see snowflake-appends/upload-version-1.txt"
    cp "${script_dir}/fixtures/snowflake-appends.plexus" "${artifact_dir}/fixtures/snowflake-appends.plexus"
    snowflake_appends_cli "$(<"${artifact_dir}/fixtures/snowflake-appends.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || snowflake_appends_fail product 'the snowflake-appends graph could not be installed; see snowflake-appends/configure-plexus.txt'
    snowflake_appends_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || snowflake_appends_fail product "START of ${snowflake_appends_domain} was not acknowledged; see snowflake-appends/start.txt"
    local owner
    owner="$(snowflake_appends_owner)"
    if ((node_count == 3)); then
        snowflake_appends_cli "$(snowflake_appends_relocation "${owner}")" >"${case_dir}/place-emitters.txt" 2>&1 \
            || snowflake_appends_fail product "the emitters could not be placed on ${owner}; see snowflake-appends/place-emitters.txt"
        snowflake_appends_cli 'RELOCATE RELAY chaos_appends_records ONTO NODE node-2 IGNORE PREFERENCES;' \
            >"${case_dir}/place-relay.txt" 2>&1 \
            || snowflake_appends_fail product 'the relay could not be placed on node-2; see snowflake-appends/place-relay.txt'
    fi
    wait_for "both emitters ready on ${owner}" "${snowflake_appends_placement_bound}" \
        snowflake_appends_placed "${case_dir}" "${owner}" \
        || snowflake_appends_fail product "an emitter did not become ready on ${owner}; see snowflake-appends/describe-${snowflake_appends_emitters[0]}.txt and describe-${snowflake_appends_emitters[1]}.txt"
}

snowflake_appends_begin_posts() {
    local case_dir="$1"
    phase 'snowflake appends: posts from sixteen workers'
    failure_category=controller
    local input="${artifact_dir}/endpoints/appends-input.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson count "${snowflake_appends_records}" \
        -f "${script_dir}/fixtures/generate-snowflake-appends.jq" >"${input}"
    [[ "$(wc -l <"${input}")" -eq "${snowflake_appends_records}" ]] \
        || snowflake_appends_fail controller 'the snowflake-appends fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    local since_ms
    since_ms="$(epoch_ms)"
    CHAOS_ENDPOINT_TARGETS="$(snowflake_appends_targets)" compose up --detach --no-deps snowflake-appends-load \
        || snowflake_appends_fail controller 'the snowflake-appends client could not be started'
    failure_category=product
    wait_for 'the domain completes posts' "${snowflake_appends_serving_bound}" snowflake_appends_serving "${since_ms}" \
        || snowflake_appends_fail product "a node completed no request within ${snowflake_appends_serving_bound}s; see snowflake-appends/posts.ndjson"
}

snowflake_appends_change_under_broken_answers() {
    local case_dir="$1"
    phase 'snowflake appends: broken answers to inserts of both tables'
    failure_category=product
    snowflake_appends_front_begin break-answers
    wait_for 'every kind of broken answer at both tables' "${snowflake_appends_break_bound}" \
        snowflake_appends_every_break "${case_dir}" \
        || snowflake_appends_fail product "a table did not see every kind of broken answer within ${snowflake_appends_break_bound}s; see snowflake-appends/writes.json"
    if ((node_count == 3)); then
        snowflake_appends_move "${case_dir}" nervix-1
        snowflake_appends_move "${case_dir}" nervix-3
    fi
    snowflake_appends_change "${case_dir}" \
        "ALTER SNOWFLAKE TABLE EMITTER ${snowflake_appends_emitters[0]} SET BATCH MAX MESSAGES 50 MAX SIZE 64KiB;"
    snowflake_appends_change "${case_dir}" "ALTER SNOWFLAKE CLIENT ${snowflake_appends_client} SET MAX REQUESTS 2;"
    snowflake_appends_upload "${case_dir}" 2 \
        || snowflake_appends_fail product "the client's new files were not uploaded; see snowflake-appends/upload-version-2.txt"
    snowflake_appends_change "${case_dir}" \
        "REBIND RESOURCE ${snowflake_appends_resource} TO VERSION 2 FOR CLIENT ${snowflake_appends_client};"
    if snowflake_appends_made "${case_dir}"; then
        snowflake_appends_revoke_first_token
    fi
    phase 'snowflake appends: whole answers again'
    snowflake_appends_front_end break-answers
    wait_for 'every broken insert is settled' "${snowflake_appends_settle_bound}" snowflake_appends_settled "${case_dir}" || true
}

snowflake_appends_end_posts() {
    local case_dir="$1"
    phase 'snowflake appends: the posts end'
    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-endpoint"
    wait_for 'the snowflake-appends client stopped' "${snowflake_appends_client_bound}" \
        endpoint_statement_client_exited snowflake-appends-load \
        || snowflake_appends_fail controller 'the snowflake-appends client did not stop'
    endpoint_statement_read_ledger snowflake-appends-load "${case_dir}/posts.ndjson" \
        || snowflake_appends_fail controller 'the client ledger could not be read from its log'
    local client_id
    client_id="$(owned_service_container snowflake-appends-load)" \
        || snowflake_appends_fail controller 'the snowflake-appends client container is gone'
    run_bounded 30 docker logs "${client_id}" 1>/dev/null 2>"${case_dir}/client.stderr" || true
    jq -e -s --argjson workers "${snowflake_appends_workers}" \
        '[.[] | select(.kind == "posts_finished")] | length == $workers' "${case_dir}/posts.ndjson" >/dev/null \
        || snowflake_appends_fail controller 'a client worker did not record its end; see snowflake-appends/client.stderr'
    failure_category=product
    snowflake_appends_cli "DESCRIBE CLIENT ${snowflake_appends_client};" >"${case_dir}/describe-client.txt" 2>&1 \
        || snowflake_appends_fail product "the client could not be described; see snowflake-appends/describe-client.txt"
    snowflake_appends_statement "${case_dir}" end 'STOP;'
}

run_snowflake_appends() {
    local case_dir="${artifact_dir}/snowflake-appends"
    mkdir -p "${case_dir}/statements" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    : >"${case_dir}/steps.ndjson"
    : >"${case_dir}/windows.ndjson"
    : >"${case_dir}/samples.ndjson"

    snowflake_appends_start_destination "${case_dir}"
    snowflake_appends_install "${case_dir}"
    snowflake_appends_begin_posts "${case_dir}"
    snowflake_appends_measure "${case_dir}" one-place
    snowflake_appends_change_under_broken_answers "${case_dir}"
    snowflake_appends_measure "${case_dir}" two-places

    snowflake_appends_front_begin slow-inserts
    local round
    for ((round = 1; round <= snowflake_appends_stops; round++)); do
        snowflake_appends_stop_round "${case_dir}" "${round}"
    done
    if ((node_count == 3)); then
        snowflake_appends_restart_node "${case_dir}" "$(snowflake_appends_owner)"
    fi
    snowflake_appends_front_end slow-inserts
    snowflake_appends_end_posts "${case_dir}"
    check_support_containers

    snowflake_appends_verify "${case_dir}"
    failure_category=observation
    jq -n --slurpfile posts "${case_dir}/posts.ndjson" --slurpfile writes "${case_dir}/writes.json" \
        --slurpfile windows "${case_dir}/windows.ndjson" --slurpfile samples "${case_dir}/samples.ndjson" \
        --slurpfile steps "${case_dir}/steps.ndjson" \
        -f "${script_dir}/snowflake-appends-measures.jq" >"${case_dir}/measures.json" \
        || snowflake_appends_fail observation 'the measurements could not be read from the ledgers'
    recovery_final_boundary
    jq -n --arg domain "${snowflake_appends_domain}" --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile measures "${case_dir}/measures.json" --slurpfile rows "${case_dir}/rows.json" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, posts: ($answers[0] | {posts, by_answer, in_hand}),
          tables: ($rows[0] | map_values(.held)), measures: $measures[0],
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "snowflake-appends/verdict.json", steps: "snowflake-appends/steps.ndjson",
                     answers: "snowflake-appends/answers.json", writes: "snowflake-appends/writes.json",
                     rows: "snowflake-appends/rows.json", exercise: "snowflake-appends/exercise.json",
                     measures: "snowflake-appends/measures.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/snowflake-appends-progress.json"
}
