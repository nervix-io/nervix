#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# iceberg-commit-drop scenario: a DROP EMITTER that lands while an Iceberg emitter removes the
# staging file of a commit its catalog applied, judged by the endpoint's answer to every post and
# by what the table holds.
#
# The domain chaos_iceberg_drop installs fixtures/iceberg-commit-drop.plexus: an HTTP ENDPOINT
# ingestor in MODE ACK, which answers each post once its records' graph acknowledgement completes,
# a relay parametrized by branch, and an Iceberg table emitter that stages every carrier in a file of
# the node's temporary directory and commits what it staged 20 seconds later. Every node keeps its
# temporary directory on a filesystem of its own (storage-faults.sh). The run provisions the table in
# the run's Iceberg REST catalog, places the emitter, posts every record at once from one worker
# per record, and waits until the emitter's owner reports them staged. It then freezes that node's
# staging filesystem, so the commit the catalog applies next waits in the kernel to remove its
# staging file, drops the emitter there, collects the answer to every post, and thaws.
#
# The table holds every record, so every sender must hear 200. The verdict
# (verify-iceberg-commit-drop.jq) names a post answered 503 for a record the table holds, and checks
# that the table holds each record once and that the drop discarded nothing. A failing verdict names
# its symptoms in results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

iceberg_drop_domain=chaos_iceberg_drop
iceberg_drop_emitter=chaos_iceberg_rows
iceberg_drop_namespace=chaos_iceberg_drop
iceberg_drop_table=records
iceberg_drop_location=s3://nervix-iceberg/tables/chaos-iceberg-drop
iceberg_drop_catalog=http://catalog:8181
iceberg_drop_warehouse=s3://nervix-iceberg/warehouse
# The records the client posts, one worker each, so every post waits for its answer at once.
iceberg_drop_records=8
# External bounds, in seconds. The emitter commits 20 seconds after it staged the first record.
iceberg_drop_destination_bound=180
iceberg_drop_placement_bound=60
iceberg_drop_staged_bound=60
iceberg_drop_commit_bound=90
iceberg_drop_answer_bound=180
iceberg_drop_drop_bound=300

iceberg_drop_fail() {
    recovery_fail "$@"
}

iceberg_drop_cli() {
    run_cli "${iceberg_drop_domain}" "$1"
}

# The node the emitter runs on: node-3 of three nodes, so its records cross nodes, or the one node.
iceberg_drop_owner() {
    if [[ "${node_count}" == 3 ]]; then
        printf 'node-3\n'
    else
        printf 'node-1\n'
    fi
}

# The container host of node NAME.
iceberg_drop_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

# Runs iceberg-catalog.py COMMAND against the run's catalog, with ARGS after the catalog's own.
iceberg_drop_catalog_client() {
    local command="$1"
    shift
    compose run --rm --no-deps -T iceberg-catalog-client "${command}" \
        --catalog "${iceberg_drop_catalog}" --warehouse "${iceberg_drop_warehouse}" "$@" </dev/null
}

# Writes what the table's current snapshot holds to OUTPUT and prints its total records.
iceberg_drop_snapshot() {
    local output="$1"
    iceberg_drop_catalog_client snapshot --namespace "${iceberg_drop_namespace}" \
        --table "${iceberg_drop_table}" >"${output}" 2>"${output}.stderr" || return 1
    jq -er '.total_records' "${output}"
}

# True once the catalog serves its configuration.
iceberg_drop_catalog_ready() {
    iceberg_drop_catalog_client ready >/dev/null 2>&1
}

# True once the object store holds the bucket: the one-shot creator exited 0.
iceberg_drop_bucket_created() {
    local container_id
    container_id="$(owned_service_container object-store-init)" || return 1
    load_exited_cleanly "${container_id}"
}

# True once DESCRIBE EMITTER names OWNER as the emitter's owner and reports its status OK.
iceberg_drop_emitter_placed() {
    local owner="$1"
    local output="$2"
    iceberg_drop_cli "DESCRIBE EMITTER ${iceberg_drop_emitter};" >"${output}" 2>&1 || return 1
    grep -Fxq "owner: ${owner}" "${output}" && grep -Fxq 'status: OK' "${output}"
}

# The client's ledger of posts, as the runner last read it from the client's log.
iceberg_drop_ledger() {
    printf '%s\n' "${artifact_dir}/iceberg-commit-drop/posts.ndjson"
}

# Reads what the client has written to standard output so far into its ledger, replacing it in one
# rename. The client writes its diagnostics to standard error, which this discards.
iceberg_drop_read_ledger() {
    local ledger container_id
    ledger="$(iceberg_drop_ledger)"
    container_id="$(owned_service_container iceberg-commit-drop-load)" || return 1
    run_bounded 30 docker logs "${container_id}" 2>/dev/null >"${ledger}.next" || return 1
    mv "${ledger}.next" "${ledger}"
}

# True once every worker of the client recorded its end: every post was answered or ended.
iceberg_drop_posts_ended() {
    iceberg_drop_read_ledger || return 1
    jq -e -s --argjson workers "${iceberg_drop_records}" \
        '[.[] | select(.kind == "posts_finished")] | length == $workers' "$(iceberg_drop_ledger)" >/dev/null
}

# True once the owner HOST reports every record staged in the emitter. Appends each observation to
# CASE_DIR/staged.ndjson.
iceberg_drop_staged() {
    local case_dir="$1"
    local host="$2"
    local scrape="${case_dir}/metrics-${host}.txt"
    helper_request probe wget -q -T 5 -O - "http://${host}:9090/metrics" </dev/null >"${scrape}" || return 1
    local staged
    staged="$(metric_value "${scrape}" nervix_emitter_work_messages \
        "emitter=\"${iceberg_drop_emitter}\"" 'state="staged"')"
    jq -nc --argjson at_ms "$(epoch_ms)" --arg staged "${staged:-}" \
        '{at_ms: $at_ms, staged: (if $staged == "" then null else ($staged | tonumber) end)}' \
        >>"${case_dir}/staged.ndjson"
    [[ -n "${staged}" ]] && awk -v staged="${staged}" -v wanted="${iceberg_drop_records}" \
        'BEGIN { exit !(staged + 0 >= wanted + 0) }'
}

# True once the table's current snapshot holds every record. Appends each observation to
# CASE_DIR/commits.ndjson.
iceberg_drop_committed() {
    local case_dir="$1"
    local total
    total="$(iceberg_drop_snapshot "${case_dir}/snapshot.attempt.json")" || return 1
    jq -c --argjson at_ms "$(epoch_ms)" '. + {at_ms: $at_ms}' "${case_dir}/snapshot.attempt.json" \
        >>"${case_dir}/commits.ndjson"
    ((total >= iceberg_drop_records))
}

# True once the drop that runs in the background has ended.
iceberg_drop_dropped() {
    local case_dir="$1"
    [[ -s "${case_dir}/drop.exit" ]]
}

# Runs storage-faults.sh COMMAND for the staging filesystem of HOST, recording its output in
# CASE_DIR/storage-COMMAND.txt.
iceberg_drop_storage() {
    local case_dir="$1"
    local command="$2"
    local host="$3"
    "${script_dir}/storage-faults.sh" "${command}" --run-id "${run_id}" \
        --image "${tool_image_ids[storage]}" --directory "${staging_dir}" --name "${host}" \
        --output "${case_dir}/storage-${command}.txt"
}

# Summarizes the endpoint's answer to every post into CASE_DIR/answers.json, by status and outcome.
iceberg_drop_answers() {
    local case_dir="$1"
    jq -s '
        [.[] | select(.kind == "post")] as $posts
        | def sequences(f): [$posts[] | select(f) | .sequence] | sort;
        {posts: ($posts | length),
         by_status: ($posts | group_by(.status) | map({key: (.[0].status | tostring), value: length})
                     | from_entries),
         completed: sequences(.status == 200),
         refused: sequences(.status == 503 and .outcome.outcome == "processing_failed"),
         unanswered: sequences(.status == null),
         unexpected: [$posts[] | select(.status != null and .status != 200
                                        and (.status != 503 or .outcome.outcome != "processing_failed"))
                      | {sequence, status, outcome}]}
    ' "$(iceberg_drop_ledger)" >"${case_dir}/answers.json"
}

# Records the drop into CASE_DIR/drop.json from its exit status in drop.exit and its answer in
# drop.txt: what the answer says the emitter discarded, whether that is nothing, and how many
# undelivered records it names. A drop that never ran, or never answered, has no exit status.
iceberg_drop_drop_record() {
    local case_dir="$1"
    local exit_code=null
    if [[ -s "${case_dir}/drop.exit" ]]; then
        exit_code="$(<"${case_dir}/drop.exit")"
    fi
    local answer=""
    if [[ -f "${case_dir}/drop.txt" ]]; then
        answer="$(<"${case_dir}/drop.txt")"
    fi
    jq -n --argjson exit_code "${exit_code}" --arg answer "${answer}" --arg emitter "${iceberg_drop_emitter}" '
        ([$answer | scan("emitter \u0027" + $emitter + "\u0027 discarded ([^\n]*)")] | first // [null] | .[0])
            as $discarded
        | {exit_code: $exit_code, discarded: $discarded,
           discarded_nothing: (($discarded // "") | startswith("nothing")),
           undelivered: ([($discarded // "") | scan("undelivered records \\(([0-9]+)\\)")] | first // [null]
                         | .[0] | if . == null then 0 else tonumber end)}' >"${case_dir}/drop.json"
}

# The run judges nothing unless it caught the commit: the owner reported every record staged before
# the freeze, the table held none of them once the freeze was proven and all of them while it held,
# and the drop began while it held.
iceberg_drop_exercised() {
    local case_dir="$1"
    jq -e '.staged_before_freeze and .freeze_proven and .table_empty_when_frozen
           and .committed_while_frozen and .drop_while_frozen and .thaw_proven' \
        "${case_dir}/exercise.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
iceberg_drop_verify() {
    local case_dir="$1"
    phase 'iceberg commit drop: verdict'
    failure_category=controller
    iceberg_drop_answers "${case_dir}" \
        || iceberg_drop_fail controller 'the answers to the posts could not be read from the client ledger'
    failure_category=injection
    iceberg_drop_exercised "${case_dir}" \
        || iceberg_drop_fail injection 'the run did not catch the commit while the staging of its emitter was frozen; see iceberg-commit-drop/exercise.json'
    failure_category=observation
    iceberg_drop_snapshot "${case_dir}/snapshot-final.json" >/dev/null \
        || iceberg_drop_fail observation 'the table could not be read after the drop; see iceberg-commit-drop/snapshot-final.json.stderr'
    jq -n --slurpfile answers "${case_dir}/answers.json" --slurpfile table "${case_dir}/snapshot-final.json" \
        --slurpfile drop "${case_dir}/drop.json" --argjson expected "${iceberg_drop_records}" \
        -f "${script_dir}/verify-iceberg-commit-drop.jq" >"${case_dir}/verdict.json" \
        || iceberg_drop_fail observation 'could not judge the iceberg-commit-drop evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see iceberg-commit-drop/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/verdict.json")
}

run_iceberg_commit_drop() {
    local case_dir="${artifact_dir}/iceberg-commit-drop"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    local owner owner_host
    owner="$(iceberg_drop_owner)"
    owner_host="$(iceberg_drop_host "${owner}")"
    local staged_before_freeze=false freeze_proven=false table_empty_when_frozen=false
    local committed_while_frozen=false drop_while_frozen=false thaw_proven=false

    phase 'iceberg commit drop: the destination'
    failure_category=setup
    compose up --detach --no-deps object-store catalog object-store-init \
        || iceberg_drop_fail setup 'the Iceberg destination could not be started'
    wait_for 'the bucket exists' "${iceberg_drop_destination_bound}" iceberg_drop_bucket_created \
        || iceberg_drop_fail setup 'the object store did not create its bucket'
    wait_for 'the Iceberg catalog serves its configuration' "${iceberg_drop_destination_bound}" \
        iceberg_drop_catalog_ready \
        || iceberg_drop_fail setup 'the Iceberg catalog did not start'
    iceberg_drop_catalog_client provision --namespace "${iceberg_drop_namespace}" \
        --table "${iceberg_drop_table}" --location "${iceberg_drop_location}" \
        --column event_id:string --column branch_name:string --column sequence:long --column content:string \
        >"${case_dir}/provision.json" 2>"${case_dir}/provision.stderr" \
        || iceberg_drop_fail setup 'the Iceberg table could not be provisioned; see iceberg-commit-drop/provision.stderr'

    phase 'iceberg commit drop: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${iceberg_drop_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || iceberg_drop_fail product "the domain ${iceberg_drop_domain} could not be created; see iceberg-commit-drop/create-domain.txt"
    cp "${script_dir}/fixtures/iceberg-commit-drop.plexus" "${artifact_dir}/fixtures/iceberg-commit-drop.plexus"
    iceberg_drop_cli "$(<"${artifact_dir}/fixtures/iceberg-commit-drop.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || iceberg_drop_fail product 'the iceberg-commit-drop graph could not be installed; see iceberg-commit-drop/configure-plexus.txt'
    iceberg_drop_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || iceberg_drop_fail product "START of ${iceberg_drop_domain} was not acknowledged; see iceberg-commit-drop/start.txt"
    if [[ "${node_count}" == 3 ]]; then
        iceberg_drop_cli "RELOCATE EMITTER ${iceberg_drop_emitter} ONTO NODE ${owner} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-emitter.txt" 2>&1 \
            || iceberg_drop_fail product "the emitter could not be placed on ${owner}; see iceberg-commit-drop/relocate-emitter.txt"
    fi
    wait_for "the emitter ready on ${owner}" "${iceberg_drop_placement_bound}" \
        iceberg_drop_emitter_placed "${owner}" "${case_dir}/describe-emitter.txt" \
        || iceberg_drop_fail product "the emitter did not become ready on ${owner}; see iceberg-commit-drop/describe-emitter.txt"

    phase 'iceberg commit drop: posts wait for the commit'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${iceberg_drop_records}" \
        -f "${script_dir}/fixtures/generate-iceberg-commit-drop.jq" >"${artifact_dir}/endpoints/iceberg-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/iceberg-input.ndjson")" -eq "${iceberg_drop_records}" ]] \
        || iceberg_drop_fail controller 'the iceberg-commit-drop fixture generation was incomplete'
    CHAOS_ENDPOINT_TARGETS="nervix-1:8080" CHAOS_ICEBERG_COMMIT_DROP_WORKERS="${iceberg_drop_records}" \
        compose up --detach --no-deps iceberg-commit-drop-load \
        || iceberg_drop_fail controller 'the iceberg-commit-drop client could not be started'
    : >"${case_dir}/staged.ndjson"
    failure_category=product
    if wait_for "${iceberg_drop_records} records staged on ${owner}" "${iceberg_drop_staged_bound}" \
        iceberg_drop_staged "${case_dir}" "${owner_host}"; then
        staged_before_freeze=true
    else
        iceberg_drop_fail product "the emitter did not stage the ${iceberg_drop_records} records; see iceberg-commit-drop/staged.ndjson"
    fi

    phase "iceberg commit drop: freeze the staging of ${owner}"
    failure_category=injection
    local frozen_ms
    if iceberg_drop_storage "${case_dir}" freeze "${owner_host}"; then
        freeze_proven=true
        frozen_ms="$(epoch_ms)"
    else
        iceberg_drop_fail injection "the staging of ${owner} was not proven frozen; see iceberg-commit-drop/storage-freeze.txt"
    fi
    local at_freeze
    at_freeze="$(iceberg_drop_snapshot "${case_dir}/snapshot-at-freeze.json")" \
        || iceberg_drop_fail observation 'the table could not be read once the staging was frozen'
    if ((at_freeze == 0)); then
        table_empty_when_frozen=true
    fi

    phase 'iceberg commit drop: the catalog applies the commit'
    failure_category=product
    : >"${case_dir}/commits.ndjson"
    local committed_ms=""
    if ((at_freeze == 0)) && wait_for 'the table holds every record' "${iceberg_drop_commit_bound}" \
        iceberg_drop_committed "${case_dir}"; then
        committed_while_frozen=true
        committed_ms="$(epoch_ms)"
    fi

    phase 'iceberg commit drop: drop the emitter while it removes its staging file'
    rm -f "${case_dir}/drop.exit"
    local drop_requested_ms
    drop_requested_ms="$(epoch_ms)"
    if [[ "${committed_while_frozen}" == true ]]; then
        drop_while_frozen=true
        (
            local compose_call_timeout="${iceberg_drop_drop_bound}"
            local status=0
            iceberg_drop_cli "DROP EMITTER ${iceberg_drop_emitter};" >"${case_dir}/drop.txt" 2>&1 || status=$?
            epoch_ms >"${case_dir}/drop.answered_ms"
            printf '%s\n' "${status}" >"${case_dir}/drop.exit"
        ) &
        iceberg_drop_pid=$!
    fi
    failure_category=product
    wait_for 'every post answered' "${iceberg_drop_answer_bound}" iceberg_drop_posts_ended || true
    local answered_ms
    answered_ms="$(epoch_ms)"

    phase "iceberg commit drop: thaw the staging of ${owner}"
    failure_category=injection
    if iceberg_drop_storage "${case_dir}" thaw "${owner_host}"; then
        thaw_proven=true
    else
        iceberg_drop_fail injection "the staging of ${owner} was not proven thawed; see iceberg-commit-drop/storage-thaw.txt"
    fi
    failure_category=product
    if [[ "${drop_while_frozen}" == true ]]; then
        wait_for 'the drop answered' "${iceberg_drop_drop_bound}" iceberg_drop_dropped "${case_dir}" \
            || iceberg_drop_fail product "DROP EMITTER did not answer within ${iceberg_drop_drop_bound}s of the thaw; see iceberg-commit-drop/drop.txt"
        wait "${iceberg_drop_pid}" 2>/dev/null || true
        iceberg_drop_pid=""
    fi
    # A post the drop or the freeze still held ends once the staging is thawed. One that never ends
    # within the bound is judged unanswered.
    wait_for 'every post answered after the thaw' "${iceberg_drop_answer_bound}" iceberg_drop_posts_ended || true
    failure_category=controller
    iceberg_drop_read_ledger || iceberg_drop_fail controller 'the client ledger could not be read from its log'
    local client_id
    client_id="$(owned_service_container iceberg-commit-drop-load)" \
        || iceberg_drop_fail controller 'the iceberg-commit-drop client container is gone'
    run_bounded 30 docker logs "${client_id}" 1>/dev/null 2>"${case_dir}/client.stderr" || true

    jq -n --argjson staged_before_freeze "${staged_before_freeze}" --argjson freeze_proven "${freeze_proven}" \
        --argjson table_empty_when_frozen "${table_empty_when_frozen}" \
        --argjson committed_while_frozen "${committed_while_frozen}" \
        --argjson drop_while_frozen "${drop_while_frozen}" --argjson thaw_proven "${thaw_proven}" \
        --arg owner "${owner}" --arg frozen_ms "${frozen_ms:-}" --arg committed_ms "${committed_ms}" \
        --argjson drop_requested_ms "${drop_requested_ms}" --argjson answered_ms "${answered_ms}" \
        '{owner: $owner, staged_before_freeze: $staged_before_freeze, freeze_proven: $freeze_proven,
          table_empty_when_frozen: $table_empty_when_frozen, committed_while_frozen: $committed_while_frozen,
          drop_while_frozen: $drop_while_frozen, thaw_proven: $thaw_proven,
          frozen_ms: ($frozen_ms | tonumber? // null), committed_ms: ($committed_ms | tonumber? // null),
          drop_requested_ms: $drop_requested_ms, posts_ended_ms: $answered_ms}' >"${case_dir}/exercise.json"
    iceberg_drop_drop_record "${case_dir}"

    check_support_containers
    iceberg_drop_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${iceberg_drop_domain}" --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile exercise "${case_dir}/exercise.json" --slurpfile drop "${case_dir}/drop.json" \
        --slurpfile table "${case_dir}/snapshot-final.json" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, exercise: $exercise[0], posts: ($answers[0] | {posts, by_status}),
          drop: $drop[0], table: $table[0], verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "iceberg-commit-drop/verdict.json", answers: "iceberg-commit-drop/answers.json",
                     exercise: "iceberg-commit-drop/exercise.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/iceberg-commit-drop-progress.json"
}
