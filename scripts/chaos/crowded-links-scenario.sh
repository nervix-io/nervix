#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# crowded-links scenario: a client confirms deliveries and submits batches to a server whose memory
# for what other servers send is taken, judged by the answers the client gets and by a strict delivery
# ledger. The baseline path keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_links installs fixtures/crowded-links.plexus. Node-3 owns four observed paths, each
# from a client ingestor through a relay to a client emitter, and the relays and the emitter of the
# crowd, which node-2 sends. node-launch.sh gives node-3 an 8 MiB Data limit with 1536 KiB encoded,
# 1536 KiB decoded and 768 KiB scratch relay operation bounds. A relay of the crowd has a place for
# one batch, and its owner and the crowd's emitter take one more each. Of the five batches node-2
# sends to every relay, the later ones therefore wait on node-3 for room in Data.
#
# The client (crowded_links_client.py) runs in the prepared client image. Its session for the observed
# paths is with node-1, so every confirmation and every batch crosses to node-3 on a link that stays
# open. Forwarded submissions reserve producer credit as DataKind::Source and wait behind arriving
# batches when Data is crowded; confirmations travel on Transfer so they keep moving on a crowded
# node. The client holds the deliveries of every path, sends the crowd, and waits until node-3's
# Data memory is crowded. For five seconds it then confirms the held deliveries and submits further
# records, a few at a time. The links' own heartbeats run every two seconds, so the link keeps
# sending heartbeats while submissions wait for Data. Then the client releases the crowd. The whole
# press stays below the ten seconds after which a link that hears nothing ends.
#
# Waiting for memory costs time only. The verdict (verify-crowded-links.jq) is strict: every
# confirmation is answered confirmed, every submission completed, and every record of the client comes
# out exactly once. A server that forgets a confirmation leaves it without an answer, and hands the
# same records out again when the emitter's ACK TIMEOUT of a minute has passed, so the client reads
# on for as long. A batch it forgets is never answered, and its record never comes out. A failing
# verdict names its symptoms in results/symptoms.json, which an expected failure (--expect-failure)
# matches. A run whose client was answered everything passes only if it pressed: node-3's Data memory
# was crowded for most of the press, confirmations were sent during it, and a submission waited
# across a heartbeat of its link.
#
# The baseline emitter runs on node-3 until its traffic is proven, and then moves to node-2, so node-3
# carries nothing but the scenario.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=planned-graph.sh
source "${script_dir}/planned-graph.sh"

crowded_links_domain=chaos_links
# The observed paths and the crowd's relays of the graph.
crowded_links_paths=4
crowded_links_crowd=6
# Where each part runs: the crowded server owns the paths and the crowd's relays, and the crowd's
# sources run on the node that has nothing else of the scenario.
crowded_links_node='node-3'
crowded_links_node_host='nervix-3'
crowded_links_crowd_node='node-2'
crowded_links_baseline_emitter_node='node-2'
# What the crowded server may keep at most for Data. A larger limit would hold more of the crowd at
# once, and the run would not exercise what it is for.
crowded_links_most_memory=$((8 * 1024 * 1024))
# The default --client-link-heartbeat-interval.
crowded_links_heartbeat_ms=2000
# The longest the client may run. It ends within half a minute when every answer comes, and gives an
# answer that never comes two minutes.
crowded_links_client_bound=330

crowded_links_fail() {
    recovery_fail "$@"
}

# What the metrics FILE of the crowded server says about its Data memory, as
# {data_limit, held, waiting, waits, refused}.
crowded_links_memory() {
    awk '
        /^#/ || NF < 2 { next }
        /^nervix_data_limit_bytes / { data_limit += $2 }
        /^nervix_held_memory_bytes / { held += $2 }
        /^nervix_data_requests_waiting[{]/ && /kind="arriving"/ { waiting += $2 }
        /^nervix_data_waits_total[{]/ && /kind="arriving"/ { waits += $2 }
        /^nervix_interconnect_relay_grant_refusals_total[{]/ && /direction="inbound"/ && /reason="memory"/ { refused += $2 }
        END {
            printf "{\"data_limit\": %d, \"held\": %d, \"waiting\": %d, \"waits\": %d, \"refused\": %d}\n",
                data_limit, held, waiting, waits, refused
        }
    ' "$1"
}

# True when MEMORY, a crowded_links_memory reading, is that of a server small enough to be crowded.
crowded_links_small() {
    jq -e --argjson most "${crowded_links_most_memory}" '.data_limit > 0 and .data_limit <= $most' <<<"$1" >/dev/null
}

# Every entity of the graph with the node it must run on, one "KIND NAME NODE" a line.
crowded_links_plan() {
    local number
    for ((number = 1; number <= crowded_links_paths; number++)); do
        printf '%s %s\n' "INGESTOR links_in_${number}" "${crowded_links_node}" \
            "RELAY links_relay_${number}" "${crowded_links_node}" \
            "EMITTER links_out_${number}" "${crowded_links_node}"
    done
    for ((number = 1; number <= crowded_links_crowd; number++)); do
        printf '%s %s\n' "INGESTOR links_crowd_in_${number}" "${crowded_links_crowd_node}" \
            "RELAY links_crowd_relay_${number}" "${crowded_links_node}"
    done
    printf '%s %s\n' 'EMITTER links_crowd_out' "${crowded_links_node}"
}

# True once the client's container ID has stopped, whatever its result.
crowded_links_client_stopped() {
    [[ "$(run_bounded 20 docker inspect --format '{{.State.Running}}' "$1")" == false ]]
}

# Starts the client, waits until it has ended, and keeps its ledger in CASE_DIR/client.ndjson and every
# node's metrics in CASE_DIR/metrics. A client that failed keeps them too, so they can say where the
# crowd was when the memory did not fill.
crowded_links_run_client() {
    local case_dir="$1"
    CHAOS_CROWDED_LINKS_PATHS="${crowded_links_paths}" CHAOS_CROWDED_LINKS_CROWD="${crowded_links_crowd}" \
        compose up --detach --no-deps crowded-links-client \
        || crowded_links_fail controller 'the client could not be started'
    local container_id
    container_id="$(owned_service_container crowded-links-client)" \
        || crowded_links_fail controller 'the client has no container'
    local ended=true
    wait_for 'the client ended' "${crowded_links_client_bound}" crowded_links_client_stopped "${container_id}" \
        || ended=false
    run_bounded 30 docker logs "${container_id}" >"${case_dir}/client.ndjson" 2>"${case_dir}/client.stderr" \
        || crowded_links_fail controller 'the ledger of the client could not be read'
    capture_all_metrics "${case_dir}/metrics"
    [[ "${ended}" == true ]] \
        || crowded_links_fail controller "the client did not end within ${crowded_links_client_bound}s"
    load_exited_cleanly "${container_id}" \
        || crowded_links_fail observation "the client could not finish: $(tail -n 1 "${case_dir}/client.stderr")"
}

# Judges the client's ledger CASE_DIR/client.ndjson and writes CASE_DIR/verdict.json with the symptoms
# it shows and whether the run pressed. Fails when the ledger cannot be judged.
crowded_links_judge() {
    local case_dir="$1"
    local ledger="${case_dir}/client.ndjson"
    local source
    for source in observed crowd; do
        jq -c --arg source "${source}" 'select(.kind == "submitted" and .source == $source) | .record' \
            "${ledger}" >"${artifact_dir}/traffic/crowded-links-${source}-submitted.ndjson" || return 1
    done
    jq -c 'select(.kind == "delivered") | .record' "${ledger}" \
        >"${artifact_dir}/traffic/crowded-links-delivered.ndjson" || return 1
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${artifact_dir}/traffic/crowded-links-delivered.ndjson" \
        --source "observed=${artifact_dir}/traffic/crowded-links-observed-submitted.ndjson" \
        --source "crowd=${artifact_dir}/traffic/crowded-links-crowd-submitted.ndjson" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || return 1
    jq -n --slurpfile ledger "${ledger}" --slurpfile delivery "${case_dir}/delivery.json" \
        --argjson heartbeat_ms "${crowded_links_heartbeat_ms}" \
        -f "${script_dir}/verify-crowded-links.jq" >"${case_dir}/verdict.json"
}

# Judges the scenario and records every symptom as a recovery finding.
crowded_links_verify() {
    local case_dir="$1"
    phase 'crowded links: verdict'
    failure_category=observation
    crowded_links_judge "${case_dir}" \
        || crowded_links_fail observation "the client's ledger cannot be judged; see crowded-links/client.ndjson and crowded-links/delivery.txt"
    jq '{scenario, verdict_file, verdict, symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see crowded-links/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name, .answers) | tojson)' "${case_dir}/verdict.json")
    jq -e '.verdict == "fail" or .press.exercised' "${case_dir}/verdict.json" >/dev/null \
        || crowded_links_fail observation "every answer came, but the client pressed too little to tell: $(jq -c .press "${case_dir}/verdict.json")"
}

run_crowded_links() {
    local case_dir="${artifact_dir}/crowded-links"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'crowded links: leave node-3 to the scenario'
    failure_category=product
    domain_cli_command "RELOCATE EMITTER chaos_emitter ONTO NODE ${crowded_links_baseline_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-baseline-emitter.txt" 2>&1 \
        || crowded_links_fail product 'the baseline emitter could not leave node-3; see crowded-links/relocate-baseline-emitter.txt'
    wait_for "baseline emitter owner ${crowded_links_baseline_emitter_node}" 60 \
        describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
        "${crowded_links_baseline_emitter_node}" "${case_dir}/describe-baseline-emitter.txt" \
        || crowded_links_fail product 'the baseline emitter did not move; see crowded-links/describe-baseline-emitter.txt'

    phase 'crowded links: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${crowded_links_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || crowded_links_fail product "the domain ${crowded_links_domain} could not be created"
    cp "${script_dir}/fixtures/crowded-links.plexus" "${artifact_dir}/fixtures/crowded-links.plexus"
    run_cli "${crowded_links_domain}" "$(<"${artifact_dir}/fixtures/crowded-links.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || crowded_links_fail product 'the crowded-links graph could not be installed; see crowded-links/configure-plexus.txt'
    planned_graph_place "${crowded_links_domain}" crowded_links_plan "${case_dir}"
    run_cli "${crowded_links_domain}" 'START;' >"${case_dir}/start.txt" 2>&1 \
        || crowded_links_fail product "START of ${crowded_links_domain} was not acknowledged; see crowded-links/start.txt"

    phase 'crowded links: the client presses against a full memory'
    failure_category=controller
    capture_all_metrics "${case_dir}/metrics-before" \
        || crowded_links_fail controller 'the metrics before the press could not be read'
    local before
    before="$(crowded_links_memory "${case_dir}/metrics-before/metrics-${crowded_links_node_host}.txt")"
    failure_category=injection
    crowded_links_small "${before}" \
        || crowded_links_fail injection "node-3 must keep at most ${crowded_links_most_memory} bytes for Data, but reports ${before}"
    failure_category=controller
    crowded_links_run_client "${case_dir}"
    check_support_containers

    crowded_links_verify "${case_dir}"
    recovery_final_boundary
    local after
    after="$(crowded_links_memory "${case_dir}/metrics/metrics-${crowded_links_node_host}.txt")"
    jq --arg domain "${crowded_links_domain}" --argjson paths "${crowded_links_paths}" \
        --argjson before "${before}" --argjson after "${after}" \
        '{domain: $domain, paths: $paths, crowded_node: {before: $before, after: $after},
          press, confirmations, submissions, verdict,
          symptoms: [.symptoms[].name],
          evidence: {client: "crowded-links/client.ndjson", verdict: "crowded-links/verdict.json",
                     delivery: "crowded-links/delivery.json", placement: "crowded-links/placement.txt",
                     symptoms: "results/symptoms.json"}}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/crowded-links-progress.json"
}
