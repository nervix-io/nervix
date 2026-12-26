#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# hostname-handover scenario: two hostnames pass from one domain to another while one node is cut off
# from the cluster, and the node catches up on the release and the claim at once with every path of
# both hostnames under traffic.
#
# Four domains install fixtures/hostname-handover.plexus, each with its own hostnames, own path, node
# and output topic. A hostname belongs to one domain, so a taker installs its graph only once its
# giver released the hostname:
#
#   chaos-shop.example    passes from chaos_handover_orders to chaos_handover_billing, whose name
#                         sorts first
#   chaos-depot.example   passes from chaos_handover_catalog to chaos_handover_parcels, whose name
#                         sorts last
#
# Both hostnames have an alias. The giver serves /shared and /given, the taker /shared and /claimed.
# The givers' relays and emitters are pinned to the held node, one follower, so its own requests keep
# running while it is cut off and its loss moves none of their work. The takers' are pinned to the
# leader, so they can start without the held node.
#
# endpoint-client.py posts records to every route of the held node, each record once and never again,
# three workers to a route. Peer-side rules then isolate the held node: it keeps its clients and the
# broker, and every packet between it and the other nodes is dropped. Once the leader counts it as
# lost, each giver drops its ingestors, endpoints and VHOST in one transaction, which finishes without
# the held node. A second client then asks every route of the two connected nodes, one worker to a
# route, and after a pause each taker installs its graph and is started, so the connected nodes
# install the release and the claim one after the other under traffic. That client asks nothing
# before the release, because the givers' relays run on the held node and a request another node took
# for them would wait for it. The held node learns of the release and the claim when the isolation
# heals, and the run counts only when its log shows that it installed them at once.
#
# The verdict (verify-hostname-handover.jq) is strict. One instant has to explain every answer the
# held node gave for a hostname: the giver's whole set before it, the taker's whole set after it, and
# nothing in between. The connected nodes have to show the hostname gone, 404 on every path, between
# the release and the claim. Every record answered 200 is delivered exactly once, to the domain that
# owned the path, and no refused record is delivered. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

hostname_handover_names=(shop depot)
declare -A hostname_handover_givers=([shop]=chaos_handover_orders [depot]=chaos_handover_catalog)
declare -A hostname_handover_takers=([shop]=chaos_handover_billing [depot]=chaos_handover_parcels)
hostname_handover_shared_path=/shared
hostname_handover_given_path=/given
hostname_handover_claimed_path=/claimed
# The two clients, each a Compose service with as many workers as its records take turns over routes:
# every route of the held node takes three turns, and every route of a connected node one. A worker
# posts one record every 100 ms at most, and a client stops on the controller's word long before its
# input ends.
hostname_handover_clients=(held connected)
declare -A hostname_handover_workers=([held]=24 [connected]=16)
declare -A hostname_handover_turns=([held]=3 [connected]=1)
declare -A hostname_handover_first=([held]=1 [connected]=100001)
declare -A hostname_handover_records=([held]=96000 [connected]=64000)
# How often every route must have answered before the isolation.
hostname_handover_warmup_answers=10
# How long the posts go on between the release and the claim, after the claim, and after the held node
# took the claim over.
hostname_handover_gap_seconds=3
hostname_handover_tail_seconds=5
# The widest window, in milliseconds, that the answers of the held node may leave for the instant of
# its switch when it refused no post around it, and how close to that instant every route must have
# been asked. A wider one could hide a gap that no post met.
hostname_handover_window_ms=500
hostname_handover_route_ms=2000
# External bounds, in seconds.
hostname_handover_warmup_bound=90
hostname_handover_lost_bound=90
hostname_handover_statement_bound=120
hostname_handover_catch_up_bound=150
hostname_handover_client_bound=90
hostname_handover_settle_bound=120
# The leader, which runs the takers' work, and the follower that is held back, set by
# hostname_handover_choose_nodes.
hostname_handover_leader=''
hostname_handover_held=''

hostname_handover_fail() {
    recovery_fail "$@"
}

# The hostnames of NAME, the first one its VHOST declares and its alias.
hostname_handover_hosts() {
    printf 'chaos-%s.example\nchaos-%s-alias.example\n' "$1" "$1"
}

# The leader runs the takers' work, and the last follower is held back.
hostname_handover_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || hostname_handover_fail observation 'the cluster status could not be read'
    hostname_handover_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${hostname_handover_leader}" ]] || hostname_handover_held="${node}"
    done
    [[ "${hostname_handover_leader}" =~ ^node-[123]$ ]] \
        || hostname_handover_fail observation "the cluster reports '${hostname_handover_leader}' as its leader"
}

# The graph of DOMAIN: the fixture with the hostnames of NAME, its own PATH, its NODE and its topic.
hostname_handover_graph() {
    local domain="$1"
    local name="$2"
    local path="$3"
    local node="$4"
    local graph
    graph="$(<"${script_dir}/fixtures/hostname-handover.plexus")"
    graph="${graph//chaos_handover_orders/${domain}}"
    graph="${graph//chaos-shop/chaos-${name}}"
    graph="${graph//${hostname_handover_given_path}/${path}}"
    printf '%s\n' "${graph//node-3/${node}}"
}

# Creates DOMAIN and writes its graph to the run's fixtures.
hostname_handover_create() {
    local case_dir="$1"
    local domain="$2"
    cli_command "CREATE UNPACED DOMAIN ${domain};" >"${case_dir}/create-${domain}.txt" 2>&1 \
        || hostname_handover_fail product "the domain ${domain} could not be created; see hostname-handover/create-${domain}.txt"
    hostname_handover_graph "${@:2}" >"${artifact_dir}/fixtures/${domain}.plexus"
}

# Creates DOMAIN and installs its graph.
hostname_handover_install() {
    local case_dir="$1"
    local domain="$2"
    hostname_handover_create "$@"
    run_cli "${domain}" "$(<"${artifact_dir}/fixtures/${domain}.plexus")" >"${case_dir}/configure-${domain}.txt" 2>&1 \
        || hostname_handover_fail product "the graph of ${domain} could not be installed; see hostname-handover/configure-${domain}.txt"
}

# What the verdict judges: the held node, the nodes that stay connected, each hostname with its
# giver and taker, and the paths.
hostname_handover_plan() {
    local names=()
    local name
    for name in "${hostname_handover_names[@]}"; do
        names+=("$(jq -nc --arg name "${name}" --arg giver "${hostname_handover_givers[${name}]}" \
            --arg taker "${hostname_handover_takers[${name}]}" \
            --argjson hosts "$(hostname_handover_hosts "${name}" | jq -R . | jq -sc .)" \
            '{name: $name, hosts: $hosts, giver: $giver, taker: $taker}')")
    done
    printf '%s\n' "${names[@]}" | jq -s --arg held "nervix-${hostname_handover_held#node-}:8080" \
        --argjson targets "$(printf '%s:8080\n' "${node_hosts[@]}" | jq -R . | jq -sc .)" \
        --arg shared "${hostname_handover_shared_path}" --arg given "${hostname_handover_given_path}" \
        --arg claimed "${hostname_handover_claimed_path}" \
        '{held: $held, survivors: ($targets - [$held]), hostnames: .,
          paths: {shared: $shared, given: $given, claimed: $claimed}}'
}

# The routes CLIENT's workers post to, one per worker, from the PLAN file: every path of each
# hostname and the shared path of its alias, on the held node or on every connected one, each as many
# times as it takes turns.
hostname_handover_routes() {
    local client="$1"
    local plan="$2"
    jq -c --arg client "${client}" --argjson turns "${hostname_handover_turns[${client}]}" '
        .paths as $paths
        | [.hostnames[] | (.hosts[0] | {host: ., path: $paths[]}), {host: .hosts[1], path: $paths.shared}] as $routes
        | [(if $client == "held" then .held else .survivors[] end) as $target
           | range($turns) | $routes[] | {target: $target} + .]' "${plan}"
}

# Writes the input of CLIENT and the routes its records take turns over.
hostname_handover_write_input() {
    local case_dir="$1"
    local client="$2"
    local routes="${case_dir}/routes-${client}.json"
    local input="${artifact_dir}/endpoints/handover-${client}-input.ndjson"
    hostname_handover_routes "${client}" "${case_dir}/plan.json" >"${routes}"
    [[ "$(jq length "${routes}")" -eq "${hostname_handover_workers[${client}]}" ]] \
        || hostname_handover_fail controller "the routes do not give every worker of the ${client} client one route"
    jq -nc --arg run_id "${run_id}" --argjson first "${hostname_handover_first[${client}]}" \
        --argjson count "${hostname_handover_records[${client}]}" --argjson routes "$(<"${routes}")" \
        -f "${script_dir}/fixtures/generate-hostname-handover.jq" >"${input}"
    [[ "$(wc -l <"${input}")" -eq "${hostname_handover_records[${client}]}" ]] \
        || hostname_handover_fail controller "the input of the ${client} client is incomplete"
}

# Starts CLIENT, whose workers begin to post at once.
hostname_handover_start_client() {
    compose up --detach --no-deps "hostname-handover-$1-load" \
        || hostname_handover_fail controller "the hostname-handover client of the $1 routes could not be started"
}

# CLIENT's ledger of posts, as the runner last read it from the client's log.
hostname_handover_ledger() {
    printf '%s\n' "${artifact_dir}/hostname-handover/posts-$1.ndjson"
}

# Reads what CLIENT has written to standard output so far into its ledger, replacing it in one
# rename. The client writes its diagnostics to standard error, which this discards.
hostname_handover_read_ledger() {
    local client="$1"
    local ledger container_id
    ledger="$(hostname_handover_ledger "${client}")"
    container_id="$(owned_service_container "hostname-handover-${client}-load")" || return 1
    run_bounded 60 docker logs "${container_id}" 2>/dev/null >"${ledger}.next" || return 1
    mv "${ledger}.next" "${ledger}"
}

# True once every route of the held node answered as the giver's set does, WARMUP times: 200 on its
# own paths and 404 on the path only the taker has.
hostname_handover_warmed_up() {
    hostname_handover_read_ledger held || return 1
    jq -e -s --argjson answers "${hostname_handover_warmup_answers}" --arg claimed "${hostname_handover_claimed_path}" \
        --argjson routes "$(jq 'unique | length' "${artifact_dir}/hostname-handover/routes-held.json")" '
        [.[] | select(.kind == "post" and .status == (if .path == $claimed then 404 else 200 end))]
        | group_by([.target, .host, .path])
        | length == $routes and all(.[]; length >= $answers)
    ' "$(hostname_handover_ledger held)" >/dev/null
}

# True once CLIENT asked every one of its routes on the path only the taker has and got 200, for every
# hostname and node.
hostname_handover_taken_over() {
    local client="$1"
    hostname_handover_read_ledger "${client}" || return 1
    jq -e -s --arg claimed "${hostname_handover_claimed_path}" \
        --argjson routes "$(jq --arg claimed "${hostname_handover_claimed_path}" \
            '[.[] | select(.path == $claimed)] | unique | length' \
            "${artifact_dir}/hostname-handover/routes-${client}.json")" '
        [.[] | select(.kind == "post" and .path == $claimed and .status == 200) | [.target, .host]]
        | unique | length == $routes
    ' "$(hostname_handover_ledger "${client}")" >/dev/null
}

# True when both client containers have exited with status zero.
hostname_handover_clients_exited() {
    local client container_id
    for client in "${hostname_handover_clients[@]}"; do
        container_id="$(owned_service_container "hostname-handover-${client}-load")" || return 1
        load_exited_cleanly "${container_id}" || return 1
    done
}

# Writes the status HOST reports on its own route into CASE_DIR/status/LABEL.json.
hostname_handover_status() {
    local case_dir="$1"
    local label="$2"
    local host="$3"
    mkdir -p "${case_dir}/status"
    cli_host="${host}"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status/${label}.txt" 2>&1 || return 1
    status_record "${case_dir}/status/${label}.txt" "${host}" "$(date +%s%N)" >"${case_dir}/status/${label}.json"
    jq -e '.answered' "${case_dir}/status/${label}.json" >/dev/null
}

# True once the leader records the held node as lost.
hostname_handover_held_lost() {
    hostname_handover_status "$1" lost "nervix-${hostname_handover_leader#node-}" || return 1
    jq -e --arg held "${hostname_handover_held}" '.lost | index([$held])' "$1/status/lost.json" >/dev/null
}

# Makes one STATEMENT of KIND for the hostname NAME in DOMAIN through the leader and appends its
# record to CASE_DIR/statements.ndjson: when it was requested and answered, and its exit status.
hostname_handover_statement() {
    local case_dir="$1"
    local kind="$2"
    local name="$3"
    local domain="$4"
    local statement="$5"
    local requested_ms answered_ms
    local status=0
    cli_host="nervix-${hostname_handover_leader#node-}"
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${hostname_handover_statement_bound}"
        run_cli "${domain}" "${statement}"
    ) >"${case_dir}/${kind}-${name}.txt" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    jq -nc --arg kind "${kind}" --arg name "${name}" --arg domain "${domain}" --arg text "${statement}" \
        --argjson requested_ms "${requested_ms}" --argjson answered_ms "${answered_ms}" --argjson exit_code "${status}" \
        '{hostname: $name, kind: $kind, domain: $domain, text: $text, requested_ms: $requested_ms,
          answered_ms: $answered_ms, exit_code: $exit_code}' >>"${case_dir}/statements.ndjson"
    printf '%s of %s by %s answered in %sms with exit %s: %s\n' "${kind}" "${name}" "${domain}" \
        "$((answered_ms - requested_ms))" "${status}" "$(tr '\n' ' ' <"${case_dir}/${kind}-${name}.txt")"
}

# While the held node is cut off: releases both hostnames, then claims both.
hostname_handover_change_owners() {
    local case_dir="${artifact_dir}/hostname-handover"
    local name
    wait_for "${hostname_handover_held} recorded as lost" "${hostname_handover_lost_bound}" \
        hostname_handover_held_lost "${case_dir}" \
        || hostname_handover_fail product "the leader did not record the isolated ${hostname_handover_held} as lost; see hostname-handover/status/lost.txt"
    phase 'hostname handover: the givers release both hostnames'
    for name in "${hostname_handover_names[@]}"; do
        hostname_handover_statement "${case_dir}" release "${name}" "${hostname_handover_givers[${name}]}" 'BEGIN;
DROP INGESTOR chaos_handover_shared_source;
DROP INGESTOR chaos_handover_own_source;
DROP ENDPOINT chaos_handover_shared;
DROP ENDPOINT chaos_handover_own;
DROP VHOST chaos_handover_host;
COMMIT;'
    done
    hostname_handover_start_client connected
    sleep "${hostname_handover_gap_seconds}"
    phase 'hostname handover: the takers claim both hostnames'
    local taker
    for name in "${hostname_handover_names[@]}"; do
        taker="${hostname_handover_takers[${name}]}"
        hostname_handover_statement "${case_dir}" declare "${name}" "${taker}" \
            "$(<"${artifact_dir}/fixtures/${taker}.plexus")"
        hostname_handover_statement "${case_dir}" claim "${name}" "${taker}" 'START;'
    done
    wait_for 'the connected nodes serve both takers' "${hostname_handover_catch_up_bound}" \
        hostname_handover_taken_over connected || true
    sleep "${hostname_handover_gap_seconds}"
    hostname_handover_status "${case_dir}" leader-claimed "nervix-${hostname_handover_leader#node-}" \
        || hostname_handover_fail observation 'the leader did not report its status after the claims'
    hostname_handover_status "${case_dir}" held-behind "nervix-${hostname_handover_held#node-}" \
        || hostname_handover_fail observation 'the isolated node did not report its status on its own route'
}

# Reads each output topic whole, and writes which domain delivered each record beside it.
hostname_handover_read_outputs() {
    local case_dir="$1"
    local domain end
    : >"${case_dir}/observed.ndjson"
    : >"${case_dir}/delivered.ndjson"
    for domain in "${hostname_handover_givers[@]}" "${hostname_handover_takers[@]}"; do
        end="$(topic_end_offset "${domain}")" || return 1
        if ((end == 0)); then
            : >"${case_dir}/output-${domain}.ndjson"
            continue
        fi
        kcat -q -b broker:9092 -C -t "${domain}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/output-${domain}.ndjson" 2>"${case_dir}/output-${domain}.stderr" || return 1
        [[ "$(wc -l <"${case_dir}/output-${domain}.ndjson")" -eq "${end}" ]] || return 1
        cat "${case_dir}/output-${domain}.ndjson" >>"${case_dir}/observed.ndjson"
        jq -c --arg domain "${domain}" '{sequence, domain: $domain}' "${case_dir}/output-${domain}.ndjson" \
            >>"${case_dir}/delivered.ndjson" || return 1
    done
}

# True once the four outputs together have not moved for three observations in a row.
hostname_handover_settled_ends=()
hostname_handover_settled() {
    local case_dir="$1"
    local domain end total=0
    for domain in "${hostname_handover_givers[@]}" "${hostname_handover_takers[@]}"; do
        end="$(topic_end_offset "${domain}")" || return 1
        total=$((total + end))
    done
    hostname_handover_settled_ends+=("${total}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${total}" \
        '{at_ms: $at_ms, output_end: $output_end}' >>"${case_dir}/settle.ndjson"
    local count="${#hostname_handover_settled_ends[@]}"
    ((count >= 3)) && [[ "${hostname_handover_settled_ends[$((count - 2))]}" == "${total}" \
        && "${hostname_handover_settled_ends[$((count - 3))]}" == "${total}" ]]
}

# Every installation the node log LOG shows, as one JSON array of {at_ms, revision}: the revision each
# registry view was published for, which a node does once at the start of an installation.
hostname_handover_installations() {
    sed $'s/\x1b\\[[0-9;]*m//g' "$1" | jq -R -s '
        [split("\n")[]
         | capture("^(?<second>[0-9-]+T[0-9:]+)[.](?<fraction>[0-9]{3})[0-9]*Z .*: published the registry view of an admitted revision revision=(?<revision>[0-9]+) ")
         | {at_ms: ((.second + "Z" | fromdateiso8601) * 1000 + (.fraction | tonumber)),
            revision: (.revision | tonumber)}]'
}

# Writes CASE_DIR/catch-up.json: the revision the leader installed for the last claim, which is the
# last one it installed while it answered that claim, and what the held node installed from the first
# release on. It was cut off until after the claims, so that is what it caught up on.
hostname_handover_read_catch_up() {
    local case_dir="$1"
    local leader held
    leader="$(hostname_handover_installations "${case_dir}/node-nervix-${hostname_handover_leader#node-}.log")" || return 1
    held="$(hostname_handover_installations "${case_dir}/node-nervix-${hostname_handover_held#node-}.log")" || return 1
    jq -n --argjson leader "${leader}" --argjson held "${held}" --slurpfile statements "${case_dir}/statements.ndjson" '
        ([$statements[] | select(.kind == "release") | .requested_ms] | min) as $released_ms
        | ([$statements[] | select(.kind == "claim")] | max_by(.requested_ms)) as $claim
        | {claimed_revision: ([$leader[] | select(.at_ms >= $claim.requested_ms and .at_ms <= $claim.answered_ms)
                               | .revision] | max),
           held: [$held[] | select(.at_ms >= $released_ms)]}' >"${case_dir}/catch-up.json"
}

# True when the first installation of the held node after the releases already held the last claim. A
# node that caught up in two steps really installed the release on its own, and has to show the
# hostname gone until it installs the claim, so its answers would say nothing about one switch.
hostname_handover_caught_up_at_once() {
    jq -e '.claimed_revision != null and (.held | length) > 0 and .held[0].revision >= .claimed_revision' \
        "$1/catch-up.json" >/dev/null
}

# The held node must have been behind the first release when the isolation healed: what it had applied
# after the claims is no later than what the leader had applied when it recorded the node as lost,
# before the first release. Every route must have been asked around the instant of its switch, and the
# connected nodes on every route between the release and the claim. A run that misses one of these did
# not exercise what it is for.
hostname_handover_exercised() {
    local case_dir="$1"
    jq -e -n --slurpfile lost "${case_dir}/status/lost.json" \
        --slurpfile held "${case_dir}/status/held-behind.json" --slurpfile claimed "${case_dir}/status/leader-claimed.json" '
        $held[0].last_applied <= $lost[0].last_applied and $claimed[0].last_applied > $lost[0].last_applied
    ' >/dev/null || return 1
    jq -e --argjson window_ms "${hostname_handover_window_ms}" --argjson route_ms "${hostname_handover_route_ms}" \
        --argjson routes "$(jq 'unique | length' "${case_dir}/routes-held.json")" --argjson nodes "${#node_hosts[@]}" \
        --argjson names "${#hostname_handover_names[@]}" '
        ($routes / $names) as $routes_per_name
        | all(.switches[]; .instant_ms != null
              and (.window_ms <= $window_ms or .refused_in_window > 0)
              and (.routes | length) == $routes_per_name
              and all(.routes[]; .last_before_ms != null and .last_before_ms <= $route_ms
                                 and .first_after_ms != null and .first_after_ms <= $route_ms))
          and all(.survivors[]; .absent_routes == $routes_per_name * ($nodes - 1))
    ' "${case_dir}/verdict.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
hostname_handover_verify() {
    local case_dir="$1"
    phase 'hostname handover: verdict'
    failure_category=observation
    hostname_handover_read_outputs "${case_dir}" \
        || hostname_handover_fail observation 'the output ledgers could not be read'
    jq -c 'select(.kind == "post")' "$(hostname_handover_ledger held)" "$(hostname_handover_ledger connected)" \
        >"${case_dir}/answers.ndjson" \
        || hostname_handover_fail observation 'the client ledgers could not be read'
    # The records answered 200, from the clients' inputs. A record whose post ended without an answer
    # may or may not arrive, so its symptom judges it and the delivery verdict leaves it out.
    jq -nc --slurpfile answers "${case_dir}/answers.ndjson" '
        (reduce ($answers[] | select(.status == 200)) as $post ({}; .[$post.sequence | tostring] = true)) as $taken
        | inputs | select($taken[.sequence | tostring])
    ' "${artifact_dir}/endpoints/handover-held-input.ndjson" "${artifact_dir}/endpoints/handover-connected-input.ndjson" \
        >"${case_dir}/accepted.ndjson" \
        || hostname_handover_fail observation 'the accepted-input ledger could not be written'
    jq -nc --slurpfile answers "${case_dir}/answers.ndjson" '
        (reduce ($answers[] | select(.status == null)) as $post ({}; .[$post.sequence | tostring] = true)) as $uncertain
        | inputs | select($uncertain[.sequence | tostring] | not)
    ' "${case_dir}/observed.ndjson" >"${case_dir}/judged.ndjson" \
        || hostname_handover_fail observation 'the judged output could not be written'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/judged.ndjson" \
        --result "${case_dir}/delivery.json" --source "posts=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || hostname_handover_fail observation 'the strict delivery evidence cannot be judged; see hostname-handover/delivery.txt'
    jq -n --slurpfile plan "${case_dir}/plan.json" --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile posts "${case_dir}/answers.ndjson" --slurpfile delivered "${case_dir}/delivered.ndjson" \
        --slurpfile strict "${case_dir}/delivery.json" \
        -f "${script_dir}/verify-hostname-handover.jq" >"${case_dir}/verdict.json" \
        || hostname_handover_fail observation 'could not judge the hostname-handover evidence'
    hostname_handover_read_catch_up "${case_dir}" \
        || hostname_handover_fail observation 'the installations of the held node could not be read from the node logs'
    failure_category=injection
    hostname_handover_caught_up_at_once "${case_dir}" \
        || hostname_handover_fail injection "${hostname_handover_held} did not install both releases and both claims at once, so it had to show the hostnames gone in between; see hostname-handover/catch-up.json"
    hostname_handover_exercised "${case_dir}" \
        || hostname_handover_fail injection 'the held node was not behind both changes, or too few posts met its switch or the gap on the connected nodes; see hostname-handover/verdict.json and status/'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see hostname-handover/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({hostname, kind, count, statuses, sources} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

# Keeps what every node logged since the scenario began.
hostname_handover_node_logs() {
    local case_dir="$1"
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 30 docker logs --since "${hostname_handover_since}" "${container_id}" \
            >"${case_dir}/node-${host}.log" 2>&1 || return 1
    done
}

run_hostname_handover() {
    local case_dir="${artifact_dir}/hostname-handover"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    hostname_handover_since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    : >"${case_dir}/statements.ndjson"

    phase 'hostname handover: install the graphs'
    failure_category=product
    hostname_handover_choose_nodes "${case_dir}"
    cli_host="nervix-${hostname_handover_leader#node-}"
    local name
    for name in "${hostname_handover_names[@]}"; do
        hostname_handover_install "${case_dir}" "${hostname_handover_givers[${name}]}" "${name}" \
            "${hostname_handover_given_path}" "${hostname_handover_held}"
        hostname_handover_create "${case_dir}" "${hostname_handover_takers[${name}]}" "${name}" \
            "${hostname_handover_claimed_path}" "${hostname_handover_leader}"
        run_cli "${hostname_handover_givers[${name}]}" 'START;' >"${case_dir}/start-${name}.txt" 2>&1 \
            || hostname_handover_fail product "START of ${hostname_handover_givers[${name}]} was not acknowledged; see hostname-handover/start-${name}.txt"
    done

    phase 'hostname handover: posts to every route of the held node'
    failure_category=controller
    hostname_handover_plan >"${case_dir}/plan.json"
    local client
    for client in "${hostname_handover_clients[@]}"; do
        hostname_handover_write_input "${case_dir}" "${client}"
    done
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    hostname_handover_start_client held
    failure_category=product
    wait_for 'every route answers from the givers' "${hostname_handover_warmup_bound}" hostname_handover_warmed_up \
        || hostname_handover_fail product 'the routes did not all answer from the givers before the isolation; see hostname-handover/posts-held.ndjson'

    phase "hostname handover: isolation of ${hostname_handover_held}"
    node_fault_isolate "${case_dir}" "nervix-${hostname_handover_held#node-}" 1 '' hostname_handover_change_owners
    wait_for "${hostname_handover_held} serves both takers" "${hostname_handover_catch_up_bound}" \
        hostname_handover_taken_over held || true
    sleep "${hostname_handover_tail_seconds}"

    phase 'hostname handover: the posts end'
    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-endpoint"
    wait_for 'both hostname-handover clients stopped' "${hostname_handover_client_bound}" \
        hostname_handover_clients_exited \
        || hostname_handover_fail controller 'the hostname-handover clients did not stop'
    for client in "${hostname_handover_clients[@]}"; do
        hostname_handover_read_ledger "${client}" \
            || hostname_handover_fail controller "the ledger of the ${client} client could not be read from its log"
        jq -e -s --argjson workers "${hostname_handover_workers[${client}]}" \
            '[.[] | select(.kind == "posts_finished")] | length == $workers' \
            "$(hostname_handover_ledger "${client}")" >/dev/null \
            || hostname_handover_fail controller "a worker of the ${client} client did not record its end"
    done

    failure_category=product
    wait_for 'settled cluster after the isolation' 180 cluster_settled "${case_dir}" \
        || recovery_finding "${case_dir}" 'the cluster did not settle after the isolation'
    node_fault_check_events "${case_dir}"
    hostname_handover_settled_ends=()
    wait_for 'the outputs settled' "${hostname_handover_settle_bound}" hostname_handover_settled "${case_dir}" \
        || hostname_handover_fail observation "the outputs did not settle within ${hostname_handover_settle_bound}s after the posts ended; see hostname-handover/settle.ndjson"
    failure_category=controller
    hostname_handover_node_logs "${case_dir}" || hostname_handover_fail controller 'the node logs could not be read'
    check_support_containers

    hostname_handover_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg leader "${hostname_handover_leader}" --arg held "${hostname_handover_held}" \
        --slurpfile statements "${case_dir}/statements.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        --slurpfile catch_up "${case_dir}/catch-up.json" \
        --argjson posts "$(jq -s 'group_by(.status) | map({key: (.[0].status | tostring), value: length}) | from_entries' "${case_dir}/answers.ndjson")" \
        '{leader: $leader, held: $held, posts_by_status: $posts,
          statements: [$statements[] | {hostname, kind, domain, duration_ms: (.answered_ms - .requested_ms), exit_code}],
          catch_up: $catch_up[0], switches: $verdict[0].switches, survivors: $verdict[0].survivors,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "hostname-handover/verdict.json", delivery: "hostname-handover/delivery.json",
                     statements: "hostname-handover/statements.ndjson", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/hostname-handover-progress.json"
}
