#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# backup-moving-keys scenario: a backup with a pause made while the partitions of a parametrizer take
# keys over from each other, judged by a copy restored from it.
#
# The domain chaos_moving installs fixtures/backup-moving-keys.plexus. A Kafka source whose offsets
# belong to the domain feeds the orders of 1536 customers into one parametrizer of four partitions.
# Nervix remembers the first order of every customer in a materialized relay, and every order of the
# 256 watched customers in a deduplicator.
#
#   round 0  the first order of every customer
#   change   ALTER PARAMETRIZER to six partitions, which moves two customers of three
#   backup   a backup with a pause, made while the partitions take the customers over
#   round 1  the watched customers' first orders once more
#   round 2  another order of every customer, which leaves with the name of the customer's first one
#   copy     STOP, and a restore of the backup as chaos_moving_copy with --resume, which reads rounds
#            1 and 2 again from where the pause cut
#
# A partition looks for the customers it has to take over once per branch scan, and takes them one
# after the other. The controller starts nervix-1 with a shorter scan than the other nodes, so the
# partitions of nervix-1 begin alone, and it slows the link from nervix-1 to nervix-3, so they take
# long. The backup starts between the two moments. A node that copies its state for the backup only
# once its partitions are done copies it long after the others did. By then the other partitions took
# customers over from nervix-1, so nervix-1 no longer has them and the earlier copies don't have them
# yet: no copy holds them, and the restored domain starts them anew. A repeated order of such a
# customer passes a second time, and its first order is forgotten.
#
# The rows of the materialized relay move on their own, from the beginning of the change. They all lie
# on nervix-1 at first, and the partitions the change adds lie on nervix-3, because the other two nodes
# are cordoned until the backup ended. So nervix-3 goes on taking rows over from nervix-1 after it
# copied its state, a few at a time over the slow link, and nervix-1 drops them once nervix-3 saved
# them. Such a customer can be in a copy while its row is in none: the restored domain drops its
# repeated order and has forgotten its first one.
#
# The verdict is strict. Both domains deliver exactly the orders the source accepted, each once: no
# repeated order, no order named after a forgotten one, none missing or changed, and no negative
# acknowledgement. The change ends in spite of the backup.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=link-degradation.sh
source "${script_dir}/link-degradation.sh"
# shellcheck source=backup-scenario.sh
source "${script_dir}/backup-scenario.sh"

moving_keys_domain=chaos_moving
moving_keys_copy=chaos_moving_copy
moving_keys_input_topic=chaos_moving_input
moving_keys_outputs=(accepted recalled)
moving_keys_customers=1536
# Every how many customers one is watched. A backup keeps two sections for each branch of a
# deduplicator, and the list of what one node holds for a backup travels in one bounded answer.
moving_keys_watched_every=6
# The partition count the graph starts with, and the one the change gives it.
moving_keys_first_count=4
moving_keys_next_count=6
# The node whose partitions look for their keys first, 5 seconds after the change against 20 seconds
# on the other nodes (run-baseline.sh writes both settings before the nodes start), the node it reaches
# over the slow link, which alone takes new partitions, and the third node.
moving_keys_early_host=nervix-1
moving_keys_far_host=nervix-3
moving_keys_third_host=nervix-2
# How long the link stays slow after the backup began, unless the backup ends before. The partitions of
# nervix-1 are then still at it when the other partitions begin and when nervix-3 saves the rows it took
# over, both 20 seconds after the change, and end soon after the link healed.
moving_keys_slow_seconds=30
# The time the operator gives the backup. A pause that waits for the partitions ends long before it.
moving_keys_backup_timeout=180s
# The longest the orders of one round may take to arrive, and the change to end after them. A healthy
# domain needs about half a minute for each.
moving_keys_settle_bound=180
moving_keys_end_bound=120
moving_keys_describe_bound=20
moving_keys_backup_pid=''

moving_keys_fail() {
    recovery_fail "$@"
}

moving_keys_cli() {
    run_cli "${moving_keys_domain}" "$1"
}

moving_keys_host_node() {
    printf 'node-%s\n' "${1##*-}"
}

# Produces the orders of ROUND.
moving_keys_produce() {
    local round="$1"
    local fixture="${artifact_dir}/fixtures/backup-moving-keys-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" --argjson customers "${moving_keys_customers}" \
        --argjson watched_every "${moving_keys_watched_every}" \
        -f "${script_dir}/fixtures/generate-backup-moving-keys.jq" >"${fixture}"
    burst_load_produce backup-moving-keys "${moving_keys_input_topic}" "${fixture}"
}

# The number of watched customers.
moving_keys_watched() {
    printf '%s\n' $(((moving_keys_customers + moving_keys_watched_every - 1) / moving_keys_watched_every))
}

# True once the output topics hold at least EXPECTED_ACCEPTED and EXPECTED_RECALLED orders. Appends
# each observation of DOMAIN to CASE_DIR/settle.ndjson.
moving_keys_delivered() {
    local case_dir="$1"
    local domain="$2"
    local expected_accepted="$3"
    local expected_recalled="$4"
    local accepted_end recalled_end
    accepted_end="$(topic_end_offset chaos_moving_accepted)" || return 1
    recalled_end="$(topic_end_offset chaos_moving_recalled)" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg domain "${domain}" --argjson accepted "${accepted_end}" \
        --argjson expected_accepted "${expected_accepted}" --argjson recalled "${recalled_end}" \
        --argjson expected_recalled "${expected_recalled}" \
        '{at_ms: $at_ms, domain: $domain, accepted: $accepted, expected_accepted: $expected_accepted,
          recalled: $recalled, expected_recalled: $expected_recalled}' >>"${case_dir}/settle.ndjson"
    ((accepted_end >= expected_accepted && recalled_end >= expected_recalled))
}

# Records in CASE_DIR/waits.ndjson that DOMAIN did or did not reach STEP, which the verdict judges.
moving_keys_record_wait() {
    local case_dir="$1"
    local domain="$2"
    local step="$3"
    local reached="$4"
    jq -nc --arg domain "${domain}" --arg step "${step}" --argjson reached "${reached}" \
        '{domain: $domain, step: $step, reached: $reached}' >>"${case_dir}/waits.ndjson"
}

# Waits as moving_keys_delivered does, and records whether DOMAIN delivered its orders.
moving_keys_settle() {
    local case_dir="$1"
    local domain="$2"
    local reached=true
    wait_for "the orders of ${domain} delivered" "${moving_keys_settle_bound}" \
        moving_keys_delivered "$@" || reached=false
    moving_keys_record_wait "${case_dir}" "${domain}" delivered "${reached}"
}

# Reads DESCRIBE PARAMETRIZER into FILE.txt, and the units it lists into FILE.json.
moving_keys_describe() {
    local file="$1"
    local compose_call_timeout="${moving_keys_describe_bound}"
    moving_keys_cli 'DESCRIBE PARAMETRIZER by_moving_key;' >"${file}.txt" 2>&1 || return 1
    jq -Rn '[inputs
        | capture("^(?<kind>[a-z ]+) (?<entity>[a-z_]+) partition (?<partition>[0-9]+): owner=(?<owner>[^ ]+) held=(?<held>[0-9]+) claiming=(?<claiming>[0-9]+) waiting=(?<waiting>[0-9]+) claimed=(?<claimed>[0-9]+)$")
        | (.partition, .held, .claiming, .waiting, .claimed) |= tonumber]' "${file}.txt" >"${file}.json"
}

# True once a partition of NODE took a key over. FILE keeps the answer.
moving_keys_node_claims() {
    local node="$1"
    local file="$2"
    moving_keys_describe "${file}" || return 1
    jq -e --arg node "${node}" \
        'any(.[]; .kind == "parametrizer" and .owner == $node and .claimed > 0)' "${file}.json" >/dev/null
}

# Requires what the run relies on when the backup begins, by the units FILE lists. Every partition of
# the new count has an owner, which is another node than NODE for those the change adds. Only the
# partitions of NODE took keys over so far, and NODE has keys that go to another node. Another node is
# still taking rows over, and some of the rows that leave NODE belong to keys that don't leave it.
moving_keys_placed_as_expected() {
    local node="$1"
    local file="$2"
    jq -e --arg node "${node}" --argjson first "${moving_keys_first_count}" --argjson next "${moving_keys_next_count}" '
        def owners(kind; entity):
            map(select(.kind == kind and .entity == entity) | {key: (.partition | tostring), value: .owner})
            | from_entries;
        owners("parametrizer"; "by_moving_key") as $keys
        | owners("relay"; "moving_first_orders") as $rows
        | def leaves($owners): $owners[.from | tostring] == $node and $owners[.to | tostring] != $node;
        # Keys are spread by a number of their own, so these are the ways between the two counts.
        [range($first * $next) | {from: (. % $first), to: (. % $next)} | select(.from != .to)] as $ways
        | ($keys | length) == $next
          and ($rows | length) == $next
          and all(.[] | select(.kind == "parametrizer" and .partition >= $first); .owner != $node)
          and all(.[] | select(.kind == "parametrizer"); .owner == $node or .claimed == 0)
          and any(.[] | select(.kind == "relay"); .owner != $node and .claiming > 0)
          and any($ways[]; leaves($keys))
          and any($ways[]; leaves($rows) and (leaves($keys) | not))
        ' "${file}.json" >/dev/null
}

# Tells the scheduler with STATEMENT (CORDON or UNCORDON) whether a new partition may go to another node
# than the far one. The work a cordoned node has stays there.
moving_keys_near_nodes() {
    local case_dir="$1"
    local statement="$2"
    local host node
    for host in "${moving_keys_early_host}" "${moving_keys_third_host}"; do
        node="$(moving_keys_host_node "${host}")"
        cli_command "${statement} NODE ${node};" >"${case_dir}/${statement,,}-${host}.txt" 2>&1 \
            || moving_keys_fail product "${statement} NODE ${node} was refused; see backup-moving-keys/${statement,,}-${host}.txt"
    done
}

# True once the parametrizer reports the new count and no previous one, which it does from the end of
# the change on. FILE keeps the answer.
moving_keys_change_ended() {
    local file="$1"
    moving_keys_describe "${file}" || return 1
    awk -F ': ' -v count="${moving_keys_next_count}" '
        $1 == "partitions" { current = $2 }
        $1 == "previous partitions" { changing = 1 }
        END { exit !(current == count && !changing) }
    ' "${file}.txt"
}

moving_keys_negative_snapshot() {
    local case_dir="$1"
    local domain="$2"
    local label="$3"
    capture_all_metrics "${case_dir}/metrics-${domain}-${label}" \
        || moving_keys_fail observation "could not capture the node metrics ${label} the orders of ${domain}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${domain}" --ingestor moving_in \
        --emitter moving_accepted_out --emitter moving_recalled_out \
        --output "${case_dir}/negative-outcomes-${domain}-${label}.json" \
        "${case_dir}/metrics-${domain}-${label}"/metrics-*.txt \
        || moving_keys_fail observation "could not read the negative-outcome counters ${label} the orders of ${domain}"
}

# Slows the link from the node whose partitions begin first until moving_keys_heal_link, and proves on
# the link itself that it is slow.
moving_keys_slow_link() {
    local link_dir="$1/link"
    mkdir -p "${link_dir}"
    link_ping "${link_dir}/ping-baseline.txt" "${moving_keys_early_host}" "${moving_keys_far_host}" baseline
    link_degradation_start "${link_dir}" "${moving_keys_early_host}" "${moving_keys_far_host}" delay \
        "${project_name}-slow-link" "${overall_timeout}"
    link_degradation_verify "${link_dir}" "${moving_keys_early_host}" "${moving_keys_far_host}" delay
    link_ping "${link_dir}/ping-fault.txt" "${moving_keys_early_host}" "${moving_keys_far_host}" delay
    "${script_dir}/verify-degraded-evidence.sh" effect delay "${link_dir}/ping-baseline.json" \
        "${link_dir}/ping-fault.json" >"${link_dir}/effect-verdict.txt" 2>&1 \
        || moving_keys_fail injection "the link from ${moving_keys_early_host} to ${moving_keys_far_host} did not slow down"
}

moving_keys_heal_link() {
    local link_dir="$1/link"
    link_degradation_heal "${link_dir}" "${moving_keys_early_host}" "${moving_keys_far_host}" \
        "${link_degradation_injector_id}" "${link_dir}/ping-baseline.json"
}

# Starts the backup in the background. ARCHIVE_DIR/backup.exit holds its exit status once it ended. The
# exit trap ends a backup that outlives the scenario.
moving_keys_start_backup() {
    local archive_dir="$1"
    (
        trap - EXIT INT TERM HUP
        # The backup's own time, and what the client needs to fetch the archive.
        # shellcheck disable=SC2034
        local compose_call_timeout=$((${moving_keys_backup_timeout%s} + 60))
        # shellcheck disable=SC2034
        local backup_cut_timeout="${moving_keys_backup_timeout}"
        local status=0
        backup_archive_domain "${archive_dir}" "${moving_keys_domain}" "${archive_dir}/moving.nvxb" \
            "${archive_dir}/backup-report.json" 2>"${archive_dir}/backup.stderr" || status=$?
        printf '%s\n' "${status}" >"${archive_dir}/backup.exit"
    ) &
    moving_keys_backup_pid=$!
}

moving_keys_finish_backup() {
    local archive_dir="$1"
    wait "${moving_keys_backup_pid}" || true
    moving_keys_backup_pid=''
    [[ "$(cat "${archive_dir}/backup.exit" 2>/dev/null)" == 0 ]] \
        || moving_keys_fail product 'the backup made while the keys moved failed; see backup-moving-keys/backup/backup.stderr'
    backup_require_quiesced_report "${archive_dir}/backup-report.json" \
        || moving_keys_fail product 'the backup made while the keys moved is not a completed quiesced cut'
}

# Changes the partition count and backs the domain up while the partitions of the early node take keys
# over and before those of the other nodes begin.
moving_keys_change_and_backup() {
    local case_dir="$1"
    local archive_dir="${case_dir}/backup"
    local early_node
    early_node="$(moving_keys_host_node "${moving_keys_early_host}")"
    moving_keys_near_nodes "${case_dir}" CORDON
    moving_keys_cli "ALTER PARAMETRIZER by_moving_key SET PARTITIONS ${moving_keys_next_count};" \
        >"${case_dir}/alter.txt" 2>&1 \
        || moving_keys_fail product "the change to ${moving_keys_next_count} partitions was refused; see backup-moving-keys/alter.txt"
    wait_for "the partitions of ${early_node} taking keys over" 30 moving_keys_node_claims \
        "${early_node}" "${case_dir}/at-backup" \
        || moving_keys_fail observation "no partition of ${early_node} took a key over; see backup-moving-keys/at-backup.txt"
    moving_keys_start_backup "${archive_dir}"
    moving_keys_placed_as_expected "${early_node}" "${case_dir}/at-backup" \
        || moving_keys_fail observation "the partitions do not lie or began as the run expects; see backup-moving-keys/at-backup.json"
    local slow_until=$((SECONDS + moving_keys_slow_seconds))
    while ((SECONDS < slow_until)) && [[ ! -s "${archive_dir}/backup.exit" ]]; do
        sleep 1
    done
    moving_keys_heal_link "${case_dir}"
    moving_keys_finish_backup "${archive_dir}"
    moving_keys_near_nodes "${case_dir}" UNCORDON
    moving_keys_describe "${case_dir}/after-backup" \
        || moving_keys_fail product 'the parametrizer could not be described after the backup; see backup-moving-keys/after-backup.txt'
}

# Requires that the archive DESCRIPTION describes holds no key in the partitions the change adds. They
# lie on the far node, which begins to look for its keys 20 seconds after the change, so its copy came
# before that and the backup met keys on their way.
moving_keys_archived_in_time() {
    local description="$1"
    jq -e --argjson first "${moving_keys_first_count}" --argjson next "${moving_keys_next_count}" '
        [.domains[0].runtime_state[]
         | select(.kind == "branch_lifecycle" and .owner_kind == "parametrizer" and .entity == "by_moving_key")
         | {key: (.record.path | capture("/partition/(?<partition>[0-9]+)/").partition), value: .branches}]
        | from_entries as $held
        | ($held | length) == $next
          and all(range($first; $next); $held[tostring] == 0)
        ' "${description}" >/dev/null
}

# Restores the backup as a running copy of the domain, and keeps what the archive says of itself.
moving_keys_restore_copy() {
    local case_dir="$1"
    local archive_dir="${case_dir}/backup"
    compose run --rm --no-deps --user "$(id -u):$(id -g)" -v "${archive_dir}:/chaos-backup:ro" admin \
        nervix-cli --command "DESCRIBE BACKUP '/chaos-backup/moving.nvxb' FORMAT JSON;" \
        >"${archive_dir}/description.json" 2>"${archive_dir}/description.stderr" \
        || moving_keys_fail product 'the archive could not be described; see backup-moving-keys/backup/description.stderr'
    moving_keys_archived_in_time "${archive_dir}/description.json" \
        || moving_keys_fail observation 'the backup copied the new partitions after they took keys over; see backup-moving-keys/backup/description.json'
    compose run --rm --no-deps --user "$(id -u):$(id -g)" -v "${archive_dir}:/chaos-backup:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" \
        --domain "${moving_keys_domain}" --password "${CHAOS_PASSWORD}" \
        restore domain "${moving_keys_domain}" --as "${moving_keys_copy}" \
        --input /chaos-backup/moving.nvxb --resume --format json \
        >"${archive_dir}/restore-report.json" 2>"${archive_dir}/restore.stderr" \
        || moving_keys_fail product 'the restore of the backup failed; see backup-moving-keys/backup/restore.stderr'
}

# Stops DOMAIN, which delivers what it still holds, and keeps how far each output reached.
moving_keys_stop() {
    local case_dir="$1"
    local domain="$2"
    run_cli "${domain}" 'STOP;' >"${case_dir}/stop-${domain}.txt" 2>&1 \
        || moving_keys_fail product "STOP of ${domain} failed; see backup-moving-keys/stop-${domain}.txt"
    local output end
    for output in "${moving_keys_outputs[@]}"; do
        end="$(topic_end_offset "chaos_moving_${output}")" \
            || moving_keys_fail observation "the boundary of the ${output} orders could not be read"
        printf '%s\n' "${end}" >"${case_dir}/${output}-${domain}.end"
    done
}

# Writes what each domain delivered to OUTPUT into CASE_DIR/OUTPUT-DOMAIN.ndjson: the original's
# records come first in the topic, and the copy's follow.
moving_keys_read_output() {
    local case_dir="$1"
    local output="$2"
    local topic="chaos_moving_${output}"
    local boundary end
    boundary="$(<"${case_dir}/${output}-${moving_keys_domain}.end")"
    end="$(<"${case_dir}/${output}-${moving_keys_copy}.end")"
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/${output}.ndjson" 2>"${case_dir}/${output}.stderr" || return 1
    else
        : >"${case_dir}/${output}.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/${output}.ndjson")" -eq "${end}" ]] || return 1
    head -n "${boundary}" "${case_dir}/${output}.ndjson" >"${case_dir}/${output}-${moving_keys_domain}.ndjson"
    tail -n "+$((boundary + 1))" "${case_dir}/${output}.ndjson" >"${case_dir}/${output}-${moving_keys_copy}.ndjson"
}

# Judges what DOMAIN delivered, from round FROM on, into CASE_DIR/delivery-DOMAIN-OUTPUT.json.
moving_keys_judge_domain() {
    local case_dir="$1"
    local domain="$2"
    local from="$3"
    local output
    for output in "${moving_keys_outputs[@]}"; do
        jq -sc --arg output "${output}" --argjson from "${from}" \
            -f "${script_dir}/backup-moving-keys-expected.jq" "${case_dir}/accepted-input.ndjson" \
            >"${case_dir}/expected-${domain}-${output}.ndjson"
        local status=0
        "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/${output}-${domain}.ndjson" \
            --result "${case_dir}/delivery-${domain}-${output}.json" \
            --source "${output}=${case_dir}/expected-${domain}-${output}.ndjson" \
            --negative-outcomes "${case_dir}/negative-outcomes-${domain}-before.json" \
            "${case_dir}/negative-outcomes-${domain}-after.json" \
            >"${case_dir}/delivery-${domain}-${output}.txt" 2>&1 || status=$?
        ((status <= 1)) \
            || moving_keys_fail observation "the ${output} orders of ${domain} could not be judged; see backup-moving-keys/delivery-${domain}-${output}.txt"
        jq -c --arg domain "${domain}" --arg output "${output}" \
            '{domain: $domain, output: $output, symptoms: .symptoms}' \
            "${case_dir}/delivery-${domain}-${output}.json" >>"${case_dir}/deliveries.ndjson"
        jq -c --arg domain "${domain}" --arg output "${output}" \
            '{domain: $domain, output: $output, record: .}' \
            "${case_dir}/${output}-${domain}.ndjson" >>"${case_dir}/delivered.ndjson"
    done
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
moving_keys_verify() {
    local case_dir="$1"
    phase 'backup moving keys: verdict'
    failure_category=observation
    burst_load_accepted backup-moving-keys "${moving_keys_input_topic}" "${case_dir}/accepted-input.ndjson" \
        || moving_keys_fail observation 'the accepted-input ledger could not be read'
    local output
    for output in "${moving_keys_outputs[@]}"; do
        moving_keys_read_output "${case_dir}" "${output}" \
            || moving_keys_fail observation "the ${output} orders could not be read"
    done
    moving_keys_judge_domain "${case_dir}" "${moving_keys_domain}" 0
    moving_keys_judge_domain "${case_dir}" "${moving_keys_copy}" 1
    jq -n --slurpfile waits "${case_dir}/waits.ndjson" --slurpfile deliveries "${case_dir}/deliveries.ndjson" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" \
        -f "${script_dir}/verify-backup-moving-keys.jq" >"${case_dir}/verdict.json" \
        || moving_keys_fail observation 'could not judge the backup-moving-keys evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see backup-moving-keys/verdict.json"
    done < <(jq -r '.symptoms[] | .name + " in \(.domain)"
        + (if .customers then ", \(.customers) customers" else "" end)' "${case_dir}/verdict.json")
}

run_backup_moving_keys() {
    local case_dir="${artifact_dir}/backup-moving-keys"
    mkdir -p "${case_dir}/backup"
    recovery_traffic_startup "${case_dir}"

    phase 'backup moving keys: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${moving_keys_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/backup-moving-keys.plexus" "${artifact_dir}/fixtures/backup-moving-keys.plexus"
    moving_keys_cli "$(<"${artifact_dir}/fixtures/backup-moving-keys.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || moving_keys_fail product 'the graph could not be installed; see backup-moving-keys/configure-plexus.txt'
    moving_keys_cli "RELOCATE RELAY moving_first_orders ONTO NODE $(moving_keys_host_node "${moving_keys_early_host}") IGNORE PREFERENCES;" \
        >"${case_dir}/relocate.txt" 2>&1 \
        || moving_keys_fail product 'the rows could not be put on one node; see backup-moving-keys/relocate.txt'
    moving_keys_cli 'START;' >"${case_dir}/start.txt" 2>&1
    moving_keys_negative_snapshot "${case_dir}" "${moving_keys_domain}" before

    phase 'backup moving keys: the first order of every customer'
    local watched
    watched="$(moving_keys_watched)"
    moving_keys_produce 0
    wait_for 'the first orders of the watched customers delivered' "${moving_keys_settle_bound}" \
        moving_keys_delivered "${case_dir}" "${moving_keys_domain}" "${watched}" 0 \
        || moving_keys_fail product 'the first orders did not arrive; see backup-moving-keys/settle.ndjson'

    phase 'backup moving keys: slow the link of the node that begins first'
    failure_category=injection
    moving_keys_slow_link "${case_dir}"

    phase 'backup moving keys: change the count and back the domain up'
    failure_category=product
    moving_keys_change_and_backup "${case_dir}"

    phase 'backup moving keys: repeated and new orders'
    failure_category=product
    moving_keys_produce 1
    moving_keys_produce 2
    moving_keys_settle "${case_dir}" "${moving_keys_domain}" $((2 * watched)) "${moving_keys_customers}"
    local ended=true
    wait_for "the change to ${moving_keys_next_count} partitions ended" "${moving_keys_end_bound}" \
        moving_keys_change_ended "${case_dir}/at-end" || ended=false
    moving_keys_record_wait "${case_dir}" "${moving_keys_domain}" change-ended "${ended}"
    moving_keys_negative_snapshot "${case_dir}" "${moving_keys_domain}" after
    moving_keys_stop "${case_dir}" "${moving_keys_domain}"

    phase 'backup moving keys: a copy restored from the backup'
    failure_category=product
    moving_keys_negative_snapshot "${case_dir}" "${moving_keys_copy}" before
    moving_keys_restore_copy "${case_dir}"
    moving_keys_settle "${case_dir}" "${moving_keys_copy}" \
        $(($(<"${case_dir}/accepted-${moving_keys_domain}.end") + watched)) \
        $(($(<"${case_dir}/recalled-${moving_keys_domain}.end") + moving_keys_customers))
    moving_keys_negative_snapshot "${case_dir}" "${moving_keys_copy}" after
    moving_keys_stop "${case_dir}" "${moving_keys_copy}"

    moving_keys_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/backup-moving-keys-progress.json"
}
