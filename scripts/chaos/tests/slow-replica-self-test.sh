#!/usr/bin/env bash
set -euo pipefail

# Self-test of the slow-replica scenario: its option checks, the deployment overlay that gives every
# node's database a filesystem of its own, the graph it installs, the results it expects, its
# readings of the placement, of the saves and of the hold, when the output counts as settled,
# and its strict verdict on the ledger a correct image writes and on the one an image leaves that
# lets the source send held rows again. The size rule of the storage it freezes is checked here too.
# Rendering the overlay needs the Docker CLI's Compose plugin but no daemon; nothing else needs
# Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'slow-replica self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'slow-replica' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits slow-replica'
expect_setup_rejection 'slow-replica needs a replica on another node' 'slow-replica requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario slow-replica --image fixture --nodes 1
expect_setup_rejection 'slow-replica takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario slow-replica --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'slow-replica names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario slow-replica --image fixture \
    --expect-failure duplicate-records,lost-records

# --- The deployment overlay ----------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_STORAGE_DIR=/run-storage CHAOS_DATABASE_RESOURCE_QUOTA=64MiB CHAOS_REPLICA_COUNT=1 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.slow-replica.yaml" \
    --profile tools --profile three-node config --format json >"${tmp_dir}/overlay.json" \
    || fail 'the overlay does not render'
jq -e '
    . as $deployment | .services["volume-owner"] as $owner
    | all(range(1; 4); . as $node | $deployment.services["nervix-\($node)"]
        | ([.volumes[] | select(.target | startswith("/var/lib/nervix")) | {type, source, target}] | sort_by(.target))
          == [{type: "volume", source: "node-\($node)-data", target: "/var/lib/nervix"},
              {type: "bind", source: "/run-storage/nervix-\($node)/node", target: "/var/lib/nervix/db"},
              {type: "volume", source: "node-\($node)-consensus", target: "/var/lib/nervix/db/consensus"},
              {type: "volume", source: "node-\($node)-resources", target: "/var/lib/nervix/db/resources"}]
          and .depends_on["volume-owner"].condition == "service_completed_successfully"
          and .environment.NERVIX_RESOURCE_MAX_ARCHIVE_BYTES == (if $node == 1 then "64MiB" else null end)
          and .environment.NERVIX_RESOURCE_MAX_EXTRACTED_BYTES == (if $node == 1 then "64MiB" else null end))
    and ([.services["nervix-2", "nervix-3"] | .depends_on["nervix-1"] != null] == [true, true])
    and $owner.image == "probe-image" and $owner.network_mode == "none" and $owner.restart == "no"
    and $owner.labels == {"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "volume-owner"}
    and ([$owner.volumes[] | .source] | sort)
        == [range(1; 4) as $node | "consensus", "resources" | "node-\($node)-\(.)"]
    and all($owner.volumes[]; .type == "volume" and .target == "/owned/\(.source)")
    and all(.volumes[]; .labels["io.nervix.chaos.run"] == "self-test")
' "${tmp_dir}/overlay.json" >/dev/null \
    || fail 'the overlay does not give each node a filesystem for its node database alone'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../slow-replica-scenario.sh
source "${chaos_dir}/slow-replica-scenario.sh"

# --- The graph -----------------------------------------------------------------------------------

graph="${chaos_dir}/fixtures/slow-replica.plexus"
# One space between any two words, so the statements read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${graph}")"
for entity in 'KAFKA TOPIC INGESTOR chaos_slow_reader' 'RELAY chaos_slow_records' \
    "WASM PROCESSOR ${slow_replica_processor}" 'RELAY chaos_counted' 'KAFKA TOPIC EMITTER chaos_slow_writer'; do
    grep -Fq "CREATE ${entity} " <<<"${graph_words}" || fail "the graph does not create ${entity}"
done
[[ "$(grep -Ec '^CREATE (KAFKA TOPIC (INGESTOR|EMITTER)|RELAY|WASM PROCESSOR) ' "${graph}")" == "${#slow_replica_entities[@]}" ]] \
    || fail 'the run does not place every part of the graph'
grep -Fq "TOPIC '${slow_replica_input}' OFFSET BY CONSUMER GROUP '${slow_replica_group}'" <<<"${graph_words}" \
    || fail 'the source does not read the input in the group whose offset the run follows'
grep -Fq "TOPIC '${slow_replica_output}'" <<<"${graph_words}" || fail 'the emitter does not write the output'
grep -Fq "FILE 'processors/${slow_replica_guest}'" <<<"${graph_words}" \
    && [[ -s "${chaos_dir}/fixtures/wasm/processors/${slow_replica_guest}" ]] \
    || fail 'the processor does not run the checked-in guest'
grep -Fq "BATCH TIMEOUT 100ms ACK TIMEOUT ${slow_replica_ack_timeout}s RETRY POLICY" <<<"${graph_words}" \
    || fail 'the source does not declare the ACK TIMEOUT the hold is measured against'
((slow_replica_hold >= 2 * slow_replica_ack_timeout)) \
    || fail 'the hold does not outlast two ACK TIMEOUTs of the source'
grep -Fq "DOMAIN WIDE PREFER NODES WHERE node.name = '${slow_replica_owner}';" <<<"${graph_words}" \
    || fail 'the graph does not put its parts on their planned node'
grep -Fq "FOR ${slow_replica_processor} REQUIRE NODES WHERE node.name = '${slow_replica_owner}' OR node.name = '${slow_replica_keeper}';" \
    <<<"${graph_words}" || fail 'the graph does not keep the replica on its planned node'

# --- The records and the results they owe --------------------------------------------------------

jq -nc --arg run_id run --argjson count "${slow_replica_records}" -f "${chaos_dir}/fixtures/generate-stateful.jq" \
    >"${tmp_dir}/accepted.ndjson"
jq -c -f "${chaos_dir}/slow-replica-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s --argjson warm "${slow_replica_warm_records}" --argjson held "${slow_replica_held_records}" \
    --argjson branches "${slow_replica_branches}" --slurpfile accepted "${tmp_dir}/accepted.ndjson" '
    (map(del(.branch_count)) == $accepted)
    and all(group_by(.branch_name)[]; map(.branch_count) == [range(1; length + 1)])
    and (group_by(.branch_name) | length) == $branches
    and ([.[:$warm], .[$warm:$warm + $held]] | all(map(.branch_name) | length == $branches and (unique | length) == $branches))
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the results are not the accepted records with their place in their branch, one of each branch per step'

# --- Where the graph runs --------------------------------------------------------------------------

# Answers DESCRIBE as a cluster whose processor keeps its replica on PLACED_REPLICA and whose
# emitter runs on PLACED_EMITTER.
run_cli() {
    [[ "$1" == "${slow_replica_domain}" && "$2" == 'DESCRIBE '*';' ]] || return 1
    case "$2" in
        "DESCRIBE WASM PROCESSOR ${slow_replica_processor};")
            printf 'name: %s\nowner: node-1\nreplicas: %s\n' "${slow_replica_processor}" "${placed_replica}"
            ;;
        'DESCRIBE EMITTER chaos_slow_writer;') printf 'owner: %s\nreplicas: none\n' "${placed_emitter}" ;;
        *) printf 'owner: node-1\nreplicas: none\n' ;;
    esac
}
placed_replica=node-3
placed_emitter=node-1
slow_replica_placed "${tmp_dir}" planned || fail 'the planned placement is refused'
jq -e '.replica == "node-3" and .owners == ["node-1"] and (.entities | length) == 5' \
    "${tmp_dir}/placement-planned.json" >/dev/null || fail 'the planned placement is misread'
placed_emitter=node-2
! slow_replica_placed "${tmp_dir}" scattered || fail 'an emitter on another node counts as the planned placement'
placed_emitter=node-1
for placed_replica in '' none node-1 node-2 node-2,node-3; do
    ! slow_replica_placed "${tmp_dir}" unreplicated \
        || fail "a processor whose replicas read '${placed_replica}' counts as having its one replica on node-3"
done

# Nothing may run on the replica's node: the baseline's emitter leaves it, and the run goes on only
# once DESCRIBE shows the emitter elsewhere.
[[ "$(printf '%s\n' "${slow_replica_owner}" "${slow_replica_keeper}" "${slow_replica_emitter_home}" | sort -u | wc -l)" -eq 3 ]] \
    || fail 'the graph, its replica and the baseline emitter do not each have a node of their own'
domain_cli_command() {
    [[ "$1" == 'RELOCATE EMITTER chaos_emitter ONTO NODE node-2 IGNORE PREFERENCES;' ]] || return 1
    "${relocation_answered}"
}
describe_owner_ready() {
    [[ "$1" == 'DESCRIBE EMITTER chaos_emitter;' && "$2" == "${emitter_owner}" ]]
}
wait_for() {
    shift 2
    "$@"
}
relocation_answered=true
emitter_owner=node-2
slow_replica_clear_keeper "${tmp_dir}" || fail 'an emitter that moved does not clear its former node'
emitter_owner=node-3
! slow_replica_clear_keeper "${tmp_dir}" || fail 'an emitter that stayed counts as moved'
emitter_owner=node-2
relocation_answered=false
! slow_replica_clear_keeper "${tmp_dir}" || fail 'a refused relocation counts as a move'

# --- What the saves say -----------------------------------------------------------------------------

# shellcheck source=wasm-state-records-controls.sh
source "${chaos_dir}/tests/wasm-state-records-controls.sh"
saves_answer="${tmp_dir}/saves-answer.json"
describe_answer="${tmp_dir}/describe-answer.txt"
run_cli() {
    [[ "$1" == "${slow_replica_domain}" ]] || return 1
    case "$2" in
        "SHOW WASM PROCESSOR ${slow_replica_processor} STATE header FORMAT JSON;") cat "${saves_answer}" ;;
        "DESCRIBE WASM PROCESSOR ${slow_replica_processor};") cat "${describe_answer}" ;;
        *) return 1 ;;
    esac
}
# One branch's saves: the revision of its newest one, the one on its owner's disk and the one its
# replica holds, null for none, and how many replicas it has.
saves() {
    printf '{"published": %s, "persisted": %s, "replicated": %s, "replicas": %s}' "$1" "$2" "$3" "${4:-1}"
}
# Makes the server answer for BRANCHES, the saves of each branch: the table says of each branch
# whether its replica holds the newest one, and DESCRIBE which revision the replica holds, the newest
# of all branches.
branches_stand_at() {
    local branches="$1"
    wasm_header_answer "$(jq -c '[to_entries[] | .key as $branch | .value
        | {branch_name: "branch-\($branch)", published_revision: .published, persisted_revision: .persisted,
           confirmed_replicas: (if .published != null and (.replicated // 0) >= .published then 1 else 0 end),
           replica_count: .replicas}]' <<<"${branches}")" >"${saves_answer}"
    jq -r '"owner: node-1\nreplicas: node-3\npublished revision: \(map(.published // 0) | max)\n"
        + "replica node-3 replicated revision: \(map(.replicated // 0) | max | if . == 0 then "unavailable" else . end)"' \
        <<<"${branches}" >"${describe_answer}"
}
copied="$(saves 4 4 4)"
ahead="$(saves 6 6 4)"
unstored="$(saves 6 4 4)"
never_copied="$(saves 6 6 null)"
unreplicated="$(saves 6 6 null 0)"
unsaved="$(saves null null null)"
expect_checkpoints() {
    local case_name="$1"
    local reading="$3"
    local expected="$4"
    local actual=true
    branches_stand_at "$2"
    "slow_replica_checkpoints_${reading}" "${tmp_dir}/checkpoints" || actual=false
    [[ "${actual}" == "${expected}" ]] || fail "${case_name}: ${reading} is ${actual}, expected ${expected}"
}
expect_checkpoints 'both newest saves on the replica' "[${copied}, ${copied}]" complete true
expect_checkpoints 'both newest saves on the replica' "[${copied}, ${copied}]" behind false
expect_checkpoints 'both branches ahead of the replica' "[${ahead}, ${ahead}]" behind true
expect_checkpoints 'both branches ahead of the replica' "[${ahead}, ${ahead}]" complete false
expect_checkpoints 'one branch ahead of the replica' "[${ahead}, ${copied}]" behind false
expect_checkpoints 'one branch ahead of the replica' "[${ahead}, ${copied}]" complete false
expect_checkpoints 'a save its own node has not stored' "[${ahead}, ${unstored}]" behind true
expect_checkpoints 'a replica that never took a copy' "[${never_copied}, ${never_copied}]" behind true
expect_checkpoints 'a replica that never took a copy' "[${copied}, ${never_copied}]" complete false
expect_checkpoints 'a branch without its replica' "[${ahead}, ${unreplicated}]" behind false
expect_checkpoints 'a table without one of the branches' "[${ahead}]" behind false
expect_checkpoints 'a branch without a save' "[${ahead}, ${unsaved}]" behind false
branches_stand_at "[${ahead}, ${ahead}]"
check_unreadable_header_tables "${saves_answer}" slow_replica_checkpoints_behind "${tmp_dir}/checkpoints"
# A description that says nothing of the replica cannot be read either.
printf 'owner: node-1\nreplicas: node-3\n' >"${describe_answer}"
status=0
(
    trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/describe-category.txt"' EXIT
    failure_category=product
    slow_replica_checkpoints_behind "${tmp_dir}/checkpoints" || true
) >"${tmp_dir}/describe-error.txt" 2>&1 || status=$?
[[ "${status}" -eq 1 && "$(<"${tmp_dir}/describe-category.txt")" == controller ]] \
    || fail 'a description without the replica read as product state'
grep -Fq 'does not say which revision its one replica holds' "${tmp_dir}/describe-error.txt" \
    || fail "the run did not say why it could not read the description: $(<"${tmp_dir}/describe-error.txt")"

# --- What the hold proves ----------------------------------------------------------------------------

topic_end_offset() { printf '%s\n' "${output_end}"; }
burst_load_committed() { printf '%s\n' "${committed_offset}"; }
epoch_ms() { printf '%s\n' "${now_ms}"; }
placed_replica=node-3
# Looks at the hold three times, 25 seconds apart, with the saves LAST at the third look, then judges
# it with nodes that stayed MEMBERS and the placement AFTER. Before the freeze the replica held the
# newest saves in STOOD_AT.
expect_hold() {
    local case_name="$1"
    local last="$2"
    local members="$3"
    local after="$4"
    local expected="$5"
    local case_dir="${tmp_dir}/hold"
    rm -rf "${case_dir}"
    mkdir -p "${case_dir}"
    printf '{"owners": ["node-1"], "replica": "node-3"}\n' >"${case_dir}/placement-before.json"
    printf '{"owners": ["node-1"], "replica": "%s"}\n' "${after}" >"${case_dir}/placement-after.json"
    : >"${case_dir}/held.ndjson"
    committed_offset=$((slow_replica_warm_records + slow_replica_held_records))
    output_end="${committed_offset}"
    branches_stand_at "${stood_at}"
    slow_replica_checkpoints_complete "${case_dir}/checkpoints-before" \
        || fail "${case_name}: the replica did not hold the newest saves before the freeze"
    branches_stand_at "[${ahead}, ${ahead}]"
    for now_ms in 1000 26000; do
        slow_replica_observe_hold "${case_dir}" || fail "${case_name}: a look at the hold failed"
    done
    branches_stand_at "${last}"
    now_ms="${last_look_ms}"
    slow_replica_observe_hold "${case_dir}" || fail "${case_name}: the last look at the hold failed"
    slow_replica_exercise "${case_dir}" "${members}"
    local actual=true
    slow_replica_exercised "${case_dir}" || actual=false
    [[ "${actual}" == "${expected}" ]] || fail "${case_name}: the hold is ${actual}, expected ${expected}: $(cat "${case_dir}/exercise.json")"
}
further_ahead="$(saves 7 6 4)"
copied_late="$(saves 7 7 5)"
stood_at="[${copied}, ${copied}]"
last_look_ms=51000
expect_hold 'a full hold' "[${ahead}, ${ahead}]" true node-3 true
expect_hold 'a branch that saved again during the hold' "[${ahead}, ${further_ahead}]" true node-3 true
expect_hold 'a replica that caught up during the hold' "[${ahead}, $(saves 6 6 6)]" true node-3 false
expect_hold 'a replica that took one copy during the hold' "[${ahead}, ${copied_late}]" true node-3 false
expect_hold 'a node that left during the hold' "[${ahead}, ${ahead}]" false node-3 false
expect_hold 'a replica that moved' "[${ahead}, ${ahead}]" true node-2 false
# DESCRIBE names one revision for both branches, so a copy of the branch behind it would not show.
stood_at="[${copied}, $(saves 3 3 3)]"
expect_hold 'a replica that held different revisions of the branches' "[${ahead}, ${ahead}]" true node-3 false
stood_at="[${copied}, ${copied}]"
last_look_ms=40000
expect_hold 'a hold shorter than the run means' "[${ahead}, ${ahead}]" true node-3 false

# --- When the output has settled -----------------------------------------------------------------------

sleep() { :; }
# Observes the pairs of confirmed offset and output end given in turn, and reports whether the last
# observation settled the run.
settled_after() {
    local case_dir="${tmp_dir}/settle"
    rm -rf "${case_dir}"
    mkdir -p "${case_dir}"
    local observation settled=false
    for observation in "$@"; do
        committed_offset="${observation%/*}"
        output_end="${observation#*/}"
        settled=false
        if slow_replica_settled "${case_dir}"; then
            settled=true
        fi
    done
    [[ "${settled}" == true ]]
}
settled_after 24/20 24/24 24/24 24/24 || fail 'three equal observations of a confirmed input do not settle the run'
! settled_after 24/24 24/24 || fail 'two observations settle the run'
! settled_after 24/24 24/25 24/26 || fail 'an output that still grows settles the run'
! settled_after 23/24 23/24 23/24 || fail 'an input that is not confirmed settles the run'

# --- The verdict --------------------------------------------------------------------------------------

# One node's scrape of every negative-outcome counter, after TIMED_OUT deliveries the source stopped
# waiting for.
scrape() {
    local timed_out="$1"
    local labels="domain=\"${slow_replica_domain}\",ingestor=\"chaos_slow_reader\""
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} 0\n' "${labels}"
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="timed_out"} %s\n' "${labels}" "${timed_out}"
    printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="shutdown"} 0\n' "${labels}"
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    local outcome
    for outcome in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="%s",emitter="chaos_slow_writer"} 0\n' "${outcome}" "${slow_replica_domain}"
    done
}
for timed_out in 0 6; do
    scrape "${timed_out}" >"${tmp_dir}/metrics-${timed_out}.txt"
    "${chaos_dir}/negative-outcomes.sh" snapshot --domain "${slow_replica_domain}" \
        --ingestor chaos_slow_reader --emitter chaos_slow_writer \
        --output "${tmp_dir}/outcomes-${timed_out}.json" "${tmp_dir}/metrics-${timed_out}.txt"
done

# Judges OUTPUT, with TIMED_OUT deliveries the source stopped waiting for, and requires the verdict
# and the names of its symptoms to be EXPECTED.
expect_verdict() {
    local case_name="$1"
    local output="$2"
    local timed_out="$3"
    local expected="$4"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${output}" --result "${tmp_dir}/verdict.json" \
        --source "reader=${tmp_dir}/expected.ndjson" \
        --negative-outcomes "${tmp_dir}/outcomes-0.json" "${tmp_dir}/outcomes-${timed_out}.json" \
        >"${tmp_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "${case_name} could not be judged: $(cat "${tmp_dir}/verdict.txt")"
    jq -e --argjson expected "${expected}" '[.verdict, [.symptoms[].name]] == $expected' \
        "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name} was judged $(jq -c '[.verdict, [.symptoms[].name]]' "${tmp_dir}/verdict.json")"
}
expect_verdict 'every row delivered once' "${tmp_dir}/expected.ndjson" 0 '["pass", []]'

# A source nobody tells about its held rows sends each of them again for every ACK TIMEOUT the hold
# outlasted. The guest counts each presentation, so the later ones, and every row after them, carry
# a place their row does not have.
jq -sc --argjson warm "${slow_replica_warm_records}" --argjson held "${slow_replica_held_records}" '
    (.[:$warm] + [range(3) as $presentation | .[$warm:$warm + $held][]
        | .branch_count += $presentation] + (.[$warm + $held:] | map(.branch_count += 2))) | .[]' \
    "${tmp_dir}/expected.ndjson" >"${tmp_dir}/repeated.ndjson"
expect_verdict 'held rows sent again' "${tmp_dir}/repeated.ndjson" 6 \
    '["fail", ["duplicate-records", "changed-records", "negative-acknowledgements"]]'

# A source that stopped waiting is a failure even when nothing was repeated.
expect_verdict 'a source that stopped waiting' "${tmp_dir}/expected.ndjson" 6 '["fail", ["negative-acknowledgements"]]'
sed 3d "${tmp_dir}/expected.ndjson" >"${tmp_dir}/lost.ndjson"
expect_verdict 'a held row lost' "${tmp_dir}/lost.ndjson" 0 '["fail", ["missing-records"]]'

# --- The size of the frozen storage --------------------------------------------------------------------

for size in 0 -1 64MiB 100000 ''; do
    expect_setup_rejection "a storage of '${size}' MiB" "invalid storage size in MiB: ${size}" \
        "${chaos_dir}/storage-faults.sh" prepare --run-id run --image ubuntu --directory /tmp/x --name nervix-1 \
        --owner 10001:10001 --size-mib "${size}" --output /dev/null
done

printf 'slow-replica self-test passed\n'
