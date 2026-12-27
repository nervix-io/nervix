#!/usr/bin/env bash
set -euo pipefail

# Self-test of the relocate-leader-loss scenario: its option checks; its fixture generator, graph and
# kill plan; its schedule reading, settle check and placement off the leader, with the CLI and the
# cluster replaced by stand-ins; the window verdict (verify-relocate-leader-loss-windows.jq); the
# verdict of its rounds' answers over a strict delivery verdict (verify-relocate-leader-loss.sh);
# and the two parts of the shared harness its kills need: negative-outcome counters judged over the
# lifetimes of each node's series (negative-outcomes.sh compare-lifetimes), and observer gaps that a
# declared kill explains (verify-strict-delivery.sh --declared-kill), with the restart of a killed
# node's observer that records it (events-observer.sh). Every check runs without Docker or a product
# image.
#
# A run plays six rounds by default. CHAOS_RELOCATE_LEADER_LOSS_ROUNDS chooses from 1 through 20 for
# a local run, for example CHAOS_RELOCATE_LEADER_LOSS_ROUNDS=2 just chaos run relocate-leader-loss
# --image IMAGE; the run records the count beside its seed, and its reproducer repeats both.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'relocate-leader-loss self-test failed: %s\n' "$*" >&2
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

# Runs COMMAND..., which must exit STATUS.
expect_status() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/status.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] \
        || fail "${case_name} returned ${status}, expected ${expected}: $(cat "${tmp_dir}/status.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Eq '^relocate-leader-loss ' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits relocate-leader-loss'
run_baseline() {
    "${chaos_dir}/run-baseline.sh" --scenario relocate-leader-loss --image fixture "$@"
}
expect_setup_rejection 'relocate-leader-loss runs on three nodes only' 'relocate-leader-loss requires --nodes 3' \
    run_baseline --nodes 1
expect_setup_rejection 'relocate-leader-loss takes no fault' '--fault applies only to' \
    run_baseline --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'relocate-leader-loss names no symptom lost-records' \
    run_baseline --expect-failure relocation-answer-mismatch,lost-records
expect_setup_rejection 'a seed is a whole number' '--seed must be an integer from 0 through 2147483646' \
    run_baseline --seed many
expect_setup_rejection 'a seed stays in its range' '--seed must be an integer from 0 through 2147483646' \
    run_baseline --seed 2147483647
expect_setup_rejection 'the mixed-instability plan options stay its own' \
    '--duration, --policy, --coverage and --plan apply only to mixed-instability' \
    run_baseline --seed 4 --duration 10m
expect_setup_rejection 'a round count stays in its range' \
    'CHAOS_RELOCATE_LEADER_LOSS_ROUNDS must be an integer from 1 through 20, not 21' \
    env CHAOS_RELOCATE_LEADER_LOSS_ROUNDS=21 "${chaos_dir}/run-baseline.sh" --scenario relocate-leader-loss --image fixture
expect_setup_rejection 'a round count is a whole number' \
    'CHAOS_RELOCATE_LEADER_LOSS_ROUNDS must be an integer from 1 through 20, not two' \
    env CHAOS_RELOCATE_LEADER_LOSS_ROUNDS=two "${chaos_dir}/run-baseline.sh" --scenario relocate-leader-loss --image fixture
expect_setup_rejection 'another scenario takes no seed' 'apply only to mixed-instability' \
    "${chaos_dir}/run-baseline.sh" --scenario alteration-handover --image fixture --seed 4

# --- The fixture generator and the graph ---------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        -f "${chaos_dir}/fixtures/generate-relocate-leader-loss.jq"
}
generate acked 0 6 >"${tmp_dir}/acked-round-1.ndjson"
generate acked 6 6 >"${tmp_dir}/acked-round-2.ndjson"
generate unacked 0 6 >"${tmp_dir}/unacked-round-1.ndjson"
jq -e -s '
    length == 6
    and map(.sequence) == [0, 1, 2, 3, 4, 5]
    and map(.branch_name) == ["alpha", "beta", "alpha", "beta", "alpha", "beta"]
    and all(.source == "acked" and (.event_id | startswith("run-acked-")))
' "${tmp_dir}/acked-round-1.ndjson" >/dev/null || fail 'a burst does not alternate its records between two branches'
jq -e -s 'map(.sequence) == [6, 7, 8, 9, 10, 11] and .[0].branch_name == "alpha"' \
    "${tmp_dir}/acked-round-2.ndjson" >/dev/null || fail 'the next round does not follow the sequences of the one before'
jq -e -s '
    (map(.event_id) | unique | length == 18) and (map(.content) | unique | length == 18)
    and ([.[] | select(.branch_name == "alpha")] | length == 9)
' <(cat "${tmp_dir}/acked-round-1.ndjson" "${tmp_dir}/acked-round-2.ndjson" "${tmp_dir}/unacked-round-1.ndjson") \
    >/dev/null || fail 'the records of both sources and rounds do not carry unique event ids and contents'

graph="${chaos_dir}/fixtures/relocate-leader-loss.plexus"
for expected in 'BEGIN;' 'COMMIT;' 'MAX BRANCHES 64 EVICT LRU' "TOPIC 'chaos_move_acked_input'" \
    "TOPIC 'chaos_move_unacked_input'" "TOPIC 'chaos_move_output'" "TOPIC 'chaos_move_windows'" \
    'MODE ACK SEQUENTIAL ACK TIMEOUT 5m' 'MODE NO ACK ON QUIESCE SUSPEND' \
    'DEDUPLICATE ON SCHEMA chaos_move_dedup_key' 'INHERIT event_id' \
    "'enable.idempotence' = 'true'"; do
    grep -Fq -- "${expected}" "${graph}" || fail "the graph lacks ${expected}"
done
# The window pairs each branch's records from the relay's fan-out, so the acknowledged source never
# waits on a row the window holds, and names the first record of each pair as its content.
awk '/^CREATE WINDOW PROCESSOR chaos_move_window$/ { s = 1 } s && /^$/ { exit } s' "${graph}" >"${tmp_dir}/window.plexus"
for expected in 'DETACHED' 'WIDTH 2 MESSAGES' 'STEP 2 MESSAGES' 'SET event_id = last(input.event_id),' \
    'content = first(input.event_id);'; do
    grep -Fq -- "${expected}" "${tmp_dir}/window.plexus" || fail "the window processor lacks ${expected}"
done
for entity in 'KAFKA TOPIC INGESTOR chaos_move_acked' 'KAFKA TOPIC INGESTOR chaos_move_unacked' \
    'RELAY chaos_move_incoming' 'DEDUPLICATOR chaos_move_dedup' 'RELAY chaos_move_unique' \
    'WINDOW PROCESSOR chaos_move_window' 'RELAY chaos_move_windows' 'KAFKA TOPIC EMITTER chaos_move_output' \
    'KAFKA TOPIC EMITTER chaos_move_window_output'; do
    grep -Eq "^CREATE ${entity}( |\$)" "${graph}" || fail "the graph does not create ${entity}"
done

# --- The kill plan -------------------------------------------------------------------------------

plan() {
    jq -nc --argjson seed "$1" --argjson rounds "$2" -f "${chaos_dir}/relocate-leader-loss-plan.jq"
}
[[ "$(plan 42 6)" == "$(plan 42 6)" ]] || fail 'the same seed drew two plans'
[[ "$(plan 42 6)" != "$(plan 43 6)" ]] || fail 'two seeds drew the same plan'
for seed in 0 1 2 3 42 1000 2147483646; do
    for rounds in 1 2 5 6 20; do
        plan "${seed}" "${rounds}" | jq -e --argjson seed "${seed}" --argjson rounds "${rounds}" '
            .seed == $seed and .rounds == $rounds and (.steps | length) == $rounds
            and (.steps | map(.round)) == [range(1; $rounds + 1)]
            and ([.steps[] | select(.point == "switched")] | length) >= (($rounds + 1) / 2 | floor)
            and all(.steps[]; (.point == "switched" and .delay_ms == null)
                              or (.point == "delay" and (.delay_ms | type == "number")
                                  and .delay_ms >= 0 and .delay_ms <= 400))
        ' >/dev/null || fail "the plan of seed ${seed} over ${rounds} rounds breaks its rules: $(plan "${seed}" "${rounds}")"
    done
done
# Across seeds, both kill points occur and switched is the more frequent one.
for seed in $(seq 1 60); do plan "${seed}" 6; done | jq -e -s '
    [.[].steps[].point] as $points
    | ([$points[] | select(. == "delay")] | length) > 0
      and ([$points[] | select(. == "switched")] | length) > ([$points[] | select(. == "delay")] | length)
' >/dev/null || fail 'the plans do not mix both kill points, switched first'

# --- The scenario's own steps, with the cluster replaced by stand-ins ----------------------------

# A SHOW CLUSTER STATUS answer of HOST: the leader LEADER at TERM, every node a live voter, and the
# schedule lines of SCHEDULE_FILE.
status_answer() {
    local host="$1" leader="$2" term="$3" schedule="$4"
    printf '[chitchat]\nnode_id: node-1 generation=1\nnode_id: node-2 generation=1\nnode_id: node-3 generation=1\n\n'
    printf '[raft]\nraft.id: node-%s\nraft.state: %s\nraft.current_leader: %s\nraft.current_term: %s\n' \
        "${host##*-}" "$([[ "node-${host##*-}" == "${leader}" ]] && printf Leader || printf Follower)" "${leader}" "${term}"
    printf 'raft.last_log_index: 120\nraft.last_applied: 120\nraft.cordoned_nodes: (none)\nraft.membership:\n'
    printf -- '- node-1 [voter] nervix-1:47395\n- node-2 [voter] nervix-2:47395\n- node-3 [voter] nervix-3:47395\n\n'
    printf '[domains]\n- chaos_baseline status=Running pace=unpaced\n- chaos_move status=Running pace=unpaced\n'
    printf -- '- chaos_observer status=Running pace=unpaced\n\n[stops]\n- none\n\n[schedule]\n'
    cat "${schedule}"
    printf '\n[warnings]\n- none\n[cluster parameters]\n- COMMAND_RETRY_VALIDITY = 15m\n'
}
cat >"${tmp_dir}/schedule-leader-holds.txt" <<'EOF'
- domain=chaos_baseline kind=schema name=chaos_record owner=- replicas=-
- domain=chaos_baseline kind=ingestor name=chaos_ingestor owner=node-1 replicas=-
- domain=chaos_baseline kind=relay name=chaos_records owner=node-2 replicas=-
- domain=chaos_baseline kind=emitter name=chaos_emitter owner=node-3 replicas=-
- domain=chaos_observer kind=relay name=chaos_observer_quiet owner=node-1 replicas=-
- domain=chaos_move kind=ingestor name=chaos_move_acked owner=node-1 replicas=-
- domain=chaos_move kind=ingestor name=chaos_move_unacked owner=node-2 replicas=-
- domain=chaos_move kind=relay name=chaos_move_incoming owner=node-2 replicas=-
- domain=chaos_move kind=deduplicator name=chaos_move_dedup owner=node-3 replicas=node-2 transition_from=node-2 state_recovery=complete
- domain=chaos_move kind=relay name=chaos_move_unique owner=node-2 replicas=-
- domain=chaos_move kind=window_processor name=chaos_move_window owner=node-2 replicas=-
- domain=chaos_move kind=relay name=chaos_move_windows owner=node-2 replicas=-
- domain=chaos_move kind=emitter name=chaos_move_output owner=node-2 replicas=-
- domain=chaos_move kind=emitter name=chaos_move_window_output owner=node-1 replicas=-
EOF
sed 's/^- domain=chaos_move kind=deduplicator .*$/- domain=chaos_move kind=deduplicator name=chaos_move_dedup owner=node-3 replicas=- transition_from=node-2 state_recovery=pending/' \
    "${tmp_dir}/schedule-leader-holds.txt" >"${tmp_dir}/schedule-recovering.txt"
# A move the cluster still records for the window processor, which switched it to node-3.
sed 's/^- domain=chaos_move kind=window_processor .*$/- domain=chaos_move kind=window_processor name=chaos_move_window owner=node-3 replicas=node-2 move=m-17 move_kind=planned move_phase=switched/' \
    "${tmp_dir}/schedule-leader-holds.txt" >"${tmp_dir}/schedule-moving.txt"
mkdir -p "${tmp_dir}/cluster"
write_statuses() {
    local leader="$1" schedule="$2" term="${3:-4}"
    local host
    for host in nervix-1 nervix-2 nervix-3; do
        status_answer "${host}" "${leader}" "${term}" "${schedule}" >"${tmp_dir}/cluster/status-${host}.txt"
    done
}

script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/run"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
node_hosts=(nervix-1 nervix-2 nervix-3)
node_names=(node-1 node-2 node-3)
cli_host=nervix-1
# shellcheck source=../relocate-leader-loss-scenario.sh
source "${chaos_dir}/relocate-leader-loss-scenario.sh"
relocate_leader_loss_case_dir="${tmp_dir}/case"
mkdir -p "${relocate_leader_loss_case_dir}"
status_leader() { awk -F ': ' '$1 == "raft.current_leader" {print $2}' "$1"; }
relocate_leader_loss_status() { cp "${tmp_dir}/cluster/status-$1.txt" "$2"; }

write_statuses node-1 "${tmp_dir}/schedule-leader-holds.txt"
relocate_leader_loss_schedule "${tmp_dir}/cluster/status-nervix-2.txt" >"${tmp_dir}/schedule.json"
jq -e 'length == 13 and all(.[]; .owner != "-")
       and any(.[]; . == {domain: "chaos_move", kind: "deduplicator", name: "chaos_move_dedup", unit: "-",
                          owner: "node-3", recovery: "complete", move: "-"})
       and any(.[]; .domain == "chaos_observer" and .kind == "relay" and .owner == "node-1")' \
    "${tmp_dir}/schedule.json" >/dev/null \
    || fail "the schedule was not read whole: $(jq -c '.' "${tmp_dir}/schedule.json")"
[[ "$(relocate_leader_loss_owners "${tmp_dir}/schedule.json")" == '{"deduplicator":"node-3","window_processor":"node-2"}' ]] \
    || fail "the owners were misread: $(relocate_leader_loss_owners "${tmp_dir}/schedule.json")"
jq '[.[] | select(.kind != "deduplicator")] + [{domain: "chaos_move", kind: "deduplicator", name: "chaos_move_dedup",
        unit: "partition:0", owner: "node-2", recovery: "-"}, {domain: "chaos_move", kind: "deduplicator",
        name: "chaos_move_dedup", unit: "partition:1", owner: "node-3", recovery: "-"}]' \
    "${tmp_dir}/schedule.json" >"${tmp_dir}/schedule-split.json"
jq -e '.deduplicator == "split"' <<<"$(relocate_leader_loss_owners "${tmp_dir}/schedule-split.json")" >/dev/null \
    || fail 'partitions on two nodes were not read as split'
for kind in ingestor relay deduplicator window_processor emitter lookup wasm_processor; do
    relocate_leader_loss_keyword "${kind}" >/dev/null || fail "RELOCATE has no keyword for ${kind}"
done
[[ "$(relocate_leader_loss_keyword window_processor)" == 'WINDOW PROCESSOR' ]] || fail 'the window keyword is wrong'
expect_status 'a kind RELOCATE cannot name has no keyword' 1 relocate_leader_loss_keyword schema

relocate_leader_loss_settled "${tmp_dir}/settled" || fail 'a settled cluster was not seen settled'
[[ "$(<"${tmp_dir}/settled/leader.txt")" == node-1 ]] || fail 'the settled leader was misread'
write_statuses node-1 "${tmp_dir}/schedule-recovering.txt"
expect_status 'a unit whose state is still recovering is not settled' 1 relocate_leader_loss_settled "${tmp_dir}/recovering"
write_statuses node-1 "${tmp_dir}/schedule-moving.txt"
expect_status 'a unit whose move is still recorded is not settled' 1 relocate_leader_loss_settled "${tmp_dir}/moving"
relocate_leader_loss_schedule "${tmp_dir}/cluster/status-nervix-1.txt" | jq -e '
    [.[] | select(.kind == "window_processor")] == [{domain: "chaos_move", kind: "window_processor",
        name: "chaos_move_window", unit: "-", owner: "node-3", recovery: "-", move: "switched"}]
    and all(.[] | select(.kind != "window_processor"); .move == "-")' >/dev/null \
    || fail 'the phase of a recorded move was misread'
write_statuses node-1 "${tmp_dir}/schedule-leader-holds.txt"
status_answer nervix-3 node-1 5 "${tmp_dir}/schedule-leader-holds.txt" >"${tmp_dir}/cluster/status-nervix-3.txt"
expect_status 'nodes that disagree on the term are not settled' 1 relocate_leader_loss_settled "${tmp_dir}/disagreeing"
sed 's/state_recovery=complete/state_recovery=failed/' "${tmp_dir}/schedule-leader-holds.txt" >"${tmp_dir}/schedule-failed.txt"
write_statuses node-1 "${tmp_dir}/schedule-failed.txt"
relocate_leader_loss_settled "${tmp_dir}/failed-recovery" \
    || fail 'a unit whose state recovery failed kept the cluster from settling, which would hide it from the round'

# A round's relocations off the leader wait until every record of the rounds before it reached the
# outputs: both sources committed through their topics' ends, the output topic holds two records
# per record each source sent, and the window topic one result per pair of them.
(
    declare -A stub_end=([chaos_move_acked_input]=2000 [chaos_move_unacked_input]=2000
        [chaos_move_output]=4000 [chaos_move_windows]=2000)
    declare -A stub_committed=([chaos_move_acked_input]=2000 [chaos_move_unacked_input]=2000)
    topic_end_offset() { printf '%s\n' "${stub_end[$1]}"; }
    burst_load_committed() { printf '%s\n' "${stub_committed[$2]}"; }
    relocate_leader_loss_delivered_through 2 || fail 'two delivered rounds were not seen delivered'
    relocate_leader_loss_delivered_through 0 || fail 'the first round waited for records no round sent'
    stub_end[chaos_move_windows]=1999
    expect_status 'a missing window result keeps the next round waiting' 1 relocate_leader_loss_delivered_through 2
    stub_end[chaos_move_windows]=2000
    stub_end[chaos_move_output]=3999
    expect_status 'a missing output keeps the next round waiting' 1 relocate_leader_loss_delivered_through 2
    stub_end[chaos_move_output]=4000
    stub_committed[chaos_move_unacked_input]=1999
    expect_status 'a source behind its topic end keeps the next round waiting' 1 relocate_leader_loss_delivered_through 2
    stub_committed[chaos_move_unacked_input]=2000
    stub_end[chaos_move_acked_input]=3000
    stub_committed[chaos_move_acked_input]=3000
    relocate_leader_loss_delivered_through 2 \
        || fail 'records of the round under way kept the rounds before it from being seen delivered'
    # Before the first round no source sent anything, and neither consumer group exists yet.
    stub_end=([chaos_move_acked_input]=0 [chaos_move_unacked_input]=0 [chaos_move_output]=0
        [chaos_move_windows]=0)
    burst_load_committed() { return 1; }
    relocate_leader_loss_delivered_through 0 \
        || fail 'the first round waited for consumer groups that do not exist before any record'
    # Every observation is kept when asked for, delivered or not, so a round that waits in vain
    # shows which source or output stopped short.
    stub_end=([chaos_move_acked_input]=2000 [chaos_move_unacked_input]=2000
        [chaos_move_output]=3999 [chaos_move_windows]=2000)
    burst_load_committed() { printf '%s\n' "${stub_committed[$2]}"; }
    epoch_ms() { printf '%s\n' 1000; }
    observed="${tmp_dir}/delivered.ndjson"
    expect_status 'an output one record short keeps the next round waiting' 1 \
        relocate_leader_loss_delivered_through 2 "${observed}"
    jq -se '. == [{at_ms: 1000, rounds: 2, acked_end: 2000, acked_committed: 3000,
        unacked_end: 2000, unacked_committed: 2000, output_end: 3999, windows_end: 2000}]' \
        "${observed}" >/dev/null || fail 'a delivery observation was not recorded as observed'
) || fail 'the delivery of the rounds before a round was misjudged'

# Placement off the leader: every unit of every domain on node-1, and the window processor away from
# the deduplicator's node-3, move onto node-3 through node-3, one RELOCATE per domain, and the
# acknowledged ingestor's move off the leader ends and reopens the lifetime of its counters.
write_statuses node-1 "${tmp_dir}/schedule-leader-holds.txt"
relocate_leader_loss_settled "${tmp_dir}/round/before" || fail 'the round could not start settled'
placed_statements="${tmp_dir}/placed-statements.txt"
: >"${placed_statements}"
relocate_leader_loss_cli() {
    printf '%s %s %s\n' "$1" "$2" "$3" >>"${placed_statements}"
    case "$3" in
        DRAIN\ NODE\ *)
            local node="${3#DRAIN NODE }"
            printf "drained node '%s' (moved 0 of 0 scheduled graph node(s))\n" "${node%;}"
            ;;
        UNCORDON\ NODE\ *)
            local node="${3#UNCORDON NODE }"
            printf "uncordoned node '%s'\n" "${node%;}"
            ;;
        *)
            printf "relocated 1 of 1 execution unit(s) onto node 'node-3'\n"
            ;;
    esac
}
phase() { :; }
wait_for() { shift 2; "$@"; }
snapshots_taken=()
relocate_leader_loss_snapshot() { snapshots_taken+=("$2"); }
relocate_leader_loss_lifetime_first[nervix-1]="${tmp_dir}/start-nervix-1.json"
mkdir -p "${tmp_dir}/round/placed"
jq '[.[] | if .owner == "node-1" or (.kind == "window_processor") then .owner = "node-3" else . end]' \
    "${tmp_dir}/round/before/schedule.json" >"${tmp_dir}/after-placement.json"
relocate_leader_loss_placed() { cp "${tmp_dir}/after-placement.json" "$1/schedule.json"; }
relocate_leader_loss_place "${tmp_dir}/round" node-1 "${tmp_dir}/round/before/schedule.json"
[[ "${relocate_leader_loss_source}" == node-3 && "${relocate_leader_loss_destination}" == node-2 ]] \
    || fail "the move's nodes were not the deduplicator's follower and the other one: ${relocate_leader_loss_source} ${relocate_leader_loss_destination}"
cat >"${tmp_dir}/expected-statements.txt" <<'EOF'
chaos_baseline nervix-3 RELOCATE INGESTOR chaos_ingestor ONTO NODE node-3 FOLLOW PREFERENCES;
chaos_move nervix-3 RELOCATE EMITTER chaos_move_window_output, INGESTOR chaos_move_acked, WINDOW PROCESSOR chaos_move_window ONTO NODE node-3 FOLLOW PREFERENCES;
chaos_observer nervix-3 RELOCATE RELAY chaos_observer_quiet ONTO NODE node-3 FOLLOW PREFERENCES;
chaos_move nervix-3 DRAIN NODE node-1;
chaos_move nervix-3 UNCORDON NODE node-1;
EOF
diff "${tmp_dir}/expected-statements.txt" "${placed_statements}" >"${tmp_dir}/statements.diff" \
    || fail "the placement relocated other units: $(cat "${tmp_dir}/statements.diff")"
[[ "${snapshots_taken[*]}" == 'before-placement after-placement' ]] \
    || fail "the ingestor's move off the leader did not bound its counters: ${snapshots_taken[*]}"
jq -e -s 'length == 1 and .[0].host == "nervix-1" and (.[0].last | endswith("negative-outcomes-before-placement-nervix-1.json"))' \
    "${relocate_leader_loss_case_dir}/lifetimes.ndjson" >/dev/null || fail 'the lifetime the move ended was not recorded'
[[ "${relocate_leader_loss_lifetime_first[nervix-1]}" == "${tmp_dir}/round/negative-outcomes-after-placement-nervix-1.json" ]] \
    || fail 'the leader did not open a new lifetime after the placement'
cmp -s "${tmp_dir}/after-placement.json" "${tmp_dir}/round/round-schedule.json" \
    || fail 'the round does not start from the schedule after the placement'
# A round whose leader runs no reported unit and whose deduplicator and window processor share a
# follower relocates nothing, and still drains and uncordons the leader to move any unreported
# parametrizer partition off it.
: >"${placed_statements}"
snapshots_taken=()
relocate_leader_loss_place "${tmp_dir}/round" node-1 "${tmp_dir}/after-placement.json"
cat >"${tmp_dir}/expected-drain-only.txt" <<'EOF'
chaos_move nervix-3 DRAIN NODE node-1;
chaos_move nervix-3 UNCORDON NODE node-1;
EOF
diff "${tmp_dir}/expected-drain-only.txt" "${placed_statements}" >"${tmp_dir}/drain-only.diff" \
    || fail "a settled placement ran unexpected statements: $(cat "${tmp_dir}/drain-only.diff")"
[[ "${#snapshots_taken[@]}" -eq 0 ]] || fail 'a settled placement snapshotted ingestor lifetimes'
unset -f relocate_leader_loss_cli phase wait_for relocate_leader_loss_snapshot relocate_leader_loss_placed

# --- The window verdict --------------------------------------------------------------------------

for source in acked unacked; do
    generate "${source}" 0 4
done >"${tmp_dir}/produced.ndjson"
# The window pairs each branch's records in the order it took them, here source by source.
jq -c -s '[group_by(.branch_name)[] | . as $records | range(0; length; 2) as $index
           | {event_id: $records[$index + 1].event_id, source: $records[$index + 1].source,
              branch_name: $records[$index + 1].branch_name, sequence: $records[$index + 1].sequence,
              content: $records[$index].event_id}] | .[]' "${tmp_dir}/produced.ndjson" >"${tmp_dir}/windows-exact.ndjson"
windows_verdict() {
    jq -n --argjson limit 20 --slurpfile produced "${tmp_dir}/produced.ndjson" --slurpfile windows "$1" \
        -f "${chaos_dir}/verify-relocate-leader-loss-windows.jq"
}
windows_verdict "${tmp_dir}/windows-exact.ndjson" | jq -e '.matched and .results == 4 and .named == 8' >/dev/null \
    || fail "exact pairs did not match: $(windows_verdict "${tmp_dir}/windows-exact.ndjson")"
expect_windows() {
    local case_name="$1" check="$2" windows="$3"
    windows_verdict "${windows}" | jq -e "(.matched | not) and (${check})" >/dev/null \
        || fail "${case_name}: $(windows_verdict "${windows}" | jq -c '.')"
}
# A move that lost the row its window held: that record never appears, and its branch pairs on
# shifted.
jq -c -s '[.[] | select(.event_id != "run-acked-0")] | group_by(.branch_name)[] | . as $records
          | range(0; length - 1; 2) as $index
          | {event_id: $records[$index + 1].event_id, source: "acked", branch_name: $records[$index + 1].branch_name,
             sequence: 0, content: $records[$index].event_id}' "${tmp_dir}/produced.ndjson" >"${tmp_dir}/windows-lost.ndjson"
expect_windows 'a lost held row is missing' '.missing.count >= 1 and any(.missing.examples[]; . == "run-acked-0")' \
    "${tmp_dir}/windows-lost.ndjson"
# A move that held a row twice: a record appears in two pairs.
jq -c 'if .event_id == "run-acked-2" then .content = "run-unacked-0" else . end' "${tmp_dir}/windows-exact.ndjson" \
    >"${tmp_dir}/windows-twice.ndjson"
expect_windows 'a row held twice repeats its record' \
    '.repeated.count == 1 and .repeated.examples[0].id == "run-unacked-0" and .missing.count == 1' \
    "${tmp_dir}/windows-twice.ndjson"
# A window that took two records again after a move pairs them once more: nothing else is wrong.
{ cat "${tmp_dir}/windows-exact.ndjson"; jq -nc '{event_id: "run-unacked-0", source: "unacked", branch_name: "alpha",
    sequence: 0, content: "run-acked-0"}'; } >"${tmp_dir}/windows-taken-again.ndjson"
expect_windows 'records taken again repeat' \
    '.repeated.count == 2 and .missing.count == 0 and .repeated_pairs.count == 0 and .unknown.count == 0
     and .crossed_branches.count == 0' "${tmp_dir}/windows-taken-again.ndjson"
{ cat "${tmp_dir}/windows-exact.ndjson"; head -n 1 "${tmp_dir}/windows-exact.ndjson"; } >"${tmp_dir}/windows-repeated-pair.ndjson"
expect_windows 'a pair written twice repeats' '.repeated_pairs.count == 1 and .repeated.count == 2' \
    "${tmp_dir}/windows-repeated-pair.ndjson"
{ cat "${tmp_dir}/windows-exact.ndjson"; jq -nc '{event_id: "run-other-1", source: "other", branch_name: "beta",
    sequence: 1, content: "run-other-0"}'; } >"${tmp_dir}/windows-unknown.ndjson"
expect_windows 'a record no source produced is unknown' '.unknown.count == 2' "${tmp_dir}/windows-unknown.ndjson"
jq -c 'if .event_id == "run-acked-2" then .content = "run-acked-1"
       elif .event_id == "run-acked-3" then .content = "run-acked-0" else . end' "${tmp_dir}/windows-exact.ndjson" \
    >"${tmp_dir}/windows-crossed.ndjson"
expect_windows 'a pair across two branches is crossed' '.crossed_branches.count == 2' "${tmp_dir}/windows-crossed.ndjson"

# --- The verdict of the rounds -------------------------------------------------------------------

for source in acked unacked; do
    generate "${source}" 0 4 >"${tmp_dir}/accepted-${source}.ndjson"
done
cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/output-exact.ndjson"
grep -v '"run-unacked-1"' "${tmp_dir}/output-exact.ndjson" >"${tmp_dir}/output-cut.ndjson"
strict_verdict() {
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --result "$2" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        >/dev/null
}
strict_verdict "${tmp_dir}/output-exact.ndjson" "${tmp_dir}/strict-pass.json" \
    || fail 'the exact delivery did not pass the strict verdict'
expect_status 'the cut delivery fails the strict verdict' 1 \
    strict_verdict "${tmp_dir}/output-cut.ndjson" "${tmp_dir}/strict-cut.json"

moved_answer="relocated 2 of 2 execution unit(s) onto node 'node-3'
relocation onto node 'node-3'
quiesce level: ENTITY_PAUSE
gated relays: chaos_move_incoming, chaos_move_unique
unit:
- kind=deduplicator name=chaos_move_dedup group=1 strategy=follow reason=selected owner=node-2 moves=yes replicas=node-2 promoted_replica=no
- kind=window_processor name=chaos_move_window group=2 strategy=follow reason=selected owner=node-2 moves=yes replicas=node-2 promoted_replica=no
unsatisfied preferences: 0
hold duration: 412ms"
# A round record: its number, exit status, answer, and where the deduplicator and the window processor
# ended, from node-2 towards node-3.
round_record() {
    local round="$1" exit_code="$2" answer="$3" dedup_after="$4" window_after="$5"
    jq -nc --argjson round "${round}" --argjson exit_code "${exit_code}" --arg answer "${answer}" \
        --arg dedup_after "${dedup_after}" --arg window_after "${window_after}" '
        {round: $round, leader: "node-1", source: "node-2", destination: "node-3",
         kill: {point: "switched", reached: "switched", during_move: true},
         answer: {exit_code: $exit_code, attempts: 1, text: $answer},
         owners_before: {deduplicator: "node-2", window_processor: "node-2"},
         owners_after: {deduplicator: $dedup_after, window_processor: $window_after}}'
}
rounds_verdict() {
    local delivery="$1" windows="$2"
    shift 2
    printf '%s\n' "$@" >"${tmp_dir}/rounds.ndjson"
    "${chaos_dir}/verify-relocate-leader-loss.sh" --delivery "${delivery}" --windows "${windows}" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        --rounds "${tmp_dir}/rounds.ndjson" --result "${tmp_dir}/verdict.json"
}
moved="$(round_record 1 0 "${moved_answer}" node-3 node-3)"
refused_stayed="$(round_record 2 1 "error: failed to commit the relocation onto node 'node-3' for domain 'chaos_move': the plan went stale" node-2 node-2)"
expect_status 'moved units answered as moved pass, and so do units a failure left in place' 0 \
    rounds_verdict "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "${moved}" "${refused_stayed}"
jq -e '.verdict == "pass" and .symptoms == [] and ([.rounds[].judgement.outcome] | unique) == ["matched"]
       and .rounds[0].judgement.answer == {moved: 2, total: 2, node: "node-3"}' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "the matched rounds were misjudged: $(jq -c '.rounds' "${tmp_dir}/verdict.json")"

expect_round_symptom() {
    local case_name="$1" symptom="$2" check="$3"
    shift 3
    expect_status "${case_name}" 1 rounds_verdict "$@"
    jq -e --arg symptom "${symptom}" "any(.symptoms[]; .name == \$symptom and (${check}))" "${tmp_dir}/verdict.json" \
        >/dev/null || fail "${case_name} did not name ${symptom}: $(jq -c '.symptoms' "${tmp_dir}/verdict.json")"
}
# The defect's own answer: a resumed RELOCATE that planned again after its units had moved.
zero_answer="relocated 0 of 2 execution unit(s) onto node 'node-3'
relocation onto node 'node-3'
quiesce level: DYNAMIC"
expect_round_symptom 'relocated 0 of N while the units moved' relocation-answer-mismatch \
    '.rounds == [2] and (.reasons[0].reason | contains("relocated 0 of 2 while its units moved"))' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "${moved}" "$(round_record 2 0 "${zero_answer}" node-3 node-3)"
expect_round_symptom 'a success while the units stayed' relocation-answer-mismatch '.rounds == [1]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "$(round_record 1 0 "${moved_answer}" node-2 node-2)"
expect_round_symptom 'a failure while the units moved' relocation-answer-mismatch '.rounds == [1]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" \
    "$(round_record 1 1 "error: relocated 2 execution unit(s) onto node 'node-3', but ownership state activation did not complete" node-3 node-3)"
expect_round_symptom 'a move that split its units' relocation-answer-mismatch '.rounds == [1]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "$(round_record 1 0 "${moved_answer}" node-3 node-2)"
expect_round_symptom 'a success that names another node' relocation-answer-mismatch '.rounds == [1]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" \
    "$(round_record 1 0 "${moved_answer//node-3/node-1}" node-3 node-3)"
uncertain="outcome: not known yet; the command was admitted. Run it again with --execution-reference 0193f1aa-7c3e-7d01-8a52-1c2d3e4f5a6b to recover its outcome."
expect_round_symptom 'an outcome that stayed unknown is unanswered' relocation-unanswered \
    '.rounds == [2] and .exit_codes == [3]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "${moved}" "$(round_record 2 3 "${uncertain}" node-3 node-3)"
expect_round_symptom 'a CLI that timed out is unanswered' relocation-unanswered '.exit_codes == [124]' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" "$(round_record 1 124 '' node-2 node-2)"
expect_round_symptom 'the window results that lost a held row fail' window-records-mismatch '.missing >= 1' \
    "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-lost.ndjson" "${moved}"
expect_round_symptom 'the strict symptoms stand' missing-records '.sources == [{source: "unacked", count: 1}]' \
    "${tmp_dir}/strict-cut.json" "${tmp_dir}/windows-exact.ndjson" "${moved}"
expect_status 'an unjudged delivery cannot be judged' 2 \
    rounds_verdict "${tmp_dir}/none.json" "${tmp_dir}/windows-exact.ndjson" "${moved}"
expect_status 'unrecorded window results cannot be judged' 2 \
    rounds_verdict "${tmp_dir}/strict-pass.json" "${tmp_dir}/no-windows.ndjson" "${moved}"
printf '{"event_id": "run-acked-1"}\n' >"${tmp_dir}/windows-malformed.ndjson"
expect_status 'a window result without its pair cannot be judged' 2 \
    rounds_verdict "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-malformed.ndjson" "${moved}"
expect_status 'a round without its owners cannot be judged' 2 \
    rounds_verdict "${tmp_dir}/strict-pass.json" "${tmp_dir}/windows-exact.ndjson" \
    "$(jq -c 'del(.owners_after)' <<<"${moved}")"
expect_status 'a run without rounds cannot be judged' 2 \
    "${chaos_dir}/verify-relocate-leader-loss.sh" --delivery "${tmp_dir}/strict-pass.json" \
    --windows "${tmp_dir}/windows-exact.ndjson" --source "acked=${tmp_dir}/accepted-acked.ndjson" \
    --rounds "${tmp_dir}/no-rounds.ndjson" --result "${tmp_dir}/verdict.json"

# --- Negative-outcome counters over the lifetimes of each node's series ---------------------------

outcomes="${chaos_dir}/negative-outcomes.sh"
# One node's scrape: its ingestor's failed acknowledgements and its emitter's unsent records, or no
# series at all when the node runs neither, as a process that just started again.
node_metrics() {
    local node="$1" failed="$2" unsent="$3"
    printf '# HELP nervix_build_info the node runs\nnervix_build_info{version="x"} 1\n'
    [[ "${failed}" == none ]] && return 0
    local labels="connector=\"KAFKA\",domain=\"stand_in\",entity=\"TOPIC\",ingestor=\"stand_in_acked\",instance=\"0\""
    local outcome
    for outcome in acknowledged failed timed_out shutdown; do
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s",physical_node_id="%s"} %s\n' "${labels}" "${outcome}" \
            "${node}" "$([[ "${outcome}" == failed ]] && printf '%s' "${failed}" || printf 0)"
    done
    printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject",outcome="succeeded",physical_node_id="%s"} 0\n' \
        "${labels}" "${node}"
    printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s,physical_node_id="%s"} 0\n' "${labels}" "${node}"
    local emitter='connector="KAFKA",domain="stand_in",emitter="stand_in_emitter",entity="TOPIC",instance="-"'
    printf 'nervix_emitter_records_failed_total{%s,physical_node_id="%s"} 0\n' "${emitter}" "${node}"
    printf 'nervix_emitter_unsent_records_total{%s,physical_node_id="%s"} %s\n' "${emitter}" "${node}" "${unsent}"
    printf 'nervix_emitter_records_rejected_total{%s,code="external",physical_node_id="%s"} 0\n' "${emitter}" "${node}"
}
node_snapshot() {
    local name="$1" node="$2" failed="$3" unsent="$4"
    node_metrics "${node}" "${failed}" "${unsent}" >"${tmp_dir}/metrics-${name}.txt"
    "${outcomes}" snapshot --domain "${5:-stand_in}" --ingestor stand_in_acked --emitter stand_in_emitter \
        --output "${tmp_dir}/outcomes-${name}.json" "${tmp_dir}/metrics-${name}.txt"
}
# node-1 ran the units, was killed and came back running nothing; node-2 took them over.
node_snapshot n1-start node-1 0 0
node_snapshot n1-before-kill node-1 0 0
node_snapshot n1-after-restart node-1 none none
node_snapshot n1-end node-1 none none
node_snapshot n2-start node-2 none none
node_snapshot n2-end node-2 0 0
node_snapshot n1-before-kill-failed node-1 2 0
node_snapshot n2-end-failed node-2 1 3
node_snapshot n1-after-restart-failed node-1 0 1
node_snapshot n1-end-failed node-1 0 2
node_snapshot n1-other-domain node-1 0 0 other
lifetimes() {
    "${outcomes}" compare-lifetimes "$@" --output "${tmp_dir}/lifetimes.json"
}
clean_lifetimes=(--lifetime node-1 "${tmp_dir}/outcomes-n1-start.json" "${tmp_dir}/outcomes-n1-before-kill.json"
    --lifetime node-1 "${tmp_dir}/outcomes-n1-after-restart.json" "${tmp_dir}/outcomes-n1-end.json"
    --lifetime node-2 "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-n2-end.json")
expect_status 'counters of a killed node judged in its two lifetimes pass' 0 lifetimes "${clean_lifetimes[@]}"
jq -e '.verdict == "pass" and .negative_acknowledgements == 0 and (.lifetimes | length) == 3
       and all(.counters[]; .series_after > 0)' "${tmp_dir}/lifetimes.json" >/dev/null \
    || fail "clean lifetimes were misjudged: $(jq -c '.' "${tmp_dir}/lifetimes.json")"
# The same counters before and after the kill, compared as one window, cannot be judged.
"${outcomes}" snapshot --domain stand_in --ingestor stand_in_acked --emitter stand_in_emitter \
    --output "${tmp_dir}/outcomes-both-before.json" "${tmp_dir}/metrics-n1-before-kill-failed.txt" "${tmp_dir}/metrics-n2-start.txt"
"${outcomes}" snapshot --domain stand_in --ingestor stand_in_acked --emitter stand_in_emitter \
    --output "${tmp_dir}/outcomes-both-after.json" "${tmp_dir}/metrics-n1-after-restart.txt" "${tmp_dir}/metrics-n2-end.txt"
expect_status 'one window across the restart cannot be judged' 2 "${outcomes}" compare \
    --before "${tmp_dir}/outcomes-both-before.json" --after "${tmp_dir}/outcomes-both-after.json" \
    --output "${tmp_dir}/compare.json"
expect_status 'a rise before the kill fails' 1 lifetimes \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-start.json" "${tmp_dir}/outcomes-n1-before-kill-failed.json" \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-after-restart.json" "${tmp_dir}/outcomes-n1-end.json" \
    --lifetime node-2 "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-n2-end.json"
jq -e '.negative_acknowledgements == 2 and .emitter_failures == 0
       and .lifetimes[0].increases == [{kind: "ingestor", entity: "stand_in_acked", counter: "ack_failed",
                                        before: 0, after: 2, increase: 2}]' "${tmp_dir}/lifetimes.json" >/dev/null \
    || fail "a rise before the kill was not counted in its lifetime: $(jq -c '.' "${tmp_dir}/lifetimes.json")"
expect_status 'rises in every lifetime are summed' 1 lifetimes \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-start.json" "${tmp_dir}/outcomes-n1-before-kill-failed.json" \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-after-restart-failed.json" "${tmp_dir}/outcomes-n1-end-failed.json" \
    --lifetime node-2 "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-n2-end-failed.json"
jq -e '.negative_acknowledgements == 3 and .emitter_failures == 4' "${tmp_dir}/lifetimes.json" >/dev/null \
    || fail "the rises of every lifetime were not summed: $(jq -c '{negative_acknowledgements, emitter_failures}' "${tmp_dir}/lifetimes.json")"
expect_status 'a counter that went back within a lifetime cannot be judged' 2 lifetimes \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-before-kill-failed.json" "${tmp_dir}/outcomes-n1-end.json" \
    --lifetime node-2 "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-n2-end.json"
grep -Fq 'went back from 2 to 0 on node-1 within its lifetime 1' "${tmp_dir}/status.out" \
    || fail "the counter that went back was not named: $(cat "${tmp_dir}/status.out")"
expect_status 'counters no node holds at the end cannot be judged' 2 lifetimes \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-after-restart.json" "${tmp_dir}/outcomes-n1-end.json"
expect_status 'lifetimes of another domain cannot be judged' 2 lifetimes "${clean_lifetimes[@]}" \
    --lifetime node-3 "${tmp_dir}/outcomes-n1-other-domain.json" "${tmp_dir}/outcomes-n1-other-domain.json"
expect_status 'a lifetime of something other than a snapshot cannot be judged' 2 lifetimes \
    --lifetime node-1 "${tmp_dir}/metrics-n1-start.txt" "${tmp_dir}/outcomes-n1-end.json"
expect_status 'a lifetime needs its node and both snapshots' 2 "${outcomes}" compare-lifetimes \
    --lifetime node-1 "${tmp_dir}/outcomes-n1-start.json" --output "${tmp_dir}/lifetimes.json"

# Through the strict verdict: the lifetimes stand in for a before and an after snapshot.
jq -c '.event_id |= sub("^run-"; "life-")' "${tmp_dir}/accepted-acked.ndjson" >"${tmp_dir}/life-acked.ndjson"
life_verdict() {
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/life-acked.ndjson" --result "${tmp_dir}/life.json" \
        --source "acked=${tmp_dir}/life-acked.ndjson" "$@"
}
life_args() {
    local before_kill="$1" end="$2"
    printf '%s\n' --negative-outcome-lifetime node-1 "${tmp_dir}/outcomes-n1-start.json" "${tmp_dir}/outcomes-${before_kill}.json" \
        --negative-outcome-lifetime node-1 "${tmp_dir}/outcomes-n1-after-restart.json" "${tmp_dir}/outcomes-n1-end.json" \
        --negative-outcome-lifetime node-2 "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-${end}.json"
}
mapfile -t clean_life < <(life_args n1-before-kill n2-end)
expect_status 'the strict verdict passes over clean lifetimes' 0 life_verdict "${clean_life[@]}"
mapfile -t failed_life < <(life_args n1-before-kill-failed n2-end-failed)
expect_status 'the strict verdict fails over rising lifetimes' 1 life_verdict "${failed_life[@]}"
jq -e '[.symptoms[].name] == ["negative-acknowledgements", "emitter-failures"]
       and .symptoms[0].count == 3 and .symptoms[1].count == 3' "${tmp_dir}/life.json" >/dev/null \
    || fail "the lifetimes' rises were not named: $(jq -c '.symptoms' "${tmp_dir}/life.json")"
expect_status 'one window and lifetimes together are refused' 2 life_verdict "${clean_life[@]}" \
    --negative-outcomes "${tmp_dir}/outcomes-n2-start.json" "${tmp_dir}/outcomes-n2-end.json"

# --- Observer gaps a declared kill explains ------------------------------------------------------

# The observers attached at 100 and 110 and the window runs from 200 to 900. nervix-1 was killed at
# 400 and its new observer attached at 600.
for host in nervix-1 nervix-2; do
    {
        printf '100 created subscription '"'"'events_1'"'"' in domain '"'"'chaos_observer'"'"'\n'
        printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n'
    } >"${tmp_dir}/killed-${host}.log"
done
{
    printf '410 [events] notice: server notices could not resume yet: the session ended; the client keeps trying\n'
    printf '420 Error: failed to connect to http://nervix-1:47391\n'
    printf '421 observer: the notice follow ended\n'
    printf '590 created subscription '"'"'events_1'"'"' in domain '"'"'chaos_observer'"'"'\n'
    printf '600 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n'
} >>"${tmp_dir}/killed-nervix-1.log"
printf '{"start_ns": 200, "end_ns": 900}\n' >"${tmp_dir}/killed-window.json"
gap_verdict() {
    local prefix="$1"
    shift
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/gaps.json" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        --events-window "${tmp_dir}/killed-window.json" --events "${tmp_dir}/${prefix}-nervix-1.log" \
        --events "${tmp_dir}/${prefix}-nervix-2.log" "$@"
}
expect_status 'a gap of a killed node without its declared kill cannot be judged' 2 gap_verdict killed
expect_status 'a gap inside the declared kill of its own node is explained' 0 gap_verdict killed \
    --declared-kill nervix-1 400 600
jq -e '.error_events.complete and .error_events.explained_gaps == 2 and .error_events.count == 0
       and .error_events.declared_kills == [{host: "nervix-1", start_ns: 400, end_ns: 600}]' "${tmp_dir}/gaps.json" >/dev/null \
    || fail "the declared kill did not explain its gaps: $(jq -c '.error_events' "${tmp_dir}/gaps.json")"
expect_status 'a declared kill of another node explains nothing' 2 gap_verdict killed --declared-kill nervix-2 400 600
expect_status 'a declared kill that ended before the gap explains nothing' 2 gap_verdict killed \
    --declared-kill nervix-1 400 415
cp "${tmp_dir}/killed-nervix-1.log" "${tmp_dir}/survivor-nervix-1.log"
cp "${tmp_dir}/killed-nervix-2.log" "${tmp_dir}/survivor-nervix-2.log"
printf '500 observer: the notice follow ended\n' >>"${tmp_dir}/survivor-nervix-2.log"
expect_status 'a gap of a node no kill held down stays unjudged' 2 gap_verdict survivor --declared-kill nervix-1 400 600
cp "${tmp_dir}/killed-nervix-1.log" "${tmp_dir}/noisy-nervix-1.log"
cp "${tmp_dir}/killed-nervix-2.log" "${tmp_dir}/noisy-nervix-2.log"
printf '450 [events] runtime ERROR: relay '"'"'chaos_move_unique'"'"' in domain '"'"'chaos_move'"'"' lost its clock\n' \
    >>"${tmp_dir}/noisy-nervix-2.log"
expect_status 'an error event inside a declared kill still counts' 1 gap_verdict noisy --declared-kill nervix-1 400 600
jq -e '[.symptoms[].name] == ["error-events"] and .error_events.count == 1' "${tmp_dir}/gaps.json" >/dev/null \
    || fail "the error event inside the kill was not named: $(jq -c '.symptoms' "${tmp_dir}/gaps.json")"
# A notice named by its control-plane prefix is expected; the same words in a runtime notice are not.
printf '460 [events] control plane ERROR: stand-in notice of a leader loss\n' >>"${tmp_dir}/noisy-nervix-1.log"
printf '470 [events] runtime ERROR: stand-in notice of a leader loss\n' >>"${tmp_dir}/noisy-nervix-1.log"
expect_status 'a named control-plane notice is expected and a runtime one still counts' 1 gap_verdict noisy \
    --declared-kill nervix-1 400 600 --expected-error-event '[events] control plane ERROR: stand-in notice of a leader loss'
jq -e '.error_events.expected_count == 1 and .error_events.count == 2
       and (.error_events.distinct | all(startswith("[events] runtime ERROR: ")))' "${tmp_dir}/gaps.json" >/dev/null \
    || fail "the named control-plane notice was not kept apart from runtime ones: $(jq -c '.error_events' "${tmp_dir}/gaps.json")"
expect_status 'a declared kill that ends before it starts cannot be judged' 2 gap_verdict killed \
    --declared-kill nervix-1 600 400
expect_status 'a declared kill needs an events window' 2 "${chaos_dir}/verify-strict-delivery.sh" \
    --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/gaps.json" \
    --source "acked=${tmp_dir}/accepted-acked.ndjson" --declared-kill nervix-1 400 600

# --- The restart of a killed node's observer -----------------------------------------------------

# Stand-ins for Docker and Compose: each observer container's transcript is a file, which docker logs
# prints, docker rm removes and compose run starts anew.
observer_logs="${tmp_dir}/observers"
mkdir -p "${observer_logs}"
project_name=stand-in
run_bounded() { shift; "$@"; }
docker() {
    case "$1" in
        kill) printf 'killed %s\n' "${@: -1}" >>"${observer_logs}/actions.txt" ;;
        logs) cat "${observer_logs}/${@: -1}.log" ;;
        rm) printf 'removed %s\n' "${@: -1}" >>"${observer_logs}/actions.txt"; rm -f "${observer_logs}/${@: -1}.log" ;;
        stop) ;;
        *) return 1 ;;
    esac
}
compose() {
    local name="" argument
    local arguments=("$@")
    local index
    for index in "${!arguments[@]}"; do
        argument="${arguments[index]}"
        if [[ "${argument}" == --name ]]; then
            name="${arguments[index + 1]}"
        fi
    done
    printf '700 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n' \
        >"${observer_logs}/${name}.log"
    printf 'started %s\n' "${name}" >>"${observer_logs}/actions.txt"
}
wait_for() { local seconds="$2"; shift 2; [[ "${seconds}" -gt 0 ]] && "$@"; }
observer_case="${tmp_dir}/observer-case"
mkdir -p "${observer_case}"
for host in nervix-1 nervix-2 nervix-3; do
    printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n' \
        >"${observer_logs}/stand-in-events-${host}.log"
done
printf '421 observer: the notice follow ended\n' >>"${observer_logs}/stand-in-events-nervix-1.log"
printf '{"start_ns": 200}\n' >"${observer_case}/events-window.json"
events_observer_restart "${observer_case}" nervix-1 400 || fail 'the observer of a killed node was not restarted'
jq -e -s '. == [{host: "nervix-1", start_ns: 400, end_ns: 700, segment: "events-nervix-1.segment-1.log"}]' \
    "${observer_case}/events-kills.ndjson" >/dev/null \
    || fail "the restart did not declare the kill from its moment until the new observer attached: $(cat "${observer_case}/events-kills.ndjson")"
grep -Fxq '421 observer: the notice follow ended' "${observer_case}/events-nervix-1.segment-1.log" \
    || fail 'the replaced observer did not keep its transcript as a segment'
[[ "$(cat "${observer_logs}/actions.txt")" == $'killed stand-in-events-nervix-1\nremoved stand-in-events-nervix-1\nstarted stand-in-events-nervix-1' ]] \
    || fail "the restart did not end the old observer before reading it and starting a new one: $(cat "${observer_logs}/actions.txt")"
expect_status 'a restart needs the moment of the kill' 1 events_observer_restart "${observer_case}" nervix-2 soon
events_observer_collect "${observer_case}" || fail 'the transcripts could not be collected'
[[ "$(cut -d ' ' -f 1 "${observer_case}/events-nervix-1.log" | paste -sd ' ' -)" == '110 421 700' ]] \
    || fail "the killed node's transcript did not keep its segment before its new observer: $(cat "${observer_case}/events-nervix-1.log")"
[[ "$(cat "${observer_case}/events-nervix-2.log")" == "$(cat "${observer_logs}/stand-in-events-nervix-2.log")" ]] \
    || fail 'a node without a restart did not keep its one transcript'
jq -e '.end_ns > .start_ns' "${observer_case}/events-window.json" >/dev/null || fail 'the window was not closed'

printf 'relocate-leader-loss self-test passed\n'
