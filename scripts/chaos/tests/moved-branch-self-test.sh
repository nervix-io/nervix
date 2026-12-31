#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-branch scenario: its option checks, its record generator, the deployment of
# its claimant-loss form, the moves it waits for before the crash and after it, the node it puts the
# former partitions on and the placement it requires, the node it loses and the one that goes on, when
# a crash still comes in time, the losses it reads from the nodes' counters, the results it expects
# from the accepted records, the readings it names as lost, the partitions it names as having brought
# a branch back, and its strict verdict over synthetic ledgers. Every check runs without a container
# or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-branch self-test failed: %s\n' "$*" >&2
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

grep -Fq 'moved-branch' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits moved-branch'
expect_setup_rejection 'the fault names the nodes the crash kills' \
    '--fault for moved-branch must be cluster-restart, holder-crash, claimant-loss or row-claimant-loss, not owner-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --fault owner-crash
expect_setup_rejection 'a moved-branch run always crashes nodes' \
    '--fault for moved-branch must be cluster-restart, holder-crash, claimant-loss or row-claimant-loss, not none' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --fault none
expect_setup_rejection 'one node cannot keep the former and the new partitions apart' \
    'holder-crash requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --nodes 1 --fault holder-crash
expect_setup_rejection 'one node has no replica that could go on' \
    'claimant-loss requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --nodes 1 --fault claimant-loss
expect_setup_rejection 'one node has no replica that could keep a row' \
    'row-claimant-loss requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --nodes 1 --fault row-claimant-loss
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-branch names no symptom returning-row-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture \
    --expect-failure readings-lost,branches-returned,returning-row-lost

# --- The record generator ------------------------------------------------------------------------

for step in first move primer touch completion; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-moved-branch.jq" \
        >"${tmp_dir}/${step}.ndjson"
done
jq -e -s 'map([.branch_name, .sequence]) == [["beta", 1], ["gamma", 1], ["delta", 1], ["alpha", 1], ["acme", 1]]' \
    "${tmp_dir}/first.ndjson" >/dev/null || fail 'the first step does not start every branch'
jq -e -s 'map([.branch_name, .sequence]) == [["beta", 2], ["gamma", 2], ["delta", 2]]' \
    "${tmp_dir}/move.ndjson" >/dev/null || fail 'the move step does not leave alpha and acme silent'
jq -e -s 'map([.branch_name, .sequence, .kind]) == [["beta", 2, "touch"], ["gamma", 2, "touch"]]' \
    "${tmp_dir}/primer.ndjson" >/dev/null || fail 'the primer step does not touch beta and gamma alone'
jq -e -s 'map([.branch_name, .sequence, .kind]) == [["delta", 2, "touch"]]' \
    "${tmp_dir}/touch.ndjson" >/dev/null || fail 'the touch step does not touch delta alone'
jq -e -s '
    map([.branch_name, .sequence])[:7]
        == [["beta", 3], ["gamma", 3], ["delta", 3], ["alpha", 2], ["acme", 2], ["beta", 4], ["gamma", 4]]
    and (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {acme: [2, 3], alpha: [2, 3], beta: [3, 4, 5], delta: [3, 4, 5], gamma: [3, 4, 5]}
' "${tmp_dir}/completion.ndjson" >/dev/null || fail 'the completion step does not continue every branch in turn'
cat "${tmp_dir}"/{first,move,completion}.ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 21 and all(.value == .sequence and .kind == "reading")
    and .[0].event_id == "run-moved-beta-1"' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two records share an event id, a value is not its sequence, or a record is no reading'
cat "${tmp_dir}"/{first,primer,touch,completion}.ndjson >"${tmp_dir}/touched.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 21
    and (map(select(.kind != "reading") | .event_id))
        == ["run-moved-beta-2", "run-moved-gamma-2", "run-moved-delta-2"]' "${tmp_dir}/touched.ndjson" >/dev/null \
    || fail 'a claimant-loss run does not send a touch in place of each reading of the move step'
cat "${tmp_dir}"/{first,completion}.ndjson >"${tmp_dir}/unmoved.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 18 and all(.kind == "reading")' \
    "${tmp_dir}/unmoved.ndjson" >/dev/null \
    || fail 'a row-claimant-loss run does not send the readings of the first and the last step alone'

# --- The deployment of a claimant-loss run -------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" \
    CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.claimant-loss.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the claimant-loss overlay does not render'
# Prints how often, in minutes, the nodes other than HOLDER tell their replicas of new branches, when
# all of them do it at one pace and HOLDER keeps the default.
deployed_offer_minutes() {
    local holder="$1"
    jq -er --arg holder "${holder}" '
        [.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment] as $nodes
        | select(($nodes | length) == 3 and all($nodes[]; has("NERVIX_NODE_ID")))
        | ($nodes | map(select(.NERVIX_NODE_ID == $holder))) as $kept
        | select(($kept | length) == 1
            and ($kept[0] | has("NERVIX_RUNTIME_STATE_PUBLICATION_INTERVAL") | not))
        | [$nodes[] | select(.NERVIX_NODE_ID != $holder) | .NERVIX_RUNTIME_STATE_PUBLICATION_INTERVAL]
        | unique | select(length == 1) | .[0] | capture("^(?<minutes>[0-9]+)m$") | .minutes
    ' "${tmp_dir}/deployment.json"
}

# --- The moves -----------------------------------------------------------------------------------

# Every partition once the branches of the move step and every row moved, as a holder-crash run whose
# holder is node-3 places them: by entity and partition, its owner and its counts.
jq -n '
    def counts($held; $claimed): "held=\($held) claiming=0 waiting=0 claimed=\($claimed)";
    [["window_processor moved_window", {"2": 1}, {"4": 1, "7": 2}],
     ["relay moved_input", {}, {"4": 1, "6": 1, "7": 2}]]
    | map(. as [$entity, $held, $claimed] | range(0; 8) as $partition
          | {key: "\($entity) partition \($partition)",
             value: {owner: (if $partition < 4 then "node-3" elif $partition % 2 == 0 then "node-1" else "node-2" end),
                     counts: counts($held["\($partition)"] // 0; $claimed["\($partition)"] // 0)}})
    | from_entries' >"${tmp_dir}/moved.json"

(
    # The rules read one answer, which the test writes in place of the CLI's.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=moved-branch
    fault=holder-crash
    # shellcheck source=../moved-branch-scenario.sh
    source "${chaos_dir}/moved-branch-scenario.sh"
    case_dir="${tmp_dir}/case"
    mkdir -p "${case_dir}/placement"
    description="${tmp_dir}/description.txt"
    run_cli() {
        [[ "$1" == chaos_moved && "$2" == 'DESCRIBE PARAMETRIZER by_moved_key;' && -n "$3" ]] || return 1
        cat "${description}"
    }
    epoch_ms() {
        printf '1\n'
    }
    # Writes the description of the open change, with the unit lines the jq filter EDIT makes of the
    # settled ones.
    describe_moves() {
        local edit="${1:-.}"
        printf '%s\n' 'parametrizer: by_moved_key' 'partitions: 8' 'partition epoch: 2' \
            'previous partitions: 4' >"${description}"
        jq -r "${edit} | to_entries[] | \"\\(.key): owner=\\(.value.owner) \\(.value.counts)\"" \
            "${tmp_dir}/moved.json" >>"${description}"
    }
    # Describes the open change with COUNTS in place of those of UNIT.
    describe_unit() {
        describe_moves ".[\"$1\"].counts = \"$2\""
    }
    taken_over() {
        moved_branch_taken_over "${case_dir}/before-crash" "$@"
    }

    describe_moves
    taken_over windows || fail 'the settled moves of the windows are not taken as such'
    taken_over rows || fail 'the settled moves of the rows are not taken as such'
    taken_over windows rows || fail 'the settled moves are not taken as such'
    taken_over claimed-rows || fail 'rows that settled in their new partitions are not taken as such'
    taken_over readings && fail 'a part the graph does not have passes for one that moved'
    describe_unit 'window_processor moved_window partition 7' 'held=0 claiming=0 waiting=0 claimed=1'
    taken_over windows && fail 'one branch of two in partition 7 passes for both'
    describe_unit 'window_processor moved_window partition 4' 'held=0 claiming=0 waiting=1 claimed=1'
    taken_over windows && fail 'a reading that still waits for its branch passes for a settled move'
    describe_unit 'window_processor moved_window partition 3' 'held=1 claiming=0 waiting=0 claimed=0'
    taken_over windows rows && fail 'a former partition that still holds a branch passes for one that gave it up'
    taken_over rows || fail 'a window that did not move yet holds up the rows'
    describe_unit 'window_processor moved_window partition 2' 'held=0 claiming=0 waiting=0 claimed=0'
    taken_over windows && fail 'alpha may move before the crash'
    describe_unit 'window_processor moved_window partition 0' 'unavailable (not_ready)'
    taken_over windows && fail 'a partition that did not answer passes for one that gave its branch up'
    describe_unit 'relay moved_input partition 2' 'held=1 claiming=0 waiting=0 claimed=0'
    taken_over windows rows && fail 'a former partition that still holds a row passes for one that gave it up'
    taken_over windows || fail 'a row that did not move yet holds up the windows'
    taken_over claimed-rows || fail 'a row that a former partition still has too passes for one that did not move'
    describe_unit 'relay moved_input partition 7' 'held=0 claiming=1 waiting=0 claimed=1'
    taken_over claimed-rows && fail 'a row that is still on its way passes for one that moved'
    describe_unit 'relay moved_input partition 6' 'held=0 claiming=0 waiting=0 claimed=0'
    taken_over claimed-rows && fail 'a row that no new partition has passes for one that moved'
    describe_moves
    sed -i '/^previous partitions/d' "${description}"
    taken_over windows && fail 'a change that finished passes for an open one'

    # What the partitions hold right before the crash, and at any time after it.
    describe_moves
    taken_over windows rows || fail 'the settled moves are no longer taken as such'
    moved_branch_note_holdings "${case_dir}" before-crash "${case_dir}/before-crash"
    answer() {
        moved_branch_partitions_answer "${case_dir}" "${case_dir}/after-crash"
    }
    describe_unit 'relay moved_input partition 0' 'unavailable (not_ready)'
    answer && fail 'a partition that does not answer yet passes for one that does'
    describe_unit 'window_processor moved_window partition 3' 'held=2 claiming=0 waiting=0 claimed=0'
    answer || fail 'every partition answered, and the run still waits'
    jq -e -s '
        map(.moment) == ["before-crash", "after-crash", "after-crash"]
        and (map(.units | length) | unique) == [16]
        and (.[2].units | map(select(.held == 2)) | map([.name, .unit])) == [["moved_window", 3]]
    ' "${case_dir}/holdings.ndjson" >/dev/null || fail 'the ledger does not hold every description'

    finished() {
        moved_branch_change_finished "${case_dir}" "${case_dir}/change-finished"
    }
    describe_moves
    finished && fail 'a change with previous partitions passes for a finished one'
    printf '%s\n' 'partitions: 8' 'partition epoch: 2' >"${description}"
    finished || fail 'a parametrizer without previous partitions still changes'
    printf '%s\n' 'partitions: 4' 'partition epoch: 1' >"${description}"
    finished && fail 'a change that never began passes for a finished one'

    # The placement of a run that keeps the former and the new partitions apart.
    wait_for() {
        shift 2
        "$@"
    }
    cluster_settled() {
        printf '%s\n' "${leader}" >"$1/leader.txt"
    }
    for fault in claimant-loss row-claimant-loss; do
        for leader in node-1 node-3; do
            moved_branch_choose_holder "${case_dir}"
            [[ "${moved_branch_holder}" == node-1 && "${moved_branch_other_nodes[*]}" == 'node-2 node-3' ]] \
                || fail "a ${fault} run could empty the volume of node-1 while ${leader} leads"
        done
    done
    fault=holder-crash
    leader=node-3
    moved_branch_choose_holder "${case_dir}"
    [[ "${moved_branch_holder}" == node-2 && "${moved_branch_other_nodes[*]}" == 'node-3 node-1' ]] \
        || fail 'the leader holds the former partitions'
    leader=node-1
    moved_branch_choose_holder "${case_dir}"
    [[ "${moved_branch_holder}" == node-3 && "${moved_branch_other_nodes[*]}" == 'node-2 node-1' ]] \
        || fail 'the former partitions are not on the first follower'
    apart() {
        partition_moves_describe "${case_dir}/apart" || fail 'the description could not be read'
        moved_branch_partitions_apart "${case_dir}/apart.json"
    }
    describe_moves
    apart || fail 'the former partitions on node-3 and the new ones elsewhere are not taken as such'
    describe_moves '.["relay moved_input partition 1"].owner = "node-1"'
    apart && fail 'a former partition outside the holder passes'
    describe_moves '.["window_processor moved_window partition 5"].owner = "node-3"'
    apart && fail 'a new partition on the holder passes'
    printf '%s\n' 'partitions: 8' 'partition epoch: 2' >"${description}"
    apart && fail 'a description without units passes for a placement'

    # A holder-crash run changes the interval at 10:00:00.250 and must kill the holder within two of
    # them, before 10:04:00.250.
    phase() { :; }
    killed_at=''
    node_fault_kill() {
        [[ "$2" == nervix-3 ]] || return 1
        jq -n --arg at "${killed_at}" '[{State: {FinishedAt: $at}}]' >"$1/killed-$2.json"
    }
    node_fault_check_events() { :; }
    changed_ms="$(jq -n '"2026-12-23T10:00:00Z" | fromdate * 1000 + 250')"
    moved_branch_interval_set_ms="${changed_ms}"
    in_time() {
        killed_at="$1"
        (
            recovery_fail() {
                printf '%s\n' "$1" >"${case_dir}/refused.txt"
                return 1
            }
            moved_branch_crash "${case_dir}"
        ) 2>/dev/null
    }
    in_time '2026-12-23T10:04:00.249999999Z' || fail 'a crash before the next save counts as late'
    jq -e --argjson changed_ms "${changed_ms}" \
        '.deadline_ms - $changed_ms == 240000 and .deadline_ms - .killed_ms == 1' \
        "${case_dir}/crash/timing.json" >/dev/null \
        || fail 'the times of the crash and of the next save are not kept'
    in_time '2026-12-23T10:04:00.25Z' && fail 'a crash at the next save counts as in time'
    [[ "$(<"${case_dir}/refused.txt")" == injection ]] || fail 'a late crash is not a failed injection'
    in_time '2026-12-23T10:04:01Z' && fail 'a crash after the next save counts as in time'
    in_time '2026-12-23T10:03:59Z' || fail 'a time without a fraction is not read'
    in_time '' && fail 'a container without an end counts as killed in time'

    cluster_status="${tmp_dir}/cluster-status.txt"
    cli_command() {
        [[ "$1" == 'SHOW CLUSTER STATUS;' && -n "$2" ]] || return 1
        cat "${cluster_status}"
    }
    status_line() {
        printf -- '- domain=%s kind=%s name=%s%s owner=%s replicas=%s\n' "$1" "$2" "$3" "$4" "$5" "${6:--}"
    }
    {
        status_line chaos_baseline relay chaos_records '' node-1
        status_line chaos_moved schema moved_key '' -
        status_line chaos_moved ingestor moved_ack ' unit=instance:0' node-3
        for partition in 0 1 2 3; do
            status_line chaos_moved window_processor moved_window " unit=partition:${partition}" node-3
        done
    } >"${cluster_status}"
    on_holder() {
        partition_moves_graph_on node-3 4 "${case_dir}/placement/installed"
    }
    on_holder || fail 'a graph on the holder is not taken as such'
    sed -i 's/unit=partition:2 owner=node-3/unit=partition:2 owner=node-1/' "${cluster_status}"
    on_holder && fail 'a partition outside the holder passes'
    sed -i '/unit=partition:2/d' "${cluster_status}"
    on_holder && fail 'a graph without one of its partitions passes'

    # The nodes of a run that loses one. Describes the changed graph with the former partitions of
    # LOST, the kind and name of the graph node whose partition the run loses, on node-1 and each new
    # one on the OWNER:REPLICA given for it, from partition 4 on. The other graph node of the two keeps
    # partition 7 on node-2, or on node-1 once node-2 took over.
    describe_new_partitions() {
        local lost="$1"
        shift
        local other='relay moved_input'
        [[ "${lost}" != "${other}" ]] || other='window_processor moved_window'
        local partition="${moved_branch_partitions}"
        local nodes
        {
            status_line chaos_baseline relay chaos_records '' node-3 node-2
            status_line chaos_moved ${other} ' unit=partition:7' "${other_owner}" node-3
            status_line chaos_moved ${lost} ' unit=partition:0' node-1
            for nodes in "$@"; do
                status_line chaos_moved ${lost} " unit=partition:${partition}" "${nodes%:*}" "${nodes#*:}"
                partition=$((partition + 1))
            done
        } >"${cluster_status}"
    }
    replicated() {
        moved_branch_replicated "${case_dir}/placement/changed"
    }
    replaced() {
        moved_branch_claimant_replaced "${case_dir}/replaced"
    }
    for fault in claimant-loss row-claimant-loss; do
        lost='window_processor moved_window'
        [[ "${fault}" != row-claimant-loss ]] || lost='relay moved_input'
        moved_branch_choose_holder "${case_dir}"
        other_owner=node-2
        describe_new_partitions "${lost}" node-2:node-3 node-3:node-2 node-2:node-3 node-3:node-2
        moved_branch_choose_claimant "${case_dir}" || fail "a graph with replicas is not taken as such for ${fault}"
        [[ "${moved_branch_claimant}" == node-3 && "${moved_branch_replica}" == node-2 ]] \
            || fail "a ${fault} run does not lose the node that took delta over in ${lost}"
        jq -e '.holder == "node-1" and .claimant == "node-3" and .replica == "node-2"' \
            "${case_dir}/placement/lost-nodes.json" >/dev/null || fail 'the parts of the nodes are not kept'
        describe_new_partitions "${lost}" node-2:node-3 node-3:- node-2:node-3 node-3:node-2
        replicated && fail "a new partition of ${lost} without a replica passes"
        describe_new_partitions "${lost}" node-2:node-3 node-3:node-2 node-2:node-3
        replicated && fail "a graph without one of the new partitions of ${lost} passes"
        other_owner=node-1
        describe_new_partitions "${lost}" node-2:node-1 node-2:node-1 node-2:node-1 node-2:node-1
        replaced || fail "partitions of ${lost} that went on where their replicas were are not taken as such"
        describe_new_partitions "${lost}" node-2:node-1 node-3:node-1 node-2:node-1 node-2:node-1
        replaced && fail "a partition of ${lost} that is still on the lost node passes"
        describe_new_partitions "${lost}" node-2:node-1 node-2:node-1 node-2:node-1 node-1:node-2
        replaced && fail "the partition of delta in ${lost} went on without its replica and passes"
    done

    # The moves of the runs that lose a node, step by step. A partition says what it holds as MOVED
    # has it, once a step made it so.
    (
        steps="${case_dir}/move-steps.txt"
        took_step() {
            printf '%s\n' "$*" >>"${steps}"
        }
        branch_saves_set_interval() { took_step interval "$2"; }
        moved_branch_change_partitions() { took_step change; }
        moved_branch_choose_claimant() { took_step claimant; }
        branch_saves_hold() { took_step hold; }
        branch_saves_send() { took_step send "$2"; }
        branch_saves_phase() { :; }
        # A failure ends a run.
        recovery_fail() {
            took_step "$1 failure"
            exit 1
        }
        # The former partitions keep their rows until the SYNC, which refused has fail.
        kept='.["relay moved_input partition 0"].counts = "held=1 claiming=0 waiting=0 claimed=0"
              | .["relay moved_input partition 2"].counts = "held=1 claiming=0 waiting=0 claimed=0"
              | .["relay moved_input partition 3"].counts = "held=2 claiming=0 waiting=0 claimed=0"'
        refused=''
        branch_saves_cli() {
            took_step "$1"
            [[ "$1" != "${refused}" ]] || return 1
            case "$1" in
                DESCRIBE*) cat "${description}" ;;
                SYNC*) describe_moves ;;
            esac
        }
        # Runs MOVE from the start, and compares the steps it took with those on the input.
        moves() {
            : >"${steps}"
            describe_moves "${kept}"
            ("$1" "${case_dir}") || took_step failed
            diff - "${steps}"
        }
        fault=claimant-loss
        moves moved_branch_move_without_readings <<'EOF' || fail 'the moves of a claimant-loss run differ'
interval 1h
change
claimant
hold
send primer
hold
send touch
hold
DESCRIBE PARAMETRIZER by_moved_key;
EOF
        fault=row-claimant-loss
        moves moved_branch_move_rows_alone <<'EOF' || fail 'the moves of a row-claimant-loss run differ'
interval 1h
change
claimant
DESCRIBE PARAMETRIZER by_moved_key;
SYNC DURABLE TO OWNER CANCEL AFTER 60s;
DESCRIBE PARAMETRIZER by_moved_key;
EOF
        refused='SYNC DURABLE TO OWNER CANCEL AFTER 60s;'
        moves moved_branch_move_rows_alone <<'EOF' || fail 'a SYNC that failed does not end the run'
interval 1h
change
claimant
DESCRIBE PARAMETRIZER by_moved_key;
SYNC DURABLE TO OWNER CANCEL AFTER 60s;
product failure
failed
EOF
        exit 0
    ) || exit 1

    # The steps while the node is lost, when it died before its partitions could tell their replicas
    # of another branch: ten minutes after 10:00:00.250.
    fault=claimant-loss
    moved_branch_choose_holder "${case_dir}"
    [[ "$((moved_branch_offer_interval_ms / 60000))" == "$(deployed_offer_minutes "${moved_branch_holder}")" ]] \
        || fail 'the new partitions tell their replicas of new branches in another interval than the run counts on, or the former ones do not keep the default'
    moved_branch_dir="${case_dir}"
    moved_branch_offered_ms="${changed_ms}"
    mkdir -p "${case_dir}/loss"
    took_step() {
        printf '%s\n' "$*" >>"${case_dir}/steps.txt"
    }
    node_fault_empty_volume() { took_step empty "$2"; }
    moved_branch_claimant_replaced() { took_step replaced; }
    moved_branch_await_partitions() { took_step answered; }
    moved_branch_shows_every_row() {
        took_step rows
        "${rows_answered}" && printf '[]\n' >"$1/lost-rows.json"
    }
    branch_saves_observe() { :; }
    branch_saves_complete() { took_step completed; }
    cli_command() { took_step "$1"; }
    lost_at() {
        : >"${case_dir}/steps.txt"
        jq -n --arg at "$1" '[{State: {FinishedAt: $at}}]' >"${case_dir}/loss/killed-nervix-3.json"
        (
            # A failure ends a run.
            recovery_fail() {
                took_step "$1 failure"
                exit 1
            }
            moved_branch_while_lost
        )
    }
    lost_at '2026-12-23T10:10:00.249Z' || fail 'a loss before the next offer counts as late'
    diff - "${case_dir}/steps.txt" <<'EOF' || fail 'the steps while the node is lost differ'
empty nervix-3
replaced
answered
completed
DROP NODE node-3;
EOF
    lost_at '2026-12-23T10:10:00.25Z' && fail 'a loss after the next offer counts as in time'
    diff - "${case_dir}/steps.txt" <<'EOF' || fail 'a late loss is not refused first'
injection failure
EOF
    # A row-claimant-loss run counts on the interval after which a replica saves by itself, and it
    # reads the rows before any branch sends another record.
    fault=row-claimant-loss
    [[ "${branch_saves_raised_interval}" == "$((moved_branch_raised_interval_ms / 3600000))h" ]] \
        || fail 'a replica saves its rows in another interval than the run counts on'
    moved_branch_offered_ms=''
    moved_branch_changed_ms="${changed_ms}"
    rows_answered=true
    lost_at '2026-12-23T11:00:00.249Z' || fail 'a loss before the replicas save counts as late'
    diff - "${case_dir}/steps.txt" <<'EOF' || fail 'the steps while the node with the rows is lost differ'
empty nervix-3
replaced
answered
rows
completed
DROP NODE node-3;
EOF
    rows_answered=false
    rm "${case_dir}/lost-rows.json"
    lost_at '2026-12-23T11:00:00.249Z' && fail 'a relay that never answered for its rows passes'
    diff - "${case_dir}/steps.txt" <<'EOF' || fail 'a relay that never answered for its rows does not end the run'
empty nervix-3
replaced
answered
rows
product failure
EOF
    lost_at '2026-12-23T11:00:00.25Z' && fail 'a loss after the replicas saved counts as in time'
    diff - "${case_dir}/steps.txt" <<'EOF' || fail 'a loss after the replicas saved is not refused first'
injection failure
EOF

    run_cli() {
        return 1
    }
    finished && fail 'a refused description passes for a finished change'

    # The nodes' counters of the losses their judges recorded, by node, in place of the scrapes.
    node_hosts=(nervix-1 nervix-2 nervix-3)
    declare -A loss_counts=()
    capture_all_metrics() {
        mkdir -p "$1"
        local node
        for node in 1 2 3; do
            {
                printf 'nervix_control_plane_node_loss_proposals_total{outcome="applied",ruling="withdraw"} 4\n'
                printf 'nervix_control_plane_node_loss_proposals_total{outcome="refused",ruling="record"} 5\n'
                [[ -z "${loss_counts[${node}]}" ]] \
                    || printf 'nervix_control_plane_node_loss_proposals_total{outcome="applied",ruling="record"} %s\n' \
                        "${loss_counts[${node}]}"
            } >"$1/metrics-nervix-${node}.txt"
        done
    }
    losses() {
        mkdir -p "${tmp_dir}/losses"
        moved_branch_read_losses "${tmp_dir}/losses" 2>"${tmp_dir}/losses.stderr" \
            && jq -r '.recorded' "${tmp_dir}/losses/losses.json"
    }
    loss_counts=([1]=0 [2]=0 [3]=0)
    [[ "$(losses)" == 0 ]] || fail 'withdrawn verdicts or refused proposals count as recorded losses'
    loss_counts=([1]=1 [2]=0 [3]=2)
    [[ "$(losses)" == 3 ]] || fail 'the losses the nodes recorded are not added up'
    for fault in cluster-restart holder-crash; do
        losses >/dev/null && jq -e '.meant == 0' "${tmp_dir}/losses/losses.json" >/dev/null \
            || fail "a ${fault} run means to lose a node for good"
    done
    for fault in claimant-loss row-claimant-loss; do
        losses >/dev/null && jq -e '.recorded == 3 and .meant == 1' "${tmp_dir}/losses/losses.json" >/dev/null \
            || fail "a ${fault} run does not tell the node it lost for good from others"
    done
    loss_counts=([1]=0 [2]='' [3]=0)
    losses && fail 'a node that reports no loss counter passes for one that recorded none'
    grep -Fq 'nervix-2 does not report how many runs it recorded lost' "${tmp_dir}/losses.stderr" \
        || fail 'the node that reports no loss counter is not named'
    exit 0
) || exit 1

# --- The rows after the loss ---------------------------------------------------------------------

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}/rows"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=moved-branch
    # shellcheck source=../moved-branch-scenario.sh
    source "${chaos_dir}/moved-branch-scenario.sh"
    case_dir="${artifact_dir}/moved-branch"
    mkdir -p "${case_dir}" "${artifact_dir}/fixtures"
    cp "${tmp_dir}/first.ndjson" "${artifact_dir}/fixtures/moved-branch-first.ndjson"
    run_cli() {
        [[ "$1" == chaos_moved && -n "$3" \
            && "$2" == 'SHOW RELAY moved_input MATERIALIZED STATE record LIMIT 100 FORMAT JSON;' ]] || return 1
        cat "${case_dir}/answer.json"
    }
    # Whether the relay shows every row, when it answers with those that the jq filter EDIT makes of
    # the rows of a run without a defect: the first reading of every branch, in its new partition.
    shows() {
        jq -s '{beta: 4, gamma: 7, delta: 7, alpha: 6, acme: 1} as $partitions
            | map({partition: $partitions[.branch_name], record: .})' "${tmp_dir}/first.ndjson" \
            | jq "$1" >"${case_dir}/rows.json"
        jq -n --argjson rows "$(<"${case_dir}/rows.json")" --arg domain chaos_moved --arg relay moved_input \
            -f "${chaos_dir}/tests/shown-rows-fixture.jq" >"${case_dir}/answer.json"
        moved_branch_shows_every_row "${case_dir}"
    }
    lost_rows() {
        jq -c . "${case_dir}/lost-rows.json"
    }
    shows . || fail 'a relay with the row of every branch is not taken as such'
    [[ "$(lost_rows)" == '[]' ]] || fail 'a relay with every row lost one'
    shows 'map(select(.partition != 7))' && fail 'a relay without the rows of a partition passes'
    [[ "$(lost_rows)" == '[{"branch":"gamma"},{"branch":"delta"}]' ]] || fail 'the lost rows are not named'
    shows '[]' && fail 'a relay without a row passes'
    jq -e 'length == 5' "${case_dir}/lost-rows.json" >/dev/null || fail 'a relay without a row lost less than all'
    shows '(.[] | select(.record.branch_name == "alpha")).record.sequence = 2' \
        && fail 'a row that is not the reading its branch sent passes'
    [[ "$(lost_rows)" == '[{"branch":"alpha"}]' ]] || fail 'a changed row is not named'
    shows 'map(if .record.branch_name == "beta" then .partition = 0 else . end)' \
        || fail 'a row that lies in its former partition again counts as lost'
    # A read without an answer says nothing about the rows, those of the read before it included.
    printf '{"outcome": "rejected", "rejection": "not_ready", "entity": {}}\n' >"${case_dir}/answer.json"
    moved_branch_shows_every_row "${case_dir}" && fail 'a refused read passes for the row of every branch'
    [[ ! -e "${case_dir}/lost-rows.json" ]] || fail 'a refused read says which rows are lost'
    printf 'no document\n' >"${case_dir}/answer.json"
    moved_branch_shows_every_row "${case_dir}" 2>/dev/null && fail 'an answer that cannot be read passes'
    [[ ! -e "${case_dir}/lost-rows.json" ]] || fail 'an answer that cannot be read says which rows are lost'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    map({branch_name, sequence, samples, total, readings: (.readings | length)})
    == [("acme", "alpha", "beta", "delta", "gamma")
        | {branch_name: ., sequence: 3, samples: 3, total: 6, readings: 3}]
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not the first three readings of every branch'
results <"${tmp_dir}/touched.ndjson" >"${tmp_dir}/touched-expected.ndjson"
jq -e -s '
    map([.branch_name, .sequence, .total])
    == [["acme", 3, 6], ["alpha", 3, 6], ["beta", 4, 8], ["delta", 4, 8], ["gamma", 4, 8]]
' "${tmp_dir}/touched-expected.ndjson" >/dev/null || fail 'a touch gives its window a row'
results <"${tmp_dir}/unmoved.ndjson" >"${tmp_dir}/unmoved-expected.ndjson"
jq -e -s '
    map([.branch_name, .sequence, .total])
    == [["acme", 3, 6], ["alpha", 3, 6], ["beta", 4, 8], ["delta", 4, 8], ["gamma", 4, 8]]
' "${tmp_dir}/unmoved-expected.ndjson" >/dev/null \
    || fail 'a row-claimant-loss run does not complete the window of every branch after the loss'

# --- The verdict ---------------------------------------------------------------------------------

# Prints the holdings ledger that the jq filter EDIT makes of a run without a defect: partition 2 of
# the window holds alpha before the crash and after it, until alpha moves, and two partitions of the
# window do not answer at first.
holdings() {
    local edit="${1:-.}"
    jq -nc '
        def units($window):
            [("window_processor moved_window", "relay moved_input") as $entity | range(0; 8) as $partition
             | ($entity / " ") as [$kind, $name]
             | {kind: $kind, name: $name, unit: $partition,
                held: (if $name == "moved_window" then $window["\($partition)"] // 0 else 0 end)}];
        def silent: if .name == "moved_window" and .unit < 2
                    then del(.held) + {unavailable: "unavailable (not_ready)"} else . end;
        [{moment: "before-crash", units: units({"2": 1})},
         {moment: "after-crash", units: (units({"2": 1}) | map(silent))},
         {moment: "after-crash", units: units({"2": 1})},
         {moment: "after-crash", units: units({})}]
        | '"${edit}"' | .[]'
}
holdings >"${tmp_dir}/kept.ndjson"

# The verdict over the OBSERVED results, after a change that FINISHED or not, with the partitions'
# HOLDINGS, by default those of a run without a defect, and with a node recorded lost LOSSES times, of
# which the run MEANT some itself, neither unless named. The records are those of a run that sends
# readings alone, unless ACCEPTED and EXPECTED name others, and no row is lost unless LOST_ROWS names
# its branch.
verdict() {
    local observed="$1"
    local finished="$2"
    local held="${3:-${tmp_dir}/kept.ndjson}"
    local losses="${4:-0}"
    local meant="${5:-0}"
    local accepted="${6:-${tmp_dir}/accepted.ndjson}"
    local expected="${7:-${tmp_dir}/expected.ndjson}"
    local lost_rows="${8:-[]}"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${expected}" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${accepted}" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${tmp_dir}/change.json"
    jq -n --argjson recorded "${losses}" --argjson meant "${meant}" '{recorded: $recorded, meant: $meant}' \
        >"${tmp_dir}/losses.json"
    jq -n --slurpfile totals "${tmp_dir}/ledger.json" --slurpfile lost "${tmp_dir}/lost.json" \
        --slurpfile holdings "${held}" --slurpfile change "${tmp_dir}/change.json" \
        --slurpfile losses "${tmp_dir}/losses.json" --argjson lost_rows "[${lost_rows}]" \
        -f "${chaos_dir}/verify-moved-branch.jq"
}

verdict "${tmp_dir}/expected.ndjson" true | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledger did not pass'

# New partitions that asked the former ones for the windows again went on without the readings they
# had added.
jq -c 'select(.event_id | test("^run-moved-(beta|gamma|delta)-2$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/claimed-again.ndjson"
verdict "${tmp_dir}/claimed-again.ndjson" true | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-moved-beta-2", "run-moved-gamma-2", "run-moved-delta-2"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'

# A new partition that started beta from nothing went on without both earlier readings.
jq -c 'select(.event_id | test("^run-moved-beta-[12]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/started-empty.ndjson"
verdict "${tmp_dir}/started-empty.ndjson" true | jq -e '
    .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-moved-beta-1", "run-moved-beta-2"]}]
' >/dev/null || fail 'a branch that started from nothing does not name both its lost readings'

# A new partition that went on without its replica knowing delta started delta from nothing. The
# touch that moved delta is no reading, so it is not lost.
touched_verdict() {
    verdict "$1" true "${tmp_dir}/kept.ndjson" "${2:-1}" 1 \
        "${tmp_dir}/touched.ndjson" "${tmp_dir}/touched-expected.ndjson"
}
touched_verdict "${tmp_dir}/touched-expected.ndjson" | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'the exact ledger of a claimant-loss run did not pass'
touched_verdict "${tmp_dir}/touched-expected.ndjson" 2 | jq -e '
    .symptoms == [{name: "node-recorded-lost", recorded: 1}]
' >/dev/null || fail 'a node that was given up beside the lost one is not a node-recorded-lost symptom'
jq -c 'select(.event_id != "run-moved-delta-1")' "${tmp_dir}/touched.ndjson" \
    | results >"${tmp_dir}/copy-lost.ndjson"
touched_verdict "${tmp_dir}/copy-lost.ndjson" | jq -e '
    .symptoms == [{name: "window-results"}, {name: "readings-lost", readings: ["run-moved-delta-1"]}]
' >/dev/null || fail 'the reading that only the lost node held is not named'

# A new partition of the relay that went on without its replica having stored the rows shows none of
# them. The windows keep every reading, because nothing moved them before the loss.
row_verdict() {
    verdict "${tmp_dir}/unmoved-expected.ndjson" true "${tmp_dir}/kept.ndjson" 1 1 \
        "${tmp_dir}/unmoved.ndjson" "${tmp_dir}/unmoved-expected.ndjson" "$1"
}
row_verdict '[]' | jq -e '.verdict == "pass"' >/dev/null \
    || fail 'a row-claimant-loss run that kept every row did not pass'
row_verdict '[{"branch":"gamma"},{"branch":"delta"}]' | jq -e '
    .verdict == "fail" and .symptoms == [{name: "rows-lost", branches: [{branch: "gamma"}, {branch: "delta"}]}]
' >/dev/null || fail 'the branches whose row is lost are not named by rows-lost'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .branch_name == "acme" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

verdict "${tmp_dir}/expected.ndjson" false \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-unfinished"}]' >/dev/null \
    || fail 'a partition change that never finished is not a change-unfinished symptom'

verdict "${tmp_dir}/expected.ndjson" true '' 1 \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "node-recorded-lost", recorded: 1}]' >/dev/null \
    || fail 'a node that was given up is not a node-recorded-lost symptom'

# Former partitions that brought branches back: two of the window's until the run ended, and one of
# the relay's only until its new partition asked again.
holdings '(.[2:][].units[] | select(.name == "moved_window" and .unit == 3)).held = 2
          | (.[2].units[] | select(.name == "moved_input" and .unit == 0)).held = 1' \
    >"${tmp_dir}/returned.ndjson"
verdict "${tmp_dir}/expected.ndjson" false "${tmp_dir}/returned.ndjson" | jq -e '
    .verdict == "fail" and .symptoms == [
        {name: "branches-returned", partitions: [
            "relay moved_input partition 0: held=0 before the crash, held=1 after it",
            "window_processor moved_window partition 3: held=0 before the crash, held=2 after it"]},
        {name: "change-unfinished"}]
' >/dev/null || fail 'the branches that came back are not named with their partitions'
verdict "${tmp_dir}/expected.ndjson" true "${tmp_dir}/returned.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["branches-returned"])' >/dev/null \
    || fail 'branches that came back pass once the change finished'

for moment in before-crash after-crash; do
    holdings "map(select(.moment != \"${moment}\"))" >"${tmp_dir}/unanswered.ndjson"
    if verdict "${tmp_dir}/expected.ndjson" true "${tmp_dir}/unanswered.ndjson" \
        >"${tmp_dir}/unanswered.out" 2>&1; then
        fail "a run whose partitions did not say what they hold ${moment} was judged"
    fi
    grep -Fq "no partition said what it holds ${moment}" "${tmp_dir}/unanswered.out" \
        || fail "the missing answers ${moment} are not named: $(cat "${tmp_dir}/unanswered.out")"
done

# The run's finding for each symptom names what it was seen in.
(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=moved-branch
    # shellcheck source=../moved-branch-scenario.sh
    source "${chaos_dir}/moved-branch-scenario.sh"
    mkdir -p "${tmp_dir}/results"
    recovery_finding() {
        printf '%s\n' "$2"
    }
    verdict "${tmp_dir}/claimed-again.ndjson" false "${tmp_dir}/returned.ndjson" 1 0 '' '' \
        '[{"branch":"gamma"},{"branch":"delta"}]' >"${tmp_dir}/verdict.json"
    branch_saves_report "${tmp_dir}" >"${tmp_dir}/findings.txt"
    diff - "${tmp_dir}/findings.txt" <<'EOF' || fail 'the findings do not name what each symptom was seen in'
window-results; see moved-branch/verdict.json
readings-lost run-moved-beta-2 run-moved-gamma-2 run-moved-delta-2; see moved-branch/verdict.json
branches-returned relay moved_input partition 0: held=0 before the crash, held=1 after it; window_processor moved_window partition 3: held=0 before the crash, held=2 after it; see moved-branch/verdict.json
rows-lost gamma delta; see moved-branch/verdict.json
change-unfinished; see moved-branch/verdict.json
node-recorded-lost; see moved-branch/verdict.json
EOF
) || exit 1

printf 'moved-branch self-test passed\n'
