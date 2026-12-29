#!/usr/bin/env bash
set -euo pipefail

# Self-test of the missed-move scenario: its option checks, its record generator, the part it gives
# each node, the moves it waits for, the two cuts it makes and the order in which it ends them, the
# results it expects from the accepted readings, the readings it names as lost, and its strict verdict
# over synthetic ledgers. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'missed-move self-test failed: %s\n' "$*" >&2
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

grep -Fq 'missed-move' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits missed-move'
expect_setup_rejection 'missed-move takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-move --image fixture --fault owner-partition
expect_setup_rejection 'one node cannot be cut off' 'missed-move requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-move --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'missed-move names no symptom branches-returned' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-move --image fixture \
    --expect-failure readings-lost,branches-returned

# --- The record generator ------------------------------------------------------------------------

steps=(first early staying completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-missed-move.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
early=(beta zeta alpha gamma)
late=(mu pi lambda delta)
staying=(omega acme epsilon chi)
jq -e -s --args '
    ($ARGS.positional | [.[:8], .[8:]]) as [$moving, $staying]
    | (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == (reduce $moving[] as $branch ({}; .[$branch] = [range(1; 6)])
            | reduce $staying[] as $branch (.; .[$branch] = [1, 2, 3]))
    and (map(.event_id) | unique | length) == 52 and all(.value == .sequence)
    and .[0].event_id == "run-missed-beta-1"
' "${early[@]}" "${late[@]}" "${staying[@]}" <"${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the steps do not send each branch its readings once and in order'
# Whether STEP sends reading SEQUENCE of each of BRANCHES, and nothing else.
sends() {
    local step="$1"
    local sequence="$2"
    shift 2
    jq -e -s --argjson sequence "${sequence}" --args \
        'map([.branch_name, .sequence]) == ($ARGS.positional | map([., $sequence]))' "$@" \
        <"${tmp_dir}/${step}.ndjson" >/dev/null
}
sends first 1 "${early[@]}" "${late[@]}" || fail 'the first step does not open the window of every branch that moves'
sends early 2 "${early[@]}" || fail 'the early step does not move one branch of each former partition'
sends staying 1 "${staying[@]}" || fail 'the staying step does not open a new branch in each former partition'

# --- The moves -----------------------------------------------------------------------------------

# Every partition right after the change, with node-1 as the former node, node-2 as the new one and
# node-3 as the window's: by entity and partition, its owner and its counts.
jq -n '
    [["parametrizer by_missed_key", "node-1", "node-2"], ["window_processor missed_window", "node-3", "node-3"]]
    | map(. as [$entity, $former, $new] | range(0; 8) as $partition
          | {key: "\($entity) partition \($partition)",
             value: (if $partition < 4
                     then {owner: $former, held: 2, claiming: 0, waiting: 0, claimed: 0}
                     else {owner: $new, held: 0, claiming: 0, waiting: 0, claimed: 0} end)})
    | from_entries' >"${tmp_dir}/changed.json"
# What one branch of each former partition that moved changes of it.
one_moved='with_entries(if .value.held == 0 then .value.claimed += 1 else .value.held -= 1 end)'

(
    # The rules read the CLI's answers, which the test writes in place of the nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-move
    CHAOS_STATE_SNAPSHOT_INTERVAL=120s
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../missed-move-scenario.sh
    source "${chaos_dir}/missed-move-scenario.sh"
    case_dir="${tmp_dir}/case"
    mkdir -p "${case_dir}/placement"
    wait_for() {
        shift 2
        "$@"
    }

    # The former partitions go to the leader, and the CLI stays on it.
    cluster_settled_and_connected() {
        printf '%s\n' "${leader}" >"$1/leader.txt"
        cli_host=nervix-1
    }
    cli_host=''
    leader=node-3
    missed_move_choose_nodes "${case_dir}"
    [[ "${missed_move_former_node} ${missed_move_new_node} ${missed_move_window_node}" == 'node-3 node-1 node-2' ]] \
        || fail 'the leader does not own the former partitions'
    [[ "${cli_host}" == nervix-3 ]] || fail 'the CLI does not ask the former node'
    leader=node-1
    missed_move_choose_nodes "${case_dir}"
    jq -e '. == {former_node: "node-1", new_node: "node-2", window_node: "node-3"}' "${case_dir}/nodes.json" \
        >/dev/null || fail 'the parts of the nodes are not kept'

    # The node rules that keep every graph node on the nodes of its part.
    recovery_fail() {
        printf '%s\n' "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    run_cli() {
        [[ "$1" == chaos_missed && "$2" == "${accepted_statement}" ]]
    }
    accepted_statement="CREATE PLACEMENT missed_windows FOR missed_window REQUIRE NODES WHERE node.name IN ('node-3');"
    (missed_move_keep_on "${case_dir}" missed_windows missed_window node-3) \
        || fail 'the rule of the window does not name its one node'
    accepted_statement="CREATE PLACEMENT missed_rest FOR missed_input, missed_totals REQUIRE NODES WHERE node.name IN ('node-1', 'node-2');"
    (missed_move_keep_on "${case_dir}" missed_rest 'missed_input, missed_totals' node-1 node-2) \
        || fail 'the rule of the other graph nodes does not name their two nodes'
    accepted_statement=''
    (missed_move_keep_on "${case_dir}" missed_windows missed_window node-3) && fail 'a refused rule passes'

    description="${tmp_dir}/description.txt"
    run_cli() {
        [[ "$1" == chaos_missed && "$2" == 'DESCRIBE PARAMETRIZER by_missed_key;' && -n "$3" ]] || return 1
        cat "${description}"
    }
    # Writes the description of the open change, with the units the jq filter EDIT makes of those
    # right after the change.
    describe_change() {
        local edit="${1:-.}"
        printf '%s\n' 'parametrizer: by_missed_key' 'partitions: 8' 'partition epoch: 2' \
            'previous partitions: 4' >"${description}"
        jq -r "${edit}"' | to_entries[] | .value as $unit
            | "\(.key): owner=\($unit.owner) " + ($unit.unavailable
                // "held=\($unit.held) claiming=\($unit.claiming) waiting=\($unit.waiting) claimed=\($unit.claimed)")' \
            "${tmp_dir}/changed.json" >>"${description}"
    }
    taken_over() {
        missed_move_taken_over "${case_dir}/moves" "$1"
    }
    settled() {
        missed_move_settled "${case_dir}/moves" "$1"
    }

    describe_change
    taken_over 0 || fail 'the partitions on their nodes are not taken as such'
    settled 0 || fail 'a change that moved nothing yet is not taken as such'
    taken_over 1 && fail 'a change that moved nothing passes for one that moved a branch'
    describe_change '.["parametrizer by_missed_key partition 5"].owner = "node-1"'
    taken_over 0 && fail 'a new partition outside the new node passes'
    describe_change '.["parametrizer by_missed_key partition 1"].owner = "node-2"'
    taken_over 0 && fail 'a former partition that left its node passes'
    describe_change '.["window_processor missed_window partition 3"].owner = "node-1"'
    taken_over 0 && fail 'a former partition of the window that left its node passes'
    describe_change '.["window_processor missed_window partition 5"].owner = "node-2"'
    taken_over 0 && fail 'a new partition of the window outside its node passes'
    describe_change 'del(.["window_processor missed_window partition 6"])'
    taken_over 0 && fail 'a change without one of its partitions passes'

    describe_change "${one_moved}"
    taken_over 1 || fail 'the early branches at their new partitions are not taken as such'
    settled 1 || fail 'the settled moves of the early branches are not taken as such'
    describe_change "${one_moved}"' | .["window_processor missed_window partition 4"].claimed = 0'
    taken_over 1 || fail 'a window that did not move yet holds up its branch'
    settled 1 && fail 'a branch without its window passes for a settled move'
    describe_change "${one_moved}"' | .["parametrizer by_missed_key partition 2"].held = 2'
    settled 1 && fail 'a former partition that still holds an early branch passes for one that gave it up'
    describe_change "${one_moved}"' | .["window_processor missed_window partition 7"].waiting = 1'
    settled 1 && fail 'a reading that still waits for its window passes for a settled move'
    describe_change "${one_moved}"' | .["parametrizer by_missed_key partition 6"].claimed = 2
        | .["parametrizer by_missed_key partition 2"].held = 0'
    settled 1 && fail 'a late branch may move with the early ones'
    describe_change "${one_moved}"' | .["window_processor missed_window partition 0"].unavailable = "unavailable (not_ready)"'
    settled 1 && fail 'a partition that did not answer passes for one that settled'

    # The late branches at their new partitions, while the window node cannot answer. Whether the
    # former partitions keep the branches is the verdict's, not the wait's.
    away='with_entries(if .key | startswith("window_processor") then .value.unavailable = "unavailable (owner_unavailable)" else . end)'
    late_moved='with_entries(if .key | startswith("parametrizer") then .value.claimed *= 2 else . end)'
    describe_change "${one_moved} | ${away}"
    taken_over 1 || fail 'a window node that does not answer hides that the late branches have not moved'
    describe_change "${one_moved} | ${late_moved} | ${away}"
    taken_over 2 || fail 'the late branches at their new partitions are not taken as such'
    taken_over 1 && fail 'late branches that moved already pass for ones that have not'
    describe_change "${one_moved} | ${late_moved} | ${away}"' | .["parametrizer by_missed_key partition 7"].claimed = 1'
    taken_over 2 && fail 'a late branch that did not move yet passes for one that did'
    describe_change "${one_moved} | ${late_moved} | ${away}"' | .["parametrizer by_missed_key partition 0"].held = 0'
    taken_over 2 || fail 'a former partition that gave a late branch up holds up the run'
    printf '%s\n' 'partitions: 8' 'partition epoch: 2' >"${description}"
    taken_over 0 && fail 'a change that finished passes for an open one'

    finished() {
        missed_move_change_finished "${case_dir}/change-finished"
    }
    finished || fail 'a parametrizer without previous partitions still changes'
    describe_change
    finished && fail 'a change with previous partitions passes for a finished one'
    printf '%s\n' 'partitions: 4' 'partition epoch: 1' >"${description}"
    finished && fail 'a change that never began passes for a finished one'

    # What the former and the new node say of the window node while it is cut off.
    declare -A warnings=()
    partition_node_status() {
        cli_host="$1"
        [[ -n "${warnings[$1]:-}" ]] || return 1
        jq -n --arg warnings "${warnings[$1]}" \
            '{warnings: ($warnings | split("\n") | map(select(length > 0)))}' >"${2%.txt}.json"
    }
    out_of_reach() {
        rm -rf "${case_dir}/lost"
        missed_move_out_of_reach "${case_dir}/lost"
    }
    silent="raft member 'node-3' is not currently visible in gossip"
    unanswered="raft member 'node-3' is marked unavailable by application health"
    lost="${silent}"$'\n'"raft member 'node-3' is marked unavailable by chitchat"
    warnings=([nervix-1]="${lost}" [nervix-2]="${silent}"$'\n'"${unanswered}")
    out_of_reach || fail 'a window node the new node still probes is not taken for lost'
    warnings[nervix-2]="${lost}"
    out_of_reach || fail 'a window node that both others take for lost is not taken as such'
    [[ "${cli_host}" == nervix-1 ]] || fail 'the CLI does not go back to the former node'
    warnings[nervix-2]=none
    out_of_reach && fail 'a window node the new node still reaches passes'
    warnings[nervix-2]="${unanswered}"
    out_of_reach && fail 'a window node the new node still hears of passes'
    warnings[nervix-2]="${silent}"
    out_of_reach && fail 'a window node whose health the new node still awaits passes'
    warnings[nervix-2]="${lost}"$'\n'"raft member 'node-1' is marked unavailable by application health"
    out_of_reach && fail 'a new node that lost the former node too passes'
    warnings=([nervix-2]="${lost}")
    out_of_reach && fail 'a node that does not answer passes'
    [[ "${cli_host}" == nervix-1 ]] || fail 'a node that does not answer leaves the CLI on it'

    # The former node reaches the window node again, whatever it says of the new one.
    reached() {
        warnings=([nervix-1]="$1")
        missed_move_reached "${case_dir}/half-back"
    }
    for warning in none "raft member 'node-2' is marked unavailable by application health"; do
        reached "${warning}" || fail "a former node that says \"${warning}\" is not taken to reach the window node"
    done
    for warning in "${silent}" "${unanswered}"; do
        reached "${warning}" && fail "a former node that says \"${warning}\" passes for one that reaches the window node"
    done
    exit 0
) || exit 1

# --- The outage ----------------------------------------------------------------------------------

(
    # The steps call the nodes, the brokers and the injectors, whose places the test takes.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-move
    CHAOS_STATE_SNAPSHOT_INTERVAL=120s
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../missed-move-scenario.sh
    source "${chaos_dir}/missed-move-scenario.sh"
    case_dir="${tmp_dir}/outage"
    mkdir -p "${case_dir}"
    missed_move_former_node=node-1
    missed_move_new_node=node-2
    missed_move_window_node=node-3
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    wait_for() {
        shift 2
        "$@"
    }

    # Each cut names the window node and one other node alone.
    declare -A CHAOS_ADDRESSES=([nervix-1]=10.0.0.1 [nervix-2]=10.0.0.2 [nervix-3]=10.0.0.3)
    node_address() {
        printf '%s\n' "${CHAOS_ADDRESSES[$1]}"
    }
    made=()
    install_partition() {
        made+=("cut $2 $(jq -r '.intended_blocked | sort | join(" ")' "$1/plan.json")")
        "${chaos_dir}/verify-partition-evidence.sh" plan "$1/plan.json" || fail "the plan of cut $2 is refused"
        [[ "${node_hosts[*]}" == "$(jq -r '.addresses | keys | join(" ")' "$1/plan.json")" ]] \
            || fail "cut $2 is not limited to the hosts of its plan"
    }
    heal_partition() {
        made+=("heal $2 ${node_hosts[*]}")
    }
    installed_as_planned() {
        [[ "${still_cut}" == true && "$1" == */new-node-link ]]
    }
    node_fault_begin() {
        made+=(begin)
    }
    node_fault_check_events() {
        made+=(events)
    }
    cluster_settled_and_connected() {
        made+=("settled ${node_hosts[*]}")
        cli_host=nervix-3
    }
    missed_move_out_of_reach() {
        made+=("lost ${1##*/}")
        [[ "${1##*/}" != "${in_reach}" ]]
    }
    missed_move_reached() {
        made+=(reached)
    }
    # The branches each new partition has taken over: the late ones too once the run waits for them.
    missed_move_taken_over() {
        made+=("${1##*/} $2")
        [[ "$2" == "${taken_over[${1##*/}]}" ]]
    }
    branch_saves_phase() {
        return 0
    }
    branch_saves_hold() {
        made+=(hold)
    }
    branch_saves_observe() {
        made+=("observe $2")
    }
    branch_saves_send() {
        made+=("send $2")
    }
    still_cut=true
    in_reach=''
    declare -A taken_over=([before-late]=1 [late]=2)
    missed_move_away "${case_dir}" missed_move_late
    diff - <(printf '%s\n' "${made[@]}") <<'STEPS' || fail 'the outage does not take its steps in order'
begin
cut 1 nervix-2>nervix-3 nervix-3>nervix-2
cut 2 nervix-1>nervix-3 nervix-3>nervix-1
lost lost
before-late 1
late 2
hold
lost late
heal 2 nervix-1 nervix-3
reached
send staying
hold
observe told
heal 1 nervix-2 nervix-3
settled nervix-1 nervix-2 nervix-3
events
STEPS
    [[ "${cli_host}" == nervix-1 ]] || fail 'the CLI does not go back to the former node'
    # A run that shows nothing says why.
    refuses() {
        local case_name="$1"
        local expected="$2"
        (missed_move_away "${case_dir}" missed_move_late) && fail "${case_name} passes"
        grep -Fq "${expected}" "${tmp_dir}/failure.txt" || fail "${case_name} is not named: $(cat "${tmp_dir}/failure.txt")"
    }
    in_reach=lost
    refuses 'a window node that was never lost' 'injection the cut did not make both others take node-3 for lost'
    in_reach=late
    refuses 'a window node that came back too early' 'injection node-3 came back before the late branches had moved'
    in_reach=''
    still_cut=false
    refuses 'a window node that heard the new partitions first' 'injection node-2 may have reached node-3 before node-1 did'
    still_cut=true
    taken_over[before-late]=2
    refuses 'a late branch that moved before the outage' 'injection a late branch moved before node-3 was lost'
    taken_over=([before-late]=1 [late]=1)
    refuses 'a late branch that did not move' 'product the new partitions did not take the late branches over'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s --args '
    map({branch_name, sequence, samples, total, readings: (.readings | length)})
    == [($ARGS.positional | sort)[] | {branch_name: ., sequence: 3, samples: 3, total: 6, readings: 3}]
' "${early[@]}" "${late[@]}" "${staying[@]}" <"${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not the first three readings of every branch'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results, after a change that FINISHED or not.
verdict() {
    local observed="$1"
    local finished="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${tmp_dir}/change.json"
    jq -n -L "${chaos_dir}" --slurpfile totals "${tmp_dir}/ledger.json" --slurpfile lost "${tmp_dir}/lost.json" \
        --slurpfile change "${tmp_dir}/change.json" -f "${chaos_dir}/verify-missed-move.jq"
}

verdict "${tmp_dir}/expected.ndjson" true | jq -e '
    . == {scenario: "missed-move", verdict_file: "missed-move/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'the exact ledger did not pass'

# The window node deleted the windows of the late branches, which went on without their first reading.
jq -c 'select(.event_id | test("^run-missed-(mu|pi|lambda|delta)-1$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" true | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost",
         readings: ["run-missed-mu-1", "run-missed-pi-1", "run-missed-lambda-1", "run-missed-delta-1"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'
[[ "$(wc -l <"${tmp_dir}/forgotten.ndjson")" -eq "$(wc -l <"${tmp_dir}/expected.ndjson")" ]] \
    || fail 'a branch that lost its first reading does not complete a window'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .branch_name == "acme" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/altered.ndjson"
verdict "${tmp_dir}/altered.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

verdict "${tmp_dir}/expected.ndjson" false \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-unfinished"}]' >/dev/null \
    || fail 'a partition change that never finished is not a change-unfinished symptom'

# The run's finding for each symptom names what it was seen in.
(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-move
    CHAOS_STATE_SNAPSHOT_INTERVAL=120s
    # shellcheck source=../missed-move-scenario.sh
    source "${chaos_dir}/missed-move-scenario.sh"
    mkdir -p "${tmp_dir}/results"
    recovery_finding() {
        printf '%s\n' "$2"
    }
    verdict "${tmp_dir}/forgotten.ndjson" false >"${tmp_dir}/verdict.json"
    branch_saves_report "${tmp_dir}" >"${tmp_dir}/findings.txt"
    diff - "${tmp_dir}/findings.txt" <<'EOF' || fail 'the findings do not name what each symptom was seen in'
window-results; see missed-move/verdict.json
readings-lost run-missed-mu-1 run-missed-pi-1 run-missed-lambda-1 run-missed-delta-1; see missed-move/verdict.json
change-unfinished; see missed-move/verdict.json
EOF
) || exit 1

printf 'missed-move self-test passed\n'
