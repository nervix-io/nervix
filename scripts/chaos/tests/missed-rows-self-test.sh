#!/usr/bin/env bash
set -euo pipefail

# Self-test of the missed-rows scenario: its option checks, its record generator, where it places the
# lists and the rows, the order in which it cuts the node with the rows off and lets it back, what it
# requires before the statements run, their order, the answers it reads, and its strict verdict over
# synthetic evidence. The nodes' parts and the cuts are the missed-move scenario's, and the producer
# with its Kafka partitions the missed-inherited-move scenario's, whose self-tests cover them. Every
# check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'missed-rows self-test failed: %s\n' "$*" >&2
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

grep -Fq 'missed-rows' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits missed-rows'
expect_setup_rejection 'missed-rows takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-rows --image fixture --fault owner-partition
expect_setup_rejection 'one node cannot be cut off' 'missed-rows requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-rows --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'missed-rows names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario missed-rows --image fixture \
    --expect-failure rows-left,readings-lost

# --- The record generator ------------------------------------------------------------------------

for step in first early late; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-missed-rows.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/produced.ndjson"
# Whether STEP sends exactly the readings PLACES names, each as partition:branch:sequence.
sends() {
    local step="$1"
    shift
    jq -e -s --args '
        map("\(.partition):\(.record.branch_name):\(.record.sequence)") == $ARGS.positional
        and all(.[].record; .value == .sequence and .event_id == "run-kept-\(.branch_name)-\(.sequence)")
    ' "$@" <"${tmp_dir}/${step}.ndjson" >/dev/null
}
sends first 0:alpha:1 1:beta:1 2:gamma:1 3:delta:1 \
    || fail 'the first step does not give every partition the topic starts with one branch'
sends early 4:alpha:2 4:beta:2 4:gamma:2 || fail 'the early step does not move three branches'
sends late 4:delta:2 || fail 'the late step does not move the fourth branch'

# --- The placement and the counts ----------------------------------------------------------------

# Prints the description of the open change with the counts of the lists, LISTS, and of the relay, ROWS,
# one number for each partition: list 4 on node-2, the others on node-1, and the rows on node-3.
described() {
    jq -n --arg lists "$1" --arg rows "$2" '
        def unit($kind; $counts): ($counts | split(" ") | map(tonumber)) as $counts | range(0; 5)
            | {kind: $kind, unit: ., claiming: 0, waiting: 0,
               owner: (if $kind == "relay" then "node-3" elif . < 4 then "node-1" else "node-2" end),
               held: (if . < 4 then $counts[.] else 0 end), claimed: (if . < 4 then 0 else $counts[.] end)};
        {partitions: 5, previous: 4, units: [unit("parametrizer"; $lists), unit("relay"; $rows)]}'
}

(
    # The steps read the CLI's and the broker's answers, which the test writes in their place.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-rows
    unset CHAOS_STATE_SNAPSHOT_INTERVAL
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../missed-rows-scenario.sh
    source "${chaos_dir}/missed-rows-scenario.sh"
    case_dir="${tmp_dir}/placement-case"
    mkdir -p "${case_dir}"
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    branch_saves_phase() {
        return 0
    }
    wait_for() {
        shift 2
        "$@"
    }

    # The graph starts on the former node, and only then do the rows move and the rules hold.
    steps=()
    missed_move_choose_nodes() {
        missed_move_former_node=node-1
        missed_move_new_node=node-2
        missed_move_window_node=node-3
    }
    partition_moves_install_on() {
        shift
        steps+=("install $*")
    }
    # The CLI runs in the scenario's shell, and its answer goes to the file the step names.
    run_cli() {
        [[ "$1" == chaos_missed_rows ]] || fail "a statement goes to the domain $1"
        steps+=("$2")
        [[ "$2" != "${refused}" ]]
    }
    refused=''
    missed_rows_install "${case_dir}"
    diff - <(printf '%s\n' "${steps[@]}") <<'STEPS' || fail 'the graph does not get its places in order'
install node-1 4 node-2 node-3
RELOCATE RELAY kept_rows ONTO NODE node-3 IGNORE PREFERENCES;
CREATE PLACEMENT kept_state FOR kept_rows REQUIRE NODES WHERE node.name IN ('node-3');
CREATE PLACEMENT kept_intake FOR kept_in REQUIRE NODES WHERE node.name IN ('node-1');
CREATE PLACEMENT kept_rest FOR kept_first_spare, kept_second_spare REQUIRE NODES WHERE node.name IN ('node-1', 'node-2');
STEPS
    refused="${steps[-1]}"
    (missed_rows_install "${case_dir}") && fail 'a refused node rule passes'
    grep -Fq 'product the node rule kept_rest was refused' "${tmp_dir}/failure.txt" \
        || fail 'a refused node rule is not named'
    # A list goes where most relays of its partition are, so the new node needs more than the rows' node.
    [[ "$(grep -c '^CREATE RELAY .* PARAMETRIZED BY by_kept_key' "${chaos_dir}/fixtures/missed-rows.plexus")" -eq 3 ]] \
        || fail 'the graph has not two relays beside the one with the rows'

    # The description of a step: the counts it shows, changed by the jq filter EDIT.
    shown_counts=()
    edit=.
    partition_moves_describe() {
        described "${shown_counts[@]}" | jq "${edit}" >"$1.json"
    }
    # Whether the counts LISTS and ROWS are taken for the ones a step expects.
    counted() {
        missed_rows_counted "${tmp_dir}/counted" "$@"
    }
    shown_counts=('0 0 0 1 4' '0 0 0 1 3')
    counted '0 0 0 1 4' '0 0 0 1 3' || fail 'the counts of the lists and of the relay are not taken as such'
    counted '0 0 0 1 4' || fail 'a step that names no counts of the relay waits for some'
    counted '0 0 0 0 4' '0 0 0 1 3' && fail 'a list that has not forgotten a branch passes for one that has'
    counted '0 0 0 1 3' && fail 'a list that has taken a branch over passes for one that has not'
    counted '0 0 0 1 4' '0 0 0 0 4' && fail 'a row that has not moved passes for one that has'
    # Whether the expected counts are refused once the description is changed by EDIT.
    refuses() {
        edit="$1"
        ! counted '0 0 0 1 4' '0 0 0 1 3'
    }
    refuses '(.units[] | select(.kind == "parametrizer" and .unit == 4)).owner = "node-1"' \
        || fail 'a new list outside the new node passes'
    refuses '(.units[] | select(.kind == "parametrizer" and .unit == 3)).owner = "node-2"' \
        || fail 'a former list outside the former node passes'
    refuses '(.units[] | select(.kind == "relay" and .unit == 4)).owner = "node-2"' \
        || fail 'rows outside the window node pass'
    refuses 'del(.units[] | select(.kind == "relay" and .unit == 2))' || fail 'a change without the rows of a partition passes'
    refuses '.previous = null' || fail 'a change that finished passes for an open one'
    refuses '(.units[] | select(.kind == "relay" and .unit == 4)).claiming = 1' || fail 'a row on its way passes for one that has moved'
    refuses '(.units[] | select(.kind == "parametrizer" and .unit == 4)).waiting = 1' || fail 'a waiting branch passes for one in its place'
    refuses '(.units[] | select(.kind == "parametrizer" and .unit == 1)).claimed = 1' \
        || fail 'a branch that moved to a former partition passes'
    refuses '(.units[] | select(.kind == "relay" and .unit == 4)).held = 1' || fail 'a foreign row in the new partition passes'
    refuses '.units |= map(if .kind == "relay" then {kind, unit, owner, unavailable: "unavailable (owner_unavailable)"} else . end)' \
        || fail 'a relay that gives no counts passes'
    edit=.

    # The new node gets the new list, because the former one takes no new work during the growth.
    broker_admin() {
        printf '%s\n' "$*" >"${tmp_dir}/grown.txt"
    }
    cli_command() {
        printf '%s\n' "$1" >>"${tmp_dir}/change-steps.txt"
    }
    branch_saves_send() {
        printf 'send %s\n' "$2" >>"${tmp_dir}/change-steps.txt"
        shown_counts=("${after_early[@]}")
    }
    shown_counts=('1 1 1 1 0' '1 1 1 1 0')
    after_early=('0 0 0 1 3' '0 0 0 1 3')
    (missed_rows_change "${case_dir}") || fail 'a change on its nodes is refused'
    grep -Fq -- '--topic ^chaos_missed_rows_input$ --partitions 5' "${tmp_dir}/grown.txt" \
        || fail 'the topic does not get its fifth partition'
    diff - "${tmp_dir}/change-steps.txt" <<'STEPS' || fail 'the change does not run in order'
CORDON NODE node-1;
UNCORDON NODE node-1;
send early
STEPS
    after_early=('0 0 0 1 3' '0 0 1 1 2')
    (missed_rows_change "${case_dir}") && fail 'an early row that has not moved passes'
    grep -Fq 'product the early branches did not move' "${tmp_dir}/failure.txt" || fail 'an early branch that does not move is not named'
    shown_counts=('1 1 1 1 0' '1 1 1 0 0')
    (missed_rows_change "${case_dir}") && fail 'a change of other branches passes'
    grep -Fq 'injection the new partition is not on its nodes' "${tmp_dir}/failure.txt" || fail 'a change of other branches is not named'
    exit 0
) || exit 1

# --- The cuts ------------------------------------------------------------------------------------

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-rows
    # shellcheck source=../missed-rows-scenario.sh
    source "${chaos_dir}/missed-rows-scenario.sh"
    missed_move_former_node=node-1
    missed_move_new_node=node-2
    missed_move_window_node=node-3
    ledger="${tmp_dir}/cuts.txt"
    # The last entry of the former node's log, which it applies at once.
    log_end="${tmp_dir}/log-end.txt"
    # A run that fails ends the label's statement, as the controller's cleanup does.
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        if [[ -n "${missed_rows_label_pid}" ]]; then
            kill "${missed_rows_label_pid}" 2>/dev/null || true
            wait "${missed_rows_label_pid}" 2>/dev/null || true
        fi
        exit 1
    }
    branch_saves_phase() {
        printf 'phase %s\n' "$1" >>"${ledger}"
    }
    # The label's statement runs beside the steps, so its entry may come a moment later. Every other wait
    # reads once.
    wait_for() {
        shift 2
        until "$@"; do
            [[ "$1" == missed_rows_label_committed ]] || return 1
            kill -0 "${missed_rows_label_pid}" 2>/dev/null || return 1
            sleep 0.02
        done
    }
    node_fault_begin() {
        return 0
    }
    node_fault_check_events() {
        printf 'events %s\n' "${1##*/}" >>"${ledger}"
    }
    missed_move_cut() {
        printf 'cut %s %s %s\n' "$1" "${2##*/}" "$3" >>"${ledger}"
        # The source's reading waits for the new node, which waits for the node with the rows.
        [[ "$1" != node-1 ]] || source_count="${source_count_alone}"
    }
    missed_move_heal() {
        printf 'heal %s %s %s\n' "$1" "${2##*/}" "$3" >>"${ledger}"
        [[ "$1" != node-1 ]] || counts=("${counts_back[@]}")
        [[ "$1" != node-1 ]] || : >"${tmp_dir}/healed"
    }
    # A node's status leaves the CLI on that node. How often it is read for the label's entry differs.
    partition_node_status() {
        cli_host="$1"
        local label
        label="$(basename "$2" .txt)"
        [[ "${label}" == after-label ]] || printf 'status %s %s\n' "$1" "${label}" >>"${ledger}"
        [[ "${label}" != "${unreadable}" ]] || return 1
        local -n warnings="warnings_${1#nervix-}"
        printf 'raft.current_leader: %s\nraft.lost_nodes: %s\n' "${leader}" "${lost}" >"$2"
        jq -n --argjson end "$(<"${log_end}")" \
            '{last_log_index: $end, last_applied: $end, warnings: $ARGS.positional}' \
            --args "${warnings[@]}" >"${2%.txt}.json"
    }
    node_metrics() {
        printf 'metrics %s\n' "$1" >>"${ledger}"
        printf '# HELP nervix_messages_total Messages.\n' >"$2"
        [[ -z "${source_count}" ]] || cat >>"$2" <<METRICS
nervix_messages_total{direction="received",domain="chaos_missed_rows",relay="-",target="kept_in",target_kind="INGESTOR"} 90
nervix_messages_total{direction="sent",domain="chaos_missed_rows",relay="kept_rows",target="kept_in",target_kind="INGESTOR"} ${source_count}
nervix_messages_total{direction="sent",domain="chaos_baseline",relay="chaos_records",target="chaos_ingestor",target_kind="INGESTOR"} 70
METRICS
    }
    branch_saves_produce() {
        printf 'produce %s\n' "$1" >>"${ledger}"
    }
    # The label is committed at once, and its statement answers a moment after the node with the rows is
    # back.
    cli_command() {
        printf '%s %s\n' "${cli_host}" "$1" >>"${ledger}"
        [[ "${label_answer}" != refused ]] || return 1
        printf '%s\n' "$(($(<"${log_end}") + 1))" >"${log_end}.new"
        mv "${log_end}.new" "${log_end}"
        local waited
        for ((waited = 0; waited < 500; waited++)); do
            [[ ! -e "${tmp_dir}/healed" ]] || break
            sleep 0.02
        done
        sleep 0.1
        [[ -e "${tmp_dir}/healed" && "${label_answer}" == accepted ]]
    }
    partition_moves_describe() {
        printf 'describe %s\n' "${1##*/}" >>"${ledger}"
        [[ "${1##*/}" != moved || -s "${case_dir}/away/label.exit" ]] \
            || printf 'before the answer to the label\n' >>"${ledger}"
        described "${counts[@]}" >"$1.json"
    }
    epoch_ms() {
        printf '1000\n'
    }
    missed_inherited_move_source_progress() {
        jq -n --argjson committed "${committed}" '{end: 8, committed: $committed}'
    }
    cluster_settled_and_connected() {
        cli_host=nervix-3
    }

    # A run as planned. A case changes one of its observations by the assignments EDIT.
    planned() {
        rm -rf "${tmp_dir}/cuts-case" "${ledger}" "${tmp_dir}/healed"
        printf '120\n' >"${log_end}"
        case_dir="${tmp_dir}/cuts-case"
        cli_host=nervix-1
        # shellcheck disable=SC2034
        warnings_1=() warnings_2=("raft member 'node-3' is marked unavailable by application health")
        leader=node-1
        lost='(none)'
        label_answer=accepted
        unreadable=''
        source_count=7
        source_count_alone=8
        counts=('0 0 0 1 4' '0 0 0 1 3')
        counts_back=('0 0 0 1 4' '0 0 0 0 4')
        committed=8
        eval "${1:-}"
        missed_rows_part "${case_dir}"
        missed_rows_late "${case_dir}"
        missed_rows_alone "${case_dir}"
        printf 'cli %s\n' "${cli_host}" >>"${ledger}"
        missed_rows_return "${case_dir}"
        printf 'cli %s\n' "${cli_host}" >>"${ledger}"
    }
    planned || fail 'a run as planned is refused'
    diff - "${ledger}" <<'STEPS' || fail 'the node with the rows is not cut off and let back in order'
phase apart
cut node-2 new-node-link 1
status nervix-2 apart
phase late
metrics nervix-1
produce late
describe late
phase alone
cut node-1 former-node-link 2
status nervix-1 before-label
nervix-1 SET LABELS ON DOMAIN chaos_baseline { 'missed_rows' = 'alone' };
metrics nervix-1
phase back
heal node-1 former-node-link 2
status nervix-1 back
describe moved
cli nervix-1
phase return
heal node-2 new-node-link 1
events away
cli nervix-1
STEPS
    jq -e '. | {step, input_end, committed} == {step: "late", input_end: 8, committed: 8}' \
        "${case_dir}/settle.ndjson" >/dev/null || fail 'the progress of the source is not kept'

    # Runs with one observation that differs from the plan, and the failure each of them ends with.
    ends_with() {
        local case_name="$1"
        local failure="$2"
        rm -f "${tmp_dir}/failure.txt"
        (planned "$3") && fail "a run in which ${case_name} goes on"
        grep -Fq -- "${failure}" "${tmp_dir}/failure.txt" \
            || fail "a run in which ${case_name} ends with: $(<"${tmp_dir}/failure.txt")"
    }
    ends_with 'the new node still reaches the node with the rows' \
        'injection node-2 may still reach node-3' 'warnings_2=()'
    ends_with 'nobody hears of the node with the rows from the start' 'injection node-2 may still reach node-3' \
        "warnings_2+=(\"raft member 'node-3' is not currently visible in gossip\")"
    ends_with 'the new node misses another node' 'injection node-2 may still reach node-3' \
        "warnings_2=(\"raft member 'node-1' is marked unavailable by application health\")"
    ends_with 'the source shows no count' 'observation the metrics of the source could not be read' "source_count=''"
    ends_with 'the new list does not take the branch over' 'product the new list did not take the late branch over' \
        "counts=('0 0 0 1 3' '0 0 0 1 3')"
    ends_with 'the new node waits for the node with the rows' \
        'injection node-2 did not answer the source for the late branch' 'source_count_alone=7'
    ends_with 'the former node does not reach the node with the rows again' 'product node-1 did not reach node-3 again' \
        "warnings_1=(\"raft member 'node-3' is not currently visible in gossip\")"
    ends_with 'the log of the former node cannot be read' 'observation the status of node-1 could not be read' \
        'unreadable=before-label'
    ends_with 'the cluster commits nothing while the node with the rows is alone' \
        'product node-1 did not commit the label' 'label_answer=refused'
    ends_with 'the label is not set in the end' 'product the label was not set' 'label_answer=failed'
    ends_with 'the node with the rows returns as the leader' 'injection node-1 no longer leads the cluster' \
        'leader=node-3'
    ends_with 'the cluster has no leader when the node with the rows returns' \
        'injection node-1 no longer leads the cluster' "leader='(none)'"
    ends_with 'the cluster takes the node with the rows for lost' 'injection the cluster took a node for lost' \
        "lost='node-3 incarnation=1 since=2026-12-27T00:00:00Z leader_term=1'"
    ends_with 'the late reading is not stored' 'product the late reading did not settle' 'committed=7'
    ends_with 'the former list forgets the branch' 'injection the late branch or its row is not where the statements have to find it' \
        "counts_back=('0 0 0 0 4' '0 0 0 0 4')"
    ends_with 'the row does not move' 'injection the late branch or its row is not where the statements have to find it' \
        "counts_back=('0 0 0 1 4' '0 0 0 1 3')"
    exit 0
) || exit 1

# --- The answers ---------------------------------------------------------------------------------

# Prints the document SHOW RELAY … STATE answers with, for ROWS, each {partition, record}.
shown() {
    jq -n --argjson rows "$1" '
        def column($scope; $name; $type):
            {scope: $scope, name: $name, display_name: (if $scope == "partition" then $name else "\($scope).\($name)" end),
             type: $type, optional: false, sensitive: false};
        def cell($type; $value): {type: $type, value: $value};
        {scope: "domain_node", entity: {domain: "chaos_missed_rows", kind: "Relay", name: "kept_rows"},
         outcome: "table", table: "record",
         columns: [column("partition"; "partition"; "U32"), column("branch"; "branch_name"; "String"),
                   column("state"; "event_id"; "String"), column("state"; "branch_name"; "String"),
                   column("state"; "sequence"; "I64"), column("state"; "value"; "I64"),
                   column("state"; "ingested_at_low_watermark"; "Datetime"),
                   column("state"; "ingested_at_high_watermark"; "Datetime")],
         frames: (if ($rows | length) == 0 then [] else
                  [{branch_key: null,
                    rows: [$rows[] | [cell("u32"; .partition), cell("string"; .record.branch_name),
                                      cell("string"; .record.event_id), cell("string"; .record.branch_name),
                                      cell("i64"; .record.sequence), cell("i64"; .record.value),
                                      cell("datetime"; 1), cell("datetime"; 1)]]}] end),
         rows: ($rows | length), continuation: null}'
}
# The row of every branch: the last reading it sent.
every_row="$(jq -sc 'group_by(.record.branch_name) | map(max_by(.record.sequence))' "${tmp_dir}/produced.ndjson")"
jq -e 'map("\(.partition):\(.record.branch_name):\(.record.sequence)") == ["4:alpha:2", "4:beta:2", "4:delta:2", "4:gamma:2"]' \
    <<<"${every_row}" >/dev/null || fail 'the rows of the relay are not the last readings'

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-rows
    # shellcheck source=../missed-rows-scenario.sh
    source "${chaos_dir}/missed-rows-scenario.sh"
    case_dir="${tmp_dir}/answers-case"
    mkdir -p "${case_dir}"
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    branch_saves_phase() {
        return 0
    }
    answer="${tmp_dir}/answer.txt"
    run_cli() {
        [[ "$1" == chaos_missed_rows && -n "$3" ]] || return 1
        printf '%s\n' "$2" >"${tmp_dir}/statement.txt"
        cat "${answer}"
        return "${cli_status}"
    }
    cli_status=0
    shown "${every_row}" >"${answer}"
    missed_rows_read "${case_dir}" told
    [[ "$(<"${tmp_dir}/statement.txt")" == 'SHOW RELAY kept_rows MATERIALIZED STATE record LIMIT 100 FORMAT JSON;' ]] \
        || fail 'the rows are read by another statement'
    jq -e --argjson rows "${every_row}" '
        .answered and (.rows | map({partition, branch_name, sequence: .record.sequence, event_id: .record.event_id}))
            == ($rows | map({partition, branch_name: .record.branch_name, sequence: .record.sequence, event_id: .record.event_id}))' \
        "${case_dir}/rows-told.json" >/dev/null || fail 'the rows of an answer are not read as they are'
    { printf 'a line before the answer\n'; shown '[]'; } >"${answer}"
    missed_rows_answered "${case_dir}" || fail 'an answer without a row is taken for none'
    jq -e '. == {answered: true, rows: []}' "${case_dir}/rows-left.json" >/dev/null \
        || fail 'an answer without a row is not read as one'
    printf '{"outcome": "rejected", "rejection": "not_ready", "entity": {}}\n' >"${answer}"
    missed_rows_answered "${case_dir}" && fail 'a refused read passes for an answer'
    cli_status=1
    missed_rows_answered "${case_dir}" && fail 'a read the CLI failed passes for an answer'
    cli_status=0
    for damage in '.continuation = "more"' 'del(.continuation)' '.rows += 1' '.table = "keys"' \
        '.entity.name = "kept_first_spare"' '.outcome = "page"'; do
        shown "${every_row}" | jq "${damage}" >"${answer}"
        (missed_rows_read "${case_dir}" told 2>/dev/null) && fail "an answer changed by ${damage} is read"
        grep -Fq 'observation the rows the relay shows could not be read' "${tmp_dir}/failure.txt" \
            || fail "an answer changed by ${damage} is not named"
    done

    # The report of the DELETE.
    deleted() {
        printf '%s\n' "$1" >"${case_dir}/delete.exit"
        printf '%s\n' "$2" 'partition 4: deleted 3 rows in 3 of 3 examined branches' >"${case_dir}/delete.txt"
        true &
        missed_rows_delete_pid=$!
        missed_rows_await_delete "${case_dir}"
    }
    deleted 0 "deleted 4 rows of table 'record' of relay 'kept_rows' in 4 of 5 examined branches"
    jq -e '. == {finished: true, rows: 4}' "${case_dir}/delete.json" >/dev/null || fail 'the count of the DELETE is not read'
    deleted 0 "deleted 1 row of table 'record' of relay 'kept_rows' in 1 of 5 examined branches"
    jq -e '. == {finished: true, rows: 1}' "${case_dir}/delete.json" >/dev/null || fail 'the count of one row is not read'
    deleted 1 "cancelled in 1 of 5 partitions: the graph node was changed; deleted 3 rows of table 'record' of relay 'kept_rows' in 3 of 4 examined branches"
    jq -e '. == {finished: false, rows: null}' "${case_dir}/delete.json" >/dev/null || fail 'a DELETE that did not finish passes for one that did'
    (deleted 0 'done') && fail 'a report without a count is read'
    grep -Fq 'observation the report of the DELETE could not be read' "${tmp_dir}/failure.txt" \
        || fail 'a report without a count is not named'
    exit 0
) || exit 1

# --- The statements ------------------------------------------------------------------------------

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-rows
    # shellcheck source=../missed-rows-scenario.sh
    source "${chaos_dir}/missed-rows-scenario.sh"
    case_dir="${tmp_dir}/statements-case"
    mkdir -p "${case_dir}"
    missed_move_former_node=node-1
    missed_move_new_node=node-2
    missed_move_window_node=node-3
    recovery_fail() {
        printf '%s %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        exit 1
    }
    branch_saves_phase() {
        return 0
    }
    # The DELETE runs in a shell of its own, so what the statements do goes to a file. A SHOW that runs
    # beside the DELETE could answer with fewer rows.
    ledger="${tmp_dir}/steps.txt"
    run_cli() {
        printf '%s\n' "$2" >>"${ledger}"
        case "$2" in
            SHOW*)
                [[ -z "${missed_rows_delete_pid}" ]] || printf 'beside the DELETE\n' >>"${ledger}"
                shown "${every_row}"
                ;;
            DELETE*) [[ "${compose_call_timeout}" == 300 ]] || printf 'unbounded\n' >>"${ledger}" ;;
        esac
    }
    # The hold ends once the DELETE has answered, as one does that waits for nobody.
    branch_saves_hold() {
        wait "${missed_rows_delete_pid}"
        printf 'hold\n' >>"${ledger}"
    }
    installed_as_planned() {
        printf 'cut %s %s\n' "${1##*/}" "${node_hosts[*]}" >>"${ledger}"
        [[ "${still_cut}" == true ]]
    }
    still_cut=true
    missed_rows_statements "${case_dir}"
    diff - "${ledger}" <<'STEPS' || fail 'the statements do not run in order while the cut holds'
SHOW RELAY kept_rows MATERIALIZED STATE record LIMIT 100 FORMAT JSON;
DELETE RELAY kept_rows MATERIALIZED STATE record;
hold
DESCRIBE PARAMETRIZER by_kept_key;
cut new-node-link nervix-2 nervix-3
STEPS
    [[ "$(<"${case_dir}/delete.exit")" == 0 ]] || fail 'the end of the DELETE is not kept'
    jq -e '.answered_during_cut' "${case_dir}/delete-held.json" >/dev/null || fail 'a DELETE that answered during the cut is not kept as such'
    still_cut=false
    (missed_rows_statements "${case_dir}") && fail 'a run whose cut ended too early passes'
    grep -Fq 'injection node-2 may have reached node-3 before the DELETE did' "${tmp_dir}/failure.txt" \
        || fail 'a cut that ended too early is not named'
    exit 0
) || exit 1

# --- The verdict ---------------------------------------------------------------------------------

jq -c '.record' "${tmp_dir}/produced.ndjson" >"${tmp_dir}/accepted.ndjson"
# The rows of every_row that the jq filter EDIT leaves, as the scenario keeps an answer.
kept() {
    jq -c "$1"' | {answered: true, rows: map({partition, branch_name: .record.branch_name,
                                              record: (.record + {ingested_at_low_watermark: 1})})}' <<<"${every_row}"
}

# The findings of a run whose SHOW answered TOLD during the cut, whose DELETE ended as DELETE, whose
# relay had LEFT at the end, and whose change FINISHED or not, one per line.
findings() (
    local told="$1"
    local delete="$2"
    local left="$3"
    local finished="$4"
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    scenario=missed-rows
    # shellcheck source=../missed-rows-scenario.sh
    source "${chaos_dir}/missed-rows-scenario.sh"
    recovery_fail() {
        fail "$2"
    }
    recovery_finding() {
        printf '%s\n' "$2"
    }
    branch_saves_phase() {
        return 0
    }
    missed_inherited_move_source_progress() {
        jq -n --argjson end "$(wc -l <"${tmp_dir}/accepted.ndjson")" '{end: $end, committed: $end}'
    }
    kcat() {
        [[ " $* " == *' -t chaos_missed_rows_input -o beginning -c 8 '* ]] || return 1
        cat "${tmp_dir}/accepted.ndjson"
    }
    local judged="${tmp_dir}/judged"
    rm -rf "${judged}"
    mkdir -p "${judged}" "${tmp_dir}/results"
    printf '%s\n' "${told}" >"${judged}/rows-told.json"
    printf '%s\n' "${delete}" >"${judged}/delete.json"
    printf '%s\n' "${left}" >"${judged}/rows-left.json"
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${judged}/change.json"
    missed_rows_verify "${judged}"
)
judged() {
    local case_name="$1"
    shift
    findings "$@" >"${tmp_dir}/findings.txt" || fail "${case_name} could not be judged"
    diff - "${tmp_dir}/findings.txt" || fail "${case_name} is not judged by what it shows"
}

all_rows="$(kept .)"
no_row="$(kept '[]')"
all_deleted='{"finished": true, "rows": 4}'
judged 'an exact run' "${all_rows}" "${all_deleted}" "${no_row}" true </dev/null
jq -e '. == {scenario: "missed-rows", verdict_file: "missed-rows/verdict.json", verdict: "pass", symptoms: []}' \
    "${tmp_dir}/judged/verdict.json" >/dev/null || fail 'the exact evidence did not pass'

# What the outdated copy of a list leaves out: the row of the late branch.
judged 'a run whose DELETE passed over a branch' "${all_rows}" '{"finished": true, "rows": 3}' \
    "$(kept 'map(select(.record.branch_name == "delta"))')" true <<'FINDINGS'
rows-left delta; see missed-rows/verdict.json
report-differs; see missed-rows/verdict.json
FINDINGS
jq -e '.symptoms[] | select(.name == "report-differs") | . == {name: "report-differs", deleted: 3, rows: 4}' \
    "${tmp_dir}/judged/verdict.json" >/dev/null || fail 'the counts of a report that differs are not kept'
judged 'a run whose SHOW passed over branches' "$(kept 'map(select(.record.branch_name | IN("beta", "delta") | not))')" \
    "${all_deleted}" "${no_row}" true <<<'rows-hidden beta delta; see missed-rows/verdict.json'

judged 'a run that showed an outdated row' \
    "$(kept 'map(if .record.branch_name == "beta" then .record += {sequence: 1, value: 1, event_id: "run-kept-beta-1"} else . end)')" \
    "${all_deleted}" "${no_row}" true <<<'rows-changed beta; see missed-rows/verdict.json'
judged 'a run that showed a row twice' "$(kept '. + map(select(.record.branch_name == "delta") | .partition = 3)')" \
    "${all_deleted}" "${no_row}" true <<<'rows-changed delta; see missed-rows/verdict.json'
judged 'a run that showed the row of no branch' "$(kept '. + [.[0] | .record.branch_name = "sigma"]')" \
    "${all_deleted}" "${no_row}" true <<<'rows-changed sigma; see missed-rows/verdict.json'
judged 'a run whose SHOW was refused' '{"answered": false, "rows": []}' "${all_deleted}" "${no_row}" true \
    <<<'read-failed; see missed-rows/verdict.json'
judged 'a run whose DELETE failed' "${all_rows}" '{"finished": false, "rows": null}' "${all_rows}" true <<'FINDINGS'
rows-left alpha beta delta gamma; see missed-rows/verdict.json
delete-failed; see missed-rows/verdict.json
FINDINGS
judged 'a run whose DELETE counted a row twice' "${all_rows}" '{"finished": true, "rows": 5}' "${no_row}" true \
    <<<'report-differs; see missed-rows/verdict.json'
judged 'a run that did not finish its change' "${all_rows}" "${all_deleted}" "${no_row}" false \
    <<<'change-unfinished; see missed-rows/verdict.json'

printf 'missed-rows self-test passed\n'
