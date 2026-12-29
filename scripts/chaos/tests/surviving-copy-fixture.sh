#!/usr/bin/env bash
# Sourced by the surviving-copy, missing-copy, equal-copies and replaced-replica self-tests,
# which name their scenario and set chaos_dir and tmp_dir first. Supplies what the controller gives a
# scenario it sources and, for the graph of the first three, the cluster status of both domains and
# the rows and ledgers the verdict reads. replaced-replica brings those of its own graph.

# What the controller supplies to the scenario it sources.
script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
mkdir -p "${artifact_dir}/fixtures" "${artifact_dir}/results"
# The sourced scenario and its shared helpers read these.
# shellcheck disable=SC2034
{
    current_phase=self-test
    failure_category=product
    node_count=3
    node_names=(node-1 node-2 node-3)
    node_hosts=(nervix-1 nervix-2 nervix-3)
    recovery_findings_ledger="${artifact_dir}/results/recovery-findings.ndjson"
    cli_host=nervix-1
}
# shellcheck source=../surviving-copy-scenario.sh
source "${chaos_dir}/${scenario}-scenario.sh"

# The request REQUEST on one line. Like the server, it takes several statements only as a transaction.
request_line() {
    local request
    request="$(tr -s ' \n' ' ' <<<"$1")"
    if [[ "${request%; }" == *';'* && "${request}" != BEGIN* ]]; then
        printf 'multiple commands require BEGIN: %s\n' "${request}" >&2
        return 1
    fi
    printf '%s' "${request}"
}
# Every statement the scenario sends is recorded, and answered with the reply the check prepared.
reply_file="${tmp_dir}/reply.txt"
statements_file="${tmp_dir}/statements.txt"
run_cli() {
    local request
    request="$(request_line "$2")" || return 1
    printf '%s %s %s\n' "${cli_host}" "${1:--}" "${request}" >>"${statements_file}"
    [[ -z "${3:-}" ]] || : >"$3"
    cat "${reply_file}"
}
cli_command() {
    run_cli '' "$1" "${2:-}"
}
# The controller's wait, asking once: every check here prepares its answer first.
wait_for() {
    shift 2
    "$@"
}

# What raft.cordoned_nodes says in a cluster status.
cordoned_nodes='(none)'
# A cluster status of one leader up to the units of the scenario's domains. LOST names what
# raft.lost_nodes says.
status_head() {
    printf '[raft]\nraft.id: node-2\nraft.current_leader: node-2\nraft.cordoned_nodes: %s\nraft.lost_nodes: %s\n\n[schedule]\n' \
        "${cordoned_nodes}" "$1"
    printf -- '- domain=chaos_baseline kind=relay name=chaos_records owner=node-3 replicas=-\n'
}
# That status with the units of each DOMAIN on OWNER, copied by REPLICAS.
status_of() {
    status_head "$1"
    shift
    local domain owner replicas
    while (($# >= 3)); do
        domain="$1" owner="$2" replicas="$3"
        shift 3
        printf -- '- domain=%s kind=schema name=copied_profile owner=- replicas=-\n' "${domain}"
        printf -- '- domain=%s kind=ingestor name=profile_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=ingestor name=record_reader unit=instance:0 owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=relay name=copied_profiles owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
        printf -- '- domain=%s kind=relay name=copied_records owner=%s replicas=-\n' "${domain}" "${owner}"
        printf -- '- domain=%s kind=emitter name=records_out owner=%s replicas=%s\n' "${domain}" "${owner}" "${replicas}"
    done
}

# What version VERSION sends of KIND.
generate() {
    jq -nc --arg run_id run --arg kind "$1" --argjson version "$2" \
        -f "${chaos_dir}/fixtures/generate-surviving-copy.jq"
}

# The rows a relay shows with the branch alpha at version ALPHA and beta at BETA, null for no row.
rows() {
    jq -nc --argjson alpha "$1" --argjson beta "$2" '
        def row($branch; $version): if $version == null then empty else
            {key: {branch_name: $branch}, payload: {branch_name: $branch, profile_version: $version,
             ingested_at_low_watermark: ($version * 100), ingested_at_high_watermark: ($version * 100)}} end;
        [row("alpha"; $alpha), row("beta"; $beta)]'
}

# The accepted records, which are an exact ledger too, and the rows both relays showed at version 3.
exact="${tmp_dir}/accepted.ndjson"
for version in 1 2 3 4; do generate record "${version}"; done >"${exact}"
rows 3 3 >"${tmp_dir}/saved.json"
# What a recovery from version 2 shows, and a ledger in which it delivered record 3 again.
rows 2 2 >"${tmp_dir}/older.json"
sed -n '1,3p;3p;4p' "${exact}" >"${tmp_dir}/repeated.ndjson"

# The controller's readers over the prepared evidence: what each topic holds and delivered.
phase() { current_phase="$1"; }
burst_load_accepted() { cp "${exact}" "$3"; }
topic_end_offset() { wc -l <"${tmp_dir}/topic-$1"; }
kcat() {
    local topic=""
    while (($# > 0)); do
        if [[ "$1" == -t ]]; then topic="$2"; fi
        shift
    done
    cat "${tmp_dir}/topic-${topic}"
}

# Forgets the run judged before, and leaves an empty case directory for the next one's evidence.
judge_afresh() {
    rm -rf "${artifact_dir:?}/${scenario}" "${artifact_dir}/results/symptoms.json"
    mkdir -p "${artifact_dir}/${scenario}"
    : >"${recovery_findings_ledger}"
}
# Has VERIFY judge the evidence in the case directory. Sets outcome to "judged", or to the category of
# the failure that ended the judgement. It has to be a command of its own, because bash ignores set -e
# inside a condition.
outcome=""
judge_evidence() {
    local verify="$1"
    set +e
    (
        set -e
        trap 'printf "%s\n" "${failure_category}" >"${tmp_dir}/outcome.txt"' EXIT
        "${verify}" "${artifact_dir}/${scenario}"
        failure_category=judged
    ) >"${tmp_dir}/judge.txt" 2>&1
    set -e
    outcome="$(<"${tmp_dir}/outcome.txt")"
}

# Has VERIFY judge a run whose judged domain showed the rows SHOWN and delivered the ledger
# DELIVERED, and whose control showed CONTROL_SHOWN and delivered CONTROL_DELIVERED.
judge_run() {
    local verify="$1" shown="$2" delivered="$3" control_shown="$4" control_delivered="$5"
    local case_dir="${artifact_dir}/${scenario}"
    judge_afresh
    cp "${tmp_dir}/saved.json" "${case_dir}/chaos_copies-rows-version-3.json"
    cp "${tmp_dir}/saved.json" "${case_dir}/chaos_copies_control-rows-version-3.json"
    cp "${shown}" "${case_dir}/chaos_copies-rows-recovered.json"
    cp "${delivered}" "${tmp_dir}/topic-chaos_copies_output"
    cp "${control_shown}" "${case_dir}/chaos_copies_control-rows-recovered.json"
    cp "${control_delivered}" "${tmp_dir}/topic-chaos_copies_control_output"
    judge_evidence "${verify}"
}
