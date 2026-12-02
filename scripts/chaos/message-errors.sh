#!/usr/bin/env bash
set -euo pipefail

# Owns the message-error counters a strict verdict with expected failures takes as input: the public
# counter nervix_message_errors_total of the named graph nodes of one domain, read from retained
# /metrics scrapes of every node. A node counts every error it handles there, by the error's class
# and the operation that failed, whatever its arms do with the error.
#
#   snapshot  sums the counter of each named node over the scrapes, per class and operation, and
#             records how many series it read. A node exposes a series only once it has counted an
#             error of that class and operation, so an absent series reads as no series and zero.
#   compare   judges two snapshots of the same processes: no counter may go back, which a process
#             restart would cause. It reports how much each node's counters rose, per class and
#             operation, and leaves judging the rise to the verdict that expected it.

usage() {
    cat >&2 <<'EOF'
usage: message-errors.sh snapshot --domain DOMAIN --node KIND=NAME [--node KIND=NAME]...
           --output FILE METRICS_FILE...
       message-errors.sh compare --before FILE --after FILE --output FILE
EOF
    exit 2
}

family=nervix_message_errors_total

snapshot() {
    local domain=""
    local output=""
    local nodes=()
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --domain) [[ "$#" -ge 2 ]] || usage; domain="$2"; shift 2 ;;
            --node) [[ "$#" -ge 2 ]] || usage; nodes+=("$2"); shift 2 ;;
            --output) [[ "$#" -ge 2 ]] || usage; output="$2"; shift 2 ;;
            --) shift; break ;;
            -*) usage ;;
            *) break ;;
        esac
    done
    [[ -n "${domain}" && -n "${output}" && "${#nodes[@]}" -gt 0 && "$#" -gt 0 ]] || usage
    [[ "${domain}" =~ ^[A-Za-z0-9_]+$ ]] || { printf 'not a Nervix name: %s\n' "${domain}" >&2; exit 2; }
    local node
    for node in "${nodes[@]}"; do
        [[ "${node}" =~ ^[a-z_]+=[A-Za-z0-9_]+$ ]] \
            || { printf 'a node is KIND=NAME, as the counter labels it, not %s\n' "${node}" >&2; exit 2; }
    done
    local metrics
    for metrics in "$@"; do
        [[ -s "${metrics}" ]] || { printf 'the scrape %s is missing or empty\n' "${metrics}" >&2; exit 2; }
    done
    local readings
    readings="$(awk -v family="${family}" -v domain="${domain}" -v nodes="${nodes[*]}" '
        function labelled(labels, pair) {
            return labels ~ ("[{,]" pair "[,}]")
        }
        # The value of label NAME in LABELS, which a Nervix counter quotes and never escapes.
        function label_value(labels, name,    start, rest) {
            if (!match(labels, "[{,]" name "=\"[^\"]*\"")) { return "" }
            rest = substr(labels, RSTART + 1, RLENGTH - 1)
            start = index(rest, "\"")
            return substr(rest, start + 1, length(rest) - start - 1)
        }
        BEGIN { count = split(nodes, selected, " ") }
        /^#/ || NF < 2 { next }
        {
            series = $1
            brace = index(series, "{")
            if (brace == 0 || substr(series, 1, brace - 1) != family) { next }
            labels = substr(series, brace)
            if (!labelled(labels, "domain=\"" domain "\"")) { next }
            if ($2 !~ /^[0-9]+(\.[0-9]+)?([eE][+]?[0-9]+)?$/) {
                printf "unreadable %s %s\n", FILENAME, series
                next
            }
            for (i = 1; i <= count; i++) {
                split(selected[i], parts, "=")
                if (!labelled(labels, "node_kind=\"" parts[1] "\"") || !labelled(labels, "node=\"" parts[2] "\"")) {
                    continue
                }
                class = label_value(labels, "class")
                operation = label_value(labels, "operation")
                if (class == "" || operation == "") {
                    printf "unlabelled %s %s\n", FILENAME, series
                    next
                }
                printf "reading %s %s %s %s\n", selected[i], class, operation, $2
            }
        }' "$@")"
    if grep -q -E '^(unreadable|unlabelled) ' <<<"${readings}"; then
        printf 'a message-error series cannot be read: %s\n' "$(grep -m 1 -E '^(unreadable|unlabelled) ' <<<"${readings}")" >&2
        exit 2
    fi
    jq -n --arg domain "${domain}" --arg readings "${readings}" \
        --argjson nodes "$(printf '%s\n' "${nodes[@]}" | jq -R . | jq -s .)" \
        --argjson metrics "$(printf '%s\n' "$@" | jq -R . | jq -s .)" '
        ($readings | split("\n") | map(select(startswith("reading ")) | split(" ")
            | {node: .[1], class: .[2], operation: .[3], value: (.[4] | tonumber)})) as $read
        | {domain: $domain, metrics: $metrics,
           nodes: (reduce $nodes[] as $node ({};
             .[$node] = (reduce ($read[] | select(.node == $node)) as $reading ({};
               .["\($reading.class)/\($reading.operation)"] |= {
                 class: $reading.class, operation: $reading.operation,
                 value: ((.value // 0) + $reading.value), series: ((.series // 0) + 1)}))))}
        ' >"${output}"
}

compare() {
    local before=""
    local after=""
    local output=""
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            --before) [[ "$#" -ge 2 ]] || usage; before="$2"; shift 2 ;;
            --after) [[ "$#" -ge 2 ]] || usage; after="$2"; shift 2 ;;
            --output) [[ "$#" -ge 2 ]] || usage; output="$2"; shift 2 ;;
            *) usage ;;
        esac
    done
    [[ -n "${before}" && -n "${after}" && -n "${output}" ]] || usage
    local snapshot_contract='type == "object" and (.domain | type == "string") and (.nodes | type == "object")
        and ([.nodes[][] | (.class | type == "string") and (.operation | type == "string")
              and (.value | type == "number" and . >= 0) and (.series | type == "number" and . > 0)] | all)'
    local snapshot
    for snapshot in "${before}" "${after}"; do
        jq -e "${snapshot_contract}" "${snapshot}" >/dev/null 2>&1 \
            || { printf 'not a message-error snapshot: %s\n' "${snapshot}" >&2; exit 2; }
    done
    jq -n --slurpfile before "${before}" --slurpfile after "${after}" '
        $before[0] as $b | $after[0] as $a
        | [($a.nodes | keys[]) as $node
           | ((($b.nodes[$node] // {}) | keys) + ($a.nodes[$node] | keys) | unique[]) as $counter
           | ($b.nodes[$node][$counter] // {value: 0}) as $earlier
           | ($a.nodes[$node][$counter] // {value: 0}) as $later
           | ($earlier + $later) as $named
           | {node: $node, class: $named.class, operation: $named.operation,
              before: $earlier.value, after: $later.value, increase: ($later.value - $earlier.value)}]
          as $counters
        | ([$counters[] | select(.increase < 0)
            | "\(.node) \(.class)/\(.operation) went back from \(.before) to \(.after), so its process restarted"]
           + (if $a.domain == $b.domain then [] else ["the snapshots read different domains"] end)
           + (($b.nodes | keys) - ($a.nodes | keys) | map("\(.) was read before the run and not after"))) as $invalid
        | {verdict: (if ($invalid | length) > 0 then "invalid" else "pass" end),
           domain: $a.domain,
           invalid: $invalid,
           total_increase: ([$counters[] | select(.increase > 0) | .increase] | add // 0),
           increases: [$counters[] | select(.increase > 0)],
           counters: $counters}
        ' >"${output}"
    if [[ "$(jq -r '.verdict' "${output}")" != pass ]]; then
        jq -r '.invalid[]' "${output}" >&2
        exit 2
    fi
}

[[ "$#" -ge 1 ]] || usage
command_name="$1"
shift
case "${command_name}" in
    snapshot) snapshot "$@" ;;
    compare) compare "$@" ;;
    *) usage ;;
esac
