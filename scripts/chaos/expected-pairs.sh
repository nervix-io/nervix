#!/usr/bin/env bash
set -euo pipefail

# The expected-pairs ledger of a correlation, derived from the accepted ledgers of its two sides, in
# the record shape the ledger verifiers read (verify-ledger.sh): one record per expected pair,
#
#   {event_id: "<left event_id>+<right event_id>", branch_name: <the left record's>,
#    sequence: <the left record's>, content: "left <left event_id> right <right event_id>"}
#
# A correlator whose route builds that record from left and right is judged strictly by
# verify-strict-delivery.sh against this ledger: every expected pair exactly once, and no other.
#
# Every left record must wait in the correlator before the first right record arrives, which the
# scenario that uses this ensures. The right records are then taken in their sequence order, and each
# pairs as MATCH EARLIEST pairs it: with the earliest left record of its branch whose --key fields
# all equal its own and that no earlier right record took. A right record whose field holds the value
# --fails-when names cannot be compared at all: it pairs with nothing, takes no left record and is
# written to the --failures ledger. A right record that finds no left record pairs with nothing.
#
# Exit status: 0 written, 2 input that cannot be used.

usage() {
    cat >&2 <<'EOF'
usage: expected-pairs.sh --left ACCEPTED_NDJSON --right ACCEPTED_NDJSON --key FIELD [--key FIELD]...
           [--fails-when FIELD=JSON_VALUE] --output EXPECTED_NDJSON [--failures FAILURES_NDJSON]
EOF
    exit 2
}

left=""
right=""
keys=()
fails_field=""
fails_value="null"
output=""
failures=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --left) [[ "$#" -ge 2 ]] || usage; left="$2"; shift 2 ;;
        --right) [[ "$#" -ge 2 ]] || usage; right="$2"; shift 2 ;;
        --key) [[ "$#" -ge 2 ]] || usage; keys+=("$2"); shift 2 ;;
        --fails-when)
            [[ "$#" -ge 2 && "$2" == *=* ]] || usage
            fails_field="${2%%=*}"
            fails_value="${2#*=}"
            shift 2
            ;;
        --output) [[ "$#" -ge 2 ]] || usage; output="$2"; shift 2 ;;
        --failures) [[ "$#" -ge 2 ]] || usage; failures="$2"; shift 2 ;;
        *) usage ;;
    esac
done
[[ -n "${left}" && -n "${right}" && -n "${output}" && "${#keys[@]}" -gt 0 ]] || usage

invalid() {
    printf 'expected pairs cannot be derived: %s\n' "$*" >&2
    exit 2
}

record_contract='type == "object"
    and (.event_id | type == "string" and length > 0)
    and (.branch_name | type == "string" and length > 0)
    and (.sequence | type == "number" and isfinite and floor == .)'
for ledger in "${left}" "${right}"; do
    [[ -s "${ledger}" ]] || invalid "the accepted ledger ${ledger} is missing or empty"
    jq -e -s "all(${record_contract})" "${ledger}" >/dev/null 2>&1 \
        || invalid "the accepted ledger ${ledger} holds a record without an event_id, branch_name or sequence"
done
[[ -z "${fails_field}" ]] || jq -e -n --argjson value "${fails_value}" 'true' >/dev/null 2>&1 \
    || invalid "--fails-when needs FIELD=JSON_VALUE, not ${fails_field}=${fails_value}"
keys_json="$(printf '%s\n' "${keys[@]}" | jq -R . | jq -c -s .)"

mkdir -p "$(dirname "${output}")"
derived="$(jq -c -n --slurpfile lefts "${left}" --slurpfile rights "${right}" --argjson keys "${keys_json}" \
    --arg fails_field "${fails_field}" --argjson fails_value "${fails_value}" '
    def pairs_with($r): . as $l | .branch_name == $r.branch_name and all($keys[]; $l[.] == $r[.]);
    ($lefts | sort_by(.sequence)) as $waiting
    | reduce ($rights | sort_by(.sequence))[] as $r ({taken: {}, pairs: [], failures: []};
        if $fails_field != "" and $r[$fails_field] == $fails_value then
          .failures += [$r]
        else
          . as $state
          | [first($waiting[] | select(pairs_with($r) and ($state.taken[.event_id] | not)))] as $found
          | if ($found | length) == 0 then .
            else $found[0] as $l
              | .taken[$l.event_id] = true
              | .pairs += [{event_id: ($l.event_id + "+" + $r.event_id), branch_name: $l.branch_name,
                            sequence: $l.sequence,
                            content: ("left " + $l.event_id + " right " + $r.event_id)}]
            end
        end)
    | {pairs, failures}')"
jq -c '.pairs[]' <<<"${derived}" >"${output}"
if [[ -n "${failures}" ]]; then
    mkdir -p "$(dirname "${failures}")"
    jq -c '.failures[]' <<<"${derived}" >"${failures}"
fi
printf 'expected pairs: %s, failing right records: %s\n' \
    "$(jq -r '.pairs | length' <<<"${derived}")" "$(jq -r '.failures | length' <<<"${derived}")"
