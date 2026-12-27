#!/usr/bin/env bash
set -euo pipefail

# The correlator-takeover scenario's verdict: whether every record a correlator held when its owner
# was killed still did what it waited for. It is the strict delivery verdict (verify-strict-delivery.sh)
# over what each source accepted, with one source for each promise:
#
#   acked-pairs     every order of the source that acknowledges, with its first installment
#   unacked-pairs   every order of the source without acknowledgements, with its first installment
#   unpaid-orders   every order no payment names, forwarded once by its ON CORRELATION TIMEOUT action
#
# A source that acknowledges sends the orders it never had confirmed again, so such an order may wait
# twice: as the record the correlator kept and as the record that was sent again. The copy that was sent
# again may then meet the order's second installment. Those second matches are the one tolerance of the
# verdict. They are taken from the strict ledger, counted, and judged as a source of their own, so none
# may repeat or change. One more symptom joins the strict verdict's:
#
#   unexplained-second-matches  more second matches than records the source sent again
#
# A second match of an order whose source never sends again stays an unexpected record.
#
# Exit status: 0 pass, 1 fail, 2 evidence that cannot be judged.

usage() {
    cat >&2 <<'EOF'
usage: verify-correlator-takeover.sh --output OBSERVED_NDJSON --orders ACCEPTED_NDJSON
           --unacked-orders ACCEPTED_NDJSON --unpaid-orders ACCEPTED_NDJSON
           --payments ACCEPTED_NDJSON --resent COUNT --result RESULT_JSON
EOF
    exit 2
}

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
observed=""
orders=""
unacked_orders=""
unpaid_orders=""
payments=""
resent=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --output) [[ "$#" -ge 2 ]] || usage; observed="$2"; shift 2 ;;
        --orders) [[ "$#" -ge 2 ]] || usage; orders="$2"; shift 2 ;;
        --unacked-orders) [[ "$#" -ge 2 ]] || usage; unacked_orders="$2"; shift 2 ;;
        --unpaid-orders) [[ "$#" -ge 2 ]] || usage; unpaid_orders="$2"; shift 2 ;;
        --payments) [[ "$#" -ge 2 ]] || usage; payments="$2"; shift 2 ;;
        --resent) [[ "$#" -ge 2 ]] || usage; resent="$2"; shift 2 ;;
        --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
        *) usage ;;
    esac
done
[[ -n "${observed}" && -n "${orders}" && -n "${unacked_orders}" && -n "${unpaid_orders}" \
    && -n "${payments}" && -n "${result}" ]] || usage
[[ "${resent}" =~ ^[0-9]+$ ]] || usage
mkdir -p "$(dirname "${result}")"
work="${result%.json}"

invalid() {
    jq -n --arg message "$*" '{verdict: "invalid", message: $message}' >"${result}"
    printf 'correlator-takeover evidence cannot be judged: %s\n' "$*" >&2
    exit 2
}

[[ -e "${observed}" ]] || invalid "the observed output ${observed} does not exist"
jq -e -s 'length > 0 and all((.installment == 1) or (.installment == 2))
    and (map(select(.installment == 1)) | length) * 2 == length' "${payments}" >/dev/null 2>&1 \
    || invalid 'the accepted payments are not two installments of every order'

# Derives the pairs the orders of LEFT make with the payments of RIGHT into OUTPUT, one for each order.
expected_pairs() {
    local left="$1"
    local right="$2"
    local output="$3"
    "${script_dir}/expected-pairs.sh" --left "${left}" --right "${right}" --key order_id \
        --output "${output}" >"${output%.ndjson}.txt" 2>&1 \
        || invalid "the expected pairs of ${left} cannot be derived: $(head -n 1 "${output%.ndjson}.txt")"
    [[ "$(wc -l <"${output}")" -eq "$(wc -l <"${left}")" ]] \
        || invalid "the accepted payments do not pay every order of ${left}"
}

jq -c 'select(.installment == 2)' "${payments}" >"${work}-second-installments.ndjson"
expected_pairs "${orders}" "${payments}" "${work}-acked-pairs.ndjson"
expected_pairs "${unacked_orders}" "${payments}" "${work}-unacked-pairs.ndjson"
expected_pairs "${orders}" "${work}-second-installments.ndjson" "${work}-possible-second-matches.ndjson"

# The second matches the output holds, as their source would have them: each once, unchanged.
jq -c -n --slurpfile observed "${observed}" \
    '($observed | map({key: (.event_id // ""), value: true}) | from_entries) as $ids
     | inputs | select($ids[.event_id] == true)' "${work}-possible-second-matches.ndjson" \
    >"${work}-second-matches.ndjson" \
    || invalid "the observed output ${observed} is not JSON lines"
second_matches="$(wc -l <"${work}-second-matches.ndjson")"
sources=(--source "acked-pairs=${work}-acked-pairs.ndjson" --source "unacked-pairs=${work}-unacked-pairs.ndjson"
    --source "unpaid-orders=${unpaid_orders}")
if ((second_matches > 0)); then
    sources+=(--source "second-matches=${work}-second-matches.ndjson")
fi

status=0
"${script_dir}/verify-strict-delivery.sh" --output "${observed}" "${sources[@]}" \
    --result "${work}-delivery.json" >"${work}-delivery.txt" 2>&1 || status=$?
((status <= 1)) || invalid "the strict delivery verdict was not reached: $(head -n 1 "${work}-delivery.txt")"

jq -n --slurpfile delivery "${work}-delivery.json" --argjson second_matches "${second_matches}" \
    --argjson resent "${resent}" --arg delivery_file "${work}-delivery.json" '
    $delivery[0] as $strict
    | ($strict.symptoms
       + [if $second_matches > $resent
          then {name: "unexplained-second-matches", count: ($second_matches - $resent),
                second_matches: $second_matches, resent: $resent} else empty end]) as $symptoms
    | {verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
       symptoms: $symptoms,
       sources: ($strict.sources | map_values({expected_records, observed_records, duplicate_records,
                                               missing: (.missing_ids | length)})),
       second_matches: $second_matches,
       resent: $resent,
       delivery: $delivery_file}
    ' >"${result}"

verdict="$(jq -r '.verdict' "${result}")"
printf 'correlator-takeover verdict: %s\n' "${verdict}"
jq -r '.sources | to_entries[] | "\(.key): expected \(.value.expected_records), observed \(.value.observed_records), missing \(.value.missing), duplicates \(.value.duplicate_records)"' "${result}"
printf 'records sent again: %s, second matches: %s\n' "${resent}" "${second_matches}"
jq -r '.symptoms[] | "symptom: \(.name)"' "${result}"
[[ "${verdict}" == pass ]] || exit 1
