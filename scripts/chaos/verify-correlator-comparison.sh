#!/usr/bin/env bash
set -euo pipefail

# The correlator-comparison scenario's verdict: the strict delivery verdict of the correlator's pairs
# against the expected pairs its sides' records make (verify-strict-delivery.sh over the ledger of
# expected-pairs.sh), and how many comparison failures the correlator reported against how many of
# its incoming records could not be compared. Every symptom of the strict verdict stands, and two
# more join it:
#
#   unreported-failures        the correlator counted fewer EVALUATION errors of the operation
#                              correlate than there were incoming records whose comparison cannot
#                              be computed
#   unexpected-message-errors  it counted more of them than that
#
# A record whose comparison cannot be computed fails alone, so it pairs with nothing: a pair of one
# is an unexpected record of the strict verdict, and a waiting record it took away shows as the
# expected pair it never made, a missing record.
#
# Exit status: 0 pass, 1 fail, 2 evidence that cannot be judged.

usage() {
    cat >&2 <<'EOF'
usage: verify-correlator-comparison.sh --delivery STRICT_RESULT_JSON --failures FAILURES_NDJSON
           --reported COUNT --result RESULT_JSON
EOF
    exit 2
}

delivery=""
failures=""
reported=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --delivery) [[ "$#" -ge 2 ]] || usage; delivery="$2"; shift 2 ;;
        --failures) [[ "$#" -ge 2 ]] || usage; failures="$2"; shift 2 ;;
        --reported) [[ "$#" -ge 2 ]] || usage; reported="$2"; shift 2 ;;
        --result) [[ "$#" -ge 2 ]] || usage; result="$2"; shift 2 ;;
        *) usage ;;
    esac
done
[[ -n "${delivery}" && -n "${failures}" && -n "${result}" ]] || usage
[[ "${reported}" =~ ^[0-9]+$ ]] || usage
mkdir -p "$(dirname "${result}")"

invalid() {
    jq -n --arg message "$*" '{verdict: "invalid", message: $message}' >"${result}"
    printf 'correlator-comparison evidence cannot be judged: %s\n' "$*" >&2
    exit 2
}

jq -e '(.verdict == "pass" or .verdict == "fail") and (.symptoms | type == "array")' "${delivery}" \
    >/dev/null 2>&1 || invalid "the strict delivery verdict ${delivery} was not reached"
[[ -e "${failures}" ]] || invalid "the ledger of records whose comparison fails ${failures} was not written"
failing="$(jq -s 'length' "${failures}" 2>/dev/null)" \
    || invalid "the ledger of records whose comparison fails ${failures} is not JSON lines"
((failing > 0)) || invalid "no incoming record's comparison fails, so the scenario injected nothing"

jq -n --slurpfile delivery "${delivery}" --argjson failing "${failing}" --argjson reported "${reported}" \
    --arg delivery_file "${delivery}" '
    $delivery[0] as $strict
    | ($strict.symptoms
       + [if $reported < $failing
          then {name: "unreported-failures", failing: $failing, reported: $reported} else empty end,
          if $reported > $failing
          then {name: "unexpected-message-errors", failing: $failing, reported: $reported} else empty end]) as $symptoms
    | {verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
       symptoms: $symptoms,
       comparison_failures: {failing: $failing, reported: $reported},
       pairs: ($strict.sources.pairs // null),
       delivery: $delivery_file}
    ' >"${result}"

verdict="$(jq -r '.verdict' "${result}")"
printf 'correlator-comparison verdict: %s\n' "${verdict}"
printf 'comparison failures: %s failing, %s reported\n' "${failing}" "${reported}"
jq -r '.symptoms[] | "symptom: \(.name)"' "${result}"
[[ "${verdict}" == pass ]] || exit 1
