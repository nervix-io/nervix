# Combines the strict verdicts of the key-failures scenario's two paths into the one verdict an
# expected failure matches. $deduplicated and $ordered each hold the result verify-strict-delivery.sh
# wrote for its path: the deduplicator's output and the reorderer's. The combined verdict passes only
# when both paths pass, and every symptom names the path whose verdict found it.
def labeled($path): [.symptoms[] | . + {path: $path}];

{scenario: $scenario,
 verdict_files: {deduplicated: "key-failures/delivery.json", ordered: "key-failures/delivery-ordered.json"},
 verdict: (if $deduplicated[0].verdict == "pass" and $ordered[0].verdict == "pass" then "pass" else "fail" end),
 symptoms: (($deduplicated[0] | labeled("deduplicated")) + ($ordered[0] | labeled("ordered")))}
