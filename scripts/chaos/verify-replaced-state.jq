# The verdict of the replaced-state scenario: the window's by its results alone, from the result
# ledger's verify-ledger result ($totals) and the readings it passed over ($lost), and each other
# graph node's by what it gave for every branch ($observed), which must be exactly what it owes
# ($expected), in the same order and with every field. A symptom names the branches whose results
# differ, each with the sequences the deduplicator passed, the inferencer's sums or the guest's
# counts.
include "window-readings-symptoms";

# The graph node that gave a result, by the field only its results have.
def graph_node:
    if has("branch_count") then "guest" elif has("score") then "inferencer" else "deduplicator" end;
# The results NODE gave, by branch, each branch's in the order they came.
def by_branch($node):
    reduce (.[] | select(graph_node == $node)) as $result ({}; .[$result.branch_name] += [$result]);
def brief: map(.branch_count // .score[0] // .sequence);

[
    window_symptoms($totals[0]; $lost[0]),
    (("deduplicator", "inferencer", "guest") as $node
     | ($expected | by_branch($node)) as $owed
     | ($observed | by_branch($node)) as $given
     | [($owed + $given | keys[]) as $branch
        | select($owed[$branch] != $given[$branch])
        | {branch: $branch, expected: ($owed[$branch] // [] | brief),
           observed: ($given[$branch] // [] | brief)}]
     | select(length > 0)
     | {name: "\($node)-results", branches: .})
] as $symptoms
| {scenario: "replaced-state", verdict_file: "replaced-state/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
