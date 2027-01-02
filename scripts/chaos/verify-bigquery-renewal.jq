# Judges a bigquery-renewal run. Every answered reading has to be in both tables once and unchanged,
# and every token may have gone only where Google documents it, from the node it was issued to.
#
# $input holds the readings the client could post, $posts its ledger and $rows both tables as
# {table: [row]}. $identity is the ledger of google-identity.py, $requests the front's ledger of the
# requests to BigQuery, and $leaks names the evidence that shows the mark of a token. $seconds is the
# shortest time between two sign-ins of one node. A symptom names a table or a node where it has one.

def symptom($name; $where; found):
  [found] | if length == 0 then empty
            else {name: $name, count: length, examples: .[:3]} + $where end;

($posts | map(select(.kind == "post"))) as $sent
| ($sent | map(select(.status == 200) | .sequence)) as $accepted
| ($accepted | INDEX(tostring)) as $is_accepted
| ($input | INDEX(.sequence | tostring)) as $reading
| ($identity | map(select(.kind == "account_token"))) as $sign_ins
| ($sign_ins | group_by(.machine)) as $by_node
| [
    symptom("failed-answers"; {}; $sent[] | select(.status != 200)),
    ($rows | to_entries[] | .key as $table | .value as $held
      | ($held | map(.sequence) | INDEX(tostring)) as $is_held
      | {table: $table} as $where
      | symptom("missing-rows"; $where; $accepted[] | select($is_held[tostring] == null)),
        symptom("duplicate-rows"; $where; $held | group_by(.sequence)[] | select(length > 1) | .[0].sequence),
        symptom("changed-rows"; $where;
          $held[] | select($is_accepted[.sequence | tostring] != null)
                  | select(.reading != $reading[.sequence | tostring].reading)),
        symptom("unexpected-rows"; $where;
          $held[] | select($is_accepted[.sequence | tostring] == null))),
    symptom("misdirected-tokens"; {}; $identity[] | select(.kind == "violation")),
    symptom("refused-tokens"; {}; $identity[] | select(.kind == "expired")),
    symptom("overdue-streams"; {};
      $requests[] | select(.token_left != "") | select(.seconds > (.token_left | tonumber))),
    ($by_node[] | (.[0].machine) as $node | sort_by(.at_ms) as $ordered
      | symptom("crowded-sign-ins"; {node: $node};
          range(1; $ordered | length) as $index
          | ($ordered[$index].at_ms - $ordered[$index - 1].at_ms)
          | select(. < $seconds * 1000))),
    symptom("leaked-tokens"; {}; $leaks[])
  ] as $symptoms
| {
    verdict: (if $symptoms == [] then "passed" else "failed" end),
    symptoms: $symptoms,
    accepted: ($accepted | length),
    stored: ($rows | map_values(length)),
    sign_ins: ($by_node | map({key: .[0].machine, value: length}) | from_entries),
    machine_tokens: ($sign_ins | map(.machine_token) | unique | length),
    streams: ($requests | map(select(.path | endswith("/AppendRows"))) | length),
    refused_sign_ins: ($identity | map(select(.kind == "refused")) | group_by(.reason)
      | map({key: .[0].reason, value: length}) | from_entries)
  }
