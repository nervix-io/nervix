# The backup-moving-keys verdict from what the run waited for in each domain ($waits), the strict
# delivery verdict of each output of each domain ($deliveries), and every order a domain delivered
# ($delivered). A domain that remembers a customer drops the customer's repeated order and names the
# customer's first one. One that forgot the customer delivers the repeated order as if it were new, or
# names the first order as forgotten. Only a watched customer shows both, so forgotten-rows-only counts the
# watched customers of whom the domain forgot the first order and nothing else.
def customers($name; condition; except):
  $delivered
  | group_by(.domain)[]
  | {domain: .[0].domain,
     branches: ((map(select(condition) | .record.branch_name) | unique)
        - map(select(except) | .record.branch_name))}
  | select(.branches | length > 0)
  | {name: $name, domain, customers: (.branches | length), examples: .branches[:10]};
def repeated: .output == "accepted" and .record.sequence == 1;
def nameless: .output == "recalled" and .record.content == "forgotten";
[
    customers("forgotten-orders"; repeated; false),
    customers("forgotten-rows"; nameless; false),
    customers("forgotten-rows-only"; nameless and .record.watched; repeated),
    ($waits[] | select(.reached | not)
     | {name: (if .step == "change-ended" then "change-not-ended" else "records-stalled" end), domain}),
    ($deliveries[] | . as $delivery | .symptoms[] | . + {domain: $delivery.domain, output: $delivery.output})
] as $symptoms
| {scenario: "backup-moving-keys", verdict_file: "backup-moving-keys/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
