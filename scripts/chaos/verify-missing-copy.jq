# The missing-copy verdict over the domain $domain, kept in $verdict_file: the copies of its state right
# before its owner was killed, from the units the cluster status listed then ($units), and what the
# surviving-copy verdict names for its rows and its records ($contents). The positional arguments are
# the nodes that could keep a copy, in name order. The two graph nodes whose state the run judges, the
# materialized relay and the source with offsets in the domain, must each have a copy on all of them.
[
    $units[0][]
    | select(.domain == $domain and (.name == "copied_profiles" or .name == "record_reader"))
    | {unit: "\(.kind) \(.name)", asked: $ARGS.positional,
       copies: (if .replicas == "-" then [] else .replicas | split(",") | sort end)}
  ] as $copies
| if ($copies | length) != 2 then error("the cluster status does not list both graph nodes of \($domain)") else . end
| [$copies[] | select(.copies != .asked) | {name: "copies-missing"} + .] + $contents[0].symptoms
| {scenario: "missing-copy", domain: $domain, verdict_file: $verdict_file,
   verdict: (if length == 0 then "pass" else "fail" end),
   copies: $copies, rows: $contents[0].rows, symptoms: .}
