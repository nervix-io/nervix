# The surviving-copy verdict over the domain $domain, kept in $verdict_file, from the rows its owner
# showed once a surviving replica had saved them ($saved), the rows the relay shows after that owner
# was lost ($shown), both as materialized-profile.sh reads them, and the strict verdict of its
# delivered records (verify-strict-delivery.sh, $delivery). A row that is gone, or that stands at an
# earlier version than the saved one, is lost. Any other difference of the complete row, and a row no
# owner showed, is a change. The verdict also lists the version of every branch's row on both sides.
def by_branch: map({key: .key.branch_name, value: .payload}) | from_entries;
($saved[0] | by_branch) as $saved_rows
| ($shown[0] | by_branch) as $shown_rows
| [
    ($saved_rows + $shown_rows | keys[]) as $branch
    | {branch: $branch, saved_version: $saved_rows[$branch].profile_version,
       shown_version: $shown_rows[$branch].profile_version}
  ] as $rows
| [
    $rows[]
    | $saved_rows[.branch] as $saved_row
    | $shown_rows[.branch] as $shown_row
    | if $shown_row == $saved_row then empty
      elif $saved_row != null and ($shown_row == null or .shown_version < .saved_version) then
          {name: "saved-rows-lost"} + .
      else {name: "saved-rows-changed", branch, saved: $saved_row, shown: $shown_row} end
  ] + $delivery[0].symptoms
| {scenario: "surviving-copy", domain: $domain, verdict_file: $verdict_file,
   verdict: (if length == 0 then "pass" else "fail" end),
   rows: $rows, symptoms: .}
