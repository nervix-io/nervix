# Snowflake-appends chaos input: one record per line, each one HTTP post. Records are numbered from 1,
# and a record's sequence is its number. The client sends even and odd numbers to different nodes, so
# the branch changes with every second record and each node receives both branches. A reading is its
# number and a quarter of the number's remainder by four: quarters are exact in every number format
# on the way, so the reading a table holds compares as a number. The notes take turns over texts a
# statement or a table could confuse with something else.
["plain", "it's a \"quoted\" \\ note", "Gr\u00fc\u00dfe \ud83c\udf89", "NULL", "", "two\nlines"] as $notes
| range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-appends-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][($sequence / 2 | floor) % 2],
    sequence: $sequence,
    reading: ($sequence + ($sequence % 4) / 4),
    note: $notes[$sequence % ($notes | length)]
  }
