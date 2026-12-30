# The records the surviving-copy scenario sends for version $version. $kind "profiles" is one profile
# for each of both branches, which the relay keeps as the branch's row in place of the version before
# it. $kind "record" is the one record of that number, which the emitter delivers. The records take
# turns between the branches.
if $kind == "profiles" then
    ("alpha", "beta") | {branch_name: ., profile_version: $version}
elif $kind == "record" then
    {event_id: "\($run_id)-copy-\($version)",
     branch_name: (if $version % 2 == 1 then "alpha" else "beta" end),
     sequence: $version, content: "copied record \($version)"}
else error("the surviving-copy scenario sends profiles or a record, not \($kind)") end
