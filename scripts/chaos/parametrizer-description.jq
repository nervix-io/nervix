# Reads a `DESCRIBE PARAMETRIZER` transcript: the partition counts and the epoch, the totals of a
# partition change that still moves keys, and one object for each unit line: the unit's entity,
# partition and owner, and either the keys it counts or, as `unavailable`, why it counts none.
def parametrizer_description:
    def field($name): (split("\n") | map(capture("^" + $name + ": (?<value>.*)$")? | .value) | first);
    def number($name): (field($name) // "" | tonumber? // null);
    {partitions: number("partitions"), external_partitions: number("external partitions"),
     epoch: number("partition epoch"), previous: number("previous partitions"),
     keys_pending: (field("keys pending") | tonumber? // .),
     keys_claimed: (field("keys claimed") | tonumber? // .),
     units: [split("\n")[]
             | capture("^(?<kind>[a-z_]+) (?<name>[^ ]+) partition (?<unit>[0-9]+): owner=(?<owner>[^ ]+) (?<counts>.*)$")?
             | {kind, name, unit: (.unit | tonumber), owner}
               + (if (.counts | startswith("unavailable")) then {unavailable: .counts}
                  else (.counts | capture("^held=(?<held>[0-9]+) claiming=(?<claiming>[0-9]+) waiting=(?<waiting>[0-9]+) claimed=(?<claimed>[0-9]+)$")
                        | map_values(tonumber)) end)]};
