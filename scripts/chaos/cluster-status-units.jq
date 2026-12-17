# Reads the units of a `SHOW CLUSTER STATUS` transcript's schedule lines, one object each: the
# entity's domain, kind and name, its unit (`partition:N`, `instance:N`, or `single` for an entity
# scheduled as one unit), owner and replicas as written, and the forced or planned ownership
# transition the unit last went through, with the state components a reset lost.
def status_units:
    [split("\n")[]
     | capture("^- domain=(?<domain>[^ ]+) kind=(?<kind>[^ ]+) name=(?<name>[^ ]+)(?: unit=(?<unit>[a-z]+:[0-9]+))? owner=(?<owner>[^ ]+) replicas=(?<replicas>[^ ]+)(?<rest>.*)$")?
     | . + {unit: (.unit // "single"),
            transition_from: ((.rest | capture(" transition_from=(?<value>[^ ]+)")? | .value) // null),
            state_recovery: ((.rest | capture(" state_recovery=(?<value>[^ ]+)")? | .value) // null),
            resets: ((.rest | capture(" resets=(?<value>[^ ]+)")? | .value | split(",")
                      | map(capture("^(?<component>[a-z_]+):(?<cause>[a-z_]+)$"))) // [])}
     | del(.rest)];
