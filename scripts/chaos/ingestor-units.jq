# Reads the units of `DESCRIBE INGESTOR` transcripts, one object for each unit block: the ingestor's
# name, its unit (`instance:N`, or `single` for an ingestor scheduled as one unit), the node an
# instance line names, or null for a single unit, its status, whether it is ready, and its transient
# error as written, `-` when it has none. A transcript holds one block for each unit, separated by a
# blank line, and its metric lines after them; several transcripts may follow each other.
def ingestor_units:
    [split("\n\n")[]
     | split("\n") as $lines
     | ($lines | map(capture("^ingestor: (?<name>[^ ]+)$")? | .name) | first) as $name
     | select($name != null)
     | ($lines | map(capture("^instance (?<index>[0-9]+): node=(?<node>[^ ]+) status=(?<status>[^ ]+) ready=(?<ready>true|false)$")?)
        | first) as $instance
     | {ingestor: $name,
        unit: (if $instance == null then "single" else "instance:" + $instance.index end),
        node: ($instance.node // null),
        status: ($lines | map(capture("^status: (?<status>[^ ]+)$")? | .status) | first),
        ready: (($lines | map(capture("^ready: (?<ready>true|false)$")? | .ready) | first) == "true"),
        transient_error: ($lines | map(capture("^transient error: (?<error>.*)$")? | .error) | first)}];

# True when TRANSCRIPTS hold exactly COUNT units of every ingestor READERS names, and every one of
# them is suspended: not ready, with the transient error a reader reports while the external
# partition counts of its parametrizer's co-producing sources disagree. A unit whose instance line
# names a node in AWAY is not counted as suspended, so a caller can require live owners.
def readers_suspended($readers; $away):
    ingestor_units as $units
    | ($readers | length) > 0
      and all($readers[]; . as $reader
              | [$units[] | select(.ingestor == $reader.name)] as $own
              | ($own | length) == $reader.units
                and ($own | map(.unit) | unique | length) == $reader.units
                and all($own[]; (.ready | not)
                                and .transient_error == "waiting for a coherent external partition topology"
                                and (.node as $node | any($away[]; . == $node) | not)));
