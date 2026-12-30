#  Lookups

*Plexus, the Nervix graph definition language.*

Lookups are resource-backed reference data models that can be queried directly or used inside
structured Plexus expressions.

## Choosing An Enrichment Mechanism

Choose by ownership and update path:

| Need | Mechanism | Cost shape |
| --- | --- | --- |
| Reference data changes when an operator uploads a resource version | `HASH MAP` with `LOOKUP_HASH_MAP` | Static in-memory lookup data for the selected resource version |
| Live state is keyed by the current branch | `USING MATERIALIZED STATE` with `relay_state.<relay>.<field>` | Branch-local state persisted and snapshot-replicated with the runtime node |
| Live data is keyed differently from the current branch | Re-key through a `REINGESTOR` into the branch that owns the data, or join outside Nervix in an external store | Reingestion adds a graph stage and creates branches under the new key; an external join leaves storage and query cost outside Nervix |

Materialized dependencies require the node's exact parametrization. See
[Materialized relay state](processors.md#materialized-relay-state) for the linked `REQUIRED WAIT`,
`REQUIRED SKIP`, and `DEFAULT` semantics. Do not use a materialized relay as a cross-branch index.

This boundary is structural. Hash maps amortize a versioned reference dataset. Materialized state
amortizes the latest record inside the branch that owns it. Neither mechanism turns runtime state
into an arbitrary-key query service.

The current lookup model is a hash map:

```plexus,ignore
CREATE [IF NOT EXISTS] HASH MAP <name>
  KEY <field>
  FROM RESOURCE <resource> VERSION <n>|LATEST
  PATH '<file>'
  DECODE USING <codec>;
```

The hash map loads records from a versioned `RESOURCE` file in the same domain as the hash map. The
file is decoded through the declared codec, and the `KEY <field>` value becomes the lookup key.
`VERSION` is mandatory. A number binds that exact completed version. `VERSION LATEST` resolves the
highest completed version when the statement is applied and stores the resulting number, so later
uploads and restarts do not move the hash map to another version. `SHOW CREATE HASH MAP` renders the
stored number. Creation succeeds only after the selected file has decoded and the index is usable
on every current live node, including while the domain is stopped. The next command may run
`LOOKUP` immediately; malformed input fails creation.

The web console's **Create → Hash map** form gathers the name, key field, resource, completed
version or `LATEST`, file path, and codec as structured controls. The key-field picker lists the
selected codec's output schema fields with their exact types. The form submits the current Model's
canonical Plexus and waits for this same loading boundary before showing **Completed**. A failed
load leaves the entered draft visible for inspection. The transaction can already have committed
the Model before a malformed line fails activation, so a retry under the same name does not replace
that Model.

How the file is read depends on the codec:

- A `JAQ JSON` or `JAQ CBOR` codec reads the file value by value, as it reads a message's payload
  ([unfolding payloads](schemas-and-codecs.md#unfolding-payloads)). A JSON value may span lines
  and needs no line end after it; a CBOR file is a sequence of data items. The file is read in
  parts through the decoder messages use, and its values are decoded in sets. Reading holds the
  part of the file it is reading, the value it parsed and the entries it produced, reserved in Data
  as a message's payload is. A part is at most one relay operation's encoded
  bytes (`--execution-relay-encoded-bytes`) unless a single value is larger.
- Every other codec reads the file line by line, and each non-blank line is one payload for the
  codec. A line ends at a line feed, a carriage return before the line feed is not part of the
  line, and the last line needs no line end. A line must be UTF-8 text.

With a schemaful codec, such as a JSON wire schema over JSON Lines, each line is one entry:

```plexus
CREATE RESOURCE zip_codes;
UPLOAD RESOURCE zip_codes VERSION './lookups/zip_codes';

CREATE SCHEMA zip_code_entry (
  zip STRING,
  city STRING,
  region STRING OPTIONAL
);

CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
  zip string,
  city string,
  region string OPTIONAL
);

CREATE WIRE JSON CODEC zip_code_entry_codec
  FROM WIRE SCHEMA zip_code_entry_wire
  TO SCHEMA zip_code_entry;

CREATE HASH MAP zip_codes_by_zip
  KEY zip
  FROM RESOURCE zip_codes VERSION 1
  PATH 'lookup.jsonl'
  DECODE USING zip_code_entry_codec;
```

A JAQ-backed codec [unfolds](schemas-and-codecs.md#unfolding-payloads) each line or value, so one
line or value may contribute zero, one, or several entries, in the order its program yields them.
When two entries carry the same key, whether from two lines or values or from one, the later entry
replaces the earlier one.

A pretty-printed JSON file, or a file of JSON values written over several lines, needs a `JAQ JSON`
codec:

```plexus
CREATE JAQ JSON CODEC zip_code_json
  TO SCHEMA zip_code_entry
  WITH JAQ TRANSFORMATIONS ON INGESTION '.';

CREATE HASH MAP zip_codes_from_json
  KEY zip
  FROM RESOURCE zip_codes VERSION 1
  PATH 'zip_codes.json'
  DECODE USING zip_code_json;
```

A line is read through a buffer of one bulk chunk (`--execution-bulk-chunk-bytes`). A longer line
is reserved in Data, as a source's new work, while it is held: when Data has no room for it, loading
waits for room rather than failing, and only a line larger than the whole of Data
(`--execution-data-memory-bytes`) is refused, naming the line.

While the reader holds a long line, its reservation also counts as held `state`. Once the lookup
loads, the node counts the loaded record buffers as `state` for as long as it holds the table.
`DESCRIBE CLUSTER`, `SHOW NODES` and `nervix_held_memory_bytes` include those bytes in the node's
total. Replacing or dropping a lookup releases its count as the node releases its copy. No clause
limits how large a table may grow, so the [memory plan](memory-planning.md#where-a-limit-is-missing)
of a domain lists its hash maps on every server without a size limit.

A payload that fails to decode fails the hash map's creation with a diagnostic naming where it
starts in the file: the line, counted from one, for a codec that reads lines; for a codec that
reads values, the value's position, counted from zero, and in a JSON file the line its text starts
on, as in `failed to decode lookup 'zip_codes_from_json' value 2 starting on line 7`. An entry
without its key field is named the same way.

Direct lookup commands are session/control commands:

```plexus,ignore
DESCRIBE HASH MAP <name>;
LOOKUP <name> KEY '<key>';
```

`DESCRIBE HASH MAP` reports the loaded resource version, path, codec, owner/replica placement, key
field, and entry count, which counts distinct keys. `LOOKUP` returns the matching decoded record
when the key exists, written as JSON. JSON has no number for a NaN or an infinity, so a float field
holding one is written as the string `NaN`, `Infinity` or `-Infinity`; a key holding one matches
the entry keyed by the same name, every NaN alike. These are read-only control-plane commands: they do not execute the graph or
require a running domain clock, so a loaded hash map remains directly queryable while its domain is
stopped.

A decimal key matches by its exact numeric value. For example, a key stored as `19.90` matches
`LOOKUP rates KEY '19.9';` and a Plexus expression that supplies `19.9` from a field declared with
one decimal place. Decimal fields in the result are written as JSON numbers with all their
declared decimal places.

Expressions can call `LOOKUP_HASH_MAP`:

```plexus,ignore
LOOKUP_HASH_MAP("<hash_map>", <key_expr>, "<field>")
```

The function evaluates `<key_expr>`, looks up that key in the named hash map, and returns the requested field from the matched lookup record. A missing key or missing optional field returns null. Referencing a field that is not present in the hash map schema is a statement-validation error.

Example enrichment:

```plexus
CREATE PARAMETRIZER by_zip
  SCHEMA zip_branch TTL 10m MAX BRANCHES 100 EVICT LRU;

CREATE SCHEMA zip_key (zip STRING);

CREATE DEDUPLICATOR enrich_zip
  FROM inbound
  DEDUPLICATE ON SCHEMA zip_key INHERIT zip
  MAX TIME 10m
  PARAMETRIZED BY by_zip
  TO enriched
    INHERIT ALL
    SET city = LOOKUP_HASH_MAP("zip_codes_by_zip", input.zip, "city"),
        region = LOOKUP_HASH_MAP("zip_codes_by_zip", input.zip, "region")
    WHERE NOT is_null(output.city)
    FLUSH IMMEDIATE;
```

Lookup models are domain-owned. A hash map name must be unique within the active domain, and `CREATE IF NOT EXISTS HASH MAP ...` follows the same idempotent-create behavior as other model create statements.
