# Plexus Formatter

*Plexus, the Nervix graph definition language.*

`nervix-plexus-format` puts Plexus files into their canonical shape. It is an offline tool: it never
opens a session, contacts a cluster, or executes anything it reads. It parses a file, renders every
statement canonically, writes the result back, and can instead report which files would change.

The shape it writes is the same one `SHOW CREATE` prints, so text copied between a file and a
session is already formatted.

## Installing

The formatter is installed alongside the other tools; see
[Cargo Install From GitHub](installation-cargo.md).

## Using It

```bash
nervix-plexus-format pipeline.plexus              # format one file in place
nervix-plexus-format .                          # format every Plexus file beneath here
nervix-plexus-format --check .                  # report instead of rewriting
nervix-plexus-format --stdout pipeline.plexus     # write to standard output
cat pipeline.plexus | nervix-plexus-format -      # read standard input
```

| Argument | Behavior |
| --- | --- |
| `<PATH>...` | Plexus files or directories. `-` reads standard input and writes standard output. |
| `--check` | Print the path of every file that is not formatted, and change nothing. |
| `--stdout` | Write the formatted result to standard output instead of the file. |

`--check` and `--stdout` cannot be combined, and `-` cannot be combined with other paths.

## Searching Directories

A path naming a directory is searched recursively for `.plexus` files. The search honors your
`.gitignore` and skips hidden directories, so it never descends into build output or vendored
trees, and it does not follow symbolic links. Files are formatted in a stable order, so `--check`
output is reproducible.

A path naming a file is formatted whatever its extension — naming a file is an explicit request.
Only the recursive search filters by extension, which is why a template such as `graph.plexus.upon`
is never picked up by `nervix-plexus-format .`.

There is no built-in diff. To see what would change:

```bash
nervix-plexus-format --stdout pipeline.plexus | diff -u pipeline.plexus -
```

## Exit Codes

| Code | Meaning |
| --- | --- |
| 0 | Every file was handled, or under `--check` every file was already formatted. |
| 1 | `--check` only: at least one file is not formatted. |
| 2 | The arguments were not usable. |
| 3 | A file could not be lexed or parsed. The lex or parse error is printed with the offending span, at its line in the file. User password literals are redacted as `<redacted>` in failure diagnostics (or the source excerpt is omitted when a password boundary cannot be recovered), while explicit formatting of valid source preserves the exact password literal. |
| 4 | A file could not be read or written, or was not UTF-8. |
| 5 | A file could not be rendered, or its formatted output did not reparse to the same statements. This is a defect in the formatter; please report it. |

A file that fails never blocks the others: every failure is reported and every other file is still
formatted. A file that fails is left exactly as it was.

## What It Guarantees

- **Meaning is preserved.** Reparsing the output yields exactly the statements that went in. The
  formatter checks this itself before writing, and refuses to write if it ever fails.
- **Formatting is idempotent.** Formatting an already formatted file changes nothing, byte for byte,
  and the file is not rewritten at all — so modification times do not churn.
- **Comments survive.** A comment between two statements stays between them, and a comment above a
  statement stays above it. A file header and a comment trailing the last statement are kept.
- **Writes are atomic.** The result is written to a temporary file in the same directory and renamed
  over the target, so an interrupted run never leaves a partly written file.

## What It Changes

Formatting a hand-written file for the first time normalizes more than layout:

- Keywords are uppercased, including type names, and identifiers are lowercased — Plexus lowercases
  identifiers when it parses them, so this is the name the cluster already uses.
- String literals prefer single quotes; a value containing an apostrophe uses double quotes, and a
  value containing a newline or both quote styles is dollar-quoted, with a delimiter the value
  cannot close early, not even with its last characters.
- Line endings become `\n`, except inside a string literal, whose line breaks are part of its value
  and are kept exactly as written. Trailing whitespace is dropped from comments.
- An MQTT topic stays bare only when it is a lower-case identifier; any other topic, including one
  with an upper-case letter, is quoted, because MQTT topics are case-sensitive.
- A `START AT` timestamp is written in UTC with an explicit `+00:00` offset. A leap second, which
  RFC 3339 writes as `:60`, is written as the instant it reads as: one second past the second
  before it.
- Values that were left implicit are written out, such as a relay's `CAPACITY` and an ingestor's
  `INSTANCES`.
- Redundant parentheses are dropped from expressions, keeping only those that change grouping. An
  inferencer's `INPUTS` reads a value that begins with `state.<field>` as that field alone, so a
  longer expression that begins with one keeps the parentheses around it.

Durations and byte sizes keep the spelling you wrote: `250ms` stays `250ms`, and `1MiB` stays
`1MiB`. A domain's `PERIOD` and `SKEW`, a generator's `EACH` and a polling ingestor's `EVERY` are
held as nanoseconds, so they are written as one whole number of the largest unit that divides them
exactly: `1500ms` stays `1500ms`, and `60s` becomes `1m`.

## Comments Inside A Statement

A comment between two statements has one obvious place to go. A comment *inside* a statement does
not, so the formatter does not guess: a statement containing a comment in its body is written back
exactly as you wrote it, and the statements around it are still formatted.

That statement keeps its original layout until the comment is moved out of it. This is deliberate —
the alternative is relocating a comment away from the clause it explains.
