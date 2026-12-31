# Snowflake's description of its SQL API

`sqlapi.json` is the OpenAPI description that Snowflake publishes for version 2 of its SQL API. The
tests in `description_tests.rs` hold the requests this crate sends and the answers it reads to it.
No product build contains it.

| | |
| --- | --- |
| Source | [`specifications/sqlapi.yaml`](https://github.com/snowflakedb/snowflake-rest-api-specs/blob/42671a90c8d81760351a956f68e41ad228b1c93c/specifications/sqlapi.yaml) in `snowflakedb/snowflake-rest-api-specs` |
| Revision | `42671a90c8d81760351a956f68e41ad228b1c93c` of 2026-04-02 |
| SHA-256 of `sqlapi.yaml` | `28b780dd056961e975b4e1ccffe72b04d96d713ad3aaf378d5a6dc0316586dce` |
| License | Apache License 2.0, with the notice in `LICENSE` |

The published file is YAML. `sqlapi.json` holds the same content as JSON and changes nothing else.
To take a newer revision, convert its file and update the table:

```sh
ruby -ryaml -rjson \
  -e 'puts JSON.pretty_generate(YAML.safe_load(File.read(ARGV[0])), ascii_only: true)' \
  sqlapi.yaml > sqlapi.json
```
