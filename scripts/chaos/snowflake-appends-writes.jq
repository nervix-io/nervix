# What the ledger of snowflake-front.py says about the inserts of a snowflake-appends run, and about
# every request that should not have been there. The ledger is the input, read with -n.
#
# An insert whose answer the front broke is settled once its emitter knows how it ended. An insert
# that reached the service is settled by the first answer that reports its rows, whether it answers a
# repeat under the same request ID or a status read of the same statement. An insert the front
# refused never reached the service, so its rows go out again in a new insert: the next one of the
# same table that is answered. A broken insert is open from when the front received it until then.
def settles: .status == 200 and .appended_rows != null and .ending == "sent";
def lines_by(key): map(select(key != null)) | group_by(key) | map({key: (.[0] | key), value: .}) | from_entries;
def first_answer($since): [.[]? | select(.received_ms >= $since) | .ended_ms] | min;

[inputs | select(.kind == "request")] as $requests
| [$requests[] | select(.operation == "submit" and .keyword == "INSERT")] as $inserts
| [$requests[] | select(settles)] as $answers
| ($answers | lines_by(.request_id)) as $by_request
| ($answers | lines_by(.handle)) as $by_handle
| ($answers | lines_by(.table)) as $by_table
| [$requests[] | select(.broken != null)
   | {table, kind: .broken, source, received_ms,
      settled_ms: (. as $broken
                   | if .broken == "throttled" or .broken == "unavailable"
                     then $by_table[.table] | first_answer($broken.ended_ms)
                     else [($by_request[.request_id // ""], $by_handle[.handle // ""])
                           | first_answer($broken.received_ms) | select(. != null)] | min
                     end)}] as $broken
| {requests: ($requests | length),
   # A statement that appended rows is one insert, however often it was sent and asked about.
   tables: ($by_table | map_values(unique_by(.handle)
                                   | {inserts: length, rows: (map(.appended_rows) | add)})),
   broken: $broken,
   broken_by_kind: ($broken | group_by(.table)
                    | map({key: .[0].table,
                           value: (group_by(.kind) | map({key: .[0].kind, value: length}) | from_entries)})
                    | from_entries),
   unsettled: [$broken[] | select(.settled_ms == null)],
   # A request ID belongs to one insert: always the same content, and new only the first time.
   reused_request_ids: ($inserts | group_by(.request_id)
                        | map(select((unique_by(.body_sha256) | length) > 1
                                     or (map(select(.retry | not)) | length) > 1)
                              | {table: .[0].table, request_id: .[0].request_id, sent: length})),
   refused_tokens: [$requests[] | select(.status == 401) | {token, operation, received_ms}],
   unexpected_statements: [$requests[]
                           | select(.operation == "other"
                                    or (.operation == "submit"
                                        and (.keyword | IN("SELECT", "DESCRIBE", "INSERT") | not)))
                           | {operation, keyword, received_ms}],
   service_failures: [$requests[] | select(.service_failure != null) | {service_failure, received_ms}]}
