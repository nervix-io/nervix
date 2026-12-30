# What the ledger of snowflake-front.py says about the inserts of a snowflake-appends run, and about
# every request that should not have been there. The ledger is the input, read with -n.
#
# An insert begins when the front receives its first submission. It is settled once its emitter knows
# how it ended. The service took every insert that has a handle, and the first whole answer that states
# its rows, or that it failed, settles it. An insert the front refused has none and appended nothing.
# Its rows go out again in a new insert, so the next one of the same table that is settled settles it
# as well.
def settles: .ending == "sent" and .operation != "cancel" and (.appended_rows != null or .status == 422);
def lines_by(key): map(select(key != null)) | group_by(key) | map({key: (.[0] | key), value: .}) | from_entries;

[inputs | select(.kind == "request")] as $requests
| [$requests[] | select(.operation == "submit" and .keyword == "INSERT")] as $submissions
| [$requests[] | select(settles)] as $answers
| ($answers | lines_by(.handle) | map_values(min_by(.ended_ms))) as $answer_of
| ($answers | lines_by(.table)) as $answers_about
| [$submissions[] | select(.retry | not) | . as $first
   | {table, source, broken, received_ms}
     + if .handle == null
       then {settled_ms: ([$answers_about[.table // ""][]? | select(.received_ms >= $first.ended_ms) | .ended_ms]
                          | min),
             rows: null}
       else $answer_of[.handle] | {settled_ms: .ended_ms, rows: .appended_rows}
       end] as $inserts
| {requests: ($requests | length),
   inserts: $inserts,
   tables: ([$inserts[] | select(.rows != null)] | group_by(.table)
            | map({key: .[0].table, value: {inserts: length, rows: (map(.rows) | add)}}) | from_entries),
   broken_by_kind: ([$inserts[] | select(.broken != null)] | group_by(.table)
                    | map({key: .[0].table,
                           value: (group_by(.broken) | map({key: .[0].broken, value: length}) | from_entries)})
                    | from_entries),
   unsettled: [$inserts[] | select(.settled_ms == null)],
   # A request ID belongs to one insert: always the same content, and new only the first time.
   reused_request_ids: ($submissions | group_by(.request_id)
                        | map(select((unique_by(.body_sha256) | length) > 1
                                     or (map(select(.retry | not)) | length) > 1)
                              | {table: .[0].table, request_id: .[0].request_id, sent: length})),
   refused_tokens: [$requests[] | select(.status == 401) | {token, operation, received_ms}],
   unexpected_statements: [$requests[]
                           | select(.operation == "other"
                                    or (.operation == "submit"
                                        and (.keyword | IN("SHOW", "SELECT", "DESCRIBE", "INSERT") | not)))
                           | {operation, keyword, received_ms}],
   service_failures: [$requests[] | select(.service_failure != null) | {service_failure, received_ms}]}
