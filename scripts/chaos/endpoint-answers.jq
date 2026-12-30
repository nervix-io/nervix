# What the endpoint's answer to one post says about its request, read from a line of the ledger that
# endpoint-client.py writes in its posts mode. Included by the scenarios that judge every answer.
#
# A request the endpoint let in has an answer with an outcome in its body: completed, failed when the
# graph refused its record, or unknown when the endpoint could not learn how it ended. A request the
# endpoint did not take is refused: with 503 and not_admitted, with 404 once a stop withdrew the
# route, and with a 503 that has no body while a route is published that no ingestor serves yet.
def answer:
    if .status == null then "unanswered"
    elif .status == 200 and .outcome.outcome == "completed" then "completed"
    elif .status == 404 then "refused"
    elif .status == 503 and (.body_bytes == 0 or .outcome.outcome == "not_admitted") then "refused"
    elif .outcome.outcome == "processing_failed" then "failed"
    elif .outcome.outcome == "outcome_unknown" then "unknown"
    else "unexpected" end;

# True of a post with its answer when the endpoint let its request in.
def admitted: .answer == "completed" or .answer == "failed" or .answer == "unknown";
