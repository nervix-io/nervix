# Reassembles one completed JSON Lines read for the chaos verifiers' page observations.
def wasm_state_page:
    reduce .[] as $record ({scope: "domain_node", units: []};
        if $record.outcome == "rejected" then $record
        elif $record.type == "read" then
            .entity = $record.entity | .wasm_binding = $record.wasm_binding
            | .unit_count = $record.unit_count
        elif $record.type == "unit" then .units += [$record.unit]
        elif $record.type == "branch" and .units[-1].unit == $record.unit then
            .units[-1].wasm.branches += [$record.entry]
        elif $record.type == "complete" then
            .outcome = "page" | .counts = $record.counts | .continuation = $record.continuation
        else error("unexpected WASM state record") end)
    | select(.outcome == "page" or .outcome == "rejected");
