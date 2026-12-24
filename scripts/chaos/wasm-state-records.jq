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

# True when this page lists the state of BRANCHES branches, with none left unread, and the newest
# save of each is on its owner's disk and on every one of its REPLICAS replicas.
def wasm_saves_copied($branches; $replicas):
    [.units[].wasm.branches[].checkpoint | select(. != null)] as $saves
    | .outcome == "page" and .continuation == null
      and ([.units[].wasm.checkpoints.total] | add) == $branches
      and all(.units[]; .wasm.checkpoints.failed == 0)
      and ($saves | length) == $branches
      and all($saves[]; .published_revision as $newest
              | $newest != null and (.latest_save_failed | not)
                and .persisted_revision == $newest
                and (.replicas | length) == $replicas
                and all(.replicas[]; .replicated_revision == $newest));
