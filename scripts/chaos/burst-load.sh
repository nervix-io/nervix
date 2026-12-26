#!/usr/bin/env bash
# Sourced by a scenario that drives a source with a burst load instead of the paced one. Owns the
# burst load shape: a backlog of payloads produced to a topic with one kcat call, so the payloads
# wait in the broker together and the ingestor reads them at once, and the reconstruction of the
# source's accepted-input ledger from its topic. The paced loads keep one record per interval
# (continuous-load.sh); a burst has no interval and so no pacing verdict. Its records arrive at
# once by design, which is what fills a domain's buffers when something is taken away.
#
# A burst can also arrive one payload after another, as fast as one kcat call per payload produces
# them. An ingestor with room for a few payloads in flight then takes each as a batch of its own.
#
# And a burst can be held: its producer starts and connects first, and sends the payloads only when
# the scenario releases them. Starting a container takes a second or more, and a held burst has that
# behind it, so several bursts and a statement can meet in the product within some tens of
# milliseconds.
#
# A payload line of a burst fixture is one Kafka message: one record, or a JSON array of records
# that the ingestor's codec unfolds. Every record carries an event_id that no other record of the
# run carries, like every fixture the ledger verifiers judge.

# The number of the burst NAME produces next, or is producing.
burst_load_next() {
    local bursts="${artifact_dir}/traffic/$1-bursts.ndjson"
    local burst=1
    if [[ -s "${bursts}" ]]; then
        burst=$(($(wc -l <"${bursts}") + 1))
    fi
    printf '%s\n' "${burst}"
}

# Prints the payloads of FIXTURE, once the file RELEASE exists where one is named. Prints none when
# the run's time ends first.
burst_load_payloads() {
    local fixture="$1"
    local release="$2"
    while [[ -n "${release}" && ! -e "${release}" ]]; do
        ((SECONDS < overall_deadline)) || return 1
        sleep 0.02
    done
    cat "${fixture}"
}

# True once the producer of the held burst that NAME is producing waits for its payloads.
burst_load_holds() {
    grep -Fxqs 'holding the payloads' \
        "${artifact_dir}/traffic/$1-burst-$(burst_load_next "$1").stderr"
}

# Produces every line of FIXTURE as one Kafka message to TOPIC, as burst NAME: at-once with one kcat
# call, the default ARRIVAL, one-by-one with a call for each line, or held with one call that sends
# them when the file RELEASE appears. The topic's end offset must advance by exactly the fixture's
# lines. Each burst appends its record to traffic/NAME-bursts.ndjson, and the first burst of NAME
# declares the load in the manifest as a load of shape burst. A producer that fails, or a topic that
# took another count, fails the burst.
burst_load_produce() {
    local name="$1"
    local topic="$2"
    local fixture="$3"
    local arrival="${4:-at-once}"
    local release="${5:-}"
    local producer=(kcat -b broker:9092 -P -t "${topic}")
    if [[ "${arrival}" == one-by-one ]]; then
        # The loop runs in the container, so its expansions belong to that shell.
        # shellcheck disable=SC2016
        producer=(compose run --rm --no-deps -T --entrypoint /bin/sh kcat -c
            'while IFS= read -r payload; do
                printf "%s\n" "${payload}" | kcat -b broker:9092 -P -t "$1" || exit 1
            done' producer "${topic}")
    elif [[ "${arrival}" == held ]]; then
        [[ -n "${release}" ]] || { printf 'the held burst %s names no release\n' "${name}" >&2; return 1; }
        # shellcheck disable=SC2016
        producer=(compose run --rm --no-deps -T --entrypoint /bin/sh kcat -c
            'printf "holding the payloads\n" >&2; exec kcat -b broker:9092 -P -t "$1"' producer "${topic}")
    fi
    local bursts="${artifact_dir}/traffic/${name}-bursts.ndjson"
    local burst
    burst="$(burst_load_next "${name}")"
    local payloads records
    payloads="$(wc -l <"${fixture}")"
    records="$(jq -s 'map(if type == "array" then length else 1 end) | add // 0' "${fixture}")" \
        || { printf 'burst %s holds a payload that is not JSON\n' "${name}" >&2; return 1; }
    ((payloads > 0)) || { printf 'burst %s has no payload\n' "${name}" >&2; return 1; }
    local before after
    before="$(topic_end_offset "${topic}")" || return 1
    [[ "${before}" =~ ^[0-9]+$ ]] || { printf 'the end offset of %s could not be read before burst %s\n' "${topic}" "${name}" >&2; return 1; }
    local started_ms ended_ms producer_status=0
    started_ms="$(epoch_ms)"
    "${producer[@]}" < <(burst_load_payloads "${fixture}" "${release}") \
        >"${artifact_dir}/traffic/${name}-burst-${burst}.stdout" \
        2>"${artifact_dir}/traffic/${name}-burst-${burst}.stderr" || producer_status=$?
    ended_ms="$(epoch_ms)"
    after="$(topic_end_offset "${topic}")" || return 1
    [[ "${after}" =~ ^[0-9]+$ ]] || { printf 'the end offset of %s could not be read after burst %s\n' "${topic}" "${name}" >&2; return 1; }
    jq -nc --arg name "${name}" --arg topic "${topic}" --argjson burst "${burst}" \
        --arg arrival "${arrival}" --argjson payloads "${payloads}" --argjson records "${records}" \
        --argjson before "${before}" --argjson after "${after}" \
        --argjson producer_exit "${producer_status}" \
        --argjson started_ms "${started_ms}" --argjson ended_ms "${ended_ms}" \
        --arg fixture "${fixture#"${artifact_dir}/"}" \
        '{load: $name, burst: $burst, topic: $topic, fixture: $fixture, arrival: $arrival, payloads: $payloads,
          records: $records, offset_before: $before, offset_after: $after,
          producer_exit: $producer_exit, started_ms: $started_ms, ended_ms: $ended_ms}' >>"${bursts}"
    if ((burst == 1)); then
        # The dollars in this jq filter are jq variables, not shell expansion.
        # shellcheck disable=SC2016
        update_manifest '.loads += [{service: $name, topic: $topic, shape: "burst",
                                     bursts: ("traffic/" + $name + "-bursts.ndjson")}]' \
            --arg name "${name}" --arg topic "${topic}"
    fi
    if ((producer_status != 0)); then
        printf 'burst %s of %s: its producer exited %d; see traffic/%s-burst-%d.stderr\n' \
            "${burst}" "${name}" "${producer_status}" "${name}" "${burst}" >&2
        return 1
    fi
    if ((after - before != payloads)); then
        printf 'burst %s of %s: %s took %d payloads, expected %d\n' \
            "${burst}" "${name}" "${topic}" "$((after - before))" "${payloads}" >&2
        return 1
    fi
}

# Reads every message partition 0 of TOPIC holds through its current end offset into FILE, in the
# broker's order. Fails, and says why, when the broker does not give all of them.
burst_load_read_topic() {
    local topic="$1"
    local file="$2"
    local end_offset
    end_offset="$(topic_end_offset "${topic}")" || return 1
    [[ "${end_offset}" =~ ^[0-9]+$ ]] || { printf 'the end offset of %s could not be read\n' "${topic}" >&2; return 1; }
    if ((end_offset > 0)); then
        kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end_offset}" \
            >"${file}" 2>"${file%.ndjson}.stderr" || return 1
    else
        : >"${file}"
    fi
    [[ "$(wc -l <"${file}")" -eq "${end_offset}" ]] \
        || { printf '%s holds %d payloads, but %d were read\n' "${topic}" "${end_offset}" "$(wc -l <"${file}")" >&2; return 1; }
}

# Reconstructs the accepted-input ledger of burst load NAME from its TOPIC: every payload the topic
# holds through its current end offset, as the broker stored it in traffic/NAME-payloads.ndjson, and
# every record they hold in OUTPUT, an array payload unfolded in its order. The producer's own report
# is never the ledger: the broker decides what was accepted.
burst_load_accepted() {
    local name="$1"
    local topic="$2"
    local output="$3"
    local payloads="${artifact_dir}/traffic/${name}-payloads.ndjson"
    burst_load_read_topic "${topic}" "${payloads}" || return 1
    jq -c 'if type == "array" then .[] else . end' "${payloads}" >"${output}" \
        || { printf '%s holds a payload that is not JSON\n' "${topic}" >&2; return 1; }
}

# The offset consumer GROUP committed on partition 0 of TOPIC, or -1 while it has none. A source has
# confirmed everything it read from TOPIC once this reaches the topic's end offset. The broker's tool
# lists no partition of a group whose readers are all gone and which committed nothing: it says that
# the group has no active members, or that it does not exist, and exits with status zero.
burst_load_committed() {
    local group="$1"
    local topic="$2"
    local output
    output="$(broker_offset_query /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server broker:9092 --group "${group}" --describe 2>&1)" || return 1
    awk -v topic="${topic}" -v named="Consumer group '${group}' " '
        $2 == topic && $3 == "0" { found = 1; offset = ($4 == "-") ? -1 : $4 }
        index($0, named "has no active members.") || index($0, named "does not exist.") { unread = 1 }
        END {
            if (found) { print offset } else if (unread) { print -1 } else { exit 1 }
        }
    ' <<<"${output}"
}
