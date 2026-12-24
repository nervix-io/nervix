#!/bin/sh
set -eu

# Publishes one fixture record after another to an MQTT topic at QoS 1, and waits an interval after
# each, until its stop file appears or the fixture ends. Then it prints how many records it published,
# its only line of output.
#
# One mosquitto_pub publishes all of them. It sends every line of its standard input as soon as it has
# read it, and exits with status zero only once the broker has acknowledged the last one. Its status is
# the load's.
interval_ms="${CHAOS_MQTT_LOAD_INTERVAL_MS}"
stop_file="/opt/chaos/traffic/${CHAOS_MQTT_LOAD_STOP_FILE}"

case "${#interval_ms}" in
    1) interval="0.00${interval_ms}" ;;
    2) interval="0.0${interval_ms}" ;;
    3) interval="0.${interval_ms}" ;;
    *)
        printf 'the load interval is at most 999 ms, not %s\n' "${interval_ms}" >&2
        exit 1
        ;;
esac

# Writes the records to publish to standard output, and their number to descriptor 3.
paced_records() {
    published=0
    while IFS= read -r record; do
        if [ -e "${stop_file}" ]; then
            break
        fi
        printf '%s\n' "${record}"
        published=$((published + 1))
        sleep "${interval}"
    done </opt/chaos/input.ndjson
    printf '{"published":%d}\n' "${published}" >&3
}

{
    paced_records | mosquitto_pub -h mqtt -V 5 -i kept-records-load -q 1 -t "${CHAOS_MQTT_TOPIC}" -l >&2
} 3>&1
