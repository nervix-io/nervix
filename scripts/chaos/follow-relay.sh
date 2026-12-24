#!/bin/sh
set -u

# Follows one relay through the sessions of one node with the packaged CLI, and stamps every line the
# CLI prints with this container's clock, which is the host's, in Unix nanoseconds. A row of the
# relay is one line.
#
# The subscription is opened once and never again. Rows that pass while no subscription is open are
# gone, so a follow that ends is over: the last line says so, and what was printed before it is
# everything this subscriber received.
nervix-cli --server "http://${CHAOS_SUBSCRIBER_HOST}:47391" --domain "${CHAOS_SUBSCRIBER_DOMAIN}" \
    --password "${NERVIX_PASSWORD}" \
    subscribe "${CHAOS_SUBSCRIBER_NAME}" "${CHAOS_SUBSCRIBER_RELAY}" --blocking 2>&1 \
    | while IFS= read -r line; do
        printf '%s %s\n' "$(date +%s%N)" "${line}"
    done
printf '%s subscriber: the follow ended\n' "$(date +%s%N)"
