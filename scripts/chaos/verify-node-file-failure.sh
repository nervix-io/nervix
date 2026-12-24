#!/usr/bin/env bash
set -euo pipefail

if (($# != 2)); then
    printf 'usage: %s upload|replica|restore EVIDENCE_DIR\n' "$0" >&2
    exit 2
fi

case "$1" in
    upload | replica) file='resource archive' ;;
    restore) file='staged artifact' ;;
    *) printf 'unknown node file operation: %s\n' "$1" >&2; exit 2 ;;
esac
evidence="$2"

if ! jq -e --slurpfile before "${evidence}/before.json" '
    length == 1 and .[0].Id == $before[0][0].Id
    and .[0].State.StartedAt == $before[0][0].State.StartedAt
    and .[0].State.Running == false and .[0].State.ExitCode == 1 and .[0].State.OOMKilled == false
' "${evidence}/ended.json" >/dev/null; then
    printf 'the original node process did not exit on its own with status 1\n' >&2
    exit 1
fi

container="$(jq -er '.[0].Id' "${evidence}/before.json")"
if ! jq -se --arg container "${container}" '
    all(.[]; .Type == "container" and .Actor.ID == $container)
    and ([.[] | select(.Action == "die") | .Actor.Attributes.exitCode] == ["1"])
    and all(.[]; .Action != "kill" and .Action != "oom" and .Action != "stop" and .Action != "start")
' "${evidence}/exit-events.ndjson" >/dev/null; then
    printf 'Docker did not record one spontaneous exit with status 1\n' >&2
    exit 1
fi

# A full volume can still create an empty file. The fault must reach the write owned by the
# operation, rather than rejecting the request at admission or failing to open its staging file.
if ! grep -Fq "node-owned file failed: write of ${file}: No space left on device (os error 28)" \
    "${evidence}/node.log"; then
    printf 'the fatal record did not name a full-device write of the %s\n' "${file}" >&2
    exit 1
fi
