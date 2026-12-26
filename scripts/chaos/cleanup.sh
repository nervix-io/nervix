#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat >&2 <<'EOF'
usage: cleanup.sh --run-id RUN_ID [--evidence DIR] [--quiet]

Remove only Docker containers, networks, and volumes carrying the exact
io.nervix.chaos.run label for RUN_ID, then confirm that none is left.

--evidence DIR first captures what the run left behind into DIR: the listing
and inspection of every such resource and the last 2 MiB of each container's
log. Nothing is captured, and DIR is not created, when the run left nothing.
EOF
}

run_id=""
quiet=false
evidence_dir=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --run-id)
            [[ "$#" -ge 2 ]] || { usage; exit 2; }
            run_id="$2"
            shift 2
            ;;
        --evidence)
            [[ "$#" -ge 2 ]] || { usage; exit 2; }
            evidence_dir="$2"
            shift 2
            ;;
        --quiet)
            quiet=true
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            printf 'unknown cleanup argument: %s\n' "$1" >&2
            usage
            exit 2
            ;;
    esac
done

if [[ -z "${run_id}" ]]; then
    printf '%s\n' '--run-id is required' >&2
    usage
    exit 2
fi
if [[ ! "${run_id}" =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$ ]]; then
    printf 'invalid run id: %s\n' "${run_id}" >&2
    exit 2
fi
if ! command -v docker >/dev/null 2>&1; then
    printf '%s\n' 'docker is required for chaos cleanup' >&2
    exit 2
fi
if ! command -v timeout >/dev/null 2>&1; then
    printf '%s\n' 'GNU timeout is required for chaos cleanup' >&2
    exit 2
fi
if [[ -n "${evidence_dir}" ]] && ! command -v jq >/dev/null 2>&1; then
    printf '%s\n' 'jq is required to record chaos cleanup evidence' >&2
    exit 2
fi

label="io.nervix.chaos.run=${run_id}"
containers_output="$(timeout --foreground --kill-after=5s 30s \
    docker container ls --all --quiet --filter "label=${label}")" \
    || { printf '%s\n' 'could not list chaos containers' >&2; exit 1; }
networks_output="$(timeout --foreground --kill-after=5s 30s \
    docker network ls --quiet --filter "label=${label}")" \
    || { printf '%s\n' 'could not list chaos networks' >&2; exit 1; }
volumes_output="$(timeout --foreground --kill-after=5s 30s \
    docker volume ls --quiet --filter "label=${label}")" \
    || { printf '%s\n' 'could not list chaos volumes' >&2; exit 1; }

containers=()
networks=()
volumes=()
if [[ -n "${containers_output}" ]]; then
    mapfile -t containers <<<"${containers_output}"
fi
if [[ -n "${networks_output}" ]]; then
    mapfile -t networks <<<"${networks_output}"
fi
if [[ -n "${volumes_output}" ]]; then
    mapfile -t volumes <<<"${volumes_output}"
fi

status=0
# The iceberg-commit-drop scenario keeps each node's temporary files, and the slow-replica scenario
# each node's database, on a filesystem of the run's own (storage-faults.sh), mounted on the host as
# <artifact root>/<run id>/storage/<host>. Every such filesystem the host's mount table holds is
# thawed before any container is removed, since a frozen filesystem holds every process that writes
# to it, and is unmounted and removed once the run's containers are gone.
cleanup_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tool-images.sh
source "${cleanup_dir}/tool-images.sh"
storage_dirs=()
if [[ -r /proc/self/mountinfo ]]; then
    mapfile -t storage_dirs < <(awk -v run="/${run_id}/storage/" '
        {
            mount_point = $5
            gsub(/\\040/, " ", mount_point)
            position = index(mount_point, run)
            if (position > 0) {
                print substr(mount_point, 1, position + length(run) - 2)
            }
        }' /proc/self/mountinfo | sort -u)
fi
# Runs storage-faults.sh COMMAND over DIRECTORY, and names what failed with the helper's output.
storage_command() {
    local command="$1"
    local outcome="$2"
    local directory="$3"
    local output
    output="$(mktemp)"
    local command_status=0
    "${cleanup_dir}/storage-faults.sh" "${command}" --run-id "${run_id}" --image "${chaos_storage_image}" \
        --directory "${directory}" --output "${output}" >/dev/null 2>&1 || command_status=$?
    if ((command_status != 0)); then
        printf 'the storage under %s could not be %s:\n' "${directory}" "${outcome}" >&2
        cat "${output}" >&2
    fi
    rm -f "${output}"
    return "${command_status}"
}
storage_status=0
for storage_dir in ${storage_dirs[@]+"${storage_dirs[@]}"}; do
    storage_command heal thawed "${storage_dir}" || storage_status=1
done
# Pumba runs tc and iptables in sidecars that join a target's network namespace and carry only
# Pumba's own label. One left by an interrupted injector is owned through the container it joined.
sidecars=()
if ((${#containers[@]} > 0)); then
    mapfile -t pumba_sidecars < <(timeout --foreground --kill-after=5s 30s \
        docker container ls --all --quiet --filter label=com.gaiaadm.pumba.skip=true)
    for sidecar_id in "${pumba_sidecars[@]}"; do
        network_mode="$(timeout --foreground --kill-after=5s 20s \
            docker inspect --format '{{.HostConfig.NetworkMode}}' "${sidecar_id}" 2>/dev/null || true)"
        for container_id in "${containers[@]}"; do
            if [[ "${network_mode}" == "container:${container_id}"* ]]; then
                sidecars+=("${sidecar_id}")
                break
            fi
        done
    done
fi

# Captures what the run left behind before anything is removed. Every Docker call is bounded, and
# each container keeps at most the last 2 MiB of its log.
capture_evidence() {
    mkdir -p "${evidence_dir}/logs"
    timeout --foreground --kill-after=5s 30s docker container ls --all --no-trunc \
        --filter "label=${label}" --format '{{json .}}' >"${evidence_dir}/containers.ndjson" 2>&1 || true
    local inspected=(${containers[@]+"${containers[@]}"} ${sidecars[@]+"${sidecars[@]}"})
    if ((${#inspected[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s docker inspect "${inspected[@]}" \
            >"${evidence_dir}/containers.json" 2>&1 || true
        local container_id container_name
        for container_id in "${inspected[@]}"; do
            container_name="$(timeout --foreground --kill-after=5s 20s \
                docker inspect --format '{{.Name}}' "${container_id}" 2>/dev/null || true)"
            container_name="${container_name#/}"
            timeout --foreground --kill-after=5s 30s docker logs --timestamps "${container_id}" 2>&1 \
                | tail -c 2097152 >"${evidence_dir}/logs/${container_name:-${container_id:0:12}}.log" || true
        done
    fi
    if ((${#networks[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s docker network inspect "${networks[@]}" \
            >"${evidence_dir}/networks.json" 2>&1 || true
    fi
    if ((${#volumes[@]} > 0)); then
        timeout --foreground --kill-after=5s 30s docker volume inspect "${volumes[@]}" \
            >"${evidence_dir}/volumes.json" 2>&1 || true
    fi
}

left_behind=$((${#containers[@]} + ${#sidecars[@]} + ${#networks[@]} + ${#volumes[@]}))
if [[ -n "${evidence_dir}" ]] && ((left_behind > 0)); then
    capture_evidence
fi

if ((${#sidecars[@]} > 0)); then
    timeout --foreground --kill-after=5s 60s docker container rm --force "${sidecars[@]}" \
        >/dev/null || status=$?
fi
if ((${#containers[@]} > 0)); then
    for container_id in "${containers[@]}"; do
        paused="$(timeout --foreground --kill-after=5s 20s \
            docker inspect --format '{{.State.Paused}}' "${container_id}")" || status=1
        if [[ "${paused:-}" == true ]]; then
            timeout --foreground --kill-after=5s 20s docker unpause "${container_id}" \
                >/dev/null || status=1
        fi
    done
    timeout --foreground --kill-after=5s 60s docker container rm --force "${containers[@]}" \
        >/dev/null || status=$?
fi
if ((${#networks[@]} > 0)); then
    timeout --foreground --kill-after=5s 30s docker network rm "${networks[@]}" \
        >/dev/null || status=$?
fi
if ((${#volumes[@]} > 0)); then
    timeout --foreground --kill-after=5s 30s docker volume rm "${volumes[@]}" \
        >/dev/null || status=$?
fi

# The removal is confirmed by listing the label again. A container that was exiting while its
# removal ran, such as one started with --rm by a controller that has just stopped, can still hold
# the network it was attached to, so whatever is left is removed again, in at most three rounds two
# seconds apart. Only what the last listing finds fails the cleanup; a removal error in an earlier
# round does not, when nothing is left.
remaining_containers=0
remaining_networks=0
remaining_volumes=0
removal_rounds=0
if ((left_behind > 0)); then
    listing_failed=false
    for removal_rounds in 1 2 3; do
        left_containers="$(timeout --foreground --kill-after=5s 30s \
            docker container ls --all --quiet --filter "label=${label}")" || listing_failed=true
        left_networks="$(timeout --foreground --kill-after=5s 30s \
            docker network ls --quiet --filter "label=${label}")" || listing_failed=true
        left_volumes="$(timeout --foreground --kill-after=5s 30s \
            docker volume ls --quiet --filter "label=${label}")" || listing_failed=true
        remaining_containers="$(grep -c . <<<"${left_containers}" || true)"
        remaining_networks="$(grep -c . <<<"${left_networks}" || true)"
        remaining_volumes="$(grep -c . <<<"${left_volumes}" || true)"
        if ((remaining_containers + remaining_networks + remaining_volumes == 0 || removal_rounds == 3)); then
            break
        fi
        sleep 2
        if ((remaining_containers > 0)); then
            mapfile -t leftover_ids <<<"${left_containers}"
            timeout --foreground --kill-after=5s 60s docker container rm --force "${leftover_ids[@]}" \
                >/dev/null 2>&1 || true
        fi
        if ((remaining_networks > 0)); then
            mapfile -t leftover_ids <<<"${left_networks}"
            timeout --foreground --kill-after=5s 30s docker network rm "${leftover_ids[@]}" \
                >/dev/null 2>&1 || true
        fi
        if ((remaining_volumes > 0)); then
            mapfile -t leftover_ids <<<"${left_volumes}"
            timeout --foreground --kill-after=5s 30s docker volume rm "${leftover_ids[@]}" \
                >/dev/null 2>&1 || true
        fi
    done
    if [[ "${listing_failed}" == true ]] \
        || ((remaining_containers + remaining_networks + remaining_volumes > 0)); then
        printf 'chaos cleanup left run=%s containers=%d networks=%d volumes=%d\n' \
            "${run_id}" "${remaining_containers}" "${remaining_networks}" "${remaining_volumes}" >&2
        status=1
    else
        status=0
    fi
fi

# The run's containers are gone, so no process holds its storage any more.
for storage_dir in ${storage_dirs[@]+"${storage_dirs[@]}"}; do
    storage_command release released "${storage_dir}" || storage_status=1
done
if ((storage_status != 0)); then
    status=1
fi

if [[ -n "${evidence_dir}" ]] && ((left_behind > 0)); then
    jq -n \
        --arg run_id "${run_id}" \
        --argjson containers "${#containers[@]}" \
        --argjson sidecars "${#sidecars[@]}" \
        --argjson networks "${#networks[@]}" \
        --argjson volumes "${#volumes[@]}" \
        --argjson remaining_containers "${remaining_containers}" \
        --argjson remaining_networks "${remaining_networks}" \
        --argjson remaining_volumes "${remaining_volumes}" \
        --argjson removal_rounds "${removal_rounds}" \
        --argjson exit_code "${status}" \
        '{run_id: $run_id, containers: $containers, pumba_sidecars: $sidecars, networks: $networks,
          volumes: $volumes, removal_rounds: $removal_rounds,
          remaining: {containers: $remaining_containers, networks: $remaining_networks,
                      volumes: $remaining_volumes},
          exit_code: $exit_code}' >"${evidence_dir}/cleanup.json"
fi

if [[ "${quiet}" != true ]]; then
    printf 'chaos cleanup run=%s containers=%d pumba_sidecars=%d networks=%d volumes=%d storages=%d\n' \
        "${run_id}" "${#containers[@]}" "${#sidecars[@]}" "${#networks[@]}" "${#volumes[@]}" "${#storage_dirs[@]}"
fi

exit "${status}"
