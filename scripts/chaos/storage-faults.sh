#!/usr/bin/env bash
set -euo pipefail

# Owns the storage stall a chaos run injects: a filesystem of its own for one directory of a node,
# such as its temporary files or its database, frozen and thawed through the kernel. Each filesystem
# is an ext4 image under the run's storage directory, mounted through a loop device by a privileged
# helper container of the pinned storage image, and shared with the host by mount propagation, so a
# node container binds its `node` directory as that directory of the node. Freezing it holds every
# write to it, a file's removal included, inside the kernel until it is thawed: the node's process is
# not touched, and nothing is added to the image. The `probe` directory beside `node` belongs to the
# runner, which proves a thaw by writing there, never in the node's directory.
#
# A freeze is proven by the kernel refusing a second freeze of the same filesystem as busy, and a
# thaw by the kernel refusing a second thaw as invalid, followed by a write and a removal in the
# probe directory. Every command records the helper's output in its --output file.

usage() {
    cat >&2 <<'EOF'
usage:
  storage-faults.sh preflight --run-id RUN_ID --image IMAGE --probe IMAGE --directory DIR --output DIR
  storage-faults.sh prepare --run-id RUN_ID --image IMAGE --directory DIR --name NAME --owner UID:GID \
                            [--size-mib MIB] --output FILE
  storage-faults.sh freeze --run-id RUN_ID --image IMAGE --directory DIR --name NAME --output FILE
  storage-faults.sh thaw --run-id RUN_ID --image IMAGE --directory DIR --name NAME --output FILE
  storage-faults.sh heal --run-id RUN_ID --image IMAGE --directory DIR --output FILE
  storage-faults.sh release --run-id RUN_ID --image IMAGE --directory DIR --output FILE
EOF
}

bounded() {
    local seconds="$1"
    shift
    timeout --foreground --kill-after=5s "${seconds}s" "$@"
}

command_name="${1:-}"
[[ -n "${command_name}" ]] || { usage; exit 2; }
shift
run_id=""
storage_image=""
probe_image=""
directory=""
name=""
owner=""
# The size of each filesystem unless --size-mib names another: room for a few kilobytes of staged
# files beside the few megabytes ext4 needs of its own.
size_mib=64
output=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --run-id | --image | --probe | --directory | --name | --owner | --size-mib | --output)
            [[ "$#" -ge 2 ]] || { usage; exit 2; }
            case "$1" in
                --run-id) run_id="$2" ;;
                --image) storage_image="$2" ;;
                --probe) probe_image="$2" ;;
                --directory) directory="$2" ;;
                --name) name="$2" ;;
                --owner) owner="$2" ;;
                --size-mib) size_mib="$2" ;;
                --output) output="$2" ;;
            esac
            shift 2
            ;;
        *)
            printf 'unknown storage-faults argument: %s\n' "$1" >&2
            usage
            exit 2
            ;;
    esac
done
[[ "${run_id}" =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$ ]] || { printf 'invalid run id: %s\n' "${run_id}" >&2; exit 2; }
[[ -n "${storage_image}" && -n "${directory}" && -n "${output}" ]] || { usage; exit 2; }
[[ "${directory}" == /* ]] || { printf 'the storage directory must be absolute: %s\n' "${directory}" >&2; exit 2; }
if [[ -n "${name}" ]]; then
    [[ "${name}" =~ ^[a-z0-9][a-z0-9-]{0,31}$ ]] || { printf 'invalid storage name: %s\n' "${name}" >&2; exit 2; }
fi
[[ "${size_mib}" =~ ^[1-9][0-9]{0,4}$ ]] || { printf 'invalid storage size in MiB: %s\n' "${size_mib}" >&2; exit 2; }

run_label="io.nervix.chaos.run=${run_id}"

# Runs SCRIPT in a privileged helper of the storage image that sees DIRECTORY at /storage with
# shared propagation, so a mount it makes there appears on the host and in every container that
# binds a path below it afterwards. ARGS reach the script as $1, $2 and so on.
storage_helper() {
    local seconds="$1"
    local script="$2"
    shift 2
    bounded "${seconds}" docker run --rm --privileged --network none \
        --label "${run_label}" --label io.nervix.chaos.role=fault \
        --volume "${directory}:/storage:rshared" \
        --entrypoint /bin/sh "${storage_image}" -c "${script}" storage-helper "$@"
}

# True when PATH is a mount point on the host: its device differs from its parent's.
host_mount_point() {
    local path="$1"
    [[ -d "${path}" ]] || return 1
    [[ "$(stat -c %d "${path}")" != "$(stat -c %d "${path}/..")" ]]
}

# Creates the filesystem NAME: an ext4 image of SIZE_MIB, mounted at DIRECTORY/NAME with its node
# directory owned by OWNER and its probe directory owned by root.
prepare() {
    [[ -n "${name}" && "${owner}" =~ ^[0-9]+:[0-9]+$ ]] || { usage; exit 2; }
    mkdir -p "${directory}"
    local status=0
    # The dollars in this script belong to the helper's shell. A privileged container sees the
    # host's device nodes as they were when it started, so a loop device the kernel adds for this
    # mount has no node in it yet: the helper creates the node of the free device first. Another
    # mount can take that device in between, so the attachment is tried again, at most five times.
    # shellcheck disable=SC2016
    storage_helper 120 '
        set -eu
        image="/storage/$1.img"
        mount_point="/storage/$1"
        truncate -s "$2M" "${image}"
        mkfs.ext4 -q -F "${image}"
        mkdir -p "${mount_point}"
        attempt=1
        until device="$(losetup --find)" \
            && { [ -b "${device}" ] || mknod "${device}" b 7 "${device#/dev/loop}"; } \
            && mount -o loop,noatime "${image}" "${mount_point}"; do
            [ "${attempt}" -lt 5 ] || exit 1
            attempt=$((attempt + 1))
            sleep 1
        done
        mkdir -p "${mount_point}/node" "${mount_point}/probe"
        chown "$3" "${mount_point}/node"
        findmnt --noheadings --output SOURCE,FSTYPE,OPTIONS "${mount_point}"
    ' "${name}" "${size_mib}" "${owner}" >"${output}" 2>&1 || status=$?
    ((status == 0)) || { printf 'the storage %s could not be prepared; see %s\n' "${name}" "${output}" >&2; exit 1; }
    host_mount_point "${directory}/${name}" \
        || { printf 'the storage %s is not mounted on the host: its mount did not propagate\n' "${name}" >&2; exit 1; }
}

# Freezes the filesystem NAME, and proves it: the kernel refuses a second freeze as busy.
freeze() {
    [[ -n "${name}" ]] || { usage; exit 2; }
    local status=0
    # shellcheck disable=SC2016
    storage_helper 60 '
        set -u
        mount_point="/storage/$1"
        fsfreeze --freeze "${mount_point}" || { echo "freeze failed"; exit 3; }
        echo "frozen"
        if fsfreeze --freeze "${mount_point}" 2>/tmp/second; then
            echo "a second freeze was accepted"
            exit 4
        fi
        cat /tmp/second
        grep -q "Device or resource busy" /tmp/second || exit 5
        echo "proven: a second freeze was refused as busy"
    ' "${name}" >"${output}" 2>&1 || status=$?
    ((status == 0)) || { printf 'the storage %s was not proven frozen; see %s\n' "${name}" "${output}" >&2; exit 1; }
}

# Thaws the filesystem NAME, and proves it: the kernel refuses a second thaw as invalid, and a file
# is written and removed in its probe directory.
thaw() {
    [[ -n "${name}" ]] || { usage; exit 2; }
    local status=0
    # shellcheck disable=SC2016
    storage_helper 60 '
        set -u
        mount_point="/storage/$1"
        fsfreeze --unfreeze "${mount_point}" || { echo "thaw failed"; exit 3; }
        echo "thawed"
        if fsfreeze --unfreeze "${mount_point}" 2>/tmp/second; then
            echo "a second thaw was accepted"
            exit 4
        fi
        cat /tmp/second
        grep -q "Invalid argument" /tmp/second || exit 5
        echo probe >"${mount_point}/probe/thawed" || exit 6
        rm "${mount_point}/probe/thawed" || exit 7
        echo "proven: a second thaw was refused, and the probe directory takes a write and a removal"
    ' "${name}" >"${output}" 2>&1 || status=$?
    ((status == 0)) || { printf 'the storage %s was not proven thawed; see %s\n' "${name}" "${output}" >&2; exit 1; }
}

# Thaws every filesystem of the run that is mounted and frozen. Thawing a filesystem that is not
# frozen is refused as invalid, which is no failure here; a thaw never waits.
heal() {
    [[ -d "${directory}" ]] || { : >"${output}"; return 0; }
    local status=0
    # shellcheck disable=SC2016
    storage_helper 60 '
        set -u
        failed=0
        for image in /storage/*.img; do
            [ -e "${image}" ] || continue
            mount_point="${image%.img}"
            findmnt --noheadings "${mount_point}" >/dev/null 2>&1 || { echo "${mount_point}: not mounted"; continue; }
            if fsfreeze --unfreeze "${mount_point}" 2>/tmp/thaw; then
                echo "${mount_point}: thawed"
            elif grep -q "Invalid argument" /tmp/thaw; then
                echo "${mount_point}: not frozen"
            else
                cat /tmp/thaw
                echo "${mount_point}: could not be thawed"
                failed=1
            fi
        done
        exit "${failed}"
    ' >"${output}" 2>&1 || status=$?
    ((status == 0)) || { printf 'a storage of the run could not be thawed; see %s\n' "${output}" >&2; exit 1; }
}

# Thaws, unmounts and removes every filesystem of the run, then the storage directory itself.
release() {
    [[ -d "${directory}" ]] || { : >"${output}"; return 0; }
    local status=0
    # shellcheck disable=SC2016
    storage_helper 120 '
        set -u
        failed=0
        for image in /storage/*.img; do
            [ -e "${image}" ] || continue
            mount_point="${image%.img}"
            if findmnt --noheadings "${mount_point}" >/dev/null 2>&1; then
                fsfreeze --unfreeze "${mount_point}" 2>/dev/null || true
                if umount "${mount_point}"; then
                    echo "${mount_point}: unmounted"
                else
                    echo "${mount_point}: could not be unmounted"
                    failed=1
                    continue
                fi
            fi
            rm -f "${image}"
            rmdir "${mount_point}" 2>/dev/null || true
            echo "${image}: removed"
        done
        exit "${failed}"
    ' >"${output}" 2>&1 || status=$?
    ((status == 0)) || { printf 'a storage of the run could not be released; see %s\n' "${output}" >&2; exit 1; }
    rmdir "${directory}" 2>/dev/null || true
}

# Proves on this Docker worker that the stall takes effect and heals: a filesystem is prepared and
# mounted with propagation, a file is written in its node directory by an unprivileged container of
# the probe image, and while the filesystem is frozen that container's removal of the file waits;
# once it is thawed, the removal completes.
preflight() {
    [[ -n "${probe_image}" ]] || { usage; exit 2; }
    local evidence="${output}"
    mkdir -p "${evidence}"
    name=preflight
    owner=0:0
    local directory_output="${output}"
    output="${evidence}/prepare.txt"
    prepare
    local probe_status=0
    bounded 60 docker run --rm --network none --label "${run_label}" --label io.nervix.chaos.role=fault \
        --volume "${directory}/preflight/node:/stage" --entrypoint /bin/sh "${probe_image}" \
        -c 'echo staged >/stage/file' >"${evidence}/write.txt" 2>&1 || probe_status=$?
    if ((probe_status != 0)); then
        output="${evidence}/release.txt"
        release || true
        printf 'the preflight could not write in its storage; see %s/write.txt\n' "${directory_output}" >&2
        exit 1
    fi
    output="${evidence}/freeze.txt"
    freeze
    local remover="${run_id}-storage-preflight"
    bounded 60 docker run --detach --name "${remover}" --network none --label "${run_label}" \
        --label io.nervix.chaos.role=fault --volume "${directory}/preflight/node:/stage" \
        --entrypoint /bin/sh "${probe_image}" -c 'rm /stage/file && echo removed' \
        >"${evidence}/remover.txt" 2>&1 || true
    sleep 3
    local held=false
    if [[ "$(bounded 20 docker inspect --format '{{.State.Running}}' "${remover}" 2>/dev/null)" == true \
        && -e "${directory}/preflight/node/file" ]]; then
        held=true
    fi
    output="${evidence}/thaw.txt"
    thaw
    local removed=false
    local waited
    for waited in 1 2 3 4 5 6 7 8 9 10; do
        if [[ "$(bounded 20 docker inspect --format '{{.State.Running}} {{.State.ExitCode}}' "${remover}" 2>/dev/null)" == 'false 0' \
            && ! -e "${directory}/preflight/node/file" ]]; then
            removed=true
            break
        fi
        sleep 1
    done
    bounded 30 docker logs "${remover}" >"${evidence}/remover.log" 2>&1 || true
    bounded 30 docker rm --force "${remover}" >/dev/null 2>&1 || true
    output="${evidence}/release.txt"
    release
    jq -n --argjson held "${held}" --argjson removed "${removed}" \
        '{held_while_frozen: $held, removed_after_thaw: $removed}' >"${evidence}/result.json"
    [[ "${held}" == true && "${removed}" == true ]] \
        || { printf 'a frozen storage did not hold a removal until its thaw; see %s/result.json\n' "${directory_output}" >&2; exit 1; }
}

case "${command_name}" in
    preflight) preflight ;;
    prepare) prepare ;;
    freeze) freeze ;;
    thaw) thaw ;;
    heal) heal ;;
    release) release ;;
    *)
        usage
        exit 2
        ;;
esac
