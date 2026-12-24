#!/usr/bin/env bash
# Sourced by scenarios that share a size-limited volume between a node and a holder container.
# The holder keeps the same filesystem mounted across the node's exit and restart.

held_volume_free_blocks() {
    local holder="$1"
    local mount="$2"
    local blocks
    blocks="$(run_bounded 20 docker exec "${holder}" stat -f -c '%a' "${mount}")" || return 1
    [[ "${blocks}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${blocks}"
}

# Fill until a write fails with ENOSPC and the filesystem reports zero free blocks.
held_volume_fill() {
    local holder="$1"
    local mount="$2"
    local evidence="$3"
    local status=0 free
    run_bounded 120 docker exec "${holder}" dd if=/dev/zero of="${mount}/.chaos-fill" bs=1M \
        >"${evidence}/fill.txt" 2>&1 || status=$?
    if ((status == 0)) || ! grep -Fq 'No space left on device' "${evidence}/fill.txt"; then
        printf 'filling %s did not end on a full device: %s\n' "${mount}" "$(tail -n 3 "${evidence}/fill.txt")" >&2
        return 1
    fi
    free="$(held_volume_free_blocks "${holder}" "${mount}")" || return 1
    printf '%s\n' "${free}" >"${evidence}/fill-free-blocks.txt"
    ((free == 0))
}

# Remove only the controller's fill file and prove the same filesystem can take writes again.
held_volume_heal() {
    local holder="$1"
    local mount="$2"
    local evidence="$3"
    local free
    run_bounded 30 docker exec "${holder}" rm -f "${mount}/.chaos-fill" \
        >"${evidence}/heal.txt" 2>&1 || return 1
    if run_bounded 20 docker exec "${holder}" test -e "${mount}/.chaos-fill"; then
        return 1
    fi
    free="$(held_volume_free_blocks "${holder}" "${mount}")" || return 1
    printf '%s\n' "${free}" >"${evidence}/heal-free-blocks.txt"
    ((free > 0))
}
