#!/usr/bin/env bash
set -euo pipefail

# Self-test of a run's own name server: the deployment its overlay renders, the scenarios that get
# one, the answers it is expected to give, the nodes it told that a name does not exist, and the
# start of every node in which the last one comes late. Every check runs without a product image or a
# container.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'name-server self-test failed: %s\n' "$*" >&2
    exit 1
}

# --- The deployment ------------------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_NAME_SERVER_IMAGE=name-server-image CHAOS_NAME_SERVER_ADDRESS=10.213.7.10 \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.name-server.yaml" \
    --profile tools --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the name server overlay does not render'
jq -e '
    .services as $services | $services["name-server"] as $server
    | $server.image == "name-server-image" and $server.restart == "no"
    and $server.command == ["-conf", "/etc/coredns/Corefile"]
    and $server.environment == {CHAOS_NODE_1_ADDRESS: "10.213.7.11", CHAOS_NODE_2_ADDRESS: "10.213.7.12"}
    and $server.labels == {"io.nervix.chaos.run": "self-test", "io.nervix.chaos.role": "name-server"}
    and $server.networks.chaos.ipv4_address == "10.213.7.10"
    and ([$server.volumes[] | {target, read_only}] == [{target: "/etc/coredns/Corefile", read_only: true}])
    and all($services["nervix-1", "nervix-2", "nervix-3"];
        .dns == ["10.213.7.10"] and .dns_search == ["."] and (.environment | has("NERVIX_NODE_ID")))
    and all($services | to_entries[] | select(.key | test("^nervix-[123]$") | not); .value | has("dns") | not)
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail 'the overlay does not give the nodes, and only them, the name server at its address'

corefile="${chaos_dir}/fixtures/name-server.corefile"
for name in nervix-1 nervix-2; do
    grep -Eq "^${name}:53 |^nervix-1:53 ${name}:53 " "${corefile}" \
        && grep -Eq "^ +\{\\\$CHAOS_NODE_${name#nervix-}_ADDRESS\} ${name}\$" "${corefile}" \
        || fail "the name server does not know ${name}"
done
grep -v '^#' "${corefile}" | grep -Fq 'nervix-3' && fail 'the name server knows the node that starts late'

# --- The functions -------------------------------------------------------------------------------

(
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    export CHAOS_NODE_1_ADDRESS=10.213.7.11 CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13
    export CHAOS_NAME_SERVER_ADDRESS=10.213.7.10
    node_hosts=(nervix-1 nervix-2 nervix-3)
    # shellcheck source=../consumer-group.sh
    source "${chaos_dir}/consumer-group.sh"
    # shellcheck source=../name-server.sh
    source "${chaos_dir}/name-server.sh"
    run_bounded() {
        shift
        "$@"
    }

    # What the server answers for each name, in place of the probe container's lookup of it.
    declare -A addresses=()
    helper_request() {
        [[ "$1 $2 $3 $5" == 'probe nslookup -type=a 10.213.7.10' ]] || return 1
        printf 'Server:\t\t10.213.7.10\nAddress:\t10.213.7.10:53\n\n'
        case "${addresses[$4]:-}" in
            '') printf "** server can't find %s: NXDOMAIN\n\n" "$4"; return 1 ;;
            refused) printf "** server can't find %s: REFUSED\n\n" "$4"; return 1 ;;
            *) printf 'Name:\t%s\nAddress: %s\n\n' "$4" "${addresses[$4]}" ;;
        esac
    }
    addresses=([nervix-1]=10.213.7.11)
    name_server_answers || fail 'a server that answers as its fixture says is not ready'
    addresses=()
    name_server_answers && fail 'a server that knows no node is ready'
    addresses=([nervix-1]=10.213.7.110)
    name_server_answers && fail 'a server that gives nervix-1 another address is ready'
    addresses=([nervix-1]=10.213.7.11 [nervix-3]=10.213.7.13)
    name_server_answers && fail 'a server that knows the node that starts late is ready'
    addresses=([nervix-1]=10.213.7.11 [nervix-3]=refused)
    name_server_answers && fail 'a server that refuses a question says that the name does not exist'

    # Docker, whose name server log is a file and whose containers start when the test says.
    server_log="${tmp_dir}/server.log"
    declare -A docker_started=()
    owned_service_container() {
        [[ "$1" == name-server ]] || return 1
        printf 'name-server-id\n'
    }
    docker() {
        case "$1" in
            logs)
                [[ "$2 $3 $4" == '--since 2026-12-24T00:00:00Z name-server-id' \
                    || "$2 $4" == '--since name-server-id' ]] || return 1
                cat "${server_log}"
                ;;
            start)
                shift
                printf '%s\n' "$*" >>"${tmp_dir}/starts.txt"
                printf '%s\n' "$@"
                ;;
            inspect)
                [[ "$2 $3" == '--format {{.State.StartedAt}}' ]] || return 1
                printf '%s\n' "${docker_started[$4]}"
                ;;
            *) return 1 ;;
        esac
    }
    line() {
        printf '[INFO] %s:33391 - 29348 "%s IN %s. udp 26 false 512" %s qr,aa,rd 101 0.0199s\n' "$1" "$2" "$3" "$4"
    }
    denied() {
        name_server_denied nervix-3 2026-12-24T00:00:00Z "${tmp_dir}/told.txt" "$@"
    }
    {
        line 10.213.7.11 A nervix-3 NXDOMAIN
        line 10.213.7.12 A nervix-3 NXDOMAIN
    } >"${server_log}"
    denied nervix-1 nervix-2 || fail 'two nodes that were told are not found in the log'
    cmp -s "${server_log}" "${tmp_dir}/told.txt" || fail 'the log is not kept as evidence'
    {
        line 10.213.7.11 A nervix-3 NXDOMAIN
        line 10.213.7.12 AAAA nervix-3 NXDOMAIN
        line 10.213.7.12 A nervix-1 NOERROR
        line 10.213.7.12 A nervix-30 NXDOMAIN
        line 10.213.7.12 A nervix-3 NOERROR
        line 10.213.7.120 A nervix-3 NXDOMAIN
    } >"${server_log}"
    denied nervix-1 || fail 'one node that was told is not found in the log'
    denied nervix-1 nervix-2 && fail 'another question, answer or address passes for the one that is waited for'

    # The start. The controller's clock stands still until something sleeps or is waited for.
    now_ms=1000000
    epoch_ms() {
        printf '%s\n' "${now_ms}"
    }
    waited_ms=0
    wait_for() {
        printf 'wait %s\n' "$1" >>"${tmp_dir}/starts.txt"
        shift 2
        now_ms=$((now_ms + waited_ms))
        "$@"
    }
    sleep() {
        printf 'sleep %s\n' "$1" >>"${tmp_dir}/starts.txt"
    }
    node_fault_fail() {
        printf '%s: %s\n' "$1" "$2" >"${tmp_dir}/failure.txt"
        return 1
    }
    docker_started=([one]=2026-12-24T10:00:00.100000000Z [two]=2026-12-24T10:00:00.900000000Z
        [three]=2026-12-24T10:00:06.200000000Z)
    line 10.213.7.11 A nervix-3 NXDOMAIN >"${server_log}"
    line 10.213.7.12 A nervix-3 NXDOMAIN >>"${server_log}"
    start_last_late() {
        rm -rf "${tmp_dir}/case" "${tmp_dir}/starts.txt" "${tmp_dir}/failure.txt"
        mkdir -p "${tmp_dir}/case"
        name_server_start_last_late "${tmp_dir}/case" one two three
    }
    waited_ms=1800
    start_last_late || fail 'a start in which the last node came in time failed'
    [[ "$(cat "${tmp_dir}/starts.txt")" == 'one two
wait the other nodes were told that nervix-3 does not exist
sleep 2.200
three' ]] || fail "the last node did not start four seconds after the others: $(cat "${tmp_dir}/starts.txt")"
    [[ "$(cat "${tmp_dir}/case/docker-start.txt")" == $'one\ntwo\nthree' ]] \
        || fail 'the starts are not kept as evidence'
    jq -e '. == {host: "nervix-3", late_ms: 5300, bound_ms: 8000}' "${tmp_dir}/case/late-start.json" >/dev/null \
        || fail 'the last node is not measured against the latest of the others'
    waited_ms=6000
    start_last_late || fail 'a node that was told late failed the start'
    grep -q '^sleep' "${tmp_dir}/starts.txt" && fail 'the last node waits on although its time has come'
    docker_started[three]=2026-12-24T10:00:08.901000000Z
    start_last_late && fail 'a last node that Docker started too late passes'
    grep -Fq 'injection: Docker started nervix-3 8001 ms after the other nodes' "${tmp_dir}/failure.txt" \
        || fail 'a last node that came too late is not an injection failure'
    exit 0
) || exit 1

printf 'name-server self-test passed\n'
