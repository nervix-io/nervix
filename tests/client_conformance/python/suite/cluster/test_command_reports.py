"""The typed reports of a DROP, a STOP, a change of state rows and a SYNC, the memory warnings of a
change and the memory report of a domain: what a dropped entity discarded, how a stop ended and what
it cut, what each partition changed, how far each partition of a domain came, what a change is planned
to need that its servers lack, and what a graph holds beside what it asked for. Each test creates its
own graph."""

from __future__ import annotations

import struct
from collections.abc import Iterator
from contextlib import contextmanager

import nervix_client as nx
from support import Cluster, completed, deadline, execute, wait_until


@contextmanager
def rows_held_by_a_reorderer(session: nx.Session, domain: str, unique: str) -> Iterator[str]:
    """Two rows a reorderer holds back until its route's hourly flush, published through a client
    ingestor whose producer stays open with their submission pending. Yields the reorderer's name."""

    reorderer = f"held_{unique}"
    for statement in (
        f"CREATE SCHEMA reading_{unique} ( id U32 );",
        f"CREATE RELAY readings_{unique} SCHEMA reading_{unique} UNPARAMETRIZED;",
        f"CREATE RELAY ordered_{unique} SCHEMA reading_{unique} UNPARAMETRIZED;",
        f"""CREATE CLIENT PRODUCER INGESTOR readings_in_{unique}
            FROM SCHEMA reading_{unique}
              MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
            ON QUIESCE SUSPEND
            TIMESTAMP NOW TO readings_{unique} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;""",
        f"""CREATE REORDERER {reorderer} FROM readings_{unique}
            BY SCHEMA reading_{unique} INHERIT id MAX TIME 1h
            UNPARAMETRIZED TO ordered_{unique} INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;""",
    ):
        completed(session, statement)
    fields = nx.Fields()
    fields.add("id", nx.FieldType.U32)
    with session.open_ingestor(
        domain, f"readings_in_{unique}", fields, batches=1, bytes=1 << 20, cancel=deadline()
    ) as producer:
        builder = nx.BatchBuilder(producer.schema, 2)
        builder.fixed(0, 0, struct.pack("=2I", 1, 2))
        producer.submit(builder.finish(), cancel=deadline())

        def held() -> bool:
            outcome = execute(
                session, f"SHOW REORDERER {reorderer} STATE pending FORMAT JSON;"
            )
            inspection = outcome.state_inspection
            return (
                inspection is not None
                and inspection.table is not None
                and inspection.table.rows == 2
            )

        wait_until(held, "the reorderer holding both rows")
        yield reorderer


def test_a_drop_report_says_what_the_dropped_entity_discarded(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    with rows_held_by_a_reorderer(session, cluster.domain, unique) as reorderer:
        # ANCHOR: drop_report
        outcome = execute(session, f"DROP REORDERER {reorderer};")
        report = outcome.drop_report
        del outcome
        assert isinstance(report, nx.DropReport)
        (entity,) = report.entities
        assert isinstance(entity, nx.DroppedEntity)
        assert (entity.kind, entity.name) == ("REORDERER", reorderer)
        assert entity.discarded == {nx.DiscardedWorkKind.HELD_ROWS: 2}
        assert report.unreported == []
        # ANCHOR_END: drop_report
    configuration = execute(session, f"DROP RELAY ordered_{unique};")
    assert configuration.drop_report is not None
    assert configuration.drop_report.entities[0].discarded == {}
    completed(session, f"CREATE SCHEMA unused_{unique} ( id U32 );")
    assert execute(session, f"DROP SCHEMA unused_{unique};").drop_report is None
    other = execute(session, "SHOW NODES;")
    assert (other.stop_report, other.sync_report) == (None, None)


def test_a_stop_report_says_how_the_stop_ended_and_what_it_cut(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    domain = f"{cluster.domain}_stop_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {domain};")
    with cluster.connect(domain=domain) as owner:
        completed(owner, "START;")
        with rows_held_by_a_reorderer(owner, domain, unique) as reorderer:
            # ANCHOR: stop_report
            outcome = execute(owner, "STOP;")
            report = outcome.stop_report
            assert isinstance(report, nx.StopReport)
            assert report.domain == domain
            assert report.ending == nx.StopEnding.COMPLETED
            assert report.enforcing_request is None
            cuts = []
            for node in report.nodes:
                assert isinstance(node, nx.StopNode)
                # A node that left or restarted before it reported has no cuts to show.
                assert node.cuts is not None, node.node
                cuts.extend(node.cuts)
            (cut,) = cuts
            assert isinstance(cut, nx.StopCut)
            assert (cut.entity_kind, cut.entity) == ("REORDERER", reorderer)
            assert cut.kind == nx.StopCutKind.REORDERER_ROWS
            assert cut.reason == nx.StopCutReason.NOT_SAVED_YET
            assert cut.items == 2
            # ANCHOR_END: stop_report
            assert outcome.drop_report is None
        completed(owner, "START;")
        enforced = execute(owner, "STOP ENFORCE AFTER 0s;")
        report = enforced.stop_report
        assert isinstance(report, nx.StopReport)
        assert report.ending == nx.StopEnding.ENFORCED_BY_OPERATOR
        assert report.enforcing_request == enforced.execution_reference


def test_memory_warnings_say_what_a_change_needs_that_its_servers_lack(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    domain = f"{cluster.domain}_memory_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {domain};")
    with cluster.connect(domain=domain) as owner:
        schema = completed(owner, "CREATE SCHEMA purchase ( customer STRING, amount I64 );")
        assert schema.memory_warnings is None
        # ANCHOR: memory_warnings
        # No server has a pebibyte of room, so the change does not fit. It is made all the same.
        outcome = completed(
            owner,
            "CREATE RELAY purchases SCHEMA purchase UNPARAMETRIZED MEMORY REQUEST 1024TiB;",
        )
        warnings = outcome.memory_warnings
        assert isinstance(warnings, nx.MemoryWarnings)
        (shortfall,) = warnings.shortfalls
        assert isinstance(shortfall, nx.ServerShortfall)
        (node,) = shortfall.nodes
        assert isinstance(node, nx.NodeShortfall)
        assert (node.entity_kind, node.entity, node.units) == ("RELAY", "purchases", 1)
        # What it stands on: the request of the statement, not what the graph's limits allow.
        assert node.basis == nx.PlanBasis.REQUEST
        assert isinstance(node.planned, nx.PlannedMemory)
        assert (node.planned.bytes, node.planned.at_least) == (1 << 50, False)
        # No other server has the room either.
        assert node.elsewhere is None
        room = shortfall.room
        assert isinstance(room, nx.MemoryRoom)
        assert shortfall.short_by.bytes == (1 << 50) - room.bytes, shortfall.server
        # ANCHOR_END: memory_warnings
        assert (shortfall.planned.bytes, shortfall.planned.at_least) == (1 << 50, False)
        assert not shortfall.short_by.at_least
        assert (room.control_group is not None) == (
            room.bound == nx.MemoryRoomBound.CONTROL_GROUP
        )
        # A figure the server could not read makes its room incomplete, and changes nothing else.
        assert isinstance(room.complete, bool)
        assert warnings.awaiting == []
        assert [
            (crowded.parametrizer, crowded.partitions, crowded.max_branches)
            for crowded in warnings.crowded
        ] == []

        for statement in (
            "CREATE SCHEMA customer_key ( customer STRING );",
            """CREATE PARAMETRIZER by_customer SCHEMA customer_key
                TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;""",
            "CREATE RELAY orders SCHEMA purchase PARAMETRIZED BY by_customer;",
            "CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( customer string, amount integer );",
            "CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA purchase;",
            "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9' };",
        ):
            assert completed(owner, statement).memory_warnings is None
        # The domain has not started, so no broker has said how many partitions the topic has.
        warnings = completed(
            owner,
            """CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders' OFFSET BY DOMAIN
                INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND
                DECODE USING order_codec MEMORY REQUEST 2MiB
                TO orders INHERIT ALL PARAMETRIZED BY by_customer SET customer = message.customer
                FLUSH EACH 1s MAX BATCH SIZE 1MiB;""",
        ).memory_warnings
        assert warnings is not None
        assert (warnings.shortfalls, warnings.crowded) == ([], [])
        pending = {}
        for awaiting in warnings.awaiting:
            assert isinstance(awaiting, nx.AwaitingMemory)
            pending[(awaiting.entity_kind, awaiting.entity)] = (
                awaiting.planned.bytes,
                awaiting.planned.at_least,
                awaiting.basis,
            )
        # The relay keeps one batch in each partition, and their number is not known.
        assert pending == {
            ("INGESTOR", "orders_in"): (6000 << 20, False, nx.PlanBasis.REQUEST),
            ("RELAY", "orders"): (1 << 20, True, nx.PlanBasis.MAXIMUM),
        }


def graph_with_a_window_and_a_destination(session: nx.Session) -> None:
    """A window processor that asks for memory and limits its state, for up to three customers, and an
    emitter that writes what the windows give to an HTTP service. No record reaches either."""

    for statement in (
        "CREATE SCHEMA purchase ( customer STRING, amount I64 );",
        "CREATE SCHEMA customer_key ( customer STRING );",
        "CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 5m MAX BRANCHES 3 EVICT LRU;",
        "CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_customer;",
        "CREATE RELAY largest SCHEMA purchase PARAMETRIZED BY by_customer;",
        """CREATE WINDOW PROCESSOR per_hundred FROM purchases
            WIDTH 100 MESSAGES STEP 100 MESSAGES MAX STATE SIZE 1MiB
            PARAMETRIZED BY by_customer MEMORY REQUEST 2MiB
            TO largest SET customer = FIRST(input.customer), amount = MAX(input.amount);""",
        "CREATE HTTP CLIENT billing CONFIG { endpoint = 'http://127.0.0.1:9', timeout_ms = 5000 };",
        """CREATE HTTP REQUEST EMITTER invoices FROM largest ATTACHED
            TO billing METHOD 'POST' PATH '/invoices' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
            MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY FLUSH IMMEDIATE;""",
    ):
        completed(session, statement)


def rows_are_measured(session: nx.Session, reorderer: str) -> bool:
    """Whether every server answered the memory report, every branch was counted and the rows
    `reorderer` keeps are among what is held."""

    memory = completed(session, "DESCRIBE DOMAIN;").domain_memory
    assert memory is not None
    if any(server.unavailable is not None for server in memory.servers):
        return False
    if any(branches.counted is None or branches.uncounted for branches in memory.branches):
        return False
    return any(
        node.entity == reorderer and node.totals[0].held.bytes > 0 for node in memory.graph_nodes
    )


def test_a_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    assert execute(session, "SHOW NODES;").domain_memory is None
    domain = f"{cluster.domain}_held_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {domain};")
    with cluster.connect(domain=domain) as owner:
        graph_with_a_window_and_a_destination(owner)
        stopped = completed(owner, "DESCRIBE DOMAIN;").domain_memory
        assert stopped is not None
        (branches,) = stopped.branches
        assert isinstance(branches, nx.LiveBranches)
        assert (branches.parametrizer, branches.max_branches) == ("by_customer", 3)
        # A stopped domain has no live branches to count.
        assert branches.counted is None
        completed(owner, "START;")
        with rows_held_by_a_reorderer(owner, domain, unique) as reorderer:
            wait_until(
                lambda: rows_are_measured(owner, reorderer), "the measured rows of the reorderer"
            )
            # ANCHOR: domain_memory
            memory = completed(owner, "DESCRIBE DOMAIN;").domain_memory
            assert isinstance(memory, nx.DomainMemory)
            nodes = {(node.entity_kind, node.entity): node for node in memory.graph_nodes}

            # The window asks for 2 MiB for each branch, and its parametrizer allows three.
            window = nodes["WINDOW PROCESSOR", "per_hundred"]
            assert isinstance(window, nx.GraphNodeMemory)
            assert isinstance(window.plan, nx.GraphNodePlan)
            assert (window.plan.request_bytes, window.plan.planned.bytes) == (2 << 20, 6 << 20)
            for on_server in window.servers:
                assert isinstance(on_server, nx.GraphNodeOnServer)
                # Without an answer there is nothing to show, and no figure of another time either.
                assert on_server.holdings is not None, on_server.server
                for holdings in on_server.holdings:
                    (limited,) = holdings.limits
                    assert isinstance(limited, nx.LimitedUse)
                    assert limited.resource == nx.LimitedResource.WINDOW_STATE
                    assert limited.fullest_bytes <= limited.limit_bytes == 1 << 20

            # The reorderer keeps two rows. Everything it holds is measured.
            (held,) = nodes["REORDERER", reorderer].totals
            assert held.memory_class == nx.PhysicalMemoryClass.HOST
            assert held.held.bytes > 0 and not held.held.at_least

            # Nobody measures the request an HTTP client sends, so the figure is a lower bound. The
            # answers it reads are measured, and there are none.
            (on_server,) = nodes["EMITTER", "invoices"].servers
            assert on_server.holdings is not None, on_server.server
            (holdings,) = on_server.holdings
            assert holdings.held.at_least
            buffers = {buffer.buffer: buffer for buffer in holdings.buffers}
            assert buffers["request_body"].held_bytes is None
            assert buffers["response_body"].held_bytes == 0
            # ANCHOR_END: domain_memory

            for node in memory.graph_nodes:
                # Nothing is planned for a parametrizer, which holds what its live branches cost.
                assert (node.plan is None) == (node.entity_kind == "PARAMETRIZER"), node.entity
                on_servers = 0
                for on_server in node.servers:
                    assert on_server.holdings is not None, (node.entity, on_server.server)
                    for holdings in on_server.holdings:
                        assert isinstance(holdings, nx.GraphNodeHoldings)
                        assert holdings.memory.memory_class == nx.PhysicalMemoryClass.HOST
                        assert holdings.held.bytes == holdings.own_bytes + holdings.shared_bytes
                        on_servers += holdings.held.bytes
                assert [total.held.bytes for total in node.totals] == [on_servers], node.entity
            assert window.plan.basis == nx.PlanBasis.REQUEST
            assert window.plan.maximum.bytes >= 3 << 20
            (on_server,) = window.servers
            assert on_server.planned is not None and on_server.holdings is not None
            assert (on_server.planned.bytes, on_server.planned.at_least) == (6 << 20, False)
            # No customer bought anything yet, so no copy of the window runs.
            (holdings,) = on_server.holdings
            (limited,) = holdings.limits
            assert (limited.copies, limited.used_bytes) == (0, 0)
            reordering = nodes["REORDERER", reorderer].plan
            assert reordering is not None and reordering.request_bytes is None
            for name, buffer in buffers.items():
                assert isinstance(buffer, nx.ConnectorBuffer)
                assert (buffer.connector, buffer.entity) == ("HTTP", "REQUEST"), name
                # What bounds a buffer is told only where nobody measures it.
                assert (buffer.bounded_by is None) == (buffer.held_bytes is not None), name
            request_body = buffers["request_body"]
            assert request_body.accounting == "unknown"
            assert request_body.declared_bound == request_body.bounded_by
            assert request_body.owner == "operation"
            assert request_body.owner_count is None and request_body.shared_client is None
            (request_limit,) = request_body.limits
            assert isinstance(request_limit, nx.ConnectorBufferLimit)
            assert (request_limit.amount, request_limit.unit, request_limit.scope) == (
                1, "requests", "per_owner"
            )
            assert buffers["response_body"].accounting == "measured"

            (total,) = memory.totals
            assert isinstance(total, nx.MemoryTotal)
            assert isinstance(total.held, nx.MeasuredMemory)
            assert total.memory_class == nx.PhysicalMemoryClass.HOST
            assert total.held.at_least and total.held.bytes >= held.held.bytes
            on_servers = 0
            for server in memory.servers:
                assert isinstance(server, nx.ServerMemory)
                assert server.unavailable is None, server.server
                reading = server.reading
                assert isinstance(reading, nx.ServerReading)
                assert reading.held_bytes <= reading.data_limit_bytes
                assert isinstance(reading.room, nx.MemoryRoom)
                (in_ram,) = reading.memories
                assert isinstance(in_ram, nx.HeldInMemory)
                assert isinstance(in_ram.memory, nx.PhysicalMemory)
                assert in_ram.memory.memory_class == nx.PhysicalMemoryClass.HOST
                assert (in_ram.memory.gpu, in_ram.memory.gpu_instance) == (None, None)
                on_servers += in_ram.held.bytes
            assert on_servers == total.held.bytes
            (branches,) = memory.branches
            assert branches.counted == 0
            for uncounted in branches.uncounted:
                assert isinstance(uncounted, nx.UncountedPartitions)
                raise AssertionError(
                    f"{uncounted.reason} {uncounted.partitions} {uncounted.server} {uncounted.detail}"
                )
            assert memory.crowded == []


def readings_seen_by_a_deduplicator(session: nx.Session, domain: str, unique: str) -> str:
    """A deduplicator that has let one reading of each of four sensors through and remembers it in the
    sensor's own branch, where relay `signals_{unique}` keeps the reading as its record. The first
    sensor's reading is zero. Returns the deduplicator's name."""

    deduplicator = f"seen_{unique}"
    for statement in (
        f"CREATE SCHEMA signal_{unique} ( sensor U32, reading I64 );",
        f"CREATE SCHEMA sensor_{unique} ( sensor U32 );",
        f"CREATE SCHEMA reading_key_{unique} ( reading I64 );",
        f"""CREATE PARAMETRIZER by_sensor_{unique} SCHEMA sensor_{unique}
            TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;""",
        f"""CREATE RELAY signals_{unique} SCHEMA signal_{unique} PARAMETRIZED BY by_sensor_{unique}
            WITH MATERIALIZED STATE LAST BY TIMESTAMP;""",
        f"CREATE RELAY fresh_{unique} SCHEMA signal_{unique} PARAMETRIZED BY by_sensor_{unique};",
        f"""CREATE CLIENT PRODUCER INGESTOR signals_in_{unique}
            FROM SCHEMA signal_{unique}
              MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
            ON QUIESCE SUSPEND
            TIMESTAMP NOW TO signals_{unique} INHERIT ALL
            PARAMETRIZED BY by_sensor_{unique} SET sensor = message.sensor FLUSH IMMEDIATE;""",
        f"""CREATE DEDUPLICATOR {deduplicator} FROM signals_{unique}
            DEDUPLICATE ON SCHEMA reading_key_{unique} INHERIT reading MAX TIME 1h
            PARAMETRIZED BY by_sensor_{unique} TO fresh_{unique} INHERIT ALL FLUSH IMMEDIATE;""",
    ):
        completed(session, statement)
    fields = nx.Fields()
    fields.add("sensor", nx.FieldType.U32)
    fields.add("reading", nx.FieldType.I64)
    with session.open_ingestor(
        domain, f"signals_in_{unique}", fields, batches=1, bytes=1 << 20, cancel=deadline()
    ) as producer:
        builder = nx.BatchBuilder(producer.schema, 4)
        builder.fixed(0, 0, struct.pack("=4I", 1, 2, 3, 4))
        builder.fixed(1, 0, struct.pack("=4q", 0, 4, 5, 8))
        submission = producer.submit(builder.finish(), cancel=deadline())
        outcome = producer.rejoin(submission, cancel=deadline())
        assert outcome.result == nx.SubmissionResult.COMPLETED
    return deduplicator


def records_kept(session: nx.Session, relay: str, condition: str) -> int:
    """How many of the records `relay` keeps satisfy `condition`."""

    outcome = completed(
        session, f"SHOW RELAY {relay} MATERIALIZED STATE record WHERE {condition} FORMAT JSON;"
    )
    inspection = outcome.state_inspection
    assert inspection is not None and inspection.table is not None
    return inspection.table.rows


def test_a_state_change_report_says_what_each_partition_changed(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    deduplicator = readings_seen_by_a_deduplicator(session, cluster.domain, unique)
    # ANCHOR: state_change
    # One sensor's reading is zero, so the condition cannot be evaluated in that sensor's branch,
    # which keeps its key. The other three sensors' keys go.
    outcome = execute(
        session, f"DELETE DEDUPLICATOR {deduplicator} STATE keys WHERE 100 / state.reading > 10;"
    )
    assert outcome.disposition == nx.Disposition.FAILED
    report = outcome.state_change
    assert isinstance(report, nx.StateChangeReport)
    assert (report.entity_kind, report.entity) == ("DEDUPLICATOR", deduplicator)
    assert (report.table, report.operation) == ("keys", nx.StateChangeOperation.DELETE)
    (failed,) = report.failed_branches
    assert isinstance(failed, nx.FailedBranchChange)
    assert failed.failure == nx.StateChangeFailure.CONDITION_FAILED
    # A branch key can be sensitive, so its fingerprint names the branch.
    assert failed.branch is not None and len(failed.branch) == 32
    assert report.failed_branches_not_shown == 0
    for change in report.partitions:
        assert isinstance(change, nx.PartitionStateChange)
        if change.partition == failed.partition:
            assert change.outcome == nx.PartitionChangeOutcome.FAILED
            assert change.failure == nx.StateChangeFailure.CONDITION_FAILED
        else:
            assert change.outcome == nx.PartitionChangeOutcome.APPLIED
            assert change.failure is None
    assert sum(change.rows_changed for change in report.partitions) == 3
    # ANCHOR_END: state_change
    assert [change.partition for change in report.partitions] == [0, 1]
    assert sum(change.branches_examined for change in report.partitions) == 4
    assert sum(change.branches_changed for change in report.partitions) == 3
    assert all(change.rows_in_flight == 0 for change in report.partitions)
    assert all(change.cancellation is None for change in report.partitions)
    assert outcome.drop_report is None

    cancelled = execute(
        session, f"DELETE DEDUPLICATOR {deduplicator} STATE keys CANCEL AFTER 0s;"
    )
    assert cancelled.disposition == nx.Disposition.FAILED
    assert cancelled.state_change is not None
    assert cancelled.state_change.failed_branches == []
    for change in cancelled.state_change.partitions:
        assert change.outcome == nx.PartitionChangeOutcome.CANCELLED
        assert change.cancellation == nx.StateChangeCancellation.LIMIT_PASSED
        assert (change.branches_examined, change.rows_changed) == (0, 0)

    applied = completed(session, f"DELETE DEDUPLICATOR {deduplicator} STATE keys;").state_change
    assert applied is not None
    assert {change.outcome for change in applied.partitions} == {nx.PartitionChangeOutcome.APPLIED}
    assert sum(change.rows_changed for change in applied.partitions) == 1

    relay = f"signals_{unique}"
    wait_until(
        lambda: records_kept(session, relay, "state.reading >= 0") == 4, "the relay keeping four readings"
    )
    # Dividing by the reading fails for the sensor whose reading is zero, which keeps its record.
    updated = execute(
        session, f"UPDATE RELAY {relay} MATERIALIZED STATE record SET reading = 100 / state.reading;"
    )
    assert updated.disposition == nx.Disposition.FAILED
    report = updated.state_change
    assert report is not None
    assert (report.entity_kind, report.entity) == ("RELAY", relay)
    assert (report.table, report.operation) == ("record", nx.StateChangeOperation.UPDATE)
    (failed,) = report.failed_branches
    assert failed.failure == nx.StateChangeFailure.ASSIGNMENT_FAILED
    assert sum(change.rows_changed for change in report.partitions) == 3
    assert records_kept(session, relay, "state.reading = 0") == 1
    assert records_kept(session, relay, "state.reading > 10") == 3
    assert execute(session, "SHOW NODES;").state_change is None

    # Stateful inferencer UPDATE and DELETE through a dedicated domain so cluster.domain keeps no resources.
    infer_domain = f"{cluster.domain}_infer_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {infer_domain};")
    with cluster.connect(domain=infer_domain) as infer:
        completed(infer, "CREATE RESOURCE inference;")
        upload = infer.prepare(
            f"UPLOAD RESOURCE inference VERSION '{cluster.onnx_fixtures}';"
        )
        assert infer.execute(upload, cancel=deadline()).disposition == nx.Disposition.COMPLETED
        for statement in (
            "CREATE SCHEMA feat ( sensor U32, x F32, y F32 );",
            "CREATE SCHEMA scored ( score ARRAY<F32, 1> );",
            "CREATE SCHEMA running_state ( total ARRAY<F32, 2> );",
            "CREATE SCHEMA sensor_key ( sensor U32 );",
            "CREATE PARAMETRIZER by_sensor SCHEMA sensor_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;",
            "CREATE RELAY feats SCHEMA feat PARAMETRIZED BY by_sensor;",
            "CREATE RELAY scores SCHEMA scored PARAMETRIZED BY by_sensor;",
            """CREATE CLIENT PRODUCER INGESTOR feats_in FROM SCHEMA feat
                MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
                ON QUIESCE SUSPEND TIMESTAMP NOW TO feats INHERIT ALL
                PARAMETRIZED BY by_sensor SET sensor = message.sensor FLUSH IMMEDIATE;""",
            """CREATE INFERENCER running FROM feats
                USING RESOURCE inference VERSION 1 FILE 'running_sum.onnx' WORKING MEMORY RELEASED
                INPUTS {
                    'features' DENSE TENSOR<F32>[2] = [input.x, input.y],
                    'state_in' DENSE TENSOR<F32>[2] = state.total
                }
                STATE SCHEMA running_state
                    INITIALIZE { total = [1.0, 10.0] }
                    SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
                OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
                PARAMETRIZED BY by_sensor
                TO scores SET score = score FLUSH IMMEDIATE;""",
            "START;",
        ):
            completed(infer, statement)
        fields = nx.Fields()
        fields.add("sensor", nx.FieldType.U32)
        fields.add("x", nx.FieldType.F32)
        fields.add("y", nx.FieldType.F32)
        with infer.open_ingestor(
            infer_domain, "feats_in", fields, batches=1, bytes=1 << 20, cancel=deadline()
        ) as producer:
            builder = nx.BatchBuilder(producer.schema, 2)
            builder.fixed(0, 0, struct.pack("=2I", 1, 2))
            builder.fixed(1, 0, struct.pack("=2f", 1.0, 100.0))
            builder.fixed(2, 0, struct.pack("=2f", 10.0, 1000.0))
            submission = producer.submit(builder.finish(), cancel=deadline())
            assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED

        def infer_rows(where: str) -> int:
            out = completed(infer, f"SHOW INFERENCER running STATE state {where} FORMAT JSON;")
            insp = out.state_inspection
            assert insp is not None and insp.table is not None
            return insp.table.rows

        wait_until(lambda: infer_rows("") == 2, "the inferencer carrying two branch states")
        updated_infer = completed(
            infer,
            "UPDATE INFERENCER running STATE state SET total = [50.0, 500.0] WHERE branch.sensor = 1;",
        ).state_change
        assert updated_infer is not None
        assert (updated_infer.entity_kind, updated_infer.entity) == ("INFERENCER", "running")
        assert (updated_infer.table, updated_infer.operation) == ("state", nx.StateChangeOperation.UPDATE)
        assert sum(change.rows_changed for change in updated_infer.partitions) == 1
        assert infer_rows("WHERE max(state.total) > 400.0 AND max(state.total) < 600.0") == 1

        deleted_infer = completed(
            infer,
            "DELETE INFERENCER running STATE state WHERE branch.sensor = 2;",
        ).state_change
        assert deleted_infer is not None
        assert (deleted_infer.entity_kind, deleted_infer.entity) == ("INFERENCER", "running")
        assert (deleted_infer.table, deleted_infer.operation) == ("state", nx.StateChangeOperation.DELETE)
        assert sum(change.rows_changed for change in deleted_infer.partitions) == 1
        assert infer_rows("") == 1


def test_a_sync_report_says_how_far_each_partition_came(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    domain = f"{cluster.domain}_sync_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {domain};")
    with cluster.connect(domain=domain) as owner:
        completed(owner, "START;")
        emitter = f"receipts_out_{unique}"
        for statement in (
            f"CREATE SCHEMA receipt_{unique} ( id U32 );",
            f"CREATE RELAY receipts_{unique} SCHEMA receipt_{unique} UNPARAMETRIZED;",
            f"""CREATE CLIENT CONSUMER EMITTER {emitter} FROM receipts_{unique}
                TO SCHEMA receipt_{unique}
                  MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
                INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;""",
        ):
            completed(owner, statement)
        with rows_held_by_a_reorderer(owner, domain, unique) as reorderer:
            # ANCHOR: sync_report
            outcome = execute(owner, "SYNC DURABLE TO OWNER;")
            assert outcome.disposition == nx.Disposition.COMPLETED, outcome.message
            report = outcome.sync_report
            assert isinstance(report, nx.SyncReport)
            assert report.domain == domain
            assert report.level == nx.SyncLevel.DURABLE_TO_OWNER
            assert report.ending == nx.SyncEnding.REACHED
            for partition in report.partitions:
                assert isinstance(partition, nx.PartitionSync)
                assert partition.outcome == nx.PartitionSyncOutcome.REACHED
                assert partition.owner is not None
            # What an emitter has not sent yet has no saved form, so no SYNC covers it.
            (kept,) = report.unsaved
            assert isinstance(kept, nx.UnsavedStates)
            assert (kept.entity_kind, kept.entity) == ("EMITTER", emitter)
            assert kept.states == [nx.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS]
            # ANCHOR_END: sync_report
            assert (report.level_replicas, report.cancel_after_nanos) == (None, None)
            entities = [(partition.entity_kind, partition.entity) for partition in report.partitions]
            assert entities == [
                ("EMITTER", emitter),
                ("INGESTOR", f"readings_in_{unique}"),
                ("REORDERER", reorderer),
            ]
            for partition in report.partitions:
                unit = (partition.unit_kind, partition.unit_index)
                assert unit == (nx.InspectionUnitKind.SINGLE, None)
                assert partition.asked == 0
                assert (partition.waiting_for, partition.failure) == (None, None)

            def waits_for_more_servers() -> bool:
                # ANCHOR: sync_report_cancelled
                outcome = execute(owner, "SYNC IN MEMORY TO 8 REPLICAS CANCEL AFTER 1s;")
                assert outcome.disposition == nx.Disposition.FAILED
                report = outcome.sync_report
                assert isinstance(report, nx.SyncReport)
                assert report.ending == nx.SyncEnding.CANCELLED_BY_LIMIT
                waits = []
                for partition in report.partitions:
                    assert partition.outcome == nx.PartitionSyncOutcome.CANCELLED
                    assert partition.confirmed < partition.asked
                    wait = partition.waiting_for
                    assert isinstance(wait, nx.SyncWait)
                    waits.append(wait)
                # ANCHOR_END: sync_report_cancelled
                assert report.level == nx.SyncLevel.IN_MEMORY_TO_REPLICAS
                assert (report.level_replicas, report.cancel_after_nanos) == (8, 1_000_000_000)
                if any(wait.kind != nx.SyncWaitKind.SERVERS for wait in waits):
                    return False
                assert len(waits) == 3
                for wait in waits:
                    # A server beside the owner keeps each copy, and the cluster has at most three.
                    assert wait.assigned is not None and wait.assigned < 3
                    assert (wait.states, wait.nodes) == (None, None)
                return True

            completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 8;")
            try:
                wait_until(waits_for_more_servers, "every partition waiting for more servers")
            finally:
                completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;")
            assert completed(owner, "STOP;").sync_report is None
