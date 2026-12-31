"""Typed inspection metadata, refusal and independent schema/frame lifetimes."""

from __future__ import annotations

import gc
import json
import re
import weakref

import nervix_client as nx
from support import Cluster, Row, build, completed, deadline, execute, input_fields, wait_until


def test_node_preview_retains_committed_facts(session: nx.Session) -> None:
    # ANCHOR: node_inspection
    outcome = execute(session, "SHOW NODES WHERE node.name = 'node-1';")
    nodes = outcome.node_inspection
    del outcome
    assert isinstance(nodes, nx.NodeInspection)
    assert nodes.names == ["node-1"]
    row, = json.loads(nodes.json)["nodes"]
    assert row["name"] == "node-1" and row["record"]["properties"]["architecture"]
    assert row["lost"] is None
    assert row["record"]["physical_memory"][0]["id"] == "host"
    memory = row["memory"]["Reported"]
    assert memory["incarnation"] == row["record"]["incarnation"]
    assert memory["room"]["bytes"] <= memory["data"]["room_bytes"]
    # ANCHOR_END: node_inspection
    assert execute(session, "DESCRIBE LICENSE;").node_inspection is None


def test_user_inspection_lists_and_describes_accounts_without_password(
    session: nx.Session, unique: str
) -> None:
    user = f"inspected_{unique}"
    completed(
        session,
        f"CREATE USER {user} WITH PASSWORD 'host-secret-password' LABELS {{ 'team' = 'Operations', 'empty' = '' }};",
    )
    # ANCHOR: user_inspection
    directory = execute(session, "SHOW USERS LIMIT 1;").user_inspection
    assert isinstance(directory, nx.UserInspection)
    assert directory.kind == nx.UserInspectionKind.DIRECTORY
    assert directory.revision is not None and directory.next_after is not None
    full_dir = execute(session, "SHOW USERS;").user_inspection
    assert isinstance(full_dir, nx.UserInspection)
    assert any(entry.name == user and entry.status == nx.UserAccessStatus.ENABLED for entry in full_dir.users)
    assert "host-secret-password" not in full_dir.json

    current = execute(session, "SHOW CURRENT USER;").user_inspection
    assert isinstance(current, nx.UserInspection)
    assert current.kind == nx.UserInspectionKind.CURRENT_USER
    assert current.current_user == "default" and current.name is None

    described = execute(session, f"DESCRIBE USER {user};").user_inspection
    assert isinstance(described, nx.UserInspection)
    assert described.kind == nx.UserInspectionKind.DESCRIPTION
    assert described.name == user and described.current_user is None
    assert described.status == nx.UserAccessStatus.ENABLED
    assert described.labels == {"empty": "", "team": "Operations"}
    assert described.policy_revision is not None and described.policy_revision > 0
    assert (described.max_count, described.max_key_bytes, described.max_value_bytes, described.max_bytes) == (64, 128, 1024, 16384)
    assert "host-secret-password" not in described.json

    created = execute(session, f"SHOW CREATE USER {user};").user_inspection
    assert isinstance(created, nx.UserInspection)
    assert created.kind == nx.UserInspectionKind.CREATE_DECLARATION
    assert created.declaration is not None
    assert f"CREATE USER {user} WITH PASSWORD <redacted>" in created.declaration
    assert "host-secret-password" not in created.declaration

    missing = execute(session, f"DESCRIBE USER missing_{unique};").user_inspection
    assert isinstance(missing, nx.UserInspection)
    assert missing.kind == nx.UserInspectionKind.REFUSED
    assert missing.refusal == nx.UserInspectionRefusal.USER_NOT_FOUND
    assert missing.refusal != nx.UserInspectionRefusal.INVALID_LIMIT
    assert missing.refusal != nx.UserInspectionRefusal.REPLY_TOO_LARGE
    assert missing.refusal_detail is not None and f"missing_{unique}" in missing.refusal_detail
    # ANCHOR_END: user_inspection
    assert execute(session, "DESCRIBE LICENSE;").user_inspection is None


def test_cluster_status_names_the_node_and_the_graphs_it_loaded(session: nx.Session) -> None:
    # ANCHOR: cluster_status
    outcome = execute(session, "SHOW CLUSTER STATUS;")
    status = outcome.cluster_status
    assert isinstance(status, nx.ClusterStatus)
    refused = status.refused
    assert refused is None, f"revision {refused.revision}, domain {refused.domain}: {refused.reason}"
    assert status.loaded_revision is not None
    for unit in status.under_replicated_units:
        assert isinstance(unit, nx.UnderReplicatedUnit)
        raise AssertionError(
            f"{unit.domain} {unit.entity_kind} {unit.entity} {unit.unit_kind} {unit.unit_index} {unit.replicas}/{unit.requested_replicas}"
        )
    assert status.under_replicated_units == []
    assert json.loads(status.json) == {
        "node": status.node,
        "graphs": {"loaded_revision": status.loaded_revision, "refused": None},
        "under_replicated_units": [],
    }
    # ANCHOR_END: cluster_status
    assert f"- node={status.node} loaded_revision={status.loaded_revision}" in outcome.message
    assert execute(session, "DESCRIBE LICENSE;").cluster_status is None


def state_memory(session: nx.Session) -> list[int]:
    """The bytes in the `State` line of every node that reports its held memory, in node order. The
    same reply shows the figures in the server's own text, and both must agree."""

    outcome = execute(session, "SHOW NODES;")
    nodes = outcome.node_inspection
    assert nodes is not None
    readings = [row["memory"] for row in json.loads(nodes.json)["nodes"]]
    typed = [
        line["bytes"]
        for reading in readings
        if reading is not None and "Reported" in reading
        for line in reading["Reported"]["held"]["lines"]
        if line["holder"] == "State"
    ]
    assert typed == [int(shown) for shown in re.findall(r" state=([0-9]+)", outcome.message)]
    return typed


def test_state_memory_is_the_state_line_of_the_node_that_holds_it(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    relay = f"remembered_{unique}"
    ingestor = f"remember_in_{unique}"
    completed(session, f"CREATE RELAY {relay} SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;")
    completed(session, f"""CREATE CLIENT PRODUCER INGESTOR {ingestor}
        FROM SCHEMA suite_row MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO {relay} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;""")
    with session.open_ingestor(cluster.domain, ingestor, input_fields(), batches=2, bytes=1 << 20, cancel=deadline()) as producer:
        submission = producer.submit(build(producer.schema, [Row(72)]), cancel=deadline())
        assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED
    # The relay keeps its last row as state, on whichever node owns it.
    wait_until(lambda: any(state_memory(session)), "a node holding state memory")


def test_inspection_metadata_and_verified_frames_survive_their_parents(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    relay = f"inspected_{unique}"
    ingestor = f"inspect_in_{unique}"
    completed(session, f"CREATE RELAY {relay} SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;")
    completed(session, f"""CREATE CLIENT PRODUCER INGESTOR {ingestor}
        FROM SCHEMA suite_row MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO {relay} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;""")
    with session.open_ingestor(cluster.domain, ingestor, input_fields(), batches=2, bytes=1 << 20, cancel=deadline()) as producer:
        submission = producer.submit(build(producer.schema, [Row(71, secret="private-inspection")]), cancel=deadline())
        assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED
    reader = cluster.connect()
    # ANCHOR: inspection
    license_inspection = execute(reader, "DESCRIBE LICENSE;").state_inspection
    assert isinstance(license_inspection, nx.Inspection)
    assert license_inspection.domain is None and license_inspection.entity_name is None
    assert license_inspection.entity_kind == "LICENSE" and license_inspection.rejection is None
    assert license_inspection.rejection_detail is None and license_inspection.table is None
    license_counts = license_inspection.counts
    assert isinstance(license_counts, nx.InspectionCounts)
    assert (license_counts.branches, license_counts.rows) == (0, 7) and license_counts.bytes > 0
    assert license_counts.private_state_bytes is None
    assert license_counts.shared_state_input_bytes is None
    assert license_inspection.unit_count == 1
    license_unit = license_inspection.units[0]
    assert isinstance(license_unit, nx.InspectionUnit)
    assert license_unit.kind == nx.InspectionUnitKind.SINGLE and license_unit.index is None
    assert license_unit.owner == license_unit.origin_node and license_unit.origin_incarnation > 0
    assert isinstance(license_unit.replicas, list) and len(license_unit.origin_fingerprint) == 32
    assert license_unit.origin_generation >= 0 and license_unit.origin_revision >= 0
    assert license_unit.origin_stage == nx.InspectionStage.STORED and license_unit.counts.rows == 7
    summary, _, transitions = license_unit.sections
    assert isinstance(summary, nx.InspectionSection)
    assert summary.name == "summary" and summary.omitted_rows == 0
    assert summary.watermark_low is None and summary.watermark_high is None
    assert len(summary.frames) == 1 and summary.frames[0].row_count == 1
    facts = {field.name: field.type for field in [*summary.schema.fields, *transitions.schema.fields]}
    assert facts["policy"] == nx.FieldType.STRING and facts["licensing_time"] == nx.FieldType.DATETIME
    assert facts["cluster_key_generation"] == nx.FieldType.U64 and facts["acknowledged"] == nx.FieldType.BOOL
    outcome = execute(reader, f"SHOW RELAY {relay} MATERIALIZED STATE record WHERE state.id = 71 LIMIT 1 FORMAT JSON;")
    inspection = outcome.state_inspection
    assert isinstance(inspection, nx.Inspection)
    assert inspection.rejection is None and inspection.rejection_detail is None
    assert inspection.counts is None and inspection.unit_count is None and inspection.units == []
    assert inspection.domain == cluster.domain and inspection.entity_kind == "RELAY"
    assert inspection.entity_name == relay and inspection.continuation is None
    table = inspection.table
    assert isinstance(table, nx.InspectionTable)
    assert table.name == "record" and table.rows == 1 and table.continuation is None
    assert table.branch_failures == []
    for failure in table.branch_failures:
        assert isinstance(failure, nx.InspectionBranchFailure)
        assert failure.branch_fingerprint is None or isinstance(failure.branch_fingerprint, bytes)
        assert isinstance(failure.reason, nx.InspectionBranchFailureReason)
        assert failure.detail is None or isinstance(failure.detail, str)
    columns = table.columns
    assert isinstance(columns[0], nx.InspectionColumn)
    assert columns[0].scope == nx.InspectionColumnScope.STATE
    assert columns[0].name == "id" and columns[0].display_name == "state.id"
    envelope = json.loads(inspection.json)
    assert envelope["table"] == "record" and envelope["rows"] == 1
    schema = table.schema
    assert schema.fields[0].name == "id" and schema.fields[10].sensitive
    frame = table.frames[0]
    assert isinstance(frame, nx.InspectionFrame) and frame.row_count == 1
    assert [field.name for field in frame.schema.fields] == [field.name for field in schema.fields]
    view = frame.frame
    assert view.readonly
    expected = bytes(view)
    assert bytes(memoryview(frame)) == expected
    refused = execute(reader, f"SHOW RELAY {relay} MATERIALIZED STATE missing FORMAT JSON;").state_inspection
    assert refused is not None and refused.rejection == nx.InspectionRejection.UNKNOWN_TABLE
    assert refused.rejection_detail is not None and "record" in refused.rejection_detail
    assert refused.table is None and refused.counts is None and refused.unit_count is None
    assert refused.continuation is None and refused.units == []
    reader.__exit__(None, None, None)
    reference = weakref.ref(inspection)
    del outcome, inspection, table, columns, frame
    gc.collect()
    assert reference() is None
    assert bytes(view) == expected and schema.fields[0].name == "id"
    view.release()
    # ANCHOR_END: inspection


def test_held_rows_name_the_columns_of_their_ordering_key(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    held = f"held_{unique}"
    ordered = f"ordered_{unique}"
    key = f"held_key_{unique}"
    reorderer = f"holding_{unique}"
    ingestor = f"held_in_{unique}"
    completed(session, f"CREATE RELAY {held} SCHEMA suite_row UNPARAMETRIZED;")
    completed(session, f"CREATE RELAY {ordered} SCHEMA suite_row UNPARAMETRIZED;")
    completed(session, f"CREATE SCHEMA {key} (amount I64, id U32);")
    completed(session, f"""CREATE REORDERER {reorderer} FROM {held} DETACHED
        BY SCHEMA {key} INHERIT id SET amount = -input.amount MAX TIME 1h UNPARAMETRIZED
        TO {ordered} INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;""")
    completed(session, f"""CREATE CLIENT PRODUCER INGESTOR {ingestor}
        FROM SCHEMA suite_row MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO {held} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;""")
    with session.open_ingestor(cluster.domain, ingestor, input_fields(), batches=2, bytes=1 << 20, cancel=deadline()) as producer:
        # The key negates the row's amount, so the held row's key reads -5 beside its own 5.
        submission = producer.submit(build(producer.schema, [Row(73, amount=5)]), cancel=deadline())
        assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED
    # ANCHOR: ordering_key
    def held_rows() -> nx.InspectionTable:
        read = f"SHOW REORDERER {reorderer} STATE pending WHERE ordering_key.amount < 0 FORMAT JSON;"
        inspection = execute(session, read).state_inspection
        assert inspection is not None and inspection.table is not None
        return inspection.table

    wait_until(lambda: held_rows().rows == 1, "the reorderer holding the row")
    columns = held_rows().columns
    key_columns = [column for column in columns if column.scope == nx.InspectionColumnScope.ORDERING_KEY]
    # The key's fields keep their declared names, in the key schema's order, beside the held row's
    # own amount and id.
    assert [column.display_name for column in key_columns] == ["ordering_key.amount", "ordering_key.id"]
    assert "state.amount" in [column.display_name for column in columns]
    # ANCHOR_END: ordering_key


def test_waiting_records_name_the_columns_of_their_correlation_key(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    orders = f"orders_{unique}"
    payments = f"payments_{unique}"
    paired = f"paired_{unique}"
    key = f"pair_key_{unique}"
    pairs = f"pair_row_{unique}"
    correlator = f"pairing_{unique}"
    ingestor = f"orders_in_{unique}"
    completed(session, f"CREATE RELAY {orders} SCHEMA suite_row UNPARAMETRIZED;")
    completed(session, f"CREATE RELAY {payments} SCHEMA suite_row UNPARAMETRIZED;")
    completed(session, f"CREATE SCHEMA {key} (amount I64, id U32);")
    completed(session, f"CREATE SCHEMA {pairs} (id U32);")
    completed(session, f"CREATE RELAY {paired} SCHEMA {pairs} UNPARAMETRIZED;")
    completed(session, f"""CREATE CORRELATOR {correlator} LEFT FROM {orders} RIGHT FROM {payments}
        DETACHED CORRELATE BY SCHEMA {key}
          LEFT INHERIT id SET amount = -left.amount RIGHT INHERIT id SET amount = -right.amount
        MATCH EARLIEST MAX TIME 1h ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED
        TO {paired} SET id = left.id FLUSH EACH 1h MAX BATCH SIZE 1MiB;""")
    completed(session, f"""CREATE CLIENT PRODUCER INGESTOR {ingestor}
        FROM SCHEMA suite_row MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO {orders} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;""")
    with session.open_ingestor(cluster.domain, ingestor, input_fields(), batches=2, bytes=1 << 20, cancel=deadline()) as producer:
        # The key negates the order's amount, so the waiting order's key reads -5 beside its own 5.
        submission = producer.submit(build(producer.schema, [Row(73, amount=5)]), cancel=deadline())
        assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED
    # ANCHOR: correlation_key
    def waiting_orders() -> nx.InspectionTable:
        read = f"SHOW CORRELATOR {correlator} STATE left WHERE correlation_key.amount < 0 FORMAT JSON;"
        inspection = execute(session, read).state_inspection
        assert inspection is not None and inspection.table is not None
        return inspection.table

    wait_until(lambda: waiting_orders().rows == 1, "the correlator holding the order")
    columns = waiting_orders().columns
    key_columns = [column for column in columns if column.scope == nx.InspectionColumnScope.CORRELATION_KEY]
    # The key's fields keep their declared names, in the key schema's order, beside the waiting
    # order's own amount and id.
    assert [column.display_name for column in key_columns] == ["correlation_key.amount", "correlation_key.id"]
    assert "state.amount" in [column.display_name for column in columns]
    # ANCHOR_END: correlation_key
