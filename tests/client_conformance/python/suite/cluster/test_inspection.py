"""Typed inspection metadata, refusal and independent schema/frame lifetimes."""

from __future__ import annotations

import gc
import json
import weakref

import nervix_client as nx
from support import Cluster, Row, build, completed, deadline, execute, input_fields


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
    assert row["held_memory"]["Reported"]["total_bytes"] >= 0
    # ANCHOR_END: node_inspection
    assert execute(session, "DESCRIBE LICENSE;").node_inspection is None


def test_inspection_metadata_and_verified_frames_survive_their_parents(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    relay = f"inspected_{unique}"
    ingestor = f"inspect_in_{unique}"
    completed(session, f"CREATE RELAY {relay} SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;")
    completed(session, f"""CREATE CLIENT PRODUCER INGESTOR {ingestor}
        FROM SCHEMA suite_row MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO {relay} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;""")
    with session.open_ingestor(cluster.domain, ingestor, input_fields(), batches=2, bytes=1 << 20, cancel=deadline()) as producer:
        submission = producer.submit(build(producer.schema, [Row(71, secret="private-inspection")]), cancel=deadline())
        assert producer.rejoin(submission, cancel=deadline()).result == nx.SubmissionResult.COMPLETED
    reader = cluster.connect()
    # ANCHOR: inspection
    license_inspection = execute(reader, "DESCRIBE LICENSE;").state_inspection
    assert isinstance(license_inspection, nx.Inspection)
    assert license_inspection.domain is None and license_inspection.entity_name is None
    assert license_inspection.entity_kind == "LICENSE" and license_inspection.rejection is None
    assert license_inspection.counts is not None and license_inspection.counts.rows == 3
    assert license_inspection.counts.private_state_bytes is None
    assert license_inspection.counts.shared_state_input_bytes is None
    summary, _, transitions = license_inspection.units[0].sections
    facts = {field.name: field.type for field in [*summary.schema.fields, *transitions.schema.fields]}
    assert facts["policy"] == nx.FieldType.STRING and facts["licensing_time"] == nx.FieldType.DATETIME
    assert facts["cluster_key_generation"] == nx.FieldType.U64 and facts["acknowledged"] == nx.FieldType.BOOL
    outcome = execute(reader, f"SHOW RELAY {relay} MATERIALIZED STATE FOR UNPARAMETRIZED LIMIT 1 FORMAT JSON;")
    inspection = outcome.state_inspection
    assert isinstance(inspection, nx.Inspection)
    assert inspection.rejection is None
    counts = inspection.counts
    assert isinstance(counts, nx.InspectionCounts)
    assert (counts.branches, counts.rows) == (0, 1)
    assert counts.bytes > 0 and inspection.unit_count == 1
    assert counts.private_state_bytes is not None and counts.private_state_bytes > 0
    assert counts.shared_state_input_bytes is not None and counts.shared_state_input_bytes > 0
    assert inspection.domain == cluster.domain and inspection.entity_kind == "RELAY"
    assert inspection.entity_name == relay and inspection.continuation is None
    envelope = json.loads(inspection.json)
    assert envelope["counts"] == {
        "branches": 0,
        "rows": 1,
        "bytes": counts.bytes,
        "resident_memory": {
            "private_bytes": counts.private_state_bytes,
            "shared_input_bytes": counts.shared_state_input_bytes,
        },
    }
    unit = inspection.units[0]
    assert isinstance(unit, nx.InspectionUnit)
    assert unit.kind == nx.InspectionUnitKind.SINGLE and unit.index is None
    assert unit.owner == unit.origin_node and unit.origin_incarnation > 0
    assert isinstance(unit.replicas, list) and len(unit.origin_fingerprint) == 32
    assert unit.origin_generation >= 0 and unit.origin_revision >= 0
    assert unit.origin_stage == nx.InspectionStage.LIVE
    assert unit.counts.rows == 1
    assert unit.counts.private_state_bytes == counts.private_state_bytes
    assert unit.counts.shared_state_input_bytes == counts.shared_state_input_bytes
    section = unit.sections[0]
    assert isinstance(section, nx.InspectionSection)
    assert section.name and section.omitted_rows == 0
    assert section.watermark_low is not None and section.watermark_high is not None
    assert section.watermark_low != section.watermark_high
    schema = section.schema
    assert schema.fields[0].name == "id" and schema.fields[10].sensitive
    frame = section.frames[0]
    assert isinstance(frame, nx.InspectionFrame) and frame.row_count == 1
    assert [field.name for field in frame.schema.fields] == [field.name for field in schema.fields]
    view = frame.frame
    assert view.readonly
    expected = bytes(view)
    assert bytes(memoryview(frame)) == expected
    refused = execute(reader, "SHOW RELAY typed_rows MATERIALIZED STATE FORMAT JSON;").state_inspection
    assert refused is not None and refused.rejection == nx.InspectionRejection.NOT_MATERIALIZED
    assert refused.counts is None and refused.unit_count is None
    assert refused.continuation is None and refused.units == []
    reader.__exit__(None, None, None)
    reference = weakref.ref(inspection)
    del outcome, inspection, unit, section, frame
    gc.collect()
    assert reference() is None
    assert bytes(view) == expected and schema.fields[0].name == "id"
    view.release()
    # ANCHOR_END: inspection
