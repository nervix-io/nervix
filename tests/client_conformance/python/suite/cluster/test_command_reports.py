"""The typed reports of a DROP and a STOP: what a dropped entity discarded, and how a stop ended and
what it cut. Each test creates the graph it drops or stops."""

from __future__ import annotations

import struct
from collections.abc import Iterator
from contextlib import contextmanager

import nervix_client as nx
from support import Cluster, completed, deadline, execute, wait_until


@contextmanager
def rows_resting_in_a_window(session: nx.Session, domain: str, unique: str) -> Iterator[str]:
    """Two rows resting in a window that needs a hundred, published through a client ingestor whose
    producer stays open with their submission pending. Yields the window's name."""

    window = f"resting_{unique}"
    for statement in (
        f"CREATE SCHEMA reading_{unique} ( id U32 );",
        f"CREATE SCHEMA summary_{unique} ( samples I64 );",
        f"CREATE RELAY readings_{unique} SCHEMA reading_{unique} UNPARAMETRIZED;",
        f"CREATE RELAY summaries_{unique} SCHEMA summary_{unique} UNPARAMETRIZED;",
        f"""CREATE CLIENT PRODUCER INGESTOR readings_in_{unique}
            FROM SCHEMA reading_{unique}
              MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
            ON QUIESCE SUSPEND
            TIMESTAMP NOW TO readings_{unique} INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
            ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;""",
        f"""CREATE WINDOW PROCESSOR {window} FROM readings_{unique}
            WIDTH 100 MESSAGES STEP 100 MESSAGES UNPARAMETRIZED
            TO summaries_{unique} SET samples = COUNT(input.id) ON MESSAGE ERROR LOG;""",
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

        def retained() -> bool:
            outcome = execute(
                session, f"SHOW WINDOW PROCESSOR {window} STATE FOR UNPARAMETRIZED FORMAT JSON;"
            )
            inspection = outcome.state_inspection
            return (
                inspection is not None
                and inspection.counts is not None
                and inspection.counts.rows == 2
            )

        wait_until(retained, "the window retaining both rows")
        yield window


def test_a_drop_report_says_what_the_dropped_entity_discarded(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    with rows_resting_in_a_window(session, cluster.domain, unique) as window:
        # ANCHOR: drop_report
        outcome = execute(session, f"DROP WINDOW PROCESSOR {window};")
        report = outcome.drop_report
        del outcome
        assert isinstance(report, nx.DropReport)
        (entity,) = report.entities
        assert isinstance(entity, nx.DroppedEntity)
        assert (entity.kind, entity.name) == ("WINDOW PROCESSOR", window)
        assert entity.discarded == {nx.DiscardedWorkKind.WINDOW_ROWS: 2}
        assert report.unreported == []
        # ANCHOR_END: drop_report
    configuration = execute(session, f"DROP RELAY summaries_{unique};")
    assert configuration.drop_report is not None
    assert configuration.drop_report.entities[0].discarded == {}
    assert execute(session, f"DROP SCHEMA summary_{unique};").drop_report is None
    assert execute(session, "SHOW NODES;").stop_report is None


def test_a_stop_report_says_how_the_stop_ended_and_what_it_cut(
    cluster: Cluster, session: nx.Session, unique: str
) -> None:
    domain = f"{cluster.domain}_stop_{unique}"
    completed(session, f"CREATE UNPACED DOMAIN {domain};")
    with cluster.connect(domain=domain) as owner:
        completed(owner, "START;")
        with rows_resting_in_a_window(owner, domain, unique) as window:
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
            assert (cut.entity_kind, cut.entity) == ("WINDOW PROCESSOR", window)
            assert cut.kind == nx.StopCutKind.WINDOW_ACKNOWLEDGEMENTS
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
