package io.nervix.client.suite;

import static org.junit.jupiter.api.Assertions.*;
import static io.nervix.client.suite.support.Cluster.*;
import io.nervix.client.Nervix;
import io.nervix.client.suite.support.Cluster;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The typed reports of a DROP and a STOP: what a dropped entity discarded, and how a stop ended and
 * what it cut. Each test creates the graph it drops or stops.
 */
@Tag("cluster")
public final class CommandReportTests {
    @Test
    void aDropReportSaysWhatTheDroppedEntityDiscarded() throws Exception {
        var cluster = new Cluster();
        String window = cluster.unique("resting");
        try (var session = cluster.connect();
                var writing = rowsRestingInAWindow(session, cluster.domain, window); var cancel = deadline()) {
            // ANCHOR: drop_report
            Nervix.DropReport report;
            try (var outcome = session.command("DROP WINDOW PROCESSOR " + window + ";", cancel)) {
                report = outcome.dropReport();
            }
            assertNotNull(report);
            assertEquals(1, report.entities().size());
            Nervix.DroppedEntity entity = report.entities().getFirst();
            assertEquals("WINDOW PROCESSOR", entity.kind());
            assertEquals(window, entity.name());
            assertEquals(Map.of(Nervix.DiscardedWorkKind.WINDOW_ROWS, 2L), entity.discarded());
            assertEquals(List.of(), report.unreported());
            // ANCHOR_END: drop_report
            assertNotNull(writing);
            try (var outcome = session.command("DROP RELAY summaries_" + window + ";", cancel)) {
                assertEquals(Map.of(), outcome.dropReport().entities().getFirst().discarded());
            }
            try (var outcome = session.command("SHOW NODES;", cancel)) {
                assertNull(outcome.dropReport());
                assertNull(outcome.stopReport());
            }
        }
    }

    @Test
    void aStopReportSaysHowTheStopEndedAndWhatItCut() throws Exception {
        var cluster = new Cluster();
        String window = cluster.unique("resting");
        String domain = cluster.domain + "_" + cluster.unique("stop");
        try (var session = cluster.connect()) {
            completed(session, "CREATE UNPACED DOMAIN " + domain + ";");
        }
        try (var owner = cluster.connect(cluster.server, domain); var cancel = deadline()) {
            completed(owner, "START;");
            try (var writing = rowsRestingInAWindow(owner, domain, window)) {
                assertNotNull(writing);
                // ANCHOR: stop_report
                Nervix.StopReport report;
                try (var outcome = owner.command("STOP;", cancel)) {
                    report = outcome.stopReport();
                    assertNull(outcome.dropReport());
                }
                assertNotNull(report);
                assertEquals(domain, report.domain());
                assertEquals(Nervix.StopEnding.COMPLETED, report.ending());
                assertNull(report.enforcingRequest());
                List<Nervix.StopCut> cuts = new ArrayList<>();
                for (Nervix.StopNode node : report.nodes()) {
                    // A node that left or restarted before it reported has no cuts to show.
                    assertNotNull(node.cuts(), node.node());
                    cuts.addAll(node.cuts());
                }
                assertEquals(1, cuts.size());
                Nervix.StopCut cut = cuts.getFirst();
                assertEquals("WINDOW PROCESSOR", cut.entityKind());
                assertEquals(window, cut.entity());
                assertEquals(Nervix.StopCutKind.WINDOW_ACKNOWLEDGEMENTS, cut.kind());
                assertEquals(Nervix.StopCutReason.NOT_SAVED_YET, cut.reason());
                assertEquals(2, cut.items());
                // ANCHOR_END: stop_report
            }
            completed(owner, "START;");
            try (var outcome = owner.command("STOP ENFORCE AFTER 0s;", cancel)) {
                assertEquals(Nervix.StopEnding.ENFORCED_BY_OPERATOR, outcome.stopReport().ending());
                assertEquals(outcome.executionReference(), outcome.stopReport().enforcingRequest());
            }
        }
    }

    /**
     * Two rows resting in a window that needs a hundred, published through a client ingestor whose
     * producer stays open with their submission pending.
     */
    private static Nervix.Producer rowsRestingInAWindow(Nervix.Session owner, String domain, String window) {
        for (String statement : List.of(
                "CREATE SCHEMA reading_" + window + " ( id U32 );",
                "CREATE SCHEMA summary_" + window + " ( samples I64 );",
                "CREATE RELAY readings_" + window + " SCHEMA reading_" + window + " UNPARAMETRIZED;",
                "CREATE RELAY summaries_" + window + " SCHEMA summary_" + window + " UNPARAMETRIZED;",
                "CREATE CLIENT PRODUCER INGESTOR readings_in_" + window + " FROM SCHEMA reading_" + window + " "
                    + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                    + "TIMESTAMP NOW TO readings_" + window + " INHERIT ALL UNPARAMETRIZED "
                    + "FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;",
                "CREATE WINDOW PROCESSOR " + window + " FROM readings_" + window + " "
                    + "WIDTH 100 MESSAGES STEP 100 MESSAGES UNPARAMETRIZED "
                    + "TO summaries_" + window + " SET samples = COUNT(input.id) ON MESSAGE ERROR LOG;")) {
            completed(owner, statement);
        }
        Nervix.Producer writing;
        try (var fields = new Nervix.Fields(); var cancel = deadline()) {
            fields.add("id", Nervix.FieldType.U32, 0, false, false);
            writing = owner.openProducer(domain, "readings_in_" + window, fields, 1, BYTES, cancel);
        }
        try (var schema = writing.schema(); var builder = new Nervix.BatchBuilder(schema, 2)) {
            builder.fixed(0, 0, ByteBuffer.allocate(8).order(ByteOrder.nativeOrder()).putInt(1).putInt(2).array());
            try (var batch = builder.finish(); var cancel = deadline()) {
                writing.submit(batch, cancel);
            }
        }
        waitUntil(() -> retainedRows(owner, window) == 2, "the window did not retain both rows");
        return writing;
    }

    private static long retainedRows(Nervix.Session owner, String window) {
        try (var cancel = deadline();
                var outcome = owner.command("SHOW WINDOW PROCESSOR " + window + " STATE FOR UNPARAMETRIZED FORMAT JSON;", cancel);
                var inspection = outcome.stateInspection()) {
            var counts = inspection == null ? null : inspection.counts();
            return counts == null ? 0 : counts.rows();
        }
    }
}
