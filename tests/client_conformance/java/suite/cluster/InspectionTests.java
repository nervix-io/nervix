package io.nervix.client.suite;

import static org.junit.jupiter.api.Assertions.*;
import static io.nervix.client.suite.support.Cluster.*;
import io.nervix.client.Nervix;
import io.nervix.client.suite.support.Cluster;
import java.util.HashMap;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Current inspection metadata and independently retained frame/schema handles. */
@Tag("cluster")
public final class InspectionTests {
    @Test
    void nodePreviewRetainsCommittedFacts() throws Exception {
        try (var session = new Cluster().connect(); var cancel = deadline()) {
            // ANCHOR: node_inspection
            Nervix.NodeInspection nodes;
            try (var outcome = session.command("SHOW NODES WHERE node.name = 'node-1';", cancel)) {
                nodes = outcome.nodeInspection();
            }
            assertNotNull(nodes);
            try (nodes) {
                assertEquals(List.of("node-1"), nodes.names());
                assertTrue(nodes.json().contains("\"architecture\":"));
                assertTrue(nodes.json().contains("\"lost\":null"));
                assertTrue(nodes.json().contains("\"physical_memory\":[{\"id\":\"host\","));
                assertTrue(nodes.json().contains("\"memory\":{\"Reported\":{\"incarnation\":"));
                assertTrue(nodes.json().contains("\"room\":{\"bytes\":"));
            }
            // ANCHOR_END: node_inspection
            try (var outcome = session.command("DESCRIBE LICENSE;", cancel)) {
                assertNull(outcome.nodeInspection());
            }
        }
    }

    @Test
    void userInspectionListsAndDescribesAccountsWithoutPassword() throws Exception {
        var cluster = new Cluster();
        String user = cluster.unique("inspected");
        try (var session = cluster.connect(); var cancel = deadline()) {
            completed(session, "CREATE USER " + user + " WITH PASSWORD 'host-secret-password' LABELS { 'team' = 'Operations', 'empty' = '' };");
            // ANCHOR: user_inspection
            try (var outcome = session.command("SHOW USERS LIMIT 1;", cancel); var paged = outcome.userInspection()) {
                assertNotNull(paged);
                assertEquals(Nervix.UserInspectionKind.DIRECTORY, paged.kind());
                assertEquals(1, paged.kind().code());
                assertNotNull(paged.revision());
                assertNotNull(paged.nextAfter());
            }
            try (var outcome = session.command("SHOW USERS;", cancel); var directory = outcome.userInspection()) {
                assertNotNull(directory);
                var expectedEntry = new Nervix.UserDirectoryEntry(user, Nervix.UserAccessStatus.ENABLED);
                assertEquals(user, expectedEntry.name());
                assertEquals(1, expectedEntry.status().code());
                assertTrue(directory.users().contains(expectedEntry));
                assertFalse(directory.json().contains("host-secret-password"));
            }
            try (var outcome = session.command("SHOW CURRENT USER;", cancel); var current = outcome.userInspection()) {
                assertNotNull(current);
                assertEquals(Nervix.UserInspectionKind.CURRENT_USER, current.kind());
                assertEquals("default", current.currentUser());
                assertNull(current.name());
            }
            try (var outcome = session.command("DESCRIBE USER " + user + ";", cancel); var described = outcome.userInspection()) {
                assertNotNull(described);
                assertEquals(Nervix.UserInspectionKind.DESCRIPTION, described.kind());
                assertEquals(user, described.name());
                assertNull(described.currentUser());
                assertEquals(Nervix.UserAccessStatus.ENABLED, described.status());
                assertTrue(described.policyRevision() > 0);
                assertEquals("Operations", described.labels().get("team"));
                assertEquals("", described.labels().get("empty"));
                assertFalse(described.json().contains("host-secret-password"));
            }
            try (var outcome = session.command("SHOW CREATE USER " + user + ";", cancel); var created = outcome.userInspection()) {
                assertNotNull(created);
                assertEquals(Nervix.UserInspectionKind.CREATE_DECLARATION, created.kind());
                assertTrue(created.declaration().contains("CREATE USER " + user + " WITH PASSWORD <redacted>"));
                assertFalse(created.declaration().contains("host-secret-password"));
            }
            try (var outcome = session.command("DESCRIBE USER missing_" + user + ";", cancel); var missing = outcome.userInspection()) {
                assertNotNull(missing);
                assertEquals(Nervix.UserInspectionKind.REFUSED, missing.kind());
                assertEquals(Nervix.UserInspectionRefusal.USER_NOT_FOUND, missing.refusal());
                assertEquals(2, missing.refusal().code());
                assertNotEquals(Nervix.UserInspectionRefusal.INVALID_LIMIT, missing.refusal());
                assertNotEquals(Nervix.UserInspectionRefusal.REPLY_TOO_LARGE, missing.refusal());
                assertTrue(missing.refusalDetail().contains("missing_" + user));
            }
            // ANCHOR_END: user_inspection
            try (var outcome = session.command("DESCRIBE LICENSE;", cancel)) {
                assertNull(outcome.userInspection());
            }
        }
    }

    @Test
    void clusterStatusNamesTheNodeAndTheGraphsItLoaded() throws Exception {
        try (var session = new Cluster().connect(); var cancel = deadline()) {
            String message;
            // ANCHOR: cluster_status
            Nervix.ClusterStatus status;
            try (var outcome = session.command("SHOW CLUSTER STATUS;", cancel)) {
                message = outcome.message();
                status = outcome.clusterStatus();
            }
            assertNotNull(status);
            var refused = status.refused();
            assertNull(refused, () -> "revision " + Long.toUnsignedString(refused.revision())
                + ", domain " + refused.domain() + ": " + refused.reason());
            assertNotNull(status.loadedRevision());
            for (var unit : status.underReplicatedUnits()) {
                fail("unexpected under-replicated unit " + unit.domain() + " " + unit.entityKind() + " " + unit.entity()
                    + " " + unit.unitKind() + " " + unit.unitIndex() + " " + unit.replicas() + "/" + unit.requestedReplicas());
            }
            assertTrue(status.underReplicatedUnits().isEmpty());
            assertEquals("{\"node\":\"" + status.node() + "\",\"graphs\":{\"loaded_revision\":"
                + Long.toUnsignedString(status.loadedRevision()) + ",\"refused\":null},\"under_replicated_units\":[]}", status.json());
            // ANCHOR_END: cluster_status
            assertTrue(message.contains("- node=" + status.node() + " loaded_revision=" + Long.toUnsignedString(status.loadedRevision())));
            try (var outcome = session.command("DESCRIBE LICENSE;", cancel)) {
                assertNull(outcome.clusterStatus());
            }
        }
    }

    @Test
    void stateMemoryIsTheStateLineOfTheNodeThatHoldsIt() throws Exception {
        var cluster = new Cluster();
        String relay = cluster.unique("remembered"), ingestor = cluster.unique("remember_in");
        try (var session = cluster.connect()) {
            completed(session, "CREATE RELAY " + relay + " SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;");
            completed(session, "CREATE CLIENT PRODUCER INGESTOR " + ingestor + " FROM SCHEMA suite_row "
                + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                + "TIMESTAMP NOW TO " + relay + " INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
            try (var writing = cluster.producer(session, ingestor); var schema = writing.schema();
                    var batch = build(schema, 72); var cancel = deadline()) {
                long submission = writing.submit(batch, cancel);
                try (var result = writing.rejoin(submission, cancel)) {
                    assertEquals(Nervix.SubmissionResult.COMPLETED, result.info().result());
                }
            }
            // The relay keeps its last row as state, on whichever node owns it.
            waitUntil(() -> stateMemory(session).stream().anyMatch(bytes -> bytes > 0), "no node held state memory");
        }
    }

    /**
     * The bytes in the {@code State} line of every node that reports its held memory, in node order. The same
     * reply shows the figures in the server's own text, and both must agree.
     */
    private static List<Long> stateMemory(Nervix.Session session) {
        try (var cancel = deadline(); var outcome = session.command("SHOW NODES;", cancel);
                var nodes = outcome.nodeInspection()) {
            assertNotNull(nodes);
            var typed = numbers("\\{\"holder\":\"State\",\"bytes\":(\\d+)}", nodes.json());
            assertEquals(numbers(" state=(\\d+)", outcome.message()), typed);
            return typed;
        }
    }

    private static List<Long> numbers(String pattern, String text) {
        return Pattern.compile(pattern).matcher(text).results().map(found -> Long.parseLong(found.group(1))).toList();
    }

    @Test
    void inspectionMetadataAndVerifiedFramesSurviveTheirParents() throws Exception {
        var cluster = new Cluster();
        String relay = cluster.unique("inspected"), ingestor = cluster.unique("inspect_in");
        var session = cluster.connect();
        try {
            completed(session, "CREATE RELAY " + relay + " SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;");
            completed(session, "CREATE CLIENT PRODUCER INGESTOR " + ingestor + " FROM SCHEMA suite_row "
                + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                + "TIMESTAMP NOW TO " + relay + " INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
            try (var writing = cluster.producer(session, ingestor); var schema = writing.schema();
                    var batch = build(schema, 71); var cancel = deadline()) {
                long submission = writing.submit(batch, cancel);
                try (var result = writing.rejoin(submission, cancel)) {
                    assertEquals(Nervix.SubmissionResult.COMPLETED, result.info().result());
                }
            }
            // ANCHOR: inspection
            try (var cancel = deadline(); var outcome = session.command("DESCRIBE LICENSE;", cancel);
                    var licenseInspection = outcome.stateInspection()) {
                assertNotNull(licenseInspection);
                assertNull(licenseInspection.domain()); assertNull(licenseInspection.entityName());
                assertEquals("LICENSE", licenseInspection.entityKind());
                assertNull(licenseInspection.rejection()); assertNull(licenseInspection.rejectionDetail());
                assertNull(licenseInspection.table());
                var licenseCounts = licenseInspection.counts();
                assertEquals(new Nervix.InspectionCounts(0, 7, licenseCounts.bytes()), licenseCounts);
                assertEquals(new Nervix.InspectionCounts(0, 7, licenseCounts.bytes(), null, null), licenseCounts);
                assertEquals(0, licenseCounts.branches());
                assertNull(licenseCounts.privateStateBytes()); assertNull(licenseCounts.sharedStateInputBytes());
                assertEquals(1L, licenseInspection.unitCount());
                var facts = new HashMap<String, Nervix.FieldType>();
                try (var licenseUnit = licenseInspection.units().getFirst()) {
                    assertEquals(Nervix.InspectionUnitKind.SINGLE, licenseUnit.kind()); assertNull(licenseUnit.index());
                    assertEquals(licenseUnit.owner(), licenseUnit.originNode()); assertNotEquals(0, licenseUnit.originIncarnation());
                    assertNotNull(licenseUnit.replicas()); assertEquals(32, licenseUnit.originFingerprint().length);
                    assertTrue(licenseUnit.originGeneration() >= 0 && licenseUnit.originRevision() >= 0);
                    assertEquals(Nervix.InspectionStage.STORED, licenseUnit.originStage());
                    assertEquals(7, licenseUnit.counts().rows());
                    for (var licenseSection : licenseUnit.sections()) {
                        try (licenseSection; var columns = licenseSection.schema()) {
                            assertFalse(licenseSection.name().isEmpty()); assertEquals(0, licenseSection.omittedRows());
                            assertNull(licenseSection.watermarkLow()); assertNull(licenseSection.watermarkHigh());
                            for (var licenseFrame : licenseSection.frames()) { licenseFrame.close(); }
                            for (var field : columns.fields(Nervix.Part.ROWS)) facts.put(field.name(), field.type());
                        }
                    }
                }
                assertEquals(Nervix.FieldType.STRING, facts.get("policy"));
                assertEquals(Nervix.FieldType.DATETIME, facts.get("licensing_time"));
                assertEquals(Nervix.FieldType.U64, facts.get("cluster_key_generation"));
                assertEquals(Nervix.FieldType.BOOL, facts.get("acknowledged"));
            }
            Nervix.Inspection inspection;
            try (var cancel = deadline(); var outcome = session.command(
                    "SHOW RELAY " + relay + " MATERIALIZED STATE record WHERE state.id = 71 LIMIT 1 FORMAT JSON;", cancel)) {
                inspection = outcome.stateInspection();
            }
            assertNotNull(inspection);
            assertNull(inspection.rejection()); assertNull(inspection.rejectionDetail());
            assertNull(inspection.counts()); assertNull(inspection.unitCount()); assertTrue(inspection.units().isEmpty());
            assertNull(inspection.continuation());
            assertEquals(cluster.domain, inspection.domain()); assertEquals("RELAY", inspection.entityKind());
            assertEquals(relay, inspection.entityName()); assertFalse(inspection.json().isEmpty());
            Nervix.InspectionTable table = inspection.table();
            inspection.close();
            assertNotNull(table);
            assertEquals("record", table.name()); assertEquals(1, table.rows()); assertNull(table.continuation());
            assertTrue(table.branchFailures().isEmpty());
            var column0 = table.columns().getFirst();
            assertEquals(new Nervix.InspectionColumn(Nervix.InspectionColumnScope.STATE, "id", "state.id"), column0);
            assertEquals(Nervix.InspectionColumnScope.STATE, column0.scope());
            assertEquals("id", column0.name());
            assertEquals("state.id", column0.displayName());
            var schema = table.schema();
            assertEquals("id", schema.fields(Nervix.Part.ROWS).getFirst().name());
            assertTrue(schema.fields(Nervix.Part.ROWS).get(10).sensitive());
            Nervix.InspectionFrame frame = table.frames().getFirst();
            table.close();
            assertEquals(1, frame.rowCount());
            try (var frameSchema = frame.schema()) {
                var expectedFields = schema.fields(Nervix.Part.ROWS);
                var actualFields = frameSchema.fields(Nervix.Part.ROWS);
                assertEquals(expectedFields.size(), actualFields.size());
                for (int index = 0; index < expectedFields.size(); index++) {
                    var expectedField = expectedFields.get(index); var actualField = actualFields.get(index);
                    assertEquals(expectedField.name(), actualField.name()); assertEquals(expectedField.levels(), actualField.levels());
                    assertEquals(expectedField.nullable(), actualField.nullable()); assertEquals(expectedField.sensitive(), actualField.sensitive());
                }
            }
            var buffer = frame.frame();
            byte[] expected = new byte[buffer.remaining()]; buffer.duplicate().get(expected);
            assertTrue(buffer.isReadOnly()); frame.close();
            try (var cancel = deadline(); var outcome = session.command("SHOW RELAY " + relay + " MATERIALIZED STATE missing FORMAT JSON;", cancel);
                    var refused = outcome.stateInspection()) {
                assertEquals(Nervix.InspectionRejection.UNKNOWN_TABLE, refused.rejection());
                assertTrue(refused.rejectionDetail().contains("record"));
                assertNull(refused.table());
                assertNull(refused.counts()); assertNull(refused.unitCount());
                assertNull(refused.continuation()); assertTrue(refused.units().isEmpty());
            }
            session.close(); System.gc();
            byte[] actual = new byte[buffer.remaining()]; buffer.duplicate().get(actual);
            assertArrayEquals(expected, actual);
            assertEquals("id", schema.fields(Nervix.Part.ROWS).getFirst().name()); schema.close();
            // ANCHOR_END: inspection
        } finally { session.close(); }
    }

    @Test
    void heldRowsNameTheColumnsOfTheirOrderingKey() throws Exception {
        var cluster = new Cluster();
        String held = cluster.unique("held"), ordered = cluster.unique("ordered"), key = cluster.unique("held_key");
        String reorderer = cluster.unique("holding"), ingestor = cluster.unique("held_in");
        var session = cluster.connect();
        try {
            completed(session, "CREATE RELAY " + held + " SCHEMA suite_row UNPARAMETRIZED;");
            completed(session, "CREATE RELAY " + ordered + " SCHEMA suite_row UNPARAMETRIZED;");
            completed(session, "CREATE SCHEMA " + key + " (amount I64, id U32);");
            completed(session, "CREATE REORDERER " + reorderer + " FROM " + held + " DETACHED "
                + "BY SCHEMA " + key + " INHERIT id SET amount = -input.amount MAX TIME 1h UNPARAMETRIZED "
                + "TO " + ordered + " INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;");
            completed(session, "CREATE CLIENT PRODUCER INGESTOR " + ingestor + " FROM SCHEMA suite_row "
                + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                + "TIMESTAMP NOW TO " + held + " INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
            // The key negates the row's amount, so the held row's key reads -5 beside its own 5.
            try (var writing = cluster.producer(session, ingestor); var schema = writing.schema();
                    var batch = build(schema, 73, 5); var cancel = deadline()) {
                long submission = writing.submit(batch, cancel);
                try (var result = writing.rejoin(submission, cancel)) {
                    assertEquals(Nervix.SubmissionResult.COMPLETED, result.info().result());
                }
            }
            // ANCHOR: ordering_key
            String read = "SHOW REORDERER " + reorderer + " STATE pending WHERE ordering_key.amount < 0 FORMAT JSON;";
            waitUntil(() -> {
                try (var cancel = deadline(); var outcome = session.command(read, cancel);
                        var inspection = outcome.stateInspection(); var table = inspection.table()) {
                    return table.rows() == 1;
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }, "the reorderer did not hold the row");
            try (var cancel = deadline(); var outcome = session.command(read, cancel);
                    var inspection = outcome.stateInspection(); var table = inspection.table()) {
                var columns = table.columns();
                // The key's fields keep their declared names, in the key schema's order, beside
                // the held row's own amount and id.
                assertEquals(List.of("ordering_key.amount", "ordering_key.id"), columns.stream()
                    .filter(column -> column.scope() == Nervix.InspectionColumnScope.ORDERING_KEY)
                    .map(Nervix.InspectionColumn::displayName).toList());
                assertTrue(columns.stream().anyMatch(column -> column.displayName().equals("state.amount")));
            }
            // ANCHOR_END: ordering_key
        } finally { session.close(); }
    }

    @Test
    void waitingRecordsNameTheColumnsOfTheirCorrelationKey() throws Exception {
        var cluster = new Cluster();
        String orders = cluster.unique("orders"), payments = cluster.unique("payments"), paired = cluster.unique("paired");
        String key = cluster.unique("pair_key"), pairs = cluster.unique("pair_row");
        String correlator = cluster.unique("pairing"), ingestor = cluster.unique("orders_in");
        var session = cluster.connect();
        try {
            completed(session, "CREATE RELAY " + orders + " SCHEMA suite_row UNPARAMETRIZED;");
            completed(session, "CREATE RELAY " + payments + " SCHEMA suite_row UNPARAMETRIZED;");
            completed(session, "CREATE SCHEMA " + key + " (amount I64, id U32);");
            completed(session, "CREATE SCHEMA " + pairs + " (id U32);");
            completed(session, "CREATE RELAY " + paired + " SCHEMA " + pairs + " UNPARAMETRIZED;");
            completed(session, "CREATE CORRELATOR " + correlator + " LEFT FROM " + orders + " RIGHT FROM " + payments
                + " DETACHED CORRELATE BY SCHEMA " + key
                + " LEFT INHERIT id SET amount = -left.amount RIGHT INHERIT id SET amount = -right.amount"
                + " MATCH EARLIEST MAX TIME 1h ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED"
                + " TO " + paired + " SET id = left.id FLUSH EACH 1h MAX BATCH SIZE 1MiB;");
            completed(session, "CREATE CLIENT PRODUCER INGESTOR " + ingestor + " FROM SCHEMA suite_row "
                + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                + "TIMESTAMP NOW TO " + orders + " INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
            // The key negates the order's amount, so the waiting order's key reads -5 beside its own 5.
            try (var writing = cluster.producer(session, ingestor); var schema = writing.schema();
                    var batch = build(schema, 73, 5); var cancel = deadline()) {
                long submission = writing.submit(batch, cancel);
                try (var result = writing.rejoin(submission, cancel)) {
                    assertEquals(Nervix.SubmissionResult.COMPLETED, result.info().result());
                }
            }
            // ANCHOR: correlation_key
            String read = "SHOW CORRELATOR " + correlator + " STATE left WHERE correlation_key.amount < 0 FORMAT JSON;";
            waitUntil(() -> {
                try (var cancel = deadline(); var outcome = session.command(read, cancel);
                        var inspection = outcome.stateInspection(); var table = inspection.table()) {
                    return table.rows() == 1;
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }, "the correlator did not hold the order");
            try (var cancel = deadline(); var outcome = session.command(read, cancel);
                    var inspection = outcome.stateInspection(); var table = inspection.table()) {
                var columns = table.columns();
                // The key's fields keep their declared names, in the key schema's order, beside
                // the waiting order's own amount and id.
                assertEquals(List.of("correlation_key.amount", "correlation_key.id"), columns.stream()
                    .filter(column -> column.scope() == Nervix.InspectionColumnScope.CORRELATION_KEY)
                    .map(Nervix.InspectionColumn::displayName).toList());
                assertTrue(columns.stream().anyMatch(column -> column.displayName().equals("state.amount")));
            }
            // ANCHOR_END: correlation_key
        } finally { session.close(); }
    }
}
