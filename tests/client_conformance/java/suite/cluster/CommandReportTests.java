package io.nervix.client.suite;

import static org.junit.jupiter.api.Assertions.*;
import static io.nervix.client.suite.support.Cluster.*;
import io.nervix.client.Nervix;
import io.nervix.client.suite.support.Cluster;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The typed reports of a DROP, a STOP, a change of state rows and a SYNC, the memory warnings of a
 * change and the memory report of a domain: what a dropped entity discarded, how a stop ended and what
 * it cut, what each partition changed, how far each partition of a domain came, what a change is planned
 * to need that its servers lack, and what a graph holds beside what it asked for. Each test creates its
 * own graph.
 */
@Tag("cluster")
public final class CommandReportTests {
    @Test
    void aDropReportSaysWhatTheDroppedEntityDiscarded() throws Exception {
        var cluster = new Cluster();
        String reorderer = cluster.unique("held");
        try (var session = cluster.connect();
                var writing = rowsHeldByAReorderer(session, cluster.domain, reorderer); var cancel = deadline()) {
            // ANCHOR: drop_report
            Nervix.DropReport report;
            try (var outcome = session.command("DROP REORDERER " + reorderer + ";", cancel)) {
                report = outcome.dropReport();
            }
            assertNotNull(report);
            assertEquals(1, report.entities().size());
            Nervix.DroppedEntity entity = report.entities().getFirst();
            assertEquals("REORDERER", entity.kind());
            assertEquals(reorderer, entity.name());
            assertEquals(Map.of(Nervix.DiscardedWorkKind.HELD_ROWS, 2L), entity.discarded());
            assertEquals(List.of(), report.unreported());
            // ANCHOR_END: drop_report
            assertNotNull(writing);
            try (var outcome = session.command("DROP RELAY ordered_" + reorderer + ";", cancel)) {
                assertEquals(Map.of(), outcome.dropReport().entities().getFirst().discarded());
            }
            try (var outcome = session.command("SHOW NODES;", cancel)) {
                assertNull(outcome.dropReport());
                assertNull(outcome.stopReport());
                assertNull(outcome.syncReport());
            }
        }
    }

    @Test
    void aStopReportSaysHowTheStopEndedAndWhatItCut() throws Exception {
        var cluster = new Cluster();
        String reorderer = cluster.unique("held");
        String domain = cluster.domain + "_" + cluster.unique("stop");
        try (var session = cluster.connect()) {
            completed(session, "CREATE UNPACED DOMAIN " + domain + ";");
        }
        try (var owner = cluster.connect(cluster.server, domain); var cancel = deadline()) {
            completed(owner, "START;");
            try (var writing = rowsHeldByAReorderer(owner, domain, reorderer)) {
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
                assertEquals("REORDERER", cut.entityKind());
                assertEquals(reorderer, cut.entity());
                assertEquals(Nervix.StopCutKind.REORDERER_ROWS, cut.kind());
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

    @Test
    void memoryWarningsSayWhatAChangeNeedsThatItsServersLack() throws Exception {
        var cluster = new Cluster();
        String domain = cluster.domain + "_" + cluster.unique("memory");
        try (var session = cluster.connect()) {
            completed(session, "CREATE UNPACED DOMAIN " + domain + ";");
        }
        try (var owner = cluster.connect(cluster.server, domain); var cancel = deadline()) {
            withoutMemoryWarnings(owner, cancel, "CREATE SCHEMA purchase ( customer STRING, amount I64 );");
            // ANCHOR: memory_warnings
            // No server has a pebibyte of room, so the change does not fit. It is made all the same.
            Nervix.MemoryWarnings warnings;
            try (var outcome = owner.command(
                    "CREATE RELAY purchases SCHEMA purchase UNPARAMETRIZED MEMORY REQUEST 1024TiB;", cancel)) {
                assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition());
                warnings = outcome.memoryWarnings();
            }
            assertNotNull(warnings);
            assertEquals(1, warnings.shortfalls().size());
            Nervix.ServerShortfall shortfall = warnings.shortfalls().getFirst();
            // What it stands on is the request of the statement, not what the graph's limits allow, and
            // no other server has the room either.
            var requested = new Nervix.PlannedMemory(1L << 50, false);
            assertEquals(List.of(
                new Nervix.NodeShortfall("RELAY", "purchases", 1, requested, Nervix.PlanBasis.REQUEST, null)
            ), shortfall.nodes());
            Nervix.MemoryRoom room = shortfall.room();
            assertEquals((1L << 50) - room.bytes(), shortfall.shortBy().bytes(), shortfall.server());
            // ANCHOR_END: memory_warnings
            assertEquals(requested, shortfall.planned());
            assertFalse(shortfall.shortBy().atLeast());
            assertEquals(room.bound() == Nervix.MemoryRoomBound.CONTROL_GROUP, room.controlGroup() != null);
            assertEquals(List.of(), warnings.awaiting());
            assertEquals(List.of(), warnings.crowded());

            withoutMemoryWarnings(owner, cancel, "CREATE SCHEMA customer_key ( customer STRING );");
            withoutMemoryWarnings(owner, cancel,
                "CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;");
            withoutMemoryWarnings(owner, cancel, "CREATE RELAY orders SCHEMA purchase PARAMETRIZED BY by_customer;");
            withoutMemoryWarnings(owner, cancel,
                "CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( customer string, amount integer );");
            withoutMemoryWarnings(owner, cancel,
                "CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA purchase;");
            withoutMemoryWarnings(owner, cancel,
                "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9' };");
            // The domain has not started, so no broker has said how many partitions the topic has.
            try (var outcome = owner.command("""
                    CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders' OFFSET BY DOMAIN
                      INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND
                      DECODE USING order_codec MEMORY REQUEST 2MiB
                      TO orders INHERIT ALL PARAMETRIZED BY by_customer SET customer = message.customer
                      FLUSH EACH 1s MAX BATCH SIZE 1MiB;""", cancel)) {
                assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
                warnings = outcome.memoryWarnings();
            }
            // The relay keeps one batch in each partition, and their number is not known.
            assertEquals(new Nervix.MemoryWarnings(
                List.of(),
                List.of(
                    new Nervix.AwaitingMemory("INGESTOR", "orders_in", new Nervix.PlannedMemory(6000L << 20, false), Nervix.PlanBasis.REQUEST),
                    new Nervix.AwaitingMemory("RELAY", "orders", new Nervix.PlannedMemory(1L << 20, true), Nervix.PlanBasis.MAXIMUM)
                ),
                List.of()
            ), warnings);
        }
    }

    private static void withoutMemoryWarnings(Nervix.Session session, Nervix.Cancel cancel, String statement) {
        try (var outcome = session.command(statement, cancel)) {
            assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
            assertNull(outcome.memoryWarnings(), statement);
        }
    }

    @Test
    void aMemoryReportShowsWhatAGraphHoldsBesideItsRequestAndItsLimit() throws Exception {
        var cluster = new Cluster();
        String domain = cluster.domain + "_" + cluster.unique("report");
        String reorderer = cluster.unique("held");
        try (var session = cluster.connect(); var cancel = deadline()) {
            completed(session, "CREATE UNPACED DOMAIN " + domain + ";");
            try (var outcome = session.command("SHOW NODES;", cancel)) {
                assertNull(outcome.domainMemory());
            }
        }
        try (var owner = cluster.connect(cluster.server, domain); var cancel = deadline()) {
            graphWithAWindowAndADestination(owner);
            // A stopped domain has no live branches to count.
            assertEquals(List.of(new Nervix.LiveBranches("by_customer", 3, null, List.of())),
                domainMemory(owner).branches());
            completed(owner, "START;");
            try (var writing = rowsHeldByAReorderer(owner, domain, reorderer)) {
                assertNotNull(writing);
                waitUntil(() -> rowsAreMeasured(owner, reorderer), "the rows of the reorderer were not measured");
                // ANCHOR: domain_memory
                Nervix.DomainMemory memory;
                try (var outcome = owner.command("DESCRIBE DOMAIN;", cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
                    memory = outcome.domainMemory();
                }
                Map<String, Nervix.GraphNodeMemory> nodes = new HashMap<>();
                for (Nervix.GraphNodeMemory node : memory.graphNodes()) {
                    nodes.put(node.entityKind() + " " + node.entity(), node);
                }

                // The window asks for 2 MiB for each branch, and its parametrizer allows three.
                Nervix.GraphNodeMemory window = nodes.get("WINDOW PROCESSOR per_hundred");
                assertEquals(2L << 20, window.plan().requestBytes());
                assertEquals(6L << 20, window.plan().planned().bytes());
                for (Nervix.GraphNodeOnServer onServer : window.servers()) {
                    // Without an answer there is nothing to show, and no figure of another time either.
                    assertNotNull(onServer.holdings(), onServer.server());
                    for (Nervix.GraphNodeHoldings holdings : onServer.holdings()) {
                        Nervix.LimitedUse limited = holdings.limits().getFirst();
                        assertEquals(Nervix.LimitedResource.WINDOW_STATE, limited.resource());
                        assertEquals(1L << 20, limited.limitBytes());
                        assertTrue(limited.fullestBytes() <= limited.limitBytes());
                    }
                }

                // The reorderer keeps two rows. Everything it holds is measured.
                Nervix.MemoryTotal kept = nodes.get("REORDERER " + reorderer).totals().getFirst();
                assertEquals(Nervix.PhysicalMemoryClass.HOST, kept.memoryClass());
                assertTrue(kept.held().bytes() > 0);
                assertFalse(kept.held().atLeast());

                // Nobody measures the request an HTTP client sends, so the figure is a lower bound.
                // The answers it reads are measured, and there are none.
                Nervix.GraphNodeHoldings sending =
                    nodes.get("EMITTER invoices").servers().getFirst().holdings().getFirst();
                assertTrue(sending.held().atLeast());
                Map<String, Nervix.ConnectorBuffer> buffers = new HashMap<>();
                for (Nervix.ConnectorBuffer buffer : sending.buffers()) {
                    buffers.put(buffer.buffer(), buffer);
                }
                assertNull(buffers.get("request_body").heldBytes());
                assertEquals(0L, buffers.get("response_body").heldBytes());
                // ANCHOR_END: domain_memory
                assertEquals(Nervix.PlanBasis.REQUEST, window.plan().basis());
                assertTrue(window.plan().maximum().bytes() >= 3L << 20);
                assertNull(nodes.get("REORDERER " + reorderer).plan().requestBytes());
                assertEquals(1, window.servers().size());
                Nervix.GraphNodeOnServer onServer = window.servers().getFirst();
                assertEquals(new Nervix.PlannedMemory(6L << 20, false), onServer.planned());
                // No customer bought anything yet, so no copy of the window runs.
                assertEquals(List.of(new Nervix.LimitedUse(Nervix.LimitedResource.WINDOW_STATE, 1L << 20, 0, 0, 0)),
                    onServer.holdings().getFirst().limits());
                for (Nervix.ConnectorBuffer buffer : sending.buffers()) {
                    assertEquals("HTTP", buffer.connector());
                    assertEquals("REQUEST", buffer.entity());
                    // What bounds a buffer is told only where nobody measures it.
                    assertEquals(buffer.heldBytes() == null, buffer.boundedBy() != null, buffer.buffer());
                }
                Nervix.ConnectorBuffer requestBuffer = buffers.get("request_body");
                assertEquals("unknown", requestBuffer.accounting());
                assertEquals(requestBuffer.boundedBy(), requestBuffer.declaredBound());
                assertEquals("operation", requestBuffer.owner());
                assertNull(requestBuffer.ownerCount());
                assertNull(requestBuffer.sharedClient());
                assertEquals(1, requestBuffer.limits().size());
                Nervix.ConnectorBufferLimit requestLimit = requestBuffer.limits().getFirst();
                assertEquals(1L, requestLimit.amount());
                assertEquals("requests", requestLimit.unit());
                assertEquals("per_owner", requestLimit.scope());
                assertEquals("measured", buffers.get("response_body").accounting());
                assertTrue(memory.totals().getFirst().held().bytes() >= kept.held().bytes());
                assertReportAddsUp(memory);
            }
        }
    }

    /**
     * A window processor that asks for memory and limits its state, for up to three customers, and an
     * emitter that writes what the windows give to an HTTP service. No record reaches either.
     */
    private static void graphWithAWindowAndADestination(Nervix.Session owner) {
        for (String statement : List.of(
                "CREATE SCHEMA purchase ( customer STRING, amount I64 );",
                "CREATE SCHEMA customer_key ( customer STRING );",
                "CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 5m MAX BRANCHES 3 EVICT LRU;",
                "CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_customer;",
                "CREATE RELAY largest SCHEMA purchase PARAMETRIZED BY by_customer;",
                """
                CREATE WINDOW PROCESSOR per_hundred FROM purchases
                  WIDTH 100 MESSAGES STEP 100 MESSAGES MAX STATE SIZE 1MiB
                  PARAMETRIZED BY by_customer MEMORY REQUEST 2MiB
                  TO largest SET customer = FIRST(input.customer), amount = MAX(input.amount);""",
                "CREATE HTTP CLIENT billing CONFIG { endpoint = 'http://127.0.0.1:9', timeout_ms = 5000 };",
                """
                CREATE HTTP REQUEST EMITTER invoices FROM largest ATTACHED
                  TO billing METHOD 'POST' PATH '/invoices' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
                  MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY FLUSH IMMEDIATE;""")) {
            completed(owner, statement);
        }
    }

    private static Nervix.DomainMemory domainMemory(Nervix.Session owner) {
        try (var cancel = deadline(); var outcome = owner.command("DESCRIBE DOMAIN;", cancel)) {
            assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
            return outcome.domainMemory();
        }
    }

    /**
     * Whether every server answered the memory report, every branch was counted and the rows
     * {@code reorderer} keeps are among what is held.
     */
    private static boolean rowsAreMeasured(Nervix.Session owner, String reorderer) {
        Nervix.DomainMemory memory = domainMemory(owner);
        for (Nervix.ServerMemory server : memory.servers()) {
            if (server.unavailable() != null) return false;
        }
        for (Nervix.LiveBranches branches : memory.branches()) {
            if (branches.counted() == null || !branches.uncounted().isEmpty()) return false;
        }
        for (Nervix.GraphNodeMemory node : memory.graphNodes()) {
            if (node.entity().equals(reorderer)) return node.totals().getFirst().held().bytes() > 0;
        }
        return false;
    }

    /**
     * The figures of each graph node, of each server and of the graph describe the same bytes, all of
     * them in the servers' RAM, and every server and every branch is among them.
     */
    private static void assertReportAddsUp(Nervix.DomainMemory memory) {
        var ram = new Nervix.PhysicalMemory(Nervix.PhysicalMemoryClass.HOST, null, null);
        for (Nervix.GraphNodeMemory node : memory.graphNodes()) {
            // Nothing is planned for a parametrizer, which holds what its live branches cost.
            assertEquals(node.entityKind().equals("PARAMETRIZER"), node.plan() == null, node.entity());
            long held = 0;
            for (Nervix.GraphNodeOnServer onServer : node.servers()) {
                assertNotNull(onServer.holdings(), node.entity() + " on " + onServer.server());
                for (Nervix.GraphNodeHoldings holdings : onServer.holdings()) {
                    assertEquals(ram, holdings.memory());
                    assertEquals(holdings.ownBytes() + holdings.sharedBytes(), holdings.held().bytes(), node.entity());
                    held += holdings.held().bytes();
                }
            }
            assertEquals(1, node.totals().size(), node.entity());
            assertEquals(held, node.totals().getFirst().held().bytes(), node.entity());
        }
        long onServers = 0;
        for (Nervix.ServerMemory server : memory.servers()) {
            assertNull(server.unavailable(), server.server());
            Nervix.ServerReading reading = server.reading();
            assertTrue(reading.heldBytes() <= reading.dataLimitBytes(), server.server());
            assertNotNull(reading.room());
            assertEquals(1, reading.memories().size());
            Nervix.HeldInMemory held = reading.memories().getFirst();
            assertEquals(ram, held.memory());
            onServers += held.held().bytes();
        }
        assertEquals(List.of(new Nervix.MemoryTotal(
            Nervix.PhysicalMemoryClass.HOST, new Nervix.MeasuredMemory(onServers, true))), memory.totals());
        assertEquals(List.of(new Nervix.LiveBranches("by_customer", 3, 0L, List.of())), memory.branches());
        assertEquals(List.of(), memory.crowded());
    }

    @Test
    void aStateChangeReportSaysWhatEachPartitionChanged() throws Exception {
        var cluster = new Cluster();
        String deduplicator = cluster.unique("seen");
        try (var session = cluster.connect(); var cancel = deadline()) {
            readingsSeenByADeduplicator(session, cluster.domain, deduplicator);
            // ANCHOR: state_change
            // One sensor's reading is zero, so the condition cannot be evaluated in that sensor's
            // branch, which keeps its key. The other three sensors' keys go.
            Nervix.StateChangeReport report;
            try (var outcome = session.command(
                    "DELETE DEDUPLICATOR " + deduplicator + " STATE keys WHERE 100 / state.reading > 10;", cancel)) {
                assertEquals(Nervix.Disposition.FAILED, outcome.disposition());
                report = outcome.stateChange();
            }
            assertNotNull(report);
            assertEquals("DEDUPLICATOR", report.entityKind());
            assertEquals(deduplicator, report.entity());
            assertEquals("keys", report.table());
            assertEquals(Nervix.StateChangeOperation.DELETE, report.operation());
            assertEquals(1, report.failedBranches().size());
            Nervix.FailedBranchChange failed = report.failedBranches().getFirst();
            assertEquals(Nervix.StateChangeFailure.CONDITION_FAILED, failed.failure());
            // A branch key can be sensitive, so its fingerprint names the branch.
            assertEquals(32, failed.branch().length);
            assertEquals(0, report.failedBranchesNotShown());
            long deleted = 0;
            for (Nervix.PartitionStateChange change : report.partitions()) {
                if (change.partition().equals(failed.partition())) {
                    assertEquals(Nervix.PartitionChangeOutcome.FAILED, change.outcome());
                    assertEquals(Nervix.StateChangeFailure.CONDITION_FAILED, change.failure());
                } else {
                    assertEquals(Nervix.PartitionChangeOutcome.APPLIED, change.outcome());
                    assertNull(change.failure());
                }
                deleted += change.rowsChanged();
            }
            assertEquals(3, deleted);
            // ANCHOR_END: state_change
            assertEquals(List.of(0L, 1L), report.partitions().stream().map(Nervix.PartitionStateChange::partition).toList());
            assertEquals(4, report.partitions().stream().mapToLong(Nervix.PartitionStateChange::branchesExamined).sum());
            assertEquals(3, report.partitions().stream().mapToLong(Nervix.PartitionStateChange::branchesChanged).sum());
            for (Nervix.PartitionStateChange change : report.partitions()) {
                assertEquals(0, change.rowsInFlight());
                assertNull(change.cancellation());
            }

            try (var outcome = session.command("DELETE DEDUPLICATOR " + deduplicator + " STATE keys CANCEL AFTER 0s;", cancel)) {
                assertEquals(Nervix.Disposition.FAILED, outcome.disposition());
                assertEquals(List.of(), outcome.stateChange().failedBranches());
                assertEquals(2, outcome.stateChange().partitions().size());
                for (Nervix.PartitionStateChange change : outcome.stateChange().partitions()) {
                    assertEquals(Nervix.PartitionChangeOutcome.CANCELLED, change.outcome());
                    assertEquals(Nervix.StateChangeCancellation.LIMIT_PASSED, change.cancellation());
                    assertEquals(0, change.branchesExamined());
                }
            }
            try (var outcome = session.command("DELETE DEDUPLICATOR " + deduplicator + " STATE keys;", cancel)) {
                assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition());
                long rest = 0;
                for (Nervix.PartitionStateChange change : outcome.stateChange().partitions()) {
                    assertEquals(Nervix.PartitionChangeOutcome.APPLIED, change.outcome());
                    rest += change.rowsChanged();
                }
                assertEquals(1, rest);
            }

            String relay = "signals_" + deduplicator;
            waitUntil(() -> recordsKept(session, relay, "state.reading >= 0") == 4, "the relay did not keep four readings");
            // Dividing by the reading fails for the sensor whose reading is zero, which keeps its record.
            try (var outcome = session.command(
                    "UPDATE RELAY " + relay + " MATERIALIZED STATE record SET reading = 100 / state.reading;", cancel)) {
                assertEquals(Nervix.Disposition.FAILED, outcome.disposition());
                Nervix.StateChangeReport updated = outcome.stateChange();
                assertEquals("RELAY", updated.entityKind());
                assertEquals(relay, updated.entity());
                assertEquals("record", updated.table());
                assertEquals(Nervix.StateChangeOperation.UPDATE, updated.operation());
                assertEquals(1, updated.failedBranches().size());
                assertEquals(Nervix.StateChangeFailure.ASSIGNMENT_FAILED, updated.failedBranches().getFirst().failure());
                assertEquals(3, updated.partitions().stream().mapToLong(Nervix.PartitionStateChange::rowsChanged).sum());
            }
            assertEquals(1, recordsKept(session, relay, "state.reading = 0"));
            assertEquals(3, recordsKept(session, relay, "state.reading > 10"));
            try (var outcome = session.command("SHOW NODES;", cancel)) {
                assertNull(outcome.stateChange());
            }

            // Stateful inferencer UPDATE and DELETE in a dedicated domain so cluster.domain keeps no resources.
            String inferDomain = cluster.domain + "_" + cluster.unique("infer");
            completed(session, "CREATE UNPACED DOMAIN " + inferDomain + ";");
            try (var infer = cluster.connect(cluster.server, inferDomain)) {
                completed(infer, "CREATE RESOURCE inference;");
                try (var upload = infer.prepare(
                        "UPLOAD RESOURCE inference VERSION '" + cluster.onnxFixtures + "';", null);
                        var uploaded = infer.execute(upload, cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, uploaded.disposition(), uploaded.message());
                }
                for (String statement : List.of(
                        "CREATE SCHEMA feat ( sensor U32, x F32, y F32 );",
                        "CREATE SCHEMA scored ( score ARRAY<F32, 1> );",
                        "CREATE SCHEMA running_state ( total ARRAY<F32, 2> );",
                        "CREATE SCHEMA sensor_key ( sensor U32 );",
                        "CREATE PARAMETRIZER by_sensor SCHEMA sensor_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;",
                        "CREATE RELAY feats SCHEMA feat PARAMETRIZED BY by_sensor;",
                        "CREATE RELAY scores SCHEMA scored PARAMETRIZED BY by_sensor;",
                        "CREATE CLIENT PRODUCER INGESTOR feats_in FROM SCHEMA feat "
                            + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                            + "TIMESTAMP NOW TO feats INHERIT ALL PARAMETRIZED BY by_sensor "
                            + "SET sensor = message.sensor FLUSH IMMEDIATE;",
                        "CREATE INFERENCER running FROM feats "
                            + "USING RESOURCE inference VERSION 1 FILE 'running_sum.onnx' WORKING MEMORY RELEASED "
                            + "INPUTS { 'features' DENSE TENSOR<F32>[2] = [input.x, input.y], "
                            + "'state_in' DENSE TENSOR<F32>[2] = state.total } "
                            + "STATE SCHEMA running_state INITIALIZE { total = [1.0, 10.0] } "
                            + "SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } "
                            + "OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } "
                            + "PARAMETRIZED BY by_sensor TO scores SET score = score FLUSH IMMEDIATE;",
                        "START;")) {
                    completed(infer, statement);
                }
                try (var fields = new Nervix.Fields()) {
                    fields.add("sensor", Nervix.FieldType.U32, 0, false, false);
                    fields.add("x", Nervix.FieldType.F32, 0, false, false);
                    fields.add("y", Nervix.FieldType.F32, 0, false, false);
                    try (var writing = infer.openProducer(inferDomain, "feats_in", fields, 1, BYTES, cancel);
                            var schema = writing.schema(); var builder = new Nervix.BatchBuilder(schema, 2)) {
                        var sensors = ByteBuffer.allocate(8).order(ByteOrder.nativeOrder());
                        var xs = ByteBuffer.allocate(8).order(ByteOrder.nativeOrder());
                        var ys = ByteBuffer.allocate(8).order(ByteOrder.nativeOrder());
                        sensors.putInt(1).putInt(2);
                        xs.putFloat(1.0f).putFloat(100.0f);
                        ys.putFloat(10.0f).putFloat(1000.0f);
                        builder.fixed(0, 0, sensors.array());
                        builder.fixed(1, 0, xs.array());
                        builder.fixed(2, 0, ys.array());
                        try (var batch = builder.finish();
                                var out = writing.rejoin(writing.submit(batch, cancel), cancel)) {
                            assertEquals(Nervix.SubmissionResult.COMPLETED, out.info().result());
                        }
                    }
                }
                waitUntil(() -> inferencerStateRows(infer, "") == 2, "the inferencer carrying two branch states");
                try (var out = infer.command(
                        "UPDATE INFERENCER running STATE state SET total = [50.0, 500.0] WHERE branch.sensor = 1;",
                        cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, out.disposition(), out.message());
                    Nervix.StateChangeReport updatedInfer = out.stateChange();
                    assertEquals("INFERENCER", updatedInfer.entityKind());
                    assertEquals("running", updatedInfer.entity());
                    assertEquals("state", updatedInfer.table());
                    assertEquals(Nervix.StateChangeOperation.UPDATE, updatedInfer.operation());
                    assertEquals(1, updatedInfer.partitions().stream().mapToLong(Nervix.PartitionStateChange::rowsChanged).sum());
                }
                assertEquals(1, inferencerStateRows(infer, "WHERE max(state.total) > 400.0 AND max(state.total) < 600.0"));
                try (var out = infer.command(
                        "DELETE INFERENCER running STATE state WHERE branch.sensor = 2;", cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, out.disposition(), out.message());
                    Nervix.StateChangeReport deletedInfer = out.stateChange();
                    assertEquals("INFERENCER", deletedInfer.entityKind());
                    assertEquals("running", deletedInfer.entity());
                    assertEquals("state", deletedInfer.table());
                    assertEquals(Nervix.StateChangeOperation.DELETE, deletedInfer.operation());
                    assertEquals(1, deletedInfer.partitions().stream().mapToLong(Nervix.PartitionStateChange::rowsChanged).sum());
                }
                assertEquals(1, inferencerStateRows(infer, ""));
            }
        }
    }

    private static long inferencerStateRows(Nervix.Session session, String where) {
        try (var cancel = deadline();
                var outcome = session.command(
                    "SHOW INFERENCER running STATE state " + where + " FORMAT JSON;", cancel);
                var inspection = outcome.stateInspection();
                var table = inspection.table()) {
            return table.rows();
        }
    }

    /** How many of the records {@code relay} keeps satisfy {@code condition}. */
    private static long recordsKept(Nervix.Session session, String relay, String condition) {
        try (var cancel = deadline();
                var outcome = session.command(
                    "SHOW RELAY " + relay + " MATERIALIZED STATE record WHERE " + condition + " FORMAT JSON;", cancel);
                var inspection = outcome.stateInspection();
                var table = inspection.table()) {
            return table.rows();
        }
    }

    /**
     * Has {@code deduplicator} let one reading of each of four sensors through, which it remembers in
     * the sensor's own branch, where relay {@code signals_<deduplicator>} keeps the reading as its
     * record. The first sensor's reading is zero.
     */
    private static void readingsSeenByADeduplicator(Nervix.Session session, String domain, String deduplicator) {
        for (String statement : List.of(
                "CREATE SCHEMA signal_" + deduplicator + " ( sensor U32, reading I64 );",
                "CREATE SCHEMA sensor_" + deduplicator + " ( sensor U32 );",
                "CREATE SCHEMA reading_key_" + deduplicator + " ( reading I64 );",
                "CREATE PARAMETRIZER by_sensor_" + deduplicator + " SCHEMA sensor_" + deduplicator
                    + " TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;",
                "CREATE RELAY signals_" + deduplicator + " SCHEMA signal_" + deduplicator
                    + " PARAMETRIZED BY by_sensor_" + deduplicator + " WITH MATERIALIZED STATE LAST BY TIMESTAMP;",
                "CREATE RELAY fresh_" + deduplicator + " SCHEMA signal_" + deduplicator
                    + " PARAMETRIZED BY by_sensor_" + deduplicator + ";",
                "CREATE CLIENT PRODUCER INGESTOR signals_in_" + deduplicator + " FROM SCHEMA signal_" + deduplicator + " "
                    + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                    + "TIMESTAMP NOW TO signals_" + deduplicator + " INHERIT ALL "
                    + "PARAMETRIZED BY by_sensor_" + deduplicator + " SET sensor = message.sensor FLUSH IMMEDIATE;",
                "CREATE DEDUPLICATOR " + deduplicator + " FROM signals_" + deduplicator + " "
                    + "DEDUPLICATE ON SCHEMA reading_key_" + deduplicator + " INHERIT reading MAX TIME 1h "
                    + "PARAMETRIZED BY by_sensor_" + deduplicator + " TO fresh_" + deduplicator
                    + " INHERIT ALL FLUSH IMMEDIATE;")) {
            completed(session, statement);
        }
        try (var fields = new Nervix.Fields(); var cancel = deadline()) {
            fields.add("sensor", Nervix.FieldType.U32, 0, false, false);
            fields.add("reading", Nervix.FieldType.I64, 0, false, false);
            try (var writing = session.openProducer(domain, "signals_in_" + deduplicator, fields, 1, BYTES, cancel);
                    var schema = writing.schema(); var builder = new Nervix.BatchBuilder(schema, 4)) {
                var sensors = ByteBuffer.allocate(16).order(ByteOrder.nativeOrder());
                var readings = ByteBuffer.allocate(32).order(ByteOrder.nativeOrder());
                for (int sensor = 1; sensor <= 4; sensor++) sensors.putInt(sensor);
                for (long reading : new long[] {0, 4, 5, 8}) readings.putLong(reading);
                builder.fixed(0, 0, sensors.array());
                builder.fixed(1, 0, readings.array());
                try (var batch = builder.finish(); var outcome = writing.rejoin(writing.submit(batch, cancel), cancel)) {
                    assertEquals(Nervix.SubmissionResult.COMPLETED, outcome.info().result());
                }
            }
        }
    }

    @Test
    void aSyncReportSaysHowFarEachPartitionCame() throws Exception {
        var cluster = new Cluster();
        String reorderer = cluster.unique("held");
        String emitter = cluster.unique("receipts");
        String domain = cluster.domain + "_" + cluster.unique("sync");
        try (var session = cluster.connect()) {
            completed(session, "CREATE UNPACED DOMAIN " + domain + ";");
        }
        try (var owner = cluster.connect(cluster.server, domain); var cancel = deadline()) {
            completed(owner, "START;");
            for (String statement : List.of(
                    "CREATE SCHEMA row_" + emitter + " ( id U32 );",
                    "CREATE RELAY rows_" + emitter + " SCHEMA row_" + emitter + " UNPARAMETRIZED;",
                    "CREATE CLIENT CONSUMER EMITTER " + emitter + " FROM rows_" + emitter + " TO SCHEMA row_" + emitter
                        + " MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s "
                        + "INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;")) {
                completed(owner, statement);
            }
            try (var writing = rowsHeldByAReorderer(owner, domain, reorderer)) {
                assertNotNull(writing);
                // ANCHOR: sync_report
                Nervix.SyncReport report;
                try (var outcome = owner.command("SYNC DURABLE TO OWNER;", cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
                    report = outcome.syncReport();
                }
                assertNotNull(report);
                assertEquals(domain, report.domain());
                assertEquals(Nervix.SyncLevel.DURABLE_TO_OWNER, report.level());
                assertEquals(Nervix.SyncEnding.REACHED, report.ending());
                for (Nervix.PartitionSync partition : report.partitions()) {
                    assertEquals(Nervix.PartitionSyncOutcome.REACHED, partition.outcome());
                    assertNotNull(partition.owner());
                }
                // What an emitter has not sent yet has no saved form, so no SYNC covers it.
                assertEquals(1, report.unsaved().size());
                Nervix.UnsavedStates kept = report.unsaved().getFirst();
                assertEquals("EMITTER", kept.entityKind());
                assertEquals(emitter, kept.entity());
                assertEquals(List.of(Nervix.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS), kept.states());
                // ANCHOR_END: sync_report
                assertNull(report.levelReplicas());
                assertNull(report.cancelAfterNanos());
                List<String> entities = new ArrayList<>();
                for (Nervix.PartitionSync partition : report.partitions()) {
                    entities.add(partition.entityKind() + " " + partition.entity());
                    assertEquals(Nervix.InspectionUnitKind.SINGLE, partition.unitKind());
                    assertNull(partition.unitIndex());
                    assertEquals(0, partition.asked());
                    assertNull(partition.waitingFor());
                    assertNull(partition.failure());
                }
                assertEquals(List.of("EMITTER " + emitter, "INGESTOR readings_in_" + reorderer, "REORDERER " + reorderer), entities);
                completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 8;");
                try {
                    waitUntil(() -> everyPartitionWaitsForMoreServers(owner), "no partition waited for more servers");
                } finally {
                    completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;");
                }
                try (var outcome = owner.command("STOP;", cancel)) {
                    assertEquals(Nervix.Disposition.COMPLETED, outcome.disposition(), outcome.message());
                    assertNull(outcome.syncReport());
                }
            }
        }
    }

    /**
     * Asks for more replicas than the cluster has servers, which only the statement's own limit ends.
     * A partition that was still saving then waited for that, so the caller asks again.
     */
    private static boolean everyPartitionWaitsForMoreServers(Nervix.Session owner) {
        // ANCHOR: sync_report_cancelled
        Nervix.SyncReport report;
        try (var cancel = deadline();
                var outcome = owner.command("SYNC IN MEMORY TO 8 REPLICAS CANCEL AFTER 1s;", cancel)) {
            assertEquals(Nervix.Disposition.FAILED, outcome.disposition());
            report = outcome.syncReport();
        }
        assertNotNull(report);
        assertEquals(Nervix.SyncEnding.CANCELLED_BY_LIMIT, report.ending());
        List<Nervix.SyncWait> waits = new ArrayList<>();
        for (Nervix.PartitionSync partition : report.partitions()) {
            assertEquals(Nervix.PartitionSyncOutcome.CANCELLED, partition.outcome());
            assertTrue(partition.confirmed() < partition.asked());
            assertNotNull(partition.waitingFor());
            waits.add(partition.waitingFor());
        }
        // ANCHOR_END: sync_report_cancelled
        assertEquals(Nervix.SyncLevel.IN_MEMORY_TO_REPLICAS, report.level());
        assertEquals(8L, report.levelReplicas());
        assertEquals(1_000_000_000L, report.cancelAfterNanos());
        for (Nervix.SyncWait wait : waits) {
            if (wait.kind() != Nervix.SyncWaitKind.SERVERS) return false;
            // A server beside the owner keeps each copy, and the cluster has at most three.
            assertTrue(wait.assigned() < 3);
            assertNull(wait.states());
            assertNull(wait.nodes());
        }
        assertEquals(3, waits.size());
        return true;
    }

    /**
     * Two rows a reorderer holds back until its route's hourly flush, published through a client
     * ingestor whose producer stays open with their submission pending.
     */
    private static Nervix.Producer rowsHeldByAReorderer(Nervix.Session owner, String domain, String reorderer) {
        for (String statement : List.of(
                "CREATE SCHEMA reading_" + reorderer + " ( id U32 );",
                "CREATE RELAY readings_" + reorderer + " SCHEMA reading_" + reorderer + " UNPARAMETRIZED;",
                "CREATE RELAY ordered_" + reorderer + " SCHEMA reading_" + reorderer + " UNPARAMETRIZED;",
                "CREATE CLIENT PRODUCER INGESTOR readings_in_" + reorderer + " FROM SCHEMA reading_" + reorderer + " "
                    + "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
                    + "TIMESTAMP NOW TO readings_" + reorderer + " INHERIT ALL UNPARAMETRIZED "
                    + "FLUSH IMMEDIATE;",
                "CREATE REORDERER " + reorderer + " FROM readings_" + reorderer + " BY SCHEMA reading_" + reorderer
                    + " INHERIT id MAX TIME 1h "
                    + "UNPARAMETRIZED TO ordered_" + reorderer + " INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;")) {
            completed(owner, statement);
        }
        Nervix.Producer writing;
        try (var fields = new Nervix.Fields(); var cancel = deadline()) {
            fields.add("id", Nervix.FieldType.U32, 0, false, false);
            writing = owner.openProducer(domain, "readings_in_" + reorderer, fields, 1, BYTES, cancel);
        }
        try (var schema = writing.schema(); var builder = new Nervix.BatchBuilder(schema, 2)) {
            builder.fixed(0, 0, ByteBuffer.allocate(8).order(ByteOrder.nativeOrder()).putInt(1).putInt(2).array());
            try (var batch = builder.finish(); var cancel = deadline()) {
                writing.submit(batch, cancel);
            }
        }
        waitUntil(() -> heldRows(owner, reorderer) == 2, "the reorderer did not hold both rows");
        return writing;
    }

    private static long heldRows(Nervix.Session owner, String reorderer) {
        try (var cancel = deadline();
                var outcome = owner.command("SHOW REORDERER " + reorderer + " STATE pending FORMAT JSON;", cancel);
                var inspection = outcome.stateInspection();
                var table = inspection == null ? null : inspection.table()) {
            return table == null ? 0 : table.rows();
        }
    }
}
