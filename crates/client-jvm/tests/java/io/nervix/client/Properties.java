package io.nervix.client;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Bounded valid cases driven by the registered Rust Bolero targets through an embedded JVM. */
public final class Properties {
    public static void submissionRows(Nervix.Submission submission) {
        try (submission) {
            var info = submission.info();
            if (info.result() != Nervix.SubmissionResult.ROW_OUTCOMES
                    || info.rowCount() != 7 || info.incomplete().size() != 5) {
                throw new AssertionError("the submission must carry the five noncompleted rows");
            }
            var entries = info.incomplete();
            if (entries.get(0).row() != 0 || entries.get(0).result() != Nervix.SubmissionRowResult.REJECTED
                    || entries.get(0).message().isEmpty() || entries.get(0).retryAfterNanos() != null
                    || entries.get(1).row() != 2 || entries.get(1).result() != Nervix.SubmissionRowResult.ACK_TIMED_OUT
                    || entries.get(1).message().isEmpty() || entries.get(1).retryAfterNanos() != null
                    || entries.get(2).row() != 4 || entries.get(2).result() != Nervix.SubmissionRowResult.INTERRUPTED
                    || !entries.get(2).message().isEmpty() || entries.get(2).retryAfterNanos() != null
                    || entries.get(3).row() != 5 || entries.get(3).result() != Nervix.SubmissionRowResult.THROTTLED
                    || !entries.get(3).message().isEmpty()
                    || !Long.valueOf(250_000_000L).equals(entries.get(3).retryAfterNanos())
                    || entries.get(4).row() != 6 || entries.get(4).result() != Nervix.SubmissionRowResult.NOT_TAKEN
                    || !entries.get(4).message().isEmpty() || entries.get(4).retryAfterNanos() != null) {
                throw new AssertionError("the JVM must preserve each index, result, retryAfterNanos and diagnostic");
            }
        }
    }

    private Properties() {}
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
    public static void inspectionPage(Nervix.Inspection inspection, String json, byte[] expectedFrame, long expectedIndex) {
        require(inspection.domain().equals("sales") && inspection.entityKind().equals("RELAY") && inspection.entityName().equals("events"), "entity identity");
        require(inspection.json().equals(json), "complete lossless JSON");
        require(inspection.rejection() == null && inspection.unitCount() == 1, "page metadata");
        require(inspection.continuation().equals("opaque\0position"), "opaque continuation");
        require(inspection.counts().equals(new Nervix.InspectionCounts(2, 2, 80)), "complete counts");
        var units = inspection.units();
        require(units.size() == 1, "all units");
        var unit = units.getFirst();
        inspection.close();
        require(unit.kind() == Nervix.InspectionUnitKind.INSTANCE && unit.index() == expectedIndex, "unit kind and full index");
        require(unit.owner().equals("node_a") && unit.replicas().equals(List.of("node_b", "node_c")), "owner and replica order");
        require(unit.originNode().equals("node_a") && unit.originIncarnation() == -1L, "origin identity");
        byte[] fingerprint = new byte[32]; Arrays.fill(fingerprint, (byte) 37);
        require(Arrays.equals(unit.originFingerprint(), fingerprint), "origin fingerprint");
        require(unit.originGeneration() == -1L && unit.originRevision() == -1L && unit.originStage() == Nervix.InspectionStage.STORED, "origin coordinates");
        require(unit.counts().equals(new Nervix.InspectionCounts(2, 2, 80)), "unit counts");
        var sections = unit.sections();
        require(sections.size() == 1, "all sections");
        var section = sections.getFirst();
        unit.close();
        require(section.name().equals("records") && section.omittedRows() == 1, "section metadata");
        require(section.watermarkLow() == 3 && section.watermarkHigh() == 4, "watermark columns");
        var schema = section.schema();
        require(schema.parametrizer().equals("by_tenant") && schema.fields(Nervix.Part.BRANCH).getFirst().sensitive(), "branch schema");
        var fields = schema.fields(Nervix.Part.ROWS);
        require(fields.stream().map(Nervix.Field::name).toList().equals(List.of("sequence", "secret", "sample", "low", "high", "note", "raw", "text")), "field order");
        require(fields.getFirst().type() == Nervix.FieldType.U64 && fields.get(1).sensitive() && fields.get(5).nullable(), "field metadata");
        var frames = section.frames();
        require(frames.size() == 1, "all frames");
        var frame = frames.getFirst();
        section.close();
        require(frame.rowCount() == 1, "frame rows");
        try (var frameSchema = frame.schema()) { require(descriptions(frameSchema.fields(Nervix.Part.ROWS)).equals(descriptions(fields)), "frame/schema identity"); }
        var buffer = frame.frame();
        require(buffer.isReadOnly(), "read-only verified frame");
        require(Arrays.equals(bytes(buffer), expectedFrame), "exact original frame bytes");
        var slice = buffer.slice(3, buffer.remaining() - 3);
        frame.close();
        System.gc();
        require(Arrays.equals(bytes(buffer), expectedFrame), "frame buffer survives close and GC");
        buffer = null;
        System.gc();
        require(Arrays.equals(bytes(slice), Arrays.copyOfRange(expectedFrame, 3, expectedFrame.length)), "slice retains the native lease");
        require(descriptions(schema.fields(Nervix.Part.ROWS)).equals(descriptions(fields)), "schema survives parent close");
        schema.close();
    }
    private static byte[] bytes(ByteBuffer source) {
        byte[] result = new byte[source.remaining()]; source.duplicate().get(result); return result;
    }
    private static List<Expected> descriptions(List<Nervix.Field> fields) {
        return fields.stream().map(field -> new Expected(field.name(), field.levels(), field.nullable(), field.sensitive())).toList();
    }
    public static void inspectionRefused(Nervix.Inspection inspection, String json, int code) {
        try (inspection) {
            require(inspection.rejection().code() == code, "exact refusal kind");
            require("offered tables: record".equals(inspection.rejectionDetail()), "exact refusal detail");
            require(inspection.table() == null, "a refusal has no table");
            require(inspection.domain().equals("sales") && inspection.entityName().equals("plain"), "refused identity");
            require(inspection.counts() == null && inspection.unitCount() == null && inspection.continuation() == null && inspection.units().isEmpty(), "a refusal is distinct from an empty page");
            require(inspection.json().equals(json), "complete refused JSON");
        }
    }
    public static void inspectionTable(Nervix.Inspection inspection, String json, byte[] expectedFrame) {
        require(inspection.json().equals(json), "complete table JSON");
        require(inspection.rejection() == null && inspection.rejectionDetail() == null, "table has no refusal");
        require(inspection.counts() == null && inspection.unitCount() == null && inspection.units().isEmpty(), "table has no unit page");
        require("opaque\0table".equals(inspection.continuation()), "table continuation on envelope");
        var table = inspection.table();
        require(table != null, "flat table present");
        inspection.close();
        try (table) {
            require("record".equals(table.name()) && table.rows() == 1, "table metadata");
            require("opaque\0table".equals(table.continuation()), "table continuation");
            var columns = table.columns();
            require(columns.size() == 5, "all table columns");
            require(columns.get(0).equals(new Nervix.InspectionColumn(Nervix.InspectionColumnScope.PARTITION, "partition", "partition")), "partition column");
            require(columns.get(1).equals(new Nervix.InspectionColumn(Nervix.InspectionColumnScope.BRANCH, "tenant", "branch.tenant")), "branch column");
            require(columns.get(2).equals(new Nervix.InspectionColumn(Nervix.InspectionColumnScope.STATE, "sequence", "state.sequence")), "state column");
            try (var schema = table.schema()) {
                require(schema.parametrizer() == null, "flat table schema is unparametrized");
                require(schema.fields(Nervix.Part.ROWS).stream().map(Nervix.Field::name).toList().equals(List.of("partition", "tenant", "sequence", "secret", "note")), "flat table schema order");
            }
            var frames = table.frames();
            require(frames.size() == 1, "one table frame");
            try (var frame = frames.getFirst()) {
                require(frame.rowCount() == 1, "table frame rows");
                require(Arrays.equals(bytes(frame.frame()), expectedFrame), "exact table frame bytes");
            }
        }
    }
    /** Every fact of an outcome's reports, read through the public records, in document order. */
    public static String reports(Nervix.Outcome outcome) {
        var text = new StringBuilder();
        Nervix.DropReport dropped;
        Nervix.StopReport stopped;
        Nervix.SyncReport synced;
        try (outcome) {
            dropped = outcome.dropReport();
            stopped = outcome.stopReport();
            synced = outcome.syncReport();
        }
        if (dropped != null) {
            for (var entity : dropped.entities()) {
                text.append("dropped ").append(entity.kind()).append(' ').append(entity.name());
                entity.discarded().forEach((kind, items) -> text.append(' ').append(kind.code()).append('=').append(Long.toUnsignedString(items)));
                text.append('\n');
            }
            for (var node : dropped.unreported()) text.append("unreported ").append(node).append('\n');
        }
        if (stopped != null) {
            text.append("stopped ").append(stopped.domain()).append(' ').append(stopped.ending().code()).append(' ').append(stopped.enforcingRequest()).append('\n');
            for (var node : stopped.nodes()) {
                text.append("node ").append(node.node()).append(node.cuts() == null ? " unreported\n" : "\n");
                if (node.cuts() == null) continue;
                for (var cut : node.cuts()) {
                    text.append("cut ").append(cut.entityKind()).append(' ').append(cut.entity()).append(' ').append(cut.kind().code()).append(' ').append(cut.reason().code()).append(' ').append(Long.toUnsignedString(cut.items())).append('\n');
                }
            }
        }
        if (synced != null) synced(text, synced);
        return text.toString();
    }
    /** Every fact of an outcome's state change report, read through the public records, in document order. */
    public static String stateChange(Nervix.Outcome outcome) {
        Nervix.StateChangeReport changed;
        try (outcome) {
            changed = outcome.stateChange();
        }
        if (changed == null) return "unchanged\n";
        var text = new StringBuilder();
        text.append("changed ").append(changed.entityKind()).append(' ').append(changed.entity()).append(' ').append(changed.table()).append(' ').append(changed.operation().code()).append('\n');
        for (var change : changed.partitions()) {
            text.append("partition ").append(change.partition());
            for (long count : new long[] {change.branchesExamined(), change.branchesChanged(), change.rowsChanged(), change.rowsInFlight()}) {
                text.append(' ').append(Long.toUnsignedString(count));
            }
            text.append(' ').append(change.outcome().code());
            text.append(' ').append(change.cancellation() == null ? null : change.cancellation().code());
            text.append(' ').append(change.failure() == null ? null : change.failure().code()).append('\n');
        }
        for (var failed : changed.failedBranches()) {
            var branch = failed.branch() == null ? null : java.util.HexFormat.of().formatHex(failed.branch());
            text.append("failed ").append(failed.partition()).append(' ').append(branch).append(' ').append(failed.failure().code()).append('\n');
        }
        return text.append("not shown ").append(Long.toUnsignedString(changed.failedBranchesNotShown())).append('\n').toString();
    }
    /** Every fact of an outcome's memory warnings, read through the public records, in document order. */
    public static String memoryWarnings(Nervix.Outcome outcome) {
        Nervix.MemoryWarnings warnings;
        try (outcome) {
            warnings = outcome.memoryWarnings();
        }
        if (warnings == null) return "no warning\n";
        var text = new StringBuilder("warned\n");
        for (var shortfall : warnings.shortfalls()) {
            text.append("server ").append(shortfall.server()).append(' ').append(planned(shortfall.planned())).append(' ').append(planned(shortfall.shortBy())).append('\n');
            var room = shortfall.room();
            text.append("room ").append(Long.toUnsignedString(room.bytes())).append(' ').append(room.bound().code()).append(' ').append(room.complete()).append(' ').append(room.controlGroup()).append('\n');
            for (var node : shortfall.nodes()) {
                text.append("node ").append(node.entityKind()).append(' ').append(node.entity()).append(' ').append(Long.toUnsignedString(node.units())).append(' ').append(planned(node.planned())).append(' ').append(node.basis().code()).append(' ').append(node.elsewhere()).append('\n');
            }
        }
        for (var awaiting : warnings.awaiting()) {
            text.append("awaiting ").append(awaiting.entityKind()).append(' ').append(awaiting.entity()).append(' ').append(planned(awaiting.planned())).append(' ').append(awaiting.basis().code()).append('\n');
        }
        for (var crowded : warnings.crowded()) {
            text.append("crowded ").append(crowded.parametrizer()).append(' ').append(crowded.partitions()).append(' ').append(Long.toUnsignedString(crowded.maxBranches())).append('\n');
        }
        return text.toString();
    }
    private static String planned(Nervix.PlannedMemory planned) {
        return Long.toUnsignedString(planned.bytes()) + ' ' + planned.atLeast();
    }
    /** Every fact of an outcome's domain memory report, read through the public records, in document order. */
    public static String domainMemory(Nervix.Outcome outcome) {
        Nervix.DomainMemory memory;
        try (outcome) {
            memory = outcome.domainMemory();
        }
        if (memory == null) return "no report\n";
        var text = new StringBuilder();
        totals(text, "total", memory.totals());
        for (var server : memory.servers()) {
            fact(text, "server", server.server());
            require((server.reading() == null) != (server.unavailable() == null), "a server either answers or does not");
            if (server.reading() == null) {
                fact(text, "unavailable", server.unavailable());
                continue;
            }
            var reading = server.reading();
            var room = reading.room();
            fact(text, "reading", Long.toUnsignedString(reading.heldBytes()), Long.toUnsignedString(reading.dataLimitBytes()));
            fact(text, "room", Long.toUnsignedString(room.bytes()), room.bound().code(), room.complete(), room.controlGroup());
            for (var held : reading.memories()) fact(text, "memory", place(held.memory()), measured(held.held()));
        }
        for (var node : memory.graphNodes()) graphNode(text, node);
        for (var branches : memory.branches()) {
            fact(text, "branches", branches.parametrizer(), Long.toUnsignedString(branches.maxBranches()), unsignedOrNone(branches.counted()));
            for (var uncounted : branches.uncounted()) {
                fact(text, "uncounted", uncounted.reason().code(), Long.toUnsignedString(uncounted.partitions()), uncounted.server(), uncounted.detail());
            }
        }
        for (var crowded : memory.crowded()) {
            fact(text, "crowded", crowded.parametrizer(), crowded.partitions(), Long.toUnsignedString(crowded.maxBranches()));
        }
        return text.toString();
    }
    private static void graphNode(StringBuilder text, Nervix.GraphNodeMemory node) {
        fact(text, "graph node", node.entityKind(), node.entity());
        var plan = node.plan();
        if (plan == null) {
            fact(text, "no plan");
        } else {
            fact(text, "plan", unsignedOrNone(plan.requestBytes()), planned(plan.planned()), plan.basis().code(), planned(plan.maximum()));
        }
        totals(text, "graph node total", node.totals());
        for (var onServer : node.servers()) {
            fact(text, "on", onServer.server(), onServer.planned() == null ? null : planned(onServer.planned()));
            if (onServer.holdings() == null) {
                fact(text, "holdings", (Object) null);
                continue;
            }
            fact(text, "holdings", onServer.holdings().size());
            for (var holdings : onServer.holdings()) {
                fact(text, "holds", place(holdings.memory()), measured(holdings.held()), Long.toUnsignedString(holdings.ownBytes()), Long.toUnsignedString(holdings.sharedBytes()));
                for (var limited : holdings.limits()) {
                    fact(text, "limit", limited.resource().code(), Long.toUnsignedString(limited.limitBytes()), Long.toUnsignedString(limited.copies()), Long.toUnsignedString(limited.usedBytes()), Long.toUnsignedString(limited.fullestBytes()));
                }
                for (var buffer : holdings.buffers()) {
                    fact(text, "buffer", buffer.connector(), buffer.entity(), buffer.buffer());
                    if (buffer.heldBytes() != null) {
                        fact(text, "buffer holds", Long.toUnsignedString(buffer.heldBytes()));
                    } else if (buffer.boundedBy() != null) {
                        fact(text, "buffer bounded by", buffer.boundedBy());
                    }
                    fact(text, "buffer accounting", buffer.accounting());
                    fact(text, "buffer declaration", buffer.declaredBound());
                    fact(text, "buffer owner", buffer.owner(), unsignedOrNone(buffer.ownerCount()), buffer.sharedClient());
                    for (var limit : buffer.limits()) {
                        fact(text, "buffer limit", Long.toUnsignedString(limit.amount()), limit.unit(), limit.scope());
                    }
                }
            }
        }
    }
    private static void totals(StringBuilder text, String about, List<Nervix.MemoryTotal> totals) {
        for (var total : totals) fact(text, about, total.memoryClass().code(), measured(total.held()));
    }
    /** One line that names what it is about, with every absent value as "none". */
    private static void fact(StringBuilder text, String about, Object... values) {
        text.append(about);
        for (var value : values) text.append(' ').append(value == null ? "none" : value);
        text.append('\n');
    }
    private static String place(Nervix.PhysicalMemory memory) {
        var gpu = memory.gpu() == null ? "none" : memory.gpu();
        return memory.memoryClass().code() + " " + gpu + ' ' + unsignedOrNone(memory.gpuInstance());
    }
    private static String measured(Nervix.MeasuredMemory held) {
        return Long.toUnsignedString(held.bytes()) + ' ' + held.atLeast();
    }
    private static String unsignedOrNone(Long value) {
        return value == null ? "none" : Long.toUnsignedString(value);
    }
    /** A cluster status of a node that runs no graph and of one that does, read after their outcomes closed. */
    public static void clusterStatus(Nervix.Outcome refusing, Nervix.Outcome running) {
        Nervix.ClusterStatus status;
        try (refusing) {
            status = refusing.clusterStatus();
            require(refusing.dropReport() == null, "a status is no drop report");
        }
        require(status.node().equals("node-3") && status.loadedRevision() == null, "a node without graphs");
        require(status.refused().equals(new Nervix.RefusedGraphs(-1L, "orders", "relay 'paid' names no schema")), "every fact of the refusal");
        require(status.underReplicatedUnits().equals(List.of(
            new Nervix.UnderReplicatedUnit("orders", "DEDUPLICATOR", "ledger", Nervix.InspectionUnitKind.SINGLE, null, 0L, 1L),
            new Nervix.UnderReplicatedUnit("orders", "RELAY", "latest", Nervix.InspectionUnitKind.PARTITION, 3L, 1L, 2L)
        )), "every under-replicated unit");
        require(status.json().equals(
            "{\"node\":\"node-3\",\"graphs\":{\"loaded_revision\":null,\"refused\":{\"revision\":18446744073709551615,\"domain\":\"orders\",\"reason\":\"relay 'paid' names no schema\"}},\"under_replicated_units\":[{\"domain\":\"orders\",\"node\":{\"kind\":\"Deduplicator\",\"identifier\":\"ledger\"},\"unit\":\"Single\",\"replicas\":0,\"requested_replicas\":1},{\"domain\":\"orders\",\"node\":{\"kind\":\"Relay\",\"identifier\":\"latest\"},\"unit\":{\"Partition\":3},\"replicas\":1,\"requested_replicas\":2}]}"),
            "the lossless projection");
        try (running) { status = running.clusterStatus(); }
        require(status.loadedRevision() == -1L && status.refused() == null && status.underReplicatedUnits().isEmpty(), "a node that runs its graphs");
    }
    private static void synced(StringBuilder text, Nervix.SyncReport synced) {
        text.append("synced ").append(synced.domain()).append(' ').append(synced.level().code()).append(' ').append(synced.levelReplicas()).append(' ').append(synced.ending().code()).append(' ').append(unsigned(synced.cancelAfterNanos())).append('\n');
        for (var partition : synced.partitions()) {
            text.append("partition ").append(partition.entityKind()).append(' ').append(partition.entity()).append(' ').append(partition.unitKind().code()).append(' ').append(unsigned(partition.unitIndex())).append(' ').append(partition.owner()).append(' ').append(partition.confirmed()).append(' ').append(partition.asked()).append(' ').append(partition.outcome().code()).append(' ').append(waited(partition.waitingFor())).append(' ').append(partition.failure() == null ? "null" : partition.failure().code()).append('\n');
        }
        for (var entity : synced.unsaved()) {
            text.append("unsaved ").append(entity.entityKind()).append(' ').append(entity.entity()).append(' ').append(codes(entity.states())).append('\n');
        }
    }
    private static String waited(Nervix.SyncWait wait) {
        return wait == null ? "null" : wait.kind().code() + ":" + codes(wait.states()) + ":" + wait.assigned() + ":" + wait.nodes();
    }
    private static List<Integer> codes(List<Nervix.OwnershipStateComponent> states) {
        return states == null ? null : states.stream().map(Nervix.OwnershipStateComponent::code).toList();
    }
    private static String unsigned(Long value) {
        return value == null ? "null" : Long.toUnsignedString(value);
    }
    private static final class Input {
        private final byte[] bytes;
        private int cursor;
        Input(byte[] bytes) { this.bytes = bytes; }
        int next() { return cursor < bytes.length ? Byte.toUnsignedInt(bytes[cursor++]) : 0; }
        int count(int maximum) { return next() % maximum; }
        byte[] bytes(int count) {
            byte[] result = new byte[count];
            for (int index = 0; index < count; index++) result[index] = (byte) next();
            return result;
        }
    }
    /** The digits of a drawn DECIMAL: any precision from {@code lowest} to {@code highest}, and any scale up to it. */
    private static Nervix.Digits digits(Input input, int lowest, int highest) {
        int precision = lowest + input.count(highest - lowest + 1);
        return new Nervix.Digits(precision, input.count(precision + 1));
    }
    private static Nervix.FieldLevel decimal(Nervix.Digits digits) { return new Nervix.FieldLevel(Nervix.FieldType.DECIMAL, 0, digits); }
    /** Adds a field by its levels, a DECIMAL one through the calls that name its digits. */
    private static void add(Nervix.Fields fields, Expected field) {
        var first = field.levels().getFirst();
        if (first.digits() == null) fields.add(field.name(), first.type(), first.length(), field.nullable(), field.sensitive());
        else fields.addDecimal(field.name(), first.digits().precision(), first.digits().scale(), field.nullable(), field.sensitive());
        for (var level : field.levels().subList(1, field.levels().size())) {
            if (level.digits() == null) fields.element(level.type(), level.length());
            else fields.elementDecimal(level.digits().precision(), level.digits().scale());
        }
    }
    private record Expected(String name, List<Nervix.FieldLevel> levels, boolean nullable, boolean sensitive) {}
    private static void sameFields(List<Expected> expected, Object[] actual) {
        require(actual.length == expected.size(), "field count");
        for (int index = 0; index < expected.size(); index++) {
            Expected wanted = expected.get(index); Nervix.Field got = (Nervix.Field) actual[index];
            require(got.name().equals(wanted.name()), "field name and order");
            require(got.levels().equals(wanted.levels()), "complete field type levels");
            require(got.type() == wanted.levels().getFirst().type(), "field head kind");
            require(got.nullable() == wanted.nullable(), "field nullability");
            require(got.sensitive() == wanted.sensitive(), "field sensitivity");
        }
    }
    public static void fieldsRoundTrip(byte[] bytes) {
        Input input = new Input(bytes); List<Expected> expected = new ArrayList<>();
        try (var fields = new Nervix.Fields()) {
            int count = 1 + input.count(4);
            for (int index = 0; index < count; index++) {
                int depth = input.count(5); var levels = new ArrayList<Nervix.FieldLevel>();
                for (int level = 0; level < depth; level++) {
                    boolean fixed = input.count(2) == 1;
                    levels.add(new Nervix.FieldLevel(fixed ? Nervix.FieldType.FIXED_LIST : Nervix.FieldType.LIST, fixed ? 1 + input.count(4) : 0));
                }
                int scalar = input.count(SCALARS.length + 1);
                levels.add(scalar < SCALARS.length ? new Nervix.FieldLevel(SCALARS[scalar], 0) : decimal(digits(input, 1, 76)));
                boolean nullable = input.count(2) == 1, sensitive = input.count(2) == 1;
                var field = new Expected("field_" + index, List.copyOf(levels), nullable, sensitive);
                add(fields, field);
                expected.add(field);
            }
            try (var schema = fields.schema()) { sameFields(expected, schema.fields(Nervix.Part.ROWS).toArray()); }
            // Exercise the complete snapshot an endpoint open leases before releasing the monitor.
            long snapshot = fields.read(Native::retain);
            try {
                long schema = Native.fieldsSchema(snapshot);
                try { sameFields(expected, Native.schemaFields(schema, Nervix.Part.ROWS.code())); }
                finally { Native.release(schema); }
            } finally { Native.release(snapshot); }
        }
    }
    /** A column's parts; {@code decimals} is the number each value of a DECIMAL level is, null where it is missing. */
    private record Column(byte[] states, long[] offsets, byte[] data, boolean variable, int leaf, BigDecimal[] decimals) {
        Column(byte[] states, long[] offsets, byte[] data, boolean variable, int leaf) { this(states, offsets, data, variable, leaf, null); }
    }
    /** Every scalar field type without parameters. A DECIMAL is drawn apart, with its digits. */
    private static final Nervix.FieldType[] SCALARS = Arrays.stream(Nervix.FieldType.values())
        .filter(type -> type != Nervix.FieldType.LIST && type != Nervix.FieldType.FIXED_LIST && type != Nervix.FieldType.DECIMAL)
        .toArray(Nervix.FieldType[]::new);
    private static int width(Nervix.FieldType type) {
        return switch (type) {
            case U8, I8, BOOL -> 1;
            case U16, I16 -> 2;
            case U32, I32, F32 -> 4;
            case U64, I64, F64, DATETIME, DURATION -> 8;
            default -> throw new AssertionError("a fixed scalar has a width");
        };
    }
    private static Column scalar(Input input, Nervix.FieldType type, int rows, boolean nullable) {
        byte[] states = new byte[rows]; Arrays.fill(states, (byte) 1);
        boolean variable = type == Nervix.FieldType.STRING || type == Nervix.FieldType.BYTES;
        long[] offsets = variable ? new long[rows + 1] : null;
        var output = new java.io.ByteArrayOutputStream();
        String[] texts = {"", "a\u0000b", "héllo 世界 🚀"};
        for (int row = 0; row < rows; row++) {
            boolean missing = nullable && input.count(3) == 1;
            if (missing) states[row] = 2;
            byte[] value;
            if (variable) {
                value = missing ? new byte[0] : type == Nervix.FieldType.STRING
                    ? texts[input.count(texts.length)].getBytes(StandardCharsets.UTF_8) : input.bytes(input.count(17));
            } else {
                value = missing ? new byte[width(type)] : input.bytes(width(type));
                if (type == Nervix.FieldType.BOOL) value[0] &= 1;
            }
            output.writeBytes(value);
            if (variable) offsets[row + 1] = output.size();
        }
        return new Column(states, offsets, output.toByteArray(), variable, 0);
    }
    /** The unscaled integer of a value {@code digits} hold: the largest, the smallest, zero, or one the input draws. */
    private static BigInteger unscaled(Input input, Nervix.Digits digits) {
        var bound = BigInteger.TEN.pow(digits.precision());
        return switch (input.count(4)) {
            case 0 -> bound.subtract(BigInteger.ONE);
            case 1 -> bound.subtract(BigInteger.ONE).negate();
            case 2 -> BigInteger.ZERO;
            default -> new BigInteger(input.bytes(digits.width())).remainder(bound);
        };
    }
    /** {@code value} as a copied DECIMAL column holds it: two's complement of the digits' width, in native byte order. */
    private static byte[] words(BigInteger value, Nervix.Digits digits) {
        byte[] shortest = value.toByteArray(), words = new byte[digits.width()];
        Arrays.fill(words, (byte) (value.signum() < 0 ? -1 : 0));
        System.arraycopy(shortest, 0, words, words.length - shortest.length, shortest.length);
        if (ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN) {
            for (int low = 0, high = words.length - 1; low < high; low++, high--) { byte held = words[low]; words[low] = words[high]; words[high] = held; }
        }
        return words;
    }
    /** A column whose level {@code leaf} holds {@code values} decimals of {@code digits}, some missing where the column may be null. */
    private static Column decimals(Input input, Nervix.Digits digits, byte[] states, long[] offsets, int values, boolean nullable, int leaf) {
        var output = new java.io.ByteArrayOutputStream();
        var numbers = new BigDecimal[values];
        for (int index = 0; index < values; index++) {
            boolean missing = nullable && input.count(3) == 1;
            if (missing) states[index] = 2;
            var value = missing ? BigInteger.ZERO : unscaled(input, digits);
            output.writeBytes(words(value, digits));
            numbers[index] = missing ? null : new BigDecimal(value, digits.scale());
        }
        return new Column(states, offsets, output.toByteArray(), false, leaf, numbers);
    }
    private static void compare(Nervix.Batch batch, int index, Column expected) {
        require(Arrays.equals(batch.states(index), expected.states()), "all row states");
        if (expected.variable()) {
            Nervix.Varlen value = batch.varlen(index, expected.leaf());
            require(Arrays.equals(value.offsets(), expected.offsets()), "all variable offsets");
            require(Arrays.equals(value.data(), expected.data()), "all variable bytes");
        } else {
            require(Arrays.equals(batch.fixed(index, expected.leaf()), expected.data()), "all fixed bits");
            if (expected.offsets() != null) require(Arrays.equals(batch.offsets(index, 0), expected.offsets()), "all list offsets");
            if (expected.decimals() != null) require(Arrays.equals(batch.decimals(index, expected.leaf()), expected.decimals()), "every exact decimal");
        }
    }
    public static void columnsRoundTrip(byte[] bytes) {
        Input input = new Input(bytes); int rows = input.count(7); var columns = new ArrayList<Column>();
        var described = new ArrayList<Expected>();
        try (var fields = new Nervix.Fields()) {
            for (Nervix.FieldType type : SCALARS) {
                boolean nullable = input.count(2) == 1, sensitive = input.count(2) == 1;
                var field = new Expected("field_" + columns.size(), List.of(new Nervix.FieldLevel(type, 0)), nullable, sensitive);
                add(fields, field); described.add(field);
                columns.add(scalar(input, type, rows, nullable));
            }
            // A DECIMAL of each storage width: 128 bits hold up to 38 digits, and 256 up to 76.
            for (var digits : List.of(digits(input, 1, 38), digits(input, 39, 76))) {
                boolean nullable = input.count(2) == 1, sensitive = input.count(2) == 1;
                var field = new Expected("field_" + columns.size(), List.of(decimal(digits)), nullable, sensitive);
                add(fields, field); described.add(field);
                byte[] states = new byte[rows]; Arrays.fill(states, (byte) 1);
                columns.add(decimals(input, digits, states, null, rows, nullable, 0));
            }
            fields.add("list", Nervix.FieldType.LIST, 0, false, false).element(Nervix.FieldType.I16, 0);
            described.add(new Expected("list", List.of(new Nervix.FieldLevel(Nervix.FieldType.LIST, 0), new Nervix.FieldLevel(Nervix.FieldType.I16, 0)), false, false));
            long[] offsets = new long[rows + 1];
            for (int row = 0; row < rows; row++) offsets[row + 1] = offsets[row] + input.count(5);
            byte[] present = new byte[rows]; Arrays.fill(present, (byte) 1);
            columns.add(new Column(present, offsets, input.bytes(Math.toIntExact(offsets[rows] * 2)), false, 1));
            int length = 1 + input.count(4);
            fields.add("array", Nervix.FieldType.FIXED_LIST, length, false, false).element(Nervix.FieldType.DATETIME, 0);
            described.add(new Expected("array", List.of(new Nervix.FieldLevel(Nervix.FieldType.FIXED_LIST, length), new Nervix.FieldLevel(Nervix.FieldType.DATETIME, 0)), false, false));
            columns.add(new Column(present, null, input.bytes(rows * length * 8), false, 1));
            var amounts = digits(input, 1, 76);
            var amountList = new Expected("amounts", List.of(new Nervix.FieldLevel(Nervix.FieldType.LIST, 0), decimal(amounts)), false, false);
            add(fields, amountList); described.add(amountList);
            long[] amountOffsets = new long[rows + 1];
            for (int row = 0; row < rows; row++) amountOffsets[row + 1] = amountOffsets[row] + input.count(3);
            columns.add(decimals(input, amounts, present, amountOffsets, Math.toIntExact(amountOffsets[rows]), false, 1));
            try (var schema = fields.schema(); var builder = new Nervix.BatchBuilder(schema, rows)) {
                for (int index = 0; index < columns.size(); index++) {
                    Column column = columns.get(index); builder.states(index, column.states());
                    if (column.variable()) builder.varlen(index, column.leaf(), column.offsets(), column.data());
                    else {
                        if (column.offsets() != null) builder.offsets(index, 0, column.offsets());
                        builder.fixed(index, column.leaf(), column.data());
                    }
                }
                ByteBuffer view;
                byte[] ipc;
                try (var batch = builder.finish(); var copy = Nervix.Batch.fromIpc(schema, rows, batch.ipc()); var copiedSchema = copy.schema()) {
                    require(copy.rows() == rows && batch.rows() == rows, "complete row count");
                    sameFields(described, schema.fields(Nervix.Part.ROWS).toArray());
                    sameFields(described, copiedSchema.fields(Nervix.Part.ROWS).toArray());
                    for (int index = 0; index < columns.size(); index++) { compare(batch, index, columns.get(index)); compare(copy, index, columns.get(index)); }
                    require(Arrays.equals(batch.ipc(), copy.ipc()), "canonical IPC bytes");
                    view = batch.ipcBuffer().slice().asReadOnlyBuffer().duplicate(); ipc = batch.ipc();
                }
                byte[] retained = new byte[view.remaining()]; view.get(retained);
                require(Arrays.equals(ipc, retained), "derived direct buffer owns its batch after close");
            }
        }
    }
}
