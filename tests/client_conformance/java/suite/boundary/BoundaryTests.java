package io.nervix.client;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Checks the actual Java/JNI boundary, including cancellation from a second host thread. */
@Tag("boundary")
public final class BoundaryTests {

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    @Test
    void columns() {
        try (var fields = new Nervix.Fields()) {
            fields.add("id", Nervix.FieldType.U64, 0, false, false);
            fields.add("text", Nervix.FieldType.STRING, 0, true, false);
            fields.add("tags", Nervix.FieldType.LIST, 0, false, false);
            fields.element(Nervix.FieldType.I16, 0);
            try (var schema = fields.schema(); var builder = new Nervix.BatchBuilder(schema, 2)) {
                byte[] ids = ByteBuffer.allocate(16).order(ByteOrder.nativeOrder())
                    .putLong(-1).putLong(0).array();
                builder.fixed(0, 0, ids);
                builder.states(1, new byte[] {1, 2});
                byte[] text = "hé\u0000".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                builder.varlen(1, 0, new long[] {0, text.length, text.length}, text);
                builder.offsets(2, 0, new long[] {0, 2, 2});
                byte[] tags = ByteBuffer.allocate(4).order(ByteOrder.nativeOrder())
                    .putShort(Short.MIN_VALUE).putShort(Short.MAX_VALUE).array();
                builder.fixed(2, 1, tags);
                try (var batch = builder.finish(); var copy = Nervix.Batch.fromIpc(schema, 2, batch.ipc())) {
                    require(Arrays.equals(ids, copy.fixed(0, 0)), "unsigned bits");
                    require(Arrays.equals(text, copy.varlen(1, 0).data()), "UTF-8 bytes");
                    require(Arrays.equals(new byte[] {1, 2}, copy.states(1)), "null states");
                    require(Nervix.CellState.fromCode(copy.states(1)[1]) == Nervix.CellState.NULL, "typed state decoding");
                    require(Arrays.equals(new long[] {0, 2, 2}, copy.offsets(2, 0)), "list offsets");
                    require(Arrays.equals(tags, copy.fixed(2, 1)), "signed bounds");
                    require(schema.fields(Nervix.Part.ROWS).get(0).type() == Nervix.FieldType.U64,
                        "field descriptions");
                }
            }
        }
    }

    /** The unscaled words of {@code value} under {@code digits}, in native byte order, as a batch builder takes them. */
    static byte[] words(BigDecimal value, Nervix.Digits digits) {
        byte[] bigEndian = value.setScale(digits.scale(), RoundingMode.UNNECESSARY).unscaledValue().toByteArray();
        byte[] words = new byte[digits.width()];
        boolean little = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;
        for (int index = 0; index < words.length; index++) {
            int source = bigEndian.length - 1 - index;
            byte cell = source >= 0 ? bigEndian[source] : (byte) (bigEndian[0] < 0 ? -1 : 0);
            words[little ? index : words.length - 1 - index] = cell;
        }
        return words;
    }

    @Test
    void decimalsAreWrittenAsUnscaledWordsAndReadAsExactBigDecimals() {
        // ANCHOR: decimal_columns
        try (var fields = new Nervix.Fields()) {
            // DECIMAL<10, 2> holds ten digits, two of them after the point, and VEC<DECIMAL<40, 4>>
            // a list of 256-bit decimals.
            fields.addDecimal("price", 10, 2, false, false);
            fields.add("fees", Nervix.FieldType.LIST, 0, false, false).elementDecimal(40, 4);
            try (var schema = fields.schema(); var builder = new Nervix.BatchBuilder(schema, 2)) {
                var price = schema.fields(Nervix.Part.ROWS).get(0).levels().get(0).digits();
                var fee = schema.fields(Nervix.Part.ROWS).get(1).levels().get(1).digits();
                var prices = ByteBuffer.allocate(2 * price.width())
                    .put(words(new BigDecimal("19.90"), price)).put(words(new BigDecimal("-0.05"), price)).array();
                builder.fixed(0, 0, prices);
                builder.offsets(1, 0, new long[] {0, 1, 1});
                builder.fixed(1, 1, words(new BigDecimal("0.0001"), fee));
                try (var batch = builder.finish()) {
                    require(Arrays.equals(new BigDecimal[] {new BigDecimal("19.90"), new BigDecimal("-0.05")},
                        batch.decimals(0, 0)), "decimals read back exactly, every digit of their scale kept");
                    require(Arrays.equals(new BigDecimal[] {new BigDecimal("0.0001")}, batch.decimals(1, 1)),
                        "a list's decimals read back exactly");
                }
            }
        }
        // ANCHOR_END: decimal_columns
        try (var fields = new Nervix.Fields()) {
            fields.addDecimal("price", 10, 2, false, false);
            try (var schema = fields.schema(); var builder = new Nervix.BatchBuilder(schema, 1)) {
                // Eleven digits do not fit DECIMAL<10, 2>, so the batch is refused before it is sent.
                builder.fixed(0, 0, words(new BigDecimal("100000000.00"), new Nervix.Digits(11, 2)));
                try {
                    builder.finish().close();
                    throw new AssertionError("a decimal with more digits than its field was accepted");
                } catch (Nervix.InvalidArgumentException refused) {
                    require(refused.getMessage().contains("more digits than DECIMAL<10, 2>"), refused.getMessage());
                }
            }
            try {
                fields.addDecimal("wide", 77, 2, false, false);
                throw new AssertionError("77 digits were accepted");
            } catch (Nervix.InvalidArgumentException refused) {
                require(refused.getMessage().contains("precision 77 is outside 1 to 76"), refused.getMessage());
            }
            try {
                fields.add("bare", Nervix.FieldType.DECIMAL, 0, false, false);
                throw new AssertionError("a DECIMAL without digits was accepted");
            } catch (Nervix.InvalidArgumentException refused) {
                require(!refused.getMessage().isBlank(), "the refusal says why");
            }
        }
    }

    @Test
    void cancellation() throws Exception {
        try (var listener = new ServerSocket(0)) {
            var cancel = new Nervix.Cancel();
            var entered = new CountDownLatch(1);
            var observed = new AtomicReference<Throwable>();
            var waiting = new Thread(() -> {
                entered.countDown();
                try (var session = Nervix.Session.connect("http://127.0.0.1:" + listener.getLocalPort(),
                        null, new Nervix.ConnectOptions(), cancel)) {
                    observed.set(new AssertionError("an unanswered session opened: " + session));
                } catch (Throwable failure) {
                    observed.set(failure);
                }
            });
            waiting.start();
            entered.await();
            listener.setSoTimeout(30_000);
            try (var accepted = listener.accept()) {
                require(accepted.isConnected(), "native connect reached the test listener");
                cancel.trigger();
                cancel.close();
                waiting.join(30_000);
                require(!waiting.isAlive(), "cancelled native call must return");
                require(observed.get() instanceof Nervix.CancelledException, "typed cancellation");
            }
        }
    }

    @Test
    void cleanup() throws Exception {
        var fields = new Nervix.Fields();
        fields.add("value", Nervix.FieldType.U64, 0, false, false);
        var field = Nervix.Handle.class.getDeclaredField("state"); field.setAccessible(true);
        Object state = field.get(fields);
        var pointer = state.getClass().getDeclaredField("pointer"); pointer.setAccessible(true);
        var owner = new java.lang.ref.WeakReference<>(fields);
        fields = null;
        long expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < expires) {
            System.gc();
            synchronized (state) {
                if (owner.get() == null && pointer.getLong(state) == 0) return;
            }
            Thread.yield();
        }
        throw new AssertionError("Cleaner did not release its unreachable native allocation");
    }

    /** A failed buffer-view allocation can release its lease while the root's Cleaner does too. */
    @Test
    void concurrentLeaseCleanup() throws Exception {
        var lease = new AtomicReference<AutoCloseable>();
        var start = new CyclicBarrier(3);
        var finished = new CyclicBarrier(3);
        int cases = 5_000;
        try (var fields = new Nervix.Fields(); var workers = Executors.newFixedThreadPool(2)) {
            fields.add("value", Nervix.FieldType.U64, 0, false, false);
            java.util.concurrent.Callable<Void> cleanup = () -> {
                for (int index = 0; index < cases; index++) {
                    start.await(30, TimeUnit.SECONDS);
                    lease.get().close();
                    finished.await(30, TimeUnit.SECONDS);
                }
                return null;
            };
            var first = workers.submit(cleanup);
            var second = workers.submit(cleanup);
            for (int index = 0; index < cases; index++) {
                lease.set(fields.lease());
                start.await(30, TimeUnit.SECONDS);
                finished.await(30, TimeUnit.SECONDS);
            }
            first.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);
        }
    }

}
