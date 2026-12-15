package io.nervix.client;

import static org.junit.jupiter.api.Assertions.*;
import java.net.ServerSocket;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Invalid values and bounded waits through the actual packaged JNI boundary. */
@Tag("boundary")
public final class ArgumentTests {
    @Test
    void invalidDurationsHaveTypedFailuresAndClosedHandlesRefuseCalls() {
        for (double seconds : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            assertThrows(Nervix.InvalidArgumentException.class, () -> Nervix.Cancel.deadline(seconds));
            try (var options = new Nervix.ConnectOptions()) {
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.connectTimeout(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.requestTimeout(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.retryTimeout(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.backupWaitTimeout(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.keepaliveInterval(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.keepaliveTimeout(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.resetStreamDuration(seconds));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.connectionAttemptDelay(seconds));
            }
        }
        // A token accepts the deadlines the Rust client accepts: one millisecond through one day.
        for (double seconds : new double[] {0, 0.0009, 86_400.001}) {
            assertThrows(Nervix.InvalidArgumentException.class, () -> Nervix.Cancel.deadline(seconds));
        }
        for (double seconds : new double[] {0.001, 86_400}) {
            try (var accepted = Nervix.Cancel.deadline(seconds)) {
                assertNotNull(accepted);
            }
        }
        // ANCHOR: lifetimes
        var fields = new Nervix.Fields();
        fields.close();
        fields.close();
        var failure = assertThrows(Nervix.ClosedException.class, fields::schema);
        assertEquals(Nervix.FailureKind.CLOSED, failure.kind());
        // ANCHOR_END: lifetimes
    }

    @Test
    void receiveWindowsOutsideTheirBoundsAreTypedArguments() {
        try (var options = new Nervix.ConnectOptions()) {
            for (long bytes : new long[] {0, -1, 1L << 32}) {
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.streamWindowBytes(bytes));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.connectionWindowBytes(bytes));
            }
            // A window HTTP/2 does not allow is kept by the setter and refused before connecting.
            options.streamWindowBytes(1_000).connectionWindowBytes(65_534);
            assertThrows(Nervix.InvalidArgumentException.class,
                () -> Nervix.Session.connect("http://127.0.0.1:1", null, options, null));
        }
    }

    @Test
    void connectionLimitsOutsideTheirBoundsAreTypedArguments() {
        try (var options = new Nervix.ConnectOptions()) {
            for (long value : new long[] {0, -1}) {
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.callQueueCapacity(value));
            }
            for (long value : new long[] {0, -1, 1L << 32}) {
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.headerListBytes(value));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.sendBufferBytes(value));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.maxErrorResetStreams(value));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.rememberedResetStreams(value));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.dataFrameBudgetPermille(value));
                assertThrows(Nervix.InvalidArgumentException.class, () -> options.maxEmptyDataFrames(value));
            }
            // A connection attempt delay outside RFC 8305's bounds is kept by the setter and refused
            // before connecting.
            options.callQueueCapacity(3).headerListBytes(8_192).sendBufferBytes(65_536)
                .maxErrorResetStreams(7).rememberedResetStreams(9).resetStreamDuration(0.5)
                .dataFrameBudgetPermille(250).maxEmptyDataFrames(11).connectionAttemptDelay(0.005);
            assertThrows(Nervix.InvalidArgumentException.class,
                () -> Nervix.Session.connect("http://127.0.0.1:1", null, options, null));
        }
    }

    @Test
    void aSilentListenerEndsAtTheConnectDeadline() throws Exception {
        try (var listener = new ServerSocket(0); var workers = Executors.newSingleThreadExecutor();
                var options = new Nervix.ConnectOptions().connectTimeout(0.1).retryTimeout(0.2);
                var cancellation = Nervix.Cancel.deadline(1)) {
            // ANCHOR: deadline
            var waiting = workers.submit(() -> assertThrows(Nervix.ClientException.class, () ->
                Nervix.Session.connect("http://127.0.0.1:" + listener.getLocalPort(), null, options, cancellation)));
            listener.setSoTimeout(30_000);
            try (var peer = listener.accept()) {
                assertTrue(peer.isConnected());
                var failure = waiting.get(30, TimeUnit.SECONDS);
                assertTrue(failure instanceof Nervix.ConnectException || failure instanceof Nervix.DeadlineException,
                    failure.toString());
                assertFalse(failure.getMessage().isBlank());
            }
            // ANCHOR_END: deadline
        }
    }

    @Test
    void fieldLevelsAndMalformedIpcAreRefusedAsTypedArguments() {
        try (var fields = new Nervix.Fields()) {
            assertThrows(Nervix.InvalidArgumentException.class, () -> fields.element(Nervix.FieldType.I16, 0));
            fields.add("number", Nervix.FieldType.I64, 0, false, false);
            try (var schema = fields.schema()) {
                assertThrows(Nervix.InvalidArgumentException.class,
                    () -> Nervix.Batch.fromIpc(schema, 1, new byte[] {0, 1, 2}));
            }
        }
    }
}
