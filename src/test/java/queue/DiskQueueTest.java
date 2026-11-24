package queue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class DiskQueueTest {

    @TempDir
    Path dir;
    private Path data;
    private Path index;

    @BeforeEach
    void paths() {
        data = dir.resolve("queue.log");
        index = dir.resolve("queue.idx");
    }

    private static String text(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    @Test
    void fifoIncludingEmptyMessages() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, false, 64, 1)) {
            assertNull(q.dequeue());
            q.enqueue("a");
            q.enqueue("");
            assertEquals("a", text(q.dequeue()));
            q.enqueue("c");
            assertEquals("", text(q.dequeue()));
            assertEquals("c", text(q.dequeue()));
            assertNull(q.dequeue());
        }
    }

    @Test
    void messageSizeLimitIsInclusive() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, false, 2, 1)) {
            q.enqueue("ab");
            assertThrows(IOException.class, () -> q.enqueue("abc"));
            assertEquals("ab", text(q.dequeue()));
            assertNull(q.dequeue());
        }
    }

    // ---- 6: fsync ----

    @Test
    void durableQueueSyncsEveryMessageByDefault() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, true)) {
            for (int i = 0; i < 5; i++) {
                q.enqueue("m" + i);
                assertEquals(0, q.unsyncedMessages());
            }
        }
    }

    @Test
    void explicitBatchLimitBoundsUnsyncedMessages() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, true, 64, 3)) {
            q.enqueue("a");
            q.enqueue("b");
            assertEquals(2, q.unsyncedMessages());
            q.enqueue("c");
            assertEquals(0, q.unsyncedMessages());
            q.enqueue("d");
            q.flush();
            assertEquals(0, q.unsyncedMessages());
        }
    }

    @Test
    void flushSyncsANonDurableQueue() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, false, 64, 1)) {
            q.enqueue("a");
            assertEquals(1, q.unsyncedMessages());
            q.flush();
            assertEquals(0, q.unsyncedMessages());
        }
    }

    // ---- lifecycle and failures ----

    @Test
    void secondOpenIsRefusedWhileTheFirstIsLive() throws IOException {
        try (DiskQueue q = new DiskQueue(data, index, true, 64, 1)) {
            q.enqueue("a");
            assertThrows(IOException.class, () -> new DiskQueue(data, index, true, 64, 1));
            assertEquals("a", text(q.dequeue()));
        }
        new DiskQueue(data, index, true, 64, 1).close();
    }

    @Test
    void closeIsIdempotent() throws IOException {
        DiskQueue q = new DiskQueue(data, index, true, 64, 1);
        q.close();
        q.close();
    }

    @Test
    void failedWriteStopsTheQueueAndLosesNothingCommitted() throws IOException {
        DiskQueue q = new DiskQueue(data, index, true, 64, 1);
        q.enqueue("a");
        q.enqueue("b");
        assertEquals("a", text(q.dequeue()));
        Thread.currentThread().interrupt(); // makes the channel close itself mid-write
        assertThrows(IOException.class, () -> q.enqueue("lost"));
        assertTrue(Thread.interrupted());
        assertThrows(IOException.class, () -> q.enqueue("refused"));
        assertEquals("b", text(q.dequeue()));
        assertNull(q.dequeue());
        q.close();

        try (DiskQueue reopened = new DiskQueue(data, index, true, 64, 1)) {
            reopened.enqueue("c");
            String next = text(reopened.dequeue());
            if ("lost".equals(next)) { // the outcome of a failed write is unknown
                next = text(reopened.dequeue());
            }
            assertEquals("c", next);
            assertNull(reopened.dequeue());
        }
    }

    @Test
    @Timeout(60)
    void concurrentProducersAndConsumerSeeEveryMessageOnceInProducerOrder() throws Exception {
        int producers = 4;
        int each = 2_000;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (DiskQueue q = new DiskQueue(data, index, false, 64, 1)) {
            Thread[] threads = new Thread[producers];
            for (int p = 0; p < producers; p++) {
                int id = p;
                threads[p] = new Thread(() -> {
                    try {
                        for (int i = 0; i < each; i++) q.enqueue(id + ":" + i);
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                threads[p].start();
            }
            int[] next = new int[producers];
            int seen = 0;
            while (seen < producers * each && failure.get() == null) {
                byte[] m = q.dequeue();
                if (m == null) {
                    Thread.onSpinWait();
                    continue;
                }
                String[] parts = text(m).split(":");
                int id = Integer.parseInt(parts[0]);
                assertEquals(next[id]++, Integer.parseInt(parts[1]));
                seen++;
            }
            for (Thread t : threads) t.join();
            assertNull(failure.get());
            assertNull(q.dequeue());
        }
    }
}
