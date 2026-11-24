package queue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Restart and crash behaviour. A crash is simulated by editing the files between runs, or by
 * copying them away from a queue that is still open.
 */
class DiskQueueRecoveryTest {

    private static final int MAX = 1024;

    @TempDir
    Path dir;
    private Path data;
    private Path index;
    private Path consumer;

    @BeforeEach
    void paths() {
        useDirectory(dir);
    }

    private void useDirectory(Path d) {
        data = d.resolve("queue.log");
        index = d.resolve("queue.idx");
        consumer = d.resolve("queue.idx.consumer");
    }

    private DiskQueue open() throws IOException {
        return new DiskQueue(data, index, true, MAX, 100);
    }

    private static List<String> drain(DiskQueue q) throws IOException {
        List<String> out = new ArrayList<>();
        byte[] m;
        while ((m = q.dequeue()) != null) {
            out.add(new String(m, StandardCharsets.UTF_8));
        }
        return out;
    }

    private void write(String... messages) throws IOException {
        DiskQueue q = open();
        for (String m : messages) q.enqueue(m);
        q.close();
    }

    private List<String> readAll() throws IOException {
        DiskQueue q = open();
        try {
            return drain(q);
        } finally {
            q.close();
        }
    }

    private void append(Path file, byte... bytes) throws IOException {
        Files.write(file, bytes, StandardOpenOption.APPEND);
    }

    private static byte[] longs(long... values) {
        ByteBuffer b = ByteBuffer.allocate(values.length * 8);
        for (long v : values) b.putLong(v);
        return b.array();
    }

    private Path crashCopy() throws IOException {
        Path copy = Files.createDirectory(dir.resolve("crash"));
        for (Path f : List.of(data, index, consumer)) {
            if (Files.exists(f)) Files.copy(f, copy.resolve(f.getFileName()));
        }
        return copy;
    }

    // ---- 1 & 2: consumer position across restarts ----

    @Test
    void drainedQueueRedeliversNothingAfterRestart() throws IOException {
        write("a", "b", "c");
        assertEquals(List.of("a", "b", "c"), readAll());
        assertEquals(List.of(), readAll());
        assertEquals(List.of(), readAll());
        assertArrayEquals(longs(3), Files.readAllBytes(consumer));
    }

    @Test
    void messagesAddedAfterADrainedRestartAreNeitherRepeatedNorSkipped() throws IOException {
        write("a", "b");
        readAll();
        readAll();
        write("c", "d");
        assertEquals(List.of("c", "d"), readAll());
    }

    @Test
    void partlyConsumedQueueResumesAtNextMessage() throws IOException {
        write("a", "b", "c");
        DiskQueue q = open();
        assertEquals("a", new String(q.dequeue(), StandardCharsets.UTF_8));
        q.close();
        assertEquals(List.of("b", "c"), readAll());
    }

    @Test
    void savedOffsetPastTheEndIsClampedDurably() throws IOException {
        write("a", "b");
        Files.write(consumer, longs(3)); // what the old off-by-one left behind

        DiskQueue q = open();
        assertNull(q.dequeue());
        q.enqueue("c");
        q.enqueue("d");
        // Crash before the consumer state is saved again.
        useDirectory(crashCopy());
        assertEquals(List.of("c", "d"), readAll());
        q.close();
    }

    // ---- 3: torn writes ----

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 4, 7, 23})
    void tornRecordIsRemovedSoLaterAppendsAreReadable(int tornBytes) throws IOException {
        write("a", "b");
        long good = Files.size(data);
        byte[] record = ByteBuffer.allocate(24).putInt(20).put("xxxxxxxxxxxxxxxxxxxx".getBytes()).array();
        append(data, Arrays.copyOf(record, tornBytes));

        DiskQueue q = open();
        assertEquals(good, Files.size(data));
        q.enqueue("c");
        assertEquals(List.of("a", "b", "c"), drain(q));
        q.close();
    }

    @Test
    void everyPossibleCutOfTheDataFileRecovers() throws IOException {
        List<String> all = List.of("", "a", "bcd", "", "efghi");
        write(all.toArray(new String[0]));
        byte[] fullData = Files.readAllBytes(data);
        byte[] fullIndex = Files.readAllBytes(index);

        for (int cut = 0; cut <= fullData.length; cut++) {
            // The index may have reached the disk ahead of, or behind, the data.
            for (int indexCut = 0; indexCut <= fullIndex.length; indexCut += 8) {
                Files.write(data, Arrays.copyOf(fullData, cut));
                Files.write(index, Arrays.copyOf(fullIndex, indexCut));
                Files.deleteIfExists(consumer);

                int complete = 0;
                for (int pos = 0; complete < all.size(); complete++) {
                    pos += 4 + all.get(complete).length();
                    if (pos > cut) break;
                }
                List<String> expected = new ArrayList<>(all.subList(0, complete));
                expected.add("new");

                String where = "data cut " + cut + ", index cut " + indexCut;
                write("new");
                assertEquals(expected, readAll(), where);
                assertEquals(List.of(), readAll(), where);
                assertEquals(expected.size() * 16L, Files.size(index), where);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, MAX + 1, Integer.MAX_VALUE})
    void impossibleLengthRefusesToOpenAndLeavesTheDataAlone(int length) throws IOException {
        write("a", "b");
        append(data, ByteBuffer.allocate(10).putInt(length).array());
        byte[] before = Files.readAllBytes(data);

        assertThrows(IOException.class, this::open);
        Files.move(data, data.resolveSibling("moved")); // the failed open released its files
        assertArrayEquals(before, Files.readAllBytes(data.resolveSibling("moved")));
    }

    @Test
    void badIndexNeverCausesGoodDataToBeTruncated() throws IOException {
        // Read as a header, the payload at byte 4 is a plausible length running past the end.
        byte[] payload = {0, 0, 3, 0};
        DiskQueue q = open();
        q.enqueue(payload);
        q.enqueue("b");
        q.close();
        byte[] before = Files.readAllBytes(data);
        Files.write(index, longs(0, 4));

        q = open();
        assertArrayEquals(before, Files.readAllBytes(data));
        assertArrayEquals(payload, q.dequeue());
        assertEquals(List.of("b"), drain(q));
        q.close();
    }

    // ---- 4: saving the consumer position ----

    @ParameterizedTest
    @ValueSource(ints = {0, 3, 7})
    void truncatedConsumerFileFailsInsteadOfReplayingEverything(int bytes) throws IOException {
        write("a", "b");
        readAll();
        Files.write(consumer, new byte[bytes]);
        assertThrows(IOException.class, this::open);
    }

    @Test
    void crashWhileSavingTheConsumerPositionKeepsThePreviousOne() throws IOException {
        write("a", "b", "c");
        DiskQueue q = open();
        q.dequeue();
        q.close();
        Path replacement = dir.resolve("queue.idx.consumer.tmp");
        Files.write(replacement, new byte[]{1, 2}); // half-written

        assertEquals(List.of("b", "c"), readAll());
        assertEquals(List.of(), readAll());
        assertFalse(Files.exists(replacement));
    }

    // ---- 5 & 7: index and data disagree ----

    @Test
    void lostIndexIsRebuiltAndOffsetsContinue() throws IOException {
        write("a", "b", "c");
        DiskQueue q = open();
        q.dequeue();
        q.close();
        byte[] before = Files.readAllBytes(index);
        Files.delete(index);

        q = open();
        assertArrayEquals(before, Files.readAllBytes(index));
        q.enqueue("d");
        assertEquals(List.of("b", "c", "d"), drain(q));
        q.close();
        assertEquals(64, Files.size(index));
    }

    @Test
    void indexEntriesWithoutDataAreDropped() throws IOException {
        write("a", "b");
        append(index, longs(2, 10, 3, 500));
        readAll();
        write("c");
        assertEquals(48, Files.size(index));
        assertEquals(List.of("c"), readAll());
    }

    @Test
    void garbageInTheIndexIsRepairedFromTheData() throws IOException {
        write("a", "b", "c");
        byte[] before = Files.readAllBytes(index);

        byte[] zeroed = before.clone();
        Arrays.fill(zeroed, 16, 32, (byte) 0);
        Files.write(index, zeroed);
        assertEquals(List.of("a", "b", "c"), readAll());
        assertArrayEquals(before, Files.readAllBytes(index));

        Files.write(index, longs(0, 0, 1, 6, 2, 10)); // plausible, but not where the records are
        assertEquals(List.of(), readAll());
        assertArrayEquals(before, Files.readAllBytes(index));
    }

    @Test
    void indexThatStartsPartWayThroughTheFileKeepsItsNumbering() throws IOException {
        // Data files older than the index: offset 0 is not at byte 0.
        write("old", "a", "b");
        Files.write(index, longs(0, 7, 1, 12));
        Files.write(consumer, longs(1));
        assertEquals(List.of("b"), readAll());

        append(data, (byte) 0, (byte) 0); // a torn tail must not renumber it either
        write("c");
        assertEquals(List.of("c"), readAll());
    }

    @Test
    void deletedDataFileStartsAnEmptyQueue() throws IOException {
        write("a", "b");
        readAll();
        Files.delete(data);
        write("c");
        assertEquals(List.of("c"), readAll());
    }
}
