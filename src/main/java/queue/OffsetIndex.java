package queue;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;

import static java.nio.file.StandardOpenOption.*;

/**
 * Maps logical offsets (0, 1, 2, ...) to byte positions in the data file. It holds nothing that
 * can't be derived from the data file, so a damaged part is dropped on load for the owner to rebuild.
 */
public final class OffsetIndex implements Closeable {

    private static final int ENTRY_SIZE = 16; // 8 bytes logical + 8 bytes physical
    private static final int LOAD_BUFFER_SIZE = 4096 * ENTRY_SIZE;

    private final FileChannel channel;

    // In-memory index: the array position is the logical offset
    private long[] physicalOffsets = new long[1024];
    private int size = 0;
    private final ByteBuffer writeBuffer = ByteBuffer.allocate(ENTRY_SIZE);

    public OffsetIndex(Path indexFile) throws IOException {
        this.channel = FileChannel.open(indexFile, CREATE, READ, WRITE);
        try {
            loadExistingEntries();
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    // -------- Startup loading --------
    private void loadExistingEntries() throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(LOAD_BUFFER_SIZE);
        boolean valid = true;
        while (valid && channel.read(buffer) >= 0) {
            buffer.flip();
            while (valid && buffer.remaining() >= ENTRY_SIZE) {
                long logical = buffer.getLong();
                long physical = buffer.getLong();
                valid = logical == size && physical > lastIndexedPhysicalOffset();
                if (valid) add(physical);
            }
            buffer.compact();
        }
        truncate(size); // drop a partial entry, or everything from the first invalid one
    }

    private void add(long physical) {
        if (size == physicalOffsets.length) {
            physicalOffsets = Arrays.copyOf(physicalOffsets, size * 2);
        }
        physicalOffsets[size++] = physical;
    }

    // -------- Append new index entry --------
    public void append(long logicalOffset, long physicalOffset) throws IOException {
        if (logicalOffset != size || physicalOffset <= lastIndexedPhysicalOffset()) {
            throw new IllegalArgumentException("Expected logical offset " + size + " after physical "
                    + lastIndexedPhysicalOffset() + ", got " + logicalOffset + " at " + physicalOffset);
        }

        writeBuffer.clear();
        writeBuffer.putLong(logicalOffset);
        writeBuffer.putLong(physicalOffset);
        writeBuffer.flip();

        long position = (long) size * ENTRY_SIZE;
        while (writeBuffer.hasRemaining()) {
            position += channel.write(writeBuffer, position);
        }
        add(physicalOffset);
    }

    // -------- Removing entries --------

    /** Keeps only the first {@code newSize} entries. */
    void truncate(int newSize) throws IOException {
        channel.truncate((long) newSize * ENTRY_SIZE);
        size = newSize;
    }

    /** Drops entries at or after the given data file position. */
    void dropPhysicalFrom(long physicalEnd) throws IOException {
        int keep = size;
        while (keep > 0 && physicalOffsets[keep - 1] >= physicalEnd) keep--;
        truncate(keep);
    }

    // -------- Lookup: floor(logicalOffset) --------
    public long lookupFloor(long targetLogicalOffset) {
        if (size == 0 || targetLogicalOffset < 0) return -1;
        return physicalOffsets[(int) Math.min(targetLogicalOffset, size - 1)];
    }

    long physicalAt(int logicalOffset) {
        return physicalOffsets[logicalOffset];
    }

    public long lastIndexedLogicalOffset() {
        return size - 1;
    }

    /** Physical offset of the last entry, or -1 if there are none. */
    long lastIndexedPhysicalOffset() {
        return size == 0 ? -1 : physicalOffsets[size - 1];
    }

    public int size() {
        return size;
    }

    public void flush() throws IOException {
        channel.force(false);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
