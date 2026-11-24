package queue;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * Append-only, disk-backed FIFO queue. Each record is a 4-byte length followed by the payload.
 *
 * <p>The data file is the source of truth. The offset index is derived from it and is repaired or
 * rebuilt on open, and a half-written record at the end of the data file is removed.
 *
 * <p>Delivery is at-least-once: the consumer position is saved by {@link #flush()} and
 * {@link #close()}, so messages dequeued after the last save are delivered again after a crash.
 *
 * <p>Only one instance may have a given data file open at a time.
 */
public class DiskQueue implements Closeable {
    private static final int HEADER_SIZE = 4;
    private static final int MAX_MESSAGE_SIZE = 10 * 1024 * 1024; // 10 MB
    private static final int BATCH_LIMIT = 1; // durable means every enqueue is fsynced
    private static final int INDEX_ENTRIES_TO_VERIFY = 1024;
    private static final int SCAN_BUFFER_SIZE = 8 * 1024;

    private final int maxMessageSize;
    private final int batchLimit;
    private final boolean durable;
    private final FileChannel writeChannel;
    private final FileChannel readChannel;
    private final OffsetIndex offsetIndex;
    private final Path consumerIndexPath;

    private final ByteBuffer writeBuffer;
    private final ByteBuffer readBuffer;

    private final Object writeLock = new Object();
    private final Object readLock = new Object();

    // guarded by writeLock
    private long nextLogicalOffset;
    private long unsynced = 0;
    private IOException writeFailure;
    private boolean closed = false;

    /** End of the last complete record. Written under writeLock, read by consumers. */
    private volatile long committedEnd;

    // guarded by readLock
    private long readPosition;
    private long nextReadLogicalOffset;


    /**
     * @param durable    fsync automatically, every {@code batchLimit} messages
     * @param batchLimit in durable mode, how many messages to write per fsync. With 1, a message is
     *                   on disk when enqueue returns; with N, a power failure can lose the last N-1.
     */
    public DiskQueue(Path filePath, Path indexPath, Path consumerIndexPath, boolean durable, int maxMessageSize, int batchLimit) throws IOException {
        this.durable = durable;
        this.maxMessageSize = maxMessageSize;
        this.batchLimit = batchLimit;
        this.consumerIndexPath = consumerIndexPath;
        this.writeBuffer = ByteBuffer.allocateDirect(maxMessageSize + HEADER_SIZE);
        this.readBuffer = ByteBuffer.allocateDirect(maxMessageSize + HEADER_SIZE);

        FileChannel writer = null;
        FileChannel reader = null;
        OffsetIndex index = null;
        try {
            writer = FileChannel.open(filePath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            this.writeChannel = writer;
            // Recovery truncates the tail, which must never hit another instance's live write.
            lock(filePath);
            reader = FileChannel.open(filePath, StandardOpenOption.READ);
            this.readChannel = reader;
            index = new OffsetIndex(indexPath);
            this.offsetIndex = index;

            this.committedEnd = recover();
            this.nextLogicalOffset = offsetIndex.lastIndexedLogicalOffset() + 1;

            this.nextReadLogicalOffset = loadConsumerState();
            if (nextReadLogicalOffset > nextLogicalOffset) {
                // Save the corrected value now: left on disk, it would skip messages added later.
                nextReadLogicalOffset = nextLogicalOffset;
                persistConsumerState();
            }
            this.readPosition = nextReadLogicalOffset == nextLogicalOffset
                    ? committedEnd
                    : offsetIndex.lookupFloor(nextReadLogicalOffset);
        } catch (IOException | RuntimeException e) {
            closeAfterFailedOpen(e, index, reader, writer);
            throw e;
        }
    }

    public DiskQueue(Path filePath, Path indexPath, boolean durable, int maxMessageSize, int batchLimit) throws IOException {
        this(filePath, indexPath, indexPath.resolveSibling(indexPath.getFileName().toString() + ".consumer"), durable, maxMessageSize, batchLimit);
    }

    public DiskQueue(Path filePath, Path indexPath, boolean durable) throws IOException {
        this(filePath, indexPath, durable, MAX_MESSAGE_SIZE, BATCH_LIMIT);
    }

    // -------- Opening and recovery --------

    private void lock(Path filePath) throws IOException {
        boolean locked;
        try {
            // Windows locks are mandatory, so lock a byte that is never read or written.
            locked = writeChannel.tryLock(Long.MAX_VALUE - 1, 1, false) != null;
        } catch (OverlappingFileLockException e) {
            locked = false;
        }
        if (!locked) {
            throw new IOException("Queue is already open: " + filePath);
        }
    }

    /**
     * Brings the index in line with the data file and removes a half-written last record.
     *
     * @return the end of the last complete record
     */
    private long recover() throws IOException {
        long fileSize = writeChannel.size();

        offsetIndex.dropPhysicalFrom(fileSize);
        if (!indexTailMatchesData()) {
            offsetIndex.truncate(0);
        }

        // Scan from the last indexed record, re-adding it only if it is complete.
        long start = 0;
        if (offsetIndex.size() > 0) {
            start = offsetIndex.lastIndexedPhysicalOffset();
            offsetIndex.truncate(offsetIndex.size() - 1);
        }

        long end;
        try {
            end = scan(start, fileSize, true);
        } catch (IOException e) {
            if (start == 0) throw e;
            // Perhaps the index pointed to the wrong place. If the data is bad, this throws again.
            offsetIndex.truncate(0);
            start = 0;
            end = scan(start, fileSize, true);
        }

        if (end < fileSize) {
            // Truncating destroys data, so don't take the index's word for where records start.
            if (start > 0 && scan(0, fileSize, false) != end) {
                offsetIndex.truncate(0);
                end = scan(0, fileSize, true);
            }
            if (end < fileSize) {
                writeChannel.truncate(end);
                writeChannel.force(true);
            }
        }
        return end;
    }

    /** Checks that each of the last indexed records ends where the next one starts. */
    private boolean indexTailMatchesData() throws IOException {
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        for (int i = Math.max(0, offsetIndex.size() - INDEX_ENTRIES_TO_VERIFY); i < offsetIndex.size() - 1; i++) {
            long physical = offsetIndex.physicalAt(i);
            header.clear();
            if (!readFully(writeChannel, header, physical)
                    || physical + HEADER_SIZE + header.getInt(0) != offsetIndex.physicalAt(i + 1)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Walks the records from {@code start}, optionally adding them to the index.
     *
     * @return the end of the last complete record
     * @throws IOException if a length is impossible. That is not a half-written record, whose length
     *                     is intact if present, so it is reported rather than cut off.
     */
    private long scan(long start, long fileSize, boolean addToIndex) throws IOException {
        ByteBuffer window = ByteBuffer.allocate(SCAN_BUFFER_SIZE).limit(0);
        long windowStart = 0;
        long position = start;

        while (position + HEADER_SIZE <= fileSize) {
            if (position < windowStart || position + HEADER_SIZE > windowStart + window.limit()) {
                window.clear().limit((int) Math.min(SCAN_BUFFER_SIZE, fileSize - position));
                if (!readFully(writeChannel, window, position)) {
                    throw new IOException("Data file shrank while it was being read");
                }
                windowStart = position;
            }
            int length = window.getInt((int) (position - windowStart));
            if (length < 0 || length > maxMessageSize) {
                throw new IOException("Cannot open queue: record at byte " + position + " has length " + length
                        + " (maxMessageSize is " + maxMessageSize + "). The file is corrupt, or was written with a larger limit.");
            }
            long next = position + HEADER_SIZE + length;
            if (next > fileSize) break;
            if (addToIndex) {
                offsetIndex.append(offsetIndex.size(), position);
            }
            position = next;
        }
        return position;
    }

    private static void closeAfterFailedOpen(Exception cause, Closeable... resources) {
        for (Closeable resource : resources) {
            try {
                if (resource != null) resource.close();
            } catch (IOException e) {
                cause.addSuppressed(e);
            }
        }
    }

    // -------- Writing --------

    /**
     * Appends a message. If this throws an IOException, the message may or may not be in the queue
     * after a reopen.
     */
    public void enqueue(byte[] data) throws IOException {
        int length = data.length;

        if (length > maxMessageSize)
            throw new IOException("Message too large: " + length);

        synchronized (writeLock) {
            checkWritable();
            long physicalOffset = committedEnd;

            ByteBuffer buffer = this.writeBuffer;
            buffer.clear();              // reset for this write
            buffer.putInt(length);       // write header
            buffer.put(data);            // write payload
            buffer.flip();               // switch to reading mode for FileChannel.write

            try {
                long position = physicalOffset;
                while (buffer.hasRemaining()) {
                    position += writeChannel.write(buffer, position);
                }
                offsetIndex.append(nextLogicalOffset, physicalOffset);
            } catch (IOException e) {
                undoAppend(physicalOffset, e);
                throw e;
            }

            unsynced++;
            if (durable && unsynced >= batchLimit) {
                syncData();
            }

            // Only now may consumers see the record.
            nextLogicalOffset++;
            committedEnd = physicalOffset + HEADER_SIZE + length;
        }
    }

    // OPTIONAL: convenience String version
    public void enqueue(String message) throws IOException {
        enqueue(message.getBytes(StandardCharsets.UTF_8));
    }

    /** Removes a partly written record, for example after the disk filled up. */
    private void undoAppend(long end, IOException cause) {
        try {
            writeChannel.truncate(end);
            if (offsetIndex.lastIndexedLogicalOffset() >= nextLogicalOffset) {
                offsetIndex.truncate(offsetIndex.size() - 1);
            }
        } catch (IOException e) {
            cause.addSuppressed(e);
            writeFailure = cause;
        }
    }

    private void syncData() throws IOException {
        if (unsynced == 0) return;
        try {
            writeChannel.force(false);
        } catch (IOException e) {
            // The OS may have dropped the unwritten pages, so a later fsync proves nothing.
            writeFailure = e;
            throw e;
        }
        unsynced = 0;
    }

    private void checkWritable() throws IOException {
        if (writeFailure != null) {
            throw new IOException("Queue is not writable after an earlier failure; reopen it to recover", writeFailure);
        }
    }

    /** Messages written since the last fsync. */
    long unsyncedMessages() {
        synchronized (writeLock) {
            return unsynced;
        }
    }

    // -------- Reading --------

    /** Returns the next message, or null if there is none. */
    public byte[] dequeue() throws IOException {
        synchronized (readLock) {
            long start = readPosition;
            long end = committedEnd;
            if (start >= end) return null;

            // Reusable read buffer
            ByteBuffer buffer = this.readBuffer;

            // --- READ LENGTH (4 bytes) ---
            buffer.clear().limit(HEADER_SIZE);
            if (!readFully(readChannel, buffer, start))
                throw new IOException("Unexpected EOF while reading header");
            int length = buffer.getInt(0);

            // Everything before committedEnd is complete, so a bad length means corruption
            if (length < 0 || length > maxMessageSize || start + HEADER_SIZE + length > end)
                throw new IOException("Corrupt length: " + length);

            // --- READ PAYLOAD ---
            buffer.clear().limit(length);
            if (!readFully(readChannel, buffer, start + HEADER_SIZE))
                throw new IOException("Unexpected EOF while reading payload");
            buffer.flip();
            byte[] data = new byte[length];
            buffer.get(data);

            // Advance consumer offset
            readPosition = start + HEADER_SIZE + length;
            nextReadLogicalOffset++;

            return data;
        }
    }

    /** Fills the buffer from the given position; false if the file ends first. */
    private static boolean readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            int r = channel.read(buffer, position);
            if (r < 0) return false;
            position += r;
        }
        return true;
    }

    // -------- Consumer state --------

    private long loadConsumerState() throws IOException {
        if (!Files.exists(consumerIndexPath)) return 0;

        byte[] data = Files.readAllBytes(consumerIndexPath);
        long offset = data.length == Long.BYTES ? ByteBuffer.wrap(data).getLong() : -1;
        if (offset < 0) {
            throw new IOException("Corrupt consumer offset file: " + consumerIndexPath
                    + ". Delete it to read the queue again from the start.");
        }
        return offset;
    }

    /** Replaces the file in one step, so a crash leaves either the old offset or the new one. */
    private void persistConsumerState() throws IOException {
        Path temp = consumerIndexPath.resolveSibling(consumerIndexPath.getFileName().toString() + ".tmp");
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.allocate(Long.BYTES);
            buf.putLong(nextReadLogicalOffset).flip();
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
            channel.force(true);
        }
        Files.move(temp, consumerIndexPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    // -------- Flush and close --------

    /** Forces messages to disk, in either mode, and saves the consumer position. */
    public void flush() throws IOException {
        synchronized (writeLock) {
            checkWritable();
            // Data first: the index and the consumer position must not get ahead of it.
            syncData();
            offsetIndex.flush();
        }

        synchronized (readLock) {
            persistConsumerState();
        }
    }

    /** Saves the consumer position and, in durable mode, forces messages to disk. */
    @Override
    public void close() throws IOException {
        synchronized (writeLock) {
            if (closed) return;
            closed = true;
            // try-with-resources closes everything, in reverse order, even if a step throws.
            try (FileChannel w = writeChannel; FileChannel r = readChannel; OffsetIndex i = offsetIndex) {
                try {
                    if (durable && writeFailure == null) {
                        syncData();
                        offsetIndex.flush();
                    }
                } finally {
                    synchronized (readLock) {
                        persistConsumerState();
                    }
                }
            }
        }
    }
}
