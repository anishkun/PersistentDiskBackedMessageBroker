

# PersistentDiskBackedMessageBroker

A lightweight, high-performance disk-backed message queue for Java.
Provides a durable FIFO queue using an append-only file, enabling reliable message storage across restarts.

---

## Features

* Persistent, append-only disk-backed queue
* Thread-safe enqueue() and dequeue()
* Direct-buffer I/O using FileChannel and ByteBuffer
* Crash recovery: torn writes are removed and the index is repaired on open
* Consumer position survives restarts
* Benchmarking tool included
* No runtime dependencies (JUnit for tests only)

---

## Project Structure

```
PersistentDiskBackedMessageBroker/
│
├── pom.xml
├── README.md
│
└── src/
    ├── main/java/
    │   ├── app/
    │   │   └── Main.java
    │   ├── Benchmarks/
    │   │   └── DiskQueueBenchmark.java
    │   └── queue/
    │       ├── DiskQueue.java
    │       └── OffsetIndex.java
    └── test/java/queue/
        ├── DiskQueueTest.java
        └── DiskQueueRecoveryTest.java
```

---

## How It Works

A queue uses three files (big-endian):

| File                 | Contents                                                     |
|----------------------|--------------------------------------------------------------|
| `queue.log`          | `[4-byte length][message bytes]` per message                 |
| `queue.idx`          | `[8-byte logical offset][8-byte file position]` per message  |
| `queue.idx.consumer` | `[8-byte logical offset]` of the next message to read        |

* enqueue() appends to the end of the data file
* dequeue() reads the next record sequentially
* No full-file loading into memory

### Recovery

The data file is the source of truth. When a queue is opened:

* A half-written record at the end of the data file is removed.
* The index is checked against the data, and repaired or rebuilt if it is missing or wrong.
* A consumer position past the end of the data is moved back to the end.
* A record with an impossible length, or a damaged consumer file, stops the open with an error
  and leaves the files alone.

The consumer position is replaced atomically, so a crash leaves the old value or the new one.

### Guarantees

* **Durability:** `new DiskQueue(data, index, true)` fsyncs every message before enqueue() returns.
  To trade safety for throughput, pass a `batchLimit` of N to the longer constructor: a power
  failure can then lose the last N-1 messages. With `durable = false`, only flush() fsyncs.
* **Delivery:** at-least-once. The consumer position is saved by flush() and close(), so messages
  read after the last save are delivered again after a crash.
* **Single owner:** a data file can be open in one DiskQueue at a time.
* **Not covered:** records have no checksum, so damaged payload bytes are not detected. After a
  power failure, messages that were never fsynced may come back damaged.

---

## Usage Example

```java
try (DiskQueue queue = new DiskQueue(Path.of("queue.log"), Path.of("queue.idx"), true)) {
    queue.enqueue("hello");

    byte[] msg = queue.dequeue();   // null if the queue is empty
    System.out.println(new String(msg, StandardCharsets.UTF_8));
}
```

---

## Benchmark

To run the benchmark:

```
mvn compile exec:java -Dexec.mainClass=Benchmarks.DiskQueueBenchmark
```

Measures (with `batchLimit` 100):

* Enqueue throughput
* Dequeue throughput
* Total execution time

---

## Thread Safety

enqueue() and dequeue() use separate locks, so a producer and a consumer don't block each other.

Planned improvements:

* Group commit, to share one fsync between concurrent producers
* Lock-free writer
* Batch operations

---

## Requirements

* Java 25 or higher (set in `pom.xml`)
* Maven
* Works on Windows, Linux, and macOS

---

## Running the Project

Run the tests:

```
mvn test
```

Run the demo:

```
mvn compile exec:java
```

Delete the queue files:

```
rm queue.log queue.idx queue.idx.consumer    (Mac/Linux)
del queue.log queue.idx queue.idx.consumer   (Windows)
```

---

## Future Improvements

* File compaction
* Memory-mapped I/O
* Record checksums
* Multi-topic queues
* Async producer/consumer APIs
* Pluggable serializers

---



