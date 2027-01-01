## Concurrent Request Handling — Improvements

The current implementation supports basic concurrency using thread
pools and `ConcurrentHashMap`. However, several improvements can be
made to increase throughput, scalability and thread safety.

---

## 1. Concurrent Request Handling at DataNodes

**File:** `DataNode.java`  
**Method:** `startChunkListener()`

### Current Implementation

Each DataNode uses a single listener thread to accept and process
incoming requests.

```java
while (true) {
    Socket masterConnection = serverSocket.accept();

    // Process STORE or READ request
}
```

The DataNode processes requests **sequentially**. Until the current
request is completed, the next request cannot be processed.

### Problem

- Multiple upload and download requests may reach the same DataNode.
- A large or slow request can block subsequent requests.
- <span style="color:#e74c3c">The DataNode becomes a concurrency bottleneck.</span>

### Improvement

Introduce an `ExecutorService` to handle incoming connections
using a pool of worker threads.

```java
ExecutorService threadPool = Executors.newFixedThreadPool(10);

while (true) {
    Socket masterConnection = serverSocket.accept();

    threadPool.submit(() -> handleRequest(masterConnection));
}
```

Move the existing `STORE`, `READ` and `KILL` handling logic into
a separate `handleRequest()` method, which also closes the socket
after processing.

### Benefits

- Multiple requests can be processed concurrently.
- The listener thread remains available to accept new connections.
- Better utilization of CPU, network and disk resources.
- Increased DataNode throughput.

> A bounded task queue should also be introduced to prevent
> excessive pending requests from consuming system resources.

---

## 2. Parallel Chunk Replication

**File:** `MasterApiServer.java`  
**Method:** `splitIntoChunks()`

### Current Implementation

Each chunk is replicated across multiple DataNodes sequentially
using a `for` loop.

```java
for (int j = 0; j < nodesToPick; j++) {
    // Establish socket connection
    // Send chunk to selected DataNode
}
```

For a replication factor of 3:

```text
Send to Node 1
      ↓
Send to Node 2
      ↓
Send to Node 3
```

### Problem

The MasterNode must complete one replica transfer before
starting the next one.

A slow DataNode can delay the entire replication process.

### Improvement

Use a dedicated thread pool to transfer replicas of the same
chunk to different DataNodes concurrently.

```text
                Chunk
                  |
        +---------+---------+
        |         |         |
        v         v         v
      Node 1    Node 2    Node 3
```

Use `Future` or `CompletableFuture` to collect the results
of the individual replication tasks.

The master should wait for the required number of successful
replicas before recording the chunk metadata.

### Benefits

- <span style="color:#2ecc71">Reduced replication latency.</span>
- Better utilization of network bandwidth.
- Faster upload completion.
- Reduced dependency on sequential network operations.

> DataNodes must send storage acknowledgements so that the
> master can distinguish successful and failed replicas.

---

## 3. Parallel Chunk Retrieval During Downloads

**File:** `MasterApiServer.java`  
**Class:** `DownloadHandler`

### Current Implementation

The MasterNode retrieves chunks sequentially and reconstructs
the original file.

```java
for (ChunkInfo chunk : metadata.getChunks()) {
    // Retrieve chunk from an available replica
    // Copy chunk into the complete file
}
```

### Problem

The next chunk cannot be retrieved until the current chunk
has been successfully downloaded.

This prevents the system from fully utilizing multiple
DataNodes simultaneously.

### Improvement

Retrieve multiple chunks concurrently using a dedicated
thread pool.

```text
      DataNode 1    DataNode 2    DataNode 3
          |             |             |
       Chunk 1       Chunk 2       Chunk 3
          |             |             |
          +-------------+-------------+
                        |
                  MasterNode
                        |
              Ordered reconstruction
```

Since chunks may arrive in a different order, use the
`sequenceNumber` already present in `ChunkInfo` to reconstruct
the file in its original order.

### Benefits

- Reduced download latency.
- Multiple DataNodes can serve the same download concurrently.
- Better network utilization.

> **Important:** Parallel retrieval should use a bounded number
> of in-flight chunks to avoid excessive memory consumption.
> The shared `offset` variable must not be updated concurrently
> without proper coordination.

---

## 4. Memory-Efficient Concurrent Uploads and Downloads

**File:** `MasterApiServer.java`  
**Classes:** `UploadHandler`, `DownloadHandler`

### Current Implementation

During an upload, the entire file is accumulated inside a
`ByteArrayOutputStream` before being split into chunks.

```java
ByteArrayOutputStream buffer = new ByteArrayOutputStream();
```

During a download, the entire file is reconstructed inside
a byte array.

```java
byte[] completeFile = new byte[(int) metadata.getFileSize()];
```

### Problem

Even though files are divided into chunks, the entire file
is present in the MasterNode's heap memory.

For example:

| Concurrent Uploads | File Size | Minimum File Data in Heap |
|--------------------|-----------|---------------------------|
| 1                  | 500 MB    | 500 MB                    |
| 5                  | 500 MB    | 2.5 GB                    |
| 10                 | 500 MB    | 5 GB                      |

Actual memory consumption can be higher due to additional
byte arrays, buffer resizing and copying.

<span style="color:#e74c3c">This creates a major memory and scalability bottleneck.</span>

### Improvement

Implement **streaming-based chunk processing**.

#### Upload

```text
Read 1 MB → Replicate → Release memory → Read next 1 MB
```

#### Download

```text
Retrieve chunk → Write to HTTP response → Retrieve next chunk
```

Instead of accumulating the entire file, process individual
chunks and release their memory after processing.

When streaming downloads, failures after the HTTP response
has started must be handled as incomplete transfers rather
than attempting to send a new HTTP error response.

### Space Complexity

| Approach | File Buffering Space Complexity |
|----------|---------------------------------|
| Current  | O(N)                            |
| Improved | O(C)                            |

Where:

- `N` = Total file size.
- `C` = Chunk size.

This assumes one chunk is processed at a time and excludes
metadata and networking overhead.

### Benefits

- Significantly reduced memory consumption.
- Support for larger files.
- Reduced chances of `OutOfMemoryError`.
- Ability to handle more concurrent uploads and downloads.

---

## 5. Improving HTTP Request Thread Pool Management

**File:** `MasterApiServer.java`  
**Method:** `start()`

### Current Implementation

```java
server.setExecutor(Executors.newFixedThreadPool(10));
```

The HTTP server can process up to 10 requests concurrently.

Additional requests wait inside the executor's task queue,
which is effectively unbounded.

### Problem

- Long-running uploads and downloads occupy worker threads.
- Lightweight requests such as `/status` may have to wait.
- Excessive queued requests can increase memory consumption.
- Increasing the number of threads alone does not guarantee
  better performance.

### Improvement

Use a configurable `ThreadPoolExecutor` with:

- Core thread pool size.
- Maximum thread pool size.
- Bounded blocking queue.
- Thread keep-alive time.
- Appropriate rejection policy.

```java
ExecutorService executor = new ThreadPoolExecutor(
    10,
    20,
    60L,
    TimeUnit.SECONDS,
    new ArrayBlockingQueue<>(100),
    new ThreadPoolExecutor.AbortPolicy()
);
```

The values above are illustrative and should be determined
through load testing.

Rejected requests should be handled appropriately, ideally
returning HTTP `503 Service Unavailable` through an admission
control mechanism.

### Benefits

- Controlled resource consumption.
- Better handling of sudden traffic spikes.
- Prevention of excessive request accumulation.
- <span style="color:#2ecc71">Backpressure under heavy load.</span>

---

## 6. Improving Concurrent Heartbeat Handling

**Files:** `MasterNode.java`, `ClientHandler.java`

### Current Implementation

```java
networkThreadPool = Executors.newFixedThreadPool(10);
```

Every incoming heartbeat connection is assigned to a
`ClientHandler`.

```java
networkThreadPool.submit(
    new ClientHandler(clientSocket, healthMonitor)
);
```

Inside `ClientHandler`, the thread continuously waits
for heartbeat messages.

```java
while ((message = in.readLine()) != null) {
    // Update heartbeat timestamp
}
```

### Problem

Heartbeat connections are persistent.

Therefore, each connected DataNode occupies one worker
thread for the lifetime of its connection.

With a thread pool of size 10:

```text
DataNode 1  → Thread 1
DataNode 2  → Thread 2
...
DataNode 10 → Thread 10

DataNode 11 → Waiting in task queue
```

The 11th DataNode's connection may be accepted, but its
heartbeat messages will not be processed until a worker
thread becomes available.

### Improvement

Use **Java NIO (Non-blocking I/O)** with:

- `ServerSocketChannel`
- `SocketChannel`
- `Selector`

A `Selector` allows a small number of threads to monitor
multiple socket connections and process them whenever
data becomes available.

```text
DataNode 1  ──┐
DataNode 2  ──┤
DataNode 3  ──┼── Selector ── Event Loop
     ...      │
DataNode N  ──┘
```

### Benefits

- No dedicated worker thread required for every DataNode.
- Reduced thread memory overhead.
- Reduced context switching.
- Support for a significantly larger number of DataNodes.

> Virtual threads are another possible alternative, but
> they require upgrading from Java 17 to Java 21 or later.

---

## 7. Preventing Race Conditions in Heartbeat Monitoring

**File:** `HealthMonitor.java`  
**Methods:** `run()`, `updateHeartbeat()`, `handleNodeFailure()`

### Current Implementation

The `activeNodes` map is implemented using a
`ConcurrentHashMap`.

```java
ConcurrentHashMap<String, Long> activeNodes;
```

The HealthMonitor checks the timestamp and removes a node
if its heartbeat has expired.

```java
if (currentTime - entry.getValue() > TIMEOUT_THRESHOLD_MS) {
    activeNodes.remove(entry.getKey());
}
```

### Problem

Although `ConcurrentHashMap` provides thread-safe individual
operations, a combination of operations is not necessarily
atomic.

Consider the following execution:

```text
HealthMonitor                 ClientHandler
     |                              |
Reads expired timestamp             |
     |                       Receives heartbeat
     |                       Updates timestamp
     |                              |
Removes DataNode                    |
```

A healthy DataNode may be incorrectly removed because its
heartbeat was updated between the timestamp check and removal.

<span style="color:#e74c3c">This is a race condition.</span>

### Improvement

Use the atomic conditional removal operation provided
by `ConcurrentHashMap`.

```java
String nodeId = entry.getKey();
Long lastHeartbeat = entry.getValue();

if (currentTime - lastHeartbeat > TIMEOUT_THRESHOLD_MS) {
    boolean removed = activeNodes.remove(nodeId, lastHeartbeat);

    if (removed) {
        System.out.println("DataNode is unresponsive.");
    }
}
```

The node is removed only if its timestamp still matches
the expired timestamp that was previously observed.

### Benefits

- Prevents accidental removal of recently updated nodes.
- Ensures atomic conditional removal.
- Avoids unnecessary explicit synchronization.

---

## 8. Concurrent Metadata Management

**Files:** `NamespaceMap.java`, `FileMetadata.java`,
`ChunkInfo.java`

### Current Implementation

The namespace uses a `ConcurrentHashMap`.

```java
ConcurrentHashMap<String, FileMetadata> map;
```

However, the metadata objects internally use mutable
`ArrayList` collections.

```java
private final List<ChunkInfo> chunks;
```

```java
private final List<String> nodeLocations;
```

Currently, metadata is constructed during the upload and
published to the namespace after chunk distribution.

This limits concurrent mutation in the existing implementation.

### Problem

If parallel replication, automatic re-replication or
metadata updates are introduced, multiple threads may
access and modify the same metadata objects.

`ConcurrentHashMap` does not automatically make the
objects stored inside it thread-safe.

### Improvement

Use immutable metadata objects wherever possible.

```java
this.chunks = List.copyOf(chunks);
```

```java
this.nodeLocations = List.copyOf(nodeLocations);
```

Construct metadata completely before publishing it.

For future metadata updates, use atomic replacement of
immutable metadata objects or appropriate synchronization.

### Benefits

- Prevents unsafe concurrent modification.
- Ensures consistent metadata reads.
- Reduces synchronization requirements.
- Makes parallel chunk processing safer.

---

## 9. Handling Concurrent Uploads of the Same File

**Files:** `NamespaceMap.java`, `MasterApiServer.java`

### Current Implementation

Files are identified using their filenames.

```java
namespaceMap.put(filename, fileMetadata);
```

### Problem

If two clients upload files with the same filename
concurrently, both uploads may succeed.

However, the last metadata insertion overwrites the
previous metadata entry.

```text
Thread 1 uploads report.pdf
Thread 2 uploads report.pdf

Thread 1 → namespaceMap.put("report.pdf", metadata1)
Thread 2 → namespaceMap.put("report.pdf", metadata2)
```

The first upload's chunks may remain on the DataNodes
without corresponding metadata.

### Improvement

Depending on the desired file overwrite policy:

- Use `putIfAbsent()` to atomically reserve a filename
  before distributing its chunks.
- Use a per-file lock to coordinate uploads targeting
  the same filename.
- Introduce unique file IDs and file versioning.

If an upload fails, release its reservation and clean up
any partially stored chunks.

### Benefits

- Prevents unintended metadata overwriting.
- Avoids orphaned chunks.
- Ensures consistent concurrent file operations.

---

## 10. Concurrent Disk Read and Write Operations

**File:** `ChunkStorage.java`  
**Methods:** `saveChunk()`, `readChunk()`

### Current Implementation

Chunks are stored and retrieved using file I/O operations.

```java
FileOutputStream fos = new FileOutputStream(chunkFile);
```

```java
Files.readAllBytes(chunkFile.toPath());
```

Currently, the DataNode processes requests sequentially,
which prevents simultaneous request-driven modifications
to the same chunk.

### Problem

After introducing a thread pool in the DataNode, multiple
threads may access the same chunk simultaneously.

A READ operation could retrieve incomplete data while a
STORE operation is still writing that chunk.

### Improvement

Use per-chunk `ReentrantReadWriteLock` instances.

- Multiple threads can acquire the read lock simultaneously.
- Only one thread can acquire the write lock.
- Reading is blocked while the chunk is being written.

```text
READ + READ   → Allowed
READ + WRITE  → Blocked
WRITE + WRITE → Blocked
```

Alternatively, write chunks to temporary files and publish
them using an atomic file move where supported.

### Benefits

- Prevents reading partially written chunks.
- Allows concurrent reads of the same chunk.
- Allows independent chunks to be accessed concurrently.
- Maintains data consistency without locking the entire
  storage system.

---

## 11. Socket Timeouts and Blocking Requests

**Files:** `MasterApiServer.java`, `DataNode.java`

### Current Implementation

The `ClientHandler` already uses a socket read timeout
of 15 seconds for heartbeat connections.

```java
clientSocket.setSoTimeout(15000);
```

However, chunk transfer connections do not explicitly
configure connection or read timeouts.

### Problem

A slow or unresponsive DataNode may cause a worker thread
to remain blocked on a network operation.

If enough worker threads become blocked, the server may
stop processing new requests.

### Improvement

Configure connection and read timeouts.

```java
Socket socket = new Socket();

socket.connect(
    new InetSocketAddress(ip, port),
    3000
);

socket.setSoTimeout(5000);
```

- Connection timeout limits the connection establishment time.
- Read timeout limits the waiting time for incoming data.

For blocked write operations, use additional mechanisms
such as non-blocking I/O or deadline-based socket closure,
since `setSoTimeout()` does not apply to writes.

### Benefits

- Prevents indefinite blocking of worker threads.
- Faster failover to alternative replicas.
- Better availability under concurrent load.
- More predictable request processing.

---

## Summary of Improvements

| Improvement | Location | Priority |
|-------------|----------|----------|
| DataNode thread pool | DataNode | Very High |
| Streaming-based chunk processing | MasterApiServer | Very High |
| Storage acknowledgements | MasterApiServer, DataNode | Very High |
| Socket timeouts | MasterApiServer, DataNode | High |
| Parallel chunk replication | MasterApiServer | High |
| Parallel chunk retrieval | MasterApiServer | High |
| Bounded HTTP thread pool | MasterApiServer | High |
| Atomic heartbeat removal | HealthMonitor | High |
| Same-filename concurrency control | NamespaceMap | High |
| Concurrent disk access control | ChunkStorage | High |
| Non-blocking heartbeat handling | MasterNode | Medium |
| Immutable metadata | FileMetadata, ChunkInfo | Medium |

---

## Interview Conclusion

The current implementation supports basic concurrency at the
MasterNode through thread pools and thread-safe collections.

However, the major bottlenecks are sequential request handling
at DataNodes, sequential chunk transfers, persistent blocking
heartbeat connections and complete file buffering in memory.

These limitations can be addressed using multithreading,
asynchronous network operations, streaming-based chunk
processing, bounded thread pools and atomic synchronization
mechanisms.

The objective is not simply to increase the number of threads,
but to achieve **higher throughput, controlled resource
consumption, thread safety and data consistency**.

> **Note:** These are proposed improvements based on static
> analysis of the existing source code. They have not yet
> been implemented or benchmarked. The priority levels are
> suggested based on their expected architectural impact.