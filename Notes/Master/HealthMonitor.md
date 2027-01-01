HealthMonitor class is responsible for maintaining the health status of every node and updating it with every message to clientHandler.
It periodically checks the time from last ping for each node and updates the status if the node becomes DEAD.

It implements `Runnable` to run in a separate thread without blocking the MasterNode. Master node creates its object and passes
it in a thread object and calls start() function like:
```java
Thread monitorThread = new Thread(this.healthMonitor);
monitorThread.setDaemon(true);
monitorThread.start();
```

We also use a `ConcurrentHashMap activeNodes` which stores `node(String) : timestamp(long)` {timestamp in ms}
ConcurrentHashmap, because multiple threads may access the hashmap simultaneously.

---

The `run()` function checks the difference between current time and last recorded timestamp of every active node from **activeNodes**
hashmap and if $currentTime - lastRecordedTime$ for any node is >15sec. We call handleNodeFailure(deadNodeId) on that dead node.

The handleNodeFailure() function deletes the deadNodeId from the activeNodes hashmap.


The infinite while loop in `run()` function comes to a stop when someone calls `healthMonitorThread.interrupt()`


Even if threads never touch the same key, a `HashMap` is not thread-safe because its internal data structures are shared across all entries.

### What Can Go Wrong

* **Hash collisions (Lost updates):** Different keys can produce the same hash index and land in the exact same internal bucket. If two 
threads insert into that bucket simultaneously, one thread can overwrite the other's node pointer, causing entries to silently vanish.
* **Resizing corruption:** When a `HashMap` hits its capacity threshold, it doubles its internal array size and rehashes all entries. 
If two threads trigger a resize at the same time, it can corrupt the internal linked lists or red-black trees—causing infinite loops 
(especially in older JDKs) or missing data.
* **Shared metadata races:** Every modification updates shared internal counters like `size` and `modCount` without synchronization. 
Concurrent writes corrupt these counts, leading to inaccurate `.size()` results or unexpected `ConcurrentModificationException` errors.
* **Memory visibility issues:** Without synchronization, changes made by one thread are not guaranteed to be visible to other threads 
under the Java Memory Model, leading to stale reads.

---

When we run for each loop on `entry set` in hashmap inside the `run()` function for checking if node is dead or alive, there can arise
race condition. That is, we get the entry set but some other thread updates the value of last headbeat time. We might wrongly declare
a node as dead on an older value. Instead, we can work on old value but call another function that atomically compares the curr value
store in entry set and the value in the hashmap. If both are still same, then only remove the node, otherwise keep ignore removing.

```java
for (Map.Entry<String, Long> entry : activeNodes.entrySet()) {
    String nodeId = entry.getKey();
    Long lastHeartbeat = entry.getValue();

    if (currentTime - lastHeartbeat > TIMEOUT_THRESHOLD_MS) {
        if (activeNodes.remove(nodeId, lastHeartbeat)) {
            handleNodeFailure(nodeId);
        }
    }
}
```
Here `remove(nodeId, lastHeartBeat)` first checks if the value of the key matches the value passed as parameter for `lastHeartBeat`.
If both match, then only remove the nodeId, otherwise return false and we never remove the nodeId from the map.
We need not put lock on handleNodeFailure, because the entry(if matched) has already been removed.
