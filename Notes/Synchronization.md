## **Lock management strategies considered**

| Strategy | Description | Advantage | Disadvantage |
| --- | --- | --- | --- |
| Permanent per-chunk locks | Maintain a separate lock for every encountered chunk ID. | Simple; independent chunks never block each other. | Unbounded memory growth. |
| Reference-counted per-chunk locks | Create locks on demand and remove them when no threads are using or waiting for them. | Independent chunks and automatic lock cleanup. | Complex and requires thread-safe lock lifecycle management. |
| Fixed striped locks | Maintain a fixed array of locks and map chunk IDs to locks using hashing. | Simple implementation, bounded memory and no cleanup required. | Unrelated chunks may occasionally share a lock and block each other. |


A chunk's lock is determined using:

```java
int index = Math.floorMod(chunkId.hashCode(), LOCK_COUNT);
```

The same chunk ID always maps to the same lock, ensuring consistent synchronization.

### **Why 64 stripes?**

- Low memory overhead.
- Sufficient separation relative to the proposed four DataNode worker threads.
- Reduced probability of unnecessary lock contention.
- No dynamic lock creation, removal or reference counting.

The number 64 is a reasonable initial configuration, not a benchmarked optimum.

## **Implementation guarantees**

- Multiple READ operations can execute concurrently.
- STORE and DELETE acquire exclusive access to their assigned stripe.
- Locks are always released using `finally` blocks.
- Locks protect storage operations rather than unnecessary network I/O.
- Atomic writes and SHA-256 integrity verification remain unchanged.
- Lock memory consumption remains constant regardless of the number of chunks processed.


## **Accepted limitations**

There are a few things you should understand about our selected strategy, but I do not recommend expanding our scope to address them now.

### **Striped lock collisions**

Unrelated chunks can occasionally share a stripe and experience unnecessary contention.

This is an intentional trade-off for constant lock memory consumption and simpler lock management.

### **Delayed STORE after DELETE**

I explicitly tested the following scenario:

The test confirmed that a delayed STORE can recreate a chunk after a rollback DELETE.

Our locks guarantee mutual exclusion of local storage operations, **not the logical ordering of distributed requests**.

This remains an accepted orphan-chunk limitation.

### **Other limitations**

- Non-fair locks do not guarantee FIFO execution.
- The five-second socket read timeout is not an overall request deadline.
- Network writes do not have a separate write timeout.
- The Master still uses its existing executor configuration.
- Atomic file replacement depends on filesystem support.

These are reasonable limitations for our project scope.




## Synchronize and Reentranant

Reentrant means that a thread already holding a lock can acquire the same lock again without blocking itself.

Reentrant mutex= new Reentrant(true);		// true means fair locking(longest waiting thread gets lock), false is default
public void increment()
{
mutex.lock();
try{
var++;
}
finally{
mutex.unlock();
}
}



Synchronized does not guarantee fairness because if thread A releases lock then either of thread B or C will get the lock. But with Reentrant, thread with longest waiting time gets the lock which is fair. It also keeps the thread blocked until it can get the lock.

But in reentrant, we can set a timeout for the wait time to acquire the lock, else we can do so other work. Eg-
ReentrantLock lock = new ReentrantLock();

if (lock.tryLock(5, TimeUnit.SECONDS)) {
try {
// Critical section
} finally {
lock.unlock();
}
} else {
System.out.println("Lock acquisition timed out");
}



In synchronised, if the thread.interrupt() is called, it still remains in waiting list even when interrupt flag of thread is set true. Once it gets the lock then it checks the flag and releases the lock and stops executing. Same in reentrant with lock(). But if we use lockInterruptibly(), then as soon as interrupt is called, the threads stops at the same moment.


### Reentranant ReadWrite lock

`new ReentrantReadWriteLock()` creates a ReentrantRead write lock which allows multiple readers to acquire the same shared lock while
writers acquire exclusive lock. This prevents unnecessary read-write blocks.

Reentranant locks are used when we want more control and they allow re-allocation of already acquired locks. For eg- two different 
functions need to be locked by the same thread in the single operation. So we use reentranant locks.
