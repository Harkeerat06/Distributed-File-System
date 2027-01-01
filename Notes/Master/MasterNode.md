MasterNode class acts as the main controller and everything starts from here.
It makes `NamespaceMap` object and `healthMonitor` object. It also creates a thread pool of 10 threads.

The `start()` function creates healthMonitor thread and sets it as Daemon thread.
It also creates APIserver object and passes healthMonitor and namespace object as contructor arguments.

Then it creates a severSocket and starts listening on port 9000. The datanode `heartbeatListener()` function sends
request on this port only. The accept() function waits for the request and then creates a new `ClientHandler` object and passes it 
to a new thread's argument. Since ClientHandler implements **Runnable**, so it can be passed as an argument to `new Thread()`.
This new client handler object is specific to that node only and listens only to that node's messages.

---

Since the executerService pool is only of size 10, so there can only be 10 nodes and 11th node will have to wait until a thread
becomes free. Instead, we can use java `virtual threads`.

The while(true) loop continuously accepts connections.
You should eventually implement a shutdown mechanism that:
- Closes the ServerSocket.
- Shuts down the ExecutorService.
- Interrupts the HealthMonitor thread.
- Stops the API server.

--- 

### Overall Architecture


| Class | What it does |
|---|---|
| `MasterNode` | Starts and coordinates Master services |
| `NamespaceMap` | Maintains file metadata registry |
| `FileMetadata` | Maintains information about a file |
| `ChunkInfo` | Maintains information about a chunk |
| `ClientHandler` | Receives DataNode heartbeats |
| `HealthMonitor` | Detects unresponsive DataNodes |
| `DataNode` | Stores actual chunks |
