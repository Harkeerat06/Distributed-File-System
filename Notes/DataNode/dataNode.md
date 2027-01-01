`DataNode.java` serves as the **physical worker** in your Distributed File System, responsible for **storing the actual file fragments** and **continuously proving to the Master node that it is online and functioning**.

```text
CHUNK SERVER                         MASTER
     |                                  |
     |  ServerSocket(5000)              |
     |                                  |
     |<--------- Connect using Socket --|
     |                                  |
     |  accept() returns Socket         |
     |                                  |
     |<--------- Send STORE ------------|
     |                                  |
     |  Read command and chunk data     |
     |                                  |
     |  Save chunk                      |
     |                                  |
     |  Close connection                |
     |                                  |
     |  accept() waits again            |
```

The start() function sends a connection request on "127.0.0.1" and port 9000.
The MasterNode class listens to this request and creates a new `ClientHandler` object that will listen to heartbeats
sent on this socket.

- Connection verification: The DataNode establishes a connection with the Master before starting the heartbeat and chunk listener threads. If the connection fails, neither thread starts.
- Shared accessibility: heartbeatSocket is accessible to both start() and startHeartbeat().
- Separation of responsibilities: start() initializes resources, while startHeartbeat() focuses on periodically sending heartbeats.


---

In `chunkListener()` we create a daemon thread. In that we create a `ServerSocket` for listening incoming requests on the node's port. It keeps listening for incoming requests continuously

| ServerSocket | Socket |
|---|---|
| Waits for incoming connections | Represents an actual connection |
| Used by the server | Used by both client and server |
| Uses `accept()` | Uses input/output streams |
| Listens on a port | Communicates with another machine |


The `accept()` method:
1. Waits until a client connects to your server.
2. Once a client connects, it creates a new Socket.
3. Returns that Socket representing the connection between the Master and Chunk Server.
Important: accept() is a blocking operation.

That means your program stops executing at this line until a client connects.
The while loop does not continuously keep executing. 
It gets executed for the first time and blocks if there is no connection request. And the code execution stops there only and moves forward only when we get a connection request.


We use only single thread for creating and working with connections. So all connection requests work **sequentially**. For serving multiple connection requests, we will have to create a thread pool.

Why might we want sequential processing?
Imagine:
- STORE: Save chunk 101.
- READ: Retrieve chunk 101.
If both operations happen simultaneously, READ might execute before STORE finishes saving the chunk.

This could cause READ to return null or stale data. We will have to implement very complex logic for synchronization in multiple threads.

So, sequential processing can help avoid certain race conditions.


Socket creates a connection. WE use simple socket for connecting with the MasterNode on port 9000 and sending pings. And a separate socket for listening requests from the masterNode such as STORE, READ, KILL.
We use separate sokcets, just so that the lightweight pings need not work along with the heavy data being sent by the mainNode.

In chunkListener, we are sent the bytes in order through the TCP connection. The master node first sends the name of the command- STORE, KILL, READ. Then it sends the id of the chunk and so on, so we read it in the same order.

"Threads can start without being daemons; by default, Java creates non-daemon user threads. However, user threads prevent the JVM from exiting as long as their loops are running. Both the heartbeat sender and chunk listener contain infinite while-loops. Making them daemon threads ensures that the moment the main thread detects the Master socket has disconnected and terminates, the JVM instantly terminates the entire node rather than leaving orphaned background threads holding open network ports."


### Workflow
1) The `main()` method of datanode gets called
2) main() method creates datanode object and initializes port number, nodeId and storage location of the NODE
3) the object then calls `start()` function of the object
4) start function creates heartbeat socket and calls `startHeartbeat()` and `startChunkListener` function
5) `startChunkListener()` creates a serverSocket and listens to any request using another normal Socket object.
6) Once `accept()` gets a request for STORE, READ, or KILL, we get all the data using TCP connection and process it as per the request