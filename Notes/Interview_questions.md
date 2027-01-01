<h3 style="color: magenta;">Ques) Why did you use a lightweight HTTP server instead of Spring Boot?</h3>
 I used Java's built-in HttpServer because my primary objective was to implement the core concepts of a distributed file system. 
I `only needed four HTTP endpoints` to facilitate communication between the frontend and the master node. Using HttpServer allowed me to 
`keep external dependencies and resource overhead minimal` while giving me direct control over request handling and thread pool management.
Alternatively, I could have used `Spring Boot with embedded Tomcat`, which would provide better abstractions for REST APIs, security, 
exception handling and production-level monitoring. However, **for the current scope of my project, the lightweight server was sufficient**.

Though I could have also used Jetty, Netty, Apache Tomcat, etc. which provide more control over configuration as compared to inbuilt
Tomcat of Spring Boot. But again, my main objective was to build the file system and not the server.

<br>


<h3 style="color: magenta;"> Why have you used different types of streams in your project?</h3>
I selected streams based on the nature of the data being transferred. For `heartbeat communication, I used PrintWriter and BufferedReader` 
because heartbeats are **simple, newline-delimited text messages**. For `chunk transfer, I used DataInputStream and DataOutputStream` because 
I needed to transfer **structured information such as commands, chunk IDs, integer lengths and raw binary file data** without corrupting it.
All these streams ultimately operate over the socket's underlying byte streams. I could also standardize the entire internal communication 
protocol using DataInputStream and DataOutputStream for better consistency.
Also, when we send the byte array in Response Body of the http response, we send the `byte array through simple OutputStream()`, because
we dont have to send any extra information other than the byte array.

We dont send the byte array using BufferedWriter, because it converts data into text and we want to preserve the origins byte data as
not all files will be text files.

| Class | Usage |
| --- | --- |
| `InputStream` | Reads raw bytes and requires manual conversion into meaningful data types or text. |
| `OutputStream` | Writes raw bytes and requires manual conversion of data into bytes. |
| `InputStreamReader` | Wraps an `InputStream` and automatically converts bytes into characters using a character encoding. |
| `OutputStreamWriter` | Wraps an `OutputStream` and automatically converts characters into bytes using a character encoding. |
| `BufferedReader` | Wraps a `Reader` (such as `InputStreamReader`) to efficiently read characters and entire lines using buffering. |
| `BufferedWriter` | Wraps a `Writer` (such as `OutputStreamWriter`) to efficiently write characters and strings using buffering. |
| `PrintWriter` | Wraps a `Writer` or `OutputStream` and conveniently converts data types into text using `print()`, `println()` and `printf()`. |
| `DataInputStream` | Wraps an `InputStream` and provides automatic conversion and extraction of Java primitive data types from binary data. |
| `DataOutputStream` | Wraps an `OutputStream` and automatically converts Java primitive data types into binary data for writing. |


<br>

<h3 style="color: magenta;"> Ques) When does the infinite while() loop in run() function of healthMonitor terminate?</h3>
The HealthMonitor `runs as a daemon thread throughout the lifetime of the master process`. Its loop supports graceful termination 
through an InterruptedException. However, in my current implementation, no component explicitly interrupts the monitor thread. 
Implementing a complete graceful shutdown mechanism is a potential future improvement. Currently, the daemon thread terminates when 
the master JVM shuts down.

Since it is a daemon thread, so it does not block the JVM from shutting down. Hence, when the master node shuts, it terminates 
automatically. There is `only single thread in the system that monitors health of nodes`. A clientHandler is made separately for each 
node and handed to the networkThread pool.
It does not waste any computing power because the thead sleeps for 5 seconds, checks for dead nodes and sleeps again. But if we remove 
`thread.sleep(5000)` then it becomes waiting and wastes computing power.

<br>


<h2 style="color: magenta;"> Socket connections</h2>
So there are mainly 2 sockets working for each node, one is the healthMonitor socket which sends request to master node on its 
address "127.0.0.1" and port 9000. The masterNode runs a serverSocket and accepts the socket connection and passes it to clientHandler
for monitoring that node.

Another is a socket that upload and download handlers make and send request to the DataNode where the datanode runs a serversocket 
and waits for accepting any incoming requests. The handlers when sending request, pass the address and the port of the node that is 
stored in activeNodes hashmap keys.

<h3 style="color: royalblue"> 1. Specifying the ServerSocket Port

When creating a `ServerSocket`, we specify the port on which the
server will listen for incoming connection requests.

```java
ServerSocket serverSocket = new ServerSocket(9000);
```

- The MasterNode uses a hardcoded port `9000`.
- DataNodes receive their listening ports through command-line
  arguments, allowing multiple nodes to run on the same machine
  using different ports.
- The connecting socket must specify the receiver's hostname/IP
  address and listening port.

```java
Socket socket = new Socket("localhost", 9000);
```

<h3 style="color: royalblue;"> 2. Localhost and Loopback Address</h3>

`localhost` is a special hostname that refers to the local machine
on which the program is running.

When a socket is created using `localhost`, Java uses hostname
resolution (through the system's local resolution mechanism,
such as the hosts file or DNS) to resolve it to the loopback
address `127.0.0.1` (or `::1` in IPv6).

`127.0.0.1` is a special IP address called the **Loopback Address**,
which points back to the local machine itself.

Therefore, in an IPv4 environment:

```java
new Socket("localhost", 9000);
new Socket("127.0.0.1", 9000);
```

Both establish a connection to a server listening on port `9000`
of the same machine.

Communication through the loopback address does not require
an internet connection or a physical network interface.

<br>

<h3 style="color: magenta;">Ques) What JSON structure did you use for your status API?</h3>

I used a hierarchical nested JSON structure to represent the current state of my distributed file system. The root JSON object contains 
two arrays: active nodes and files. Each file object contains its filename, size, and an array of chunks. Each chunk object contains its 
unique chunk ID and an array of storage node locations representing where its replicas are stored.

I `manually serialized the Java data structures into JSON using StringBuilder to avoid introducing external dependencies`. Finally, I 
converted the JSON string into bytes and sent it through the HTTP response's OutputStream with the application/json content type.

There are `two improvements` worth knowing for your interview:
- **Manual JSON escaping:** If a filename contains double quotes, backslashes or control characters, your current implementation can 
generate invalid JSON. Libraries like `Gson` and `Jackson` handle escaping automatically.
- **Character encoding:** You should explicitly use UTF-8 instead of relying on the platform's default encoding.

> I leveraged AI to help me finalize the format once i specified the information needed to be sent in response body.

>I wanted to keep the project lightweight and dependency-free while understanding the underlying mechanisms of HTTP communication and 
JSON serialization. By manually serializing the data using `StringBuilder`, I was able to understand exactly how Java objects and 
collections are converted into a nested JSON structure and how that structure is transmitted as raw bytes through the HTTP response body.
I also leveraged Java's built-in `HttpServer` and I/O streams instead of relying on external frameworks, since my primary focus was 
implementing the core distributed file system rather than building a complex web backend. 
However, I understand that manual serialization has limitations, such as handling special characters, maintaining nested structures, and 
increasing code complexity as the project grows. <br>
For a production-grade implementation, I would consider using Gson or Jackson for automatic serialization or migrating to Spring Boot, 
which provides automatic JSON serialization through its HTTP message converters, typically backed by Jackson.

<br>

<h3 style="color: magenta;"> Ques) Why are you putting whole file on ByteArrayOutputStream in uploadHandler of MasterAPIserver?</h3>

One `limitation` of my current implementation is that the `master buffers the entire file in memory before splitting it into chunks`.  
This <span style="color: orange;">creates a memory bottleneck for large files and concurrent uploads</span>.<br> To improve this, I would implement streaming-based chunking, 
where each chunk is distributed and replicated as soon as it is received, reducing file buffering space complexity from O(N) to O(C).

<br>

<h3 style="color: magenta;">Ques) Why didn't you implement these improvements if you knew about the bottlenecks?</h3>
My initial objective was to build a functional distributed file system from scratch and understand its core concepts, including socket 
communication, chunking, replication, metadata management, heartbeat monitoring and failure detection.
Once these functionalities were working together, I identified several areas for improvement, particularly memory management and 
concurrent request handling.<br>
However, implementing these improvements would also introduce additional challenges, such as `race conditions, synchronization, 
partial write failures and metadata consistency`.

Given the scope of the project and my time constraints, I `decided to establish a functional baseline` before introducing further 
architectural complexity.
If I were to continue developing this project, **streaming-based chunk processing and concurrent request handling at the DataNodes** 
would be among my first priorities.

<span style="color:orange; text"> Why not just introduce a thread pool at the DataNode?</span>

>Introducing a thread pool itself is relatively straightforward. However, once multiple requests are processed concurrently, I also 
need to ensure that simultaneous reads and writes to the same chunk do not cause inconsistent data. I would need to introduce 
appropriate synchronization or atomic file operations, along with resource management and concurrent load testing.
> 
<br>

<h3 style="color: magenta;">Ques) What was the most important design decision you made during the project?</h3>
One of the most important architectural decisions was to `use a centralized master node` responsible for metadata management, replica 
placement and DataNode health monitoring, while the `DataNodes` were responsible for storing the actual file chunks.
An **alternative would have been to distribute metadata management across multiple master nodes**. However, that would introduce challenges 
such as `metadata synchronization, leader election, consistency and coordination between masters.` I chose the centralized architecture 
because it **simplified coordination and allowed me to focus on implementing the core distributed storage functionalities**.
The `trade-off is that the master becomes a single point of failure.` If I were to extend the system, I would introduce persistent 
metadata storage and eventually a standby master with an appropriate synchronization and failover mechanism.

<br>

<h3 style="color: magenta;">Ques) What was the biggest technical problem you faced while building the project?</h3>
One of the major technical challenges was ensuring that `files remained accessible even when individual DataNodes became unavailable`.
Simply distributing chunks across multiple nodes was not sufficient because if a node failed, the chunks stored exclusively on that 
node would become inaccessible. To address this, I introduced chunk replication, where multiple copies of a chunk are stored across 
different DataNodes. 

Another challenge was determining `whether a DataNode was still operational`. For this, I implemented a heartbeat 
mechanism where DataNodes periodically communicate with the master. A separate HealthMonitor thread monitors their last heartbeat 
timestamps and removes unresponsive nodes from the active nodes map.
During file retrieval, the master can attempt to retrieve a chunk from an alternative replica if the original node is unavailable.
This allowed me to achieve basic DataNode-level fault tolerance, although `automatic re-replication and master failure recovery` remain future improvements.