ClientHandler is responsible for listening to heartbeat messages from datanode and inform the HealthMonitor whether that datanode is alive
or not.
The class implements `Runnable` because it needs to run on separate threads, each thread responsible to hear heartbeats from different nodes.

`Socket clientsocket` represents a TCP connection between ClientHandler and DataNode.
Eg- 
```java
Socket clientSocket = new Socket('127.0.0.1', 9000)
```
It then gets accepted by the DataNode's heartbeat function using `accept()` function.


```java
this.clientSocket.setSoTimeout(15000);
```
this sets the client socket to close after it gets no message for 15 seconds. It only prevents an infinitely waiting socket connection.
It does not handle that the node is marked DEAD. If no request arrives in 15 sec, `SocketTimeoutException` is thrown


```java
BufferedReader in = new BufferedReader(new InputStreamReader(this.clientSocket.getInputStream()));
```
- getInputStream() gets incoming bytes from the socket.
- InputStreamReader converts bytes into characters.
- BufferedReader allows us to conveniently read complete lines.

--- 

`run()` function sets clientSocketTimeout to 15 seconds and then opens the input stream for reading data. Inside that, we have a
while loop with the condition `while((message = in.readLine()) != null)`, we keep reading.

`readLine()` function is a blocking statement, i.e., it keeps waiting until the next input arrives. And if 15 seconds of waiting is over
without any new message, it throws a **SocketTimeoutException**

We break every message into a String array of size 2, ["HEARTBEAT", node_address] and call `healthMonitor.updateHeartbeat()`
to update the node's heartbeat entry.

The HealthMonitor needs to separately track the health and udpdate the node status.

