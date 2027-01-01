## HTTP class
It provides a simple way to create an HTTP server in Java. It acts as the front door through which a frontend or client communicates 
with the MasterNode.

```text
HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
```
- 8080 is the port on which the HTTP server listens.
- InetSocketAddress represents the server's listening address and port.
- 0 is the backlog parameter. It lets the system choose a default queue size for incoming connections waiting to be accepted.

`createContext()` maps a URL path to a handler.

```text
server.createContext("/upload", new UploadHandler());
server.createContext("/download", new DownloadHandler());
server.createContext("/status", new StatusHandler());
server.createContext("/kill", new KillHandler());
```

`server.setExecutor(Executors.newFixedThreadPool(10))` creates a pool of 10 threads to process HTTP requests.<br>
<span style="color: lightGreen;">Suppose 5 users upload files simultaneously. The server can process their requests concurrently instead of 
handling each one sequentially.</span>

We also catch error, for example, if the port 8080 is already occupied.<br>
There are 2 different ports that we use:

| Server | Port | Purpose |
|---|---:|---|
| TCP ServerSocket in MasterNode | 9000 | DataNode heartbeat connections |
| HTTP HttpServer in MasterApiServer | 8080 | Frontend upload, download, status and kill requests |

---

## `splitIntoChunks()` — Splitting and Distributing a file
Its job is to:
1. Split a file into smaller chunks.
2. Generate a unique ID for each chunk.
3. Distribute each chunk across available DataNodes.
4. Maintain replicas for fault tolerance.
5. Store the file's metadata in NamespaceMap.

The function gets `byte[] fileBytes` and `String filename` from the frontend.
Then it gets list of active nodes using `healthMonitor.getActiveNodes()`

### Create file metadata
Create object of FileMetadata for the current file.<br>
Calculate total chunks and divide the `fileBytes` array as per chunk size.

`offset` means the starting position of new chunk in `fileBytes` array.

***Inside for loop***

```text
System.arraycopy(
    fileBytes, // Source array
    offset,    // Starting position in source
    chunkData, // Destination array
    0,         // Starting position in destination
    length     // Number of bytes to copy
);
```
Assign chunkId to current chunk and create `ChunkInfo(chunkId, sequenceNumber)` object

***Inner loop for distributing each chunk***<br>
After picking target nodes, we loop over them one by one and send the current chunk to each node one at a time.

We separate the `host/IP` and `port`, eg- localhost:9001 gets split into **localhost** and **9001**

We then create a socket connection with **DataNode** using `new Socket(ip, port)` where the serverSocket of datanode is listening in 
`chunkListener()` function. Once connection is created, we get the outputStream of that socket and send the chunk info. DataOutputStream
wraps the $socket.getOutputStream()$ and provides convinient methods for sending data. <br>
Eg-
```text
out.writeUTF("STORE");          -> sending String
out.writeUTF(chunkId);
out.writeInt(length);           -> sending Integer
out.write(chunkData);           -> sending byte data
```

After writing, we close the DataOutputStream and the socket.

After adding the chunk to datanode, we add its `chunkInfo` object to `fileMetadata` object.<br>
And once all the chunks have been added to fileMetadata, we add the `fileMetadata` object entry with its `filename` in namespace map.

<span style="color: red;"> We add the datanode in chunkInfo list even if the write to the datanode fails. We must add datanode to chunkInfo
list only if the write is successful. <br>
Also, if two files have same name, then old file entry gets overwritten. Its better to assign random UUID to filenames as well.</span>

---

## `uploadHandler()` — Handling File Upload Requests

The `HttpHandler` interface provides the `handle()` function which uploadHandler inner class is implementing.<br>
Whenever an HTTP request matches a registered endpoint, Java calls that handler's handle() method.

Think of `HttpExchange` as an object representing one HTTP request-response interaction. We name it `exchange` in our code.

It provides access to:
- Request method (GET, POST, etc.).
- Request headers.
- Request body (uploaded file data).
- Response headers.
- Response body (data sent back to the frontend).

#### CORS configuration

```text
exchange.getResponseHeaders().add(
    "Access-Control-Allow-Origin", "*"
);

exchange.getResponseHeaders().add(
    "Access-Control-Allow-Methods", "POST, OPTIONS"
);

exchange.getResponseHeaders().add(
    "Access-Control-Allow-Headers", "*"
);
```

These headers configure **CORS (Cross-Origin Resource Sharing)**.

#### Why is this needed?

Suppose your frontend runs on:
```
http://localhost:3000
```

But your backend runs on:
```
http://localhost:8080
```

These are different origins because their ports differ.

Browsers enforce cross-origin restrictions. CORS headers tell the browser which cross-origin requests the server permits.

Here:

- `Allow-Origin: *` permits requests from any origin.
- `Allow-Methods` permits POST and OPTIONS.
- `Allow-Headers: *` permits requested headers.

> **Note:** For production, allowing every origin is generally too permissive.


#### Handling method request type
```text
if ("OPTIONS".equals(exchange.getRequestMethod())) {
    exchange.sendResponseHeaders(204, -1L);
}
```
Sometimes frontend sends an **OPTIONS** request before the actual POST request. So we return 204, meaning success with no 
response body. The actual upload happens through subsequent POST request.

Then we check if the request is a **POST** request, if so then we handle it accordingly.<br>
Else we return `405`, meaning the `Method Not Allowed` 

#### Extract filename from URL
```text
String query = exchange.getRequestURI().getQuery();

String filename =
    query != null && query.contains("filename=")
        ? query.split("filename=")[1].split("&")[0]
        : "uploaded_file.bin";
```
Suppose the frontend request looks like `POST http://localhost:8080/upload?filename=photo.jpg&size=large`<br>
The above code extracts the file name. In case no file name is there, we assign a default filename as `uploaded_file.bin`

Then we get the `InputStream` from the requestBody and using `ByteArrayOutputStream`, we read data from the inputstream and write
to the buffer. After **writing all data to buffer**, we convert it into ByteArray and save it as a `byte[] array`.
Instead of writing all the data into buffer(memory) at once, we use a $data$ array of `16KB` and store in multiple iterations.

Then we call `splitIntoChunks(byte array, filename)` to split the byte array and store the chunks.
Once the chunk is split, we must return successful message to frontend.<br>
So we return **HTTP code 200**  a `response= "Upload and split successful"` and get the OutputStream using **exchange.getResponseBody()**. Then we 
write the **response** bytes into the outputStream to send it to the frontend.

And if the file upload failed, we return **HTTP code 500 -> Internal Server Error**

---

## `downloadHandler()` — File downloads

Its job is to:
1. Receive a download request from the frontend.
2. Find the file's metadata in NamespaceMap.
3. Retrieve chunks from DataNodes.
4. Reconstruct the original file.
5. Send the reconstructed file back to the frontend.

Using `HttpExchange exchange` object, we allow requests from all origins.<br>
Then we check if the $requestMethod$ equals **GET**, if so then we extract the filename and check if it is available in
$namespace$ map. If not available, we return error message with HTTP code **404** (not found error).

If filename exists in namespace map, then we get its `FileMetadata` object and join all the chunks.<br>
First we loop over all the chunks one at a time and set `chunkRecovered= false`. Then we loop over all the nodes that store a particular chunk
and create a socket connection with that node using $nodeAddress$. 

We wrap DataOutputStream over socket's outputStream and DataInputStream over socket's inputStream. <br>
Using output stream, we send **READ** request to the node along with **chunkId**. We extract the chunks from the datanodes and add those bytes
to the `byte[] completeFile` array and update offset value with number of bytes we just read.
We also set `chunkRecovered= true`.

Later after closing the socket, we check if chunk is successfully recovered, then we break out of the inner loop over the nodeAdresses. If chunk
retrieval failed, then we try downloading it from some other dataNode.<br>
If even after looping over all the nodes, $chunkRecovered$ is still false, then we return HTTP code **500**, meaning **Internal Server Error**.
And we stop processing any further.

If the file is successfully download, we send HTTP code **200** in responseHeader and the complete file in the outputStream of the HTTP exchange object.

---


## `statusHandler()` — live status of system

It gives the frontend information about:
1. Active DataNodes – Which DataNodes are currently alive.
2. Files – Which files are stored in the DFS.
3. Chunks – How each file is divided into chunks.
4. Chunk locations – Which DataNodes store each chunk.

The frontend might call: `GET /status` and receive a response like

```json
{
  "activeNodes": [
    "localhost:5001",
    "localhost:5002"
  ],
  "files": [
    {
      "filename": "hello.txt",
      "size": 10000,
      "chunks": [
        {
          "id": "chunk_1",
          "nodes": ["localhost:5001", "localhost:5002"]
        },
        {
          "id": "chunk_2",
          "nodes": ["localhost:5002"]
        }
      ]
    }
  ]
}
```

<span style="color:lightgreen;">Instead of manually building a JSON, we could have used JACKSON library to automatically parse objects into JSON.</span><br>
We could have written the following code;
```java
ObjectMapper mapper = new ObjectMapper();

Map<String, Object> response = new HashMap<>();

response.put("activeNodes", healthMonitor.getActiveNodes());

response.put("files", namespaceMap.getAllFiles());

String json = mapper.writeValueAsString(response);
```

>"I manually constructed the JSON response using StringBuilder. However, Jackson would be a better approach 
because it handles nested object serialization, escaping special characters, and reduces boilerplate code."

> Your Java classes need to expose serializable properties through getters, fields, or appropriate Jackson annotations.

The above statement means that whatever information we need to pass as values in json field, all those fields should be available
via **getter** methods like `getFileSize()`, or via **fields** like public variables `public String filename`, or via **annotations**
of Jackson, for eg
```java
public class FileMetadata {

    @JsonProperty("filename")
    private String filename;

    @JsonProperty("size")
    private long fileSize;
}
```

These 3 ways help jackson create a serialized version of the object. Using these jackson knows what will be the key name and what value 
to store with that key.<br>
In getter methods, it takes the word after *get* as key name and the value that the function returns as value to that key.

---

## `KillHandler()` — force killing nodes

Any class that implements HttpHandler interface must implement `handle()` function.

After setting CORS header and allowing different endpoints to send request. We process the request, for example if the query looks like
`GET /kill?port=5002`, we extract the port number to switch off the datanode

**Why do we create a socket with the datanode instead of directly shutting it down?**
>"The Master Node and DataNodes run as separate processes, so the Master Node cannot directly invoke methods or terminate another DataNode's internal resources. We establish a TCP socket connection and send a KILL command. The DataNode listens for this command and executes its shutdown logic, where it can close its ServerSocket, active connections, and other resources."

After extracting the port of the node to be killed, we send a connection request and create a socket to that port. <br>
The `chunkListener()` function in dataNode processes the KILL request that we send through the TCP connection and does `System.exit(0)`.<br>
<span style="color:red;"> Note: we do not gracefully shut the connections of the node, we directly run System.exit(0);</span>

Once the node is successfully shut, we return HTTP code **200** and response message in outputStream of `exchange.getResponseBody()`