package com.dfs.master;

import com.dfs.shared.models.ChunkInfo;
import com.dfs.shared.models.FileMetadata;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;

public class MasterApiServer {

    private final int HTTP_PORT = 8080;
    // We will use a smaller chunk size (1 MB) for easy local testing. 
    // In a real system like HDFS, this is usually 64MB or 128MB.
    private final int CHUNK_SIZE = 1024 * 1024; 


    private static final int REPLICATION_FACTOR = 3;
    private static final int MIN_WRITE_THRESHOLD = 2;

    private final DataNodeClient dataNodeClient = new DataNodeClient();
    private final HealthMonitor healthMonitor;
    private final NamespaceMap namespaceMap;

    // ADD THIS CONSTRUCTOR
    public MasterApiServer(HealthMonitor healthMonitor, NamespaceMap namespaceMap) {
        this.healthMonitor = healthMonitor;
        this.namespaceMap= namespaceMap;
    }

    public void start() {
        try {
            // Create Java's lightweight built-in HTTP server
            HttpServer server = HttpServer.create(new InetSocketAddress(HTTP_PORT), 0);
            
            // Define the REST API endpoint for frontend uploads
            server.createContext("/upload", new UploadHandler());

            server.createContext("/download", new DownloadHandler());
            server.createContext("/status", new StatusHandler());
            server.createContext("/kill", new KillHandler());
            
            // Use a thread pool to handle multiple web requests at once
            server.setExecutor(Executors.newFixedThreadPool(10)); 
            server.start();
            System.out.println("Master API (Front Door) listening for web uploads on port " + HTTP_PORT);
            
        } catch (IOException e) {
            System.err.println("Failed to start HTTP API Server: " + e.getMessage());
        }
    }

    /**
     * This inner class handles the actual HTTP request from your React/Vercel frontend.
     */
    class UploadHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            // 1. Handle CORS (Cross-Origin Resource Sharing)
            // This is required so your Vercel website is allowed to talk to your local Java server
            exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().add("Access-Control-Allow-Methods", "POST, OPTIONS");
            exchange.getResponseHeaders().add("Access-Control-Allow-Headers", "*");

            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(204, -1);
                return;
            }

            // 2. Process the actual File Upload
            if ("POST".equals(exchange.getRequestMethod())) {
                System.out.println("Receiving file upload from frontend...");
                
                String query= exchange.getRequestURI().getQuery();
                String filename= (query!=null && query.contains("filename="))
                        ? query.split("filename=")[1].split("&")[0]
                        : "uploaded_file.bin";  // Fallback name just in case

                try (InputStream is = exchange.getRequestBody()) {
                    validateActiveNodes();
                    // Read the entire incoming file into memory (the buffer)
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    int nRead;
                    byte[] data = new byte[16384]; // Read in 16KB blocks
                    while ((nRead = is.read(data, 0, data.length)) != -1) {
                        buffer.write(data, 0, nRead);
                    }
                    
                    byte[] completeFileBytes = buffer.toByteArray();
                    System.out.println("File received. Total size: " + completeFileBytes.length + " bytes.");

                    // 3. THE CORE ALGORITHM: Split the file into chunks
                    splitIntoChunks(completeFileBytes, filename);

                } catch (InsufficientDataNodesException e) {
                    sendUploadResponse(exchange, 503, e.getMessage());
                    return;
                } catch (Exception e) {
                    System.err.println("Upload failed: " + e.getMessage());
                    sendUploadResponse(exchange, 500, "Upload failed.");
                    return;
                }

                sendUploadResponse(exchange, 200, "Upload successful.");
            } else {
                exchange.sendResponseHeaders(405, -1); // Method Not Allowed
            }
        }
    }


    private void validateActiveNodes() throws InsufficientDataNodesException {
        if (healthMonitor.getActiveNodes().size() < MIN_WRITE_THRESHOLD) {
            throw new InsufficientDataNodesException("At least two active DataNodes are required.");
        }
    }

    private void sendUploadResponse(HttpExchange exchange, int status, String message) throws IOException {
        byte[] body = message.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    /**
     * Split the file and attempt three distinct replicas per chunk.
     * Publish the metadata only if every chunk has at least two positive acknowledgements.
     */
    private void splitIntoChunks(byte[] fileBytes, String filename) throws IOException {
        // Availability may have changed while the HTTP request body was being buffered.
        validateActiveNodes();
        FileMetadata fileMetadata = new FileMetadata(filename, fileBytes.length);
        // Track all attempts, including lost acknowledgements, for best-effort rollback.
        Map<String, List<String>> attemptedLocations = new LinkedHashMap<>();

        try {
            int offset = 0;
            int sequence = 0;
            while (offset < fileBytes.length) {
                int length = Math.min(CHUNK_SIZE, fileBytes.length - offset);
                byte[] chunkData = new byte[length];
                System.arraycopy(fileBytes, offset, chunkData, 0, length);

                String chunkId = UUID.randomUUID().toString();
                ChunkInfo chunkInfo = new ChunkInfo(chunkId, sequence++);
                List<String> attemptedNodes = new ArrayList<>();
                attemptedLocations.put(chunkId, attemptedNodes);

                // Take a fresh defensive copy for each chunk.
                List<String> activeNodes = healthMonitor.getActiveNodes();
                Collections.shuffle(activeNodes);

                for (String node : activeNodes) {
                    if (chunkInfo.getNodeLocations().size() == REPLICATION_FACTOR) break;

                    attemptedNodes.add(node);
                    if (dataNodeClient.storeChunk(node, chunkId, chunkData)) {
                        chunkInfo.addNodeLocation(node);
                    }
                }

                int replicaCount = chunkInfo.getNodeLocations().size();
                if (replicaCount < MIN_WRITE_THRESHOLD) {
                    throw new InsufficientDataNodesException(
                            "Upload failed: chunk " + chunkId + " received " + replicaCount
                                    + " successful replica writes (minimum " + MIN_WRITE_THRESHOLD + ").");
                }

                if (replicaCount < REPLICATION_FACTOR) {
                    System.out.println("Accepted under-replicated chunk " + chunkId + " with " + replicaCount + " replicas.");
                }

                // If an acknowledgement was lost, attempt to remove that untracked copy.
                for (String node : attemptedNodes) {
                    if (!chunkInfo.getNodeLocations().contains(node)) {
                        deleteReplica(node, chunkId);
                    }
                }
                fileMetadata.addChunk(chunkInfo);
                offset += length;
            }

            namespaceMap.put(filename, fileMetadata);
            System.out.println("Successfully committed metadata for " + filename);
        } catch (IOException | RuntimeException e) {
            rollbackUpload(attemptedLocations);
            throw e;
        }
    }

    private void rollbackUpload(Map<String, List<String>> attemptedLocations) {
        for (Map.Entry<String, List<String>> entry : attemptedLocations.entrySet()) {
            for (String node : entry.getValue()) {
                deleteReplica(node, entry.getKey());
            }
        }
    }

    private void deleteReplica(String node, String chunkId) {
        if (!dataNodeClient.deleteChunk(node, chunkId)) {
            System.err.println("Cleanup could not be confirmed for chunk " + chunkId + " on " + node);
        }
    }


    /**
     * Reconstructs a file from chunks and streams it back to the client.
     */
    class DownloadHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");

            if ("GET".equals(exchange.getRequestMethod())) {
                // Look for the filename in the URL (e.g., /download?filename=pom.xml)
                String query = exchange.getRequestURI().getQuery();
                String filename = query != null && query.contains("=") ? query.split("=")[1] : null;
                
                if (filename == null || !namespaceMap.contains(filename)) {
                    String error = "File not found in the cluster!";
                    exchange.sendResponseHeaders(404, error.length());
                    exchange.getResponseBody().write(error.getBytes());
                    exchange.getResponseBody().close();
                    return;
                }

                FileMetadata metadata = namespaceMap.get(filename);
                byte[] completeFile = new byte[(int) metadata.getFileSize()];
                int offset = 0;

                System.out.println("Starting download assembly for: " + filename);

                // Stitch the chunks together sequentially
                for (ChunkInfo chunk : metadata.getChunks()) {
                    boolean chunkRecovered = false;
                    
                    // THE FAULT TOLERANCE MAGIC: 
                    // We loop through the node locations. If Node A is dead, we instantly try Node B!
                    for (String nodeAddress : chunk.getNodeLocations()) {
                        String[] hostAndPort = nodeAddress.split(":");
                        try (java.net.Socket socket = new java.net.Socket(hostAndPort[0], Integer.parseInt(hostAndPort[1]));
                            java.io.DataOutputStream out = new java.io.DataOutputStream(socket.getOutputStream());
                            java.io.DataInputStream in = new java.io.DataInputStream(socket.getInputStream())) {
                            
                            out.writeUTF("READ");
                            out.writeUTF(chunk.getChunkId());
                            out.flush();        // prevent infinite buffer for download
                            
                            int length = in.readInt();
                            if (length > 0) {
                                byte[] chunkData = new byte[length];
                                in.readFully(chunkData);
                                
                                // Paste the chunk bytes into the master file array
                                System.arraycopy(chunkData, 0, completeFile, offset, length);
                                offset += length;
                                chunkRecovered = true;
                                System.out.println("Successfully pulled chunk " + chunk.getChunkId() + " from " + nodeAddress);
                                 break; // We got the chunk, stop asking other nodes!
                            }
                        } catch (Exception e) {
                            System.err.println("Node " + nodeAddress + " failed to provide chunk. Trying backup replica...");
                        }
                    }
                    
                    if (!chunkRecovered) {
                        String error = "CRITICAL: File corrupted. All replicas of a chunk are offline.";
                        exchange.sendResponseHeaders(500, error.length());
                        exchange.getResponseBody().write(error.getBytes());
                        exchange.getResponseBody().close();
                        return;
                    }
                }
                
                // Success! Send the fully assembled file back to the user
                exchange.getResponseHeaders().add("Content-Disposition", "attachment; filename=\"" + filename + "\"");
                exchange.sendResponseHeaders(200, completeFile.length);
                try (java.io.OutputStream os = exchange.getResponseBody()) {
                    os.write(completeFile);
                }
                System.out.println("Download complete!");
            }
        }
    }

    
    /**
     * Packages the Master Node's brain into a JSON string for the frontend dashboard.
     */
    class StatusHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().add("Content-Type", "application/json");

            StringBuilder json = new StringBuilder();
            json.append("{");
            
            // 1. Package the Active Nodes
            json.append("\"activeNodes\": [");
            java.util.List<String> nodes = healthMonitor.getActiveNodes();
            for (int i = 0; i < nodes.size(); i++) {
                json.append("\"").append(nodes.get(i)).append("\"");
                if (i < nodes.size() - 1) json.append(",");
            }
            json.append("],");
            
            // 2. Package the File Receipts
            json.append("\"files\": [");
            java.util.List<FileMetadata> files = new java.util.ArrayList<>(namespaceMap.getAllFiles());
            for (int i = 0; i < files.size(); i++) {
                FileMetadata fm = files.get(i);
                json.append("{");
                json.append("\"filename\": \"").append(fm.getFilename()).append("\",");
                json.append("\"size\": ").append(fm.getFileSize()).append(",");
                
                // Package the Chunks inside the File
                json.append("\"chunks\": [");
                java.util.List<ChunkInfo> chunks = fm.getChunks();
                for (int j = 0; j < chunks.size(); j++) {
                    ChunkInfo chunk = chunks.get(j);
                    json.append("{");
                    json.append("\"id\": \"").append(chunk.getChunkId()).append("\",");
                    
                    // Package the Node Locations inside the Chunk
                    json.append("\"nodes\": [");
                    java.util.List<String> locs = chunk.getNodeLocations();
                    for (int k = 0; k < locs.size(); k++) {
                        json.append("\"").append(locs.get(k)).append("\"");
                        if (k < locs.size() - 1) json.append(",");
                    }
                    json.append("]");
                    json.append("}");
                    if (j < chunks.size() - 1) json.append(",");
                }
                json.append("]");
                json.append("}");
                if (i < files.size() - 1) json.append(",");
            }
            json.append("]");
            json.append("}");

            String response = json.toString();
            exchange.sendResponseHeaders(200, response.getBytes().length);
            try (java.io.OutputStream os = exchange.getResponseBody()) {
                os.write(response.getBytes());
            }
        }
    }


    /**
     * Sends a direct TCP kill signal to a specific Data Node.
     */
    class KillHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
            
            String query = exchange.getRequestURI().getQuery();
            String port = query != null && query.contains("port=") ? query.split("port=")[1] : null;
            
            if (port != null) {
                System.out.println("Executing assassination order on Data Node: " + port);
                try (java.net.Socket socket = new java.net.Socket("127.0.0.1", Integer.parseInt(port));
                    java.io.DataOutputStream out = new java.io.DataOutputStream(socket.getOutputStream())) {
                    out.writeUTF("KILL");
                    out.flush();
                } catch (Exception e) {
                    System.out.println("Node " + port + " is already dead or unreachable.");
                }
            }
            
            String response = "Kill signal transmitted.";
            exchange.sendResponseHeaders(200, response.length());
            try (java.io.OutputStream os = exchange.getResponseBody()) {
                os.write(response.getBytes());
            }
        }
    }
}
