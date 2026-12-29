package com.dfs.master;

import com.dfs.shared.Sha256;
import com.dfs.shared.models.ChunkInfo;
import com.dfs.shared.models.FileMetadata;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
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
    static final int CHUNK_SIZE = 1024 * 1024;


    static final int REPLICATION_FACTOR = 3;
    static final int MIN_WRITE_THRESHOLD = 2;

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

                try {
                    validateActiveNodes();
                    String contentLength = exchange.getRequestHeaders().getFirst("Content-Length");
                    long expectedSize = contentLength == null ? -1 : Long.parseLong(contentLength);
                    streamUpload(exchange.getRequestBody(), filename, expectedSize);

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
        try {
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        } finally {
            exchange.close();
        }
    }

    /**
     * Split the file and attempt three distinct replicas per chunk.
     * Publish the metadata only if every chunk has at least two positive acknowledgements.
     */
    private void streamUpload(InputStream input, String filename, long expectedSize) throws IOException {
        validateActiveNodes();
        List<ChunkInfo> chunks = new ArrayList<>();
        Map<String, List<String>> attemptedLocations = new LinkedHashMap<>();
        byte[] chunkData = new byte[CHUNK_SIZE];
        long totalSize = 0;
        MessageDigest fileDigest = Sha256.newDigest();

        try {
            int length;
            while ((length = input.readNBytes(chunkData, 0, chunkData.length)) != 0) {
                totalSize = Math.addExact(totalSize, length);
                if (expectedSize >= 0 && totalSize > expectedSize) {
                    throw new IOException("Request exceeds declared file size");
                }
                String chunkId = UUID.randomUUID().toString();
                fileDigest.update(chunkData, 0, length);
                ChunkInfo chunkInfo = new ChunkInfo(chunkId, chunks.size(), Sha256.hash(chunkData, length));
                List<String> attemptedNodes = new ArrayList<>();
                attemptedLocations.put(chunkId, attemptedNodes);

                // Take a fresh defensive copy for each chunk.
                List<String> activeNodes = healthMonitor.getActiveNodes();
                Collections.shuffle(activeNodes);

                for (String node : activeNodes) {
                    if (chunkInfo.getNodeLocations().size() == REPLICATION_FACTOR) break;

                    attemptedNodes.add(node);
                    if (dataNodeClient.storeChunk(node, chunkId, chunkData, length)) {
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
                chunks.add(chunkInfo);
            }

            if (expectedSize >= 0 && totalSize != expectedSize) {
                throw new IOException("Incomplete HTTP upload");
            }
            FileMetadata fileMetadata = new FileMetadata(filename, totalSize, Sha256.finish(fileDigest));
            for (ChunkInfo chunk : chunks) fileMetadata.addChunk(chunk);
            namespaceMap.put(filename, fileMetadata);
        } catch (IOException | RuntimeException e) {
            rollbackUpload(attemptedLocations);
            throw e;
        }
        System.out.println("Successfully committed metadata for " + filename);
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
                
                FileMetadata metadata = filename == null ? null : namespaceMap.get(filename);
                if (metadata == null) {
                    sendUploadResponse(exchange, 404, "File not found in the cluster!");
                    return;
                }

                long remaining = metadata.getFileSize();
                boolean responseStarted = false;
                boolean checksummed = metadata.getSha256() != null;
                MessageDigest fileDigest = checksummed ? Sha256.newDigest() : null;
                try {
                    if (remaining == 0) {
                        if (checksummed && !metadata.getSha256().equals(Sha256.finish(fileDigest))) {
                            throw new IOException("Empty file checksum mismatch");
                        }
                        setIntegrityHeader(exchange, checksummed);
                        exchange.getResponseHeaders().add("Content-Disposition", "attachment; filename=\"" + filename + "\"");
                        exchange.sendResponseHeaders(200, -1);
                        return;
                    }
                    byte[] buffer = new byte[CHUNK_SIZE];
                    for (ChunkInfo chunk : metadata.getChunks()) {
                        int length = (int) Math.min(CHUNK_SIZE, remaining);
                        boolean recovered = false;
                        for (String node : chunk.getNodeLocations()) {
                            if (!dataNodeClient.readChunk(node, chunk.getChunkId(), buffer, length)) continue;
                            if (checksummed && !chunk.getSha256().equals(Sha256.hash(buffer, length))) {
                                System.err.println("SHA-256 mismatch for chunk " + chunk.getChunkId() + " on " + node);
                                continue;
                            }
                            recovered = true;
                            break;
                        }
                        if (!recovered) throw new IOException("No valid replica for " + chunk.getChunkId());
                        if (checksummed) {
                            fileDigest.update(buffer, 0, length);
                            // Verify the whole-file digest BEFORE releasing the final chunk.
                            // A mismatch must never complete a fixed-length HTTP response.
                            if (remaining == length && !metadata.getSha256().equals(Sha256.finish(fileDigest))) {
                                throw new IOException("File SHA-256 mismatch for " + filename);
                            }
                        }
                        // Do not commit HTTP headers until at least the first chunk is available.
                        if (!responseStarted) {
                            setIntegrityHeader(exchange, checksummed);
                            exchange.getResponseHeaders().add("Content-Disposition", "attachment; filename=\"" + filename + "\"");
                            responseStarted = true;
                            exchange.sendResponseHeaders(200, metadata.getFileSize());
                        }
                        exchange.getResponseBody().write(buffer, 0, length);
                        remaining -= length;
                    }
                    if (remaining != 0) throw new IOException("Incomplete download");
                    System.out.println("Download complete!");
                } catch (IOException e) {
                    System.err.println("Download failed: " + e.getMessage());
                    if (!responseStarted) {
                        sendUploadResponse(exchange, 500, "Unable to retrieve file chunks.");
                    }
                    // After headers have been sent, closing a short fixed-length response
                    // signals a truncated transfer. Never send an error message as file bytes.
                } finally {
                    exchange.close();
                }
            } else {
                exchange.sendResponseHeaders(405, -1);
                exchange.close();
            }
        }
    }


    private static void setIntegrityHeader(HttpExchange exchange, boolean checksummed) {
        // This describes the verification policy, not an upfront success guarantee.
        exchange.getResponseHeaders().set("X-DFS-Integrity", checksummed ? "sha256-on-completion" : "legacy-unverified");
        exchange.getResponseHeaders().set("Access-Control-Expose-Headers", "X-DFS-Integrity");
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
