package com.dfs.datanode;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class DataNode {
    
    private final int myPort; 
    private final String nodeId;
    private final String masterHost = "127.0.0.1";
    private final int masterPort = 9000;
    private static final int MAX_CHUNK_SIZE = 1024 * 1024;
    private static final int READ_TIMEOUT_MS = 5000;            // use of readTimeOut message
    
    private static final int WORKER_COUNT = 4;
    private static final int QUEUE_CAPACITY = 16;
    private final ChunkStorage storage; 

    public DataNode(String portStr) {
        this.myPort = Integer.parseInt(portStr);
        this.nodeId = "node_" + myPort;
        this.storage = new ChunkStorage(this.nodeId); 
    }

    public void start() {
        System.out.println("Starting Data Node: " + nodeId + " on port " + myPort);
        startChunkListener();
        runHeartbeat();
    }

    private void startChunkListener() {
        Thread listenerThread = new Thread(() -> {
            ThreadPoolExecutor workers = new ThreadPoolExecutor(
                    WORKER_COUNT, WORKER_COUNT, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                    new ThreadPoolExecutor.AbortPolicy());
            try (ServerSocket serverSocket = new ServerSocket(myPort)) {
                while (true) {
                    Socket connection = serverSocket.accept();
                    try {
                        workers.execute(() -> handleRequest(connection));
                    } catch (RejectedExecutionException e) {
                        // A saturated pool must not leak accepted sockets or block the listener.
                        try { connection.close(); } catch (IOException ignored) {}
                        System.err.println("DataNode busy: rejected network request");
                    }
                }
            } catch (IOException e) {
                System.err.println("Critical failure starting chunk listener: " + e.getMessage());
            } finally {
                // Let already accepted tasks close their own sockets.
                workers.shutdown();
            }
        });
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    private void handleRequest(Socket connection) {
        try (Socket masterConnection = connection;
             DataInputStream in = new DataInputStream(masterConnection.getInputStream());
             DataOutputStream out = new DataOutputStream(masterConnection.getOutputStream())) {
            masterConnection.setSoTimeout(READ_TIMEOUT_MS);
            String command = in.readUTF();

            if ("STORE".equals(command)) {
                String chunkId = in.readUTF();
                int length = in.readInt();
                if (length <= 0 || length > MAX_CHUNK_SIZE) {
                    out.writeBoolean(false);
                } else {
                    byte[] data = new byte[length];
                    in.readFully(data);
                    // Network reception happens before the storage lock is acquired.
                    out.writeBoolean(storage.saveChunk(chunkId, data));
                }
                out.flush();
            } else if ("DELETE".equals(command)) {
                out.writeBoolean(storage.deleteChunk(in.readUTF()));
                out.flush();
            } else if ("READ".equals(command)) {
                byte[] data = storage.readChunk(in.readUTF());
                // The private byte array is independent of subsequent disk operations.
                if (data != null) {
                    out.writeInt(data.length);
                    out.write(data);
                } else {
                    out.writeInt(-1);
                }
                out.flush();
            } else if ("KILL".equals(command)) {
                System.out.println("CRITICAL: Received KILL command from Master. Shutting down immediately.");
                System.exit(0);
            }
        } catch (IOException e) {
            System.err.println("Error processing Master request: " + e.getMessage());
        }
    }

    private void runHeartbeat() {
        while (!Thread.currentThread().isInterrupted()) {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(masterHost, masterPort), 2000);
                socket.setSoTimeout(5000);
                BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(
                        socket.getOutputStream(), StandardCharsets.UTF_8));
                while (!Thread.currentThread().isInterrupted()) {
                    writer.write("HEARTBEAT " + myPort + "\n");
                    writer.flush();
                    // The Master sends no heartbeat response. Waiting for EOF detects a
                    // restarted Master; a read timeout is the normal 5-second interval.
                    try {
                        if (socket.getInputStream().read() == -1) {
                            throw new IOException("Master closed heartbeat connection");
                        }
                    } catch (SocketTimeoutException expected) {
                        // Normal heartbeat interval elapsed.
                    }
                }
            } catch (IOException e) {
                System.err.println("Heartbeat disconnected; retrying: " + e.getMessage());
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: java DataNode <port_number>");
            System.exit(1);
        }
        DataNode node = new DataNode(args[0]);
        node.start();
    }
}
