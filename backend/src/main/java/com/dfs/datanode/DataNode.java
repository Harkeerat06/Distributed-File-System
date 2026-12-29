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

public class DataNode {
    
    private final int myPort; 
    private final String nodeId;
    private final String masterHost = "127.0.0.1";
    private final int masterPort = 9000;
    private static final int MAX_CHUNK_SIZE = 1024 * 1024;
    private static final int READ_TIMEOUT_MS = 5000;            // use of readTimeOut message
    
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
            try (ServerSocket serverSocket = new ServerSocket(myPort)) {
                while (true) {
                    try (Socket masterConnection = serverSocket.accept();
                        DataInputStream in = new DataInputStream(masterConnection.getInputStream())) {
                        
                        masterConnection.setSoTimeout(READ_TIMEOUT_MS);
                        String command = in.readUTF();
                        
                        if ("STORE".equals(command)) {
                            String chunkId = in.readUTF();
                            int length = in.readInt();
                            DataOutputStream response = new DataOutputStream(masterConnection.getOutputStream());
                            if (length <= 0 || length > MAX_CHUNK_SIZE) {   // check if the chunk size sent to store is not 0 or greater than 1MB defined by us
                                response.writeBoolean(false);
                                response.flush();
                                continue;
                            }
                            byte[] data = new byte[length];
                            in.readFully(data);
                            boolean success = storage.saveChunk(chunkId, data);
                            response.writeBoolean(success);                 // return storage status
                            response.flush();

                        } else if ("DELETE".equals(command)) {
                            String chunkId = in.readUTF();
                            boolean success = storage.deleteChunk(chunkId);
                            DataOutputStream response = new DataOutputStream(masterConnection.getOutputStream());
                            response.writeBoolean(success);             // return the delete status, successful or failed
                            response.flush();
                            
                        } else if ("READ".equals(command)) {
                            String chunkId = in.readUTF();
                            byte[] data = storage.readChunk(chunkId);
                            java.io.DataOutputStream out = new java.io.DataOutputStream(masterConnection.getOutputStream());
                            if (data != null) {
                                out.writeInt(data.length);
                                out.write(data);
                            } else {
                                out.writeInt(-1); 
                            }
                            out.flush(); 
                            
                        } else if ("KILL".equals(command)) {
                            // THE ASSASSINATION PROTOCOL
                            System.out.println("CRITICAL: Received KILL command from Master. Shutting down immediately.");
                            System.exit(0); 
                        }
                        
                    } catch (IOException e) {
                        System.err.println("Error processing Master request: " + e.getMessage());
                    }
                }
            } catch (IOException e) {
                System.err.println("Critical failure starting chunk listener: " + e.getMessage());
            }
        });
        listenerThread.setDaemon(true);
        listenerThread.start();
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
