package com.dfs.master;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

/** The master-side client for the DataNode TCP protocol. */
public class DataNodeClient {
    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int READ_TIMEOUT_MS = 3000;

    public boolean storeChunk(String node, String chunkId, byte[] data) {
        return storeChunk(node, chunkId, data, data.length);
    }

    public boolean storeChunk(String node, String chunkId, byte[] data, int length) {
        if (length <= 0 || length > data.length || length > MasterApiServer.CHUNK_SIZE) {
            throw new IllegalArgumentException("Invalid chunk length");
        }
        try (Socket socket = new Socket()) {
            connect(socket, node);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            out.writeUTF("STORE");
            out.writeUTF(chunkId);
            out.writeInt(length);
            out.write(data, 0, length);
            out.flush();
            return in.readBoolean();
        } catch (IOException e) {
            System.err.println("Unconfirmed STORE on " + node + ": " + e.getMessage());
            return false;
        }
    }

    /** Read a complete, correctly sized replica before exposing any of its bytes. */
    public boolean readChunk(String node, String chunkId, byte[] buffer, int expectedLength) {
        if (expectedLength <= 0 || expectedLength > buffer.length || expectedLength > MasterApiServer.CHUNK_SIZE) {
            throw new IllegalArgumentException("Invalid expected chunk length");
        }
        try (Socket socket = new Socket()) {
            connect(socket, node);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            out.writeUTF("READ");
            out.writeUTF(chunkId);
            out.flush();
            if (in.readInt() != expectedLength) throw new IOException("Unexpected replica length");
            in.readFully(buffer, 0, expectedLength);
            return true;
        } catch (IOException e) {
            System.err.println("Failed READ on " + node + ": " + e.getMessage());
            return false;
        }
    }

    public boolean deleteChunk(String node, String chunkId) {
        try (Socket socket = new Socket()) {
            connect(socket, node);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            out.writeUTF("DELETE");
            out.writeUTF(chunkId);
            out.flush();
            return in.readBoolean();
        } catch (IOException e) {
            System.err.println("Unconfirmed DELETE on " + node + ": " + e.getMessage());
            return false;
        }
    }

    private void connect(Socket socket, String node) throws IOException {
        String[] address = node.split(":");
        if (address.length != 2) {
            throw new IOException("Invalid DataNode address: " + node);
        }
        try {
            socket.connect(new InetSocketAddress(address[0], Integer.parseInt(address[1])),
                    CONNECT_TIMEOUT_MS);
        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid DataNode address: " + node, e);
        }
        socket.setSoTimeout(READ_TIMEOUT_MS);
    }
}
