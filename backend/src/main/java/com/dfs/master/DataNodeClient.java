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
        try (Socket socket = new Socket()) {
            connect(socket, node);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            out.writeUTF("STORE");
            out.writeUTF(chunkId);
            out.writeInt(data.length);
            out.write(data);
            out.flush();
            return in.readBoolean();
        } catch (IOException e) {
            System.err.println("Unconfirmed STORE on " + node + ": " + e.getMessage());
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
