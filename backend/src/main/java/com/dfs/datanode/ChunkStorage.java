package com.dfs.datanode;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.LinkOption;

public class ChunkStorage {

    private final String storageDirectory;

    public ChunkStorage(String nodeId) {
        // Creates a simulated hard drive folder for each node
        // e.g., "storage_sim/node_8001/"
        this.storageDirectory = System.getProperty("user.dir") + "/storage_sim/" + nodeId + "/";
        initializeStorage();
    }

    private void initializeStorage() {
        File dir = new File(storageDirectory);
        if (!dir.exists()) {
            if (dir.mkdirs()) {
                System.out.println("Initialized storage volume at: " + storageDirectory);
            } else {
                System.err.println("CRITICAL: Failed to create storage volume.");
            }
        }
    }

    public boolean saveChunk(String chunkId, byte[] data) {
        if (!isValidChunkId(chunkId)) return false;
        Path chunkFile = new File(storageDirectory + chunkId + ".chunk").toPath();
        Path temporaryFile = null;
        try {
            // Write to a temporary file so an unsuccessful write cannot truncate an existing chunk.
            temporaryFile = Files.createTempFile(chunkFile.getParent(), chunkId + "-", ".tmp");
            Files.write(temporaryFile, data);

            // if chunkFile points to a link, then we dont resolve that link to check actual file, we simply replace it
            if (Files.isDirectory(chunkFile, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Chunk destination is a directory");
            }
            Files.move(temporaryFile, chunkFile, StandardCopyOption.REPLACE_EXISTING);
            System.out.println("Successfully stored chunk: " + chunkId + " (" + data.length + " bytes)");
            return true;
        } catch (IOException e) {
            System.err.println("Disk I/O Error while saving chunk " + chunkId + ": " + e.getMessage());
            return false;
        } finally {
            if (temporaryFile != null) {
                try {
                    Files.deleteIfExists(temporaryFile);
                } catch (IOException e) {
                    System.err.println("Could not remove temporary chunk " + temporaryFile + ": " + e.getMessage());
                }
            }
        }
    }

    public boolean deleteChunk(String chunkId) {
        if (!isValidChunkId(chunkId)) return false;
        try {
            Path chunkFile = new File(storageDirectory + chunkId + ".chunk").toPath();

            // NOFOLOOW_LINKS means if chunkFile Path is a link then do go to actual file, it returns false for link and deletes the link
            if (Files.isDirectory(chunkFile, LinkOption.NOFOLLOW_LINKS))
                return false;

            Files.deleteIfExists(chunkFile);
            return true; // Already absent is also success.
        } catch (IOException e) {
            System.err.println("Could not delete chunk " + chunkId + ": " + e.getMessage());
            return false;
        }
    }

    private boolean isValidChunkId(String chunkId) {
        try {
            return chunkId != null && java.util.UUID.fromString(chunkId).toString().equals(chunkId);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }


    public byte[] readChunk(String chunkId) {
        if (!isValidChunkId(chunkId)) return null;
        File chunkFile = new File(storageDirectory + chunkId + ".chunk");
        if (chunkFile.exists()) {
            try {
                // Bound the read even if a damaged or externally modified chunk is oversized.
                try (var input = Files.newInputStream(chunkFile.toPath())) {
                    byte[] data = input.readNBytes(1024 * 1024 + 1);
                    if (data.length == 0 || data.length > 1024 * 1024) {
                        throw new IOException("Invalid stored chunk size");
                    }
                    return data;
                }
            } catch (IOException e) {
                System.err.println("Failed to read chunk from disk: " + e.getMessage());
            }
        } else {
            System.err.println("Chunk not found on disk: " + chunkId);
        }
        return null;
    }
}
