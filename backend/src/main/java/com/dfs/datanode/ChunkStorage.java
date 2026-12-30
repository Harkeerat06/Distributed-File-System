package com.dfs.datanode;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.LinkOption;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ChunkStorage {

    private static final int LOCK_COUNT = 64;
    private final ReentrantReadWriteLock[] chunkLocks = new ReentrantReadWriteLock[LOCK_COUNT];
    private final String storageDirectory;

    private ReentrantReadWriteLock lockFor(String chunkId) {
        return chunkLocks[Math.floorMod(chunkId.hashCode(), LOCK_COUNT)];
    }

    public ChunkStorage(String nodeId) {
        // Creates a simulated hard drive folder for each node
        // e.g., "storage_sim/node_8001/"
        this.storageDirectory = System.getProperty("user.dir") + "/storage_sim/" + nodeId + "/";
        for (int i = 0; i < LOCK_COUNT; i++) {
            chunkLocks[i] = new ReentrantReadWriteLock();
        }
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
        Lock lock = lockFor(chunkId).writeLock();
        lock.lock();
        try {
            return saveLocked(chunkId, data);
        } finally {
            lock.unlock();
        }
    }

    private boolean saveLocked(String chunkId, byte[] data) {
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
            // Fail the STORE if the filesystem cannot publish atomically.
            Files.move(temporaryFile, chunkFile, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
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
        Lock lock = lockFor(chunkId).writeLock();
        lock.lock();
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
        } finally {
            lock.unlock();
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
        Lock lock = lockFor(chunkId).readLock();
        lock.lock();
        try {
            return readLocked(chunkId);
        } finally {
            lock.unlock();
        }
    }

    private byte[] readLocked(String chunkId) {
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
