package com.dfs.shared.models;

import java.util.ArrayList;
import java.util.List;

public class FileMetadata {
    private final String filename;
    private final long fileSize;
    private final String sha256; // null only for pre-Phase-4 metadata
    private final List<ChunkInfo> chunks;

    public FileMetadata(String filename, long fileSize) {
        this(filename, fileSize, null);
    }

    public FileMetadata(String filename, long fileSize, String sha256) {
        this(filename, fileSize, sha256, new ArrayList<>());
    }

    private FileMetadata(String filename, long fileSize, String sha256, List<ChunkInfo> chunks) {
        this.filename = filename;
        this.fileSize = fileSize;
        this.sha256 = sha256;
        this.chunks = chunks;
    }

    public FileMetadata immutableCopy() {
        List<ChunkInfo> copy = chunks.stream().map(ChunkInfo::immutableCopy).toList();
        return new FileMetadata(filename, fileSize, sha256, copy);
    }

    public void addChunk(ChunkInfo chunk) {
        this.chunks.add(chunk);
    }

    public String getSha256() { return sha256; }

    public String getFilename() { return filename; }
    public long getFileSize() { return fileSize; }
    public List<ChunkInfo> getChunks() { return java.util.Collections.unmodifiableList(chunks); }
}