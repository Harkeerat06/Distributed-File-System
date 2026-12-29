package com.dfs.shared.models;

import java.util.ArrayList;
import java.util.List;

public class ChunkInfo {
    private final String chunkId;
    private final int sequenceNumber; // Which piece of the file is this? (0, 1, 2...)
    private final String sha256; // null only for pre-Phase-4 metadata
    private final List<String> nodeLocations; // Where is it saved? e.g., ["localhost:9001"]

    public ChunkInfo(String chunkId, int sequenceNumber) {
        this(chunkId, sequenceNumber, null);
    }

    public ChunkInfo(String chunkId, int sequenceNumber, String sha256) {
        this(chunkId, sequenceNumber, sha256, new ArrayList<>());
    }

    private ChunkInfo(String chunkId, int sequenceNumber, String sha256, List<String> nodeLocations) {
        this.chunkId = chunkId;
        this.sequenceNumber = sequenceNumber;
        this.sha256 = sha256;
        this.nodeLocations = nodeLocations;
    }

    public ChunkInfo immutableCopy() {
        return new ChunkInfo(chunkId, sequenceNumber, sha256, List.copyOf(nodeLocations));
    }

    public void addNodeLocation(String nodeAddress) {
        this.nodeLocations.add(nodeAddress);
    }

    public String getSha256() { return sha256; }

    public String getChunkId() { return chunkId; }
    public int getSequenceNumber() { return sequenceNumber; }
    public List<String> getNodeLocations() { return java.util.Collections.unmodifiableList(nodeLocations); }
}