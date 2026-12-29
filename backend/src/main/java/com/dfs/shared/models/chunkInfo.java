package com.dfs.shared.models;

import java.util.ArrayList;
import java.util.List;

public class ChunkInfo {
    private final String chunkId;
    private final int sequenceNumber; // Which piece of the file is this? (0, 1, 2...)
    private final List<String> nodeLocations; // Where is it saved? e.g., ["localhost:9001"]

    public ChunkInfo(String chunkId, int sequenceNumber) {
        this(chunkId, sequenceNumber, new ArrayList<>());
    }

    private ChunkInfo(String chunkId, int sequenceNumber, List<String> nodeLocations) {
        this.chunkId = chunkId;
        this.sequenceNumber = sequenceNumber;
        this.nodeLocations = nodeLocations;
    }

    public ChunkInfo immutableCopy() {
        return new ChunkInfo(chunkId, sequenceNumber, List.copyOf(nodeLocations));
    }

    public void addNodeLocation(String nodeAddress) {
        this.nodeLocations.add(nodeAddress);
    }

    public String getChunkId() { return chunkId; }
    public int getSequenceNumber() { return sequenceNumber; }
    public List<String> getNodeLocations() { return java.util.Collections.unmodifiableList(nodeLocations); }
}