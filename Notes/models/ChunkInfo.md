ChunkInfo class stores the following information about each chunk:
1) String Chunk id -> id assigned to the chunk
2) int Sequence number -> the serial order of the chunk when breaking down a file
3) List<String> nodeLocations -> ArrayList for storing the nodes where the chunk is saved

Example:
```text
chunkId = "chunk_101";
sequenceNumber = 1;
nodeLocations = ["localhost:5001", "localhost:5002"];
```

### Improvements:

#### 1) Safe sharing of address location
```code
public List<String> getNodeLocations() {
    return new ArrayList<>(this.nodeLocations);
}
```
This prevents other classes from modifying the original list of information


#### 2) Prevent duplicate address storage

```text
public void addNodeLocation(String nodeAddress) {
if (!this.nodeLocations.contains(nodeAddress)) {
this.nodeLocations.add(nodeAddress);
    }
}
```