`FileMetaData` class stores the following information about the $original file$:
1) File name
2) File size
3) a list of `ChunkInfo` objects, storing the chunks into which the file is broken.


### Improvements:

```text
public List<ChunkInfo> getChunks() {
    return new ArrayList<>(this.chunks);
}
```
Use this to prevent accidental changes in the original `chunks` list.