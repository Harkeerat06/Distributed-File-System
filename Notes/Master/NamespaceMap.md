NamespaceMap is concurrent hashmap that stores $Filename(String) : FileMetadata object$.
The fileMetadata object stores information about all the chunks that the file is broken into.

```text
NamespaceMap
|
|-- movie.mp4 -> FileMetadata
|                    |
|                    |-- ChunkInfo 1
|                    |      |-- DataNode 1
|                    |      |-- DataNode 2
|                    |
|                    |-- ChunkInfo 2
|                           |-- DataNode 2
|                           |-- DataNode 3
|
|-- notes.pdf -> FileMetadata
|
|-- ChunkInfo 1
|-- ChunkInfo 2
```


A safer alternative to return allFiles is to return `new ArrayList<>(this.map.values)`