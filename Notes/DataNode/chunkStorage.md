## <span style="color:#56B6C2">ChunkStorage.java — Current Implementation</span>

The `ChunkStorage` class handles the physical storage of each chunk of the input file.

Using the public constructor, for every `nodeId`, it creates a storage directory path for the corresponding DataNode, which is then created using `initializeStorage()`.

```java
System.getProperty("user.dir");
```

This retrieves the current working directory of the Java application. It can be different from the directory containing the `.java` file.

---

## <span style="color:#56B6C2">Lock Initialization</span>

We first create an array of `ReentrantReadWriteLock` objects of size `LOCK_COUNT`, initialized to `64`.

`ReentrantReadWriteLock` provides a shared lock for reading and an exclusive lock for writing.

| Operation | Lock |
|---|---|
| READ | Read lock (Shared) |
| STORE | Write lock (Exclusive) |
| DELETE | Write lock (Exclusive) |

We don't use **fair lock acquisition** because even in non-fair mode, Java generally tries to prevent new readers from acquiring the read lock when a writer is at the front of the waiting queue.

However, <span style="color:#E6A23C">non-fair locking does not guarantee starvation prevention.</span>

---

## <span style="color:#56B6C2">Storage Initialization</span>

### <span style="color:#98C379">initializeStorage()</span>

`Files.createDirectories()` creates the specified directory if it does not already exist.

It can throw an exception if a regular file exists at that path, sufficient permissions are unavailable, or another filesystem error occurs.

It also creates any missing parent directories.

---

## <span style="color:#56B6C2">Saving the Chunk</span>

### <span style="color:#98C379">saveChunk(String chunkId, byte[] data)</span>

This function saves the chunk to physical storage by writing raw bytes to the chunk file.

We use a `byte[]` array containing raw bytes such as `[62, 65, 66]` instead of a `String`.

This is because the file can be a video, image or any other binary file. Converting its contents into a string can corrupt the data.

**Using `byte[]` preserves the actual binary contents of the file.**

Working:

1. First, it checks whether `chunkId` is valid.
2. It retrieves the corresponding lock from the `chunkLocks` array.
3. Since we are saving a chunk, we access its `writeLock()` because STORE requires exclusive access.
4. Once the lock is acquired, we call `saveLocked()` to save the data without worrying about synchronization inside that function.
5. We return `true` or `false` depending on whether the chunk was successfully saved.

In the `finally` block, we release the write lock.

### <span style="color:#98C379">saveLocked(String chunkId, byte[] data)</span>

We first create a `Path` object pointing to the path of the chunk.

```java
Path chunkFile = Path.of(storageDirectory, chunkId + ".chunk");
```

We use `,` instead of `+` to separate different path components, such as the directory and filename.

If we used `+` without a directory separator, the path would look like:

```text
9001ChunkId.chunk
```

Instead of:

```text
9001/ChunkId.chunk
```

However, since we already concatenate `/` at the end of `storageDirectory`, using `+` would also work here.

Using `Path.of()` is more portable and maintainable.

**Storage process:**

1. Create a temporary file using `Files.createTempFile()`.
2. Write the entire byte array into it using `Files.write()`.
3. Check whether `chunkFile` points to a directory using:

```java
Files.isDirectory(chunkFile, LinkOption.NOFOLLOW_LINKS);
```

`LinkOption.NOFOLLOW_LINKS` prevents the function from following a symbolic link when checking whether the destination is a directory.

If `chunkFile` is a symbolic link, `isDirectory()` returns `false`, and the subsequent move attempts to replace the link itself rather than its target.

4. Move the temporary file to the destination using:

```java
StandardCopyOption.ATOMIC_MOVE
StandardCopyOption.REPLACE_EXISTING
```

<span style="color:#E6A23C">**The temporary file is moved to the final chunk path as a single atomic operation, preventing partially written chunks from being published.**</span>

If a chunk already exists at that path, the move attempts to replace it. Replacement during an atomic move depends on filesystem support.

Accidental chunk ID collisions are extremely unlikely because we use UUIDs, although repeated STORE requests may use the same ID.

5. In the `finally` block, delete the temporary file if it still exists using `Files.deleteIfExists()`.

---

## <span style="color:#56B6C2">Deleting the Chunk</span>

### <span style="color:#98C379">deleteChunk(String chunkId)</span>

We access a write lock from the `chunkLocks` array corresponding to the current `chunkId`.

We use a write lock because we do not want READ or STORE operations to interfere with deletion.

After acquiring the lock, we check whether `chunkFile` points to a directory and then delete the file if it exists using `Files.deleteIfExists()`.

In the `finally` block, we release the lock.

---

## <span style="color:#56B6C2">Reading the Chunk</span>

### <span style="color:#98C379">readChunk(String chunkId)</span>

This function acquires the read lock and then calls a separate `readLocked()` function to perform the actual read operation.

It follows the same locking structure as `saveChunk()`, except that it uses a shared read lock instead of an exclusive write lock.

### <span style="color:#98C379">readLocked(String chunkId)</span>

We construct the path of the chunk and check whether it exists.

We bound the chunk reads to their maximum expected size because our chunks are limited to **1 MiB** (hardcoded here).

```java
input.readNBytes(1024 * 1024 + 1);
```

`readNBytes(int len)` reads up to the specified number of bytes, or fewer bytes if the actual file length is smaller.

The reason for adding `+ 1` is that it allows us to read one additional byte beyond 1 MiB.

If we read exactly 1 MiB, we cannot determine whether the file contains exactly 1 MiB or more than 1 MiB of data.

We check whether the returned data length is:

- Equal to zero.
- Greater than 1 MiB.

If either condition is true, the chunk is invalid.

<span style="color:#E6A23C">**This allows us to detect oversized chunks without loading their entire contents into memory.**</span>

If the data is valid, we simply return it.

---

## <span style="color:#56B6C2">Chunk ID Validation</span>

### <span style="color:#98C379">isValidChunkId(String chunkId)</span>

We first validate that the current `chunkId` is not `null`, preventing a `NullPointerException`.

Then we convert the `chunkId` string into a UUID object using:

```java
UUID.fromString(chunkId);
```

`UUID.fromString()` either returns a UUID object constructed using the supplied string or throws an `IllegalArgumentException` if the string cannot be parsed.

However, this is not enough to check whether the UUID is in its correct format because this function can also convert some non-canonical formats into UUID objects.

For example:

```text
Input:  1-1-1-1-1
Output: 00000001-0001-0001-0001-000000000001
```

Therefore, we convert the UUID object back into a string and compare it with the original `chunkId` using `equals()`.

```java
UUID.fromString(chunkId).toString().equals(chunkId);
```

`UUID.fromString()` can also accept uppercase hexadecimal letters, but the subsequent case-sensitive `equals()` comparison rejects them.

This ensures that the chunk ID follows the canonical lowercase UUID format.

---

## <span style="color:#56B6C2">Features</span>

### <span style="color:#98C379">1. Persistence</span>

Chunks are stored in filesystem files rather than existing only in RAM. Their contents can survive a program restart, provided the files are retained and the program knows how to locate them.

### <span style="color:#98C379">2. Memory vs Disk</span>

`byte[] data` represents data in memory.

`Files.write()` writes that data to a file, while the input stream loads the stored bytes back into memory.

### <span style="color:#98C379">3. Error Handling</span>

The `try-catch` blocks handle I/O failures, while the return values allow the caller to decide what to do next.

<span style="color:#E06C75">**Beware:** Catching `IOException` does not handle every error.</span> Invalid arguments or null values can still cause runtime exceptions.

### <span style="color:#98C379">4. Replication</span>

If the system replicates a chunk, a DataNode can store its own copy using `saveChunk()`. Another DataNode can retrieve its own copy using `readChunk()`.

These methods alone do not implement replication. The coordination and network-transfer code is responsible for that.

---

## <span style="color:#56B6C2">Learnings — Java Filesystem APIs</span>

### <span style="color:#98C379">java.nio.file.Path</span>

`Path` represents a file or directory path in the modern Java filesystem API.

It is the modern alternative to `java.io.File` for representing and manipulating paths.

### <span style="color:#98C379">java.nio.file.Files</span>

`Files` is a utility class that provides static methods to read, write, create, delete, copy and move files and directories.

It also provides advanced file attribute management and more detailed exception handling.

It works with `Path` objects and does not itself represent a file or directory path.

It was introduced in Java 7 as part of the NIO.2 API.

### <span style="color:#98C379">High-level Methods vs Streams</span>

Compared to `InputStream`, `OutputStream`, `Reader` and `Writer`, which provide more control over how and when data is read or written, `Files` provides high-level functions for the same work.

For example:

```java
String content =
    Files.readString(Path.of("data.txt"));

System.out.println(content);
```

Instead of manually reading characters and converting them into a string, we can directly read the whole file at once.

---

## <span style="color:#56B6C2">Limitations — Current Implementation</span>

| Limitation | Why it matters |
|---|---|
| Existing chunk IDs may overwrite files | Two saves with the same ID may replace the previous content. |
| Storage directory must exist | The directory must be initialized before saving chunks. |
| Entire valid chunk loaded into RAM | Chunk contents are stored in a byte array, although reads are now bounded. |
| No independent integrity verification | `ChunkStorage` itself does not verify whether the bytes read match the bytes originally written. |

---

---

## <span style="color:#C678DD">Extra Knowledge — Previous Implementation</span>

> The following notes belong to the older implementation that used `java.io.File` and related I/O classes.

### <span style="color:#98C379">java.io.File</span>

`java.io.File` represents an abstract file or directory path in Java.

It provides basic operations to create, delete, rename and manage files and directories.

It does not directly provide methods to read or write file contents. For these operations, classes such as `FileInputStream` and `FileOutputStream` are used.

It is part of the legacy Java I/O API and provides limited file attributes and error-handling capabilities.

### <span style="color:#98C379">File Object vs Physical File</span>

If the physical path has not been created on the disk, the `File` object does not represent an existing file or directory.

```java
dir.isFile();       // false
dir.isDirectory();  // false
```

The physical filesystem entry depends on the method used to create it:

- `dir.createNewFile()` creates a file.
- `dir.mkdirs()` creates a directory and missing parent directories.

If the path already exists on the disk, Java checks the underlying OS filesystem to determine what it is.

- **Directory:** After successfully running `dir.mkdirs()`, `dir.isDirectory()` returns `true`.
- **File:** If the path points to an existing file such as `nodeId/data.txt`, `dir.isFile()` returns `true`.

A trailing `/` alone does not make a path a directory.

---

## <span style="color:#C678DD">Previous saveChunk() Implementation</span>

```java
public boolean saveChunk(String chunkId, byte[] data) {
    File chunkFile = new File(storageDirectory + chunkId + ".chunk");

    try (FileOutputStream fos = new FileOutputStream(chunkFile)) {
        fos.write(data);
        System.out.println("Successfully stored chunk: " + chunkId + " (" + data.length + " bytes)");
        return true;
    } catch (IOException e) {
        System.err.println("Disk I/O Error while saving chunk " + chunkId + ": " + e.getMessage());
        return false;
    }
}
```

First, we create a `File` object using the file path.

Even if the physical file does not exist, the `chunkFile` object still represents its intended path.

Then we open the file using `new FileOutputStream(chunkFile)` to write bytes into it.

If the file does not exist, it creates a new one. If it already exists, the default non-append mode overwrites its contents.

Once the file is successfully opened, we write the byte data using `fos.write(data)`, print the success message and return `true`.

If an `IOException` occurs, we print the error message and return `false`.

---

## <span style="color:#C678DD">Previous Reading Implementation</span>

### <span style="color:#98C379">Files.readAllBytes()</span>

`Files.readAllBytes()` performs the following operations internally:

1. Opens the file.
2. Reads all its contents.
3. Stores the contents in a byte array.
4. Closes the file automatically.
5. Returns the byte array.

We could also have used `FileInputStream` for reading.

It accepts a `File` object and provides more control over reading data. However, we must manage its closure ourselves, either explicitly or using try-with-resources.

`Files.readAllBytes()` uses a `Path` object, automatically closes the file and requires less code.

### <span style="color:#98C379">toPath()</span>

The `toPath()` method converts a `File` object into a `Path` object.

```java
File file = new File("data.txt");

Path path = file.toPath();
```

This conversion is no longer required in our current implementation because we directly use `Path` objects.

---

## <span style="color:#C678DD">File vs Path vs Files</span>

Java provides two main filesystem APIs:

- Legacy I/O API — `java.io`
- Modern NIO.2 API — `java.nio.file`

| Class | Purpose |
|---|---|
| `File` | Represents a path and provides basic file management operations. |
| `Path` | Represents a path and provides advanced path manipulation operations. |
| `Files` | Performs file and directory operations using `Path` objects. |

### <span style="color:#98C379">Equivalent Filesystem Operations</span>

| Using `Files` | Using `File` / Legacy I/O | Equivalent? |
|---|---|---|
| `Files.createTempFile()` | `File.createTempFile()` | Yes |
| `Files.write()` | `FileOutputStream.write()` | Yes, with an additional class |
| `Files.isDirectory()` | `file.isDirectory()` | Partially |
| `LinkOption.NOFOLLOW_LINKS` | No direct equivalent | No |
| `Files.move()` | `file.renameTo()` | Partially |
| `StandardCopyOption.ATOMIC_MOVE` | No equivalent guarantee | No |
| `StandardCopyOption.REPLACE_EXISTING` | Platform-dependent behavior | No |
| `Files.deleteIfExists()` | `file.delete()` | Partially |

---

## <span style="color:#C678DD">Limitations of the Previous Implementation</span>

| Limitation | Why it matters |
|---|---|
| Existing chunk IDs overwrite files | Two saves with the same ID can replace the previous content. |
| No explicit directory creation during saving | `storageDirectory` must already exist, or writing will generally fail. |
| Entire chunk loaded into RAM | `readAllBytes()` can consume substantial memory for large chunks. |
| No integrity verification | The methods do not independently verify that the bytes read match the bytes originally written. |
| Concurrent writes | Multiple operations targeting the same chunk file may interfere with each other. |
| Path construction using raw strings | Less portable and maintainable than using `Path` APIs. |