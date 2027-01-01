The chunkStorage file handles each chunk of the input file. Using the public constructor, for every nodeId
it creates a path for a folder which it will create using intializeStorage() function. 
```{java}
    // retrieves the path of curr working directory of the user. Can be different from the dir of .java file
    System.getProperty("user.dir)
```

```{txt}
1. If the physical path hasn't been created on your disk, the File object is neither a file nor a directory.
• dir.isFile() will return false.
• dir.isDirectory() will return false.
• It only becomes one or the other based on the method you call next to create it (dir.createNewFile() makes it a file, whereas dir.mkdirs() makes it a directory).

2. If the path exists on your hard drive, Java looks at the OS filesystem to see what it is:
• It's a Directory: Since your path ends with a trailing slash (/), once you run dir.mkdirs(), the operating system creates a folder. From that point on, dir.isDirectory() will return true.
• It's a File: If the path pointed to something like .../nodeId/data.txt, and that file existed, dir.isFile() would return true.
```
---


`public boolean saveChunk(String chunkId, byte[] data)`
This functions saves the chunk to the physical storage by writing raw bytes to the chunk file.
We use byte[] array which contains the raw bytes like [62, 65, 66] (ASCII) instead of string. It is because the file can be a video or anything, using string can corrupt the data. So we preserve the actual content using byte[] array.

If the file does not exist, the `chunkFile` object still points to the 

```{java}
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
First we create `new File()` object using the file path so that we get access to it.
Then we open the file using `new FileOutputStream(File() object)` for writing bytes onto it. If file does not exists, it creates a new one.
Once the file is successfully open, we write byte data onto it and print the successful message and `return true`. 

If any IOexception occurs, we print the the error message and return false'
**BEWARE: It does not handle every error, like InvalidArgument or null value can cause runtime errors**


## Features
**1. Persistence**
The chunks are stored in filesystem files rather than existing only in RAM. Their contents can survive a program restart, provided the files are retained and the program knows how to locate them.

**2. Memory versus disk**
byte[] data represents data in memory. FileOutputStream writes that data to a file. Files.readAllBytes() loads the file's bytes back into memory.

**3. Error handling**
The try-catch blocks handle I/O failures, while the return values let the caller decide what to do next.

**4. Replication**
If your system replicates a chunk, a node can store its own copy using saveChunk(). Another node can retrieve its copy using readChunk(). These methods alone do not implement replication; your coordination and network-transfer code must do that.


## Limitations

| Limitation | Why it matters |
|---|---|
| Existing chunk IDs overwrite files | Two saves with the same ID can replace the previous content. |
| No explicit directory creation here | storageDirectory must already exist, or writing will generally fail. |
| Entire chunk loaded into RAM | readAllBytes() can consume substantial memory for large chunks. |
| No integrity verification | The methods don't independently verify that the bytes read match the bytes originally written. |
| Concurrent writes | Multiple operations targeting the same chunk file may interfere with each other. |
| Path construction using raw strings | It is less portable and maintainable than using Path APIs. |

---

.toPath() converts file object into Path object.
For working with files, java provides 2 API:
1) File - older java.io version
2) Path - new java.nio version


Files is a utility class from java.nio.file
It:
1. Opens the file internally.
2. Reads all its contents.
3. Stores the contents in a byte array.
4. Closes the file automatically.
5. Returns the byte array.

We could have also used FileInputStream for reading. It uses 'File' object and provides more control over
reading data. But we must close the file manually.
'Files' uses 'Path' object and automatically closes the file and also requires less code.

---

### Learnings:

`java.io.File` represents an abstract file or directory path in Java. It provides basic operations to create, delete, rename, and manage files and directories. It does not directly provide methods to read or write file contents. For these operations, classes such as `FileInputStream` and `FileOutputStream` are used. It is part of the legacy Java I/O API and provides limited file attributes and error-handling capabilities.

`java.nio.file.Files` is a utility class that provides static methods to read, write, create, delete, copy, and move files and directories. It also provides advanced file attribute management and more detailed exception handling. It works with `Path` objects and does not itself represent a file or directory path. It was introduced in Java 7 as part of the NIO.2 API.

`java.nio.file.Path` represents a file or directory path in the modern Java file system API. It is the modern alternative to `java.io.File` for representing and manipulating paths.

In short:
- `File` represents a path and provides basic file management operations.
- `Path` represents a path and provides advanced path manipulation operations.
- `Files` performs file and directory operations using `Path` objects.
Compared to InputStream, OutputStream, Reader, Writer classes which provide more control over how and when data is to be read, `nio.file.Files` provides
high level functions for the same work.
Eg- 
```java
String content =
    Files.readString(Path.of("data.txt"));

System.out.println(content);
```
Instead of reading one character at a time and converting it into a string, we can directly read the whole file at once.




// Updated Notes(only additional part)

We first create an array of ReentrantReadWriteLock of size `LOCK_COUNT` initialized to 64.
In the constructor create storage directory path for current DataNode's ChunkStorage object.

We dont use **"fair"** lock acquiring because even for unfair distribution, java tries to prevent allocation of read lock to the read
requests which come after the Write request.

### initializeStorage()
Files.createDirectories throws error only when a normal file exists at that path or permissions are not there to create directory.
It even creates missing parent directories.

## Saving the chunk

### saveChunk(chunkId, byte data[])
first it checks if chunkId is valid or not.

Then it requests the lock for the `chunkLocks` array for the current chunkId. Since we are saving the chunk, so for the lock we acquire,
we access the writeLock because ReentrantReadWriteLock provides shared lock for reading and exclusive lock for writing.

Then we try acquiring the lock. Once acquired, we call the `saveLocked()` function for saving data without worrying about the lock and
return true or false based on status of successfully saving the chunk.

In the finally block we release the writeLock

### saveLocked(chunkId, byte data[])

We create a Path object pointing the path of the chunk. 
```java
Path chunkFile = Path.of(storageDirectory, chunkId + ".chunk");
```
We use `,` instead of `+` 1 for separating different components like directory and file name here.
if we used `+` instead of `,` then chunkFile would look like `9001ChunkId.chunk` instead of `9001/ChunkId.chunk`
But here we already concat "/" at the end of storageDirectory so even using **"+"** causes no error.

Then we Create temporary file and then write data to it all at once.
Then we check if chunkFile points to a directory without following the link, if the chunkFile is a symbolic link to somewhere else.
If it is a link then it returns false and we replace the link instead.

If chunkFile is a file then we move temporary file at place of chunkFile as a single Atomic operation and replace the existing chunk
if it exists but it is impossible for it to happen because we use UUID.

In finally, we delete the temporary file if it exists.

| Using `Files`                         | Using `File`                | Equivalent?                   |
| ------------------------------------- | --------------------------- | ----------------------------- |
| `Files.createTempFile()`              | `File.createTempFile()`     | Yes                           |
| `Files.write()`                       | `FileOutputStream.write()`  | Yes, with an additional class |
| `Files.isDirectory()`                 | `file.isDirectory()`        | Partially                     |
| `LinkOption.NOFOLLOW_LINKS`           | No equivalent               | No                            |
| `Files.move()`                        | `file.renameTo()`           | Partially                     |
| `StandardCopyOption.ATOMIC_MOVE`      | No equivalent guarantee     | No                            |
| `StandardCopyOption.REPLACE_EXISTING` | Platform-dependent behavior | No                            |
| `Files.deleteIfExists()`              | `file.delete()`             | Partially                     |


### deleteChunk(chunkId)
We access a writeLock from the locks array for the current chunkId. Write lock because we dont want incomplete deletes.
Then we acquire the lock and delete the file if it exists after checking if the chunkFile points to a directory.
In `finally{}`, we release the lock.

### isValidChunkId(String chunkId)

We valid if the current chunkId is not null preventing NullPointerExceptions.
Then we convert the `chunkId` string into a UUID object. 
`UUID.fromString(chunkId)` either returns UUID object made using string chunkId or throws IllegalArgumentException even if there
is any uppercase letter.
This is not enough for checking valid UUID because the prev function converts even some invalid formats into a UUID object.
For example - `1-1-1-1-1` becomes `00000001-0001-0001-0001-000000000001` even though it is non valid. So we also compare it with
original chunkId using equals() and return true or false accordingly.


## Reading chunk

### readChunk(chunkId)
The function only acquires read lock and then calls a separate `readLocked()` function for performing actual read.
This function does same work as `writeChunk()`

### readLocked(chunkId)

We construct path of the chunk and then check if chunks exists or not.
We bound the chunk reads to their size, because we set chunks to be of size 1MB(hardcoded here).

We read 1MB data and check its length being 0 or greater than 1 MB.
We write `input.readNBytes(1024*1024 + 1)` because +1 allows us to read 1 bit more than 1MB, which helps us determine whether the 
chunk size exceeds the expected size of chunk. 
`readNBytes(int len)` reads only the specified length or less if actual length is smaller.

If the data is valid then we simply return the data.
