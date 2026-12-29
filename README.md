# 🚀 Distributed File System (DFS) with Real-Time Dashboard

![Java](https://img.shields.io/badge/Java-ED8B00?style=for-the-badge&logo=java&logoColor=white)
![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?style=for-the-badge&logo=javascript&logoColor=black)
![HTML5](https://img.shields.io/badge/HTML5-E34F26?style=for-the-badge&logo=html5&logoColor=white)
![CSS3](https://img.shields.io/badge/CSS3-1572B6?style=for-the-badge&logo=css3&logoColor=white)

A custom-built, fault-tolerant Distributed File System engineered from scratch in Java. This project simulates the core mechanics of enterprise storage architectures (like HDFS or AWS S3), featuring custom TCP networking, real-time data replication, node health monitoring, and an interactive frontend dashboard.

## ✨ Key Features

* **Intelligent File Chunking:** Large files are automatically divided into smaller, manageable chunks (1MB) to optimize network bandwidth and memory footprint.
* **Fault Tolerance & Auto-Recovery:** Implements a replication factor of 3. If a physical node crashes or is disconnected, the Master Node instantly detects the failure and seamlessly reconstructs files using backup replicas.
* **Custom TCP Network Protocol:** Internal cluster communication bypasses heavy REST frameworks, utilizing raw TCP Sockets (`DataInputStream` / `DataOutputStream`) for ultra-low latency data streaming.
* **Concurrent Memory Safety:** Uses `ConcurrentHashMap` to manage the Master Node's state, allowing highly concurrent, thread-safe network requests without bottlenecking.
* **Real-Time Visual Dashboard:** A sleek, decoupled HTML/JS/CSS frontend that polls the cluster state to visualize live node health, file chunk distribution, and cluster topology.

## 🏗️ Architecture Overview

1. **Master Node (Control Plane):** The brain of the cluster. It provides an HTTP REST API to the frontend, manages the Namespace (knowing which chunks belong to which files), and monitors the health of the worker nodes.
2. **Data Nodes (Worker Plane):** Independent OS processes that act as dumb storage workers. They listen for raw TCP commands (STORE, READ, KILL) and use Java NIO to write file bytes directly to the physical disk.
3. **Frontend Dashboard:** A vanilla web application that provides a drag-and-drop interface and real-time visualization of the cluster's internal state.


## 🚀 Getting Started

Follow these steps to get the entire cluster running on your local machine.

### Prerequisites
* **Java Development Kit (JDK 11 or higher):** Ensure Java is installed and added to your system's PATH.
* **Visual Studio Code (Recommended):** With the "Extension Pack for Java" installed.
* **A Modern Web Browser:** Chrome, Edge, Safari, or Firefox.

### Step 1: Clone the Repository
```bash
git clone [https://github.com/Harkeerat9406/distributed-file-system-java.git](https://github.com/Harkeerat9406/distributed-file-system-java.git)
cd distributed-file-system-java
```

### Step 2: Boot up the Cluster
If you are using VS Code, a `.vscode/launch.json` file is already provided to make starting the cluster a 1-click process.

1. Open the project folder in VS Code.
2. Go to the **Run and Debug** sidebar (`Ctrl+Shift+D` or `Cmd+Shift+D`).
3. In the dropdown menu at the top, select **Run MasterNode** and hit the green Play button.
4. Once the Master Node says it is listening on port 8080, use the dropdown to run **DataNode (9001)** through **DataNode (9005)** one by one. 
5. You should now see 6 terminals running in VS Code, and the Master Node will log that it is receiving heartbeats.


### Step 3: Launch the Dashboard
Because the frontend is fully decoupled, you do not need a web server to run it.
1. Open your computer's native File Explorer/Finder.
2. Navigate to the `frontend` folder inside the project.
3. Double-click the `index.html` file to open it directly in your web browser.

---

## 🧪 Testing the Magic (Usage Guide)

Once the dashboard is open, try the following to test the architecture:

1. **Upload a File:** Drag and drop a PDF, image, or text file into the dashed upload zone. Watch as the dashboard maps out exactly which chunks were sent to which nodes.
2. **Test Fault Tolerance (The Chaos Monkey Test):**
   * Look at the chunk map for your uploaded file and note which node holds a piece of data.
   * Click the red **"Kill"** button next to that node on the left panel. The node will instantly self-destruct and turn gray.
   * Click **"Download"** on your file. 
   * **Result:** The file will still download flawlessly. The Master Node's logic automatically detects the dead node and routes the request to a surviving backup replica!


---

## 📂 Project Structure

```text
📦 distributed-file-system
 ┣ 📂 src
 ┃ ┣ 📂 com/dfs/master          # Control plane logic & HTTP API
 ┃ ┣ 📂 com/dfs/datanode        # Worker plane logic & Disk I/O
 ┃ ┗ 📂 com/dfs/shared/models   # Shared metadata blueprints
 ┣ 📂 frontend                  # Decoupled web dashboard
 ┃ ┣ 📜 index.html
 ┃ ┣ 📜 style.css
 ┃ ┗ 📜 script.js
 ┣ 📂 storage_sim               # Auto-generated simulated hard drives
 ┗ 📂 .vscode                   # VS Code cluster launch configurations
```

## Phase 2: Metadata persistence and offline maintenance

The Master persists committed file/chunk metadata to `metadata.json` in its working directory.
Use `-Ddfs.metadata.path=/absolute/path/metadata.json` before the main class to select another path.
Start each DataNode from its original working directory so that `storage_sim/node_<port>` continues to refer to its persistent chunks. After a Master restart, running DataNodes reconnect automatically; active-node information is rebuilt from new heartbeats.

If a snapshot is missing, the Master creates `[]`. A structurally invalid JSON document is archived byte-for-byte and replaced with `[]`. For a parseable array, independently invalid records and all participants in conflicts between otherwise valid records are rejected, the original bytes are archived, and healthy records are atomically persisted. An unreadable path or a failure to archive/persist the recovered snapshot prevents startup. Recovery never deletes or scans physical chunks. Orphan chunks, single-Master failure, full-snapshot rewriting, and hardware/power-loss durability remain known limitations. Temporary files are ignored during startup. Do not commit generated metadata or `storage_sim` data.

### Build and test (Java 17)

From `backend`, run `mvn clean test-compile dependency:copy-dependencies`. Gson 2.11.0 is used for strict JSON parsing.
From the project root, stop all DFS processes and run the Java Phase 2 test main:

- Windows (including Git Bash with Windows Java): `java -cp "backend/target/classes;backend/target/test-classes;backend/target/dependency/*" com.dfs.master.Phase2Integration`
- Linux/macOS: `java -cp "backend/target/classes:backend/target/test-classes:backend/target/dependency/*" com.dfs.master.Phase2Integration`

Append `--metadata-only` for the isolated metadata tests without starting network services. The Phase 1 regression suite is now Java: use the same classpath with `com.dfs.master.Phase1Integration`. None of the test runners is needed to run the DFS.

### Optional offline reset (Java only)

**This permanently removes DFS data. It is not normal startup recovery.** Stop the Master and every DataNode and keep them stopped. From the same working directory used by the Master and DataNodes, run the maintenance main with the correct classpath (make it absolute if starting outside the project root):

`java -cp backend/target/classes com.dfs.tools.DFSReset`

For a custom metadata path or storage location, use `java -Ddfs.metadata.path="/absolute/path/metadata.json" -cp /absolute/path/to/backend/target/classes com.dfs.tools.DFSReset "/absolute/path/to/storage_sim"`.
Run separately for each intended storage root if DataNodes were started in different directories. The command prints the configured paths and selected files, and only deletes after you type `RESET DFS`. It refuses detected DFS processes/occupied cluster ports and unsafe symlink or nonregular targets. Process/port checks are best-effort; the operator must ensure the cluster is fully stopped. Only the configured active snapshot, its matching temporary files and corruption archives, and UUID-named chunk files/temporary chunks in intended `node_<port>` folders are selected. Unrelated files and directories are preserved. Failures are reported and may require manual cleanup; reset is not transactional. Start the Master and DataNodes normally afterward; the Master creates an empty namespace.


## Phase 4: SHA-256 integrity verification

New uploads compute SHA-256 for every chunk and for the original file incrementally with Java's `MessageDigest`. Only the actual bytes of the current chunk are hashed, including a short final chunk. Empty files have the SHA-256 of zero bytes. Both kinds of digest are committed with the existing immutable metadata and survive Master restarts. No protocol or replication-policy changes are needed.

On download, the Master checks the expected chunk length and SHA-256 before emitting any bytes from that replica. A mismatch triggers fallback to another recorded replica; corrupt copies are not deleted or repaired. The Master also checks the incremental whole-file digest before emitting the final chunk. If retrieval or integrity verification fails before HTTP headers are sent, the download returns HTTP 500. A failure after headers have been sent closes the fixed-length response early, so a client must treat a truncated transfer as failed. For an empty file, the digest is checked before HTTP 200.

**Existing data:** a pre-Phase-4 record with no file or chunk checksums remains readable using the original length checks. It is not integrity-verified. The `X-DFS-Integrity` response header distinguishes `legacy-unverified` from `sha256-on-completion` (the latter indicates the verification policy, not a guarantee before the transfer completes). Reupload from a trusted original to establish a checksum for a legacy file; no automatic backfill from potentially corrupt replicas is performed. For checksummed records, all hashes must be present and lowercase 64-character hexadecimal strings; malformed or mixed checksums are handled through Phase 2's record recovery and archival. A record with every hash field removed is indistinguishable from legacy metadata. SHA-256 here detects accidental content corruption against trusted metadata, not malicious changes to data and metadata together. Storage ACKs retain their original meaning; there is no read-after-write verification or automatic repair.

Run the standalone Java tests after the normal build (stop all running DFS processes first):

- Windows: `java -cp "backend/target/classes;backend/target/test-classes;backend/target/dependency/*" com.dfs.master.Phase4Integration`
- Linux/macOS: `java -cp "backend/target/classes:backend/target/test-classes:backend/target/dependency/*" com.dfs.master.Phase4Integration`
