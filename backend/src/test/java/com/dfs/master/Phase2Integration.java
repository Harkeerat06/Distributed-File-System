package com.dfs.master;

import com.dfs.shared.MetadataPaths;
import com.dfs.shared.models.ChunkInfo;
import com.dfs.shared.models.FileMetadata;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.File;
import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Standalone Java 17 tests. Run the main method after mvn test-compile dependency:copy-dependencies. */
public final class Phase2Integration {
    private static final int HTTP_PORT = 8080;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final int[] NODE_PORTS = {9001, 9002};
    private static final List<Process> PROCESSES = new ArrayList<>();
    private static int passed;

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("dfs-phase2-test-");
        try {
            metadataTests(Files.createDirectory(root.resolve("metadata-tests")));
            if (args.length == 0) clusterTests(Files.createDirectory(root.resolve("cluster")));
            else check(args.length == 1 && args[0].equals("--metadata-only"), "Unknown test argument");
            System.out.println("Passed " + passed + " test groups.");
        } finally {
            for (Process process : PROCESSES) stop(process);
            try (var paths = Files.walk(root)) {
                for (Path file : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(file);
            }
        }
    }

    private static void metadataTests(Path root) throws Exception {
        Path path = root.resolve("metadata.json");
        System.setProperty("dfs.metadata.path", path.toString());
        try {
            NamespaceMap namespace = new NamespaceMap();
            check(namespace.getAllFiles().isEmpty() && snapshot(path).isEmpty(), "Missing metadata not initialized");
            pass("fresh initialization persists []");

            String id = UUID.randomUUID().toString();
            FileMetadata file = new FileMetadata("healthy.bin", 1);
            ChunkInfo chunk = new ChunkInfo(id, 0);
            chunk.addNodeLocation("localhost:9001");
            chunk.addNodeLocation("LOCALHOST:09002");
            file.addChunk(chunk);
            namespace.put(file.getFilename(), file);
            // Builder mutations after commit cannot affect published values or disk.
            chunk.addNodeLocation("localhost:9003");
            file.addChunk(new ChunkInfo(UUID.randomUUID().toString(), 1));
            FileMetadata committed = namespace.get("healthy.bin");
            check(committed.getChunks().size() == 1 && committed.getChunks().get(0).getNodeLocations()
                    .equals(List.of("localhost:9001", "localhost:9002")), "Mutable or noncanonical commit");
            expectUnsupported(() -> committed.addChunk(chunk));
            expectUnsupported(() -> committed.getChunks().get(0).addNodeLocation("localhost:9003"));
            expectUnsupported(() -> namespace.getAllFiles().clear());
            pass("deep immutable committed metadata and canonical addresses");

            byte[] before = Files.readAllBytes(path);
            FileMetadata invalid = new FileMetadata("invalid.bin", 1);
            expectIo(() -> namespace.put("invalid.bin", invalid));
            check(Arrays.equals(before, Files.readAllBytes(path)) && namespace.get("invalid.bin") == null,
                    "Invalid candidate changed committed state");
            pass("invalid candidate rejected before commit");

            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    String name = "empty" + i;
                    futures.add(pool.submit(() -> { namespace.put(name, new FileMetadata(name, 0)); return null; }));
                }
                for (Future<?> future : futures) future.get(10, TimeUnit.SECONDS);
            } finally { pool.shutdownNow(); }
            check(snapshot(path).size() == 9 && new NamespaceMap().getAllFiles().size() == 9,
                    "Concurrent commit lost metadata");
            pass("serialized concurrent commits and valid restart");

            Files.writeString(root.resolve(MetadataPaths.temporaryPrefix(path) + "123.tmp"), "[");
            check(new NamespaceMap().getAllFiles().size() == 9, "Leftover temporary file was loaded");
            pass("leftover incomplete temporary snapshot ignored");

            JsonObject healthy = snapshot(path).get("healthy.bin");
            JsonObject empty = snapshot(path).get("empty0");
            JsonObject invalidShared = healthy.deepCopy();
            invalidShared.addProperty("filename", "invalid-shared");
            invalidShared.addProperty("fileSize", 0); // invalid record must not poison healthy chunk ID
            JsonObject duplicateAddress = healthy.deepCopy();
            duplicateAddress.addProperty("filename", "duplicate-address");
            JsonArray nodes = duplicateAddress.getAsJsonArray("chunks").get(0).getAsJsonObject().getAsJsonArray("nodeLocations");
            nodes.set(1, new com.google.gson.JsonPrimitive("LOCALHOST:09001"));
            JsonArray mixed = array(healthy, empty, invalidShared, duplicateAddress, new JsonObject());
            recover(path, mixed.toString().getBytes(StandardCharsets.UTF_8), Set.of("healthy.bin", "empty0"));
            pass("partial recovery, canonical duplicate replicas and invalid-record isolation");

            JsonObject sameChunk = healthy.deepCopy();
            sameChunk.addProperty("filename", "same-chunk");
            JsonObject duplicateEmpty = empty.deepCopy();
            JsonObject independent = new JsonObject();
            independent.addProperty("filename", "independent"); independent.addProperty("fileSize", 0);
            independent.add("chunks", new JsonArray());
            recover(path, array(sameChunk, empty, independent, healthy, duplicateEmpty).toString()
                    .getBytes(StandardCharsets.UTF_8), Set.of("independent"));
            pass("all independently valid duplicate filename/chunk-ID participants rejected");

            recover(path, "[{},null,42]".getBytes(StandardCharsets.UTF_8), Set.of());
            pass("all-invalid records archive and initialize empty namespace");

            for (String malformed : List.of("", "[", "null", "{}", "[] trailing", "[{},]", "[{'filename':'x'}]",
                    "[{\"filename\":\"bad\nname\",\"fileSize\":0,\"chunks\":[]}]")) {
                recover(path, malformed.getBytes(StandardCharsets.UTF_8), Set.of());
            }
            recover(path, new byte[]{(byte) 0xc3, 0x28}, Set.of());
            pass("malformed JSON, invalid root/trailing content and invalid UTF-8 archived byte-for-byte");

            byte[] persisted = Files.readAllBytes(path);
            Files.delete(path);
            Files.createDirectory(path);
            expectIo(() -> new MetadataStore(path).load());
            Files.delete(path);
            Files.write(path, persisted);
            expectIo(() -> new MetadataStore(path.resolve("child.json")).load());
            pass("nonregular or inaccessible-through-nondirectory metadata path refuses recovery");
        } finally { System.clearProperty("dfs.metadata.path"); }
    }

    private static JsonArray array(JsonObject... records) {
        JsonArray array = new JsonArray();
        for (JsonObject record : records) array.add(record);
        return array;
    }

    private static void recover(Path path, byte[] original, Set<String> expected) throws Exception {
        Set<Path> oldArchives = archives(path);
        Files.write(path, original);
        Map<String, FileMetadata> recovered = new MetadataStore(path).load();
        check(recovered.keySet().equals(expected), "Incorrect recovered namespace: " + recovered.keySet());
        Set<Path> newArchives = archives(path); newArchives.removeAll(oldArchives);
        check(newArchives.size() == 1 && Arrays.equals(Files.readAllBytes(newArchives.iterator().next()), original),
                "Original bytes not preserved in exactly one new archive");
        check(snapshot(path).keySet().equals(expected) && new MetadataStore(path).load().keySet().equals(expected),
                "Cleaned snapshot not recoverable");
        check(archives(path).size() == oldArchives.size() + 1, "Cleaned snapshot archived again");
    }

    private static Set<Path> archives(Path path) throws IOException {
        try (var files = Files.list(path.getParent())) {
            return files.filter(file -> file.getFileName().toString().startsWith(MetadataPaths.archivePrefix(path)))
                    .collect(Collectors.toSet());
        }
    }

    private static Map<String, JsonObject> snapshot(Path path) throws IOException {
        Map<String, JsonObject> result = new HashMap<>();
        for (var record : JsonParser.parseString(Files.readString(path)).getAsJsonArray()) {
            JsonObject file = record.getAsJsonObject(); result.put(file.get("filename").getAsString(), file);
        }
        return result;
    }

    private static void clusterTests(Path root) throws Exception {
        for (int port : new int[]{HTTP_PORT, 9000, NODE_PORTS[0], NODE_PORTS[1]}) checkFree(port);
        Path path = root.resolve("metadata.json");
        Path log = root.resolve("cluster.log");
        Process master = null, node1 = null, node2 = null;
        try {
            master = startMaster(root);
            check(snapshot(path).isEmpty() && status().getAsJsonArray("activeNodes").size() == 0, "Fresh master not empty");
            node1 = launch(root, "com.dfs.datanode.DataNode", "9001");
            node2 = launch(root, "com.dfs.datanode.DataNode", "9002");
            awaitNodes(2);
            byte[] multi = new byte[1048576 + 37]; new Random(123).nextBytes(multi);
            check(upload("multi.bin", multi) == 200 && upload("empty.bin", new byte[0]) == 200, "Upload failed");
            JsonArray chunks = snapshot(path).get("multi.bin").getAsJsonArray("chunks");
            check(chunks.size() == 2 && chunks.get(1).getAsJsonObject().get("sequenceNumber").getAsInt() == 1,
                    "Chunk order lost");
            check(download("multi.bin", multi) && download("empty.bin", new byte[0]), "Download differs");
            pass("real upload, multichunk ordering, empty file and byte-identical download");

            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                Future<Integer> a = pool.submit(() -> upload("a.bin", bytes("a")));
                Future<Integer> b = pool.submit(() -> upload("b.bin", bytes("b")));
                Future<Integer> c = pool.submit(() -> upload("same.bin", bytes("first")));
                Future<Integer> d = pool.submit(() -> upload("same.bin", bytes("second")));
                for (Future<Integer> result : List.of(a,b,c,d)) check(result.get(45, TimeUnit.SECONDS) == 200, "Concurrent upload failed");
            } finally { pool.shutdownNow(); }
            check(snapshot(path).keySet().equals(Set.of("multi.bin", "empty.bin", "a.bin", "b.bin", "same.bin")), "Lost concurrent file");
            byte[] winner = request("/download?filename=same.bin", null).body();
            check(Arrays.equals(winner, bytes("first")) || Arrays.equals(winner, bytes("second")), "Invalid same-name winner");
            pass("concurrent distinct and same-name uploads");

            byte[] before = Files.readAllBytes(path);
            Map<Path, String> prior = physicalChunks(root);
            Path volume = root.resolve("storage_sim/node_9002"), backup = root.resolve("volume-backup");
            Files.move(volume, backup); Files.writeString(volume, "not a directory");
            try {
                check(upload("multi.bin", bytes("failed replacement")) == 503, "Replication failure not rejected");
                check(Arrays.equals(before, Files.readAllBytes(path)), "Failed replication changed snapshot");
            } finally { Files.delete(volume); Files.move(backup, volume); }
            check(prior.equals(physicalChunks(root)) && download("multi.bin", multi), "Failed replication damaged old file");
            pass("replication failure preserves snapshot and rolls back only new chunks");

            Path old = root.resolve("saved-metadata.json");
            Files.move(path, old); Files.createDirectory(path);
            try {
                check(upload("multi.bin", bytes("failed persistence")) == 500, "Persistence failure not rejected");
                check(upload("new-failed.bin", bytes("failed persistence")) == 500, "New upload not rejected");
                check(prior.equals(physicalChunks(root)) && download("multi.bin", multi), "Persistence failure damaged old file");
                check(Arrays.equals(before, Files.readAllBytes(old)), "Last snapshot modified");
            } finally { Files.delete(path); Files.move(old, path); }
            pass("persistence failure rolls back replicas and preserves old metadata");

            stop(master); master = startMaster(root); awaitNodes(2);
            check(node1.isAlive() && node2.isAlive(), "DataNodes stopped with Master");
            check(download("multi.bin", multi) && download("same.bin", winner), "Master restart lost files");
            check(upload("multi.bin", bytes("new version")) == 200, "Replacement failed");
            check(upload("after-restart.bin", bytes("new file")) == 200, "New upload after restart failed");
            pass("Master-only restart, heartbeat reconnection and new uploads");

            stop(master); stop(node1); stop(node2);
            master = startMaster(root);
            check(status().getAsJsonArray("activeNodes").size() == 0 && snapshot(path).containsKey("multi.bin"), "Offline nodes prevented recovery");
            node1 = launch(root, "com.dfs.datanode.DataNode", "9001"); awaitNodes(1);
            check(download("multi.bin", bytes("new version")) && download("same.bin", winner), "Full restart or replica fallback failed");
            node2 = launch(root, "com.dfs.datanode.DataNode", "9002"); awaitNodes(2);
            pass("complete restart, unavailable-node startup and surviving replica fallback");

            stop(master); Map<Path, String> physicalBefore = physicalChunks(root);
            JsonArray damaged = JsonParser.parseString(Files.readString(path)).getAsJsonArray(); damaged.add(new JsonObject());
            byte[] original = bytes(damaged.toString()); Files.write(path, original);
            int oldArchives = archives(path).size();
            master = startMaster(root); awaitNodes(2);
            check(download("multi.bin", bytes("new version")) && physicalBefore.equals(physicalChunks(root)), "Recovery damaged healthy chunks");
            check(archives(path).size() == oldArchives + 1 && archives(path).stream().anyMatch(file -> {
                try { return Arrays.equals(Files.readAllBytes(file), original); } catch (IOException e) { return false; }
            }), "Corruption archive missing");
            stop(master); master = startMaster(root); awaitNodes(2);
            check(archives(path).size() == oldArchives + 1 && download("multi.bin", bytes("new version")), "Cleaned snapshot not recovered");
            pass("partial recovery preserves physical chunks and healthy files across restart");

            stop(master); stop(node1); stop(node2);
            Path unrelated = root.resolve("storage_sim/node_9001/notes.txt"); Files.writeString(unrelated, "keep");
            Process cancel = launch(root, "com.dfs.tools.DFSReset");
            try (var input = cancel.getOutputStream()) { input.write(bytes("no\n")); }
            check(cancel.waitFor(10, TimeUnit.SECONDS) && cancel.exitValue() == 0 && Files.exists(path), "Cancelled reset altered data");
            Process reset = launch(root, "com.dfs.tools.DFSReset");
            try (var input = reset.getOutputStream()) { input.write(bytes("RESET DFS\n")); }
            check(reset.waitFor(15, TimeUnit.SECONDS) && reset.exitValue() == 0, "Reset failed");
            check(!Files.exists(path) && physicalChunks(root).isEmpty() && archives(path).isEmpty() && Files.readString(unrelated).equals("keep"), "Reset removed wrong files");
            master = startMaster(root);
            check(snapshot(path).isEmpty(), "Reset did not initialize fresh namespace");
            pass("offline Java reset confirmation, preservation of unrelated files and fresh restart");
        } catch (Exception | AssertionError e) {
            if (Files.exists(log)) System.err.println(Files.readString(log));
            throw e;
        } finally { stop(master); stop(node1); stop(node2); }
    }

    private static Map<Path, String> physicalChunks(Path root) throws IOException {
        Map<Path, String> result = new HashMap<>();
        try (var files = Files.walk(root.resolve("storage_sim"))) {
            for (Path file : files.filter(p -> p.getFileName().toString().endsWith(".chunk") && Files.isRegularFile(p)).toList()) {
                result.put(root.relativize(file), Base64.getEncoder().encodeToString(Files.readAllBytes(file)));
            }
        }
        return result;
    }

    private static Process startMaster(Path root) throws Exception {
        Process master = launch(root, "com.dfs.master.MasterNode");
        await(() -> { try { return status() != null; } catch (Exception e) { return false; } }, "Master did not start");
        check(master.isAlive(), "Master exited");
        return master;
    }

    private static Process launch(Path root, String main, String... args) throws IOException {
        String cp = Arrays.stream(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator)))
                .map(p -> Path.of(p).toAbsolutePath().normalize().toString()).collect(Collectors.joining(File.pathSeparator));
        String java = Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString();
        List<String> command = new ArrayList<>(List.of(java, "-cp", cp, main)); command.addAll(Arrays.asList(args));
        Process process = new ProcessBuilder(command).directory(root.toFile()).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(root.resolve("cluster.log").toFile())).start();
        PROCESSES.add(process); return process;
    }

    private static void stop(Process process) throws InterruptedException {
        if (process == null || !process.isAlive()) return;
        process.destroy(); if (!process.waitFor(5, TimeUnit.SECONDS)) { process.destroyForcibly(); process.waitFor(); }
    }

    private static void checkFree(int port) throws IOException {
        try (Socket socket = new Socket()) {
            try { socket.connect(new InetSocketAddress("127.0.0.1", port), 300); }
            catch (ConnectException absent) { /* no listener */ }
            if (socket.isConnected()) throw new IOException("Test port already occupied: " + port);
        }
        try (ServerSocket server = new ServerSocket()) { server.setReuseAddress(true); server.bind(new InetSocketAddress(port)); }
    }

    private static HttpResponse<byte[]> request(String path, byte[] data) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + HTTP_PORT + path)).timeout(Duration.ofSeconds(40));
        return HTTP.send((data == null ? request.GET() : request.POST(HttpRequest.BodyPublishers.ofByteArray(data))).build(), HttpResponse.BodyHandlers.ofByteArray());
    }
    private static JsonObject status() throws Exception {
        var response = request("/status", null); check(response.statusCode() == 200, "Status failed");
        return JsonParser.parseString(new String(response.body(), StandardCharsets.UTF_8)).getAsJsonObject();
    }
    private static int upload(String name, byte[] data) throws Exception { return request("/upload?filename=" + name, data).statusCode(); }
    private static boolean download(String name, byte[] data) throws Exception {
        var response = request("/download?filename=" + name, null); return response.statusCode() == 200 && Arrays.equals(data, response.body());
    }
    private static byte[] bytes(String text) { return text.getBytes(StandardCharsets.UTF_8); }
    private static void awaitNodes(int count) throws Exception {
        await(() -> { try { return status().getAsJsonArray("activeNodes").size() == count; } catch (Exception e) { return false; } }, "DataNode registration failed");
    }
    private static void await(BooleanSupplier predicate, String error) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) { if (predicate.getAsBoolean()) return; Thread.sleep(150); }
        throw new AssertionError(error);
    }
    @FunctionalInterface private interface IoAction { void run() throws IOException; }
    private static void expectIo(IoAction action) throws IOException {
        try { action.run(); throw new AssertionError("Expected IOException"); } catch (IOException expected) { /* expected */ }
    }
    private static void expectUnsupported(Runnable action) {
        try { action.run(); throw new AssertionError("Expected immutable collection"); } catch (UnsupportedOperationException expected) { /* expected */ }
    }
    private static void check(boolean condition, String error) { if (!condition) throw new AssertionError(error); }
    private static void pass(String name) { passed++; System.out.println("PASS: " + name); }
}
