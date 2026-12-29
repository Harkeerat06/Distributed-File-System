package com.dfs.master;

import com.google.gson.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Real Java DFS processes with isolated storage. Stop the regular cluster before running. */
public final class Phase4Integration {
    private static final int HTTP_PORT = 8080;
    private static final int CHUNK = 1024 * 1024;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final List<Process> processes = new ArrayList<>();
    private static Path root;
    private static int passed;

    public static void main(String[] args) throws Exception {
        for (int port : new int[]{HTTP_PORT, 9000, 9001, 9002}) {
            try (ServerSocket s = new ServerSocket()) {
                s.setReuseAddress(true);
                s.bind(new InetSocketAddress(port));
            }
        }
        root = Files.createTempDirectory("dfs-phase4-");
        try {
            Process master = launch("com.dfs.master.MasterNode");
            launch("com.dfs.datanode.DataNode", "9001");
            launch("com.dfs.datanode.DataNode", "9002");
            awaitNodes();

            byte[] data = new byte[2 * CHUNK + 37];
            new Random(42).nextBytes(data);
            byte[] abc = {97, 98, 99};
            byte[] empty = {};
            upload("multi", data);
            upload("abc", abc);
            upload("empty", empty);
            assertHashes(record("multi"), data);
            assertHashes(record("abc"), abc);
            assertHashes(record("empty"), empty);
            check(record("abc").get("sha256").getAsString().equals(
                    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
                    "SHA-256 known vector mismatch");
            verifyDownload("multi", data, "sha256-on-completion");
            verifyDownload("abc", abc, "sha256-on-completion");
            verifyDownload("empty", empty, "sha256-on-completion");
            pass("chunk and file digests, known vectors, partial final chunk and empty file");

            JsonObject first = record("multi").getAsJsonArray("chunks").get(0).getAsJsonObject();
            Path firstReplica = replicaPath(first, 0);
            byte[] original = Files.readAllBytes(firstReplica);
            byte[] corrupt = original.clone(); corrupt[0] ^= 1;
            Files.write(firstReplica, corrupt);
            verifyDownload("multi", data, "sha256-on-completion");
            check(Arrays.equals(corrupt, Files.readAllBytes(firstReplica)), "Unexpected replica repair or deletion");
            pass("same-length corruption rejected; healthy alternative replica used without repair");

            Path secondReplica = replicaPath(first, 1);
            Files.write(secondReplica, corrupt);
            check(download("multi").statusCode() == 500, "All first-chunk replicas corrupt: expected HTTP 500");
            Files.write(firstReplica, original); Files.write(secondReplica, original);
            pass("all first-chunk replicas corrupt: no file response");

            JsonObject last = record("multi").getAsJsonArray("chunks").get(2).getAsJsonObject();
            byte[] tail = Files.readAllBytes(replicaPath(last, 0));
            byte[] badTail = tail.clone(); badTail[tail.length - 1] ^= 1;
            for (int i = 0; i < 2; i++) Files.write(replicaPath(last, i), badTail);
            verifyTruncated("multi", data, 2 * CHUNK);
            for (int i = 0; i < 2; i++) Files.write(replicaPath(last, i), tail);
            pass("all final-chunk replicas corrupt: only verified prefix sent; transfer incomplete");

            stop(master);
            master = launch("com.dfs.master.MasterNode"); awaitNodes();
            assertHashes(record("multi"), data);
            verifyDownload("multi", data, "sha256-on-completion");
            pass("persisted hashes and verified download after Master restart");

            // Alter the expected file hash only: all individual chunks still verify.
            stop(master);
            JsonArray clean = snapshot();
            JsonArray changed = clean.deepCopy();
            for (String name : List.of("multi", "abc", "empty")) find(changed, name).addProperty("sha256", "0".repeat(64));
            save(changed);
            master = launch("com.dfs.master.MasterNode"); awaitNodes();
            verifyTruncated("multi", data, 2 * CHUNK);
            check(download("abc").statusCode() == 500 && download("empty").statusCode() == 500,
                    "Single-chunk or empty file checksum mismatch returned success");
            pass("whole-file mismatch prevents completion even when all chunk hashes match");

            // A valid-looking reordered record with matching per-chunk hashes must also fail.
            stop(master);
            changed = clean.deepCopy();
            JsonArray ordered = find(changed, "multi").getAsJsonArray("chunks");
            JsonObject a = ordered.get(0).getAsJsonObject(), b = ordered.get(1).getAsJsonObject();
            a.addProperty("sequenceNumber", 1); b.addProperty("sequenceNumber", 0);
            ordered.set(0, b); ordered.set(1, a);
            save(changed);
            master = launch("com.dfs.master.MasterNode"); awaitNodes();
            byte[] reordered = data.clone();
            System.arraycopy(data, CHUNK, reordered, 0, CHUNK);
            System.arraycopy(data, 0, reordered, CHUNK, CHUNK);
            verifyTruncated("multi", reordered, 2 * CHUNK);
            pass("whole-file digest detects reordered equal-length chunks");

            // Malformed and partial checksums must not silently become legacy records.
            stop(master);
            changed = clean.deepCopy();
            find(changed, "abc").addProperty("sha256", "invalid");
            find(changed, "multi").getAsJsonArray("chunks").get(1).getAsJsonObject().remove("sha256");
            find(changed, "empty").add("sha256", JsonNull.INSTANCE);
            byte[] invalidSnapshot = changed.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            Files.write(root.resolve("metadata.json"), invalidSnapshot);
            Map<Path, String> physicalBefore = physicalChunks();
            master = launch("com.dfs.master.MasterNode"); awaitNodes();
            check(snapshot().isEmpty(), "Invalid checksum records recovered as healthy");
            try (var files = Files.list(root)) {
                check(files.filter(p -> p.getFileName().toString().contains("corrupt"))
                        .anyMatch(p -> { try { return Arrays.equals(Files.readAllBytes(p), invalidSnapshot); }
                            catch (IOException e) { return false; } }), "Original corrupt snapshot not archived");
            }
            check(physicalChunks().equals(physicalBefore), "Metadata recovery modified physical chunks");
            pass("invalid, null and incomplete hashes rejected and archived without deleting chunks");

            // Preserve a genuine pre-Phase-4 record; also verify a healthy record survives recovery.
            stop(master);
            changed = clean.deepCopy();
            JsonObject legacy = find(changed, "abc"); legacy.remove("sha256");
            for (JsonElement chunk : legacy.getAsJsonArray("chunks")) chunk.getAsJsonObject().remove("sha256");
            find(changed, "empty").addProperty("sha256", 123);
            save(changed);
            master = launch("com.dfs.master.MasterNode"); awaitNodes();
            verifyDownload("abc", abc, "legacy-unverified");
            verifyDownload("multi", data, "sha256-on-completion");
            check(record("empty") == null, "Invalid numeric hash accepted");
            upload("new", abc);
            check(!record("abc").has("sha256"), "Legacy data silently assigned a checksum");
            verifyDownload("abc", abc, "legacy-unverified");
            upload("abc", abc);
            assertHashes(record("abc"), abc);
            verifyDownload("abc", abc, "sha256-on-completion");
            pass("mixed legacy/new namespace, partial recovery and legacy reupload upgrade");
            System.out.println("Passed " + passed + " Phase 4 test groups.");
        } catch (Exception | AssertionError e) {
            Path log = root.resolve("cluster.log");
            if (Files.exists(log)) System.err.println(Files.readString(log));
            throw e;
        } finally {
            for (Process p : processes) stop(p);
            try (var paths = Files.walk(root)) {
                for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
            }
        }
    }

    private static String hash(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }
    private static void assertHashes(JsonObject file, byte[] data) throws Exception {
        check(file.get("sha256").getAsString().equals(hash(data)), "Wrong file digest");
        JsonArray chunks = file.getAsJsonArray("chunks");
        check(chunks.size() == (data.length + CHUNK - 1) / CHUNK, "Wrong chunk count");
        for (int i = 0; i < chunks.size(); i++) {
            byte[] expected = Arrays.copyOfRange(data, i * CHUNK, Math.min(data.length, (i + 1) * CHUNK));
            check(chunks.get(i).getAsJsonObject().get("sha256").getAsString().equals(hash(expected)), "Wrong chunk digest " + i);
        }
    }
    private static void verifyDownload(String name, byte[] data, String policy) throws Exception {
        var response = download(name);
        check(response.statusCode() == 200 && Arrays.equals(response.body(), data), "Download mismatch: " + name);
        check(response.headers().firstValue("X-DFS-Integrity").orElse("").equals(policy), "Wrong integrity policy");
    }
    private static void verifyTruncated(String name, byte[] expected, int prefixLength) throws Exception {
        var response = HTTP.send(request("/download?filename=" + name).GET().build(), HttpResponse.BodyHandlers.ofInputStream());
        check(response.statusCode() == 200, "Expected initial response headers");
        check(response.headers().firstValueAsLong("Content-Length").orElse(-1) == expected.length, "Wrong advertised length");
        try (InputStream in = response.body()) {
            byte[] prefix = in.readNBytes(prefixLength);
            check(Arrays.equals(prefix, Arrays.copyOf(expected, prefixLength)), "Wrong verified prefix");
            boolean truncated = false;
            try { in.read(); } catch (IOException e) { truncated = true; }
            check(truncated, "Expected truncated response, not final-chunk bytes or normal EOF");
        }
    }
    private static Map<Path, String> physicalChunks() throws Exception {
        Map<Path, String> result = new HashMap<>();
        try (var files = Files.walk(root.resolve("storage_sim"))) {
            for (Path p : files.filter(p -> p.toString().endsWith(".chunk")).toList()) result.put(p, hash(Files.readAllBytes(p)));
        }
        return result;
    }
    private static Process launch(String main, String... args) throws IOException {
        String cp = Arrays.stream(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator)))
                .map(p -> Path.of(p).toAbsolutePath().toString()).collect(Collectors.joining(File.pathSeparator));
        String java = Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString();
        List<String> cmd = new ArrayList<>(List.of(java, "-Xmx32m", "-cp", cp, main));
        cmd.addAll(Arrays.asList(args));
        Process p = new ProcessBuilder(cmd).directory(root.toFile()).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(root.resolve("cluster.log").toFile())).start();
        processes.add(p);
        return p;
    }
    private static void stop(Process p) throws InterruptedException {
        if (p.isAlive()) { p.destroy(); if (!p.waitFor(5, TimeUnit.SECONDS)) { p.destroyForcibly(); p.waitFor(); } }
    }
    private static HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + HTTP_PORT + path)).timeout(Duration.ofSeconds(60));
    }
    private static HttpResponse<byte[]> download(String name) throws Exception {
        return HTTP.send(request("/download?filename=" + name).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
    }
    private static void upload(String name, byte[] data) throws Exception {
        var response = HTTP.send(request("/upload?filename=" + name).POST(HttpRequest.BodyPublishers.ofByteArray(data)).build(), HttpResponse.BodyHandlers.ofString());
        check(response.statusCode() == 200, "Upload failed: " + name);
    }
    private static JsonArray snapshot() throws IOException {
        return JsonParser.parseString(Files.readString(root.resolve("metadata.json"))).getAsJsonArray();
    }
    private static void save(JsonArray array) throws IOException { Files.writeString(root.resolve("metadata.json"), array.toString()); }
    private static JsonObject find(JsonArray array, String name) {
        for (JsonElement element : array) {
            JsonObject file = element.getAsJsonObject();
            if (file.get("filename").getAsString().equals(name)) return file;
        }
        return null;
    }
    private static JsonObject record(String name) throws IOException { return find(snapshot(), name); }
    private static Path replicaPath(JsonObject chunk, int index) {
        String port = chunk.getAsJsonArray("nodeLocations").get(index).getAsString().split(":")[1];
        return root.resolve("storage_sim/node_" + port + "/" + chunk.get("chunkId").getAsString() + ".chunk");
    }
    private static void awaitNodes() throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < end) {
            try {
                var response = HTTP.send(request("/status").GET().build(), HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200 && JsonParser.parseString(response.body()).getAsJsonObject()
                        .getAsJsonArray("activeNodes").size() == 2) return;
            } catch (IOException | RuntimeException ignored) {}
            Thread.sleep(100);
        }
        throw new AssertionError("Nodes did not register");
    }
    private static void check(boolean condition, String message) { if (!condition) throw new AssertionError(message); }
    private static void pass(String message) { passed++; System.out.println("PASS: " + message); }
}
