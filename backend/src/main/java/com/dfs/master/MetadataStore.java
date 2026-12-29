package com.dfs.master;

import com.dfs.shared.MetadataPaths;
import com.dfs.shared.models.ChunkInfo;
import com.dfs.shared.models.FileMetadata;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;

import java.io.IOException;
import java.io.StringReader;
import java.io.Writer;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/** A full snapshot of committed metadata; never stores heartbeat or upload state. */
final class MetadataStore {
    private final Path path;
    private final Gson gson = new GsonBuilder().setStrictness(Strictness.STRICT)
            .setPrettyPrinting().create();

    MetadataStore(Path path) {
        this.path = path.toAbsolutePath().normalize();
    }

    Map<String, FileMetadata> load() throws IOException {
        BasicFileAttributes attributes;
        try {
            attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException e) {
            writeSnapshot(List.of());
            System.out.println("Metadata missing; initialized empty namespace: " + path);
            return Map.of();
        }
        if (!attributes.isRegularFile()) {
            throw new IOException("Metadata path is not a regular file: " + path);
        }
        // Read I/O failures must propagate; only parsing the captured bytes can be corruption.
        byte[] original = Files.readAllBytes(path);
        JsonArray records;
        try {
            String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(original)).toString();
            try (JsonReader reader = new JsonReader(new StringReader(json))) {
                reader.setStrictness(Strictness.STRICT);
                JsonElement root = gson.getAdapter(JsonElement.class).read(reader);
                if (root == null || !root.isJsonArray() || reader.peek() != JsonToken.END_DOCUMENT) {
                    throw new IOException("Expected exactly one JSON array");
                }
                records = root.getAsJsonArray();
            }
        } catch (IOException | RuntimeException e) {
            System.err.println("WARNING: structurally invalid metadata; record counts unknown; previous namespace cannot be recovered: " + e.getMessage());
            preserveOriginal(original);
            writeSnapshot(List.of());
            return Map.of();
        }

        Validation result = validate(records);
        System.out.printf("Metadata recovery: total=%d, recovered=%d, rejected=%d%n",
                records.size(), result.files.size(), result.errors.size());
        if (!result.errors.isEmpty()) {
            result.errors.forEach((index, reason) -> System.err.println("Rejected metadata record " + index + ": " + reason));
            preserveOriginal(original);
            writeSnapshot(result.files.values());
            System.err.println("WARNING: rejected files are inaccessible; physical chunks were not changed.");
        }
        return result.files;
    }

    /** Validate the entire candidate before any disk write; return immutable metadata values. */
    Map<String, FileMetadata> prepare(Collection<FileMetadata> files) throws IOException {
        Validation result = validate(gson.toJsonTree(new ArrayList<>(files)).getAsJsonArray());
        if (!result.errors.isEmpty()) {
            throw new IOException("Invalid candidate metadata: " + result.errors);
        }
        return result.files;
    }

    /** The successful atomic move is the persistence commit point. */
    void writeSnapshot(Collection<FileMetadata> files) throws IOException {
        Path directory = path.getParent();
        Files.createDirectories(directory);
        if (Files.exists(path, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Metadata path is not a regular file: " + path);
        }
        Path temporary = Files.createTempFile(directory, MetadataPaths.temporaryPrefix(path), ".tmp");
        try {
            try (Writer writer = Files.newBufferedWriter(temporary, StandardCharsets.UTF_8)) {
                gson.toJson(new ArrayList<>(files), writer);
            }
            force(temporary);
            Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            // Nothing after the commit point may cause the upload to roll back.
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException | RuntimeException e) {
                System.err.println("Could not remove temporary metadata: " + e.getMessage());
            }
        }
    }

    private void preserveOriginal(byte[] original) throws IOException {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Path archive = path.resolveSibling(MetadataPaths.archivePrefix(path) + timestamp + "-" + UUID.randomUUID() + ".json");
        Files.write(archive, original, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        force(archive);
        System.err.println("Preserved original metadata: " + archive);
    }

    private static void force(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private record Validation(Map<String, FileMetadata> files, Map<Integer, String> errors) {}

    private Validation validate(JsonArray records) {
        Map<Integer, FileMetadata> candidates = new LinkedHashMap<>();
        Map<Integer, String> errors = new LinkedHashMap<>();
        Map<String, List<Integer>> filenames = new HashMap<>();
        Map<String, List<Integer>> chunkIds = new HashMap<>();
        for (int i = 0; i < records.size(); i++) {
            try {
                // A record must pass independently before contributing any conflict keys.
                FileMetadata metadata = decodeRecord(records.get(i));
                candidates.put(i, metadata);
                filenames.computeIfAbsent(metadata.getFilename(), key -> new ArrayList<>()).add(i);
                for (ChunkInfo chunk : metadata.getChunks()) {
                    chunkIds.computeIfAbsent(chunk.getChunkId(), key -> new ArrayList<>()).add(i);
                }
            } catch (IOException | RuntimeException e) {
                errors.put(i, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
            }
        }
        // Mark every participant in each conflict; do not choose an arbitrary winner.
        markConflicts(filenames, "duplicate filename", errors);
        markConflicts(chunkIds, "duplicate chunk ID", errors);
        Map<String, FileMetadata> files = new LinkedHashMap<>();
        candidates.forEach((index, file) -> {
            if (!errors.containsKey(index)) files.put(file.getFilename(), file);
        });
        return new Validation(files, errors);
    }

    private static void markConflicts(Map<String, List<Integer>> keys, String reason, Map<Integer, String> errors) {
        keys.forEach((key, indices) -> {
            if (indices.size() > 1) {
                for (int index : indices) errors.merge(index, reason + ": " + key, (a, b) -> a + "; " + b);
            }
        });
    }

    private static FileMetadata decodeRecord(JsonElement element) throws IOException {
        JsonObject file = element.getAsJsonObject();
        String filename = string(file.get("filename"));
        if (filename.isEmpty()) throw new IOException("Empty filename");
        long size = integer(file.get("fileSize"));
        if (size < 0) throw new IOException("Negative file size");
        JsonArray chunks = file.getAsJsonArray("chunks");
        long expected = size / MasterApiServer.CHUNK_SIZE + (size % MasterApiServer.CHUNK_SIZE == 0 ? 0 : 1);
        if (chunks == null || chunks.size() != expected) throw new IOException("Incorrect chunk count for " + filename);
        String fileHash = checksum(file);
        FileMetadata metadata = new FileMetadata(filename, size, fileHash);
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < chunks.size(); i++) {
            JsonObject chunk = chunks.get(i).getAsJsonObject();
            String id = string(chunk.get("chunkId"));
            if (!UUID.fromString(id).toString().equals(id) || !ids.add(id)) {
                throw new IOException("Invalid or duplicate chunk ID: " + id);
            }
            if (integer(chunk.get("sequenceNumber")) != i) throw new IOException("Incorrect chunk ordering for " + filename);
            JsonArray locations = chunk.getAsJsonArray("nodeLocations");
            if (locations == null || locations.size() < MasterApiServer.MIN_WRITE_THRESHOLD
                    || locations.size() > MasterApiServer.REPLICATION_FACTOR) {
                throw new IOException("Invalid replica count for " + id);
            }
            String chunkHash = checksum(chunk);
            if ((fileHash == null) != (chunkHash == null)) {
                throw new IOException("Mixed legacy and checksummed metadata for " + filename);
            }
            ChunkInfo info = new ChunkInfo(id, i, chunkHash);
            Set<String> seen = new HashSet<>();
            for (JsonElement location : locations) {
                String node = canonicalAddress(string(location));
                if (!seen.add(node)) throw new IOException("Duplicate replica address: " + node);
                info.addNodeLocation(node);
            }
            metadata.addChunk(info);
        }
        return metadata.immutableCopy();
    }

    // Missing fields denote legacy metadata. Explicit null or malformed values are invalid.
    private static String checksum(JsonObject object) throws IOException {
        if (!object.has("sha256")) return null;
        String value = string(object.get("sha256"));
        if (!value.matches("[0-9a-f]{64}")) throw new IOException("Invalid SHA-256 checksum");
        return value;
    }

    private static String canonicalAddress(String node) throws IOException {
        String[] parts = node.split(":", -1);
        if (parts.length != 2 || !"localhost".equalsIgnoreCase(parts[0]) || !parts[1].matches("[0-9]+")) {
            throw new IOException("Invalid replica address: " + node);
        }
        int port = Integer.parseInt(parts[1]);
        if (port < 1 || port > 65535) throw new IOException("Invalid replica port: " + node);
        return "localhost:" + port;
    }

    private static String string(JsonElement value) throws IOException {
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
            throw new IOException("Missing or invalid string field");
        }
        return value.getAsString();
    }

    private static long integer(JsonElement value) throws IOException {
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()) {
            throw new IOException("Missing or invalid integer field");
        }
        return value.getAsBigDecimal().longValueExact();
    }
}
