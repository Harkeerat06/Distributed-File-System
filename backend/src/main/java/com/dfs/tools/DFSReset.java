package com.dfs.tools;

import com.dfs.shared.MetadataPaths;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.regex.Pattern;

/** Explicit, offline-only maintenance command. Never called by DFS startup or the HTTP API. */
public final class DFSReset {
    private static final String UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
    private static final Pattern CHUNK = Pattern.compile(UUID + "(?:\\.chunk|-[0-9]+\\.tmp)");
    private static final Pattern NODE = Pattern.compile("node_[0-9]+");
    private DFSReset() {}

    public static void main(String[] args) {
        try {
            if (args.length > 1) throw new IOException("Usage: DFSReset [absolute-path-to-storage_sim]");
            Path metadata = MetadataPaths.configuredPath();
            Path storage = Path.of(args.length == 0 ? "storage_sim" : args[0]).toAbsolutePath().normalize();
            reset(metadata, storage, new BufferedReader(new InputStreamReader(System.in)));
        } catch (IOException | RuntimeException e) {
            System.err.println("Reset not completed: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void reset(Path metadata, Path storage, BufferedReader input) throws IOException {
        if (metadata.getFileName() == null || storage.getFileName() == null
                || !storage.getFileName().toString().equals("storage_sim")) {
            throw new IOException("Supply the configured metadata file and the intended storage_sim directory");
        }
        if (metadata.startsWith(storage)) throw new IOException("Metadata must be outside storage_sim for reset");
        requireSafeDirectory(metadata.getParent());
        requireSafeDirectory(storage);

        Set<Integer> ports = new TreeSet<>(List.of(8080, 9000));
        Set<Path> chunks = new LinkedHashSet<>();
        Set<Path> snapshots = new LinkedHashSet<>();
        collectFile(metadata, snapshots);
        if (attributes(metadata.getParent()) != null) {
            Pattern temp = Pattern.compile(Pattern.quote(MetadataPaths.temporaryPrefix(metadata)) + "[0-9]+\\.tmp");
            Pattern archive = Pattern.compile(Pattern.quote(MetadataPaths.archivePrefix(metadata))
                    + "[0-9]{8}-[0-9]{6}-" + UUID + "\\.json");
            try (DirectoryStream<Path> entries = Files.newDirectoryStream(metadata.getParent())) {
                for (Path file : entries) {
                    String name = file.getFileName().toString();
                    if (temp.matcher(name).matches() || archive.matcher(name).matches()) collectFile(file, snapshots);
                }
            }
        }
        if (attributes(storage) != null) {
            try (DirectoryStream<Path> nodes = Files.newDirectoryStream(storage)) {
                for (Path node : nodes) {
                    String name = node.getFileName().toString();
                    if (!NODE.matcher(name).matches()) continue;
                    int port;
                    try { port = Integer.parseInt(name.substring(5)); }
                    catch (NumberFormatException e) { continue; }
                    if (port < 1 || port > 65535 || !name.equals("node_" + port)) continue;
                    requireSafeDirectory(node);
                    ports.add(port);
                    try (DirectoryStream<Path> files = Files.newDirectoryStream(node)) {
                        for (Path file : files) {
                            if (CHUNK.matcher(file.getFileName().toString()).matches()) collectFile(file, chunks);
                        }
                    }
                }
            }
        }
        verifyStopped(ports);
        System.out.println("OFFLINE RESET: all Master and DataNode processes must be stopped and remain stopped.");
        System.out.println("Configured metadata: " + metadata);
        System.out.println("Configured chunk storage: " + storage);
        for (Path file : snapshots) System.out.println("DELETE " + file);
        for (Path file : chunks) System.out.println("DELETE " + file);
        System.out.println("Type RESET DFS to confirm permanent deletion, or anything else to cancel:");
        if (!"RESET DFS".equals(input.readLine())) {
            System.out.println("Cancelled; no files deleted.");
            return;
        }
        verifyStopped(ports);
        // Preflight every selected file before deleting any. Refuse symlinks and nonregular paths.
        Set<Path> targets = new LinkedHashSet<>(chunks);
        targets.addAll(snapshots);
        for (Path file : targets) {
            requireSafeDirectory(file.getParent());
            if (attributes(file) == null || !attributes(file).isRegularFile()) {
                throw new IOException("Selected file changed or is unsafe: " + file);
            }
        }
        List<String> failures = new ArrayList<>();
        for (Path file : targets) {
            try { Files.delete(file); }
            catch (IOException | RuntimeException e) { failures.add(file + ": " + e.getMessage()); }
        }
        if (!failures.isEmpty()) throw new IOException("Some deletions failed (reset may be partial): " + failures);
        System.out.println("Reset completed. Next Master startup initializes an empty namespace.");
    }

    private static BasicFileAttributes attributes(Path path) throws IOException {
        try { return Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS); }
        catch (NoSuchFileException e) { return null; }
    }

    /** Check every existing path component without following symbolic links. */
    private static void requireSafeDirectory(Path directory) throws IOException {
        Path current = directory.getRoot();
        for (Path component : directory) {
            current = current.resolve(component);
            BasicFileAttributes info = attributes(current);
            if (info == null) return;
            if (!info.isDirectory() || info.isSymbolicLink()) throw new IOException("Unsafe directory: " + current);
        }
    }

    private static void collectFile(Path path, Set<Path> targets) throws IOException {
        BasicFileAttributes info = attributes(path);
        if (info == null) return;
        if (!info.isRegularFile() || info.isSymbolicLink()) throw new IOException("Unsafe reset target: " + path);
        targets.add(path);
    }

    /** Process/port checks are a guard, not a replacement for the explicit offline requirement. */
    private static void verifyStopped(Set<Integer> ports) throws IOException {
        try (var processes = ProcessHandle.allProcesses()) {
            if (processes.filter(ProcessHandle::isAlive).anyMatch(process ->
                    Arrays.stream(process.info().arguments().orElse(new String[0])).anyMatch(arg ->
                            arg.equals("com.dfs.master.MasterNode") || arg.equals("com.dfs.datanode.DataNode")))) {
                throw new IOException("A DFS Java process is still running; stop all nodes first");
            }
        }
        for (int port : ports) {
            try (Socket probe = new Socket()) {
                try { probe.connect(new InetSocketAddress("127.0.0.1", port), 300); }
                catch (java.net.ConnectException absent) { continue; }
                throw new IOException("Port " + port + " is active; stop all DFS processes first");
            }
        }
    }
}
