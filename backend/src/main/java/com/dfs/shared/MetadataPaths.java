package com.dfs.shared;

import java.nio.file.Path;

/** Names shared by snapshot persistence and the offline reset utility. */
public final class MetadataPaths {
    private MetadataPaths() {}

    public static Path configuredPath() {
        return Path.of(System.getProperty("dfs.metadata.path", "metadata.json")).toAbsolutePath().normalize();
    }

    public static String temporaryPrefix(Path path) {
        return "." + path.getFileName() + ".dfs-metadata-";
    }

    public static String archivePrefix(Path path) {
        String name = path.getFileName().toString();
        return (name.equals("metadata.json") ? "metadata" : name) + ".corrupted.";
    }
}
