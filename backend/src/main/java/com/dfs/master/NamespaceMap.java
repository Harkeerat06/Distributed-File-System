package com.dfs.master;

import com.dfs.shared.models.FileMetadata;
import java.io.IOException;
import com.dfs.shared.MetadataPaths;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class NamespaceMap {
    
    // A thread-safe map. Key = filename, Value = The File's Receipt
    private final ConcurrentHashMap<String, FileMetadata> map;

    private final MetadataStore store;

    public NamespaceMap() throws IOException {
        this.store = new MetadataStore(MetadataPaths.configuredPath());
        this.map = new ConcurrentHashMap<>(store.load());
    }

    // Serialize commits so concurrent uploads cannot overwrite each other's snapshots.
    // Network transfers are already complete when this method is called.
    public synchronized void put(String filename, FileMetadata metadata) throws IOException {
        Map<String, FileMetadata> snapshot = new HashMap<>(map);
        if (!filename.equals(metadata.getFilename())) throw new IOException("Metadata filename mismatch");
        snapshot.put(filename, metadata);
        Map<String, FileMetadata> prepared = store.prepare(snapshot.values());
        FileMetadata committed = prepared.get(filename);
        store.writeSnapshot(prepared.values());
        // Publish only after persistence succeeds. Phase 1 handles rollback on failure.
        map.put(filename, committed);
    }

    public FileMetadata get(String filename) {
        return map.get(filename);
    }

    public boolean contains(String filename) {
        return map.containsKey(filename);
    }

    public Collection<FileMetadata> getAllFiles() {
        return List.copyOf(map.values());
    }
}