package com.dfs.master;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class HealthMonitor implements Runnable {
    
    // Maps a Data Node's ID to the timestamp of its last heartbeat
    private final ConcurrentHashMap<String, Long> activeNodes;
    
    // If a node is silent for 15 seconds, consider it dead
    private final long TIMEOUT_THRESHOLD_MS = 15000; 

    public HealthMonitor() {
        this.activeNodes = new ConcurrentHashMap<>();
    }

    public void updateHeartbeat(String nodeId) {
        activeNodes.put(nodeId, System.currentTimeMillis());
    }

    /**
     * Returns a list of all currently active Data Nodes.
     * The File Splitter will use this to know where to send the file chunks.
     */
    public List<String> getActiveNodes() {
        // We return a brand new ArrayList containing the keys. 
        // This is a "Defensive Copy" to ensure thread safety.
        return new ArrayList<>(activeNodes.keySet());
    }

    @Override
    public void run() {
        while (true) {
            try {
                // Pause the thread for 5 seconds before checking again
                Thread.sleep(5000); 
                
                long currentTime = System.currentTimeMillis();
                
                // Sweep using the same observed timestamp for expiry and removal.
                for (Map.Entry<String, Long> entry : activeNodes.entrySet()) {
                    removeIfExpired(entry.getKey(), entry.getValue(), currentTime);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.out.println("Health Monitor shutting down...");
                break;
            }
        }
    }

    // Package-private so the stale-observation race can be tested deterministically.
    boolean removeIfExpired(String nodeId, long observedTimestamp, long currentTime) {
        if (currentTime - observedTimestamp > TIMEOUT_THRESHOLD_MS
                && activeNodes.remove(nodeId, observedTimestamp)) {
            System.out.println("CRITICAL: Data Node " + nodeId + " is unresponsive.");
            return true;
        }
        return false;
    }
}
