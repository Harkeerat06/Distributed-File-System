package com.dfs.master;

import java.io.IOException;

public class InsufficientDataNodesException extends IOException {
    public InsufficientDataNodesException(String message) {
        super(message);
    }
}
