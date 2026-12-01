package kv.state;

import java.io.IOException;
import java.util.Map;

import kv.cluster.ReplicationState;
import kv.protocol.ExecutionStatus;
import kv.protocol.Response;
import kv.storage.CheckpointCoordinator;
import kv.storage.StorageManager;

public class StateManager {
	private final KVSharedState state;

	public StateManager(KVSharedState state) throws IOException {
	    this.state = state;
	}

	public Response applyOperation(String[] tokens) throws InterruptedException, IOException {
	    String command = tokens[0];

	    if (command.equalsIgnoreCase("NO_OP")) {
	        return null;
	    }

	    if (command.equalsIgnoreCase("RESET")) {
	        return state.executeCommand(tokens);
	    }

	    String key = tokens[1];
	    if (!state.acquireLock(key, command)) {
	        return new Response(ExecutionStatus.ERR_NOT_FOUND, "There is no such key " + key);
	    }

	    try {
	        return state.executeCommand(tokens);
	    } finally {
	        state.releaseLock(key, command);
	    }
	}
	
	public Map<String, String> getStoreCopy() {
		return state.copyStore();
	}
	
	public void installSnapshot(Map<String, String> snapshotMap) {
		state.replaceState(snapshotMap);
	}
}
