package kv.cluster;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import kv.protocol.ExecutionStatus;
import kv.protocol.Response;
import kv.state.StateManager;
import kv.storage.CheckpointCoordinator;
import kv.storage.Snapshot;
import kv.storage.StorageManager;

/**
 * 
 */
public class OperationProcessor {
	private final ReplicationState repState;
	private final StorageManager storage;
	private final StateManager state;
	private final CheckpointCoordinator checkpoint;


	public OperationProcessor(ReplicationState repState, StorageManager storage, StateManager state, CheckpointCoordinator checkpoint) {
		this.repState = repState;
		this.storage = storage;
		this.state = state;
	    this.checkpoint = checkpoint;    
	}

	public synchronized Long persistOperation(long term, String[] tokens) throws IOException {
	    long logIndex = repState.getLogEnd() + 1;

	    try {
	    	storage.appendOperation(logIndex, term, tokens);
	    	
	    } catch (IOException e) {
	    	System.err.println("Fatal persistence failure during WAL append. Terminating node.");
	    	e.printStackTrace();
	    	System.exit(1);
	    }

	    repState.incrementLogEnd();
	    
	    try {
	        storage.saveRepState(repState.getRepState());
	    } catch (IOException e) {
	        try {
	            storage.saveRepState(repState.getRepState());
	        } catch (IOException retryFailure) {
	            System.err.println("FATAL: Could not persist replication metadata.");
	            retryFailure.printStackTrace();
	            System.exit(1);
	        }
	    }

	    return logIndex;
	}
	
	public synchronized List<Response> applyCommittedThrough()
	        throws Exception {

	    List<Response> responses = new ArrayList<>();
	    List<String[]> log = new ArrayList<>();
	    
	    try {
	    	log = storage.loadLog();
	    } catch (IOException e) {
        	System.err.println("Fatal persistence failure while loading committed WAL entries. Terminating node.");
            e.printStackTrace();
            System.exit(1);
        }
	    
	    Long lastApplied = repState.getLastApplied();
	    Long commitIndex = repState.getCommitIndex();

	    for (String[] operation : log) {

	        Long index = Long.parseLong(operation[0]);

	        if (index > lastApplied && index <= commitIndex) {
	            responses.add(
	                applyCommittedOperation(
	                    Arrays.copyOfRange(operation, 2, operation.length)
	                )
	            );
	        }
	    }

	    return responses;
	}

	private Response applyCommittedOperation(String[] tokens) 
	        throws Exception {

	    boolean isReset = tokens[0].equalsIgnoreCase("RESET");

	    if (!isReset && !validateInput(tokens)) {
	        return new Response(ExecutionStatus.INVALID_COMMAND);
	    }

	    Response response;
	    try (var scope = checkpoint.operationScope(isReset)) {
	        if (isReset) {
	            checkpoint.resetMutationCount();
	        }

	        response = state.applyOperation(tokens);
	        checkpoint.incrementMutationCount();
	        repState.incrementLastApplied();
	        
	        try {
	        	storage.saveRepState(repState.getRepState());
	        	
	        } catch (IOException e) {
	        	System.err.println("Fatal persistence failure after applying committed operation. Terminating node.");
	            e.printStackTrace();
	            System.exit(1);
	        }
		    
	    }

	    return response;
	}

	public Response executeRead(String[] tokens) throws Exception {
	    if (!validateInput(tokens)) {
	        return new Response(ExecutionStatus.INVALID_COMMAND);
	    }

	    try (var scope = checkpoint.operationScope(false)) {
	        return state.applyOperation(tokens);
	    }
	}

	public boolean validateInput(String[] input) {
		if (input == null || input.length == 0) {
			return false;
		}

		if (input[0].equalsIgnoreCase("delete") || input[0].equalsIgnoreCase("get")) {
			return input.length == 2;
		} else if (input[0].equalsIgnoreCase("put")) {
			return input.length == 3;
		} else if (input[0].equalsIgnoreCase("reset") || input[0].equalsIgnoreCase("no_op")) {
			return input.length == 1;
		}

		return false;
	}
	
	public String[] prepareSnapshotTransfer() throws IOException {
		String[] transferSnapshot = new String[3];
		Snapshot snapshot = storage.loadSnapshot();

		transferSnapshot[0] = "" + snapshot.getCheckNum();
		transferSnapshot[1] = "" + snapshot.getTerm();
		transferSnapshot[2] = storage.serialiseSnapshot(snapshot.getSnapshot());
		
		return transferSnapshot;
		
	}
	
	public Long[] retrieveBoundaryIndexAndTerm() throws IOException {
		Long[] boundaries = new Long[2];
		
		boundaries[0] = storage.getSnapshotBoundary();
		boundaries[1] = storage.getSnapshotTerm();
		
		return boundaries;
	}
	
	public void installSnapshotCatchUp(String serialisedSnapshot, long boundaryIndex, long boundaryTerm) {
		Map<String, String> snapshot = storage.deserialiseSnapshot(serialisedSnapshot);
		boolean retainSuffix = true;
	
		checkpoint.enterExclusiveOperation();
		
		try {
			if (storage.loadEntryTerm(boundaryIndex) != boundaryTerm) {
				retainSuffix = false;
			}
			storage.writeSnapshotInstallIntent(boundaryIndex, boundaryTerm, retainSuffix);
			storage.writeSnapshot(snapshot, boundaryIndex, boundaryTerm, retainSuffix);
			state.installSnapshot(snapshot);
			repState.installSnapshotBaseline(boundaryIndex, retainSuffix);
			storage.saveRepState(repState.getRepState());
			storage.clearSnapshotInstallIntent();
			
		} catch (IOException e) {
			System.err.println("Fatal persistence failure during snapshot installation. Terminating node.");
			e.printStackTrace();
			System.exit(1);
			
		}finally {
			checkpoint.leaveExclusiveOperation();
		}
	}
	
	public synchronized void persistElecState(String[] elecState) throws IOException {
		try {
			storage.saveElecState(elecState);
			
		} catch (IOException e) {
			System.err.println("Fatal persistence failure during election state update. Terminating node.");
			e.printStackTrace();
			System.exit(1);
		}
		
	}
	
	public synchronized long retrieveLastLogTerm() throws IOException {
		List<String[]> log = storage.loadLog();
		
		if (log.isEmpty()) {
		    return storage.getSnapshotTerm();
		}
		
		String[] lastEntry = log.get(log.size()-1);
		
		return Long.parseLong(lastEntry[1]);
	}
	
	public synchronized long retrieveLogTerm(Long index) throws IOException {
		long term = storage.loadEntryTerm(index);

		if (term != -1l) {
			return term;
		} else {
			throw new IllegalStateException(
				    "WAL entry not found at index: " + index
				);
		}
	}
	
	public synchronized String[] retrieveEntry(Long index) throws IOException {
		List<String[]> log = storage.loadLog();
		String[] tokens = null;
		
		for (String[] entry : log) {
			if (Long.parseLong(entry[0]) != index) {
				continue;
			}
			
			tokens = entry;
			break;
		}
		
		if (tokens != null) {
			return tokens;
		} else {
			throw new IllegalStateException(
				    "WAL entry not found at index: " + index
				);
		}
	}
	
	public synchronized void truncateUncommittedFrom(long index) throws IOException {
		if (index <= repState.getCommitIndex()) {
		    throw new IllegalStateException(
		        "Cannot truncate committed log entry at index " + index
		    );
		}
		
		repState.retreatLogEnd(index-1);
		
		try {
			storage.saveRepState(repState.getRepState());
			storage.truncateLogFrom(index);
			
		} catch (IOException e) {
			System.err.println("Fatal persistence failure during WAL truncation. Terminating node.");
			e.printStackTrace();
			System.exit(1);
		}
	}
	
	public void waitForCheckpointSignal() {
		checkpoint.waitForSignal();
	}
	
	public void performCheckpoint()  {
		checkpoint.enterExclusiveOperation();
		
		try {
			Map<String, String> storeCopy = state.getStoreCopy();
			storage.writeSnapshot(storeCopy, repState.getLastApplied(), storage.loadEntryTerm(repState.getLastApplied()), true);
			checkpoint.finishCheckpoint(true);
			
		} catch (IOException e) {
			System.err.println("Fatal persistence failure during checkpoint. Terminating node.");
			e.printStackTrace();
			System.exit(1);
		    
		} finally {
			checkpoint.leaveExclusiveOperation();
		}
	}
	
	public AutoCloseable replicationScope() throws InterruptedException {
	    return checkpoint.operationScope(false);
	}
	
	public static void recoverPendingSnapshotInstall(
	        StorageManager storage,
	        ReplicationState repState) throws IOException {

	    String[] intent = storage.loadSnapshotInstallIntent();

	    if (intent == null) {
	        return;
	    }

	    long boundaryIndex = Long.parseLong(intent[0]);
	    long boundaryTerm = Long.parseLong(intent[1]);
	    boolean retainSuffix = Boolean.parseBoolean(intent[2]);

	    long snapshotBoundary = storage.getSnapshotBoundary();
	    long snapshotTerm = storage.getSnapshotTerm();

	    // Snapshot replacement never occurred.
	    if (snapshotBoundary < boundaryIndex) {
	        storage.clearSnapshotInstallIntent();
	        return;
	    }

	    // Unexpected snapshot metadata.
	    if (snapshotBoundary != boundaryIndex ||
	            snapshotTerm != boundaryTerm) {
	        throw new IOException(
	                "Snapshot does not match pending installation intent");
	    }

	    // Finish the intended WAL modification.
	    if (retainSuffix) {
	        storage.compactLogThrough(boundaryIndex);
	    } else {
	        storage.truncateLogFrom(1L);
	    }

	    // Repair replication metadata.
	    repState.installSnapshotBaseline(boundaryIndex, retainSuffix);

	    storage.saveRepState(repState.getRepState());

	    // Installation is now complete.
	    storage.clearSnapshotInstallIntent();
	}
	
	public static void recoverInterruptedCheckpoint(StorageManager storage) throws IOException {
		Long boundaryIndex = storage.getSnapshotBoundary();
		Long boundaryTerm = storage.getSnapshotTerm();
		List<String[]> log = storage.loadLog();
		
		if (log == null || log.isEmpty() || Long.parseLong(log.get(0)[0]) > boundaryIndex) {
			return;
		}
		
		String[] boundaryEntry = null;
		
		for (String[] entry : log) {
			if (Long.parseLong(entry[0]) != boundaryIndex) {
				continue;
			}
			
			boundaryEntry = entry;
			break;
		}
		
		if(boundaryEntry == null || Long.parseLong(boundaryEntry[1]) != boundaryTerm) {
			throw new IOException("WAL does not match persisted snapshot boundary");
		}
		
		storage.compactLogThrough(boundaryIndex);
	}
}
