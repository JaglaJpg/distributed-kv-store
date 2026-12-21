package kv.server;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;

import kv.cluster.ClusterManager;
import kv.cluster.ClusterReaderThread;
import kv.cluster.ClusterWriterThread;
import kv.cluster.ElectionState;
import kv.cluster.ElectionThread;
import kv.cluster.OperationProcessor;
import kv.cluster.PeerConnection;
import kv.cluster.ReplicationState;
import kv.config.ClusterConfig;
import kv.config.NodeConfig;
import kv.state.KVSharedState;
import kv.state.StateManager;
import kv.storage.CheckpointCoordinator;
import kv.storage.StorageManager;

public class KVNode {
	public static Socket nextNodeSocket = null;

	public static void main(String[] args) throws Exception {
		if (args.length != 2) {
		    throw new IllegalArgumentException(
		        "Usage: KVNode <configPath> <nodeId>");
		}

		ClusterConfig config = new ClusterConfig(args[0]);

		NodeConfig self = config.getNode(args[1]);
		NodeConfig successor = config.getSuccessor(args[1]);
		NodeConfig predecessor = config.getPredecessor(args[1]);

		final String NODE_ID = self.NODE_ID;
		final String SUCCESSOR_ID = successor.NODE_ID;
		final String PREDECESSOR_ID = predecessor.NODE_ID;

		final int CLIENT_PORT = self.CLIENT_PORT;
		final int MY_CLUSTER_PORT = self.CLUSTER_PORT;
		final int NEXT_CLUSTER_PORT = successor.CLUSTER_PORT;
		final String NEXT_HOST = successor.HOST;

		ServerSocket kvServerSocket = null;
		boolean listening = true;

		StorageManager storageManager = new StorageManager(NODE_ID);

		Long[] savedRepState = storageManager.loadRepState();
		ReplicationState repState = new ReplicationState(savedRepState);
		
		OperationProcessor.recoverPendingSnapshotInstall(
		        storageManager, repState);
		
		OperationProcessor.recoverInterruptedCheckpoint(storageManager);
		
		String[] savedElecState = storageManager.loadElecState();
		ElectionState elecState = new ElectionState(savedElecState);
		
		List<String[]> log = storageManager.loadLog();
		
		long snapshotBoundary = storageManager.getSnapshotBoundary();

		// Validate WAL continuity
		long expectedIndex = snapshotBoundary + 1;

		for (String[] entry : log) {
		    long index = Long.parseLong(entry[0]);

		    if (index != expectedIndex) {
		        throw new IOException(
		            "WAL gap: expected " + expectedIndex + ", found " + index
		        );
		    }

		    expectedIndex++;
		}

		// Last WAL index, or snapshot boundary if WAL is empty
		long latestIndex = expectedIndex - 1;

		// Metadata must not claim entries beyond the WAL
		if (latestIndex < repState.getLogEnd()) {
		    throw new IOException("Replication metadata ahead of WAL");
		}

		// Repair metadata if snapshot installation was interrupted
		repState.reconcileSnapshotBoundary(snapshotBoundary);

		// Recover logEnd from the validated WAL
		while (repState.getLogEnd() < latestIndex) {
		    repState.incrementLogEnd();
		}

		// Persist corrected metadata
		storageManager.saveRepState(repState.getRepState());
		
		KVSharedState state = new KVSharedState();
		CheckpointCoordinator checkpoint = new CheckpointCoordinator(
    	        state.initialiseState(storageManager.loadSnapshot(),storageManager.loadLog(), repState.getLastApplied()));
		
		StateManager stateManager = new StateManager(state);


		OperationProcessor operationProcessor =
				new OperationProcessor(
						repState,
						storageManager,
						stateManager,
						checkpoint
						);
		

		if (repState.getLastApplied() < repState.getCommitIndex()) {
			operationProcessor.applyCommittedThrough();
		}

		ClusterManager clusterManager = new ClusterManager(
			    NODE_ID,
			    operationProcessor,
			    repState,
			    elecState,
			    config.getPeers(NODE_ID).stream()
			        .map(node -> node.NODE_ID)
			        .toList()
			);

		new WorkerThread(operationProcessor).start();
		new ElectionThread(clusterManager).start();

		try {
			kvServerSocket = new ServerSocket(CLIENT_PORT);
		} catch (IOException e) {
			System.err.println("Could not start " + NODE_ID + " specified port.");
			System.exit(-1);
		}

		System.out.println(NODE_ID + " started");

		new Thread(() -> {
			try (ServerSocket clusterListener = new ServerSocket(MY_CLUSTER_PORT)) {
				System.out.println(NODE_ID + " listening for previous node on port " + MY_CLUSTER_PORT);
				while (true) {
					Socket acceptedSocket = clusterListener.accept();
					PeerConnection peer = new PeerConnection(PREDECESSOR_ID);

					System.out.println("Previous node connected to " + NODE_ID);

					new Thread(() -> {
						try {

							ClusterReaderThread reader = new ClusterReaderThread(acceptedSocket, peer, clusterManager);
							ClusterWriterThread writer = new ClusterWriterThread(acceptedSocket, peer);

							reader.start();
							writer.start();

							clusterManager.sendHello(peer);

							reader.join();
							writer.interrupt();

						} catch (IOException e) {
							System.out.println(
									NODE_ID + " lost connection with previous node"
									);

						} catch (InterruptedException e) {

							// This connection-manager thread itself was asked to stop.
							Thread.currentThread().interrupt();
							return;
							
						} finally {
						    try {
						        acceptedSocket.close();
						    } catch (IOException e) {
						        System.err.println(
						            NODE_ID + " error closing previous-node socket: " + e.getMessage()
						        );
						    }
						    clusterManager.removePeer(peer);
						}

					}).start();

				}

			} catch (IOException e) {
				System.err.println("Cluster listener error on " + NODE_ID + ": " + e.getMessage());
			}
		}).start();

		new Thread(() -> {
			boolean reconnecting = false;
			while (true) {
			    PeerConnection peer = null;
				try {
					if (!reconnecting) {
					    System.out.println(
					        NODE_ID + " attempting to connect to next node on port "
					        + NEXT_CLUSTER_PORT
					    );
					    reconnecting = true;
					}

					nextNodeSocket =
							new Socket(NEXT_HOST, NEXT_CLUSTER_PORT);
					
					reconnecting = false;

					peer = new PeerConnection(SUCCESSOR_ID);

					System.out.println(
							NODE_ID + " successfully connected to next node!"
							);

					ClusterReaderThread reader =
							new ClusterReaderThread(
									nextNodeSocket,
									peer,
									clusterManager
									);

					ClusterWriterThread writer =
							new ClusterWriterThread(
									nextNodeSocket,
									peer
									);

					reader.start();
					writer.start();
					
					clusterManager.sendHello(peer);

					// Wait here until this connection's reader dies.
					reader.join();
					writer.interrupt();

					System.out.println(
							NODE_ID + " connection to next node was lost."
							);

				} catch (IOException e) {

					// new Socket(...) failed because successor isn't available yet.
					//System.out.println(
					//		NODE_ID + " could not connect to next node. Retrying..."
					//		);

				} catch (InterruptedException e) {
				    Thread.currentThread().interrupt();
				    return;

				} finally {
				    if (nextNodeSocket != null) {
				        try {
				            nextNodeSocket.close();
				        } catch (IOException e) {
				            System.err.println("Error closing outgoing socket: " + e.getMessage());
				        }
				        nextNodeSocket = null;
				    }

				    if (peer != null) {
				        clusterManager.removePeer(peer);
				    }
				}
				
				try {
					Thread.sleep(200);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return;
				}
			}

		}).start();

		while (listening) {
			new KVClientThread(
					kvServerSocket.accept(),
					operationProcessor,
					clusterManager
					).start();
			System.out.println("New " + NODE_ID + " thread started");
		}
		kvServerSocket.close();
	}

}
