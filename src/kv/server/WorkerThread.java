package kv.server;

import kv.cluster.OperationProcessor;

public class WorkerThread extends Thread {
	private OperationProcessor operationProcessor;
	
	public WorkerThread(OperationProcessor operationProcessor) {
		this.operationProcessor = operationProcessor;
		setName("My-System-Worker"); 
		setDaemon(true);
	}

	@Override
	public void run() {
		while (true) {
			operationProcessor.waitForCheckpointSignal();
			operationProcessor.performCheckpoint();
		}
	}
}
