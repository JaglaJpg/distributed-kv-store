package kv.storage;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class CheckpointCoordinator {
	private boolean signal = false;
	private final AtomicInteger mutationCount = new AtomicInteger();
	private final ReentrantReadWriteLock globalLock = new ReentrantReadWriteLock(true);
	
	public CheckpointCoordinator(int count) {
		this.mutationCount.set(count);
	}

	private synchronized void triggerSignal() {
		signal = true;
		notify();
	}

	public synchronized void waitForSignal() {
		while (!signal) {
			try {
				wait();
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}

			
		}
		signal = false;
	}
	
	public void incrementMutationCount() {
		mutationCount.getAndIncrement();
		
		if(mutationCount.intValue() >= 1000) {
			triggerSignal();
		}
	}
	
	public void resetMutationCount() {
		mutationCount.set(0);
	}
	
	public synchronized void finishCheckpoint(boolean success) {
	    if (success) {
	        resetMutationCount();
	    }

	    notifyAll();
	}

	public void enterOperation() throws InterruptedException {
	    globalLock.readLock().lock();
	}

	public void leaveOperation() {
		globalLock.readLock().unlock();
	}

	public void enterExclusiveOperation() {
		globalLock.writeLock().lock();
	}

	public void leaveExclusiveOperation() {
		globalLock.writeLock().unlock();
	}
	
	public AutoCloseable operationScope(boolean exclusive) throws InterruptedException {
	    if (exclusive) {
	        enterExclusiveOperation();
	        return this::leaveExclusiveOperation;
	    } else {
	        enterOperation();
	        return this::leaveOperation;
	    }
	}
	
}
