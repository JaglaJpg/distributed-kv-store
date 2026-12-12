package kv.cluster;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

public class ElectionThread extends Thread{
	private ClusterManager clusterManager;
	private Long lastHeartBeatTime = 0L;
	private NodeRole previousRole = null;
	
	public ElectionThread(ClusterManager clusterManager) {
		this.clusterManager = clusterManager;
		
	}
	
	@Override
	public void run() {
		while(!Thread.currentThread().isInterrupted()) {
			NodeRole role = clusterManager.getNodeRole();

			if (role == NodeRole.LEADER && previousRole != NodeRole.LEADER) {
			    lastHeartBeatTime = 0L;
			}

			previousRole = role;
			
			switch(role) {
			
			case LEADER:
				Long currentTime = System.nanoTime();
				
				if (lastHeartBeatTime == 0 || currentTime -lastHeartBeatTime >= TimeUnit.MILLISECONDS.toNanos(200)) {
					try {
						clusterManager.sendHeartbeat();
					} catch (IOException e) {
						e.printStackTrace();
					} catch (InterruptedException e) {
						// TODO Auto-generated catch block
						e.printStackTrace();
					} catch (Exception e) {
						// TODO Auto-generated catch block
						e.printStackTrace();
					}
					lastHeartBeatTime = currentTime;
				}
				
				break;
				
			case CANDIDATE:
			case FOLLOWER:
				if (clusterManager.hasTimedOut()) {
					try {
						clusterManager.startElection();
					} catch (IOException e) {
						e.printStackTrace();
					}
				}
				
				break;
				
			default:
				break;
			}
			
			
			try {
				Thread.sleep(20);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}

}
