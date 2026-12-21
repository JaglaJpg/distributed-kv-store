package kv.config;

public class NodeConfig {
	
	public final String NODE_ID;
	public final String HOST;
	public final int CLUSTER_PORT;
	public final int CLIENT_PORT;
	
	public NodeConfig(String nodeId, String host, int clusterPort, int clientPort) {
		this.NODE_ID = nodeId;
		this.HOST = host;
		this.CLUSTER_PORT = clusterPort;
		this.CLIENT_PORT = clientPort;
	}

}
