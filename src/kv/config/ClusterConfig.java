package kv.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class ClusterConfig {

    private final Map<String, NodeConfig> nodes = new LinkedHashMap<>();

    public ClusterConfig(String configPath) throws IOException {

        Properties properties = new Properties();

        try (InputStream input = Files.newInputStream(Path.of(configPath))) {
            properties.load(input);
        }

        for (int i = 1; i <= 3; i++) {

            String prefix = "node" + i + ".";

            String nodeId = requireProperty(properties, prefix + "id");
            String host = requireProperty(properties, prefix + "host");

            int clusterPort = parsePort(properties, prefix + "clusterPort");
            int clientPort = parsePort(properties, prefix + "clientPort");

            if (nodes.containsKey(nodeId)) {
                throw new IllegalArgumentException(
                    "Duplicate node ID: " + nodeId);
            }

            nodes.put(nodeId,
                new NodeConfig(nodeId, host, clusterPort, clientPort));
        }
        
        validatePorts();
    }

    public NodeConfig getNode(String nodeId) {

        NodeConfig node = nodes.get(nodeId);

        if (node == null) {
            throw new IllegalArgumentException(
                "Unknown node ID: " + nodeId);
        }

        return node;
    }

    public List<NodeConfig> getPeers(String nodeId) {

        getNode(nodeId);

        return nodes.values().stream()
            .filter(node -> !node.NODE_ID.equals(nodeId))
            .toList();
    }

    private String requireProperty(Properties properties, String key) {

        String value = properties.getProperty(key);

        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "Missing configuration property: " + key);
        }

        return value.trim();
    }

    private int parsePort(Properties properties, String key) {

        int port = Integer.parseInt(requireProperty(properties, key));

        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException(
                "Invalid port for " + key + ": " + port);
        }

        return port;
    }
    
    public NodeConfig getSuccessor(String nodeId) {
        getNode(nodeId);

        List<String> ids = List.copyOf(nodes.keySet());
        int index = ids.indexOf(nodeId);

        return nodes.get(ids.get((index + 2) % 3));
    }

    public NodeConfig getPredecessor(String nodeId) {
        getNode(nodeId);

        List<String> ids = List.copyOf(nodes.keySet());
        int index = ids.indexOf(nodeId);

        return nodes.get(ids.get((index + 1) % 3));
    }
    
    public List<NodeConfig> getNodes() {
        return List.copyOf(nodes.values());
    }
    
    private void validatePorts() {
        Set<String> endpoints = new HashSet<>();

        for (NodeConfig node : nodes.values()) {
            String client = node.HOST + ":" + node.CLIENT_PORT;
            String cluster = node.HOST + ":" + node.CLUSTER_PORT;

            if (!endpoints.add(client)) {
                throw new IllegalArgumentException(
                    "Duplicate endpoint: " + client);
            }

            if (!endpoints.add(cluster)) {
                throw new IllegalArgumentException(
                    "Duplicate endpoint: " + cluster);
            }
        }
    }
}