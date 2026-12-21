package kv.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.List;

import kv.config.ClusterConfig;
import kv.config.NodeConfig;

public class KVClient {

    @SuppressWarnings("resource")
    public static void main(String[] args) throws IOException {

        if (args.length < 1 || args.length > 2) {
            throw new IllegalArgumentException(
                "Usage: KVClient <configPath> [nodeId]");
        }

        ClusterConfig config = new ClusterConfig(args[0]);

        BufferedReader userIn = new BufferedReader(
            new InputStreamReader(System.in));

        NodeConfig target;

        if (args.length == 2) {
            target = config.getNode(args[1]);
        } else {
            target = selectNode(config, userIn);
        }

        BufferedReader in = null;
        PrintWriter out = null;
        Socket kvClientSocket = null;

        try {
            kvClientSocket = new Socket(
                target.HOST, target.CLIENT_PORT);

            out = new PrintWriter(
                kvClientSocket.getOutputStream(), true);

            in = new BufferedReader(
                new InputStreamReader(kvClientSocket.getInputStream()));

        } catch (UnknownHostException e) {
            System.err.println("Unknown host: " + target.HOST);
            System.exit(1);

        } catch (IOException e) {
            System.err.println("Couldn't connect to: "
                + target.HOST + ":" + target.CLIENT_PORT);
            System.exit(1);
        }

        String fromServer;
        String fromUser;

        while (true) {
            fromUser = userIn.readLine();

            if (fromUser != null) {
                System.out.println("Client: " + fromUser);
                out.println(fromUser);
            }

            fromServer = in.readLine();
            System.out.println("Server: " + fromServer);
        }
    }

    private static NodeConfig selectNode(
            ClusterConfig config, BufferedReader userIn)
            throws IOException {

        List<NodeConfig> nodes = config.getNodes();

        System.out.println("Available nodes:");

        for (int i = 0; i < nodes.size(); i++) {
            NodeConfig node = nodes.get(i);

            System.out.println((i + 1) + ". " + node.NODE_ID
                + " (" + node.HOST + ":" + node.CLIENT_PORT + ")");
        }

        while (true) {
            System.out.print("Select a node: ");

            String input = userIn.readLine();

            if (input == null) {
                throw new IOException("Input closed");
            }

            try {
                int selection = Integer.parseInt(input.trim());

                if (selection >= 1 && selection <= nodes.size()) {
                    return nodes.get(selection - 1);
                }
            } catch (NumberFormatException e) {
                // Invalid selection; prompt again.
            }

            System.out.println("Invalid selection. Try again.");
        }
    }
}