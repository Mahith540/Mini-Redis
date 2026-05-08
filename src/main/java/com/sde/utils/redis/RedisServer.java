package com.sde.utils.redis;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.*;

/**
 * A simple, multi-threaded Key-Value store server.
 * Demonstrates: Sockets, Concurrency, and Thread Pools.
 */
public class RedisServer {
    private static final int PORT = 6379; 
    private static final Map<String, String> store = new ConcurrentHashMap<>();
    private static final ExecutorService threadPool = Executors.newFixedThreadPool(10);

    public static void main(String[] args) {
        System.out.println("🚀 Mini-Redis Server started on port " + PORT + "...");
        System.out.println("Commands: SET <key> <val>, GET <key>, DEL <key>, KEYS, QUIT");
        
        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("👤 New client connected: " + clientSocket.getInetAddress());
                threadPool.execute(new ClientHandler(clientSocket));
            }
        } catch (IOException e) {
            System.err.println("❌ Server Error: " + e.getMessage());
        }
    }

    private static class ClientHandler implements Runnable {
        private final Socket socket;

        public ClientHandler(Socket socket) {
            this.socket = socket;
        }

        @Override
        public void run() {
            try (
                BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                PrintWriter out = new PrintWriter(socket.getOutputStream(), true)
            ) {
                String input;
                out.println("Connected to Mini-Redis. Ready for commands.");
                
                while ((input = in.readLine()) != null) {
                    String[] parts = input.trim().split("\\s+");
                    if (parts.length == 0 || parts[0].isEmpty()) continue;

                    String command = parts[0].toUpperCase();
                    String response;

                    switch (command) {
                        case "SET":
                            if (parts.length >= 3) {
                                store.put(parts[1], parts[2]);
                                response = "OK";
                            } else {
                                response = "ERR: Usage: SET key value";
                            }
                            break;

                        case "GET":
                            if (parts.length >= 2) {
                                response = store.getOrDefault(parts[1], "(nil)");
                            } else {
                                response = "ERR: Usage: GET key";
                            }
                            break;

                        case "DEL":
                            if (parts.length >= 2) {
                                response = store.remove(parts[1]) != null ? "(integer) 1" : "(integer) 0";
                            } else {
                                response = "ERR: Usage: DEL key";
                            }
                            break;

                        case "KEYS":
                            response = store.keySet().isEmpty() ? "(empty list)" : store.keySet().toString();
                            break;

                        case "QUIT":
                            out.println("Bye!");
                            socket.close();
                            return;

                        default:
                            response = "ERR: Unknown command '" + command + "'";
                    }
                    out.println(response);
                }
            } catch (IOException e) {
                System.out.println("👋 Client disconnected: " + socket.getInetAddress());
            } finally {
                try {
                    if (!socket.isClosed()) socket.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
    }
}
