package org.example;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ProxyServer {
    private final ProxyServerOptions options;
    private final ExecutorService executor = Executors.newCachedThreadPool();

    public ProxyServer(ProxyServerOptions options) {
        this.options = options;
    }

    public void start() throws IOException {
        ServerSocket serverSocket = new ServerSocket(options.localPort);

        executor.submit(() -> {
            while (!serverSocket.isClosed()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    clientSocket.setSoTimeout(30_000);
                    executor.submit(new ConnectionHandler(clientSocket, options));
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) {
                        System.err.println("\033[31mError accepting connection: " + e.getMessage() + "\033[0m");
                    }
                }
            }
        });
    }
}
