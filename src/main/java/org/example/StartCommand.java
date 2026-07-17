package org.example;

import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.concurrent.Callable;

@Command(name = "start", description = "Start the proxy server")
class StartCommand implements Callable<Integer> {

    @Option(names = {"-p", "--port"}, description = "Local port to listen on (default: 8000)")
    int port = 8000;

    @Option(names = {"-h", "--host"}, description = "Remote host address (default: api.anthropic.com)")
    String host = "api.anthropic.com";

    @Option(names = {"-r", "--remote-port"}, description = "Remote port (default: 443)")
    int remotePort = 443;

    @Option(names = {"--https"}, description = "Use HTTPS for remote connection (default: true)", negatable = true)
    boolean https = true;

    @Option(names = {"--local-https"}, description = "Accept HTTPS connections locally (default: false)")
    boolean localHttps = false;

    @Option(names = {"--log-body"}, description = "Log request and response bodies (default: false)")
    boolean logBody = false;

    @Option(names = {"--merge-sse"}, description = "Merge SSE into readable messages (default: false)")
    boolean mergeSse = false;

    @Option(names = {"--debug"}, description = "Show debug messages (default: false)")
    boolean debug = false;

    @Option(names = {"--chat-mode"}, description = "Show only chat conversation (default: true, or false when --metrics is set)", negatable = true)
    Boolean chatMode = null;  // null = not explicitly set

    @Option(names = {"-v", "--verbose"}, description = "Show full prompts without truncation (default: false)")
    boolean verbose = false;

    @Option(names = {"-m", "--metrics"}, description = "Log request timing, token cost, and code-change line counts (default: false)")
    boolean metrics = false;

    @Option(names = {"-b", "--budget"}, description = "Spending cap in USD; shows running spent/remaining after each cost (implies --metrics; default: unset)")
    double budget = 0;

    @Override
    public Integer call() throws Exception {
        ProxyServerOptions options = new ProxyServerOptions();
        options.localPort = port;
        options.remoteHost = host;
        options.remotePort = remotePort;
        options.useHttps = https;
        options.localHttps = localHttps;
        options.logBody = logBody;
        options.mergeSse = mergeSse;
        options.debug = debug;
        options.verbose = verbose;
        options.budget = budget;
        // a budget only makes sense alongside cost tracking
        options.metrics = metrics || budget > 0;
        // --metrics alone suppresses content; explicit --chat-mode/--no-chat-mode overrides
        options.chatMode = chatMode != null ? chatMode : !options.metrics;

        ProxyServer server = new ProxyServer(options);
        server.start();

        System.out.println("\033[1;36m" + Main.NAME + " v" + Main.VERSION + "\033[0m");
        System.out.println("\033[90m" + Main.PURPOSE + "\033[0m");

        String proto = localHttps ? "https" : "http";
        String remoteProto = https ? "https" : "http";
        System.out.println("\033[32m[START] Proxy server started on " + proto + "://localhost:" + port + "\033[0m");
        System.out.println("\033[34m[PROXY] Forwarding to " + remoteProto + "://" + host + ":" + remotePort + "\033[0m");
        System.out.println("\033[33m[LOG] Logging all traffic to console...\033[0m");
        System.out.println("\033[90mPress Ctrl+C to stop\033[0m");

        Thread.currentThread().join();
        return 0;
    }
}
