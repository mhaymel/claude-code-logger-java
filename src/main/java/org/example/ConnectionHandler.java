package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.brotli.dec.BrotliInputStream;

import javax.net.ssl.SSLSocketFactory;
import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;

public class ConnectionHandler implements Runnable {

    // ANSI color codes
    private static final String RESET   = "\033[0m";
    private static final String RED     = "\033[31m";
    private static final String GREEN   = "\033[32m";
    private static final String YELLOW  = "\033[33m";
    private static final String BLUE    = "\033[34m";
    private static final String MAGENTA = "\033[35m";
    private static final String CYAN    = "\033[36m";
    private static final String GRAY    = "\033[90m";
    private static final String BOLD    = "\033[1m";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Map<String, SseAccumulator> SSE_MESSAGES = new ConcurrentHashMap<>();

    /** Cumulative estimated spend across all requests this session (USD). */
    private static final java.util.concurrent.atomic.DoubleAdder TOTAL_SPENT =
            new java.util.concurrent.atomic.DoubleAdder();

    private static final DateTimeFormatter DT_FMT = DateTimeFormatter
            .ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    // input $/M tokens, output $/M tokens
    private static final Map<String, double[]> PRICING = new LinkedHashMap<>();
    static {
        PRICING.put("claude-opus-4",     new double[]{15.0,  75.0});
        PRICING.put("claude-sonnet-4",   new double[]{3.0,   15.0});
        PRICING.put("claude-haiku-4",    new double[]{0.80,   4.0});
    }

    private final Socket clientSocket;
    private final ProxyServerOptions options;

    public ConnectionHandler(Socket clientSocket, ProxyServerOptions options) {
        this.clientSocket = clientSocket;
        this.options = options;
    }

    @Override
    public void run() {
        try {
            InputStream rawIn = clientSocket.getInputStream();
            BufferedInputStream clientIn = new BufferedInputStream(rawIn);
            OutputStream clientOut = clientSocket.getOutputStream();

            String requestLine = readLine(clientIn);
            if (requestLine == null || requestLine.isBlank()) return;

            String[] parts = requestLine.split(" ", 3);
            if (parts.length < 2) return;
            String method = parts[0];
            String url = parts[1];

            Map<String, String> headers = readHeaders(clientIn);

            if ("CONNECT".equalsIgnoreCase(method)) {
                handleConnect(url, clientIn, clientOut);
            } else {
                handleRequest(method, url, headers, clientIn, clientOut);
            }
        } catch (Exception ignored) {
        } finally {
            try { clientSocket.close(); } catch (IOException ignored) {}
        }
    }

    // -------------------------------------------------------------------------
    // CONNECT tunnel
    // -------------------------------------------------------------------------

    private void handleConnect(String url, InputStream clientIn, OutputStream clientOut) throws IOException {
        String requestId = randomId();
        String[] parts = url.split(":");
        String host = parts[0];
        int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 443;

        System.out.println(MAGENTA + "[" + requestId + "] [CONNECT] CONNECT " + url + RESET);
        long t0 = System.currentTimeMillis();

        try (Socket target = new Socket(host, port)) {
            clientOut.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
            clientOut.flush();

            long ms = System.currentTimeMillis() - t0;
            System.out.println(GREEN + "[" + requestId + "] [OK] CONNECT established (" + ms + "ms)" + RESET);

            OutputStream targetOut = target.getOutputStream();
            InputStream targetIn = target.getInputStream();
            Thread t1 = new Thread(() -> pipe(clientIn, targetOut));
            Thread t2 = new Thread(() -> pipe(targetIn, clientOut));
            t1.setDaemon(true);
            t2.setDaemon(true);
            t1.start();
            t2.start();
            t1.join();
            t2.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // -------------------------------------------------------------------------
    // Plain HTTP proxy
    // -------------------------------------------------------------------------

    private void handleRequest(String method, String url, Map<String, String> headers,
                                InputStream clientIn, OutputStream clientOut) throws IOException {
        String requestId = randomId();
        long t0 = System.currentTimeMillis();

        byte[] requestBody = readBody(clientIn, headers);

        // Extract model from request for metrics
        String requestModel = null;
        if (options.metrics && requestBody.length > 0) {
            try {
                JsonNode req = MAPPER.readTree(decompress(requestBody, getHeader(headers, "content-encoding")));
                requestModel = req.path("model").asText(null);
            } catch (Exception ignored) {}
        }

        if (options.metrics) {
            System.out.println(CYAN + "[METRICS:" + requestId + "] Started    " + fmt(t0) + RESET);
        }

        logRequest(requestId, method, url, headers);
        if ((options.logBody || options.chatMode) && requestBody.length > 0) {
            logRequestBody(requestId, requestBody, headers);
        }

        Socket upstream;
        if (options.useHttps) {
            SSLSocketFactory factory = (SSLSocketFactory) SSLSocketFactory.getDefault();
            upstream = factory.createSocket(options.remoteHost, options.remotePort);
        } else {
            upstream = new Socket(options.remoteHost, options.remotePort);
        }
        upstream.setSoTimeout(60_000);

        try (Socket up = upstream) {
            OutputStream upOut = up.getOutputStream();
            BufferedInputStream upIn = new BufferedInputStream(up.getInputStream());

            sendRequest(upOut, method, url, headers, requestBody);

            String statusLine = readLine(upIn);
            if (statusLine == null || statusLine.isBlank()) return;
            long firstByteTime = System.currentTimeMillis();

            if (options.metrics) {
                System.out.println(CYAN + "[METRICS:" + requestId + "] First byte " + fmt(firstByteTime)
                        + "  (+" + (firstByteTime - t0) + "ms)" + RESET);
            }

            Map<String, String> respHeaders = readHeaders(upIn);

            int statusCode = parseStatusCode(statusLine);
            long ms = System.currentTimeMillis() - t0;
            logResponse(requestId, statusCode, respHeaders, ms);

            // Forward status + headers to client
            clientOut.write((statusLine + "\r\n").getBytes(StandardCharsets.ISO_8859_1));
            for (Map.Entry<String, String> e : respHeaders.entrySet()) {
                clientOut.write((e.getKey() + ": " + e.getValue() + "\r\n")
                        .getBytes(StandardCharsets.ISO_8859_1));
            }
            clientOut.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
            clientOut.flush();

            // Read + forward body
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            String te = getHeader(respHeaders, "transfer-encoding");
            String cl = getHeader(respHeaders, "content-length");

            if ("chunked".equalsIgnoreCase(te)) {
                readAndForwardChunked(upIn, clientOut, buf);
            } else if (cl != null) {
                readAndForwardFixed(upIn, clientOut, buf, Integer.parseInt(cl.trim()));
            } else {
                readAndForwardUntilClose(upIn, clientOut, buf);
            }
            clientOut.flush();

            long endTime = System.currentTimeMillis();
            byte[] responseBody = buf.toByteArray();

            if ((options.logBody || options.chatMode || options.mergeSse) && responseBody.length > 0) {
                logResponseBody(requestId, responseBody, respHeaders);
            }

            if (options.metrics) {
                MetricsData m = extractMetrics(responseBody, respHeaders, requestModel);
                System.out.println(CYAN + "[METRICS:" + requestId + "] Completed  " + fmt(endTime)
                        + "  (total " + (endTime - t0) + "ms)" + RESET);
                printMetricsSummary(requestId, m);
            }
        }
    }

    private void sendRequest(OutputStream out, String method, String url,
                              Map<String, String> headers, byte[] body) throws IOException {
        String path = extractPath(url);
        StringBuilder req = new StringBuilder();
        req.append(method).append(' ').append(path).append(" HTTP/1.1\r\n");

        boolean hostWritten = false;
        for (Map.Entry<String, String> e : headers.entrySet()) {
            String lc = e.getKey().toLowerCase();
            if ("host".equals(lc)) {
                req.append("Host: ").append(options.remoteHost).append(':').append(options.remotePort).append("\r\n");
                hostWritten = true;
            } else if ("connection".equals(lc) || "proxy-connection".equals(lc)) {
                // replaced below
            } else {
                req.append(e.getKey()).append(": ").append(e.getValue()).append("\r\n");
            }
        }
        if (!hostWritten) {
            req.append("Host: ").append(options.remoteHost).append(':').append(options.remotePort).append("\r\n");
        }
        req.append("Connection: close\r\n\r\n");

        out.write(req.toString().getBytes(StandardCharsets.ISO_8859_1));
        if (body.length > 0) out.write(body);
        out.flush();
    }

    // -------------------------------------------------------------------------
    // Body I/O
    // -------------------------------------------------------------------------

    private byte[] readBody(InputStream in, Map<String, String> headers) throws IOException {
        String cl = getHeader(headers, "content-length");
        String te = getHeader(headers, "transfer-encoding");
        if (cl != null) {
            int len = Integer.parseInt(cl.trim());
            return in.readNBytes(len);
        } else if ("chunked".equalsIgnoreCase(te)) {
            ByteArrayOutputStream data = new ByteArrayOutputStream();
            readAndForwardChunked(in, OutputStream.nullOutputStream(), data);
            return data.toByteArray();
        }
        return new byte[0];
    }

    private void readAndForwardChunked(InputStream in, OutputStream client,
                                        ByteArrayOutputStream buf) throws IOException {
        while (true) {
            String sizeLine = readLine(in);
            if (sizeLine == null) break;
            sizeLine = sizeLine.trim();
            String sizeHex = sizeLine.split(";")[0].trim();
            if (sizeHex.isEmpty()) continue;

            int chunkSize;
            try { chunkSize = Integer.parseInt(sizeHex, 16); }
            catch (NumberFormatException e) { break; }

            client.write((sizeLine + "\r\n").getBytes(StandardCharsets.ISO_8859_1));

            if (chunkSize == 0) {
                // trailing headers
                String trailer;
                while ((trailer = readLine(in)) != null && !trailer.isEmpty()) {
                    client.write((trailer + "\r\n").getBytes(StandardCharsets.ISO_8859_1));
                }
                client.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
                break;
            }

            byte[] data = in.readNBytes(chunkSize);
            buf.write(data);
            client.write(data);
            in.read(); // \r
            in.read(); // \n
            client.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
            client.flush();
        }
    }

    private void readAndForwardFixed(InputStream in, OutputStream client,
                                      ByteArrayOutputStream buf, int length) throws IOException {
        byte[] data = in.readNBytes(length);
        buf.write(data);
        client.write(data);
        client.flush();
    }

    private void readAndForwardUntilClose(InputStream in, OutputStream client,
                                           ByteArrayOutputStream buf) throws IOException {
        byte[] tmp = new byte[8192];
        int n;
        while ((n = in.read(tmp)) != -1) {
            buf.write(tmp, 0, n);
            client.write(tmp, 0, n);
            client.flush();
        }
    }

    // -------------------------------------------------------------------------
    // Logging
    // -------------------------------------------------------------------------

    private void logRequest(String id, String method, String url, Map<String, String> headers) {
        if ((options.chatMode || options.metrics) && !options.logBody) return;
        System.out.println(CYAN + "[" + id + "] [REQ] " + new Date().toInstant() + RESET);
        System.out.println(BLUE + "[" + id + "] " + method + " " + url + RESET);
        System.out.println(GRAY + "[" + id + "] User-Agent: " + headers.getOrDefault("user-agent", "Unknown") + RESET);
        if (getHeader(headers, "content-length") != null)
            System.out.println(GRAY + "[" + id + "] Content-Length: " + getHeader(headers, "content-length") + RESET);
        if (getHeader(headers, "content-type") != null)
            System.out.println(GRAY + "[" + id + "] Content-Type: " + getHeader(headers, "content-type") + RESET);
    }

    private void logResponse(String id, int status, Map<String, String> headers, long ms) {
        if ((options.chatMode || options.metrics) && !options.logBody) return;
        String color = status >= 400 ? RED : status >= 300 ? YELLOW : GREEN;
        System.out.println(CYAN + "[" + id + "] [RES] Response" + RESET);
        System.out.println(color + "[" + id + "] " + status + " (" + ms + "ms)" + RESET);
        if (getHeader(headers, "content-length") != null)
            System.out.println(GRAY + "[" + id + "] Content-Length: " + getHeader(headers, "content-length") + RESET);
        if (getHeader(headers, "content-type") != null)
            System.out.println(GRAY + "[" + id + "] Content-Type: " + getHeader(headers, "content-type") + RESET);
        System.out.println(GRAY + "-".repeat(60) + RESET);
    }

    private void logRequestBody(String id, byte[] body, Map<String, String> headers) {
        String enc = getHeader(headers, "content-encoding");
        if (options.chatMode) {
            if (options.debug)
                System.out.println(MAGENTA + "[DEBUG] CHAT DEBUG: logRequestBody " + body.length + " bytes" + RESET);
            extractChatMessage(id, decompress(body, enc), "user");
            formatCompactRequest(id, decompress(body, enc));
        }
        if (options.logBody && !options.chatMode) {
            System.out.println(CYAN + "[" + id + "] [REQ] Request Body:" + RESET);
            System.out.println(GRAY + formatBody(body, enc) + RESET);
        }
    }

    private void logResponseBody(String id, byte[] body, Map<String, String> headers) {
        String ct = getHeader(headers, "content-type");
        String enc = getHeader(headers, "content-encoding");

        if ((options.mergeSse || options.chatMode) && ct != null && ct.contains("text/event-stream")) {
            processSseStream(id, body, enc);
            return;
        }

        if (options.chatMode) {
            if (options.debug)
                System.out.println(MAGENTA + "[DEBUG] CHAT DEBUG: logResponseBody " + body.length + " bytes, ct=" + ct + RESET);
            extractChatMessage(id, decompress(body, enc), "assistant");
        }
        if (options.logBody) {
            System.out.println(CYAN + "[" + id + "] [RES] Response Body:" + RESET);
            System.out.println(GRAY + formatBody(body, enc) + RESET);
            System.out.println(GRAY + "─".repeat(60) + RESET);
        }
    }

    // -------------------------------------------------------------------------
    // SSE processing
    // -------------------------------------------------------------------------

    private void processSseStream(String id, byte[] body, String encoding) {
        String raw = decompress(body, encoding);
        List<SseEvent> events = parseSseEvents(raw);

        if (options.debug)
            System.out.println(MAGENTA + "[" + id + "] [DEBUG] DEBUG: " + body.length + " bytes → " + events.size() + " events" + RESET);

        SseAccumulator acc = SSE_MESSAGES.computeIfAbsent(id, k -> new SseAccumulator());

        if (acc.first && !options.chatMode) {
            System.out.println(CYAN + "[" + id + "] [RES] SSE Stream Started:" + RESET);
            acc.first = false;
        }

        for (SseEvent ev : events) {
            if ("content_block_delta".equals(ev.event) && ev.data != null) {
                try {
                    JsonNode d = MAPPER.readTree(ev.data);
                    String text = d.path("delta").path("text").asText("");
                    if (!text.isEmpty()) {
                        acc.content.append(text);
                        if (!options.chatMode)
                            System.out.println(GRAY + "[" + id + "] [MSG] +" + text + RESET);
                    }
                } catch (Exception ignored) {}
            }
        }

        boolean done = events.stream().anyMatch(e -> "message_stop".equals(e.event))
                    || events.stream().anyMatch(e -> "content_block_stop".equals(e.event))
                    || events.stream().anyMatch(e -> "message_delta".equals(e.event)
                                                      && e.data != null && e.data.contains("stop_reason"));

        if (done) {
            String content = acc.content.toString();
            if (options.chatMode) {
                if (!content.isEmpty())
                    System.out.println(BLUE + "[AI] " + RESET + renderMarkdown(content).trim());
            } else {
                System.out.println(CYAN + "[" + id + "] [RES] SSE Complete Message:" + RESET);
                System.out.println(GREEN + renderMarkdown(content.isEmpty() ? "<empty>" : content) + RESET);
                System.out.println(GRAY + "─".repeat(60) + RESET);
            }
            SSE_MESSAGES.remove(id);
        }
    }

    private List<SseEvent> parseSseEvents(String data) {
        List<SseEvent> events = new ArrayList<>();
        SseEvent cur = null;
        for (String line : data.split("\n")) {
            String t = line.trim();
            if (t.isEmpty()) {
                if (cur != null) { events.add(cur); cur = null; }
            } else if (t.startsWith("event:")) {
                if (cur == null) cur = new SseEvent();
                cur.event = t.substring(6).trim();
            } else if (t.startsWith("data:")) {
                if (cur == null) cur = new SseEvent();
                String d = t.substring(5).trim();
                cur.data = cur.data == null ? d : cur.data + d;
            } else if (t.startsWith("id:")) {
                if (cur == null) cur = new SseEvent();
                cur.id = t.substring(3).trim();
            }
        }
        if (cur != null) events.add(cur);
        return events;
    }

    // -------------------------------------------------------------------------
    // Chat mode formatting
    // -------------------------------------------------------------------------

    private void formatCompactRequest(String id, String bodyStr) {
        try {
            JsonNode data = MAPPER.readTree(bodyStr);
            if (data.has("system") && data.get("system").isArray()) {
                for (JsonNode s : data.get("system")) {
                    String text = s.path("text").asText("");
                    if (!text.isEmpty()) {
                        System.out.println(YELLOW + "  [SYS] System:" + RESET);
                        System.out.println(GRAY + "  " + text + RESET);
                    }
                }
            }
            System.out.println(GRAY + "  [SIZE] Request: " + bodyStr.length() + " bytes" + RESET);
        } catch (Exception ignored) {}
    }

    private void extractChatMessage(String id, String bodyStr, String role) {
        if (options.debug)
            System.out.println(MAGENTA + "[DEBUG] CHAT DEBUG: extracting " + role + " from " + bodyStr.length() + " chars" + RESET);
        try {
            JsonNode data = MAPPER.readTree(bodyStr);
            if ("user".equals(role) && data.has("messages")) {
                JsonNode msgs = data.get("messages");
                for (int i = 0; i < msgs.size(); i++) {
                    JsonNode msg = msgs.get(i);
                    String msgRole = msg.path("role").asText();
                    JsonNode content = msg.get("content");
                    if ("user".equals(msgRole)) {
                        System.out.println();
                        displayContent(content);
                    } else if ("assistant".equals(msgRole) && i < msgs.size() - 1) {
                        String text = extractText(content);
                        if (!text.isEmpty()) {
                            String display = options.verbose ? text : (text.length() > 100 ? text.substring(0, 100) + "..." : text);
                            System.out.println(BLUE + "[AI] " + GRAY + "[previous] " + RESET + renderMarkdown(display));
                        }
                    }
                }
            } else if ("assistant".equals(role) && data.has("content")) {
                String text = extractText(data.get("content"));
                if (!text.isBlank())
                    System.out.println(BLUE + "[AI] " + RESET + renderMarkdown(text.trim()));
            } else if (options.debug) {
                System.out.println(MAGENTA + "[DEBUG] CHAT DEBUG: no match for " + role + ", keys=" + data.fieldNames() + RESET);
            }
        } catch (Exception e) {
            if (options.debug)
                System.out.println(RED + "[DEBUG] CHAT DEBUG: parse error for " + role + ": " + e.getMessage() + RESET);
        }
    }

    private void displayContent(JsonNode content) {
        if (content == null) return;
        if (content.isTextual()) {
            System.out.println(GREEN + "[USER] " + RESET + renderMarkdown(content.asText()));
            return;
        }
        if (!content.isArray()) return;
        for (JsonNode item : content) {
            String type = item.path("type").asText();
            if ("text".equals(type)) {
                String text = item.path("text").asText();
                if (text.contains("<system-reminder>")) {
                    // extract system-reminder blocks
                    int pos = 0;
                    while (true) {
                        int open = text.indexOf("<system-reminder>", pos);
                        if (open < 0) break;
                        int close = text.indexOf("</system-reminder>", open);
                        if (close < 0) break;
                        String reminder = text.substring(open + "<system-reminder>".length(), close).trim();
                        System.out.println(YELLOW + "  [SYS] System Reminder:" + RESET);
                        String disp = options.verbose || reminder.length() <= 200
                                ? reminder : reminder.substring(0, 200) + "...";
                        System.out.println(GRAY + "  " + disp + RESET);
                        pos = close + "</system-reminder>".length();
                    }
                    String after = text.substring(pos).trim();
                    if (!after.isEmpty())
                        System.out.println(GREEN + "[USER] " + RESET + renderMarkdown(after));
                } else if (text.contains("Contents of") && text.contains("```")) {
                    int start = text.indexOf("Contents of");
                    int colon = text.indexOf(':', start);
                    if (colon > 0) {
                        String filename = text.substring(start + "Contents of ".length(), colon).trim();
                        System.out.println(CYAN + "  [FILE] File: " + filename + RESET);
                        if (options.verbose)
                            System.out.println(GRAY + "  " + text + RESET);
                        else
                            System.out.println(GRAY + "  [" + text.length() + " chars of file content]" + RESET);
                    }
                } else {
                    System.out.println(GREEN + "[USER] " + RESET + renderMarkdown(text));
                }
            } else if ("tool_result".equals(type)) {
                System.out.println(CYAN + "  [TOOL] Tool Result:" + RESET);
                String tc = item.path("content").asText("");
                if (tc.matches("(?s).*\\d+→.*")) {
                    String[] lines = tc.split("\n");
                    System.out.println(GRAY + "  [" + lines.length + " lines of file content]" + RESET);
                    if (options.verbose) {
                        for (String l : lines) System.out.println(GRAY + "  " + l + RESET);
                    } else {
                        for (int i = 0; i < Math.min(5, lines.length); i++)
                            System.out.println(GRAY + "  " + lines[i] + RESET);
                        if (lines.length > 5) System.out.println(GRAY + "  ..." + RESET);
                    }
                } else {
                    String disp = options.verbose || tc.length() <= 200 ? tc : tc.substring(0, 200) + "...";
                    System.out.println(GRAY + "  " + disp + RESET);
                }
            }
        }
    }

    private String extractText(JsonNode content) {
        if (content == null) return "";
        if (content.isTextual()) return content.asText();
        if (content.isArray()) {
            StringBuilder sb = new StringBuilder();
            for (JsonNode item : content)
                if ("text".equals(item.path("type").asText()))
                    sb.append(item.path("text").asText());
            return sb.toString();
        }
        return "";
    }

    // -------------------------------------------------------------------------
    // Text utilities
    // -------------------------------------------------------------------------

    private String renderMarkdown(String text) {
        if (text == null || text.isEmpty()) return text;
        // Code blocks
        text = text.replaceAll("(?s)```[a-zA-Z]*\\n?(.*?)```", CYAN + "$1" + RESET);
        // Inline code
        text = text.replaceAll("`([^`]+)`", CYAN + "$1" + RESET);
        // Bold
        text = text.replaceAll("\\*\\*([^*]+)\\*\\*", BOLD + "$1" + RESET);
        // Headers
        text = text.replaceAll("(?m)^#{1,6}\\s+(.+)$", BOLD + "$1" + RESET);
        return text;
    }

    private String decompress(byte[] body, String encoding) {
        if (encoding == null || encoding.isEmpty())
            return new String(body, StandardCharsets.UTF_8);
        try {
            ByteArrayInputStream bais = new ByteArrayInputStream(body);
            InputStream in;
            switch (encoding.toLowerCase()) {
                case "gzip": in = new GZIPInputStream(bais); break;
                case "deflate": in = new InflaterInputStream(bais); break;
                case "br": in = new BrotliInputStream(bais); break;
                default: return new String(body, StandardCharsets.UTF_8);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "";
        }
    }

    private String formatBody(byte[] body, String encoding) {
        String s = decompress(body, encoding);
        if (s.isEmpty()) return "<binary/compressed: " + body.length + " bytes>";
        if ((s.trim().startsWith("{") || s.trim().startsWith("["))
                && (s.trim().endsWith("}") || s.trim().endsWith("]"))) {
            try {
                s = MAPPER.writerWithDefaultPrettyPrinter()
                          .writeValueAsString(MAPPER.readValue(s, Object.class));
            } catch (Exception ignored) {}
        }
        return s.length() > 1000 ? s.substring(0, 1000) + "\n... (truncated)" : s;
    }

    // -------------------------------------------------------------------------
    // HTTP parsing helpers
    // -------------------------------------------------------------------------

    private Map<String, String> readHeaders(InputStream in) throws IOException {
        // Use LinkedHashMap to preserve order; keys kept as-is (case preserved)
        Map<String, String> headers = new LinkedHashMap<>();
        String line;
        while ((line = readLine(in)) != null && !line.isEmpty()) {
            int colon = line.indexOf(':');
            if (colon > 0) {
                headers.put(line.substring(0, colon).trim(), line.substring(colon + 1).trim());
            }
        }
        return headers;
    }

    /** Case-insensitive header lookup. */
    private String getHeader(Map<String, String> headers, String name) {
        for (Map.Entry<String, String> e : headers.entrySet())
            if (e.getKey().equalsIgnoreCase(name)) return e.getValue();
        return null;
    }

    private String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != -1) {
            if (c == '\r') {
                in.read(); // consume \n
                return sb.toString();
            }
            if (c == '\n') return sb.toString();
            sb.append((char) c);
        }
        return sb.length() > 0 ? sb.toString() : null;
    }

    private String extractPath(String url) {
        if (url.startsWith("http://") || url.startsWith("https://")) {
            String noScheme = url.substring(url.indexOf("://") + 3);
            int slash = noScheme.indexOf('/');
            return slash >= 0 ? noScheme.substring(slash) : "/";
        }
        return url;
    }

    private int parseStatusCode(String statusLine) {
        try { return Integer.parseInt(statusLine.split(" ")[1]); }
        catch (Exception e) { return 0; }
    }

    private void pipe(InputStream in, OutputStream out) {
        byte[] buf = new byte[8192];
        try {
            int n;
            while ((n = in.read(buf)) != -1) { out.write(buf, 0, n); out.flush(); }
        } catch (IOException ignored) {}
    }

    private static String randomId() {
        return Long.toHexString(Double.doubleToLongBits(Math.random())).substring(0, 9);
    }

    private static String fmt(long epochMs) {
        return DT_FMT.format(Instant.ofEpochMilli(epochMs));
    }

    // -------------------------------------------------------------------------
    // Metrics extraction
    // -------------------------------------------------------------------------

    private MetricsData extractMetrics(byte[] responseBody, Map<String, String> respHeaders,
                                        String requestModel) {
        MetricsData m = new MetricsData();
        m.model = requestModel;

        String ct = getHeader(respHeaders, "content-type");
        String enc = getHeader(respHeaders, "content-encoding");
        if (ct != null && ct.contains("text/event-stream")) {
            String body = decompress(responseBody, enc);
            List<SseEvent> events = parseSseEvents(body);
            Map<Integer, ToolAccumulator> tools = new HashMap<>();

            for (SseEvent ev : events) {
                if (ev.data == null) continue;
                try {
                    JsonNode data = MAPPER.readTree(ev.data);

                    // Use findValue() for robustness — works regardless of nesting depth
                    if (m.inputTokens == 0) {
                        JsonNode v = data.findValue("input_tokens");
                        if (v != null) m.inputTokens = v.asInt(0);
                    }
                    JsonNode outV = data.findValue("output_tokens");
                    if (outV != null) m.outputTokens = Math.max(m.outputTokens, outV.asInt(0));

                    JsonNode cacheRead = data.findValue("cache_read_input_tokens");
                    if (cacheRead != null && m.cacheReadTokens == 0)
                        m.cacheReadTokens = cacheRead.asInt(0);
                    JsonNode cacheWrite = data.findValue("cache_creation_input_tokens");
                    if (cacheWrite != null && m.cacheWriteTokens == 0)
                        m.cacheWriteTokens = cacheWrite.asInt(0);

                    if (m.model == null || m.model.isEmpty()) {
                        JsonNode modelNode = data.findValue("model");
                        if (modelNode != null) m.model = modelNode.asText(null);
                    }

                    // Tool-use tracking (still event-specific)
                    if (ev.event != null) switch (ev.event) {
                        case "content_block_start":
                            JsonNode block = data.path("content_block");
                            if ("tool_use".equals(block.path("type").asText())) {
                                int idx = data.path("index").asInt();
                                tools.put(idx, new ToolAccumulator(block.path("name").asText()));
                            }
                            break;
                        case "content_block_delta":
                            JsonNode delta = data.path("delta");
                            if ("input_json_delta".equals(delta.path("type").asText())) {
                                int idx = data.path("index").asInt();
                                ToolAccumulator tool = tools.get(idx);
                                if (tool != null)
                                    tool.inputJson.append(delta.path("partial_json").asText(""));
                            }
                            break;
                    }
                } catch (Exception ignored) {}
            }

            for (ToolAccumulator tool : tools.values()) applyToolChanges(tool, m);

        } else if (responseBody.length > 0) {
            try {
                JsonNode data = MAPPER.readTree(decompress(responseBody, enc));
                JsonNode usage = data.path("usage");
                m.inputTokens  = usage.path("input_tokens").asInt(0);
                m.outputTokens = usage.path("output_tokens").asInt(0);
            } catch (Exception ignored) {}
        }
        return m;
    }

    private void applyToolChanges(ToolAccumulator tool, MetricsData m) {
        String json = tool.inputJson.toString();
        if (json.isEmpty()) return;
        try {
            JsonNode input = MAPPER.readTree(json);
            switch (tool.name) {
                case "Edit":
                case "edit_file":
                case "str_replace_editor": {
                    String oldStr = input.path("old_string").asText("");
                    String newStr = input.path("new_string").asText("");
                    if (!oldStr.isEmpty()) m.linesDeleted += oldStr.split("\n", -1).length;
                    if (!newStr.isEmpty()) m.linesAdded   += newStr.split("\n", -1).length;
                    break;
                }
                case "Write":
                case "write_file":
                case "create_file": {
                    String content = input.path("content").asText("");
                    if (!content.isEmpty()) m.linesAdded += content.split("\n", -1).length;
                    break;
                }
            }
        } catch (Exception ignored) {}
    }

    private void printMetricsSummary(String id, MetricsData m) {
        String prefix = GRAY + "  [METRICS:" + id + "] " + RESET;
        if (m.model != null && !m.model.isEmpty())
            System.out.println(prefix + "Model:   " + m.model);

        StringBuilder tok = new StringBuilder();
        tok.append("Tokens:  ").append(m.inputTokens).append(" in / ")
           .append(m.outputTokens).append(" out");
        if (m.cacheReadTokens > 0)
            tok.append("  (cache read: ").append(m.cacheReadTokens).append(")");
        if (m.cacheWriteTokens > 0)
            tok.append("  (cache write: ").append(m.cacheWriteTokens).append(")");
        System.out.println(prefix + tok);

        double[] prices = null;
        if (m.model != null)
            for (Map.Entry<String, double[]> e : PRICING.entrySet())
                if (m.model.contains(e.getKey())) { prices = e.getValue(); break; }
        if (prices != null) {
            double cost = (m.inputTokens / 1_000_000.0) * prices[0]
                        + (m.outputTokens / 1_000_000.0) * prices[1];
            TOTAL_SPENT.add(cost);
            System.out.printf("%s%-11s~$%.6f (estimate)%n", prefix, "Cost:", cost);
        }

        // Show running budget whenever a cap is set — even for requests whose
        // model isn't in the pricing table (those simply add $0 this round).
        if (options.budget > 0) {
            double spent = TOTAL_SPENT.sum();
            double remaining = options.budget - spent;
            String remColor = remaining < 0 ? RED : GREEN;
            System.out.printf("%s%-11s~$%.6f / $%.2f%n", prefix, "Spent:", spent, options.budget);
            System.out.printf("%s%s%-11s~$%.6f%s%n",
                    prefix, remColor, "Remaining:", remaining, RESET);
        }

        if (m.linesAdded > 0 || m.linesDeleted > 0) {
            System.out.println(GREEN + "  [METRICS:" + id + "] Code:    +" + m.linesAdded
                    + " lines added / -" + m.linesDeleted + " lines removed" + RESET);
        }
    }
}
