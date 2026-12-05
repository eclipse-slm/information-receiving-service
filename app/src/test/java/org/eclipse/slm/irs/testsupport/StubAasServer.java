package org.eclipse.slm.irs.testsupport;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.eclipse.slm.irs.config.AasServersConfig;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A minimal HTTP server standing in for a remote AAS server. Responses are registered per method and path (without
 * query); every request is recorded as {@code METHOD path?query}.
 */
public class StubAasServer implements AutoCloseable {

    public record Response(int status, String body) {
    }

    private final HttpServer server;
    private final Map<String, Response> responses = new ConcurrentHashMap<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final List<String> requestBodies = new CopyOnWriteArrayList<>();

    public StubAasServer() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        server.createContext("/", this::handle);
        server.start();
    }

    public static String encode(String id) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(id.getBytes(StandardCharsets.UTF_8));
    }

    public StubAasServer on(String method, String path, int status, String body) {
        responses.put(method + " " + path, new Response(status, body));
        return this;
    }

    public StubAasServer get(String path, String body) {
        return on("GET", path, 200, body);
    }

    public String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    public List<String> requests() {
        return new ArrayList<>(requests);
    }

    public List<String> requestBodies() {
        return new ArrayList<>(requestBodies);
    }

    /** The configuration of an AAS server entry pointing to this stub. */
    public AasServersConfig.AasServer asServerConfig(String name, String apiVersion) {
        var config = new AasServersConfig.AasServer();
        config.setName(name);
        config.setUrl(url());
        config.setApiVersion(apiVersion);
        return config;
    }

    public static AasServersConfig configOf(AasServersConfig.AasServer... servers) {
        var config = new AasServersConfig();
        config.setAasServers(List.of(servers));
        return config;
    }

    private void handle(HttpExchange exchange) throws IOException {
        var path = exchange.getRequestURI().getRawPath();
        var query = exchange.getRequestURI().getRawQuery();
        requests.add(exchange.getRequestMethod() + " " + path + (query == null ? "" : "?" + query));
        requestBodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));

        var response = responses.getOrDefault(exchange.getRequestMethod() + " " + path,
                new Response(404, "{\"messages\":[{\"messageType\":\"Error\",\"text\":\"not found\",\"code\":\"404\"}]}"));
        var body = response.body().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(response.status(), body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            exchange.getResponseBody().write(body);
        }
        exchange.close();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
