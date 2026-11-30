package io.shivanshuraj1333.kafka.otel;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterOptions;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

public final class HealthServer implements AutoCloseable {
    private static final int TIMEOUT_MS = 2000;
    private final HttpServer server;
    private final Admin admin;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public HealthServer(int port, String bootstrapServers, BooleanSupplier healthy) throws IOException {
        server = HttpServer.create();
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        try {
            server.bind(new InetSocketAddress(port), 0);
            server.createContext("/healthz", exchange -> handle(exchange, healthy));
            server.setExecutor(executor);
            server.start();
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    private void handle(HttpExchange exchange, BooleanSupplier healthy) throws IOException {
        try (exchange) {
            if (!"/healthz".equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            String query = exchange.getRequestURI().getRawQuery();
            boolean checkKafka = query != null && Arrays.asList(query.split("&")).contains("live=1");
            boolean ok = healthy.getAsBoolean() && (!checkKafka || brokerReachable());
            byte[] body = (ok ? "ok\n" : "unavailable\n").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(ok ? 200 : 503, body.length);
            exchange.getResponseBody().write(body);
        }
    }

    private boolean brokerReachable() {
        try {
            return !admin.describeCluster(new DescribeClusterOptions().timeoutMs(TIMEOUT_MS))
                    .nodes().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).isEmpty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException e) {
            return false;
        }
    }

    @Override
    public void close() {
        server.stop(0);
        admin.close(Duration.ofSeconds(1));
        executor.shutdownNow();
    }
}
