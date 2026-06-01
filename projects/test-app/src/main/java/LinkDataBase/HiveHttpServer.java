package LinkDataBase;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.util.HashMap;
import java.util.Map;

public class HiveHttpServer {
    private static HttpServer server;
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {
        try {
            startServer();
            System.out.println("服务器启动成功，监听端口 " + config.AppConfig.getHiveHttpPort());
        } catch (IOException e) {
            System.err.println("服务器启动失败：" + e.getMessage());
            e.printStackTrace();
        }
    }

    public static synchronized void startServer() throws IOException {
        if (server != null) {
            return;
        }
        int port = config.AppConfig.getHiveHttpPort();
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/api/data", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.queryRiskData();
            }
        });
        server.createContext("/api/channel", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.queryChannelData();
            }
        });
        server.createContext("/api/agegood", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.queryAgeGoodData();
            }
        });
        server.createContext("/api/province", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.queryProvinceData();
            }
        });
        server.createContext("/api/sexgood", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.querySexGoodData();
            }
        });
        server.createContext("/api/incomegood", new JsonHandler() {
            @Override
            protected Object getData() {
                return HiveQuery.queryIncomeGoodData();
            }
        });
        server.createContext("/api/perf-log", new PerfLogHandler());
        server.setExecutor(null);
        server.start();
    }

    public static synchronized void stopServer() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
    }

    private abstract static class JsonHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                addCorsHeaders(exchange);
                exchange.sendResponseHeaders(200, -1);
                return;
            }

            if (!"GET".equals(exchange.getRequestMethod())) {
                addCorsHeaders(exchange);
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            try {
                String jsonResponse = mapper.writeValueAsString(getData());
                addCorsHeaders(exchange);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, jsonResponse.getBytes().length);
                exchange.getResponseBody().write(jsonResponse.getBytes());
            } catch (Exception e) {
                String errorResponse = "Error: " + e.getMessage();
                addCorsHeaders(exchange);
                exchange.sendResponseHeaders(500, errorResponse.getBytes().length);
                exchange.getResponseBody().write(errorResponse.getBytes());
            } finally {
                exchange.getResponseBody().close();
            }
        }

        protected abstract Object getData();
    }

    private static class PerfLogHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                addCorsHeaders(exchange);
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if (!"GET".equals(exchange.getRequestMethod())) {
                addCorsHeaders(exchange);
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            Map<String, String> queryParams = parseQuery(exchange.getRequestURI().getRawQuery());
            String module = queryParams.containsKey("module") ? queryParams.get("module") : "unknown";
            String elapsedMs = queryParams.containsKey("elapsedMs") ? queryParams.get("elapsedMs") : "";
            System.out.println("[PERF] module=" + module + ", elapsedMs=" + elapsedMs);
            String ok = "{\"ok\":true}";
            addCorsHeaders(exchange);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, ok.getBytes().length);
            exchange.getResponseBody().write(ok.getBytes());
            exchange.getResponseBody().close();
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> result = new HashMap<String, String>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return result;
        }
        String[] pairs = rawQuery.split("&");
        for (String pair : pairs) {
            String[] kv = pair.split("=", 2);
            String key;
            String value;
            try {
                key = URLDecoder.decode(kv[0], "UTF-8");
                value = kv.length > 1 ? URLDecoder.decode(kv[1], "UTF-8") : "";
            } catch (Exception e) {
                key = kv[0];
                value = kv.length > 1 ? kv[1] : "";
            }
            result.put(key, value);
        }
        return result;
    }

    private static void addCorsHeaders(HttpExchange exchange) {
        exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().add("Access-Control-Allow-Methods", "GET, OPTIONS");
        exchange.getResponseHeaders().add("Access-Control-Allow-Headers", "Content-Type");
    }
}
