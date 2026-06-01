package LinkDataBase;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.stream.Collectors;

public class MySQLHttpServer {

    private static HttpServer server;
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {
        try {
            startServer();
            System.out.println("服务器启动成功，监听端口 " + config.AppConfig.getMysqlHttpPort());
        } catch (IOException e) {
            System.err.println("服务器启动失败：" + e.getMessage());
            e.printStackTrace();
        }
    }

    public static void startServer() throws IOException {
        int port = config.AppConfig.getMysqlHttpPort();
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/api/queryById", new QueryByIdHandler());
        server.createContext("/api/queryByAge", new QueryByAgeHandler());
        server.setExecutor(null); // 使用默认的线程池
        server.start();
        System.out.println("Server started on port " + port);
    }

    static class QueryByIdHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            System.out.println("收到请求，请求方法：" + exchange.getRequestMethod());

            // 处理 OPTIONS 请求，设置跨域响应头
            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                exchange.getResponseHeaders().add("Access-Control-Allow-Methods", "POST, GET, OPTIONS");
                exchange.getResponseHeaders().add("Access-Control-Allow-Headers", "Content-Type");
                exchange.sendResponseHeaders(200, -1);
                return;
            }

            if ("POST".equals(exchange.getRequestMethod())) {
                try {
                    // 读取请求体
                    BufferedReader reader = new BufferedReader(new InputStreamReader(exchange.getRequestBody()));
                    StringBuilder requestBody = new StringBuilder();
                    String line;
                    while ((line = reader.readLine()) != null) {
                        requestBody.append(line);
                    }
                    reader.close();

                    // 解析请求体中的 JSON 数据
                    Map<String, String> data = mapper.readValue(requestBody.toString(), Map.class);
                    String id = data.get("search");
                    System.out.println(id);
                    // 查询数据库
                    List<String> result = MySqlQuery.querySaleById(id);

                    // 统计每个结果的重复次数
                    Map<String, Integer> countMap = new HashMap<>();
                    for (String item : result) {
                        countMap.put(item, countMap.getOrDefault(item, 0) + 1);
                    }

                    // 根据重复次数排序
                    List<Map.Entry<String, Integer>> sortedEntries = countMap.entrySet().stream()
                            .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                            .collect(Collectors.toList());

                    // 选出重复概率排名前五的结果
                    List<String> topFive = new ArrayList<>();
                    for (int i = 0; i < Math.min(5, sortedEntries.size()); i++) {
                        topFive.add(sortedEntries.get(i).getKey());
                    }

                    // 将查询结果转换为中文描述
                    List<String> chineseResult = convertToChinese(topFive);
                    System.out.println(chineseResult);
                    // 将查询结果转换为 JSON 字符串
                    String jsonResponse = mapper.writeValueAsString(chineseResult);

                    // 设置响应头，包括跨域响应头
                    exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, jsonResponse.getBytes().length);

                    // 发送响应体
                    exchange.getResponseBody().write(jsonResponse.getBytes());
                } catch (Exception e) {
                    e.printStackTrace();
                    // 返回错误信息
                    String errorResponse = "Error: " + e.getMessage();
                    exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                    exchange.sendResponseHeaders(500, errorResponse.getBytes().length);
                    exchange.getResponseBody().write(errorResponse.getBytes());
                } finally {
                    exchange.getResponseBody().close();
                }
            }
        }

        /**
         * 将数字转换为对应的中文描述
         * @param numbers 数字列表
         * @return 中文描述列表
         */
        private List<String> convertToChinese(List<String> numbers) {
            List<String> chineseDescriptions = new ArrayList<>();
            String[] descriptions = {
                    "活期账户（Current Account）",
                    "通知存款账户（Notice Deposit Account）",
                    "定期存款（Term Deposit）",
                    "工资账户（Payroll Account）",
                    "养老金账户（Pension Account）",
                    "储蓄贷款（Savings Loan）",
                    "担保（Surety）",
                    "住房贷款（Mortgage）",
                    "个人贷款（Personal Loan）",
                    "收款服务（Collection Services）",
                    "基金（Funds）",
                    "养老金计划（Pension Plan）",
                    "证券（Securities）",
                    "电子货币（Electronic Currency）",
                    "信用卡（Credit Card）",
                    "账单支付（Bill Payment）",
                    "消费信贷（Consumer Credit）",
                    "电子支付（Electronic Payment）",
                    "延迟支付（Deferred Payment）",
                    "房屋贷款（Home Loan）",
                    "司法账户（Judicial Account）",
                    "多币种账户（Multi-Currency Account）",
                    "运营账户（Operational Account）",
                    "支付平台账户（Payment Platform Account）"
            };

            for (String number : numbers) {
                int index = Integer.parseInt(number) - 1;
                if (index >= 0 && index < descriptions.length) {
                    chineseDescriptions.add(descriptions[index]);
                }
            }

            return chineseDescriptions;
        }
    }


    static class QueryByAgeHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                exchange.getResponseHeaders().add("Access-Control-Allow-Methods", "POST, GET, OPTIONS");
                exchange.getResponseHeaders().add("Access-Control-Allow-Headers", "Content-Type");
                exchange.sendResponseHeaders(200, -1);
                return;
            }

            if ("POST".equals(exchange.getRequestMethod())) {
                try {
                    // 读取请求体
                    BufferedReader reader = new BufferedReader(new InputStreamReader(exchange.getRequestBody()));
                    StringBuilder requestBody = new StringBuilder();
                    String line;
                    while ((line = reader.readLine()) != null) {
                        requestBody.append(line);
                    }
                    reader.close();

                    // 解析请求体中的 JSON 数据
                    Map<String, String> data = mapper.readValue(requestBody.toString(), Map.class);
                    String age = data.get("age");
                    System.out.println(age);
                    // 查询数据库
                    List<String> result = MySqlQuery.queryByAge(age);

                    // 将查询结果转换为 JSON 字符串
                    String jsonResponse = mapper.writeValueAsString(result);

                    // 设置响应头，包括跨域响应头
                    exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, jsonResponse.getBytes().length);

                    // 发送响应体
                    exchange.getResponseBody().write(jsonResponse.getBytes());
                } catch (Exception e) {
                    e.printStackTrace();
                    // 返回错误信息
                    String errorResponse = "Error: " + e.getMessage();
                    exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
                    exchange.sendResponseHeaders(500, errorResponse.getBytes().length);
                    exchange.getResponseBody().write(errorResponse.getBytes());
                } finally {
                    exchange.getResponseBody().close();
                }
            }
        }
    }


}
