package LinkDataBase;

import org.junit.Test;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;


import java.util.*;

public class HiveQuery {
    private static final String HIVE_JDBC_URL = config.AppConfig.getMysqlUrl();
    private static final String HIVE_USER = config.AppConfig.getMysqlUser();
    private static final String HIVE_PASSWORD = config.AppConfig.getMysqlPassword();

    public static List<String[]> queryData(String query) {
        List<String[]> results = new ArrayList<>();
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            while (rs.next()) {
                String[] row = new String[2];
                row[0] = rs.getString("column1"); // 获取 label 列
                row[1] = rs.getString("column2"); // 获取 value 列
                results.add(row);
            }
            rs.close();
            stmt.close();
            conn.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
        return results;
    }

    public static List<Object[]> queryRiskData() {
        List<Object[]> results = new ArrayList<>();
        String query = "SELECT  age, income, activity, has_loan_service, has_credit_card, risk_level " +
                "FROM risk ORDER BY RAND()\n" +
                "        LIMIT 10;";
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            while (rs.next()) {
                Object[] row = {
                        rs.getInt("age"),
                        rs.getDouble("income"),
                        rs.getInt("activity"),
                        rs.getBoolean("has_loan_service")? 1 : 0,
                        rs.getBoolean("has_credit_card")? 1 : 0,
                        rs.getString("risk_level")
                };
                results.add(row);
            }
            rs.close();
            stmt.close();
            conn.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
        return results;
    }

    // 新增方法来查询 mysql 的 channel 表的数据
    public static List<Object[]> queryChannelData() {
        List<Object[]> results = new ArrayList<>();
        String query = "SELECT\n" +
                "    c.channel,\n" +
                "    c.mouth,\n" +
                "    c.activity,\n" +
                "    c.income\n" +
                "FROM (\n" +
                "         SELECT\n" +
                "             channel\n" +
                "         FROM (\n" +
                "                  SELECT\n" +
                "                      channel,\n" +
                "                      COUNT(*) AS count_num\n" +
                "                  FROM\n" +
                "                      channel\n" +
                "                  GROUP BY\n" +
                "                      channel\n" +
                "                  HAVING\n" +
                "                      count_num = 12\n" +
                "              ) AS subquery1\n" +
                "         ORDER BY RAND()\n" +
                "         LIMIT 5\n" +
                "     ) AS subquery2\n" +
                "         JOIN\n" +
                "     channel c ON subquery2.channel = c.channel;"; // 假设 channel 表有这三列，可根据实际情况修改
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            // 用于存储每个 channel 对应的 activity 列表
            Map<String, List<Integer>> channelDataMap = new HashMap<>();
            // 用于存储所有的 mouth 值
            Set<Integer> mouths = new HashSet<>();

            while (rs.next()) {
//                int id = rs.getInt("id");
                int mouth = rs.getInt("mouth");
                int activity = rs.getInt("activity");
                String channel = rs.getString("channel");

                // 存储 mouth 值
                mouths.add(mouth);

                // 将 activity 按 channel 分组存储
                channelDataMap.computeIfAbsent(channel, k -> new ArrayList<>()).add(activity);
            }

            rs.close();
            stmt.close();
            conn.close();

            // 第一行：['id', '1', '2', '3', '4'] （这里是 mouth 的值）
            List<String> firstRowList = new ArrayList<>();
            firstRowList.add("id");
            // 对 mouth 值进行排序
            List<Integer> sortedMouths = new ArrayList<>(mouths);
            Collections.sort(sortedMouths);
            for (int mouth : sortedMouths) {
                firstRowList.add(String.valueOf(mouth));
            }
            Object[] firstRow = firstRowList.toArray();
            results.add(firstRow);

            // 后续行：['channel1', 10, 5, 20, 25] 等
            for (Map.Entry<String, List<Integer>> entry : channelDataMap.entrySet()) {
                String channel = entry.getKey();
                List<Integer> activities = entry.getValue();
                List<Object> rowList = new ArrayList<>();
                rowList.add(channel);
                // 按 mouth 的顺序填充 activity 值
                for (int mouth : sortedMouths) {
                    int index = sortedMouths.indexOf(mouth);
                    if (index < activities.size()) {
                        rowList.add(activities.get(index));
                    } else {
                        rowList.add(0); // 如果没有对应 mouth 的 activity 值，用 0 填充
                    }
                }
                Object[] row = rowList.toArray();
                results.add(row);
            }

        } catch (Exception e) {
            e.printStackTrace();
        }

        return results;
    }

    public static List<Object[]> queryAgeGoodData() {
        List<Object[]> results = new ArrayList<>();
        String query = "SELECT age, " +
                "SUM(savingsCount) AS sum_savingsCount, " +
                "SUM(loansCount) AS sum_loansCount, " +
                "SUM(investmentsCount) AS sum_investmentsCount, " +
                "SUM(paymentsCount) AS sum_paymentsCount, " +
                "SUM(othersCount) AS sum_othersCount " +
                "FROM agegood GROUP BY age ORDER BY age";
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            List<Object> savings = new ArrayList<>();
            List<Object> loans = new ArrayList<>();
            List<Object> investments = new ArrayList<>();
            List<Object> payments = new ArrayList<>();
            List<Object> others = new ArrayList<>();

            while (rs.next()) {
                savings.add(rs.getObject("sum_savingsCount"));
                loans.add(rs.getObject("sum_loansCount"));
                investments.add(rs.getObject("sum_investmentsCount"));
                payments.add(rs.getObject("sum_paymentsCount"));
                others.add(rs.getObject("sum_othersCount"));
            }

            rs.close();
            stmt.close();
            conn.close();

            results.add(savings.toArray());
            results.add(loans.toArray());
            results.add(investments.toArray());
            results.add(payments.toArray());
            results.add(others.toArray());

        } catch (Exception e) {
            e.printStackTrace();
        }
        return results;
    }

    // 新增方法来查询 mysql 的 province 表的数据
    public static Map<String, Object> queryProvinceData() {
        List<Object[]> results = new ArrayList<>();
        String query = "SELECT province, SUM(activeCount) AS total_activeCount " +
                "FROM province GROUP BY province " +
                "HAVING SUM(activeCount) > 0 " +
                "ORDER BY total_activeCount DESC LIMIT 10";
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            while (rs.next()) {
                String province = rs.getString("province");
                if (province != null) {
                    province = province.replace("\"", "").trim();
                }
                Object[] row = {
                        province,
                        rs.getInt("total_activeCount")
                };
                results.add(row);
            }
            rs.close();
            stmt.close();
            conn.close();
        } catch (Exception e) {
            e.printStackTrace();
        }

        // 转换为前端所需格式
        Map<String, Object> frontendData = new HashMap<>();
        List<String> legendData = new ArrayList<>();
        List<Map<String, Object>> seriesData = new ArrayList<>();

        for (Object[] row : results) {
            String province = (String) row[0];
            int activeCount = (int) row[1];
            legendData.add(province);
            Map<String, Object> dataItem = new HashMap<>();
            dataItem.put("name", province);
            dataItem.put("value", activeCount);
            seriesData.add(dataItem);
        }

        frontendData.put("legendData", legendData);
        frontendData.put("seriesData", seriesData);

        return frontendData;
    }

//    @Test
    // 新增方法来查询 mysql 的 sexgood 表的数据
    public static List<Map<String, Object>> querySexGoodData() {
//        public void querySexGoodData(){
        List<Map<String, Object>> resultList = new ArrayList<>();
        // 初始化 dataset1 和 dataset2
        Map<String, Object> dataset1 = new HashMap<>();
        dataset1.put("id", "dataset1");
        List<List<Object>> source1 = new ArrayList<>();
        dataset1.put("source", source1);

        Map<String, Object> dataset2 = new HashMap<>();
        dataset2.put("id", "dataset2");
        List<List<Object>> source2 = new ArrayList<>();
        dataset2.put("source", source2);

        resultList.add(dataset1);
        resultList.add(dataset2);

        String query = "SELECT sex, mouth, savingsCount, loansCount, investmentsCount, paymentsCount, othersCount FROM sexgood";
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            // 用于存储每个 sex 对应的月份
            Map<String, Set<Integer>> sexMonthsMap = new HashMap<>();
            // 用于存储每个 sex 对应的各项计数
            Map<String, List<List<Integer>>> sexDataMap = new HashMap<>();

            while (rs.next()) {
                String sex = rs.getString("sex");
                int mouth = rs.getInt("mouth");
                int savingsCount = rs.getInt("savingsCount");
                int loansCount = rs.getInt("loansCount");
                int investmentsCount = rs.getInt("investmentsCount");
                int paymentsCount = rs.getInt("paymentsCount");
                int othersCount = rs.getInt("othersCount");

                // 存储月份
                sexMonthsMap.computeIfAbsent(sex, k -> new HashSet<>()).add(mouth);

                // 存储各项计数
                List<List<Integer>> dataList = sexDataMap.computeIfAbsent(sex, k -> new ArrayList<>());
                dataList.add(Arrays.asList(savingsCount, loansCount, investmentsCount, paymentsCount, othersCount));
            }

            rs.close();
            stmt.close();
            conn.close();

            // 处理 dataset1（女性数据）
            if (sexMonthsMap.containsKey("V")) {
                Set<Integer> femaleMonths = sexMonthsMap.get("V");
                List<Integer> sortedFemaleMonths = new ArrayList<>(femaleMonths);
                Collections.sort(sortedFemaleMonths);

                // 第一行：['product', '月份1', '月份2', ...]
                List<Object> firstRow = new ArrayList<>();
                firstRow.add("product");
                for (Integer month : sortedFemaleMonths) {
                    firstRow.add(month.toString());
                }
                source1.add(firstRow);

                String[] productNames = {"存款和储蓄", "贷款和信贷", "投资和理财", "其他金融", "支付和交易"};
                List<List<Integer>> femaleDataList = sexDataMap.get("V");
                for (int i = 0; i < productNames.length; i++) {
                    List<Object> row = new ArrayList<>();
                    row.add(productNames[i]);
                    for (int j = 0; j < femaleDataList.size(); j++) {
                        row.add(femaleDataList.get(j).get(i));
                    }
                    source1.add(row);
                }
            }

            // 处理 dataset2（男性数据）
            if (sexMonthsMap.containsKey("H")) {
                Set<Integer> maleMonths = sexMonthsMap.get("H");
                List<Integer> sortedMaleMonths = new ArrayList<>(maleMonths);
                Collections.sort(sortedMaleMonths);

                // 第一行：['product', '月份1', '月份2', ...]
                List<Object> firstRow = new ArrayList<>();
                firstRow.add("product");
                for (Integer month : sortedMaleMonths) {
                    firstRow.add(month.toString());
                }
                source2.add(firstRow);

                String[] productNames = {"存款和储蓄", "贷款和信贷", "投资和理财", "其他金融", "支付和交易"};
                List<List<Integer>> maleDataList = sexDataMap.get("H");
                for (int i = 0; i < productNames.length; i++) {
                    List<Object> row = new ArrayList<>();
                    row.add(productNames[i]);
                    for (int j = 0; j < maleDataList.size(); j++) {
                        row.add(maleDataList.get(j).get(i));
                    }
                    source2.add(row);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
        return resultList;
//        System.out.println(resultList);
    }


    // 新增方法来查询 mysql 的 incomegood 表的数据
    public static List<Object[]> queryIncomeGoodData() {
        List<Object[]> results = new ArrayList<>();
        String query = "SELECT income, " +
                "SUM(savingsCount) AS sum_savingsCount, " +
                "SUM(loansCount) AS sum_loansCount, " +
                "SUM(investmentsCount) AS sum_investmentsCount, " +
                "SUM(paymentsCount) AS sum_paymentsCount, " +
                "SUM(othersCount) AS sum_othersCount " +
                "FROM incomegood GROUP BY income ORDER BY income";
        try {
            Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery(query);

            List<Object> savings = new ArrayList<>();
            List<Object> loans = new ArrayList<>();
            List<Object> investments = new ArrayList<>();
            List<Object> payments = new ArrayList<>();
            List<Object> others = new ArrayList<>();

            while (rs.next()) {
                String incomeStr = rs.getString("income");
                int income = convertIncomeToNumber(incomeStr);
                savings.add(new Object[]{income, rs.getInt("sum_savingsCount")});
                loans.add(new Object[]{income, rs.getInt("sum_loansCount")});
                investments.add(new Object[]{income, rs.getInt("sum_investmentsCount")});
                payments.add(new Object[]{income, rs.getInt("sum_paymentsCount")});
                others.add(new Object[]{income, rs.getInt("sum_othersCount")});
            }

            rs.close();
            stmt.close();
            conn.close();

            if (!savings.isEmpty()) results.add(savings.toArray());
            if (!loans.isEmpty()) results.add(loans.toArray());
            if (!investments.isEmpty()) results.add(investments.toArray());
            if (!payments.isEmpty()) results.add(payments.toArray());
            if (!others.isEmpty()) results.add(others.toArray());

        } catch (Exception e) {
            e.printStackTrace();
        }
        return results;
    }


    // 辅助方法，将 income 字符串转换为对应的数字
    private static int convertIncomeToNumber(String incomeStr) {
        if (incomeStr == null) {
            return 0;
        }
        // 去除可能的空格
        incomeStr = incomeStr.trim();
        if (incomeStr.contains("-")) {
            // 处理类似 "0-30000" 的格式
            String[] parts = incomeStr.split("-");
            if (parts.length == 2) {
                try {
                    return Integer.parseInt(parts[1]);
                } catch (NumberFormatException e) {
                    // 处理转换失败的情况
                    return 0;
                }
            }
        } else {
            try {
                // 尝试直接转换为数字
                return Integer.parseInt(incomeStr);
            } catch (NumberFormatException e) {
                // 处理转换失败的情况
                return 0;
            }
        }
        return 0;
    }

}



