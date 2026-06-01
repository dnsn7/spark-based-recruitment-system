package LinkDataBase;

import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class MySqlQuery {

    private static final String HIVE_JDBC_URL = config.AppConfig.getMysqlUrl();
    private static final String HIVE_USER = config.AppConfig.getMysqlUser();
    private static final String HIVE_PASSWORD = config.AppConfig.getMysqlPassword();

    public static List<Map<String, Object>> queryDataByName(String name) {
        List<Map<String, Object>> resultList = new ArrayList<>();
        String query = "SELECT * FROM need4 WHERE customer_id = ?";

        try (Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
             PreparedStatement stmt = conn.prepareStatement(query)) {

            stmt.setString(1, name);
            ResultSet rs = stmt.executeQuery();

            ResultSetMetaData metaData = rs.getMetaData();
            int columnCount = metaData.getColumnCount();

            while (rs.next()) {
                Map<String, Object> row = new HashMap<>();
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    Object value = rs.getObject(i);
                    row.put(columnName, value);
                }
                resultList.add(row);
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return resultList;
    }

    /**
     * 根据输入的 id 查询对应的 sale 值，并找出包含 sale 中数字的其他记录
     * @param id 输入的 id
     * @return 包含匹配结果的列表
     */
    public static List<String> querySaleById(String id) {
        List<String> result = new ArrayList<>();
        String querySale = "SELECT sale FROM need4 WHERE customer_id = ?";
        String queryAll = "SELECT customer_id, sale FROM need4";

        try (Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
             PreparedStatement stmtSale = conn.prepareStatement(querySale);
             PreparedStatement stmtAll = conn.prepareStatement(queryAll)) {

            // 查询输入 id 对应的 sale 值
            stmtSale.setString(1, id);
            ResultSet rsSale = stmtSale.executeQuery();
            String targetSale = null;
            if (rsSale.next()) {
                targetSale = rsSale.getString("sale");
            }

            if (targetSale != null) {
                // 拆分 targetSale 为数字数组
                String[] targetNumbers = targetSale.split("\\.");

                // 查询所有记录
                ResultSet rsAll = stmtAll.executeQuery();
                while (rsAll.next()) {
                    String currentId = rsAll.getString("customer_id");
                    String currentSale = rsAll.getString("sale");
                    if (!currentId.equals(id)) {
                        for (String num : targetNumbers) {
                            if (currentSale.contains(num)) {
                                // 拆分当前 sale 并移除已匹配的数字
                                String[] currentNumbers = currentSale.split("\\.");
                                for (String currentNum : currentNumbers) {
                                    if (!num.equals(currentNum)) {
                                        result.add(currentNum);
                                    }
                                }
                                break;
                            }
                        }
                    }
                }
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return result;
    }


    /**
     * 根据输入的年龄查询对应的排名最多的字段
     * @param age 输入的年龄
     * @return 包含匹配结果的列表
     */
    public static List<String> queryByAge(String age) {
        List<String> result = new ArrayList<>();
        String ageRange = getAgeRange(age);
        String query = "SELECT savingsCount, loansCount, investmentsCount, paymentsCount, othersCount " +
                "FROM agegood WHERE age = ?";

        try (Connection conn = DriverManager.getConnection(HIVE_JDBC_URL, HIVE_USER, HIVE_PASSWORD);
             PreparedStatement stmt = conn.prepareStatement(query)) {

            stmt.setString(1, ageRange);
            ResultSet rs = stmt.executeQuery();

            if (rs.next()) {
                int savingsCount = rs.getInt("savingsCount");
                int loansCount = rs.getInt("loansCount");
                int investmentsCount = rs.getInt("investmentsCount");
                int paymentsCount = rs.getInt("paymentsCount");
                int othersCount = rs.getInt("othersCount");

                // 找出最大值
                int maxCount = Math.max(savingsCount, Math.max(loansCount, Math.max(investmentsCount, Math.max(paymentsCount, othersCount))));

                // 根据最大值返回对应的字段
                if (maxCount == savingsCount) {
                    result.add("活期账户（Current Account）");
                    result.add("通知存款账户（Notice Deposit Account）");
                    result.add("定期存款（Term Deposit）");
                    result.add("工资账户（Payroll Account）");
                    result.add("养老金账户（Pension Account）");
                } else if (maxCount == loansCount) {
                    result.add("储蓄贷款（Savings Loan）");
                    result.add("担保（Surety）");
                    result.add("住房贷款（Mortgage）");
                    result.add("个人贷款（Personal Loan）");
                    result.add("收款服务（Collection Services）");
                } else if (maxCount == investmentsCount) {
                    result.add("基金（Funds）");
                    result.add("养老金计划（Pension Plan）");
                    result.add("证券（Securities）");
                    result.add("电子货币（Electronic Currency）");
                } else if (maxCount == paymentsCount) {
                    result.add("信用卡（Credit Card）");
                    result.add("账单支付（Bill Payment）");
                    result.add("消费信贷（Consumer Credit）");
                    result.add("电子支付（Electronic Payment）");
                    result.add("延迟支付（Deferred Payment）");
                } else if (maxCount == othersCount) {
                    result.add("房屋贷款（Home Loan）");
                    result.add("司法账户（Judicial Account）");
                    result.add("多币种账户（Multi-Currency Account）");
                    result.add("运营账户（Operational Account）");
                    result.add("支付平台账户（Payment Platform Account）");
                }
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }

        return result;
    }

    /**
     * 根据输入的年龄获取对应的年龄段
     * @param age 输入的年龄
     * @return 对应的年龄段
     */
    private static String getAgeRange(String age) {
        int ageValue = Integer.parseInt(age);
        if (ageValue >= 20 && ageValue <= 25) {
            return "20-25";
        } else if (ageValue >= 26 && ageValue <= 30) {
            return "26-30";
        } else if (ageValue >= 31 && ageValue <= 35) {
            return "31-35";
        } else if (ageValue >= 36 && ageValue <= 40) {
            return "36-40";
        } else if (ageValue >= 41 && ageValue <= 45) {
            return "41-45";
        } else if (ageValue >= 46 && ageValue <= 50) {
            return "46-50";
        } else if (ageValue >= 51 && ageValue <= 55) {
            return "51-55";
        } else if (ageValue > 55) {
            return "56+";
        }
        // 不在上述年龄段范围内
        return null;
    }



}
