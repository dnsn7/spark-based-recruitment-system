package sparktest;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import scala.Tuple7;

public class MySQLDBUtils {
    // MySQL 数据库连接信息
    private static final String MYSQL_URL = config.AppConfig.getMysqlUrl();
    private static final String MYSQL_USER = config.AppConfig.getMysqlUser();
    private static final String MYSQL_PASSWORD = config.AppConfig.getMysqlPassword();

    // 插入数据到 MySQL 的方法，若 customer_id 重复则更新
    public static void insertRiskData(Tuple7<Long, Integer, Double, Integer, Boolean, Boolean, String> record) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO risk (customer_id, age, income, activity, has_loan_service, has_credit_card, risk_level) " +
                    "VALUES (?,?,?,?,?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "age = VALUES(age), " +
                    "income = VALUES(income), " +
                    "activity = VALUES(activity), " +
                    "has_loan_service = VALUES(has_loan_service), " +
                    "has_credit_card = VALUES(has_credit_card), " +
                    "risk_level = VALUES(risk_level)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setLong(1, record._1());
            preparedStatement.setInt(2, record._2());
            preparedStatement.setDouble(3, record._3());
            preparedStatement.setInt(4, record._4());
            preparedStatement.setBoolean(5, record._5());
            preparedStatement.setBoolean(6, record._6());
            preparedStatement.setString(7, record._7());
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }

    // 新增方法：插入 agegood 表数据
    public static void insertAgeGoodData(String age, int month, int savingsCount, int loansCount, int investmentsCount, int paymentsCount, int othersCount) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO agegood (age, mouth, savingsCount, loansCount, investmentsCount, paymentsCount, othersCount) " +
                    "VALUES (?,?,?,?,?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "savingsCount = VALUES(savingsCount), " +
                    "loansCount = VALUES(loansCount), " +
                    "investmentsCount = VALUES(investmentsCount), " +
                    "paymentsCount = VALUES(paymentsCount), " +
                    "othersCount = VALUES(othersCount)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, age);
            preparedStatement.setInt(2, month);
            preparedStatement.setInt(3, savingsCount);
            preparedStatement.setInt(4, loansCount);
            preparedStatement.setInt(5, investmentsCount);
            preparedStatement.setInt(6, paymentsCount);
            preparedStatement.setInt(7, othersCount);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }

    // 新增方法：插入 incomegood 表数据
    public static void insertIncomeGoodData(String income, int month, int savingsCount, int loansCount, int investmentsCount, int paymentsCount, int othersCount) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO incomegood (income, mouth, savingsCount, loansCount, investmentsCount, paymentsCount, othersCount) " +
                    "VALUES (?,?,?,?,?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "savingsCount = VALUES(savingsCount), " +
                    "loansCount = VALUES(loansCount), " +
                    "investmentsCount = VALUES(investmentsCount), " +
                    "paymentsCount = VALUES(paymentsCount), " +
                    "othersCount = VALUES(othersCount)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, income);
            preparedStatement.setInt(2, month);
            preparedStatement.setInt(3, savingsCount);
            preparedStatement.setInt(4, loansCount);
            preparedStatement.setInt(5, investmentsCount);
            preparedStatement.setInt(6, paymentsCount);
            preparedStatement.setInt(7, othersCount);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


    // 新增方法：插入 sexgood 表数据
    public static void insertSexGoodData(String sex, int month, int savingsCount, int loansCount, int investmentsCount, int paymentsCount, int othersCount) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO sexgood (sex, mouth, savingsCount, loansCount, investmentsCount, paymentsCount, othersCount) " +
                    "VALUES (?,?,?,?,?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "savingsCount = VALUES(savingsCount), " +
                    "loansCount = VALUES(loansCount), " +
                    "investmentsCount = VALUES(investmentsCount), " +
                    "paymentsCount = VALUES(paymentsCount), " +
                    "othersCount = VALUES(othersCount)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, sex);
            preparedStatement.setInt(2, month);
            preparedStatement.setInt(3, savingsCount);
            preparedStatement.setInt(4, loansCount);
            preparedStatement.setInt(5, investmentsCount);
            preparedStatement.setInt(6, paymentsCount);
            preparedStatement.setInt(7, othersCount);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


    // 新增方法：插入 province 表数据
    public static void insertProvinceData(String province, int month, int activeCount) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO province (province, mouth, activeCount) " +
                    "VALUES (?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "activeCount = VALUES(activeCount)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, province);
            preparedStatement.setInt(2, month);
            preparedStatement.setInt(3, activeCount);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


    // 新增方法：插入 channel 表数据
    public static void insertChannelData(String channel, int month, int activity, double income) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO channel (channel, mouth, activity, income) " +
                    "VALUES (?,?,?,?) " +
                    "ON DUPLICATE KEY UPDATE " +
                    "activity = VALUES(activity), " +
                    "income = VALUES(income)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, channel);
            preparedStatement.setInt(2, month);
            preparedStatement.setInt(3, activity);
            preparedStatement.setDouble(4, income);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


    // 新增方法：插入 need4 表数据
    public static void insertNeed4Data(String customerId, String sale) {
        Connection connection = null;
        PreparedStatement preparedStatement = null;
        try {
            // 加载 MySQL 驱动
            Class.forName("com.mysql.cj.jdbc.Driver");
            // 建立数据库连接
            connection = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
            // 定义 SQL 插入语句，使用 INSERT ... ON DUPLICATE KEY UPDATE
            String insertQuery = "INSERT INTO need4 (customer_id, sale) VALUES (?,?) ON DUPLICATE KEY UPDATE sale = VALUES(sale)";
            preparedStatement = connection.prepareStatement(insertQuery);
            // 设置参数
            preparedStatement.setString(1, customerId);
            preparedStatement.setString(2, sale);
            // 执行插入或更新操作
            preparedStatement.executeUpdate();
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        } finally {
            try {
                if (preparedStatement != null) {
                    preparedStatement.close();
                }
                if (connection != null) {
                    connection.close();
                }
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


}
