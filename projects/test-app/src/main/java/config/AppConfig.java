package config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public final class AppConfig {
    private static final Properties PROPERTIES = new Properties();

    static {
        try (InputStream inputStream = AppConfig.class.getClassLoader().getResourceAsStream("app.properties")) {
            if (inputStream != null) {
                PROPERTIES.load(inputStream);
            }
        } catch (IOException e) {
            throw new ExceptionInInitializerError("Failed to load app.properties: " + e.getMessage());
        }
    }

    private AppConfig() {
    }

    public static String getKafkaBootstrapServers() {
        return get("kafka.bootstrap.servers", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    public static String getKafkaTopic() {
        return get("kafka.topic", "KAFKA_TOPIC", "spark");
    }

    public static String getKafkaProducerAcks() {
        return get("kafka.producer.acks", "KAFKA_PRODUCER_ACKS", "all");
    }

    public static int getKafkaProducerRetries() {
        return getInt("kafka.producer.retries", "KAFKA_PRODUCER_RETRIES", 1);
    }

    public static int getKafkaProducerBatchSize() {
        return getInt("kafka.producer.batch.size", "KAFKA_PRODUCER_BATCH_SIZE", 16384);
    }

    public static int getKafkaProducerLingerMs() {
        return getInt("kafka.producer.linger.ms", "KAFKA_PRODUCER_LINGER_MS", 1);
    }

    public static int getKafkaProducerBufferMemory() {
        return getInt("kafka.producer.buffer.memory", "KAFKA_PRODUCER_BUFFER_MEMORY", 33554432);
    }

    public static String getKafkaProducerCompressionType() {
        return get("kafka.producer.compression.type", "KAFKA_PRODUCER_COMPRESSION_TYPE", "none");
    }

    public static String getMysqlUrl() {
        return get("mysql.url", "MYSQL_URL", "jdbc:mysql://localhost:3306/spark");
    }

    public static String getMysqlUser() {
        return get("mysql.user", "MYSQL_USER", "root");
    }

    public static String getMysqlPassword() {
        return get("mysql.password", "MYSQL_PASSWORD", "lucky");
    }

    public static String getHiveJdbcUrl() {
        return get("hive.jdbc.url", "HIVE_JDBC_URL", "jdbc:hive2://localhost:10000/test");
    }

    public static String getHiveUser() {
        return get("hive.user", "HIVE_USER", "");
    }

    public static String getHivePassword() {
        return get("hive.password", "HIVE_PASSWORD", "");
    }

    public static String getSparkMaster() {
        return get("spark.master", "SPARK_MASTER", "local[*]");
    }

    public static int getSparkBatchIntervalMs() {
        return getInt("spark.batch.interval.ms", "SPARK_BATCH_INTERVAL_MS", 1000);
    }

    public static String getCsvDataDir() {
        return get("data.csv.dir", "CSV_DATA_DIR", "../../data/bank-csv");
    }

    public static String getCsvEncoding() {
        return get("data.csv.encoding", "CSV_ENCODING", "GBK");
    }

    public static int getHiveHttpPort() {
        return getInt("server.hive.port", "SERVER_HIVE_PORT", 8081);
    }

    public static int getMysqlHttpPort() {
        return getInt("server.mysql.port", "SERVER_MYSQL_PORT", 8082);
    }

    private static String get(String key, String envKey, String defaultValue) {
        String envValue = System.getenv(envKey);
        if (envValue != null && !envValue.trim().isEmpty()) {
            return envValue.trim();
        }

        String propertyValue = PROPERTIES.getProperty(key);
        if (propertyValue != null && !propertyValue.trim().isEmpty()) {
            return propertyValue.trim();
        }

        return defaultValue;
    }

    private static int getInt(String key, String envKey, int defaultValue) {
        return Integer.parseInt(get(key, envKey, String.valueOf(defaultValue)));
    }
}
