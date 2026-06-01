package sparktest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.*;
import scala.Tuple2;
import scala.Tuple7;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class need5 {

    public static void main(String[] args) throws InterruptedException {
//        long startTime = System.currentTimeMillis(); // 记录开始时间
        SparkConf conf = new SparkConf().setAppName("SparkStreaming").setMaster(config.AppConfig.getSparkMaster());
        conf.set("spark.streaming.backpressure.enabled", "true");
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Duration.apply(1000));

        ArrayList<String> topics = new ArrayList<>();
        topics.add(config.AppConfig.getKafkaTopic());

        // 封装kafka参数
        HashMap<String, Object> kafkaParams = new HashMap<>();
        kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.AppConfig.getKafkaBootstrapServers());
        kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need5");
        kafkaParams.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 设置fetch.max.bytes
        kafkaParams.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 8 * 1024 * 1024);
        // 设置fetch.min.bytes
        kafkaParams.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1048576);
        // 设置fetch.max.wait.ms
        kafkaParams.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 1000);


        JavaInputDStream<ConsumerRecord<String, String>> directStream = KafkaUtils.createDirectStream(
                jssc,
                LocationStrategies.PreferBrokers(),
                ConsumerStrategies.Subscribe(topics, kafkaParams)
        );

        JavaDStream<String> map = directStream.map(new Function<ConsumerRecord<String, String>, String>() {
            @Override
            public String call(ConsumerRecord<String, String> consumerRecord) throws Exception {
                try {
                    Class<?> topicPartitionClass = Class.forName("org.apache.kafka.common.TopicPartition");
                } catch (ClassNotFoundException e) {
                    e.printStackTrace();
                }
                return consumerRecord.value();
            }
        });

        // 过滤掉表头
        JavaDStream<String> dataStream = map.filter(line -> !line.startsWith("fecha_dato"));
        // 加入缓存机制
//        dataStream.cache();
        // 定义一个线程安全的计数器
//        AtomicLong totalCount = new AtomicLong(0);
//
////         统计每个批次（每秒）接收的数据条数
//        dataStream.foreachRDD(rdd -> {
//            long batchCount = rdd.count();
//            totalCount.addAndGet(batchCount);
//            long currentTime = System.currentTimeMillis();
//            long elapsedTime = currentTime - startTime;
//            System.out.println("第 " + (elapsedTime / 1000) + " 秒接收的数据条数：" + batchCount);
//        });

        // 高风险需求
        JavaDStream<Tuple7<Long, Integer, Double, Integer, Boolean, Boolean, String>> resultStream1 = dataStream.map(new Function<String, Tuple7<Long, Integer, Double, Integer, Boolean, Boolean, String>>() {
            @Override
            public Tuple7<Long, Integer, Double, Integer, Boolean, Boolean, String> call(String line) throws Exception {
                String[] parts = line.split(",");
                // 提取客户 ID
                long customerId = Long.parseLong(parts[1].trim());
                // 调整年龄字段索引
                int age = Integer.parseInt(parts[5].trim());
                double income = 0;
                int activity = 1;
                boolean hasLoanService = true;
                boolean hasCreditCard = true;
                // 调整收入字段索引
                try {
                    income = parts[20].trim().isEmpty() ? 0 : Double.parseDouble(parts[20].trim());
                } catch (Exception e) {
                    income = 122179;
                }
                // 调整活跃度字段索引
                try {
                    activity = (int) Double.parseDouble(parts[19].trim());
                } catch (NumberFormatException e) {
                    activity = 1;
                }
                // 调整贷款服务相关字段索引
                try {
                    hasLoanService = !parts[24].trim().equals("0") || !parts[25].trim().equals("0") || !parts[36].trim().equals("0") || !parts[38].trim().equals("0") || !parts[39].trim().equals("0");
                } catch (Exception e) {
                    hasLoanService = true;
                }
                // 调整信用卡字段索引
                try {
                    hasCreditCard = parts[40].trim().equals("1");
                } catch (Exception e) {
                    hasCreditCard = true;
                }

                double riskScore = calculateRiskScore(age, income, activity, hasLoanService, hasCreditCard);
                String riskLevel;
                if (riskScore >= 0.6) {
                    riskLevel = "3";
                } else if (riskScore >= 0.4) {
                    riskLevel = "2";
                } else {
                    riskLevel = "1";
                }

                return new Tuple7<>(customerId, age, income, activity, hasLoanService, hasCreditCard, riskLevel);
            }
        });

        System.out.println("高风险需求");
        resultStream1.print();
        // 将结果存入 MySQL 数据库
        resultStream1.foreachRDD(rdd -> {
            rdd.foreachPartition(partitionOfRecords -> {
                while (partitionOfRecords.hasNext()) {
                    Tuple7<Long, Integer, Double, Integer, Boolean, Boolean, String> record = partitionOfRecords.next();
                    MySQLDBUtils.insertRiskData(record);
                }
            });
        });

        jssc.start();
        jssc.awaitTermination();
    }

    private static double calculateRiskScore(int age, double income, int activity, boolean hasLoanService, boolean hasCreditCard) {
        // 权重分配（根据数据特点调整）
        double ageWeight = 0.3;  // 年龄权重
        double incomeWeight = 0.4;  // 收入权重
        double activityWeight = 0.1;  // 客户活跃度权重
        double loanWeight = 0.1;  // 是否有贷款服务权重
        double creditCardWeight = 0.1;  // 是否有信用卡权重

        // 年龄得分（根据年龄分段调整）
        double ageScore;
        if (age < 25) {
            ageScore = 0.9;  // 年轻客户风险较高
        } else if (age < 40) {
            ageScore = 0.5;  // 中年客户风险中等
        } else {
            ageScore = 0.1;  // 老年客户风险较低
        }

        // 收入得分（根据收入分段调整）
        double incomeScore;
        if (income < 20000) {
            incomeScore = 0.9;  // 低收入客户风险较高
        } else if (income < 50000) {
            incomeScore = 0.5;  // 中等收入客户风险中等
        } else {
            incomeScore = 0.1;  // 高收入客户风险较低
        }

        // 活跃度得分（根据客户是否活跃调整）
        double activityScore = activity == 1 ? 0.1 : 0.9;  // 活跃客户风险较低

        // 贷款服务得分（根据是否有贷款服务调整）
        double loanScore = hasLoanService ? 0.9 : 0.1;  // 有贷款服务风险较高

        // 信用卡得分（根据是否有信用卡调整）
        double creditCardScore = hasCreditCard ? 0.9 : 0.1;  // 有信用卡风险较高

        // 计算风险得分
        return ageScore * ageWeight + incomeScore * incomeWeight + activityScore * activityWeight + loanScore * loanWeight + creditCardScore * creditCardWeight;
    }
}
