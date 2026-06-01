package sparktest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.*;
import scala.Tuple2;
import scala.Tuple6;
import scala.Tuple7;
import scala.Tuple4;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class need4 {
    private static final String HIVE_DRIVER = "org.apache.hive.jdbc.HiveDriver";
    private static final String HIVE_URL = config.AppConfig.getHiveJdbcUrl();
    private static final String USER = config.AppConfig.getHiveUser();
    private static final String PASSWORD = config.AppConfig.getHivePassword();

    public static void main(String[] args) throws InterruptedException {
        //local[*]
//        SparkConf conf = new SparkConf().setAppName("SparkStreaming").setMaster(config.AppConfig.getSparkMaster());
        long startTime = System.currentTimeMillis(); // 记录开始时间
        SparkConf conf = new SparkConf().setAppName("SparkStreaming4").setMaster(config.AppConfig.getSparkMaster());
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Duration.apply(config.AppConfig.getSparkBatchIntervalMs()));

        ArrayList<String> topics = new ArrayList<>();
        topics.add(config.AppConfig.getKafkaTopic());

        // 封装kafka参数
        HashMap<String, Object> kafkaParams = new HashMap<>();
        kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.AppConfig.getKafkaBootstrapServers());
        kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need4");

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
//                    System.out.println("Kafka TopicPartition class loaded successfully in Executor: " + topicPartitionClass.getName());
                } catch (ClassNotFoundException e) {
//                    System.err.println("Kafka TopicPartition class NOT loaded in Executor!");
                    e.printStackTrace();
                }
                return consumerRecord.value();
            }
        });

        // 过滤掉表头
        JavaDStream<String> dataStream = map.filter(line -> !line.startsWith("fecha_dato"));


//
        // 定义一个线程安全的计数器
        AtomicLong totalCount = new AtomicLong(0);


        // 统计每个批次（每秒）接收的数据条数
        dataStream.foreachRDD(rdd -> {
            long batchCount = rdd.count();
            totalCount.addAndGet(batchCount);
            long currentTime = System.currentTimeMillis();
            long elapsedTime = currentTime - startTime;
            System.out.println("第 " + (elapsedTime / 1000) + " 秒接收的数据条数：" + batchCount);
        });

        JavaPairDStream<String, String> productUsageStream = dataStream.mapToPair(new PairFunction<String, String, String>() {
            @Override
            public Tuple2<String, String> call(String line) throws Exception {
                String[] parts = line.split(",");
                // 跳过表头行
                if (parts[0].equals("fecha_dato")) {
                    return new Tuple2<>("", "");
                }
                String ncodpers = parts[1];
                StringBuilder productNumbers = new StringBuilder();

                // 产品列的起始索引
                int startIndex = 22;
                for (int i = 0; i < 24; i++) {
                    if (parts.length > startIndex + i && !parts[startIndex + i].equals("0") && !parts[startIndex + i].equals("0.0")) {
                        if (productNumbers.length() > 0) {
                            productNumbers.append(".");
                        }
                        productNumbers.append(i + 1);
                    }
                }

                return new Tuple2<>(ncodpers, productNumbers.toString());
            }
        });
        System.out.println("统计每个用户使用的产品种类");
// 输出结果
        productUsageStream.print();
        // 将 productUsageStream 存入数据库
        productUsageStream.foreachRDD(rdd -> {
            rdd.foreachPartition(partitionOfRecords -> {
                while (partitionOfRecords.hasNext()) {
                    Tuple2<String, String> record = partitionOfRecords.next();
                    String customerId = record._1();
                    String sale = record._2();
                    // 调用 MySQLDBUtils 中的插入方法
                    MySQLDBUtils.insertNeed4Data(customerId, sale);
                }
            });
        });


        // 检查是否已经消费完所有 Kafka 数据
        directStream.foreachRDD(rdd -> {
            OffsetRange[] offsetRanges = ((HasOffsetRanges) rdd.rdd()).offsetRanges();
            boolean allDataConsumed = true;

            // 创建一个新的 Kafka 消费者来获取结束偏移量
            org.apache.kafka.clients.consumer.KafkaConsumer<String, String> kafkaConsumer =
                    new org.apache.kafka.clients.consumer.KafkaConsumer<>(kafkaParams);
            List<TopicPartition> partitions = new ArrayList<>();
            for (OffsetRange offsetRange : offsetRanges) {
                partitions.add(new TopicPartition(offsetRange.topic(), offsetRange.partition()));
            }
            kafkaConsumer.assign(partitions);
            Map<TopicPartition, Long> endOffsets = kafkaConsumer.endOffsets(partitions);

            for (OffsetRange offsetRange : offsetRanges) {
                TopicPartition topicPartition = new TopicPartition(offsetRange.topic(), offsetRange.partition());
                long endOffset = endOffsets.get(topicPartition);
                if (offsetRange.untilOffset() < endOffset) {
                    allDataConsumed = false;
                    break;
                }
            }
            kafkaConsumer.close();

            if (allDataConsumed) {
                System.out.println("所有 Kafka 数据已消费完毕，即将停止 Streaming 上下文");
                long endTime = System.currentTimeMillis();
                long totalTime = endTime - startTime;
                System.out.println("接收完 Kafka 所有数据的总时间：" + totalTime + " 毫秒");
                System.out.println("从 Kafka 接收的总数据条数：" + totalCount.get());
//                jssc.stop(true, true);
            }
        });
        jssc.start();
        jssc.awaitTermination();
//        long endTime = System.currentTimeMillis();
//
//        long totalTime = endTime - startTime;
//        System.out.println("接收完Kafka所有数据的总时间：" + totalTime + " 毫秒");
//        System.out.println("从 Kafka 接收的总数据条数：" + totalCount.get());
    }


}
