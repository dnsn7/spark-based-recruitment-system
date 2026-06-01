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

public class need2 {
    private static final String HIVE_DRIVER = "org.apache.hive.jdbc.HiveDriver";
    private static final String HIVE_URL = config.AppConfig.getHiveJdbcUrl();
    private static final String USER = config.AppConfig.getHiveUser();
    private static final String PASSWORD = config.AppConfig.getHivePassword();

    public static void main(String[] args) throws InterruptedException {
        //local[*]
//        SparkConf conf = new SparkConf().setAppName("SparkStreaming").setMaster(config.AppConfig.getSparkMaster());
        long startTime = System.currentTimeMillis(); // 记录开始时间
        SparkConf conf = new SparkConf().setAppName("SparkStreaming2").setMaster(config.AppConfig.getSparkMaster());
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Duration.apply(config.AppConfig.getSparkBatchIntervalMs()));

        ArrayList<String> topics = new ArrayList<>();
        topics.add(config.AppConfig.getKafkaTopic());

        // 封装kafka参数
        HashMap<String, Object> kafkaParams = new HashMap<>();
        kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.AppConfig.getKafkaBootstrapServers());
        kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need2");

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

        // 定义一个线程安全的计数器
        AtomicLong totalCount = new AtomicLong(0);

        // 统计每个 RDD 中的数据条数并累加到计数器中
        dataStream.foreachRDD(rdd -> {
            long count = rdd.count();
            totalCount.addAndGet(count);
        });

//
        // 统计各月每个省份活跃客户数量
        JavaPairDStream<Tuple2<String, Integer>, Integer> activeCustomerCountStream = dataStream.mapToPair(new PairFunction<String, Tuple2<String, Integer>, Integer>() {
            @Override
            public Tuple2<Tuple2<String, Integer>, Integer> call(String line) throws Exception {
                String[] parts = line.split(",");
                String province = parts[18];
                int month = Integer.parseInt(parts[6].split("-")[1]);
                int isActive = 0;
                // 调整活跃度字段索引
                try {
                    isActive = (int) Double.parseDouble(parts[19].trim());
                } catch (NumberFormatException e) {
                    isActive = 1;
                }
                if (isActive == 1) {
                    return new Tuple2<>(new Tuple2<>(province, month), 1);
                } else {
                    return new Tuple2<>(new Tuple2<>(province, month), 0);
                }
            }
        }).reduceByKey(new Function2<Integer, Integer, Integer>() {
            @Override
            public Integer call(Integer v1, Integer v2) throws Exception {
                return v1 + v2;
            }
        });
        System.out.println("统计各月每个省份活跃客户数量");
        // 输出结果
        activeCustomerCountStream.foreachRDD(rdd -> {
            rdd.collect().forEach(tuple -> {
                String province = tuple._1()._1();
                int month = tuple._1()._2();
                int activeCount = tuple._2();
                System.out.printf("('%s', %d, %d)\n", province, month, activeCount);

                // 将结果存入 MySQL 数据库
                MySQLDBUtils.insertProvinceData(province, month, activeCount);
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
