package sparktest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.HasOffsetRanges;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import scala.Tuple2;
import scala.Tuple4;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class need3 {
    private static final String HIVE_DRIVER = "org.apache.hive.jdbc.HiveDriver";
    private static final String HIVE_URL = config.AppConfig.getHiveJdbcUrl();
    private static final String USER = config.AppConfig.getHiveUser();
    private static final String PASSWORD = config.AppConfig.getHivePassword();

    public static void main(String[] args) throws InterruptedException {
        long startTime = System.currentTimeMillis(); // 记录开始时间
        SparkConf conf = new SparkConf().setAppName("SparkStreaming3").setMaster(config.AppConfig.getSparkMaster());
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Duration.apply(config.AppConfig.getSparkBatchIntervalMs()));

        ArrayList<String> topics = new ArrayList<>();
        topics.add(config.AppConfig.getKafkaTopic());

        // 封装kafka参数
        HashMap<String, Object> kafkaParams = new HashMap<>();
        kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.AppConfig.getKafkaBootstrapServers());
        kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need3");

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

        // 统计每个批次（每秒）接收的数据条数
        dataStream.foreachRDD(rdd -> {
            long batchCount = rdd.count();
            totalCount.addAndGet(batchCount);
            long currentTime = System.currentTimeMillis();
            long elapsedTime = currentTime - startTime;
            System.out.println("第 " + (elapsedTime / 1000) + " 秒接收的数据条数：" + batchCount);
        });

        // 处理数据，统计活跃客户数量和总收入
        JavaPairDStream<Tuple2<String, Integer>, Tuple2<Integer, Double>> statsStream = dataStream.mapToPair(new PairFunction<String, Tuple2<String, Integer>, Tuple2<Integer, Double>>() {
                    @Override
                    public Tuple2<Tuple2<String, Integer>, Tuple2<Integer, Double>> call(String line) {
                        try {
                            String[] parts = line.split(",");
                            String channel = parts[14].trim();
                            int month = Integer.parseInt(parts[6].split("-")[1]);
                            int isActive = (int) Double.parseDouble(parts[19].trim());
                            double income = 0;
                            try {
                                income = parts[20].trim().isEmpty() ? 0 : Double.parseDouble(parts[20].trim());
                            } catch (Exception e) {
                                income = 122179;
                            }
                            if (isActive == 1) {
                                return new Tuple2<>(new Tuple2<>(channel, month), new Tuple2<>(1, income));
                            } else {
                                return new Tuple2<>(new Tuple2<>(channel, month), new Tuple2<>(0, 0.0));
                            }
                        } catch (Exception e) {
//                            System.err.println("处理数据时出现异常，跳过该条数据: " + line + "，异常信息: " + e.getMessage());
                            return null;
                        }
                    }
                })
// 使用 Function 替代 FilterFunction
                .filter(new org.apache.spark.api.java.function.Function<Tuple2<Tuple2<String, Integer>, Tuple2<Integer, Double>>, Boolean>() {
                    @Override
                    public Boolean call(Tuple2<Tuple2<String, Integer>, Tuple2<Integer, Double>> tuple) throws Exception {
                        return tuple != null;
                    }
                })
                .reduceByKey(new Function2<Tuple2<Integer, Double>, Tuple2<Integer, Double>, Tuple2<Integer, Double>>() {
                    @Override
                    public Tuple2<Integer, Double> call(Tuple2<Integer, Double> t1, Tuple2<Integer, Double> t2) throws Exception {
                        return new Tuple2<>(t1._1() + t2._1(), t1._2() + t2._2());
                    }
                });

        // 计算平均收入
        JavaPairDStream<Tuple2<String, Integer>, Tuple4<String, Integer, Integer, Double>> resultStream = statsStream.mapToPair(entry -> {
            Tuple2<String, Integer> key = entry._1();
            Tuple2<Integer, Double> value = entry._2();
            int activeCount = value._1();
            double totalIncome = value._2();
            double averageIncome = activeCount > 0 ? totalIncome / activeCount : 0;
            String channel = key._1();
            int month = key._2();
            return new Tuple2<>(key, new Tuple4<>(channel, month, activeCount, averageIncome));
        });
        System.out.println("统计活跃客户数量和总收入");
        // 输出结果
        // 将 resultStream 结果写入 MySQL 数据库
        resultStream.foreachRDD(rdd -> {
            rdd.collect().forEach(tuple -> {
                String channel = tuple._2()._1();
                int month = tuple._2()._2();
                int activeCount = tuple._2()._3();
                double averageIncome = tuple._2()._4();

                // 调用 MySQLDBUtils 中的方法将数据插入到 channel 表中
                MySQLDBUtils.insertChannelData(channel, month, activeCount, averageIncome);

                System.out.printf("('%s', %d, %d, %.1f)\n", channel, month, activeCount, averageIncome);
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
    }
}
