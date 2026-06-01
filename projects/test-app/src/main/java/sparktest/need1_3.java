package sparktest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.api.java.function.VoidFunction;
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

public class need1_3 {
    private static final String HIVE_DRIVER = "org.apache.hive.jdbc.HiveDriver";
    private static final String HIVE_URL = config.AppConfig.getHiveJdbcUrl();
    private static final String USER = config.AppConfig.getHiveUser();
    private static final String PASSWORD = config.AppConfig.getHivePassword();

    public static void main(String[] args) throws InterruptedException {
        // local[*]
        // SparkConf conf = new
        // SparkConf().setAppName("SparkStreaming").setMaster(config.AppConfig.getSparkMaster());
        final long startTime = System.currentTimeMillis(); // 记录开始时间
        SparkConf conf = new SparkConf().setAppName("SparkStreaming1_3").setMaster(config.AppConfig.getSparkMaster());
        JavaStreamingContext jssc = new JavaStreamingContext(conf, Duration.apply(config.AppConfig.getSparkBatchIntervalMs()));

        ArrayList<String> topics = new ArrayList<String>();
        topics.add(config.AppConfig.getKafkaTopic());

        // 封装kafka参数
        HashMap<String, Object> kafkaParams = new HashMap<String, Object>();
        kafkaParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.AppConfig.getKafkaBootstrapServers());
        kafkaParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need1_3");
        final HashMap<String, Object> offsetCheckKafkaParams = new HashMap<String, Object>(kafkaParams);
        offsetCheckKafkaParams.put(ConsumerConfig.GROUP_ID_CONFIG, "sparkStreaming-need1_3-offset-check");
        offsetCheckKafkaParams.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        offsetCheckKafkaParams.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "120000");
        offsetCheckKafkaParams.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "60000");
        offsetCheckKafkaParams.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "120000");

        JavaInputDStream<ConsumerRecord<String, String>> directStream = KafkaUtils.<String, String>createDirectStream(
                jssc,
                LocationStrategies.PreferBrokers(),
                ConsumerStrategies.<String, String>Subscribe(topics, kafkaParams));

        JavaDStream<String> map = directStream.map(new Function<ConsumerRecord<String, String>, String>() {
            @Override
            public String call(ConsumerRecord<String, String> consumerRecord) throws Exception {
                try {
                    Class<?> topicPartitionClass = Class.forName("org.apache.kafka.common.TopicPartition");
                    // System.out.println("Kafka TopicPartition class loaded successfully in
                    // Executor: " + topicPartitionClass.getName());
                } catch (ClassNotFoundException e) {
                    // System.err.println("Kafka TopicPartition class NOT loaded in Executor!");
                    e.printStackTrace();
                }
                return consumerRecord.value();
            }
        });

        // 过滤掉表头
        JavaDStream<String> dataStream = map.filter(new Function<String, Boolean>() {
            @Override
            public Boolean call(String line) throws Exception {
                return !line.startsWith("fecha_dato");
            }
        });

        // 定义一个线程安全的计数器
        final AtomicLong totalCount = new AtomicLong(0);

        // 统计每个 RDD 中的数据条数并累加到计数器中
        dataStream.foreachRDD(new VoidFunction<JavaRDD<String>>() {
            @Override
            public void call(JavaRDD<String> rdd) throws Exception {
                long count = rdd.count();
                totalCount.addAndGet(count);
            }
        });

        //
        // 统计各性别在各月份的使用产品数量
        JavaPairDStream<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> productCountStream2 = dataStream
                .mapToPair(
                        new PairFunction<String, Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>() {
                            @Override
                            public Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> call(
                                    String line) throws Exception {
                                String[] parts = line.split(",");
                                String gender = parts[4];
                                int month = Integer.parseInt(parts[6].split("-")[1]);
                                int savingsCount = countProducts(parts, new int[] { 23, 25, 26, 44, 45 });
                                int loansCount = countProducts(parts, new int[] { 22, 24, 36, 38, 39 });
                                int investmentsCount = countProducts(parts, new int[] { 32, 37, 41, 31 });
                                int paymentsCount = countProducts(parts, new int[] { 40, 46, 27, 28, 29 });
                                int othersCount = countProducts(parts, new int[] { 42, 30, 33, 34, 35 });

                                return new Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>(
                                        new Tuple2<String, Integer>(gender, month),
                                        new Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>(1,
                                                savingsCount, loansCount, investmentsCount, paymentsCount, othersCount,
                                                1));
                            }
                        })
                .reduceByKey(
                        new Function2<Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>() {
                            @Override
                            public Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer> call(
                                    Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer> t1,
                                    Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer> t2)
                                    throws Exception {
                                return new Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>(
                                        t1._1() + t2._1(),
                                        t1._2() + t2._2(),
                                        t1._3() + t2._3(),
                                        t1._4() + t2._4(),
                                        t1._5() + t2._5(),
                                        t1._6() + t2._6(),
                                        t1._7() + t2._7());
                            }
                        });
        // 将 productCountStream2 结果存入 MySQL 数据库
        productCountStream2.foreachRDD(
                new VoidFunction<org.apache.spark.api.java.JavaPairRDD<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>>() {
                    @Override
                    public void call(
                            org.apache.spark.api.java.JavaPairRDD<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> rdd)
                            throws Exception {
                        List<Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>> rows = rdd
                                .collect();
                        for (Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> tuple : rows) {
                            String gender = tuple._1()._1();
                            int month = tuple._1()._2();
                            int savingsCount = tuple._2()._2();
                            int loansCount = tuple._2()._3();
                            int investmentsCount = tuple._2()._4();
                            int paymentsCount = tuple._2()._5();
                            int othersCount = tuple._2()._6();
                            MySQLDBUtils.insertSexGoodData(gender, month, savingsCount, loansCount, investmentsCount,
                                    paymentsCount, othersCount);
                        }
                    }
                });
        System.out.println("统计各性别在各月份的使用产品数量");
        // 输出结果
        productCountStream2.foreachRDD(
                new VoidFunction<org.apache.spark.api.java.JavaPairRDD<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>>() {
                    @Override
                    public void call(
                            org.apache.spark.api.java.JavaPairRDD<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> rdd)
                            throws Exception {
                        List<Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>>> rows = rdd
                                .collect();
                        for (Tuple2<Tuple2<String, Integer>, Tuple7<Integer, Integer, Integer, Integer, Integer, Integer, Integer>> tuple : rows) {
                            String gender = tuple._1()._1();
                            int month = tuple._1()._2();
                            int savingsCount = tuple._2()._2();
                            int loansCount = tuple._2()._3();
                            int investmentsCount = tuple._2()._4();
                            int paymentsCount = tuple._2()._5();
                            int othersCount = tuple._2()._6();

                            System.out.printf("('%s', %d, %d, %d, %d, %d, %d)\n", gender, month, savingsCount,
                                    loansCount, investmentsCount, paymentsCount, othersCount);
                        }
                    }
                });

        // 检查是否已经消费完所有 Kafka 数据
        directStream.foreachRDD(new VoidFunction<JavaRDD<ConsumerRecord<String, String>>>() {
            @Override
            public void call(JavaRDD<ConsumerRecord<String, String>> rdd) throws Exception {
                OffsetRange[] offsetRanges = ((HasOffsetRanges) rdd.rdd()).offsetRanges();
                boolean allDataConsumed = true;
                org.apache.kafka.clients.consumer.KafkaConsumer<String, String> kafkaConsumer = new org.apache.kafka.clients.consumer.KafkaConsumer<String, String>(
                        offsetCheckKafkaParams);
                List<TopicPartition> partitions = new ArrayList<TopicPartition>();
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
                }
            }
        });
        jssc.start();
        jssc.awaitTermination();
        // long endTime = System.currentTimeMillis();
        //
        // long totalTime = endTime - startTime;
        // System.out.println("接收完Kafka所有数据的总时间：" + totalTime + " 毫秒");
        // System.out.println("从 Kafka 接收的总数据条数：" + totalCount.get());
    }

    // 统计产品数量
    private static int countProducts(String[] parts, int[] indices) {
        int count = 0;
        for (int index : indices) {
            if (parts.length > index && parts[index].equals("1")) {
                count++;
            }
        }
        return count;
    }
}
