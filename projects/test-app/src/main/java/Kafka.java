import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.io.*;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Properties;
import java.util.regex.Pattern;

public class Kafka {
    private static final int INPUT_DATA_W = 20;
    private static final int MAX_RECORDS = INPUT_DATA_W * 10000;

    public static void main(String[] args) {
        System.out.println("[BENCH] INPUT_DATA_W=" + INPUT_DATA_W + ", MAX_RECORDS=" + MAX_RECORDS);
        long producerStartMs = System.currentTimeMillis();
        Properties props = new Properties();
        // 1.指定Kafaka集群的ip地址和端口号
        props.put("bootstrap.servers", config.AppConfig.getKafkaBootstrapServers());
        // 2.等待所有副本节点的应答
        props.put("acks", config.AppConfig.getKafkaProducerAcks());
        // 3.消息发送最大尝试次数
        props.put("retries", config.AppConfig.getKafkaProducerRetries());
        // 4.指定一批消息处理次数
        props.put("batch.size", config.AppConfig.getKafkaProducerBatchSize());
        // 5.指定请求延时
        props.put("linger.ms", config.AppConfig.getKafkaProducerLingerMs());
        // 6.指定缓存区内存大小
        props.put("buffer.memory", config.AppConfig.getKafkaProducerBufferMemory());
        props.put("compression.type", config.AppConfig.getKafkaProducerCompressionType());
        // 7.设置key序列化
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        // 8.设置value序列化
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        // 9、生产数据
        KafkaProducer<String, String> producer = new KafkaProducer<String, String>(props);

        // 读取CSV文件并发送到Kafka
        File csvDirectory = new File(config.AppConfig.getCsvDataDir()).getAbsoluteFile();
        Charset csvEncoding = Charset.forName(config.AppConfig.getCsvEncoding());
        String topic = config.AppConfig.getKafkaTopic();
        int sentRecords = 0;
        BufferedReader reader = null;

        try {
            if (!csvDirectory.exists() || !csvDirectory.isDirectory()) {
                throw new FileNotFoundException("CSV directory not found: " + csvDirectory.getAbsolutePath());
            }
            Pattern csvPattern = Pattern.compile("bank\\d+\\.csv");
            File[] allFiles = csvDirectory.listFiles();
            if (allFiles == null) {
                throw new FileNotFoundException("Cannot list files in " + csvDirectory.getAbsolutePath());
            }
            Arrays.sort(allFiles, new Comparator<File>() {
                public int compare(File o1, File o2) {
                    return o1.getName().compareTo(o2.getName());
                }
            });

            boolean foundCsv = false;
            for (int i = 0; i < allFiles.length; i++) {
                File csvFile = allFiles[i];
                if (!csvFile.isFile()) {
                    continue;
                }
                if (!csvPattern.matcher(csvFile.getName()).matches()) {
                    continue;
                }
                foundCsv = true;
                reader = new BufferedReader(new InputStreamReader(new FileInputStream(csvFile), csvEncoding));
                String line;
                reader.readLine();
                while ((line = reader.readLine()) != null) {
                    if (sentRecords >= MAX_RECORDS) {
                        break;
                    }
                    producer.send(new ProducerRecord<String, String>(topic, line));
                    System.out.println(line);
                    sentRecords++;
                }
                reader.close();
                reader = null;

                if (sentRecords >= MAX_RECORDS) {
                    break;
                }
            }
            if (!foundCsv) {
                throw new FileNotFoundException("No bank*.csv files found in " + csvDirectory.getAbsolutePath());
            }
            long producerEndMs = System.currentTimeMillis();
            System.out.println("[BENCH] Kafka producer finished, sentRecords=" + sentRecords +
                    ", elapsedMs=" + (producerEndMs - producerStartMs));
        } catch (IOException e) {
            System.out.printf(e.getMessage());
            // 处理IO异常
        } finally {
            if (reader != null) {
                try {
                    reader.close();
                } catch (IOException ignored) {
                }
            }
            producer.close();
        }
    }
}
