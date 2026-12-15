package org.hongxi.boxship.sample.roundtrip;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.hongxi.boxship.broker.BrokerConfig;
import org.hongxi.boxship.broker.BrokerServer;

/**
 * M1 验收示例：启一个 broker，用官方客户端 produce 100 条再 consume 回来逐条比对。
 *
 * <p>这一条链路会把 M1 实现的 5 个 RPC 全部走到：
 * <ul>
 *   <li>ApiVersions —— 客户端建连后的第一个请求，决定后面每个请求用哪个版本；</li>
 *   <li>Metadata —— producer 找 leader、consumer 解析 topicId；</li>
 *   <li>Produce —— 写入日志并分配 offset；</li>
 *   <li>ListOffsets —— {@code seekToBeginning} 落到 EARLIEST；</li>
 *   <li>Fetch —— 读回数据，走 FileRecords 的零拷贝路径。</li>
 * </ul>
 *
 * <p>写成 {@code main} 而不是 JUnit 测试：M1 阶段不引测试框架依赖，
 * 靠退出码表达结果（0 通过 / 1 失败），CI 里直接跑就行。
 *
 * <pre>
 * mvn -o install
 * cd boxship-samples/boxship-sample-roundtrip
 * mvn -o dependency:build-classpath -Dmdep.outputFile=cp.txt
 * java -cp target/classes:$(cat cp.txt) org.hongxi.boxship.sample.roundtrip.RoundTripMain
 * </pre>
 *
 * <p>日志格式与级别由本模块 {@code src/main/resources/logback.xml} 决定。
 */
public final class RoundTripMain {

    private static final String TOPIC = "boxship-roundtrip";
    private static final int PARTITION = 0;
    private static final int MESSAGE_COUNT = 100;
    private static final long TIMEOUT_SECONDS = 30;

    private RoundTripMain() {
    }

    public static void main(String[] args) throws Exception {
        Path dataDir = Files.createTempDirectory("boxship-roundtrip-");
        int exitCode = 1;
        // 端口给 0，让 OS 分配，避免和机器上已有的 9092 撞车
        try (BrokerServer broker = new BrokerServer(BrokerConfig.of(1, "localhost", 0, dataDir.toFile()))) {
            broker.startup();
            String bootstrap = "localhost:" + broker.port();
            System.out.println("[roundtrip] broker on " + bootstrap + ", dataDir=" + dataDir);

            produce(bootstrap);
            List<ConsumerRecord<String, String>> consumed = consume(bootstrap);
            verify(consumed);

            System.out.println("[OK] produced and consumed " + MESSAGE_COUNT + " records, all matched");
            exitCode = 0;
        } catch (Throwable t) {
            t.printStackTrace();
            System.out.println("[FAIL] round trip did not complete: " + t);
        } finally {
            deleteRecursively(dataDir);
        }
        System.exit(exitCode);
    }

    private static void produce(String bootstrap) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "roundtrip-producer");
        // 4.4 默认 enable.idempotence=true，producer 会先发 InitProducerId；
        // M1 既没实现也没宣告它，客户端拿不到就 fatal。M6 做事务时再打开。
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        TopicPartition tp = new TopicPartition(TOPIC, PARTITION);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                // 逐条等 ack，一是验证 offset 分配严格连续，二是让每条各自成 batch，
                // 顺便覆盖 append 里「一次只有一个 batch」的常规路径
                RecordMetadata metadata = producer
                        .send(new ProducerRecord<>(TOPIC, PARTITION, "key-" + i, "value-" + i))
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertEquals(tp.topic(), metadata.topic(), "produce topic@" + i);
                assertEquals(tp.partition(), metadata.partition(), "produce partition@" + i);
                assertEquals(i, metadata.offset(), "produce offset@" + i);
            }
            producer.flush();
        }
        System.out.println("[roundtrip] produced " + MESSAGE_COUNT + " records to " + tp);
    }

    private static List<ConsumerRecord<String, String>> consume(String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "roundtrip-consumer");
        // 不设 group.id：只用 assign()，不参与消费组，也就不会发 FindCoordinator / JoinGroup。
        // ConsumerConfig 在 group.id 缺省时会自己把 enable.auto.commit 置 false，这里写明是为了可读。
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        TopicPartition tp = new TopicPartition(TOPIC, PARTITION);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (records.size() < MESSAGE_COUNT && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    records.add(record);
                }
            }
        }
        System.out.println("[roundtrip] consumed " + records.size() + " records from " + tp);
        return records;
    }

    private static void verify(List<ConsumerRecord<String, String>> records) {
        assertEquals(MESSAGE_COUNT, records.size(), "consumed record count");
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            ConsumerRecord<String, String> record = records.get(i);
            assertEquals(TOPIC, record.topic(), "consume topic@" + i);
            assertEquals(PARTITION, record.partition(), "consume partition@" + i);
            assertEquals(i, record.offset(), "consume offset@" + i);
            assertEquals("key-" + i, record.key(), "consume key@" + i);
            assertEquals("value-" + i, record.value(), "consume value@" + i);
        }
    }

    private static void assertEquals(Object expected, Object actual, String what) {
        if (!Objects.equals(expected, actual)) {
            throw new IllegalStateException(what + " mismatch: expected <" + expected + "> but was <" + actual + ">");
        }
    }

    private static void assertEquals(long expected, long actual, String what) {
        if (expected != actual) {
            throw new IllegalStateException(what + " mismatch: expected <" + expected + "> but was <" + actual + ">");
        }
    }

    private static void deleteRecursively(Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    System.err.println("[roundtrip] cannot delete " + path + ": " + e);
                }
            });
        } catch (IOException e) {
            System.err.println("[roundtrip] cannot clean up " + root + ": " + e);
        }
    }
}
