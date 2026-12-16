package org.hongxi.kalaok.sample.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.hongxi.kalaok.broker.BrokerConfig;
import org.hongxi.kalaok.broker.BrokerServer;
import org.hongxi.kalaok.storage.LogConfig;

/**
 * kalaok 的闭环吞吐压测：官方 {@code kafka-clients} 作客户端，跑 {@code producers} 个 send 线程
 * 加 {@code consumers} 个 poll 线程 {@code duration} 秒，然后 drain。
 *
 * <p>默认在同一个 JVM 里内嵌一个 {@link BrokerServer}（跟 roundtrip 示例一样），一条命令跑完；
 * 传 {@code -Dbootstrap=host:port} 就改成压一个外部 broker，此时不再启本地实例。
 *
 * <p>M1 的三条硬边界直接决定了这里的形状（见 README「M1 的已知边界」）：
 * <ul>
 *   <li>producer 必须 {@code enable.idempotence=false}：4.4 默认打开，会先发 InitProducerId，
 *       而 M1 既没实现也没宣告，客户端拿不到就 fatal；</li>
 *   <li>consumer 只能 {@code assign()} + {@code seekToBeginning()}：M1 没实现 FindCoordinator /
 *       JoinGroup，一设 {@code group.id} 走 {@code subscribe} 就断连。分区因此在消费者线程间
 *       round-robin 静态分配，{@code consumers > partitions} 时多余线程拿到空列表起来就退出；</li>
 *   <li>没有 AdminClient：分区数由 {@link BrokerConfig#defaultPartitions()} 传给 autoCreate，
 *       不能像 KafkaBenchmark 那样显式 createTopics / resetTopic。</li>
 * </ul>
 *
 * <p>方法学（对齐 {@code jaws-sample-kafka} 的 KafkaBenchmark）：free-run 开环，无 pacing，
 * 报的是这台机器上「broker + 官方客户端」能顶到的天花板。send 延迟从 {@code send()} 起
 * 计到 ack 回调，因此 batching 与 {@code acks} 都在报告数字里。跑完比对 produced / consumed
 * 计数，检查有没有丢或剩。
 *
 * <pre>
 * 用法（IDE 直接跑 main 也一样）：
 *   java -cp ... org.hongxi.kalaok.sample.bench.KalaokBenchmark \
 *     [-Dbootstrap=]              # 空则同 JVM 内嵌 broker；非空则连过去，不再启本地 broker
 *     [-Dport=0]                  # 内嵌 broker 端口，0 = OS 分配
 *     [-DdataDir=]                # 内嵌 broker 数据目录，空 = mktemp 且跑完删掉
 *     [-Dtopic=kalaok-bench] [-Dpartitions=8]
 *     [-Dproducers=4] [-Dconsumers=4]
 *     [-Dduration=15] [-DdrainTimeout=15] [-DmsgSize=128]
 *     [-Dacks=1] [-Dcompression=none] [-DlingerMs=0] [-DbatchSize=16384]
 * </pre>
 *
 * <p>不是单元测试：没有 JUnit 注解，不进 CI，作为 main 手动跑。
 */
public final class KalaokBenchmark {

    /** 制造 key 空间用，与 KafkaBenchmark 对齐；producer 靠不同 key 触发默认分区器散到各分区。 */
    private static final int KEY_SPACE = 1024;

    private final String bootstrap;
    private final String topic;
    private final int partitions;
    private final int producers;
    private final int consumers;
    private final int msgSize;
    private final int durationSeconds;
    private final int drainTimeoutSeconds;

    private final AtomicLong offered = new AtomicLong();
    private final AtomicLong produced = new AtomicLong();
    private final AtomicLong sendFailed = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicLong latSumNs = new AtomicLong();
    private final AtomicLong latMaxNs = new AtomicLong();

    private volatile boolean produceRunning = true;
    private volatile boolean consumeRunning = true;

    private KalaokBenchmark(String bootstrap,
                            String topic,
                            int partitions,
                            int producers,
                            int consumers,
                            int msgSize,
                            int durationSeconds,
                            int drainTimeoutSeconds) {
        this.bootstrap = bootstrap;
        this.topic = topic;
        this.partitions = partitions;
        this.producers = producers;
        this.consumers = consumers;
        this.msgSize = msgSize;
        this.durationSeconds = durationSeconds;
        this.drainTimeoutSeconds = drainTimeoutSeconds;
    }

    public static void main(String[] args) throws Exception {
        String externalBootstrap = System.getProperty("bootstrap", "");
        String topic = System.getProperty("topic", "kalaok-bench");
        int partitions = Integer.getInteger("partitions", 8);
        int producers = Integer.getInteger("producers", 4);
        int consumers = Integer.getInteger("consumers", 4);
        int msgSize = Integer.getInteger("msgSize", 128);
        int duration = Integer.getInteger("duration", 15);
        int drainTimeout = Integer.getInteger("drainTimeout", 15);

        BrokerServer broker = null;
        Path tempDataDir = null;
        String bootstrap = externalBootstrap;
        try {
            if (bootstrap.isEmpty()) {
                int port = Integer.getInteger("port", 0);
                String dataDirProp = System.getProperty("dataDir", "");
                Path dataDir;
                if (dataDirProp.isEmpty()) {
                    dataDir = Files.createTempDirectory("kalaok-bench-");
                    tempDataDir = dataDir;
                } else {
                    dataDir = Path.of(dataDirProp);
                    Files.createDirectories(dataDir);
                }
                // autoCreate 的分区数由 defaultPartitions 决定，这里等于 -Dpartitions，
                // 免得 producer 第一次触发建 topic 时只开出 1 个分区，后面 assign 到不存在的分区
                BrokerConfig config = new BrokerConfig(
                        1,
                        BrokerConfig.DEFAULT_CLUSTER_ID,
                        "localhost",
                        port,
                        dataDir.toFile(),
                        true,
                        partitions,
                        LogConfig.defaults());
                broker = new BrokerServer(config);
                broker.startup();
                bootstrap = "localhost:" + broker.port();
            }

            KalaokBenchmark bench = new KalaokBenchmark(bootstrap, topic, partitions,
                    producers, consumers, msgSize, duration, drainTimeout);

            System.out.println("=== kalaok closed-loop benchmark ===");
            System.out.printf("mode=%s bootstrap=%s topic=%s partitions=%d%n",
                    externalBootstrap.isEmpty() ? "embedded-broker" : "external-broker",
                    bootstrap, topic, partitions);
            System.out.printf("producers=%d consumers=%d msgSize=%d duration=%ds acks=%s compression=%s lingerMs=%s batchSize=%s%n",
                    producers, consumers, msgSize, duration,
                    System.getProperty("acks", "1"), System.getProperty("compression", "none"),
                    System.getProperty("lingerMs", "0"), System.getProperty("batchSize", "16384"));
            if (consumers > partitions) {
                System.out.printf("note: consumers(%d) > partitions(%d), %d consumer thread(s) will idle%n",
                        consumers, partitions, consumers - partitions);
            }
            System.out.println("--------------------------------------------");

            bench.run();
        } finally {
            if (broker != null) {
                broker.close();
            }
            if (tempDataDir != null) {
                deleteRecursively(tempDataDir);
            }
        }
    }

    private void run() throws InterruptedException {
        List<Thread> workers = startWorkers();

        long runStart = System.nanoTime();
        long windowStart = System.nanoTime();
        Thread.sleep(durationSeconds * 1000L);
        long produceWindowNs = System.nanoTime() - windowStart;
        produceRunning = false;

        for (Thread t : workers) {
            if (t.getName().startsWith("bench-kproducer")) {
                t.join(10_000);
            }
        }
        double producedRate = produced.get() / (produceWindowNs / 1e9);

        // Drain：给 consumer 追平 producer 的时间，但设上限，卡住的 consumer 不能拖死整轮
        long drainDeadline = System.currentTimeMillis() + drainTimeoutSeconds * 1000L;
        while (System.currentTimeMillis() < drainDeadline && consumed.get() < produced.get()) {
            Thread.sleep(200);
        }
        consumeRunning = false;
        for (Thread t : workers) {
            if (t.getName().startsWith("bench-kconsumer")) {
                t.join(10_000);
            }
        }

        long totalNs = System.nanoTime() - runStart;
        long count = latencySampleCount();
        double avgUs = count == 0 ? 0 : latSumNs.get() / (double) count / 1000.0;
        double maxMs = latMaxNs.get() / 1e6;
        double consumedRate = consumed.get() / (totalNs / 1e9);
        long backlog = Math.max(0, produced.get() - consumed.get());

        System.out.printf("produced=%d (offer-failed=%d) | produce %.0f rec/s | consumed=%d | consume %.0f rec/s%n",
                produced.get(), sendFailed.get(), producedRate, consumed.get(), consumedRate);
        System.out.printf("send latency avg %.0fus max %.1fms | backlog at drain-end=%d%n",
                avgUs, maxMs, backlog);
        if (sendFailed.get() > 0) {
            System.out.println("RESULT: SEND_FAILED");
        } else if (backlog > 0) {
            System.out.println("RESULT: CONSUMER_LAGGED (consumers did not drain in " + drainTimeoutSeconds + "s)");
        } else {
            System.out.println("RESULT: OK (no loss, no leftover backlog)");
        }
    }

    private List<Thread> startWorkers() {
        // 分区在 consumer 线程间 round-robin：M1 没有消费组，只能静态分配。
        // consumers > partitions 时多出的线程拿到空列表，consumerLoop 直接 return
        List<List<TopicPartition>> assignment = new ArrayList<>(consumers);
        for (int c = 0; c < consumers; c++) {
            assignment.add(new ArrayList<>());
        }
        for (int p = 0; p < partitions; p++) {
            assignment.get(p % consumers).add(new TopicPartition(topic, p));
        }

        List<Thread> threads = new ArrayList<>();
        // consumer 先起：与 KafkaBenchmark 一致；topic 尚未 autoCreate 时客户端会自己重试 metadata，
        // producer 一发就触发建 topic，之后 consumer 就能读到
        for (int c = 0; c < consumers; c++) {
            List<TopicPartition> mine = assignment.get(c);
            Thread t = new Thread(() -> consumerLoop(mine), "bench-kconsumer-" + c);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        for (int p = 0; p < producers; p++) {
            Thread t = new Thread(this::producerLoop, "bench-kproducer-" + p);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        return threads;
    }

    private void producerLoop() {
        Properties props = clientConfigs();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, System.getProperty("acks", "1"));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, System.getProperty("compression", "none"));
        props.put(ProducerConfig.LINGER_MS_CONFIG, System.getProperty("lingerMs", "0"));
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, System.getProperty("batchSize", "16384"));
        // M1 没实现 InitProducerId，一开幂等 producer 就 fatal；见类头 javadoc
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");

        long tid = Thread.currentThread().getId();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            String value = "m".repeat(msgSize);
            long seq = 0;
            while (produceRunning) {
                int key = (int) ((seq + tid) % KEY_SPACE);
                long t0 = System.nanoTime();
                offered.incrementAndGet();
                producer.send(new ProducerRecord<>(topic, null, null, String.valueOf(key), value),
                        (meta, ex) -> {
                            long lat = System.nanoTime() - t0;
                            latSumNs.addAndGet(lat);
                            accumulateMax(latMaxNs, lat);
                            if (ex != null) {
                                sendFailed.incrementAndGet();
                            } else {
                                produced.incrementAndGet();
                            }
                        });
                seq++;
            }
            producer.flush();
        }
    }

    private void consumerLoop(List<TopicPartition> assignment) {
        if (assignment.isEmpty()) {
            // consumers > partitions 的多余线程，与 KafkaBenchmark 里 group 分不到分区的空转 consumer 同义
            return;
        }
        Properties props = clientConfigs();
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 不设 group.id：只用 assign()，不参与消费组，也就不会发 FindCoordinator / JoinGroup
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(assignment);
            // 显式 seekToBeginning：把「本轮从最早开始重放」写死，跟 roundtrip 示例保持一致，
            // 免得依赖 auto.offset.reset 只在无初始 offset 时生效的隐式行为
            consumer.seekToBeginning(assignment);
            while (consumeRunning) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                if (!records.isEmpty()) {
                    consumed.addAndGet(records.count());
                }
            }
        }
    }

    private Properties clientConfigs() {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        return props;
    }

    private static void accumulateMax(AtomicLong ref, long value) {
        long prev;
        do {
            prev = ref.get();
            if (prev >= value) {
                return;
            }
        } while (!ref.compareAndSet(prev, value));
    }

    private long latencySampleCount() {
        return produced.get() + sendFailed.get();
    }

    private static void deleteRecursively(Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    System.err.println("[bench] cannot delete " + path + ": " + e);
                }
            });
        } catch (IOException e) {
            System.err.println("[bench] cannot clean up " + root + ": " + e);
        }
    }
}
