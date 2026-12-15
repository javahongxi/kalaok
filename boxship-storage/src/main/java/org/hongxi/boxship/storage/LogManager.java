package org.hongxi.boxship.storage;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 分区日志的注册表：负责目录布局与 {@link Log} 的生命周期。
 *
 * <p>目录布局与官方一致：{@code <dataDir>/<topic>-<partition>/}。
 */
public final class LogManager implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(LogManager.class);

    private final File dataDir;
    private final LogConfig defaultConfig;
    private final Map<TopicPartition, Log> logs = new ConcurrentHashMap<>();

    private LogManager(File dataDir, LogConfig defaultConfig) {
        this.dataDir = dataDir;
        this.defaultConfig = defaultConfig;
    }

    public static LogManager open(File dataDir, LogConfig defaultConfig) throws IOException {
        if (!dataDir.exists() && !dataDir.mkdirs()) {
            throw new IOException("Failed to create data directory " + dataDir);
        }
        if (!dataDir.isDirectory()) {
            throw new IOException("Data dir " + dataDir + " is not a directory");
        }
        log.info("LogManager using data dir {}", dataDir.getAbsolutePath());
        return new LogManager(dataDir.getAbsoluteFile(), defaultConfig);
    }

    public File dataDir() {
        return dataDir;
    }

    public LogConfig defaultConfig() {
        return defaultConfig;
    }

    public Optional<Log> get(TopicPartition topicPartition) {
        return Optional.ofNullable(logs.get(topicPartition));
    }

    /**
     * 取已有分区日志，没有就在磁盘上建一个。
     * 整段加锁是因为它会碰文件系统，并发建同一分区目录没有意义。
     */
    public synchronized Log getOrCreate(TopicPartition topicPartition) throws IOException {
        Log existing = logs.get(topicPartition);
        if (existing != null) {
            return existing;
        }
        Log created = Log.open(topicPartition, partitionDir(topicPartition), defaultConfig);
        logs.put(topicPartition, created);
        return created;
    }

    public Set<TopicPartition> allPartitions() {
        return new LinkedHashSet<>(logs.keySet());
    }

    private File partitionDir(TopicPartition topicPartition) {
        return new File(dataDir, topicPartition.topic() + "-" + topicPartition.partition());
    }

    @Override
    public void close() {
        logs.values().forEach(Log::close);
        logs.clear();
        log.info("LogManager closed");
    }
}
