package org.hongxi.boxship.storage;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一个分区的日志：若干 {@link LogSegment} 按 base offset 排序，加上 offset 分配。
 *
 * <p>M1 的三处刻意简化，后续里程碑再补：
 * <ul>
 *   <li>单 broker 无副本，{@code highWatermark == logEndOffset}；</li>
 *   <li>{@code logStartOffset} 恒为 0，没有 retention 与 delete；</li>
 *   <li>没有 leader epoch 与事务，写入时拒绝事务批次与控制批次。</li>
 * </ul>
 */
public final class Log implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(Log.class);

    private final TopicPartition topicPartition;
    private final File dir;
    private final LogConfig config;
    /** key = segment 的 base offset。 */
    private final NavigableMap<Long, LogSegment> segments = new TreeMap<>();

    private LogSegment activeSegment;
    /** 下一条待分配的 offset，即官方语义的 LEO。 */
    private long logEndOffset;
    /** M1 恒为 0。 */
    private final long logStartOffset = 0L;

    private Log(TopicPartition topicPartition, File dir, LogConfig config) {
        this.topicPartition = topicPartition;
        this.dir = dir;
        this.config = config;
    }

    /**
     * 打开（必要时创建）分区目录，加载全部 segment 并重建索引。
     */
    public static Log open(TopicPartition topicPartition, File dir, LogConfig config) throws IOException {
        Log log = new Log(topicPartition, dir, config);
        log.load();
        return log;
    }

    private void load() throws IOException {
        File[] files = dir.listFiles((d, name) -> LogNames.isLogFile(name));
        List<Long> baseOffsets = new ArrayList<>();
        if (files != null) {
            for (File file : files) {
                baseOffsets.add(LogNames.offsetFromFileName(file.getName()));
            }
        }
        Collections.sort(baseOffsets);
        // 首段的 base offset 必须等于 logStartOffset，缺了就补建一个空段
        if (baseOffsets.isEmpty() || baseOffsets.get(0).longValue() != logStartOffset) {
            baseOffsets.add(0, logStartOffset);
        }
        for (long baseOffset : baseOffsets) {
            LogSegment segment = LogSegment.open(dir, baseOffset, config);
            // 索引不落盘，所以每个 segment 都要扫一遍文件重建，不只是最后那个
            segment.recover();
            segments.put(baseOffset, segment);
        }
        activeSegment = segments.lastEntry().getValue();
        logEndOffset = activeSegment.largestOffset() + 1;
        log.info("Loaded {} with {} segment(s), logEndOffset={}", topicPartition, segments.size(), logEndOffset);
    }

    public TopicPartition topicPartition() {
        return topicPartition;
    }

    public File dir() {
        return dir;
    }

    /** 下一条待分配的 offset。 */
    public synchronized long logEndOffset() {
        return logEndOffset;
    }

    public long logStartOffset() {
        return logStartOffset;
    }

    /**
     * M1 单 broker：没有 follower 要等，提交位点就是 LEO。M2 引入 ISR 后改为由复制推进。
     */
    public synchronized long highWatermark() {
        return logEndOffset;
    }

    /** M1 不参与 leader epoch 机制。 */
    public int leaderEpoch() {
        return RecordBatch.NO_PARTITION_LEADER_EPOCH;
    }

    public synchronized int segmentCount() {
        return segments.size();
    }

    /**
     * 以 leader 身份追加：就地给每个 batch 分配 offset，然后落盘。
     *
     * <p>offset 分配之所以能「就地」完成：{@code MutableRecordBatch.setLastOffset} 写的是 batch 头里的
     * base offset 字段，而该字段与 partitionLeaderEpoch 都在 CRC 覆盖范围之外（CRC 从 attributes 起算），
     * 所以压缩批次不需要解压重压，直接改头即可 —— 这是 Kafka 服务端能原样保存客户端批次的根本原因。
     */
    public synchronized LogAppendInfo appendAsLeader(MemoryRecords records) throws IOException {
        if (records.sizeInBytes() == 0) {
            throw new InvalidRecordException("Attempt to append an empty record set to " + topicPartition);
        }

        long offsetCounter = logEndOffset;
        long firstOffset = -1L;
        int numRecords = 0;
        for (MutableRecordBatch batch : records.batches()) {
            validate(batch);
            Integer count = batch.countOrNull();
            if (count == null) {
                throw new InvalidRecordException("Can't append batch with unknown record count to " + topicPartition);
            }
            if (count == 0) {
                throw new InvalidRecordException("Can't append an empty batch to " + topicPartition);
            }
            if (firstOffset < 0) {
                firstOffset = offsetCounter;
            }
            offsetCounter += count;
            batch.setLastOffset(offsetCounter - 1);
            numRecords += count;
        }

        long lastOffset = offsetCounter - 1;
        maybeRoll(records.sizeInBytes());
        activeSegment.append(records, lastOffset);
        logEndOffset = offsetCounter;
        return new LogAppendInfo(firstOffset, lastOffset, numRecords, records.sizeInBytes());
    }

    private void validate(MutableRecordBatch batch) {
        if (batch.magic() != RecordBatch.MAGIC_VALUE_V2) {
            throw new InvalidRecordException("boxship only accepts record format V2, got magic " + batch.magic()
                    + " for " + topicPartition);
        }
        try {
            batch.ensureValid();
        } catch (CorruptRecordException e) {
            throw new CorruptRecordException("Found invalid record batch while appending to " + topicPartition, e);
        }
        if (batch.isTransactional() || batch.isControlBatch()) {
            // 事务要走 InitProducerId + producer state，M6 再做
            throw new InvalidRecordException("Transactional or control batches are not supported by " + topicPartition);
        }
    }

    /**
     * 写之前先看这一批会不会撑破 segment 上限。
     * 官方是写完再判断，差别只在于「最后一批是否允许略微超出」，对读路径没有影响。
     */
    private void maybeRoll(int incomingBytes) throws IOException {
        if (activeSegment.sizeInBytes() > 0
                && (long) activeSegment.sizeInBytes() + incomingBytes > config.segmentBytes()) {
            roll(logEndOffset);
        }
    }

    private LogSegment roll(long newBaseOffset) throws IOException {
        LogSegment segment = LogSegment.open(dir, newBaseOffset, config);
        segments.put(newBaseOffset, segment);
        activeSegment = segment;
        log.info("Rolled new segment {} for {}", segment.file().getName(), topicPartition);
        return segment;
    }

    /**
     * 从 {@code startOffset} 读最多 {@code maxSize} 字节。
     *
     * @throws OffsetOutOfRangeException {@code startOffset} 落在 [logStartOffset, logEndOffset] 之外
     */
    public synchronized LogSlice read(long startOffset, int maxSize) throws IOException {
        if (startOffset < logStartOffset) {
            throw new OffsetOutOfRangeException("Requested offset " + startOffset + " for " + topicPartition
                    + " is smaller than the log start offset " + logStartOffset);
        }
        if (startOffset > logEndOffset) {
            throw new OffsetOutOfRangeException("Requested offset " + startOffset + " for " + topicPartition
                    + " is larger than the log end offset " + logEndOffset);
        }
        if (startOffset == logEndOffset) {
            // 追平了：回空数据，让客户端拿着 highWatermark 自己判断要不要再来一次
            return new LogSlice(MemoryRecords.EMPTY, logEndOffset);
        }
        Map.Entry<Long, LogSegment> entry = segments.floorEntry(startOffset);
        while (entry != null) {
            // minOneMessage=true：单条消息比 maxSize 还大时也要整批返回，否则消费端会永久卡住
            LogSlice slice = entry.getValue().read(startOffset, maxSize, true);
            if (slice != null) {
                return slice;
            }
            entry = segments.higherEntry(entry.getKey());
        }
        return new LogSlice(MemoryRecords.EMPTY, startOffset);
    }

    /**
     * 找时间戳不小于 {@code targetTimestamp} 的第一条记录。
     *
     * <p>M1 没有落盘 time index，这里靠逐 segment 扫描；官方靠 time index 可以先跳过整段。
     * 数据量上来后这是明显的优化点，但不影响正确性。
     *
     * @return 命中结果；整个日志都没有满足条件的记录时返回 empty，
     *         由 broker 转成 {@code UNKNOWN_TIMESTAMP} + offset -1
     */
    public synchronized Optional<TimestampOffset> fetchOffsetByTimestamp(long targetTimestamp) throws IOException {
        for (LogSegment segment : segments.values()) {
            FileRecords.TimestampAndOffset found = segment.searchTimestamp(targetTimestamp, segment.baseOffset());
            if (found != null) {
                return Optional.of(new TimestampOffset(found.timestamp, found.offset));
            }
        }
        return Optional.empty();
    }

    public synchronized void flush() throws IOException {
        for (LogSegment segment : segments.values()) {
            segment.flush();
        }
    }

    @Override
    public synchronized void close() {
        for (LogSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                log.warn("Error closing segment {} of {}", segment.file(), topicPartition, e);
            }
        }
        segments.clear();
    }

    @Override
    public String toString() {
        return "Log(" + topicPartition + ", dir=" + dir + ", segments=" + segments.size()
                + ", logEndOffset=" + logEndOffset + ")";
    }
}
