package org.hongxi.boxship.storage;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;

import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.record.internal.FileLogInputStream.FileChannelRecordBatch;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一个 segment = 一个 {@code .log} 文件 + 一份内存稀疏索引。
 *
 * <p>本类不是线程安全的，由 {@link Log} 负责串行化访问。
 */
final class LogSegment implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(LogSegment.class);

    private final FileRecords fileRecords;
    private final OffsetIndex index;
    private final long baseOffset;
    private final int indexIntervalBytes;

    /** 距离上一条索引项累计的字节数，用来实现「每 indexIntervalBytes 记一项」。 */
    private int bytesSinceLastIndexEntry;
    /** 本 segment 内已落盘的最大 lastOffset；空 segment 时为 {@code baseOffset - 1}。 */
    private long largestOffset;

    private LogSegment(FileRecords fileRecords, OffsetIndex index, long baseOffset, int indexIntervalBytes) {
        this.fileRecords = fileRecords;
        this.index = index;
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.largestOffset = baseOffset - 1;
    }

    /**
     * 打开（必要时创建）base offset 为 {@code baseOffset} 的 segment。
     */
    static LogSegment open(File dir, long baseOffset, LogConfig config) throws IOException {
        if (!dir.exists() && !dir.mkdirs()) {
            throw new IOException("Failed to create log directory " + dir);
        }
        File logFile = new File(dir, LogNames.segmentFileName(baseOffset));
        return new LogSegment(
                FileRecords.open(logFile, true),
                new OffsetIndex(baseOffset),
                baseOffset,
                config.indexIntervalBytes());
    }

    long baseOffset() {
        return baseOffset;
    }

    long largestOffset() {
        return largestOffset;
    }

    int sizeInBytes() {
        return fileRecords.sizeInBytes();
    }

    File file() {
        return fileRecords.file();
    }

    /**
     * 写入一批已完成 offset 分配的批次，并维护稀疏索引。
     *
     * <p>offset 分配不在这里做（见 {@link Log#appendAsLeader}），本方法只关心「字节落盘 + 索引」。
     *
     * @param records    待写入的批次，其 baseOffset 必须已经就地改好
     * @param lastOffset 本批次的最大 offset
     */
    void append(MemoryRecords records, long lastOffset) throws IOException {
        if (records.sizeInBytes() == 0) {
            return;
        }
        int physicalPosition = fileRecords.sizeInBytes();
        fileRecords.append(records);

        // 索引项记的是 batch 的「起始」物理位置，条件是「上一项之后已经累计了足够多字节」，
        // 所以先判断再累加，与官方一致：一个 segment 至少有一条索引项的前提是数据量超过间隔。
        for (RecordBatch batch : records.batches()) {
            if (bytesSinceLastIndexEntry > indexIntervalBytes) {
                index.append(batch.lastOffset(), physicalPosition);
                bytesSinceLastIndexEntry = 0;
            }
            int batchSize = batch.sizeInBytes();
            physicalPosition += batchSize;
            bytesSinceLastIndexEntry += batchSize;
        }
        largestOffset = lastOffset;
    }

    /**
     * 定位包含 {@code targetOffset} 的 batch。
     *
     * @return 该 batch 的 offset / 物理位置 / 大小；本 segment 内不存在这样的 batch 时返回 {@code null}
     */
    FileRecords.LogOffsetPosition translateOffset(long targetOffset) throws IOException {
        OffsetPosition mapping = index.lookup(targetOffset);
        // 索引只给出下界，仍要从那个物理位置线性扫描 batch 头，才能确定 targetOffset 落在哪个 batch
        return fileRecords.searchForOffsetFromPosition(targetOffset, mapping.position());
    }

    /**
     * 从 {@code startOffset} 开始读最多 {@code maxSize} 字节。
     *
     * @param minOneMessage 为 true 时即使第一个 batch 超过 maxSize 也整批返回，
     *                      否则单条消息大于 maxBytes 的分区会永远读不动
     * @return 读取结果；{@code startOffset} 已超出本 segment 时返回 {@code null}
     */
    LogSlice read(long startOffset, int maxSize, boolean minOneMessage) throws IOException {
        if (maxSize < 0) {
            throw new IllegalArgumentException("Invalid max size " + maxSize + " for read from segment " + file());
        }
        FileRecords.LogOffsetPosition startOffsetAndSize = translateOffset(startOffset);
        if (startOffsetAndSize == null) {
            return null;
        }
        int startPosition = startOffsetAndSize.position;
        int adjustedMaxSize = minOneMessage ? Math.max(maxSize, startOffsetAndSize.size) : maxSize;
        // 本 segment 一次只读到自己末尾，跨 segment 由调用方再发起一次读
        int fetchSize = Math.min(sizeInBytes() - startPosition, adjustedMaxSize);
        if (fetchSize <= 0) {
            return new LogSlice(MemoryRecords.EMPTY, startOffsetAndSize.offset);
        }
        return new LogSlice(fileRecords.slice(startPosition, fetchSize), startOffsetAndSize.offset);
    }

    /**
     * 找时间戳不小于 {@code targetTimestamp} 的第一条记录。
     *
     * <p>先用稀疏索引把扫描起点推到 {@code startingOffset} 附近，再让 {@link FileRecords} 逐 batch
     * 比较 {@code maxTimestamp}：批次级时间戳是批内记录的最大值，所以可以先用它整批跳过。
     *
     * @return 命中结果；本 segment 内没有满足条件的记录时返回 {@code null}
     */
    FileRecords.TimestampAndOffset searchTimestamp(long targetTimestamp, long startingOffset) throws IOException {
        OffsetPosition mapping = index.lookup(startingOffset);
        return fileRecords.searchForTimestamp(
                targetTimestamp, mapping.position(), startingOffset, Records.SOFT_MAX_ARRAY_LENGTH);
    }

    /**
     * 重启恢复：清空索引，顺着 {@code .log} 重建，并把尾部不完整的字节截掉。
     *
     * @return 被截断的字节数
     */
    int recover() throws IOException {
        index.reset();
        int validBytes = 0;
        int lastIndexEntry = 0;
        long recoveredLargestOffset = baseOffset - 1;
        try {
            for (FileChannelRecordBatch batch : fileRecords.batches()) {
                // 校验 batch 头与 CRC，进程被 kill 时写了一半的尾批会在这里抛异常
                batch.ensureValid();
                if (validBytes - lastIndexEntry > indexIntervalBytes) {
                    index.append(batch.lastOffset(), validBytes);
                    lastIndexEntry = validBytes;
                }
                validBytes += batch.sizeInBytes();
                recoveredLargestOffset = batch.lastOffset();
            }
        } catch (CorruptRecordException e) {
            log.warn("Found corrupt records at byte offset {} in {}, truncating the tail", validBytes, file(), e);
        }
        int truncated = fileRecords.sizeInBytes() - validBytes;
        if (truncated > 0) {
            log.info("Truncated {} invalid byte(s) at the end of {}", truncated, file());
            fileRecords.truncateTo(validBytes);
        }
        largestOffset = recoveredLargestOffset;
        bytesSinceLastIndexEntry = 0;
        return truncated;
    }

    void flush() throws IOException {
        fileRecords.flush();
    }

    @Override
    public void close() throws IOException {
        fileRecords.close();
    }

    @Override
    public String toString() {
        return "LogSegment(baseOffset=" + baseOffset
                + ", size=" + sizeInBytes()
                + ", largestOffset=" + largestOffset
                + ", indexEntries=" + index.entries() + ")";
    }
}
