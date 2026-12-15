package org.hongxi.boxship.storage;

/**
 * 单个分区的存储配置。
 *
 * @param segmentBytes        单个 segment 的字节上限，超过后滚动新 segment（对齐官方 {@code segment.bytes}）
 * @param indexIntervalBytes  稀疏索引的间隔：每累计这么多字节才追加一条索引项（对齐官方 {@code index.interval.bytes}）
 */
public record LogConfig(int segmentBytes, int indexIntervalBytes) {

    /** 官方 {@code segment.bytes} 默认值。 */
    public static final int DEFAULT_SEGMENT_BYTES = 1024 * 1024 * 1024;
    /** 官方 {@code index.interval.bytes} 默认值。 */
    public static final int DEFAULT_INDEX_INTERVAL_BYTES = 4 * 1024;

    public LogConfig {
        if (segmentBytes <= 0) {
            throw new IllegalArgumentException("segmentBytes must be > 0, got " + segmentBytes);
        }
        if (indexIntervalBytes < 0) {
            throw new IllegalArgumentException("indexIntervalBytes must be >= 0, got " + indexIntervalBytes);
        }
    }

    public static LogConfig defaults() {
        return new LogConfig(DEFAULT_SEGMENT_BYTES, DEFAULT_INDEX_INTERVAL_BYTES);
    }
}
