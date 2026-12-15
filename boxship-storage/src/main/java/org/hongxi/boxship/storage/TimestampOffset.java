package org.hongxi.boxship.storage;

/**
 * 按时间戳查找的结果。
 *
 * @param timestamp 命中记录的时间戳
 * @param offset    命中记录的 offset
 */
public record TimestampOffset(long timestamp, long offset) {
}
