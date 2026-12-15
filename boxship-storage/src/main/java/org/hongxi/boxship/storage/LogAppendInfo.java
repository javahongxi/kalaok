package org.hongxi.boxship.storage;

/**
 * 一次写入的结果，broker 用它填 ProduceResponse。
 *
 * @param firstOffset  本批分配到的第一个 offset
 * @param lastOffset   本批分配到的最后一个 offset（即 ProduceResponse 里的 baseOffset 语义由 firstOffset 承担）
 * @param numRecords   本批包含的记录条数
 * @param sizeInBytes  落盘字节数
 */
public record LogAppendInfo(long firstOffset, long lastOffset, int numRecords, int sizeInBytes) {
}
