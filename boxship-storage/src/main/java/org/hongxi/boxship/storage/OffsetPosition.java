package org.hongxi.boxship.storage;

/**
 * 稀疏索引的一项：逻辑 offset 到 segment 内物理位置的映射。
 *
 * @param offset   该索引项覆盖到的最后一个逻辑 offset（batch 的 lastOffset）
 * @param position 对应 batch 在 segment 文件内的起始物理位置
 */
public record OffsetPosition(long offset, int position) {
}
