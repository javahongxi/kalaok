package org.hongxi.boxship.storage;

import org.apache.kafka.common.record.internal.BaseRecords;

/**
 * 一次读取的结果。
 *
 * <p>{@code records} 的类型决定走哪条发送路径：
 * <ul>
 *   <li>{@code FileRecords}：{@code SendBuilder} 会把它交给 {@code DefaultRecordsSend}，
 *       最终由 {@code FileChannel.transferTo} 直接从 page cache 发到 socket —— 零拷贝路径；</li>
 *   <li>{@code MemoryRecords}：普通堆内 buffer 拷贝，没有数据时用它（{@code MemoryRecords.EMPTY}）。</li>
 * </ul>
 *
 * @param records     读到的记录集，可直接塞进 {@code FetchResponseData.PartitionData}
 * @param firstOffset 第一个返回 batch 的 base offset
 */
public record LogSlice(BaseRecords records, long firstOffset) {

    public int sizeInBytes() {
        return records.sizeInBytes();
    }
}
