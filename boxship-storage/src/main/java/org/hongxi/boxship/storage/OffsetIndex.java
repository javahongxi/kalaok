package org.hongxi.boxship.storage;

/**
 * segment 内的稀疏 offset 索引，只存在于内存。
 *
 * <p>为什么不做成 mmap 文件：官方 {@code OffsetIndex} 落盘 + mmap 是为了重启后免扫描。
 * boxship M1 选择重启时扫描 {@code .log} 重建（见 {@link LogSegment#recover()}），
 * 换来更少的文件格式细节；等需要优化冷启动时再把索引落盘。
 *
 * <p>「稀疏」体现在：不是每个 batch 都记一项，而是每累计 {@code indexIntervalBytes} 字节记一项，
 * 查找时先二分定位到不大于目标 offset 的最近索引项，再从那个物理位置线性扫描 batch。
 */
final class OffsetIndex {

    private static final int INITIAL_CAPACITY = 16;

    private final long baseOffset;
    private long[] offsets;
    private int[] positions;
    private int entries;
    private long lastOffset;

    OffsetIndex(long baseOffset) {
        this.baseOffset = baseOffset;
        this.offsets = new long[INITIAL_CAPACITY];
        this.positions = new int[INITIAL_CAPACITY];
        this.lastOffset = baseOffset;
    }

    /**
     * 追加一项。offset 必须严格递增，否则说明调用方给的物理位置/offset 已经错乱。
     */
    void append(long offset, int position) {
        if (offset <= lastOffset) {
            throw new IllegalArgumentException(
                    "Attempt to append non-monotonic offset " + offset + " after " + lastOffset
                            + " to index of segment with base offset " + baseOffset);
        }
        if (entries == offsets.length) {
            grow();
        }
        offsets[entries] = offset;
        positions[entries] = position;
        entries++;
        lastOffset = offset;
    }

    /**
     * 找不大于 {@code targetOffset} 的最近一项；索引为空或目标比首项还小时退回 segment 起点。
     * 调用方仍需从返回的物理位置开始线性扫描，才能定位到真正包含 targetOffset 的 batch。
     */
    OffsetPosition lookup(long targetOffset) {
        if (entries == 0 || targetOffset <= offsets[0]) {
            return new OffsetPosition(baseOffset, 0);
        }
        int low = 0;
        int high = entries - 1;
        while (low < high) {
            // 上取整，保证 low 一定前进，不会死循环
            int mid = low + ((high - low + 1) >>> 1);
            if (offsets[mid] <= targetOffset) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return new OffsetPosition(offsets[low], positions[low]);
    }

    /** 恢复时先清空，再照着 {@code .log} 重建。 */
    void reset() {
        entries = 0;
        lastOffset = baseOffset;
    }

    long baseOffset() {
        return baseOffset;
    }

    long lastOffset() {
        return lastOffset;
    }

    int entries() {
        return entries;
    }

    private void grow() {
        int newCapacity = offsets.length * 2;
        long[] newOffsets = new long[newCapacity];
        int[] newPositions = new int[newCapacity];
        System.arraycopy(offsets, 0, newOffsets, 0, entries);
        System.arraycopy(positions, 0, newPositions, 0, entries);
        offsets = newOffsets;
        positions = newPositions;
    }
}
