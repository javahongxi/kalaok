package org.hongxi.boxship.broker;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.internals.Topic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * topic 元数据注册表：name ↔ topicId 双向映射 + 分区数 + 自动建 topic。
 *
 * <p>M1 只存在内存里，重启后 topicId 会重新随机（分区目录名是 {@code topic-partition}，不含 id，
 * 所以数据不会丢，但客户端缓存的 topicId 会失效并重新拉 metadata）。
 * 元数据持久化是 M3（KRaft）的事，这里先不提前造轮子。
 *
 * @param topicId       topic 的唯一 id，v13+ 的 Produce / v12+ 的 Metadata / v13+ 的 Fetch 都以它为准
 * @param name          topic 名
 * @param numPartitions 分区数
 * @param internal      是否内部 topic（{@code __consumer_offsets} 之类）
 */
public final class TopicRegistry {

    private static final Logger log = LoggerFactory.getLogger(TopicRegistry.class);

    public record TopicInfo(Uuid topicId, String name, int numPartitions, boolean internal) {
    }

    private final Map<String, TopicInfo> byName = new ConcurrentHashMap<>();
    private final Map<Uuid, TopicInfo> byId = new ConcurrentHashMap<>();
    private final boolean autoCreateEnable;
    private final int defaultPartitions;

    public TopicRegistry(boolean autoCreateEnable, int defaultPartitions) {
        this.autoCreateEnable = autoCreateEnable;
        this.defaultPartitions = defaultPartitions;
    }

    public Optional<TopicInfo> byName(String name) {
        return Optional.ofNullable(byName.get(name));
    }

    public Optional<TopicInfo> byId(Uuid topicId) {
        if (topicId == null || Uuid.ZERO_UUID.equals(topicId)) {
            return Optional.empty();
        }
        return Optional.ofNullable(byId.get(topicId));
    }

    public Collection<TopicInfo> all() {
        return byName.values();
    }

    /** {@code FetchRequest.fetchData} 需要一份 topicId → name 的映射来还原 v13+ 请求里的 topic。 */
    public Map<Uuid, String> idToName() {
        Map<Uuid, String> result = new HashMap<>(byId.size());
        byId.forEach((id, info) -> result.put(id, info.name()));
        return result;
    }

    public boolean autoCreateEnabled() {
        return autoCreateEnable;
    }

    /**
     * 取已有 topic，没有且允许自动创建时建一个。
     *
     * @return 不存在且不允许自动创建时返回 empty，由调用方决定回哪个错误码
     * @throws InvalidTopicException topic 名不合法
     */
    public Optional<TopicInfo> getOrCreate(String name) {
        TopicInfo existing = byName.get(name);
        if (existing != null) {
            return Optional.of(existing);
        }
        if (!autoCreateEnable) {
            return Optional.empty();
        }
        return Optional.of(create(name));
    }

    private synchronized TopicInfo create(String name) {
        TopicInfo existing = byName.get(name);
        if (existing != null) {
            return existing;
        }
        Topic.validate(name);
        TopicInfo info = new TopicInfo(Uuid.randomUuid(), name, defaultPartitions, Topic.isInternal(name));
        byName.put(name, info);
        byId.put(info.topicId(), info);
        log.info("Auto-created topic {} (id={}, partitions={})", name, info.topicId(), info.numPartitions());
        return info;
    }
}
