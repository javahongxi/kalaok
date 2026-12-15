package org.hongxi.boxship.broker.handler;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponsePartition;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseTopic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.hongxi.boxship.broker.TopicRegistry;
import org.hongxi.boxship.broker.TopicRegistry.TopicInfo;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.ApiResult;

/**
 * Metadata：告诉客户端「有哪些 topic、每个分区的 leader 是谁、broker 列表长什么样」。
 *
 * <p>M1 单 broker，所以 leader / replica / isr 全是自己，{@code leaderEpoch} 恒为
 * {@link RecordBatch#NO_PARTITION_LEADER_EPOCH}（还没引入 epoch 机制），
 * {@code controllerId} 恒为 {@link MetadataResponse#NO_CONTROLLER_ID}（还没实现 controller，M3 做）。
 */
public final class MetadataHandler implements ApiHandler {

    /**
     * 用 Supplier 而不是直接持有 Node：端口可能是 0（随机），
     * 而 Node 要到网络层绑定完才能确定，handler 却必须先于网络层创建。
     */
    private final Supplier<Node> nodeSupplier;
    private final String clusterId;
    private final TopicRegistry registry;

    public MetadataHandler(Supplier<Node> nodeSupplier, String clusterId, TopicRegistry registry) {
        this.nodeSupplier = nodeSupplier;
        this.clusterId = clusterId;
        this.registry = registry;
    }

    @Override
    public ApiKeys apiKey() {
        return ApiKeys.METADATA;
    }

    @Override
    public ApiResult handle(RequestContext context, AbstractRequest request) {
        MetadataRequest metadataRequest = (MetadataRequest) request;
        List<MetadataResponseTopic> topics = new ArrayList<>();

        if (metadataRequest.isAllTopics()) {
            // 全量查询不允许触发自动创建，否则会凭空造出一个叫 "" 的 topic
            for (TopicInfo info : registry.all()) {
                topics.add(knownTopic(info));
            }
        } else {
            // 名字与 topicId 是二选一，不是并集：请求里只要出现非零 topicId，整份就按 id 解析。
            // MetadataRequest.topicIds() 会把每个条目都映射出来，而按名字查询的条目 topicId 是
            // schema 默认的 ZERO_UUID；不过滤掉就会凭空多出一条 UNKNOWN_TOPIC_ID 响应，
            // 客户端把它当成可恢复错误，白白重试一轮 metadata。
            List<Uuid> topicIds = metadataRequest.topicIds().stream()
                    .filter(topicId -> !Uuid.ZERO_UUID.equals(topicId))
                    .distinct()
                    .toList();
            if (topicIds.isEmpty()) {
                boolean allowAutoCreate = metadataRequest.allowAutoTopicCreation() && registry.autoCreateEnabled();
                for (String name : metadataRequest.topics()) {
                    Optional<TopicInfo> info = allowAutoCreate ? registry.getOrCreate(name) : registry.byName(name);
                    topics.add(info.map(this::knownTopic).orElseGet(() -> unknownTopicByName(name)));
                }
            } else {
                // v12+ 允许客户端只带 topicId 查询（它可能只知道 id 不知道名字）
                for (Uuid topicId : topicIds) {
                    topics.add(registry.byId(topicId)
                            .map(this::knownTopic)
                            .orElseGet(() -> unknownTopicById(topicId)));
                }
            }
        }

        MetadataResponse response = MetadataResponse.prepareResponse(
                context.apiVersion(),
                0,
                List.of(nodeSupplier.get()),
                clusterId,
                MetadataResponse.NO_CONTROLLER_ID,
                topics,
                // schema 默认值，意思是「未告知」。boxship 还没做 ACL，算不出真实的权限位，
                // 官方在不携带授权信息时也是回这个默认值
                Integer.MIN_VALUE);
        return ApiResult.respond(response);
    }

    private MetadataResponseTopic knownTopic(TopicInfo info) {
        int leaderId = nodeSupplier.get().id();
        MetadataResponseTopic topic = new MetadataResponseTopic()
                .setErrorCode(Errors.NONE.code())
                .setName(info.name())
                .setTopicId(info.topicId())
                .setIsInternal(info.internal());
        for (int partition = 0; partition < info.numPartitions(); partition++) {
            topic.partitions().add(new MetadataResponsePartition()
                    .setErrorCode(Errors.NONE.code())
                    .setPartitionIndex(partition)
                    // 单 broker：leader / replica / isr 都是本节点，M2 引入 ISR 后才会分开
                    .setLeaderId(leaderId)
                    .setLeaderEpoch(RecordBatch.NO_PARTITION_LEADER_EPOCH)
                    .setReplicaNodes(List.of(leaderId))
                    .setIsrNodes(List.of(leaderId))
                    .setOfflineReplicas(List.of()));
        }
        return topic;
    }

    private static MetadataResponseTopic unknownTopicByName(String name) {
        return new MetadataResponseTopic()
                .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                .setName(name)
                .setIsInternal(false);
    }

    private static MetadataResponseTopic unknownTopicById(Uuid topicId) {
        return new MetadataResponseTopic()
                .setErrorCode(Errors.UNKNOWN_TOPIC_ID.code())
                .setTopicId(topicId)
                .setIsInternal(false);
    }
}
