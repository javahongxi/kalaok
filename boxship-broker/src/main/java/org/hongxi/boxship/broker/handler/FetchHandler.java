package org.hongxi.boxship.broker.handler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.FetchResponseData.FetchableTopicResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.hongxi.boxship.broker.TopicRegistry;
import org.hongxi.boxship.broker.TopicRegistry.TopicInfo;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.ApiResult;
import org.hongxi.boxship.storage.Log;
import org.hongxi.boxship.storage.LogManager;
import org.hongxi.boxship.storage.LogSlice;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fetch：把日志切片直接挂进响应，让 {@code SendBuilder} 走零拷贝路径发出去。
 *
 * <p>M1 的三处简化：
 * <ul>
 *   <li>没有 DelayedFetch —— 没数据就立刻回空响应，客户端靠自己的 {@code fetch.max.wait.ms} 退避重试；
 *       官方会把请求挂在 purgatory 里等 HW 推进，M2 有副本之后才需要；</li>
 *   <li>不支持 fetch session —— {@code sessionId} 恒回 0，客户端每次都发全量请求，功能正确但少了增量优化；</li>
 *   <li>只读不越过 highWatermark 的数据；单 broker 下 HW == LEO，所以实际就是全部已落盘数据。</li>
 * </ul>
 */
public final class FetchHandler implements ApiHandler {

    private static final Logger log = LoggerFactory.getLogger(FetchHandler.class);

    private final TopicRegistry registry;
    private final LogManager logManager;

    public FetchHandler(TopicRegistry registry, LogManager logManager) {
        this.registry = registry;
        this.logManager = logManager;
    }

    @Override
    public ApiKeys apiKey() {
        return ApiKeys.FETCH;
    }

    @Override
    public ApiResult handle(RequestContext context, AbstractRequest request) {
        FetchRequest fetchRequest = (FetchRequest) request;
        // v13+ 的请求里只有 topicId，需要这份映射才能还原出 topic 名
        Map<TopicIdPartition, FetchRequest.PartitionData> fetchData = fetchRequest.fetchData(registry.idToName());

        FetchResponseData responseData = new FetchResponseData()
                .setThrottleTimeMs(0)
                .setErrorCode(Errors.NONE.code())
                .setSessionId(0);

        // 保持请求里的 topic 顺序，便于对着抓包排查
        Map<Uuid, FetchableTopicResponse> byTopic = new LinkedHashMap<>();
        for (Map.Entry<TopicIdPartition, FetchRequest.PartitionData> entry : fetchData.entrySet()) {
            TopicIdPartition topicIdPartition = entry.getKey();
            FetchableTopicResponse topicResponse = byTopic.computeIfAbsent(
                    topicIdPartition.topicId(),
                    id -> new FetchableTopicResponse().setTopic(topicIdPartition.topic()).setTopicId(id));
            topicResponse.partitions().add(readPartition(topicIdPartition, entry.getValue(), fetchRequest));
        }

        responseData.setResponses(new ArrayList<>(byTopic.values()));
        return ApiResult.respond(FetchResponse.of(responseData));
    }

    private FetchResponseData.PartitionData readPartition(TopicIdPartition topicIdPartition,
                                                          FetchRequest.PartitionData partitionData,
                                                          FetchRequest fetchRequest) {
        FetchResponseData.PartitionData response = new FetchResponseData.PartitionData()
                .setPartitionIndex(topicIdPartition.partition())
                .setPreferredReadReplica(-1);

        Optional<TopicInfo> info = registry.byId(topicIdPartition.topicId());
        if (info.isEmpty()) {
            return reject(response, Errors.UNKNOWN_TOPIC_ID);
        }
        // 请求若同时带了名字，必须与 id 对得上，否则说明客户端拿着过期的元数据缓存
        String requestTopicName = topicIdPartition.topic();
        if (requestTopicName != null && !requestTopicName.isEmpty() && !requestTopicName.equals(info.get().name())) {
            return reject(response, Errors.UNKNOWN_TOPIC_ID);
        }
        if (topicIdPartition.partition() < 0 || topicIdPartition.partition() >= info.get().numPartitions()) {
            return reject(response, Errors.UNKNOWN_TOPIC_OR_PARTITION);
        }

        Log partitionLog;
        try {
            partitionLog = logManager.getOrCreate(new TopicPartition(info.get().name(), topicIdPartition.partition()));
        } catch (IOException e) {
            log.error("Failed to open log for {}", topicIdPartition, e);
            return reject(response, Errors.KAFKA_STORAGE_ERROR);
        }

        long highWatermark = partitionLog.highWatermark();
        response.setHighWatermark(highWatermark)
                // M1 没有事务，last stable offset 就是 high watermark
                .setLastStableOffset(highWatermark)
                .setLogStartOffset(partitionLog.logStartOffset());

        // 分区级上限与请求级上限取小，官方同样如此
        int maxBytes = Math.min(partitionData.maxBytes, fetchRequest.maxBytes());
        try {
            LogSlice slice = partitionLog.read(partitionData.fetchOffset, maxBytes);
            // slice.records() 是 FileRecords 时，SendBuilder 会交给 DefaultRecordsSend，
            // 最终由 FileChannel.transferTo 直接从 page cache 写到 socket，全程不进堆
            response.setErrorCode(Errors.NONE.code()).setRecords(slice.records());
        } catch (OffsetOutOfRangeException e) {
            // 客户端会拿响应里的 highWatermark / logStartOffset 自己决定 seek 到哪
            log.debug("Fetch offset out of range for {}: {}", topicIdPartition, e.getMessage());
            return reject(response, Errors.OFFSET_OUT_OF_RANGE);
        } catch (IOException e) {
            log.error("Failed to read {} from offset {}", topicIdPartition, partitionData.fetchOffset, e);
            return reject(response, Errors.KAFKA_STORAGE_ERROR);
        }
        return response;
    }

    /** 只改错误码，highWatermark / logStartOffset 等已经设好的字段要保留，客户端要靠它们纠偏。 */
    private static FetchResponseData.PartitionData reject(FetchResponseData.PartitionData response, Errors error) {
        return response.setErrorCode(error.code());
    }
}
