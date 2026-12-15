package org.hongxi.boxship.broker.handler;

import java.io.IOException;
import java.util.Optional;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsTopic;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsPartitionResponse;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsTopicResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.hongxi.boxship.broker.TopicRegistry;
import org.hongxi.boxship.broker.TopicRegistry.TopicInfo;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.ApiResult;
import org.hongxi.boxship.storage.Log;
import org.hongxi.boxship.storage.LogManager;
import org.hongxi.boxship.storage.TimestampOffset;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ListOffsets：按「最早 / 最新 / 某个时间戳」查 offset。
 *
 * <p>{@code seekToBeginning} 与 {@code seekToEnd} 走前两个分支，{@code offsetsForTimes} 走时间戳分支。
 * M1 没有事务，所以 {@code isolationLevel} 不影响结果（READ_COMMITTED 的 LSO 就等于 LEO）。
 */
public final class ListOffsetsHandler implements ApiHandler {

    private static final Logger log = LoggerFactory.getLogger(ListOffsetsHandler.class);

    private final TopicRegistry registry;
    private final LogManager logManager;

    public ListOffsetsHandler(TopicRegistry registry, LogManager logManager) {
        this.registry = registry;
        this.logManager = logManager;
    }

    @Override
    public ApiKeys apiKey() {
        return ApiKeys.LIST_OFFSETS;
    }

    @Override
    public ApiResult handle(RequestContext context, AbstractRequest request) {
        ListOffsetsRequest listOffsetsRequest = (ListOffsetsRequest) request;
        ListOffsetsResponseData responseData = new ListOffsetsResponseData().setThrottleTimeMs(0);

        for (ListOffsetsTopic topic : listOffsetsRequest.topics()) {
            ListOffsetsTopicResponse topicResponse = new ListOffsetsTopicResponse().setName(topic.name());
            for (ListOffsetsPartition partition : topic.partitions()) {
                topicResponse.partitions().add(lookup(topic.name(), partition));
            }
            responseData.topics().add(topicResponse);
        }
        return ApiResult.respond(new ListOffsetsResponse(responseData));
    }

    private ListOffsetsPartitionResponse lookup(String topicName, ListOffsetsPartition partition) {
        ListOffsetsPartitionResponse response = new ListOffsetsPartitionResponse()
                .setPartitionIndex(partition.partitionIndex());

        Optional<TopicInfo> info = registry.byName(topicName);
        int partitionIndex = partition.partitionIndex();
        if (info.isEmpty() || partitionIndex < 0 || partitionIndex >= info.get().numPartitions()) {
            // 查不到的分区不做自动创建：ListOffsets 是只读操作，凭空造 topic 会让客户端困惑
            return notFound(response);
        }

        Log partitionLog;
        try {
            partitionLog = logManager.getOrCreate(new TopicPartition(topicName, partitionIndex));
        } catch (IOException e) {
            log.error("Failed to open log for {}-{}", topicName, partitionIndex, e);
            return response.setErrorCode(Errors.KAFKA_STORAGE_ERROR.code())
                    .setTimestamp(ListOffsetsResponse.UNKNOWN_TIMESTAMP)
                    .setOffset(ListOffsetsResponse.UNKNOWN_OFFSET);
        }

        try {
            long targetTimestamp = partition.timestamp();
            if (targetTimestamp == ListOffsetsRequest.EARLIEST_TIMESTAMP) {
                return found(response, partitionLog.logStartOffset(),
                        ListOffsetsResponse.UNKNOWN_TIMESTAMP, partitionLog.leaderEpoch());
            }
            if (targetTimestamp == ListOffsetsRequest.LATEST_TIMESTAMP) {
                return found(response, partitionLog.highWatermark(),
                        ListOffsetsResponse.UNKNOWN_TIMESTAMP, partitionLog.leaderEpoch());
            }
            Optional<TimestampOffset> byTimestamp = partitionLog.fetchOffsetByTimestamp(targetTimestamp);
            if (byTimestamp.isEmpty()) {
                // 没有比这个时间戳更晚的记录，官方同样是 UNKNOWN_TIMESTAMP + offset -1
                return notFound(response);
            }
            return found(response, byTimestamp.get().offset(), byTimestamp.get().timestamp(),
                    partitionLog.leaderEpoch());
        } catch (IOException e) {
            log.error("Failed to list offsets for {}-{}", topicName, partitionIndex, e);
            return response.setErrorCode(Errors.KAFKA_STORAGE_ERROR.code())
                    .setTimestamp(ListOffsetsResponse.UNKNOWN_TIMESTAMP)
                    .setOffset(ListOffsetsResponse.UNKNOWN_OFFSET);
        }
    }

    private static ListOffsetsPartitionResponse found(ListOffsetsPartitionResponse response,
                                                      long offset,
                                                      long timestamp,
                                                      int leaderEpoch) {
        return response.setErrorCode(Errors.NONE.code())
                .setOffset(offset)
                .setTimestamp(timestamp)
                .setLeaderEpoch(leaderEpoch);
    }

    private static ListOffsetsPartitionResponse notFound(ListOffsetsPartitionResponse response) {
        return response.setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                .setTimestamp(ListOffsetsResponse.UNKNOWN_TIMESTAMP)
                .setOffset(ListOffsetsResponse.UNKNOWN_OFFSET);
    }
}
