package org.hongxi.boxship.broker.handler;

import java.io.IOException;
import java.util.Optional;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceRequestData.PartitionProduceData;
import org.apache.kafka.common.message.ProduceRequestData.TopicProduceData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.ProduceResponseData.PartitionProduceResponse;
import org.apache.kafka.common.message.ProduceResponseData.TopicProduceResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.BaseRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.hongxi.boxship.broker.TopicRegistry;
import org.hongxi.boxship.broker.TopicRegistry.TopicInfo;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.ApiResult;
import org.hongxi.boxship.storage.Log;
import org.hongxi.boxship.storage.LogAppendInfo;
import org.hongxi.boxship.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Produce：把客户端批次原样落盘，只就地改写 batch 头里的 base offset。
 *
 * <p>acks 的三种取值决定了响应形态，这里必须和官方一致：
 * <ul>
 *   <li>{@code acks=0}：成功时一个字节都不回（客户端 {@code expectResponse=false}，
 *       send 写完就本地完成请求）；出错时直接断连 —— 因为客户端根本不会读响应，
 *       多发的字节会被它当成下一个响应的开头，协议就此错位；</li>
 *   <li>{@code acks=1}：落盘即回响应，单 broker 下这就是全部；</li>
 *   <li>{@code acks=-1}：等 ISR 全部确认。M1 没有副本，ISR 就是自己，行为等同 acks=1，M2 再区分。</li>
 * </ul>
 */
public final class ProduceHandler implements ApiHandler {

    private static final Logger log = LoggerFactory.getLogger(ProduceHandler.class);

    private final TopicRegistry registry;
    private final LogManager logManager;

    public ProduceHandler(TopicRegistry registry, LogManager logManager) {
        this.registry = registry;
        this.logManager = logManager;
    }

    @Override
    public ApiKeys apiKey() {
        return ApiKeys.PRODUCE;
    }

    @Override
    public ApiResult handle(RequestContext context, AbstractRequest request) {
        ProduceRequest produceRequest = (ProduceRequest) request;
        ProduceRequestData data = produceRequest.data();
        short version = produceRequest.version();

        // 事务要先走 InitProducerId 建立 producer state，boxship 到 M6 才做。
        // 回 TRANSACTIONAL_ID_NOT_FOUND 而不是笼统的 INVALID_REQUEST：
        // 客户端会抛 TransactionalIdNotFoundException，报错信息直指「这个事务 id 我不认识」，比「请求非法」好查得多
        String transactionalId = data.transactionalId();
        Errors unsupported = (transactionalId != null && !transactionalId.isEmpty())
                ? Errors.TRANSACTIONAL_ID_NOT_FOUND
                : null;

        ProduceResponseData responseData = new ProduceResponseData();
        boolean hasError = unsupported != null;

        for (TopicProduceData topicData : data.topicData()) {
            String topicName = resolveTopicName(topicData);
            TopicProduceResponse topicResponse = new TopicProduceResponse()
                    .setName(topicName)
                    .setTopicId(topicData.topicId());
            for (PartitionProduceData partitionData : topicData.partitionData()) {
                PartitionProduceResponse partitionResponse = new PartitionProduceResponse()
                        .setIndex(partitionData.index());
                Errors error = (unsupported != null)
                        ? reject(partitionResponse, unsupported)
                        : append(topicName, partitionData, version, partitionResponse);
                if (error != Errors.NONE) {
                    hasError = true;
                }
                topicResponse.partitionResponses().add(partitionResponse);
            }
            responseData.responses().add(topicResponse);
        }

        if (data.acks() == 0) {
            return hasError ? ApiResult.close() : ApiResult.noResponse();
        }
        return ApiResult.respond(new ProduceResponse(responseData));
    }

    /**
     * v13+ 的客户端只发 topicId，topic 名要由 broker 反查；查不到就是 UNKNOWN_TOPIC_ID。
     */
    private String resolveTopicName(TopicProduceData topicData) {
        Uuid topicId = topicData.topicId();
        if (topicId == null || Uuid.ZERO_UUID.equals(topicId)) {
            return topicData.name();
        }
        return registry.byId(topicId).map(TopicInfo::name).orElse(null);
    }

    private Errors append(String topicName,
                          PartitionProduceData partitionData,
                          short version,
                          PartitionProduceResponse response) {
        if (topicName == null) {
            return reject(response, Errors.UNKNOWN_TOPIC_ID);
        }
        Optional<TopicInfo> info = registry.getOrCreate(topicName);
        if (info.isEmpty()) {
            return reject(response, Errors.UNKNOWN_TOPIC_OR_PARTITION);
        }
        int partition = partitionData.index();
        if (partition < 0 || partition >= info.get().numPartitions()) {
            return reject(response, Errors.UNKNOWN_TOPIC_OR_PARTITION);
        }

        BaseRecords baseRecords = partitionData.records();
        if (!(baseRecords instanceof MemoryRecords records)) {
            return reject(response, Errors.INVALID_REQUEST);
        }

        try {
            // 官方要求每个分区恰好一个 V2 批次，这里照抄这条校验，省得后面自己踩坑
            ProduceRequest.validateRecords(version, records);
            Log partitionLog = logManager.getOrCreate(new TopicPartition(topicName, partition));
            LogAppendInfo appendInfo = partitionLog.appendAsLeader(records);
            response.setErrorCode(Errors.NONE.code())
                    .setBaseOffset(appendInfo.firstOffset())
                    // 不做 log append time，沿用客户端的 create time，所以是 -1
                    .setLogAppendTimeMs(-1L)
                    .setLogStartOffset(partitionLog.logStartOffset());
            return Errors.NONE;
        } catch (ApiException e) {
            log.warn("Rejected produce to {}-{}: {}", topicName, partition, e.toString());
            return reject(response, Errors.forException(e));
        } catch (IOException e) {
            log.error("Failed to append to {}-{}", topicName, partition, e);
            return reject(response, Errors.KAFKA_STORAGE_ERROR);
        }
    }

    private static Errors reject(PartitionProduceResponse response, Errors error) {
        response.setErrorCode(error.code())
                .setBaseOffset(-1L)
                .setLogAppendTimeMs(-1L)
                .setLogStartOffset(-1L);
        return error;
    }
}
