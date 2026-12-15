package org.hongxi.boxship.broker;

import java.io.File;

import org.apache.kafka.common.Uuid;
import org.hongxi.boxship.storage.LogConfig;

/**
 * broker 配置。
 *
 * @param nodeId                 broker id，会写进 Metadata 响应的 leaderId / replicaNodes / isrNodes
 * @param clusterId              集群标识。KIP-1242 之后客户端会在 ApiVersions v5+ 请求里带上它做校验
 * @param host                   对外宣告的地址。M1 单机，绑定与宣告是同一个
 * @param port                   监听端口，0 表示随机（实际端口启动后才知道，所以这里不放 advertisedPort）
 * @param dataDir                日志根目录，布局 {@code <dataDir>/<topic>-<partition>/}
 * @param autoCreateTopicsEnable 是否允许 produce / metadata 触发自动建 topic
 * @param defaultPartitions      自动建 topic 时的分区数
 * @param logConfig              单个分区的存储配置
 */
public record BrokerConfig(int nodeId,
                           String clusterId,
                           String host,
                           int port,
                           File dataDir,
                           boolean autoCreateTopicsEnable,
                           int defaultPartitions,
                           LogConfig logConfig) {

    /**
     * 稳定的默认 clusterId。刻意用合法 Uuid 字符串而不是随便一串文本：
     * 客户端某些路径会把它当 Uuid 解析，随手编的字符串会在那些路径上炸。
     */
    public static final String DEFAULT_CLUSTER_ID = new Uuid(0L, 1L).toString();

    public BrokerConfig {
        if (dataDir == null) {
            throw new IllegalArgumentException("dataDir must not be null");
        }
        if (defaultPartitions < 1) {
            throw new IllegalArgumentException("defaultPartitions must be >= 1, got " + defaultPartitions);
        }
    }

    public static BrokerConfig of(int nodeId, String host, int port, File dataDir) {
        return new BrokerConfig(nodeId,
                DEFAULT_CLUSTER_ID,
                host,
                port,
                dataDir,
                true,
                1,
                LogConfig.defaults());
    }
}
