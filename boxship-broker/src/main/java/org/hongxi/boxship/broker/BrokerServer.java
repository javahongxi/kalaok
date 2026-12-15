package org.hongxi.boxship.broker;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.protocol.ApiKeys;
import org.hongxi.boxship.broker.handler.ApiVersionsHandler;
import org.hongxi.boxship.broker.handler.FetchHandler;
import org.hongxi.boxship.broker.handler.ListOffsetsHandler;
import org.hongxi.boxship.broker.handler.MetadataHandler;
import org.hongxi.boxship.broker.handler.ProduceHandler;
import org.hongxi.boxship.network.NetworkConfig;
import org.hongxi.boxship.network.NetworkServer;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.RequestDispatcher;
import org.hongxi.boxship.protocol.SupportedApis;
import org.hongxi.boxship.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 单 broker 装配：存储 + 元数据 + 5 个 RPC handler + 网络层。
 *
 * <p>M1 的能力边界就是 {@link #SUPPORTED_APIS}：ApiVersions 只宣告这 5 个，
 * 客户端因此不会发别的请求；万一发了，{@link RequestDispatcher} 会断连并在日志里留下原因。
 */
public final class BrokerServer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(BrokerServer.class);

    /** M1 实现的全部 RPC。往这里加一个 key，就必须同时注册对应的 handler，否则启动即失败。 */
    private static final EnumSet<ApiKeys> SUPPORTED_APIS = EnumSet.of(
            ApiKeys.API_VERSIONS,
            ApiKeys.METADATA,
            ApiKeys.PRODUCE,
            ApiKeys.FETCH,
            ApiKeys.LIST_OFFSETS);

    private final BrokerConfig config;
    private final SupportedApis supportedApis;
    private final TopicRegistry topicRegistry;
    private final LogManager logManager;
    private final NetworkServer networkServer;
    private final AtomicReference<Node> nodeRef = new AtomicReference<>();
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    public BrokerServer(BrokerConfig config) throws IOException {
        this.config = config;
        this.topicRegistry = new TopicRegistry(config.autoCreateTopicsEnable(), config.defaultPartitions());
        this.logManager = LogManager.open(config.dataDir(), config.logConfig());
        this.supportedApis = SupportedApis.of(SUPPORTED_APIS);

        List<ApiHandler> handlers = List.of(
                new ApiVersionsHandler(supportedApis, config.clusterId(), config.nodeId()),
                new MetadataHandler(nodeRef::get, config.clusterId(), topicRegistry),
                new ProduceHandler(topicRegistry, logManager),
                new FetchHandler(topicRegistry, logManager),
                new ListOffsetsHandler(topicRegistry, logManager));
        RequestDispatcher dispatcher = new RequestDispatcher(supportedApis, handlers);

        // 构造 NetworkServer 时就已经 bind 了端口，所以紧接着就能确定 Node 的真实端口
        this.networkServer = new NetworkServer(NetworkConfig.of(config.port()), dispatcher);
        this.nodeRef.set(new Node(config.nodeId(), config.host(), networkServer.port()));
    }

    public void startup() throws IOException {
        networkServer.startup();
        log.info("boxship broker {} listening on {}:{} (clusterId={}, dataDir={})",
                config.nodeId(), config.host(), networkServer.port(), config.clusterId(),
                config.dataDir().getAbsolutePath());
        log.info("Advertising apis: {}", supportedApis.apiKeys());
    }

    public int port() {
        return networkServer.port();
    }

    public Node node() {
        return nodeRef.get();
    }

    public BrokerConfig config() {
        return config;
    }

    public SupportedApis supportedApis() {
        return supportedApis;
    }

    public TopicRegistry topicRegistry() {
        return topicRegistry;
    }

    public LogManager logManager() {
        return logManager;
    }

    /** 阻塞直到 {@link #close()} 被调用。 */
    public void awaitShutdown() throws InterruptedException {
        shutdownLatch.await();
    }

    @Override
    public void close() {
        networkServer.close();
        logManager.close();
        shutdownLatch.countDown();
        log.info("boxship broker {} stopped", config.nodeId());
    }

    /**
     * 独立启动一个 broker：{@code java -cp ... BrokerServer [port] [dataDir]}。
     */
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9092;
        File dataDir = new File(args.length > 1 ? args[1] : System.getProperty("java.io.tmpdir") + "/boxship-data");
        BrokerServer server = new BrokerServer(BrokerConfig.of(1, "localhost", port, dataDir));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "boxship-shutdown-hook"));
        server.startup();
        server.awaitShutdown();
    }
}
