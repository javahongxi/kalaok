package org.hongxi.boxship.network;

import java.io.IOException;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.memory.MemoryPool;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.KafkaChannel;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.network.NetworkReceive;
import org.apache.kafka.common.network.NetworkSend;
import org.apache.kafka.common.network.PlaintextChannelBuilder;
import org.apache.kafka.common.network.Selector;
import org.apache.kafka.common.network.Send;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.slf4j.Logger;

/**
 * 单线程事件循环，形状对齐官方 {@code kafka.network.Processor}：
 * <pre>
 *   configureNewConnections() -&gt; poll() -&gt; processCompletedReceives()
 *                                       -&gt; processCompletedSends()
 *                                       -&gt; processDisconnected()
 * </pre>
 *
 * <p>与官方的差异：M1 的请求处理直接在本线程内联完成，不经过 RequestChannel 队列。
 * 因此 mute/unmute 状态机简化为「读完即 mute；响应写完或决定不响应时 unmute」，
 * 保证一个连接上同时只有一个在途请求，顺序与客户端发送顺序一致。
 */
final class Processor extends Thread {

    private final int id;
    private final Logger log;
    private final RequestHandler handler;
    private final NetworkConfig config;
    private final Selector selector;
    private final BlockingQueue<NewConnection> newConnections;
    private final CountDownLatch startupLatch = new CountDownLatch(1);
    private volatile boolean running = true;

    Processor(int id, RequestHandler handler, NetworkConfig config, Metrics metrics, Time time) {
        super("boxship-processor-" + id);
        this.id = id;
        this.handler = handler;
        this.config = config;
        this.newConnections = new ArrayBlockingQueue<>(config.newConnectionQueueCapacity());
        LogContext logContext = new LogContext("[Processor=" + id + "] ");
        this.log = logContext.logger(Processor.class);
        this.selector = new Selector(
                config.maxReceiveSize(),
                config.connectionMaxIdleMs(),
                metrics,
                time,
                "boxship-network",
                Map.of("processor", String.valueOf(id)),
                true,
                false,
                plaintextChannelBuilder(),
                MemoryPool.NONE,
                logContext);
    }

    /**
     * 官方 broker 用 {@code ChannelBuilders.serverChannelBuilder(...)}，那条路径里已经 configure 过了。
     * M1 只有 PLAINTEXT，直接建 {@link PlaintextChannelBuilder}，但 {@code configure} 不能省：
     * 建 Authenticator 时 {@code ChannelBuilders.createPrincipalBuilder} 会去读这个 map，
     * 传 null 会 NPE，导致每条连接在 register 阶段就被拒。空 map 即用默认的 principal builder。
     */
    private static PlaintextChannelBuilder plaintextChannelBuilder() {
        PlaintextChannelBuilder builder =
                new PlaintextChannelBuilder(ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT));
        builder.configure(Map.of());
        return builder;
    }

    int id() {
        return id;
    }

    /** 由 Acceptor 调用，把新连接排进本线程的队列。 */
    void accept(String connectionId, SocketChannel channel) {
        if (!newConnections.offer(new NewConnection(connectionId, channel))) {
            log.error("New connection queue is full, closing {}", connectionId);
            Acceptor.closeQuietly(channel);
            return;
        }
        selector.wakeup();
    }

    void awaitStartup() throws InterruptedException {
        startupLatch.await();
    }

    @Override
    public void run() {
        startupLatch.countDown();
        try {
            while (running) {
                configureNewConnections();
                selector.poll(config.pollTimeoutMs());
                processCompletedReceives();
                processCompletedSends();
                processDisconnected();
            }
        } catch (Throwable t) {
            log.error("Processor aborted by unexpected error", t);
        } finally {
            closeSelector();
        }
        log.info("Processor {} stopped", id);
    }

    private void configureNewConnections() {
        if (newConnections.isEmpty()) {
            return;
        }
        List<NewConnection> pending = new ArrayList<>();
        newConnections.drainTo(pending);
        for (NewConnection connection : pending) {
            if (!running) {
                Acceptor.closeQuietly(connection.channel());
                continue;
            }
            try {
                selector.register(connection.id(), connection.channel());
            } catch (IOException e) {
                log.error("Error registering connection {}", connection.id(), e);
                Acceptor.closeQuietly(connection.channel());
            }
        }
    }

    private void processCompletedReceives() {
        for (NetworkReceive receive : selector.completedReceives()) {
            String connectionId = receive.source();
            KafkaChannel channel = selector.channel(connectionId);
            if (channel == null) {
                continue;
            }
            // 读完立即 mute：响应处理完之前不再读这个连接上的下一条请求
            selector.mute(connectionId);
            try {
                RequestOutcome outcome = handler.onRequest(
                        connectionId, channel.socketAddress(), channel.socketPort(), receive.payload());
                handleOutcome(connectionId, outcome);
            } catch (Throwable t) {
                // 与官方 processChannelException 一致：解析/处理异常一律断连，不回错误响应
                log.error("Unhandled error while processing request from {}, closing connection", connectionId, t);
                closeConnection(connectionId);
            }
        }
    }

    private void handleOutcome(String connectionId, RequestOutcome outcome) {
        if (outcome == null || outcome.closeConnection()) {
            closeConnection(connectionId);
            return;
        }
        Send send = outcome.send();
        if (send == null) {
            // 对齐官方 NoOpResponse（acks=0 成功）：一个字节都不写，直接解除 mute
            tryUnmute(connectionId);
            return;
        }
        selector.send(new NetworkSend(connectionId, send));
    }

    private void processCompletedSends() {
        for (NetworkSend send : selector.completedSends()) {
            tryUnmute(send.destinationId());
        }
    }

    private void processDisconnected() {
        for (String connectionId : selector.disconnected().keySet()) {
            log.debug("Connection {} disconnected", connectionId);
            handler.onDisconnect(connectionId);
        }
    }

    private void closeConnection(String connectionId) {
        KafkaChannel channel = selector.channel(connectionId);
        if (channel == null) {
            return;
        }
        handler.onDisconnect(connectionId);
        selector.close(connectionId);
    }

    private void tryUnmute(String connectionId) {
        if (selector.channel(connectionId) != null) {
            selector.unmute(connectionId);
        }
    }

    private void closeSelector() {
        running = false;
        try {
            selector.close();
        } catch (Throwable t) {
            log.error("Error closing selector of processor {}", id, t);
        }
    }

    void shutdown() {
        running = false;
        selector.wakeup();
    }
}
