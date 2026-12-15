package org.hongxi.boxship.network;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ServerSocketChannel;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 网络服务门面：一个 Acceptor + N 个 Processor。
 *
 * <p>只暴露三件事：绑定端口、启动、关闭。请求语义全部由 {@link RequestHandler} 决定。
 */
public final class NetworkServer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(NetworkServer.class);

    private final NetworkConfig config;
    private final Metrics metrics;
    private final boolean closeMetrics;
    private final ServerSocketChannel serverChannel;
    private final List<Processor> processors;
    private final Acceptor acceptor;
    private volatile boolean started;

    public NetworkServer(NetworkConfig config, RequestHandler handler) throws IOException {
        this(config, handler, new Metrics(), Time.SYSTEM, true);
    }

    public NetworkServer(NetworkConfig config, RequestHandler handler, Metrics metrics, Time time) throws IOException {
        this(config, handler, metrics, time, false);
    }

    private NetworkServer(NetworkConfig config,
                          RequestHandler handler,
                          Metrics metrics,
                          Time time,
                          boolean closeMetrics) throws IOException {
        this.config = config;
        this.metrics = metrics;
        this.closeMetrics = closeMetrics;
        this.serverChannel = Acceptor.bind(config.port());
        this.processors = new ArrayList<>(config.numProcessorThreads());
        for (int i = 0; i < config.numProcessorThreads(); i++) {
            this.processors.add(new Processor(i, handler, config, metrics, time));
        }
        this.acceptor = new Acceptor(serverChannel, processors);
    }

    /** 实际监听端口，配置为 0 时由 OS 分配。 */
    public int port() {
        return acceptor.port();
    }

    public NetworkConfig config() {
        return config;
    }

    public void startup() throws IOException {
        if (started) {
            return;
        }
        for (Processor processor : processors) {
            processor.start();
        }
        for (Processor processor : processors) {
            try {
                processor.awaitStartup();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while waiting for processor " + processor.id());
            }
        }
        acceptor.start();
        started = true;
        log.info("Network server started on port {} with {} processor(s)", port(), processors.size());
    }

    @Override
    public void close() {
        if (!started) {
            try {
                serverChannel.close();
            } catch (IOException ignored) {
                // 没启动起来，关不上也无所谓
            }
        }
        acceptor.shutdown();
        processors.forEach(Processor::shutdown);
        join(acceptor);
        processors.forEach(this::join);
        if (closeMetrics) {
            metrics.close();
        }
        started = false;
        log.info("Network server stopped");
    }

    private void join(Thread thread) {
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
