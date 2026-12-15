package org.hongxi.boxship.network;

/**
 * 网络层配置。
 *
 * @param port                  监听端口，0 表示随机端口（实际端口在启动后由 {@link NetworkServer#port()} 读取）
 * @param numProcessorThreads   Processor 线程数，M1 默认 1，即单线程事件循环
 * @param maxReceiveSize        单条请求体上限，超出直接判为非法请求并断连
 * @param connectionMaxIdleMs   连接空闲多久后由 Selector 关闭
 * @param pollTimeoutMs         Selector.poll 的超时，控制关停响应速度
 * @param newConnectionQueueCapacity Acceptor 交给 Processor 的新连接队列容量
 */
public record NetworkConfig(int port,
                            int numProcessorThreads,
                            int maxReceiveSize,
                            long connectionMaxIdleMs,
                            long pollTimeoutMs,
                            int newConnectionQueueCapacity) {

    /** 与官方 {@code socket.request.max.bytes} 默认值一致。 */
    public static final int DEFAULT_MAX_RECEIVE_SIZE = 100 * 1024 * 1024;
    /** 与官方 {@code connections.max.idle.ms} 默认值一致。 */
    public static final long DEFAULT_CONNECTION_MAX_IDLE_MS = 10 * 60 * 1000L;
    /** 官方 Processor 的 poll 超时同样是 300ms。 */
    public static final long DEFAULT_POLL_TIMEOUT_MS = 300L;

    public NetworkConfig {
        if (numProcessorThreads < 1) {
            throw new IllegalArgumentException("numProcessorThreads must be >= 1, got " + numProcessorThreads);
        }
        if (maxReceiveSize <= 0) {
            throw new IllegalArgumentException("maxReceiveSize must be > 0, got " + maxReceiveSize);
        }
    }

    public static NetworkConfig of(int port) {
        return new NetworkConfig(port,
                1,
                DEFAULT_MAX_RECEIVE_SIZE,
                DEFAULT_CONNECTION_MAX_IDLE_MS,
                DEFAULT_POLL_TIMEOUT_MS,
                64);
    }

    public static NetworkConfig of(int port, int numProcessorThreads) {
        NetworkConfig base = of(port);
        return new NetworkConfig(port,
                numProcessorThreads,
                base.maxReceiveSize(),
                base.connectionMaxIdleMs(),
                base.pollTimeoutMs(),
                base.newConnectionQueueCapacity());
    }
}
