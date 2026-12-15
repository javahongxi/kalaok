package org.hongxi.boxship.network;

import java.net.InetAddress;
import java.nio.ByteBuffer;

/**
 * 网络层对外的唯一 SPI：把一条已完整读到的请求体交给上层，拿回一个 {@link RequestOutcome}。
 *
 * <p>本接口刻意不认识任何 Kafka 协议类型（header、ApiKeys、RequestContext 都在 protocol 层解析），
 * 这样 network 模块只负责「字节进出 + 连接生命周期」。
 *
 * <p>回调在 Processor 线程内同步执行，实现方需要自己保证不长时间阻塞。
 */
public interface RequestHandler {

    /**
     * @param connectionId   连接标识，形如 {@code host:port-index}
     * @param remoteAddress  对端地址
     * @param remotePort     对端端口
     * @param payload        请求体（不含 4 字节长度前缀），position 已归零，读完无需复位
     */
    RequestOutcome onRequest(String connectionId, InetAddress remoteAddress, int remotePort, ByteBuffer payload);

    /** 连接断开（对端关闭、发送失败或本地主动关闭）后回调。 */
    default void onDisconnect(String connectionId) {
    }
}
