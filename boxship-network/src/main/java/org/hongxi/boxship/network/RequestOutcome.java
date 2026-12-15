package org.hongxi.boxship.network;

import org.apache.kafka.common.network.Send;

/**
 * 一次请求处理的产出。
 *
 * <p>对齐官方 {@code RequestChannel} 的三种响应形态：
 * <ul>
 *   <li>{@code send != null}：把字节写回连接（{@code SendResponse}）；</li>
 *   <li>{@code send == null && !closeConnection}：一个字节都不写（官方 {@code NoOpResponse}，acks=0 成功时用）；</li>
 *   <li>{@code closeConnection}：直接断连（官方 {@code CloseConnectionResponse}）。</li>
 * </ul>
 */
public final class RequestOutcome {

    public static final RequestOutcome NONE = new RequestOutcome(null, false);
    public static final RequestOutcome CLOSE = new RequestOutcome(null, true);

    private final Send send;
    private final boolean closeConnection;

    private RequestOutcome(Send send, boolean closeConnection) {
        this.send = send;
        this.closeConnection = closeConnection;
    }

    public static RequestOutcome of(Send send) {
        return new RequestOutcome(send, false);
    }

    public static RequestOutcome of(Send send, boolean closeConnection) {
        return new RequestOutcome(send, closeConnection);
    }

    public Send send() {
        return send;
    }

    public boolean closeConnection() {
        return closeConnection;
    }
}
