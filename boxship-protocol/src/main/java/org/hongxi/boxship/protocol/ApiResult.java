package org.hongxi.boxship.protocol;

import org.apache.kafka.common.requests.AbstractResponse;

/**
 * handler 的处理结论，对齐官方 {@code RequestChannel} 的三种响应形态。
 *
 * <p>这里刻意只返回 {@link AbstractResponse} 而不是序列化好的 {@code Send}：
 * 序列化需要 {@code RequestContext.apiVersion()}（ApiVersions 的不支持版本要按 v0 写），
 * 这件事由 {@link RequestDispatcher} 统一做，handler 不碰版本细节。
 */
public final class ApiResult {

    private static final ApiResult NO_RESPONSE = new ApiResult(null, false);
    private static final ApiResult CLOSE_CONNECTION = new ApiResult(null, true);

    private final AbstractResponse response;
    private final boolean closeConnection;

    private ApiResult(AbstractResponse response, boolean closeConnection) {
        this.response = response;
        this.closeConnection = closeConnection;
    }

    public static ApiResult respond(AbstractResponse response) {
        if (response == null) {
            throw new IllegalArgumentException("response must not be null; use noResponse() instead");
        }
        return new ApiResult(response, false);
    }

    /**
     * 一个字节都不回。acks=0 的 Produce 成功时必须这样：
     * 官方客户端在 {@code expectResponse=false} 时，send 写完就本地完成请求，
     * 服务端多发一个响应反而会被当成下一个请求的响应，导致协议错位。
     */
    public static ApiResult noResponse() {
        return NO_RESPONSE;
    }

    public static ApiResult close() {
        return CLOSE_CONNECTION;
    }

    /** 为 null 表示不回响应。 */
    public AbstractResponse response() {
        return response;
    }

    public boolean shouldCloseConnection() {
        return closeConnection;
    }
}
