package org.hongxi.boxship.broker.handler;

import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.RequestContext;
import org.hongxi.boxship.protocol.ApiHandler;
import org.hongxi.boxship.protocol.ApiResult;
import org.hongxi.boxship.protocol.SupportedApis;

/**
 * ApiVersions：客户端连上之后发的第一个请求，用来发现「这个 broker 会什么」。
 *
 * <p>三个错误分支都是协议明确要求的，顺序也和官方 {@code KafkaApis.handleApiVersionsRequest} 一致。
 */
public final class ApiVersionsHandler implements ApiHandler {

    private final SupportedApis supportedApis;
    private final String clusterId;
    private final int nodeId;

    public ApiVersionsHandler(SupportedApis supportedApis, String clusterId, int nodeId) {
        this.supportedApis = supportedApis;
        this.clusterId = clusterId;
        this.nodeId = nodeId;
    }

    @Override
    public ApiKeys apiKey() {
        return ApiKeys.API_VERSIONS;
    }

    @Override
    public ApiResult handle(RequestContext context, AbstractRequest request) {
        ApiVersionsRequest apiVersionsRequest = (ApiVersionsRequest) request;

        // 客户端发了我们不认识的 ApiVersions 版本：RequestContext 已经按 v0 把它解析出来了，
        // 这里回 UNSUPPORTED_VERSION，响应体也只宣告 API_VERSIONS 一项（KIP-511 规定的最小可用集）
        if (apiVersionsRequest.hasUnsupportedRequestVersion()) {
            return ApiResult.respond(apiVersionsRequest.getErrorResponse(0, Errors.UNSUPPORTED_VERSION.exception()));
        }
        // KIP-511：v3+ 携带客户端软件名/版本，格式不合法就拒
        if (!apiVersionsRequest.isValid()) {
            return ApiResult.respond(apiVersionsRequest.getErrorResponse(0, Errors.INVALID_REQUEST.exception()));
        }
        // KIP-1242：v5+ 可以带 clusterId/nodeId，对不上说明客户端连错了集群，让它重新 bootstrap
        if (clusterIdOrNodeIdIsInvalid(apiVersionsRequest)) {
            return ApiResult.respond(apiVersionsRequest.getErrorResponse(0, Errors.REBOOTSTRAP_REQUIRED.exception()));
        }
        return ApiResult.respond(supportedApis.successResponse(0));
    }

    private boolean clusterIdOrNodeIdIsInvalid(ApiVersionsRequest request) {
        if (request.version() < 5) {
            return false;
        }
        String requestClusterId = request.data().clusterId();
        // 客户端没带就不校验；isValid() 已保证 clusterId 与 nodeId 要么都给要么都不给
        if (requestClusterId == null) {
            return false;
        }
        return !requestClusterId.equals(clusterId) || request.data().nodeId() != nodeId;
    }
}
