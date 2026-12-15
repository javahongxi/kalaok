package org.hongxi.boxship.protocol;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.hongxi.boxship.network.RequestHandler;
import org.hongxi.boxship.network.RequestOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 把 network 层交上来的字节解析成 Kafka 请求，路由到对应 {@link ApiHandler}，再把结论序列化回去。
 *
 * <p>这里是 boxship 与官方 {@code Processor.parseRequestHeader} + {@code KafkaApis.handleError} 语义对齐的地方。
 */
public final class RequestDispatcher implements RequestHandler {

    private static final Logger log = LoggerFactory.getLogger(RequestDispatcher.class);

    private static final ListenerName PLAINTEXT_LISTENER =
            ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT);

    private final Map<ApiKeys, ApiHandler> handlers;
    private final SupportedApis supportedApis;

    public RequestDispatcher(SupportedApis supportedApis, Collection<ApiHandler> handlers) {
        Map<ApiKeys, ApiHandler> byApiKey = new EnumMap<>(ApiKeys.class);
        for (ApiHandler handler : handlers) {
            ApiHandler previous = byApiKey.put(handler.apiKey(), handler);
            if (previous != null) {
                throw new IllegalArgumentException("Duplicate handler registered for " + handler.apiKey());
            }
        }
        // 宣告与实现必须严丝合缝：宣告了却没实现，客户端会白发请求最后只能断连；
        // 实现了却没宣告，客户端根本不会发，白写的代码还会误导后来人
        for (ApiKeys apiKey : supportedApis.apiKeys()) {
            if (!byApiKey.containsKey(apiKey)) {
                throw new IllegalArgumentException(apiKey + " is advertised but has no handler");
            }
        }
        for (ApiKeys apiKey : byApiKey.keySet()) {
            if (!supportedApis.isSupported(apiKey)) {
                throw new IllegalArgumentException("Handler for " + apiKey + " exists but is not advertised");
            }
        }
        this.handlers = Collections.unmodifiableMap(byApiKey);
        this.supportedApis = supportedApis;
        log.info("Dispatcher ready, advertising {}", supportedApis.apiKeys());
    }

    /** 暴露给 broker：Metadata 等 handler 需要知道 clusterId/nodeId 之外还会用到能力集。 */
    public SupportedApis supportedApis() {
        return supportedApis;
    }

    @Override
    public RequestOutcome onRequest(String connectionId, InetAddress remoteAddress, int remotePort, ByteBuffer payload) {
        RequestHeader header;
        try {
            header = RequestHeader.parse(payload);
        } catch (Throwable t) {
            log.warn("Unparsable request header from {}, closing connection", connectionId, t);
            return RequestOutcome.CLOSE;
        }

        ApiKeys apiKey = header.apiKey();
        if (!supportedApis.isApiEnabled(apiKey, header.apiVersion())) {
            // 未实现的 api 或不支持的版本，只能断连：响应该用哪个版本序列化，本身就取决于请求版本，
            // 而我们并不认识它，硬写一个响应客户端也解不开。
            // 协议里唯一的版本回退特例是 ApiVersions 自身（RequestContext 会按 v0 解析并回 UNSUPPORTED_VERSION）。
            log.warn("Rejecting {} v{} from {}: not advertised by this broker, closing connection",
                    apiKey, header.apiVersion(), connectionId);
            return RequestOutcome.CLOSE;
        }

        RequestContext context = new RequestContext(
                header,
                connectionId,
                remoteAddress,
                Optional.of(remotePort),
                KafkaPrincipal.ANONYMOUS,
                PLAINTEXT_LISTENER,
                SecurityProtocol.PLAINTEXT,
                ClientInformation.EMPTY,
                false);

        AbstractRequest request;
        try {
            request = context.parseRequest(payload).request;
        } catch (Throwable t) {
            log.warn("Failed to parse {} v{} from {}, closing connection", apiKey, header.apiVersion(), connectionId, t);
            return RequestOutcome.CLOSE;
        }

        try {
            return toOutcome(context, handlers.get(apiKey).handle(context, request));
        } catch (ApiException e) {
            return errorOutcome(context, request, apiKey, connectionId, e);
        } catch (Throwable t) {
            log.error("Unexpected error while handling {} from {}, closing connection", apiKey, connectionId, t);
            return RequestOutcome.CLOSE;
        }
    }

    /**
     * 对齐官方 {@code sendErrorOrCloseConnection}：{@code getErrorResponse} 返回 null
     * 意味着这个错误没法用响应表达，那就断连。
     */
    private RequestOutcome errorOutcome(RequestContext context,
                                        AbstractRequest request,
                                        ApiKeys apiKey,
                                        String connectionId,
                                        ApiException e) {
        AbstractResponse errorResponse = request.getErrorResponse(0, e);
        if (errorResponse == null) {
            log.warn("Cannot express {} for {} from {}, closing connection", e, apiKey, connectionId);
            return RequestOutcome.CLOSE;
        }
        log.warn("Error while handling {} from {}: {}", apiKey, connectionId, e.toString());
        return RequestOutcome.of(context.buildResponseSend(errorResponse));
    }

    private RequestOutcome toOutcome(RequestContext context, ApiResult result) {
        if (result == null || result.shouldCloseConnection()) {
            return RequestOutcome.CLOSE;
        }
        AbstractResponse response = result.response();
        if (response == null) {
            return RequestOutcome.NONE;
        }
        // buildResponseSend 内部用的是 context.apiVersion()，
        // 对「客户端发了我们不认识的 ApiVersions 版本」这种情况会自动降到 v0 schema
        return RequestOutcome.of(context.buildResponseSend(response));
    }
}
