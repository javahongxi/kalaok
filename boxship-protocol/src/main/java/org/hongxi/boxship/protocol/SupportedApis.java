package org.hongxi.boxship.protocol;

import java.util.Collection;
import java.util.EnumSet;
import java.util.Set;

import org.apache.kafka.common.message.ApiMessageType.ListenerType;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersionCollection;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiVersionsResponse;

/**
 * 本 broker 精确宣告的能力集。
 *
 * <p>为什么必须「精确」：客户端拿到 ApiVersions 后会用它决定每个 RPC 用哪个版本、
 * 甚至决定某些功能能不能用（例如幂等 producer 要先确认 InitProducerId 可用）。
 * 宣告了却没实现的 api，客户端会照发不误，最后只能断连；
 * 反过来不宣告，客户端会直接抛 {@code UnsupportedVersionException}，问题暴露在客户端侧，更好排查。
 *
 * <p>版本区间取自 {@link ApiKeys#toApiVersionForApiResponse}，与官方 broker 一致，
 * 因此也自动带上了官方为绕开 librdkafka（KAFKA-18659）而对 PRODUCE 最小版本做的特例。
 */
public final class SupportedApis {

    /** M1 不开启未稳定版本，与官方 {@code unstable.api.versions.enable=false} 默认一致。 */
    private static final boolean ENABLE_UNSTABLE_VERSIONS = false;

    private final Set<ApiKeys> apiKeys;

    private SupportedApis(Set<ApiKeys> apiKeys) {
        this.apiKeys = apiKeys;
    }

    /**
     * @param keys 已实现 handler 的 api key 集合，必须包含 {@link ApiKeys#API_VERSIONS}
     */
    public static SupportedApis of(Collection<ApiKeys> keys) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("A broker must support at least one api");
        }
        if (!keys.contains(ApiKeys.API_VERSIONS)) {
            throw new IllegalArgumentException(
                    "API_VERSIONS must always be supported: it is how a client discovers what else we can do");
        }
        return new SupportedApis(EnumSet.copyOf(keys));
    }

    public Set<ApiKeys> apiKeys() {
        return apiKeys;
    }

    public boolean isSupported(ApiKeys apiKey) {
        return apiKeys.contains(apiKey);
    }

    /**
     * 版本是否可用，语义对齐官方 {@code Processor.parseRequestHeader}。
     *
     * <p>{@code API_VERSIONS} 恒为 true：客户端总是发它支持的最高版本，
     * 服务端不认识时按 v0 解析并回 UNSUPPORTED_VERSION，这是协议里唯一的版本回退特例。
     */
    public boolean isApiEnabled(ApiKeys apiKey, short version) {
        return apiKeys.contains(apiKey) && apiKey.isVersionEnabled(version, ENABLE_UNSTABLE_VERSIONS);
    }

    /**
     * 每次调用都新建一份集合，避免多个响应共享同一可变对象。
     */
    public ApiVersionCollection advertisedVersions() {
        return ApiVersionsResponse.collectApis(ListenerType.BROKER, apiKeys, ENABLE_UNSTABLE_VERSIONS);
    }

    public ApiVersionsResponse successResponse(int throttleTimeMs) {
        ApiVersionsResponseData data = new ApiVersionsResponseData()
                .setErrorCode(Errors.NONE.code())
                .setApiKeys(advertisedVersions())
                .setThrottleTimeMs(throttleTimeMs);
        return new ApiVersionsResponse(data);
    }
}
