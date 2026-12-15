package org.hongxi.boxship.protocol;

import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.RequestContext;

/**
 * 一个 api 的处理逻辑。broker 侧每个 RPC 实现一个，交给 {@link RequestDispatcher} 路由。
 *
 * <p>实现约定：
 * <ul>
 *   <li>业务级错误写进响应的 per-partition errorCode，不要抛异常；</li>
 *   <li>抛 {@code ApiException} 会被转成 {@code request.getErrorResponse(...)}；</li>
 *   <li>抛其它异常一律断连（与官方一致）。</li>
 * </ul>
 *
 * <p>调用发生在 Processor 线程内，实现方要么保证线程安全，要么自己加锁。
 */
public interface ApiHandler {

    ApiKeys apiKey();

    ApiResult handle(RequestContext context, AbstractRequest request);
}
