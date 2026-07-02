package com.ecommerce.gateway.filter;

import com.ecommerce.constants.HeaderConstants;
import com.ecommerce.logging.MdcUtil;
import com.ecommerce.util.CorrelationIdUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Slf4j
@Component
public class CorrelationIdGlobalFilter implements GlobalFilter, Ordered {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange,
                             GatewayFilterChain chain) {

        String correlationId =
                exchange.getRequest()
                        .getHeaders()
                        .getFirst(HeaderConstants.CORRELATION_ID);

        if (correlationId == null || correlationId.isBlank()) {

            correlationId =
                    CorrelationIdUtil.generateCorrelationId();
        }

        MdcUtil.setCorrelationId(correlationId);

        log.info("Forwarding request.");

        ServerHttpRequest request =
                exchange.getRequest()
                        .mutate()
                        .header(HeaderConstants.CORRELATION_ID, correlationId)
                        .build();

        return chain.filter(
                        exchange.mutate()
                                .request(request)
                                .build())
                .doFinally(signal -> MdcUtil.clear());
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }
}