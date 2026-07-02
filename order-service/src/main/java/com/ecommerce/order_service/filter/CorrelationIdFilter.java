package com.ecommerce.order_service.filter;

import com.ecommerce.constants.HeaderConstants;
import com.ecommerce.logging.MdcUtil;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Slf4j
@Component
public class CorrelationIdFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain)
            throws ServletException, IOException {

        try {

            String correlationId =
                    request.getHeader(
                            HeaderConstants.CORRELATION_ID);

            MdcUtil.setCorrelationId(correlationId);

            log.info("Correlation ID initialized.");

            filterChain.doFilter(request, response);

        } finally {

            MdcUtil.clear();
        }
    }
}