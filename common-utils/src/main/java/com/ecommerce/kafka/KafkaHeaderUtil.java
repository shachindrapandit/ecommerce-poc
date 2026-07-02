package com.ecommerce.kafka;

import com.ecommerce.constants.HeaderConstants;
import org.apache.kafka.common.header.Headers;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;

public final class KafkaHeaderUtil {

    private KafkaHeaderUtil() {
    }

    public static void addCorrelationId(
            Headers headers) {

        String correlationId =
                MDC.get(
                        HeaderConstants.CORRELATION_ID);

        if (correlationId != null) {

            headers.add(
                    HeaderConstants.CORRELATION_ID,
                    correlationId.getBytes(StandardCharsets.UTF_8));
        }
    }

}