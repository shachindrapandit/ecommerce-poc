package com.ecommerce.logging;

import com.ecommerce.constants.HeaderConstants;
import org.slf4j.MDC;

public final class MdcUtil {

    private MdcUtil() {
    }

    public static void setCorrelationId(String correlationId) {

        if (correlationId != null && !correlationId.isBlank()) {

            MDC.put(
                    HeaderConstants.CORRELATION_ID,
                    correlationId);
        }
    }

    public static void clear() {

        MDC.clear();
    }

}