package com.ecommerce.constants;

public final class HeaderConstants {

    private HeaderConstants() {
    }

    /**
     * HTTP Header used to propagate Correlation ID
     * across all microservices.
     */
    public static final String CORRELATION_ID =
            "X-Correlation-ID";

}