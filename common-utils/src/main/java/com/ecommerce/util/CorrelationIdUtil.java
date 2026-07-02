package com.ecommerce.util;

import java.util.UUID;

public final class CorrelationIdUtil {

    private CorrelationIdUtil() {
    }

    public static String generateCorrelationId() {

        return "CID-" +
                UUID.randomUUID()
                        .toString()
                        .replace("-", "")
                        .substring(0, 16);
    }

}