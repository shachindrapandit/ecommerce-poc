package com.ecommerce.kafka;

import com.ecommerce.constants.HeaderConstants;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;
import java.util.Map;

public class KafkaProducerInterceptor
        implements ProducerInterceptor<String, Object> {

    @Override
    public ProducerRecord<String, Object> onSend(
            ProducerRecord<String, Object> record) {

        String correlationId =
                MDC.get(HeaderConstants.CORRELATION_ID);

        if (correlationId != null) {

            record.headers().add(
                    HeaderConstants.CORRELATION_ID,
                    correlationId.getBytes(StandardCharsets.UTF_8));
        }

        return record;
    }

    @Override
    public void onAcknowledgement(
            RecordMetadata metadata,
            Exception exception) {
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(
            Map<String, ?> configs) {
    }
}