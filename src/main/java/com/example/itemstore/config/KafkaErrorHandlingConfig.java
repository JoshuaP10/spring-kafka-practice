package com.example.itemstore.config;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.handler.annotation.support.MethodArgumentNotValidException;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Centralised consumer error handling.
 *
 * Behaviour:
 *  - Transient failures: retried up to 3 times with a 1s back-off.
 *  - After retries are exhausted, the record is published to the .DLT topic.
 *  - Permanent failures (bad JSON, validation errors) skip retries and go
 *    straight to the DLT.
 *
 * Every dead-lettered record increments {@code itemstore.dlt} tagged with the
 * failure {@code reason}, so Grafana can show *why* records are being rejected.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<?, ?> kafkaTemplate,
                                                 MeterRegistry meterRegistry) {
        DeadLetterPublishingRecoverer dlt = new DeadLetterPublishingRecoverer(kafkaTemplate);

        ConsumerRecordRecoverer countingRecoverer = (record, exception) -> {
            meterRegistry.counter("itemstore.dlt", "reason", reasonFor(exception)).increment();
            dlt.accept(record, exception);
        };

        // 3 retries, 1 second apart, then publish to the DLT.
        DefaultErrorHandler handler = new DefaultErrorHandler(countingRecoverer, new FixedBackOff(1000L, 3L));

        // Don't waste retries on errors that can never succeed.
        handler.addNotRetryableExceptions(
                MethodArgumentNotValidException.class,
                IllegalArgumentException.class);

        return handler;
    }

    /** Classify the failure into a low-cardinality reason for metric tagging. */
    private static String reasonFor(Exception ex) {
        Throwable t = ex;
        while (t != null) {
            if (t instanceof DeserializationException) return "deserialization";
            if (t instanceof MethodArgumentNotValidException) return "validation";
            if (t instanceof IllegalArgumentException) return "business";
            t = t.getCause();
        }
        return "other";
    }
}
