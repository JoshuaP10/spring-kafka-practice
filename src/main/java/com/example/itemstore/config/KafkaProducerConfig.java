package com.example.itemstore.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * Spring Boot's auto-configured {@code KafkaTemplate} is registered with a
 * wildcard generic type ({@code KafkaTemplate<?, ?>}), which can't be injected
 * into a specifically-typed dependency like {@code KafkaTemplate<String, Object>}.
 *
 * Declaring our own typed template fixes that: it's built from the
 * auto-configured {@link ProducerFactory} (which honors the serializer settings
 * in application.yml), and because Boot's template is {@code @ConditionalOnMissingBean},
 * defining this one makes Boot back off — leaving exactly one KafkaTemplate bean.
 */
@Configuration
public class KafkaProducerConfig {

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<?, ?> producerFactory) {
        @SuppressWarnings("unchecked")
        ProducerFactory<String, Object> typed = (ProducerFactory<String, Object>) producerFactory;
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(typed);
        // The spring.kafka.template.observation-enabled property only applies to
        // Boot's auto-configured template, which backs off when we define our own.
        template.setObservationEnabled(true);
        return template;
    }
}
