package com.example.itemstore.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the topics so they're auto-created on a broker that allows it
 * (and on the embedded broker used in tests).
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic mainTopic(AppTopicProperties topics) {
        return TopicBuilder.name(topics.main())
                .partitions(topics.partitions())
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic(AppTopicProperties topics) {
        return TopicBuilder.name(topics.dlt())
                .partitions(topics.partitions())
                .replicas(1)
                .build();
    }
}
