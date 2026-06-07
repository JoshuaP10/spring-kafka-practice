package com.example.itemstore.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Binds the `app.topic.*` settings from application.yml. */
@ConfigurationProperties(prefix = "app.topic")
public record AppTopicProperties(String main, String dlt, int partitions) {

    /** Partition count; defaults to 12 so scaled consumers have parallelism. */
    public AppTopicProperties {
        if (partitions <= 0) {
            partitions = 12;
        }
    }
}
