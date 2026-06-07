package com.example.itemstore;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class ItemStoreApplication {

    public static void main(String[] args) {
        SpringApplication.run(ItemStoreApplication.class, args);
    }
}
