package com.example.itemstore.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListenerConfigurer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistrar;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

/**
 * Enables Bean Validation on @KafkaListener payloads annotated with {@code @Valid}.
 * A payload that violates the constraints on
 * {@link com.example.itemstore.model.ItemStoreEvent} throws a validation
 * exception, which the error handler routes to the DLT.
 */
@Configuration
public class KafkaValidationConfig implements KafkaListenerConfigurer {

    private final LocalValidatorFactoryBean validator = buildValidator();

    @Override
    public void configureKafkaListeners(KafkaListenerEndpointRegistrar registrar) {
        registrar.setValidator(validator);
    }

    private static LocalValidatorFactoryBean buildValidator() {
        LocalValidatorFactoryBean v = new LocalValidatorFactoryBean();
        v.afterPropertiesSet(); // initialise the underlying validator factory
        return v;
    }
}
