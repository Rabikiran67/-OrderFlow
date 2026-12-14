package com.orderflow.messaging;

import com.orderflow.messaging.correlation.CorrelationIdRecordInterceptor;
import com.orderflow.messaging.correlation.CorrelationIdServletFilter;
import com.orderflow.messaging.deadletter.DeadLetterRepository;
import com.orderflow.messaging.health.KafkaHealthIndicator;
import com.orderflow.messaging.deadletter.DeadLetterService;
import com.orderflow.messaging.idempotency.IdempotencyGuard;
import com.orderflow.messaging.idempotency.ProcessedMessageRepository;
import com.orderflow.messaging.kafka.RetryTopicsConfiguration;
import com.orderflow.messaging.kafka.SagaMessageSerialization;
import com.orderflow.messaging.outbox.OutboxPublisher;
import com.orderflow.messaging.outbox.OutboxRelay;
import com.orderflow.messaging.outbox.OutboxRepository;
import com.orderflow.messaging.tracing.TraceContextCarrier;
import com.orderflow.messaging.web.DeadLetterController;
import com.orderflow.messaging.web.ProblemDetailsExceptionHandler;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Wires the messaging building blocks into every service that has this jar on its classpath.
 *
 * <p>{@link AutoConfigurationPackage} adds this package to the packages Spring Boot scans for JPA
 * entities and repositories, next to the application's own package, so services need no
 * {@code @EntityScan}. It must run before the JPA auto-configurations for that reason.
 */
@AutoConfiguration(beforeName = {
        "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration",
        "org.springframework.boot.data.jpa.autoconfigure.DataJpaRepositoriesAutoConfiguration"})
@AutoConfigurationPackage
@EnableConfigurationProperties(MessagingProperties.class)
@EnableScheduling
@Import({KafkaTopicsConfiguration.class, RetryTopicsConfiguration.class})
public class MessagingAutoConfiguration {

    @Bean
    TraceContextCarrier traceContextCarrier(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        return new TraceContextCarrier(tracer, propagator);
    }

    @Bean
    OutboxPublisher outboxPublisher(OutboxRepository repository, JsonMapper jsonMapper,
                                    TraceContextCarrier traceContextCarrier) {
        return new OutboxPublisher(repository, jsonMapper, traceContextCarrier);
    }

    @Bean
    @ConditionalOnProperty(name = "orderflow.outbox.relay-enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay outboxRelay(OutboxRepository repository, KafkaTemplate<String, Object> kafkaTemplate,
                            PlatformTransactionManager transactionManager, MessagingProperties properties,
                            TraceContextCarrier traceContextCarrier) {
        return new OutboxRelay(repository, kafkaTemplate, new TransactionTemplate(transactionManager), properties,
                traceContextCarrier);
    }

    /** Registered as health contributor "kafka". */
    @Bean
    KafkaHealthIndicator kafkaHealthIndicator(KafkaAdmin kafkaAdmin) {
        return new KafkaHealthIndicator(kafkaAdmin);
    }

    @Bean
    IdempotencyGuard idempotencyGuard(ProcessedMessageRepository repository) {
        return new IdempotencyGuard(repository);
    }

    @Bean
    DeadLetterService deadLetterService(DeadLetterRepository repository, OutboxPublisher outboxPublisher,
                                        JsonMapper jsonMapper) {
        return new DeadLetterService(repository, outboxPublisher, jsonMapper);
    }

    @Bean
    CorrelationIdRecordInterceptor correlationIdRecordInterceptor() {
        return new CorrelationIdRecordInterceptor();
    }

    /** Reliable producer: wait for all in-sync replicas, and let the broker drop duplicate retries. */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    DefaultKafkaProducerFactoryCustomizer sagaProducerCustomizer(JsonMapper jsonMapper) {
        return factory -> {
            DefaultKafkaProducerFactory raw = factory;
            raw.setValueSerializer(SagaMessageSerialization.valueSerializer(jsonMapper));
            raw.updateConfigs(Map.of(
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true));
        };
    }

    /** Typed JSON values from the message-type header; only committed records are read. */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    DefaultKafkaConsumerFactoryCustomizer sagaConsumerCustomizer(JsonMapper jsonMapper) {
        return factory -> {
            DefaultKafkaConsumerFactory raw = factory;
            raw.setValueDeserializer(SagaMessageSerialization.valueDeserializer(jsonMapper));
            raw.updateConfigs(Map.of(
                    ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
        };
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    static class ServletCorrelationConfiguration {

        @Bean
        FilterRegistrationBean<CorrelationIdServletFilter> correlationIdServletFilter() {
            FilterRegistrationBean<CorrelationIdServletFilter> registration =
                    new FilterRegistrationBean<>(new CorrelationIdServletFilter());
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return registration;
        }

        @Bean
        ProblemDetailsExceptionHandler problemDetailsExceptionHandler() {
            return new ProblemDetailsExceptionHandler();
        }

        /** Mounted under the service's API prefix, so it is only registered when one is configured. */
        @Bean
        @ConditionalOnProperty("orderflow.api.base-path")
        DeadLetterController deadLetterController(DeadLetterService deadLetterService) {
            return new DeadLetterController(deadLetterService);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(OpenAPI.class)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    static class OpenApiConfiguration {

        /**
         * Relative server URL, so Swagger's "Try it out" works both on the service itself and through the
         * gateway's aggregated Swagger UI (where the service's own host is not reachable).
         */
        @Bean
        OpenAPI serviceOpenApi(@Value("${spring.application.name}") String applicationName,
                               @Value("${orderflow.api.description:}") String description) {
            return new OpenAPI()
                    .info(new Info().title(applicationName + " API").version("1.0").description(description))
                    .addServersItem(new Server().url("/"));
        }
    }
}
