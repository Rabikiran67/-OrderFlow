package com.orderflow.messaging;

import com.orderflow.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Declares the saga topics (broker auto-creation is off). Every service declares all of them, so
 * services can start in any order; creating an existing topic is a no-op. Retry and dead letter
 * topics are created by {@code @RetryableTopic}.
 */
@Configuration(proxyBeanMethods = false)
class KafkaTopicsConfiguration {

    private final int partitions;
    private final int replicas;

    KafkaTopicsConfiguration(@Value("${orderflow.kafka.partitions:3}") int partitions,
                             @Value("${orderflow.kafka.replication-factor:1}") int replicas) {
        this.partitions = partitions;
        this.replicas = replicas;
    }

    @Bean
    KafkaAdmin.NewTopics sagaTopics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.INVENTORY_COMMANDS),
                topic(Topics.INVENTORY_REPLIES),
                topic(Topics.PAYMENT_COMMANDS),
                topic(Topics.PAYMENT_REPLIES),
                topic(Topics.ORDER_EVENTS));
    }

    private NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(partitions).replicas(replicas).build();
    }
}
