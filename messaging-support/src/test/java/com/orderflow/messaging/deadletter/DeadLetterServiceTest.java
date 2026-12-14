package com.orderflow.messaging.deadletter;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DeadLetterServiceTest {

    @ParameterizedTest
    @CsvSource({
            "payment.commands-dlt, payment.commands",
            "payment.commands-retry-2, payment.commands",
            "payment.commands-retry, payment.commands",
            "inventory.replies, inventory.replies"})
    void derivesOriginalTopicFromRetryAndDltTopicNames(String topic, String expected) {
        assertThat(DeadLetterService.originalTopic(topic)).isEqualTo(expected);
    }
}
