package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.orderflow.events.InventoryReserved;
import com.orderflow.events.SagaMessage;
import com.orderflow.messaging.MessagingProperties;
import com.orderflow.messaging.it.MessagingContainers;
import com.orderflow.messaging.it.MessagingTestApplication;
import com.orderflow.messaging.tracing.TraceContextCarrier;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = MessagingTestApplication.class)
@Import({MessagingContainers.class, OutboxRelayIT.Topic.class})
class OutboxRelayIT {

    static final String TOPIC = "test.outbox";

    @TestConfiguration(proxyBeanMethods = false)
    static class Topic {

        @Bean
        NewTopic testOutboxTopic() {
            return TopicBuilder.name(TOPIC).partitions(3).replicas(1).build();
        }
    }

    @Autowired
    OutboxPublisher publisher;

    @Autowired
    OutboxRepository repository;

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    ConsumerFactory<String, Object> consumerFactory;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    MessagingProperties properties;

    @Autowired
    TraceContextCarrier traceContext;

    TransactionTemplate tx;

    @BeforeEach
    void setUp() {
        tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(s -> repository.deleteAll());
    }

    @Test
    void publishRequiresAnExistingTransaction() {
        assertThatThrownBy(() -> publisher.publish(TOPIC, InventoryReserved.of(UUID.randomUUID())))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void relayPublishesRowsWithKeyAndHeadersAndMarksThem() {
        InventoryReserved message = InventoryReserved.of(UUID.randomUUID());
        tx.executeWithoutResult(s -> publisher.publish(TOPIC, message));

        int published = publishOnce(newRelay());

        assertThat(published).isEqualTo(1);
        OutboxEvent row = repository.findAll().getFirst();
        assertThat(row.getPublishedAt()).isNotNull();
        List<ConsumerRecord<String, Object>> records = consumeAll(Set.of(message.eventId()));
        assertThat(records).singleElement().satisfies(record -> {
            assertThat(record.key()).isEqualTo(message.orderId().toString());
            assertThat(record.value()).isEqualTo(message);
            assertThat(new String(record.headers().lastHeader("message-type").value())).isEqualTo("InventoryReserved");
        });
    }

    @Test
    void twoRelaysInParallelNeverPublishTheSameRowTwice() throws Exception {
        int rows = 300;
        Set<UUID> eventIds = new HashSet<>();
        tx.executeWithoutResult(s -> {
            for (int i = 0; i < rows; i++) {
                InventoryReserved message = InventoryReserved.of(UUID.randomUUID());
                eventIds.add(message.eventId());
                publisher.publish(TOPIC, message);
            }
        });
        OutboxRelay first = newRelay();
        OutboxRelay second = newRelay();

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            List<Future<Integer>> results = new ArrayList<>();
            for (OutboxRelay relay : List.of(first, second)) {
                results.add(pool.submit(() -> drain(relay)));
            }
            int total = 0;
            for (Future<Integer> result : results) {
                total += result.get();
            }
            assertThat(total).isEqualTo(rows);
        }

        assertThat(repository.countByPublishedAtIsNull()).isZero();
        List<ConsumerRecord<String, Object>> records = consumeAll(eventIds);
        // Exactly once each: no row was published by both relays.
        assertThat(records).hasSize(rows);
        assertThat(records.stream().map(r -> ((SagaMessage) r.value()).eventId()).distinct()).hasSize(rows);
    }

    @Test
    void cleanupDeletesOnlyOldPublishedRows() {
        tx.executeWithoutResult(s -> publisher.publish(TOPIC, InventoryReserved.of(UUID.randomUUID())));
        publishOnce(newRelay());
        tx.executeWithoutResult(s -> publisher.publish(TOPIC, InventoryReserved.of(UUID.randomUUID())));

        Integer deletedNow = tx.execute(s -> repository.deletePublishedBefore(Instant.now().minus(Duration.ofDays(1))));
        Integer deletedLater = tx.execute(s -> repository.deletePublishedBefore(Instant.now().plusSeconds(1)));

        assertThat(deletedNow).isZero();
        assertThat(deletedLater).isEqualTo(1);
        assertThat(repository.count()).isEqualTo(1); // the unpublished row stays
    }

    private OutboxRelay newRelay() {
        return new OutboxRelay(repository, kafkaTemplate, tx, properties, traceContext);
    }

    /** One poll of the relay, in a transaction as {@link OutboxRelay#publishPending()} does. */
    private int publishOnce(OutboxRelay relay) {
        Integer published = tx.execute(s -> relay.publishBatch());
        return published == null ? 0 : published;
    }

    private int drain(OutboxRelay relay) {
        int total = 0;
        int published;
        do {
            published = publishOnce(relay);
            total += published;
        } while (published > 0);
        return total;
    }

    /** Reads the topic from the start and keeps only the records of this test's messages. */
    private List<ConsumerRecord<String, Object>> consumeAll(Set<UUID> eventIds) {
        int expected = eventIds.size();
        List<ConsumerRecord<String, Object>> records = new ArrayList<>();
        try (Consumer<String, Object> consumer = consumerFactory.createConsumer("test-" + UUID.randomUUID(), null)) {
            // Direct assignment instead of subscribe(): no consumer-group join or rebalance to wait for.
            List<TopicPartition> partitions = consumer.partitionsFor(TOPIC).stream()
                    .map(info -> new TopicPartition(TOPIC, info.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.currentTimeMillis() + 20_000;
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
                records.removeIf(r -> !eventIds.contains(((SagaMessage) r.value()).eventId()));
            }
            // A short extra poll catches anything published twice.
            consumer.poll(Duration.ofSeconds(1)).forEach(records::add);
            records.removeIf(r -> !eventIds.contains(((SagaMessage) r.value()).eventId()));
        }
        return records;
    }
}
