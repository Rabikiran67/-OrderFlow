package com.orderflow.messaging.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.messaging.it.MessagingContainers;
import com.orderflow.messaging.it.MessagingTestApplication;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = MessagingTestApplication.class)
@Import(MessagingContainers.class)
class IdempotencyGuardIT {

    @Autowired
    IdempotencyGuard guard;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Test
    void secondDeliveryIsDetected() {
        UUID eventId = UUID.randomUUID();

        assertThat(firstTime(eventId, "consumer-a")).isTrue();
        assertThat(firstTime(eventId, "consumer-a")).isFalse();
        // Another consumer of the same message processes it independently.
        assertThat(firstTime(eventId, "consumer-b")).isTrue();
    }

    @Test
    void duplicateDoesNotAbortTheTransaction() {
        UUID duplicate = UUID.randomUUID();
        firstTime(duplicate, "consumer-a");
        UUID other = UUID.randomUUID();

        // A duplicate-key exception would abort the PostgreSQL transaction; ON CONFLICT DO NOTHING does not.
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            assertThat(guard.firstTime(duplicate, "consumer-a")).isFalse();
            assertThat(guard.firstTime(other, "consumer-a")).isTrue();
        });
        assertThat(firstTime(other, "consumer-a")).isFalse();
    }

    @Test
    void markerRollsBackWithTheBusinessTransaction() {
        UUID eventId = UUID.randomUUID();

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            guard.firstTime(eventId, "consumer-a");
            status.setRollbackOnly(); // processing failed
        });

        assertThat(firstTime(eventId, "consumer-a")).isTrue(); // so the retry is processed
    }

    private boolean firstTime(UUID eventId, String consumer) {
        Boolean first = new TransactionTemplate(transactionManager).execute(status -> guard.firstTime(eventId, consumer));
        return Boolean.TRUE.equals(first);
    }
}
