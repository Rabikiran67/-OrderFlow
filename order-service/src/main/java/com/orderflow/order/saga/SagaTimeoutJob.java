package com.orderflow.order.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Periodically gives up on sagas that stopped moving, so no order stays PENDING forever. */
@Component
class SagaTimeoutJob {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutJob.class);

    private final OrderSagaOrchestrator orchestrator;

    SagaTimeoutJob(OrderSagaOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @Scheduled(fixedDelayString = "${orderflow.saga.timeout-check-interval:30s}",
            initialDelayString = "${orderflow.saga.timeout-check-interval:30s}")
    void run() {
        int cancelled = orchestrator.cancelTimedOutOrders();
        if (cancelled > 0) {
            log.info("Saga timeout job cancelled {} order(s)", cancelled);
        }
    }
}
