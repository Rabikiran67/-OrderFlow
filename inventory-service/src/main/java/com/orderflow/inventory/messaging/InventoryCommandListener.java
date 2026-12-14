package com.orderflow.inventory.messaging;

import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.events.Topics;
import com.orderflow.inventory.service.InventoryService;
import com.orderflow.messaging.kafka.NonRetryableMessageException;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Entry point for the saga's inventory commands; the type header selects the handler method. */
@Component
@KafkaListener(topics = Topics.INVENTORY_COMMANDS, groupId = "inventory-service")
class InventoryCommandListener {

    private final InventoryService inventoryService;

    InventoryCommandListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaHandler
    void onReserve(ReserveInventoryCommand command) {
        inventoryService.reserve(command);
    }

    @KafkaHandler
    void onRelease(ReleaseInventoryCommand command) {
        inventoryService.release(command);
    }

    @KafkaHandler(isDefault = true)
    void onUnexpected(Object payload) {
        throw new NonRetryableMessageException("Unexpected message on " + Topics.INVENTORY_COMMANDS + ": "
                + payload.getClass().getSimpleName());
    }
}
