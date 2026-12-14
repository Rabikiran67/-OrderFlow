package com.orderflow.events;

import java.util.Map;

/**
 * Registry of logical message type names and the records they map to. Producers write the name into
 * the {@link Headers#MESSAGE_TYPE} header; consumers resolve it here. Renaming a class is therefore
 * safe as long as its type name stays the same.
 */
public final class MessageTypes {

    public static final Map<String, Class<? extends SagaMessage>> ALL = Map.ofEntries(
            Map.entry(ReserveInventoryCommand.TYPE, ReserveInventoryCommand.class),
            Map.entry(ReleaseInventoryCommand.TYPE, ReleaseInventoryCommand.class),
            Map.entry(InventoryReserved.TYPE, InventoryReserved.class),
            Map.entry(InventoryRejected.TYPE, InventoryRejected.class),
            Map.entry(InventoryReleased.TYPE, InventoryReleased.class),
            Map.entry(ProcessPaymentCommand.TYPE, ProcessPaymentCommand.class),
            Map.entry(PaymentCompleted.TYPE, PaymentCompleted.class),
            Map.entry(PaymentFailed.TYPE, PaymentFailed.class),
            Map.entry(RefundPaymentCommand.TYPE, RefundPaymentCommand.class),
            Map.entry(OrderConfirmed.TYPE, OrderConfirmed.class),
            Map.entry(OrderCancelled.TYPE, OrderCancelled.class));

    private MessageTypes() {
    }
}
