package com.orderflow.inventory.service;

import com.orderflow.messaging.web.ResourceNotFoundException;
import java.util.UUID;

public class ReservationNotFoundException extends ResourceNotFoundException {

    public ReservationNotFoundException(UUID orderId) {
        super("No reservation for order " + orderId);
    }
}
