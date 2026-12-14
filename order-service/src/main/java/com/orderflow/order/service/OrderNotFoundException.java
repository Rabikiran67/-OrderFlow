package com.orderflow.order.service;

import com.orderflow.messaging.web.ResourceNotFoundException;
import java.util.UUID;

public class OrderNotFoundException extends ResourceNotFoundException {

    public OrderNotFoundException(UUID id) {
        super("Order " + id + " not found");
    }
}
