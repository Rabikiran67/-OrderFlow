package com.orderflow.inventory.service;

import com.orderflow.messaging.web.ResourceNotFoundException;
import java.util.UUID;

public class ProductNotFoundException extends ResourceNotFoundException {

    public ProductNotFoundException(UUID id) {
        super("Product " + id + " not found");
    }
}
