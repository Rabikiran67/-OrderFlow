package com.orderflow.inventory.api;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Temporary endpoint used to verify gateway routing. Removed once the real API exists. */
@RestController
class PingController {

    @GetMapping("/api/inventory/ping")
    Map<String, String> ping() {
        return Map.of("service", "inventory-service", "status", "ok");
    }
}
