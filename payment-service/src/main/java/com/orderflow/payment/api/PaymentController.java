package com.orderflow.payment.api;

import com.orderflow.payment.gateway.ChaosSettings;
import com.orderflow.payment.service.PaymentQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/payments")
@Tag(name = "Payments", description = "Payments, customer wallets and the chaos switch")
class PaymentController {

    private static final Logger log = LoggerFactory.getLogger(PaymentController.class);

    private final PaymentQueryService queryService;
    private final ChaosSettings chaosSettings;

    PaymentController(PaymentQueryService queryService, ChaosSettings chaosSettings) {
        this.queryService = queryService;
        this.chaosSettings = chaosSettings;
    }

    @GetMapping("/{orderId}")
    @Operation(summary = "Get the payment of an order")
    @ApiResponse(responseCode = "404", description = "The order has not been charged")
    PaymentResponse getPayment(@PathVariable UUID orderId) {
        return queryService.getByOrderId(orderId);
    }

    @GetMapping("/wallets/{customerId}")
    @Operation(summary = "Get a customer's wallet balance")
    @ApiResponse(responseCode = "404", description = "Unknown customer")
    WalletResponse getWallet(@PathVariable UUID customerId) {
        return queryService.getWallet(customerId);
    }

    @GetMapping("/admin/chaos")
    @Operation(summary = "Current chaos failure rate")
    ChaosResponse getChaos() {
        return new ChaosResponse(chaosSettings.getFailureRate());
    }

    @PutMapping("/admin/chaos")
    @Operation(summary = "Set the chaos failure rate",
            description = "Makes the fake provider fail randomly with a technical error, to demo retries and the DLT.")
    ChaosResponse setChaos(@Valid @RequestBody ChaosRequest request) {
        chaosSettings.setFailureRate(request.failureRate());
        log.warn("Payment chaos failure rate set to {}", request.failureRate());
        return new ChaosResponse(chaosSettings.getFailureRate());
    }
}
