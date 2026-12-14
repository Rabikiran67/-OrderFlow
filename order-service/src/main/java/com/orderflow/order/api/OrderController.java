package com.orderflow.order.api;

import com.orderflow.messaging.web.PageResponse;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.service.CreateOrderResult;
import com.orderflow.order.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders", description = "Place orders and follow their saga")
class OrderController {

    private final OrderService orderService;

    OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /**
     * Returns 202 Accepted, not 201 Created: the order row exists, but the saga (stock reservation and
     * payment) finishes asynchronously, so the outcome is not known yet. Clients poll the Location URL.
     */
    @PostMapping
    @Operation(summary = "Place an order",
            description = "Starts the saga. Send an Idempotency-Key header to make retries safe.")
    @ApiResponse(responseCode = "202", description = "Order accepted, saga started")
    @ApiResponse(responseCode = "200", description = "An order with this Idempotency-Key already exists")
    @ApiResponse(responseCode = "400", description = "Invalid request")
    ResponseEntity<OrderResponse> placeOrder(
            @RequestHeader(name = "Idempotency-Key", required = false)
            @Size(min = 1, max = 100) @Parameter(description = "Client-chosen unique key for this order")
            String idempotencyKey,
            @Valid @RequestBody CreateOrderRequest request) {
        CreateOrderResult result = orderService.placeOrder(request, idempotencyKey);
        if (!result.created()) {
            return ResponseEntity.ok().header("Idempotent-Replayed", "true").body(result.order());
        }
        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri()
                .path("/{id}").buildAndExpand(result.order().id()).toUri();
        return ResponseEntity.accepted().location(location).body(result.order());
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get an order with its lines and current status")
    @ApiResponse(responseCode = "404", description = "Unknown order")
    OrderResponse getOrder(@PathVariable UUID id) {
        return orderService.getOrder(id);
    }

    @GetMapping
    @Operation(summary = "List orders, newest first, optionally filtered by customer and status")
    PageResponse<OrderSummaryResponse> listOrders(
            @RequestParam(required = false) UUID customerId,
            @RequestParam(required = false) OrderStatus status,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
        PageRequest pageable = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt"));
        return PageResponse.of(orderService.listOrders(customerId, status, pageable));
    }

    @GetMapping("/{id}/history")
    @Operation(summary = "Status transitions of an order, oldest first")
    @ApiResponse(responseCode = "404", description = "Unknown order")
    List<StatusChangeResponse> getHistory(@PathVariable UUID id) {
        return orderService.getHistory(id);
    }
}
