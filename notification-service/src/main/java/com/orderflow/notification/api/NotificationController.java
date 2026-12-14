package com.orderflow.notification.api;

import com.orderflow.messaging.web.PageResponse;
import com.orderflow.notification.service.NotificationQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/notifications")
@Tag(name = "Notifications", description = "Emails sent for order outcomes")
class NotificationController {

    private final NotificationQueryService queryService;

    NotificationController(NotificationQueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping
    @Operation(summary = "List notifications, newest first, optionally for one order")
    PageResponse<NotificationResponse> list(@RequestParam(required = false) UUID orderId,
                                            @RequestParam(defaultValue = "0") @Min(0) int page,
                                            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
        return PageResponse.of(queryService.list(orderId,
                PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "sentAt"))));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get one notification, including the email body")
    @ApiResponse(responseCode = "404", description = "Unknown notification")
    NotificationResponse get(@PathVariable UUID id) {
        return queryService.get(id);
    }
}
