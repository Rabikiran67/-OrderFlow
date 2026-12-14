package com.orderflow.messaging.web;

import com.orderflow.messaging.deadletter.DeadLetterService;
import com.orderflow.messaging.deadletter.DeadLetterView;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.util.UUID;
import org.springframework.data.domain.PageRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator endpoints to inspect and replay dead letters, mounted under each service's own API prefix
 * ({@code orderflow.api.base-path}), e.g. {@code /api/payments/admin/dead-letters}.
 */
@RestController
@RequestMapping("${orderflow.api.base-path}/admin/dead-letters")
@Tag(name = "Dead letters", description = "Messages that failed all retries: inspect and replay")
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping
    @Operation(summary = "List dead letters, newest first")
    public PageResponse<DeadLetterView> list(@RequestParam(defaultValue = "0") @Min(0) int page,
                                             @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
        return PageResponse.of(deadLetterService.list(PageRequest.of(page, size)));
    }

    @PostMapping("/{id}/replay")
    @Operation(summary = "Replay a dead letter",
            description = "Publishes the original message again to its original topic (through the outbox).")
    @ApiResponse(responseCode = "404", description = "Unknown dead letter")
    @ApiResponse(responseCode = "409", description = "Already replayed, or not readable")
    public DeadLetterView replay(@PathVariable UUID id) {
        return deadLetterService.replay(id);
    }
}
