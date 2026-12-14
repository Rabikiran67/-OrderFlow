package com.orderflow.order.api;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

public record CreateOrderRequest(
        @Schema(example = "11111111-1111-1111-1111-111111111111")
        @NotNull UUID customerId,

        @Schema(example = "me@test.com")
        @NotBlank @Email @Size(max = 255) String customerEmail,

        @Schema(example = "EUR", description = "ISO 4217 currency code")
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be a 3-letter ISO currency code") String currency,

        @NotNull @Size(min = 1, max = 20) List<@Valid @NotNull OrderLineRequest> lines) {
}
