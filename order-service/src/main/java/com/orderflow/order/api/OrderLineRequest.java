package com.orderflow.order.api;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.util.UUID;

public record OrderLineRequest(
        @Schema(example = "22222222-2222-2222-2222-222222222222")
        @NotNull UUID productId,

        @Schema(example = "2")
        @NotNull @Min(1) @Max(100) Integer quantity,

        @Schema(example = "19.99")
        @NotNull @DecimalMin(value = "0.00", inclusive = false) @Digits(integer = 17, fraction = 2) BigDecimal unitPrice) {
}
