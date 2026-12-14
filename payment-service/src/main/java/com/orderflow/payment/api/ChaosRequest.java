package com.orderflow.payment.api;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;

public record ChaosRequest(
        @Schema(example = "0.5", description = "Probability (0.0 to 1.0) that a charge fails with a technical error")
        @NotNull @DecimalMin("0.0") @DecimalMax("1.0") Double failureRate) {
}
