package com.orderflow.inventory.api;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/** @param delta stock to add (positive) or remove (negative) */
public record StockAdjustmentRequest(
        @Schema(example = "10")
        @NotNull @Min(-1_000_000) @Max(1_000_000) Integer delta) {
}
