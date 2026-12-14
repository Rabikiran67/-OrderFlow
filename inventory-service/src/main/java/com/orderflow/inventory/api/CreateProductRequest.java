package com.orderflow.inventory.api;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record CreateProductRequest(
        @Schema(example = "TB-001")
        @NotBlank @Pattern(regexp = "[A-Z0-9-]{3,50}", message = "must be 3-50 upper-case letters, digits or dashes")
        String sku,

        @Schema(example = "Laptop Stand")
        @NotBlank @Size(max = 200) String name,

        @Schema(example = "39.90")
        @NotNull @DecimalMin(value = "0.00", inclusive = false) @Digits(integer = 17, fraction = 2) BigDecimal price,

        @Schema(example = "25")
        @NotNull @Min(0) @Max(1_000_000) Integer initialQuantity) {
}
