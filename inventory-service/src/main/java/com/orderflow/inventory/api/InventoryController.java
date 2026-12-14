package com.orderflow.inventory.api;

import com.orderflow.inventory.service.CatalogService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/inventory")
@Tag(name = "Inventory", description = "Products, stock levels and saga reservations")
class InventoryController {

    private final CatalogService catalogService;

    InventoryController(CatalogService catalogService) {
        this.catalogService = catalogService;
    }

    @GetMapping("/products")
    @Operation(summary = "List all products with available and reserved stock")
    List<ProductResponse> listProducts() {
        return catalogService.listProducts();
    }

    @GetMapping("/products/{id}")
    @Operation(summary = "Get one product")
    @ApiResponse(responseCode = "404", description = "Unknown product")
    ProductResponse getProduct(@PathVariable UUID id) {
        return catalogService.getProduct(id);
    }

    @PostMapping("/products")
    @Operation(summary = "Create a product")
    @ApiResponse(responseCode = "201", description = "Product created")
    @ApiResponse(responseCode = "409", description = "SKU already exists")
    ResponseEntity<ProductResponse> createProduct(@Valid @RequestBody CreateProductRequest request) {
        ProductResponse created = catalogService.createProduct(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri()
                .path("/{id}").buildAndExpand(created.id()).toUri();
        return ResponseEntity.created(location).body(created);
    }

    @PatchMapping("/products/{id}/stock")
    @Operation(summary = "Restock (positive delta) or remove stock (negative delta)")
    @ApiResponse(responseCode = "409", description = "Stock would go below zero")
    ProductResponse adjustStock(@PathVariable UUID id, @Valid @RequestBody StockAdjustmentRequest request) {
        return catalogService.adjustStock(id, request.delta());
    }

    @GetMapping("/reservations/{orderId}")
    @Operation(summary = "Get the stock reservation of an order")
    @ApiResponse(responseCode = "404", description = "No reservation for this order")
    ReservationResponse getReservation(@PathVariable UUID orderId) {
        return catalogService.getReservation(orderId);
    }
}
