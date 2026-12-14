package com.orderflow.inventory.service;

import com.orderflow.inventory.api.CreateProductRequest;
import com.orderflow.inventory.api.ProductResponse;
import com.orderflow.inventory.api.ReservationResponse;
import com.orderflow.inventory.domain.Product;
import com.orderflow.inventory.domain.ProductRepository;
import com.orderflow.inventory.domain.Reservation;
import com.orderflow.inventory.domain.ReservationRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Product catalogue and stock administration for the REST API. */
@Service
public class CatalogService {

    private final ProductRepository products;
    private final ReservationRepository reservations;

    public CatalogService(ProductRepository products, ReservationRepository reservations) {
        this.products = products;
        this.reservations = reservations;
    }

    @Transactional(readOnly = true)
    public List<ProductResponse> listProducts() {
        return products.findAll(Sort.by("name")).stream().map(CatalogService::toResponse).toList();
    }

    @Transactional(readOnly = true)
    public ProductResponse getProduct(UUID id) {
        return products.findById(id).map(CatalogService::toResponse).orElseThrow(() -> new ProductNotFoundException(id));
    }

    @Transactional
    public ProductResponse createProduct(CreateProductRequest request) {
        if (products.existsBySku(request.sku())) {
            throw new IllegalStateException("A product with SKU " + request.sku() + " already exists");
        }
        Product product = new Product(request.sku(), request.name(), request.price(), request.initialQuantity());
        return toResponse(products.save(product));
    }

    @Transactional
    public ProductResponse adjustStock(UUID id, int delta) {
        if (delta == 0) {
            throw new IllegalArgumentException("delta must not be 0");
        }
        Product product = products.findById(id).orElseThrow(() -> new ProductNotFoundException(id));
        product.adjustStock(delta);
        return toResponse(product);
    }

    @Transactional(readOnly = true)
    public ReservationResponse getReservation(UUID orderId) {
        Reservation reservation = reservations.findByOrderId(orderId)
                .orElseThrow(() -> new ReservationNotFoundException(orderId));
        return new ReservationResponse(reservation.getOrderId(), reservation.getStatus(),
                reservation.getLines().stream()
                        .map(l -> new ReservationResponse.Line(l.productId(), l.quantity()))
                        .toList(),
                reservation.getCreatedAt(), reservation.getReleasedAt());
    }

    private static ProductResponse toResponse(Product p) {
        return new ProductResponse(p.getId(), p.getSku(), p.getName(), p.getPrice(), p.getAvailableQuantity(),
                p.getReservedQuantity());
    }
}
