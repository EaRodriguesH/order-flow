package com.earhickenbick.orderflow.inventory.api;

import com.earhickenbick.orderflow.inventory.domain.InventoryItemEntity;
import com.earhickenbick.orderflow.inventory.domain.InventoryReservationEntity;
import com.earhickenbick.orderflow.inventory.domain.ReservationStatus;
import com.earhickenbick.orderflow.inventory.service.InventoryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/inventory")
public class InventoryController {

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    public record RestockRequest(
            @NotBlank
            @Size(max = 64)
            @Pattern(regexp = "^[^\\u0000]*$", message = "sku must not contain NUL characters")
            String sku,
            @Min(0)
            int quantity
    ) {
    }

    public record InventoryItemResponse(
            String sku,
            int availableQuantity,
            int reservedQuantity,
            Instant updatedAt
    ) {
        static InventoryItemResponse from(InventoryItemEntity entity) {
            return new InventoryItemResponse(
                    entity.getSku(),
                    entity.getAvailableQuantity(),
                    entity.getReservedQuantity(),
                    entity.getUpdatedAt()
            );
        }
    }

    public record ReservationResponse(
            UUID id,
            UUID orderId,
            ReservationStatus status,
            String reason,
            String correlationId,
            Instant createdAt,
            Instant updatedAt
    ) {
        static ReservationResponse from(InventoryReservationEntity entity) {
            return new ReservationResponse(
                    entity.getId(),
                    entity.getOrderId(),
                    entity.getStatus(),
                    entity.getReason(),
                    entity.getCorrelationId(),
                    entity.getCreatedAt(),
                    entity.getUpdatedAt()
            );
        }
    }

    @GetMapping
    public List<InventoryItemResponse> listItems() {
        return inventoryService.listItems().stream()
                .map(InventoryItemResponse::from)
                .toList();
    }

    @GetMapping("/{sku}")
    public ResponseEntity<InventoryItemResponse> getItem(@PathVariable String sku) {
        return inventoryService.findItem(sku)
                .map(InventoryItemResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping
    public InventoryItemResponse upsertStock(@Valid @RequestBody RestockRequest request) {
        return InventoryItemResponse.from(inventoryService.upsertStock(request.sku(), request.quantity()));
    }

    @GetMapping("/reservations/order/{orderId}")
    public ResponseEntity<ReservationResponse> getReservation(@PathVariable UUID orderId) {
        return inventoryService.findReservationByOrderId(orderId)
                .map(ReservationResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
