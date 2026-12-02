package com.earhickenbick.orderflow.orders.api;

import com.earhickenbick.orderflow.orders.domain.OrderEntity;
import com.earhickenbick.orderflow.orders.domain.OrderStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        String customerId,
        OrderStatus status,
        long totalAmountCents,
        String correlationId,
        String cancellationReason,
        List<OrderItemResponse> items,
        Instant createdAt,
        Instant updatedAt
) {
    public record OrderItemResponse(
            String sku,
            int quantity,
            long unitPriceCents
    ) {
    }

    public static OrderResponse from(OrderEntity entity) {
        List<OrderItemResponse> items = entity.getItems().stream()
                .map(i -> new OrderItemResponse(i.getSku(), i.getQuantity(), i.getUnitPriceCents()))
                .toList();
        return new OrderResponse(
                entity.getId(),
                entity.getCustomerId(),
                entity.getStatus(),
                entity.getTotalAmountCents(),
                entity.getCorrelationId(),
                entity.getCancellationReason(),
                items,
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
