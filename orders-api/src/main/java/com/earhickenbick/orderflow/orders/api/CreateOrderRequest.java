package com.earhickenbick.orderflow.orders.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;

public record CreateOrderRequest(
        @NotBlank(message = "customerId is required")
        @Size(max = 120, message = "customerId must be at most 120 characters")
        @Pattern(regexp = "^[^\\u0000]*$", message = "customerId must not contain NUL characters")
        String customerId,

        @NotEmpty(message = "items must not be empty")
        @Size(max = 100, message = "items must contain at most 100 entries")
        @Valid
        List<CreateOrderItemRequest> items
) {
    public record CreateOrderItemRequest(
            @NotBlank(message = "sku is required")
            @Size(max = 64, message = "sku must be at most 64 characters")
            @Pattern(regexp = "^[^\\u0000]*$", message = "sku must not contain NUL characters")
            String sku,

            @Min(value = 1, message = "quantity must be at least 1")
            int quantity,

            @Min(value = 1, message = "unitPriceCents must be at least 1")
            long unitPriceCents
    ) {
    }
}
