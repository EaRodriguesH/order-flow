package com.earhickenbick.orderflow.payment.api;

import com.earhickenbick.orderflow.payment.domain.PaymentEntity;
import com.earhickenbick.orderflow.payment.domain.PaymentStatus;
import com.earhickenbick.orderflow.payment.service.PaymentProcessorService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final PaymentProcessorService paymentProcessorService;

    public PaymentController(PaymentProcessorService paymentProcessorService) {
        this.paymentProcessorService = paymentProcessorService;
    }

    public record PaymentResponse(
            UUID id,
            UUID orderId,
            String customerId,
            long amountCents,
            PaymentStatus status,
            String failureReason,
            String refundReason,
            String correlationId,
            Instant createdAt
    ) {
        static PaymentResponse from(PaymentEntity entity) {
            return new PaymentResponse(
                    entity.getId(),
                    entity.getOrderId(),
                    entity.getCustomerId(),
                    entity.getAmountCents(),
                    entity.getStatus(),
                    entity.getFailureReason(),
                    entity.getRefundReason(),
                    entity.getCorrelationId(),
                    entity.getCreatedAt()
            );
        }
    }

    @GetMapping("/order/{orderId}")
    public ResponseEntity<PaymentResponse> getByOrderId(@PathVariable UUID orderId) {
        return paymentProcessorService.findByOrderId(orderId)
                .map(PaymentResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
