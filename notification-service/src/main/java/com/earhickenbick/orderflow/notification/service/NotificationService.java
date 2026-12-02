package com.earhickenbick.orderflow.notification.service;

import com.earhickenbick.orderflow.events.EventTypes;
import com.earhickenbick.orderflow.events.InventoryReleasedEvent;
import com.earhickenbick.orderflow.events.InventoryReservationFailedEvent;
import com.earhickenbick.orderflow.events.PaymentApprovedEvent;
import com.earhickenbick.orderflow.events.PaymentFailedEvent;
import com.earhickenbick.orderflow.events.PaymentRefundedEvent;
import com.earhickenbick.orderflow.notification.domain.NotificationEntity;
import com.earhickenbick.orderflow.notification.domain.ProcessedEventEntity;
import com.earhickenbick.orderflow.notification.repository.NotificationRepository;
import com.earhickenbick.orderflow.notification.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.List;
import java.util.UUID;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notificationRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final MeterRegistry meterRegistry;
    private final Clock clock;

    public NotificationService(
            NotificationRepository notificationRepository,
            ProcessedEventRepository processedEventRepository,
            MeterRegistry meterRegistry,
            Clock clock
    ) {
        this.notificationRepository = notificationRepository;
        this.processedEventRepository = processedEventRepository;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
    }

    @Transactional
    public void recordPaymentApproved(PaymentApprovedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentApprovedEvent missing required fields");
        }
        String recipient = event.customerId() != null ? event.customerId() : "customer-unknown";
        String message = String.format(
                "Order %s paid successfully (amount: %d cents, paymentId: %s).",
                event.orderId(), event.amountCents(), event.paymentId()
        );
        saveIdempotently(event.eventId(), EventTypes.PAYMENT_APPROVED, event.orderId(),
                "ORDER_PAID", recipient, message, correlationId);
    }

    @Transactional
    public void recordPaymentFailed(PaymentFailedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentFailedEvent missing required fields");
        }
        String recipient = event.customerId() != null ? event.customerId() : "customer-unknown";
        String message = String.format(
                "Payment failed for order %s (reason: %s). Order will be cancelled.",
                event.orderId(), event.reason()
        );
        saveIdempotently(event.eventId(), EventTypes.PAYMENT_FAILED, event.orderId(),
                "PAYMENT_FAILED", recipient, message, correlationId);
    }

    @Transactional
    public void recordInventoryReleased(InventoryReleasedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("InventoryReleasedEvent missing required fields");
        }
        String message = String.format(
                "Inventory reservation %s released for cancelled order %s (reason: %s).",
                event.reservationId(), event.orderId(), event.reason()
        );
        saveIdempotently(event.eventId(), EventTypes.INVENTORY_RELEASED, event.orderId(),
                "INVENTORY_RELEASED", "operations", message, correlationId);
    }

    @Transactional
    public void recordInventoryReservationFailed(InventoryReservationFailedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("InventoryReservationFailedEvent missing required fields");
        }
        String message = String.format(
                "Inventory reservation failed for order %s on SKU %s (reason: %s).",
                event.orderId(), event.sku(), event.reason()
        );
        saveIdempotently(event.eventId(), EventTypes.INVENTORY_RESERVATION_FAILED, event.orderId(),
                "INVENTORY_RESERVATION_FAILED", "operations", message, correlationId);
    }

    @Transactional
    public void recordPaymentRefunded(PaymentRefundedEvent event, String correlationId) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new IllegalArgumentException("PaymentRefundedEvent missing required fields");
        }
        String recipient = event.customerId() != null ? event.customerId() : "customer-unknown";
        String message = String.format(
                "Payment %s refunded for cancelled order %s (amount: %d cents, reason: %s).",
                event.paymentId(), event.orderId(), event.amountCents(), event.reason()
        );
        saveIdempotently(event.eventId(), EventTypes.PAYMENT_REFUNDED, event.orderId(),
                "PAYMENT_REFUNDED", recipient, message, correlationId);
    }

    @Transactional(readOnly = true)
    public List<NotificationEntity> findByOrderId(UUID orderId) {
        return notificationRepository.findByOrderIdOrderByCreatedAtAsc(orderId);
    }

    @Transactional(readOnly = true)
    public List<NotificationEntity> listAll() {
        return notificationRepository.findAll(Sort.by(Sort.Direction.DESC, "createdAt"));
    }

    private void saveIdempotently(
            UUID eventId,
            String eventType,
            UUID orderId,
            String notificationType,
            String recipient,
            String message,
            String correlationId
    ) {
        String id = eventId.toString();
        if (processedEventRepository.existsById(id)) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "notification-service").increment();
            log.info("Duplicate event ignored eventId={} eventType={}", id, eventType);
            return;
        }
        try {
            processedEventRepository.saveAndFlush(new ProcessedEventEntity(id, eventType, clock.instant()));
        } catch (DataIntegrityViolationException ex) {
            meterRegistry.counter("orderflow.events.duplicate", "service", "notification-service").increment();
            log.info("Concurrent duplicate event ignored eventId={} eventType={}", id, eventType);
            return;
        }

        NotificationEntity notification = new NotificationEntity(
                UUID.randomUUID(),
                orderId,
                id,
                notificationType,
                recipient,
                message,
                correlationId,
                clock.instant()
        );
        notificationRepository.save(notification);
        meterRegistry.counter("orderflow.notifications.recorded", "type", notificationType).increment();
        log.info("Notification recorded id={} type={} orderId={}",
                notification.getId(), notificationType, orderId);
    }
}
