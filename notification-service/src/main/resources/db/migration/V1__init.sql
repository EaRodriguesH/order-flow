CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    event_id VARCHAR(64) NOT NULL UNIQUE,
    notification_type VARCHAR(48) NOT NULL,
    recipient VARCHAR(120) NOT NULL,
    message VARCHAR(500) NOT NULL,
    correlation_id VARCHAR(64) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_notifications_order_id ON notifications(order_id);

CREATE TABLE processed_events (
    event_id VARCHAR(64) PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
