CREATE TABLE inventory_items (
    sku VARCHAR(64) PRIMARY KEY,
    available_quantity INT NOT NULL,
    reserved_quantity INT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE inventory_reservations (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    status VARCHAR(48) NOT NULL,
    items_json TEXT NOT NULL,
    reason VARCHAR(255),
    correlation_id VARCHAR(64) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE processed_events (
    event_id VARCHAR(64) PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

INSERT INTO inventory_items (sku, available_quantity, reserved_quantity, version, updated_at) VALUES
    ('SKU-KEYBOARD', 50, 0, 0, CURRENT_TIMESTAMP),
    ('SKU-MOUSE', 100, 0, 0, CURRENT_TIMESTAMP),
    ('SKU-MONITOR', 25, 0, 0, CURRENT_TIMESTAMP),
    ('SKU-HEADSET', 40, 0, 0, CURRENT_TIMESTAMP);
