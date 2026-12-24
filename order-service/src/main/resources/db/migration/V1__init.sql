CREATE TABLE orders (
    id             UUID         PRIMARY KEY,
    customer_email VARCHAR(255) NOT NULL,
    status         VARCHAR(20)  NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE order_items (
    id         UUID         PRIMARY KEY,
    order_id   UUID         NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    product_id VARCHAR(100) NOT NULL,
    quantity   INTEGER      NOT NULL CHECK (quantity > 0)
);

CREATE INDEX idx_order_items_order_id
    ON order_items (order_id);

CREATE TABLE outbox_events (
    id           UUID         PRIMARY KEY,
    aggregate_id UUID         NOT NULL,
    topic        VARCHAR(255) NOT NULL,
    event_type   VARCHAR(50)  NOT NULL,
    payload      JSONB        NOT NULL,
    status       VARCHAR(20)  NOT NULL CHECK (status IN ('NEW', 'SENT')),
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_events_new_created_at
    ON outbox_events (created_at)
    WHERE status = 'NEW';
