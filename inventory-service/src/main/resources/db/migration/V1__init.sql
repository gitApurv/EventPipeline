CREATE TABLE inventory (
    product_id    VARCHAR(100) PRIMARY KEY,
    available_qty INTEGER      NOT NULL CHECK (available_qty >= 0)
);

INSERT INTO inventory (product_id, available_qty) VALUES
    ('LAPTOP-1', 5),
    ('MOUSE-1', 1),
    ('KEYBOARD-1', 10);

CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
