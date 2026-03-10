-- ============================================================
-- Schema: vehicle_sales
-- Purpose: Stores ingested sales events from the Kafka consumer
-- ============================================================

CREATE TABLE IF NOT EXISTS vehicle_sales (
    sale_id         VARCHAR(64)     PRIMARY KEY,
    dealership_id   INTEGER         NOT NULL,
    vin             CHAR(17)        NOT NULL,
    sale_price      NUMERIC(12, 2)  NOT NULL CHECK (sale_price > 0),
    sale_timestamp  TIMESTAMPTZ     NOT NULL,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Index for common query patterns
CREATE INDEX IF NOT EXISTS idx_vehicle_sales_dealership ON vehicle_sales (dealership_id);
CREATE INDEX IF NOT EXISTS idx_vehicle_sales_vin        ON vehicle_sales (vin);
CREATE INDEX IF NOT EXISTS idx_vehicle_sales_timestamp  ON vehicle_sales (sale_timestamp DESC);
