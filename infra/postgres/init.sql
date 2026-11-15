-- Schéma de restitution, créé au premier démarrage du conteneur PostgreSQL.

CREATE TABLE IF NOT EXISTS predictions (
    transaction_id      VARCHAR(20) PRIMARY KEY,
    customer_id         VARCHAR(20)      NOT NULL,
    event_time          TIMESTAMP        NOT NULL,
    country             VARCHAR(40),
    merchant_category   VARCHAR(40),
    payment_method      VARCHAR(40),
    device_type         VARCHAR(40),
    transaction_amount  DOUBLE PRECISION,
    fraud_probability   DOUBLE PRECISION NOT NULL,
    is_alert            BOOLEAN          NOT NULL,
    is_fraud            INTEGER,
    model_version       VARCHAR(20)      NOT NULL,
    ingested_at         TIMESTAMP,
    scored_at           TIMESTAMP        NOT NULL,
    stored_at           TIMESTAMP        NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_predictions_scored_at ON predictions (scored_at);
CREATE INDEX IF NOT EXISTS idx_predictions_alert ON predictions (is_alert) WHERE is_alert;

CREATE OR REPLACE VIEW alerts AS
SELECT transaction_id, customer_id, event_time, country, merchant_category, payment_method, device_type,
       transaction_amount, fraud_probability, scored_at
FROM predictions
WHERE is_alert;

CREATE OR REPLACE VIEW stream_latency AS
SELECT date_trunc('minute', stored_at) AS minute,
       count(*) AS events,
       round(avg(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS avg_latency_s,
       round(max(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS max_latency_s
FROM predictions
GROUP BY 1;
