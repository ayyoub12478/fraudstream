-- Schéma de restitution, créé au premier démarrage du conteneur PostgreSQL.

CREATE TABLE IF NOT EXISTS predictions (
    transaction_id      VARCHAR(12) PRIMARY KEY,
    user_id             INTEGER          NOT NULL,
    card_id             INTEGER          NOT NULL,
    event_time          TIMESTAMP        NOT NULL,
    amount              DOUBLE PRECISION,
    use_chip            VARCHAR(30),
    channel             VARCHAR(30),
    merchant_city       VARCHAR(60),
    merchant_state      VARCHAR(40),
    mcc                 INTEGER,
    new_mcc             INTEGER,
    new_merchant_state  INTEGER,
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
SELECT transaction_id, user_id, card_id, event_time, amount, channel, merchant_city, merchant_state, mcc,
       new_mcc, new_merchant_state, fraud_probability, scored_at
FROM predictions
WHERE is_alert;

CREATE OR REPLACE VIEW stream_latency AS
SELECT date_trunc('minute', stored_at) AS minute,
       count(*) AS events,
       round(avg(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS avg_latency_s,
       round(max(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS max_latency_s
FROM predictions
GROUP BY 1;
