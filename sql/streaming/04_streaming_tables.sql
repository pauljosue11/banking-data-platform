
SET @@query_label = 'pipeline:banking_streaming';

-- Crear tabla para transacciones válidas
CREATE TABLE IF NOT EXISTS
`${GCP_PROJECT_ID}.banking_lab.streaming_transactions`
(
    transaction_id STRING,
    customer_id STRING,
    amount NUMERIC,
    currency STRING,
    transaction_type STRING,
    transaction_date TIMESTAMP,
    risk_level STRING,
    source_system STRING,
    processed_at TIMESTAMP
)
PARTITION BY DATE(transaction_date)
CLUSTER BY customer_id, risk_level;


-- Crear tabla de cuarentena
CREATE TABLE IF NOT EXISTS
`${GCP_PROJECT_ID}.banking_lab.streaming_quarantine`
(
    raw_message STRING,
    error_reason STRING,
    processed_at TIMESTAMP
)
PARTITION BY DATE(processed_at);

