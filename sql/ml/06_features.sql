
-- Identificar consumo para nuestro motor FinOps
SET @@query_label = 'pipeline:banking_ml';

-- Crear tabla de características para Machine Learning
CREATE OR REPLACE TABLE
`${GCP_PROJECT_ID}.banking_lab.ml_transaction_features` AS

SELECT
    transaction_id,

    -- Convertir monto a formato numérico para ML
    CAST(amount AS FLOAT64) AS amount,

    -- Extraer hora de la transacción en Perú
    EXTRACT(
        HOUR FROM transaction_date
        AT TIME ZONE 'America/Lima'
    ) AS transaction_hour,

    -- Extraer día de la semana
    EXTRACT(
        DAYOFWEEK FROM transaction_date
        AT TIME ZONE 'America/Lima'
    ) AS day_of_week,

    -- Variables categóricas
    transaction_type,
    currency

FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`

WHERE amount > 0;

-- Validar cantidad de registros preparados
SELECT COUNT(*) AS total_features
FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_features`;

-- Visualizar una muestra
SELECT *
FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_features`
LIMIT 10;

