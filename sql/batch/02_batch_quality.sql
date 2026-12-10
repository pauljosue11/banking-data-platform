
-- Identificar este pipeline para nuestro motor FinOps
SET @@query_label = 'pipeline:banking_batch';

-- 1. MOTOR DE CALIDAD
-- Clasificar registros correctos e incorrectos

CREATE OR REPLACE TABLE
`${GCP_PROJECT_ID}.banking_lab.quality_transactions` AS

WITH validated AS (

    SELECT *,
        CASE
            WHEN transaction_id IS NULL
                THEN 'ID_INVALIDO'

            WHEN customer_id IS NULL
                 OR TRIM(customer_id) = ''
                THEN 'CLIENTE_INVALIDO'

            WHEN amount IS NULL OR amount <= 0
                THEN 'MONTO_INVALIDO'

            WHEN currency IS NULL
                 OR currency NOT IN ('PEN', 'USD')
                THEN 'MONEDA_INVALIDA'

            WHEN transaction_date IS NULL
                THEN 'FECHA_INVALIDA'

            ELSE NULL
        END AS quality_error

    FROM `${GCP_PROJECT_ID}.banking_lab.bronze_transactions`
),

ranked AS (

    SELECT *,

        -- Identificar duplicados por ID de transacción
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id
            ORDER BY
                IF(quality_error IS NULL, 0, 1),
                transaction_date DESC,
                amount DESC,
                customer_id,
                currency,
                transaction_type
        ) AS row_num

    FROM validated
)

SELECT *,

    CASE
        WHEN quality_error IS NOT NULL
            THEN quality_error

        WHEN row_num > 1
            THEN 'DUPLICADO'

        ELSE 'VALIDO'
    END AS quality_status

FROM ranked;


-- 2. CUARENTENA
-- Separar registros que incumplen las reglas

CREATE OR REPLACE TABLE
`${GCP_PROJECT_ID}.banking_lab.quarantine_transactions` AS

SELECT *,
    CURRENT_TIMESTAMP() AS quarantine_date

FROM `${GCP_PROJECT_ID}.banking_lab.quality_transactions`

WHERE quality_status != 'VALIDO';


-- 3. SILVER
-- Crear estructura de almacenamiento limpio

CREATE TABLE IF NOT EXISTS
`${GCP_PROJECT_ID}.banking_lab.silver_transactions`
(
    transaction_id STRING,
    customer_id STRING,
    amount NUMERIC,
    currency STRING,
    transaction_type STRING,
    transaction_date TIMESTAMP,
    processed_at TIMESTAMP
)

PARTITION BY DATE(transaction_date)
CLUSTER BY customer_id, transaction_type;


-- 4. CARGA INCREMENTAL
-- Actualizar registros existentes e insertar nuevos

MERGE
`${GCP_PROJECT_ID}.banking_lab.silver_transactions` T

USING (

    SELECT *
    FROM `${GCP_PROJECT_ID}.banking_lab.quality_transactions`
    WHERE quality_status = 'VALIDO'

) S

ON T.transaction_id = S.transaction_id

WHEN MATCHED
AND S.transaction_date > T.transaction_date THEN

    UPDATE SET
        T.customer_id = S.customer_id,
        T.amount = S.amount,
        T.currency = S.currency,
        T.transaction_type = S.transaction_type,
        T.transaction_date = S.transaction_date,
        T.processed_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN

    INSERT (
        transaction_id,
        customer_id,
        amount,
        currency,
        transaction_type,
        transaction_date,
        processed_at
    )

    VALUES (
        S.transaction_id,
        S.customer_id,
        S.amount,
        S.currency,
        S.transaction_type,
        S.transaction_date,
        CURRENT_TIMESTAMP()
    );


-- 5. GOLD
-- Construir indicadores de negocio

CREATE OR REPLACE TABLE
`${GCP_PROJECT_ID}.banking_lab.gold_transactions` AS

SELECT
    DATE(transaction_date, 'America/Lima') AS fecha,
    transaction_type,
    currency,

    COUNT(*) AS total_transacciones,

    COUNT(DISTINCT customer_id) AS clientes_unicos,

    SUM(amount) AS monto_total,

    ROUND(AVG(amount), 2) AS monto_promedio,

    MAX(amount) AS monto_maximo,

    MIN(amount) AS monto_minimo

FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`

GROUP BY fecha, transaction_type, currency;


-- 6. VALIDACIONES AUTOMATICAS

ASSERT (
    SELECT COUNT(*)
    FROM `${GCP_PROJECT_ID}.banking_lab.bronze_transactions`
) = (

    SELECT COUNTIF(quality_status = 'VALIDO')
         + COUNTIF(quality_status != 'VALIDO')
    FROM `${GCP_PROJECT_ID}.banking_lab.quality_transactions`

) AS 'ERROR DE CONCILIACION';


ASSERT (

    SELECT COUNT(*) = COUNT(DISTINCT transaction_id)
    FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`

) AS 'ERROR: DUPLICADOS EN SILVER';


-- 7. RESULTADOS DEL PIPELINE

SELECT
    quality_status,
    COUNT(*) AS total

FROM `${GCP_PROJECT_ID}.banking_lab.quality_transactions`

GROUP BY quality_status

ORDER BY total DESC;

