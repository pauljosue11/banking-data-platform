
SET @@query_label = 'pipeline:banking_ml';

-- Generar y almacenar las predicciones
CREATE OR REPLACE TABLE
`${GCP_PROJECT_ID}.banking_lab.ml_transaction_predictions` AS

SELECT *
FROM ML.PREDICT(
    MODEL `${GCP_PROJECT_ID}.banking_lab.transaction_segmentation`,

    -- Datos que serán clasificados por el modelo
    (
        SELECT
            transaction_id,
            amount,
            transaction_type,
            currency
        FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_features`
    )
);

-- Analizar el comportamiento de cada segmento
SELECT
    centroid_id AS segmento,
    currency AS moneda,
    COUNT(*) AS total_transacciones,
    ROUND(AVG(amount), 2) AS monto_promedio,
    ROUND(MIN(amount), 2) AS monto_minimo,
    ROUND(MAX(amount), 2) AS monto_maximo

FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_predictions`

GROUP BY segmento, moneda
ORDER BY segmento, moneda;

-- Validar que todas las transacciones fueron clasificadas
ASSERT (
    SELECT COUNT(*)
    FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_predictions`
) = (
    SELECT COUNT(*)
    FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_features`
) AS 'ERROR: PREDICCIONES INCOMPLETAS';

