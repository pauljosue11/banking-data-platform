
SET @@query_label = 'pipeline:banking_batch';

-- Crear tabla de auditoría persistente
CREATE TABLE IF NOT EXISTS
`${GCP_PROJECT_ID}.banking_lab.batch_audit`
(
    execution_id STRING,
    execution_date TIMESTAMP,
    bronze_records INT64,
    silver_records INT64,
    quarantine_records INT64,
    gold_transactions INT64,
    status STRING
);

-- Validar resultado esperado del segundo lote
ASSERT (
    SELECT COUNT(*)
    FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`
) = 1100 AS 'ERROR EN CARGA INCREMENTAL';

-- Conciliar Silver contra Gold
ASSERT (
    SELECT COUNT(*)
    FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`
) = (
    SELECT SUM(total_transacciones)
    FROM `${GCP_PROJECT_ID}.banking_lab.gold_transactions`
) AS 'ERROR DE CONCILIACION SILVER GOLD';

-- Registrar ejecución exitosa
INSERT INTO `${GCP_PROJECT_ID}.banking_lab.batch_audit`

SELECT
    GENERATE_UUID(),
    CURRENT_TIMESTAMP(),

    (SELECT COUNT(*)
     FROM `${GCP_PROJECT_ID}.banking_lab.bronze_transactions`),

    (SELECT COUNT(*)
     FROM `${GCP_PROJECT_ID}.banking_lab.silver_transactions`),

    (SELECT COUNT(*)
     FROM `${GCP_PROJECT_ID}.banking_lab.quarantine_transactions`),

    (SELECT SUM(total_transacciones)
     FROM `${GCP_PROJECT_ID}.banking_lab.gold_transactions`),

    'SUCCESS';

-- Mostrar auditoría
SELECT *
FROM `${GCP_PROJECT_ID}.banking_lab.batch_audit`
ORDER BY execution_date DESC;

