
-- Identificar consumo en nuestro motor FinOps
SET @@query_label = 'pipeline:banking_ml';

-- Crear y entrenar el modelo de Machine Learning
CREATE OR REPLACE MODEL
`${GCP_PROJECT_ID}.banking_lab.transaction_segmentation`

OPTIONS (
    MODEL_TYPE = 'KMEANS',
    NUM_CLUSTERS = 3,
    STANDARDIZE_FEATURES = TRUE,
    MAX_ITERATIONS = 20
) AS

-- Seleccionar las variables de entrenamiento
SELECT
    amount,
    transaction_type,
    currency

FROM `${GCP_PROJECT_ID}.banking_lab.ml_transaction_features`;

