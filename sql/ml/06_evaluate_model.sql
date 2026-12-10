
SET @@query_label = 'pipeline:banking_ml';

-- Evaluar la calidad del agrupamiento
SELECT *
FROM ML.EVALUATE(
    MODEL `${GCP_PROJECT_ID}.banking_lab.transaction_segmentation`
);

-- Consultar las características centrales de cada grupo
SELECT *
FROM ML.CENTROIDS(
    MODEL `${GCP_PROJECT_ID}.banking_lab.transaction_segmentation`
)
ORDER BY centroid_id, feature;

