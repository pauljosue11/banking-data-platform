# Laboratory Execution Results

## Batch Processing

| Metric | Result |
|---|---:|
| Bronze records | 1125 |
| Silver records | 1100 |
| Quarantined records | 25 |
| Gold reconciled records | 1100 |
| Incremental MERGE affected records | 120 |

## Dataflow Batch ETL

| Metric | Result |
|---|---:|
| Processed records | 1001 |
| Unique transactions | 1000 |
| Duplicate records | 1 |
| Dataflow execution | DONE |

## Streaming Processing

| Metric | Result |
|---|---:|
| Published events | 100 |
| Valid events | 95 |
| Quarantined events | 5 |
| Final Dataflow state | DRAINED |

## Machine Learning

| Metric | Result |
|---|---:|
| Prediction records | 1100 |
| K-Means clusters | 3 |
| Cluster 1 population | 464 |
| Cluster 2 population | 253 |
| Cluster 3 population | 383 |

## Orchestration and Governance

- Batch workflow execution: SUCCEEDED.
- ML workflow execution: SUCCEEDED.
- Dataplex assets registered.
- Dataplex discovery disabled.
- Cloud Scheduler configured and paused.

## FinOps

- Original SQL engine recovered from BigQuery job history.
- Incremental extraction and watermark management.
- Pipeline cost attribution and execution auditing.
- Automated scheduled queries disabled.

## Software Engineering

- GitHub Actions structural CI passed.
- Four automated structural tests passed.
- Release v1.1.0 published.

## Evidence Scope

These results summarize observed laboratory executions
using synthetic banking data.

They are not independent certifications, production
benchmarks or proof of functional reproducibility in
a newly provisioned GCP environment.
