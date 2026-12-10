# Banking Data Platform | Google Cloud

End-to-end data engineering platform for synthetic banking transactions.

## Architecture

```mermaid
flowchart TD
    A[Simulated Oracle] --> B[Cloud Storage]
    B --> C[Dataflow Batch]
    C --> D[BigQuery ETL]
    E[Banking Application] --> F[Pub/Sub]
    F --> G[Dataflow Streaming]
    G --> H[BigQuery Streaming]
    G --> Q[Streaming Quarantine]
    B --> I[Bronze]
    I --> J[Data Quality]
    J --> K[Batch Quarantine]
    J --> L[Silver MERGE]
    L --> M[Gold]
    L --> N[Feature Engineering]
    N --> O[BigQuery ML]
    O --> P[Transaction Segmentation]
    W[Batch Workflow] -.-> J
    X[ML Workflow] -.-> N
    S[Cloud Scheduler - Paused] --> W
    R[BigQuery Job History] --> T[FinOps Engine]
    T --> U[Cost Monitoring]
    U --> V[Looker Studio]
```

## Technology Stack

| Domain | Technologies |
|---|---|
| Cloud | Google Cloud |
| Storage | Cloud Storage |
| Warehouse | BigQuery |
| Batch | Apache Beam, Dataflow |
| Streaming | Pub/Sub, Dataflow |
| Development | Python, SQL, Bash |
| Orchestration | Workflows, Scheduler |
| Security | IAM, Secret Manager |
| Governance | Dataplex |
| Machine Learning | BigQuery ML, K-Means |
| CI | Cloud Build, GitHub Actions |
| FinOps | BigQuery, Looker Studio |

## Validated Results

| Metric | Result |
|---|---:|
| Bronze records | 1125 |
| Silver records | 1100 |
| Batch quarantine | 25 |
| Streaming events | 100 |
| Valid streaming events | 95 |
| Streaming quarantine | 5 |
| ML predictions | 1100 |
| ML clusters | 3 |
| Local structural tests passed | 4 |

## Engineering Practices

- Batch and streaming pipelines
- Medallion architecture
- Incremental MERGE
- Data quality and deduplication
- Partitioning and clustering
- Pipeline auditing
- Parameterized configuration
- Automated structural tests
- FinOps cost attribution
- Machine learning segmentation

## Configuration

    cp config/.env.example config/.env

Edit the configuration with your GCP project values.

    set -a
    source config/.env
    set +a
    python3 scripts/render_config.py
    pip install -r requirements.txt
    python3 -m unittest discover -s tests -v

## Project Status

Functional engineering laboratory using synthetic data.

- Oracle source is simulated.
- Machine learning performs segmentation, not fraud detection.
- Scheduler is configured and paused.
- Dataplex discovery is disabled.
- GitHub Actions structural CI checks passed.
- Full infrastructure provisioning and CD are pending.
- Original FinOps engine recovered and parameterized.
- Functional validation in a new GCP environment is pending.
- FinOps scheduled queries are disabled.

## Technical Documentation

- [FinOps Architecture](docs/finops/README.md)
- [FinOps SQL Engine](sql/finops/03B_finops_engine.sql)
- [Laboratory Results](docs/evidence/README.md)

## Author

Paul Huaraca | Data Engineer

GCP | Azure | Databricks
