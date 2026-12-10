# FinOps | BigQuery Cost Monitoring

## Objective

Monitor BigQuery consumption, attribute query costs
to data pipelines and provide historical cost visibility.

## Architecture

```mermaid
flowchart LR
    A[BigQuery Jobs History] --> B[Incremental Extraction]
    B --> C[Pipeline Classification]
    C --> D[Deduplication]
    D --> E[Raw Query History]
    E --> F[Daily Consumption]
    E --> G[Monthly Consumption]
    F --> H[Looker Studio]
    G --> H
    I[Watermark] -.-> B
    B --> J[Execution Audit]
```

## Components

| Table | Purpose |
|---|---|
| configuration | Pricing and timezone configuration |
| pipeline_watermark | Incremental processing control |
| pipeline_execution | Execution tracking |
| pipeline_audit | Pipeline audit records |
| pipeline_catalog | Pipeline classification |
| raw_query_history | Historical query consumption |
| daily_consumption | Daily cost aggregation |
| monthly_consumption | Monthly cost aggregation |

## Engineering Practices

- Incremental extraction using watermarks
- Query classification using labels
- SQL fingerprinting with SHA256
- Deduplication using ROW_NUMBER
- Incremental MERGE
- Data quality assertions
- Persistent execution auditing
- Estimated cost calculation
- Historical consumption monitoring

## Monitored Pipelines

- banking_batch
- banking_streaming
- banking_ml
- finops

## Limitations

Cost estimates are based on BigQuery query consumption.
They do not represent the complete Google Cloud invoice.

The original FinOps SQL implementation was recovered from BigQuery execution history and parameterized.

Source: [FinOps SQL Engine](../../sql/finops/03B_finops_engine.sql)

The parameterized version has not yet been functionally validated in a new GCP environment.
