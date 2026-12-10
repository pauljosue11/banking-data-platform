
import apache_beam as beam
import csv

from decimal import Decimal
from apache_beam.options.pipeline_options import PipelineOptions


# 1. EXTRAER Y PARSEAR
# Convertir cada línea CSV en un diccionario Python

def parse_transaction(line):

    row = next(csv.reader([line]))

    return {
        "transaction_id": row[0],
        "customer_id": row[1],
        "amount": Decimal(row[2]),
        "currency": row[3],
        "transaction_type": row[4],
        "transaction_date": row[5]
    }


# 2. VALIDAR
# Permitir únicamente registros que cumplen las reglas

def validate_transaction(row):

    return (
        bool(row["transaction_id"].strip())
        and bool(row["customer_id"].strip())
        and row["amount"] > 0
        and row["currency"] in ["PEN", "USD"]
    )


# 3. TRANSFORMAR
# Enriquecer cada transacción con una clasificación

def enrich_transaction(row):

    amount = row["amount"]

    if amount >= 8000:
        row["risk_level"] = "ALTO"

    elif amount >= 3000:
        row["risk_level"] = "MEDIO"

    else:
        row["risk_level"] = "BAJO"

    row["amount"] = str(amount)
    row["source_system"] = "ORACLE_SIMULADO"

    return row


# 4. CONFIGURAR EL PIPELINE

options = PipelineOptions()

schema = (
    "transaction_id:STRING,"
    "customer_id:STRING,"
    "amount:NUMERIC,"
    "currency:STRING,"
    "transaction_type:STRING,"
    "transaction_date:TIMESTAMP,"
    "risk_level:STRING,"
    "source_system:STRING"
)


# 5. CONSTRUIR EL FLUJO ETL

with beam.Pipeline(options=options) as pipeline:

    (
        pipeline

        # Extract
        | "Leer Cloud Storage" >> beam.io.ReadFromText(
            "gs://${GCS_BUCKET}/landing/transactions.csv",
            skip_header_lines=1
        )

        # Transform
        | "Parsear CSV" >> beam.Map(parse_transaction)

        | "Validar calidad" >> beam.Filter(validate_transaction)

        | "Enriquecer transacciones" >> beam.Map(enrich_transaction)

        # Load
        | "Cargar BigQuery" >> beam.io.WriteToBigQuery(
            table="${GCP_PROJECT_ID}:banking_lab.etl_transactions",
            schema=schema,
            create_disposition="CREATE_IF_NEEDED",
            write_disposition="WRITE_TRUNCATE",
            method=beam.io.WriteToBigQuery.Method.FILE_LOADS
        )
    )

