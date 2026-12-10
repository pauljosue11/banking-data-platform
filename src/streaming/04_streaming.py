
import apache_beam as beam
import json

from decimal import Decimal
from datetime import datetime, timezone
from apache_beam.options.pipeline_options import PipelineOptions


# DoFn: permite procesar individualmente cada evento
class ProcessTransaction(beam.DoFn):

    def process(self, message):

        raw_message = message.decode("utf-8", errors="replace")

        processed_at = datetime.now(timezone.utc).isoformat()

        try:

            # 1. Interpretar mensaje JSON
            row = json.loads(raw_message)

            amount = Decimal(str(row["amount"]))

            # 2. Aplicar reglas de calidad
            if not row["transaction_id"].strip():
                raise ValueError("ID_INVALIDO")

            if not row["customer_id"].strip():
                raise ValueError("CLIENTE_INVALIDO")

            if not amount.is_finite() or amount <= 0:
                raise ValueError("MONTO_INVALIDO")

            if row["currency"] not in ["PEN", "USD"]:
                raise ValueError("MONEDA_INVALIDA")

            # 3. Clasificar riesgo
            if amount >= 8000:
                risk = "ALTO"

            elif amount >= 3000:
                risk = "MEDIO"

            else:
                risk = "BAJO"

            # 4. Enriquecer evento
            row["amount"] = str(amount)
            row["risk_level"] = risk
            row["source_system"] = "BANKING_APP"
            row["processed_at"] = processed_at

            # Enviar registro válido a la salida principal
            yield row

        except Exception as error:

            # Enviar registro inválido a una salida secundaria
            yield beam.pvalue.TaggedOutput(
                "errors",
                {
                    "raw_message": raw_message,
                    "error_reason": str(error),
                    "processed_at": processed_at
                }
            )


# Configuración del pipeline
options = PipelineOptions(streaming=True)

with beam.Pipeline(options=options) as pipeline:

    # Consumir mensajes desde Pub/Sub
    results = (
        pipeline

        | "Consumir PubSub" >> beam.io.ReadFromPubSub(
            subscription=(
                "projects/${GCP_PROJECT_ID}/"
                "subscriptions/banking-transactions-sub"
            )
        )

        # Procesar eventos y separar resultados
        | "Procesar transacciones" >> beam.ParDo(
            ProcessTransaction()
        ).with_outputs("errors", main="valid")
    )

    # Cargar transacciones válidas
    (
        results.valid

        | "Guardar transacciones" >> beam.io.WriteToBigQuery(
            table="${GCP_PROJECT_ID}:banking_lab.streaming_transactions",
            create_disposition="CREATE_NEVER",
            write_disposition="WRITE_APPEND",
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS
        )
    )

    # Cargar transacciones inválidas en cuarentena
    (
        results.errors

        | "Guardar cuarentena" >> beam.io.WriteToBigQuery(
            table="${GCP_PROJECT_ID}:banking_lab.streaming_quarantine",
            create_disposition="CREATE_NEVER",
            write_disposition="WRITE_APPEND",
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS
        )
    )

