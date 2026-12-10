
import json
import random
import time
import uuid

from datetime import datetime, timezone
from google.cloud import pubsub_v1

# Configurar conexión con Pub/Sub
project_id = "${GCP_PROJECT_ID}"
topic_id = "banking-transactions"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

# Generar 100 transacciones bancarias
for i in range(1, 101):

    transaction = {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": f"CLI{random.randint(1,200):04d}",
        "amount": round(random.uniform(10,10000), 2),
        "currency": "PEN",
        "transaction_type": random.choice([
            "COMPRA",
            "RETIRO",
            "TRANSFERENCIA"
        ]),
        "transaction_date": datetime.now(timezone.utc).isoformat()
    }

    # Introducir errores intencionales para probar calidad
    if i % 20 == 0:
        transaction["amount"] = -500

    # Convertir diccionario Python a JSON y luego a bytes
    message = json.dumps(transaction).encode("utf-8")

    # Publicar mensaje y confirmar recepción
    message_id = publisher.publish(topic_path, message).result()

    print(f"Evento {i}/100 publicado: {message_id}")

    # Simular llegada continua de transacciones
    time.sleep(0.2)

print("Publicación finalizada: 100 eventos")

