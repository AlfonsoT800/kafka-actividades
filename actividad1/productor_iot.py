"""Actividad 1 - Productor IoT.
Cada 2 segundos envía al topic 'telemetria-iot' solo sensor_id y temperatura."""
import json
import random
import time

from kafka import KafkaProducer

BOOTSTRAP = ["localhost:9092"]
TOPIC = "telemetria-iot"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor IoT iniciado (Ctrl+C para parar)")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(["S-01", "S-02", "S-03", "S-04"]),
            "temperatura": round(random.uniform(15, 38), 1),
        }
        producer.send(TOPIC, value=mensaje)
        producer.flush()
        print("Enviado:", mensaje)
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido")
finally:
    producer.close()
