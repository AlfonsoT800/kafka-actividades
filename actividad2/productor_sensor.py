"""Actividad 2 - Productor. Envía a 'telemetria-bruta' cada segundo:
sensor_id, temperatura (15-38) y timestamp."""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor de sensores iniciado (Ctrl+C para parar)")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(["S-01", "S-02", "S-03", "S-04"]),
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send("telemetria-bruta", value=mensaje)
        producer.flush()
        print("Enviado a telemetria-bruta:", mensaje)
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido")
finally:
    producer.close()
