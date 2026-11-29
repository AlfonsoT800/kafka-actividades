"""Actividad 2 - Consumidor. Lee solo de 'alertas-criticas' e inserta en
MongoDB (colección 'alertas_temperatura')."""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

coleccion = MongoClient("mongodb://localhost:27017")["iot_db"]["alertas_temperatura"]

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor MongoDB iniciado. Ctrl+C para parar")
try:
    for msg in consumer:
        coleccion.insert_one(dict(msg.value))
        print("Insertado en alertas_temperatura:", msg.value)
except KeyboardInterrupt:
    print("\nConsumidor detenido")
finally:
    consumer.close()
