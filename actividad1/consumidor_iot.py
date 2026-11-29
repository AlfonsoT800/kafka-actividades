"""Actividad 1 - Consumidor IoT.
Lee de 'telemetria-iot', enriquece con ubicacion/responsable/timestamp
y guarda en MongoDB (colección 'telemetria_enriquecida')."""
import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP = ["localhost:9092"]
TOPIC = "telemetria-iot"

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

coleccion = MongoClient("mongodb://localhost:27017")["iot_db"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor IoT iniciado. Esperando mensajes (Ctrl+C para parar)...")
try:
    for msg in consumer:
        dato = msg.value
        info = sensores_info.get(dato["sensor_id"], {"ubicacion": "Desconocida", "responsable": "Desconocido"})
        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        coleccion.insert_one(documento)
        documento.pop("_id", None)
        print("Guardado en MongoDB:", documento)
except KeyboardInterrupt:
    print("\nConsumidor detenido")
finally:
    consumer.close()
