"""Actividad 2 - Filtro. Consume 'telemetria-bruta' y re-publica en
'alertas-criticas' solo si temperatura > 30. El resto se descarta."""
import json

from kafka import KafkaConsumer, KafkaProducer

UMBRAL = 30

consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtro iniciado (umbral > {UMBRAL} ºC). Ctrl+C para parar")
try:
    for msg in consumer:
        dato = msg.value
        if dato["temperatura"] > UMBRAL:
            producer.send("alertas-criticas", value=dato)
            producer.flush()
            print("ALERTA reenviada:", dato)
        else:
            print("Descartado:", dato)
except KeyboardInterrupt:
    print("\nFiltro detenido")
finally:
    consumer.close()
    producer.close()
