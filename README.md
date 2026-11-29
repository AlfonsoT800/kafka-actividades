# Kafka: actividades

Pipelines con Apache Kafka (KRaft), MongoDB y Spark Structured Streaming.

## Requisitos
- Docker. `docker compose up -d` levanta Kafka (localhost:9092) y MongoDB (localhost:27017).
- Python con `pip install -r requirements.txt` (kafka-python-ng, pymongo).
- Actividad 3: PySpark 3.5.0 con el conector `spark-sql-kafka-0-10_2.12:3.5.0` (se descarga solo).

## Topics
```bash
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

## Actividad 1: enriquecimiento de datos en vuelo
- `productor_iot.py`: envía cada 2 s `sensor_id` y `temperatura` al topic `telemetria-iot`.
- `consumidor_iot.py`: añade `ubicacion`, `responsable` y `timestamp` y guarda en MongoDB (`iot_db.telemetria_enriquecida`).
- `ver_mongo.py`: muestra los documentos guardados.

## Actividad 2: pipeline de dos topics
`productor_sensor.py` -> `telemetria-bruta` -> `filtro_alertas.py` -> `alertas-criticas` (solo > 30 ºC) -> `consumidor_mongodb.py` -> MongoDB (`iot_db.alertas_temperatura`).
- `ver_mongo.py`: comprueba que no hay registros con temperatura <= 30.

## Actividad 3: Spark Structured Streaming
Lee del topic `alertas-criticas` (requiere el pipeline de la actividad 2 en marcha).
- `spark_conteo.py`: número de alertas por sensor, tabla cada 5 s (`complete`).
- `spark_ventana.py`: temperatura media por sensor con ventana de 30 s cada 10 s y watermark de 30 s (`update`).

## Ejecución
```bash
python productor_sensor.py      # terminal 1
python filtro_alertas.py        # terminal 2
python consumidor_mongodb.py    # terminal 3
python spark_conteo.py          # terminal 4
python spark_ventana.py         # terminal 5
```
