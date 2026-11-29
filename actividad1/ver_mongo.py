"""Muestra el contenido de la colección para hacer la captura de la entrega."""
from pymongo import MongoClient

coleccion = MongoClient("mongodb://localhost:27017")["iot_db"]["telemetria_enriquecida"]
print("Documentos en telemetria_enriquecida:", coleccion.count_documents({}))
for doc in coleccion.find({}, {"_id": 0}).limit(15):
    print(doc)
