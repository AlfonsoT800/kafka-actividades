"""Comprueba que MongoDB solo tiene registros con temperatura > 30 (para la captura)."""
from pymongo import MongoClient

c = MongoClient("mongodb://localhost:27017")["iot_db"]["alertas_temperatura"]
print("Total de documentos:", c.count_documents({}))
print("Documentos con temperatura <= 30:", c.count_documents({"temperatura": {"$lte": 30}}))
print("Temperatura mínima guardada:", next(c.find({}, {"temperatura": 1, "_id": 0}).sort("temperatura", 1).limit(1), None))
for doc in c.find({}, {"_id": 0}).limit(15):
    print(doc)
