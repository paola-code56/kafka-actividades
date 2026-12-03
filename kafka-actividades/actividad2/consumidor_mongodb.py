"""Actividad 2: guarda en MongoDB los mensajes del topic alertas-criticas."""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

coleccion = MongoClient("mongodb://localhost:27017")["invernadero"]["alertas_temperatura"]

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor MongoDB esperando alertas (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        alerta = mensaje.value
        coleccion.insert_one(alerta)
        print(f"Guardada: {alerta}")
except KeyboardInterrupt:
    print("\nConsumidor detenido")
finally:
    consumer.close()
