"""Actividad 1: lee telemetria-iot, enriquece cada mensaje y lo guarda en MongoDB."""
import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

# Metadatos de cada sensor
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

coleccion = MongoClient("mongodb://localhost:27017")["invernadero"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-enriquecimiento",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor IoT esperando mensajes (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        datos = mensaje.value
        # Une la lectura con los metadatos y agrega la hora de recepción
        documento = {
            **datos,
            **sensores_info[datos["sensor_id"]],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        coleccion.insert_one(documento)
        print(f"Guardado: {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido")
finally:
    consumer.close()
