"""Actividad 1: envía lecturas de sensores al topic telemetria-iot cada 2 segundos."""
import json
import random
import time

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor IoT iniciado (Ctrl+C para detener)")

try:
    while True:
        # El sensor solo envía su ID y la temperatura
        mensaje = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1),
        }
        producer.send("telemetria-iot", value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido")
finally:
    producer.close()
