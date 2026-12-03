"""Actividad 2: envía telemetría al topic telemetria-bruta cada segundo."""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor de sensores iniciado (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send("telemetria-bruta", value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido")
finally:
    producer.close()
