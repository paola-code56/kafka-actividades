"""Actividad 2: consume telemetria-bruta y republica en alertas-criticas si temp > 30."""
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

print("Filtro de alertas iniciado (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        datos = mensaje.value
        if datos["temperatura"] > UMBRAL:
            producer.send("alertas-criticas", value=datos)
            print(f"ALERTA    {datos}")
        else:
            print(f"descartado {datos}")
except KeyboardInterrupt:
    print("\nFiltro detenido")
finally:
    consumer.close()
    producer.close()
