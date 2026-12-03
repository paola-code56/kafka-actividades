# Práctica EC.03.01: Kafka

Manejo Masivo de Datos. Paola Regina Morales Jaimes.

## Scripts

| Script | Qué hace |
|---|---|
| `actividad1/productor_iot.py` | Envía `sensor_id` y `temperatura` a `telemetria-iot` cada 2 s. |
| `actividad1/consumidor_iot.py` | Agrega ubicación, responsable y timestamp, y guarda en `telemetria_enriquecida`. |
| `actividad2/productor_sensor.py` | Envía telemetría con timestamp a `telemetria-bruta` cada segundo. |
| `actividad2/filtro_alertas.py` | Republica en `alertas-criticas` las lecturas mayores a 30 °C. |
| `actividad2/consumidor_mongodb.py` | Guarda las alertas en `alertas_temperatura`. |
| `actividad3/spark_conteo.py` | Cuenta alertas por sensor y actualiza cada 5 s. |
| `actividad3/spark_ventana.py` | Temperatura media por sensor, ventana de 30 s cada 10 s, watermark de 30 s. |

## Entorno

Kafka (KRaft), MongoDB y Spark 3.5.0 en Docker:

    docker compose up -d
    pip install -r requirements.txt
