"""Actividad 3 (Script A): cuenta en tiempo real las alertas de cada sensor."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructType

spark = SparkSession.builder.appName("ConteoAlertas").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

esquema = (StructType()
           .add("sensor_id", StringType())
           .add("temperatura", DoubleType())
           .add("timestamp", StringType()))

# Lectura del topic (kafka-broker-1:29092 es la dirección dentro de Docker)
crudo = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", "kafka-broker-1:29092")
         .option("subscribe", "alertas-criticas")
         .option("startingOffsets", "earliest")
         .load())

alertas = (crudo.selectExpr("CAST(value AS STRING) AS json")
           .select(from_json(col("json"), esquema).alias("d"))
           .select("d.*"))

conteo = alertas.groupBy("sensor_id").count()

consulta = (conteo.writeStream
            .outputMode("complete")
            .format("console")
            .option("truncate", "false")
            .trigger(processingTime="5 seconds")
            .start())

consulta.awaitTermination()
