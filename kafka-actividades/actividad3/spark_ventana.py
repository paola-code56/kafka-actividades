"""Actividad 3 (Script B): temperatura media por sensor en ventanas deslizantes."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructType

spark = (SparkSession.builder.appName("VentanaTemperatura")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = (StructType()
           .add("sensor_id", StringType())
           .add("temperatura", DoubleType())
           .add("timestamp", StringType()))

crudo = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", "kafka-broker-1:29092")
         .option("subscribe", "alertas-criticas")
         .option("startingOffsets", "latest")
         .load())

# El timestamp del mensaje se usa como tiempo del evento
alertas = (crudo.selectExpr("CAST(value AS STRING) AS json")
           .select(from_json(col("json"), esquema).alias("d"))
           .select("d.*")
           .withColumn("event_time", to_timestamp(col("timestamp"))))

# Ventana de 30 s que se desliza cada 10 s, con watermark de 30 s
medias = (alertas
          .withWatermark("event_time", "30 seconds")
          .groupBy(window(col("event_time"), "30 seconds", "10 seconds"), col("sensor_id"))
          .agg(round(avg("temperatura"), 2).alias("temp_media")))

consulta = (medias.writeStream
            .outputMode("update")
            .format("console")
            .option("truncate", "false")
            .trigger(processingTime="10 seconds")
            .start())

consulta.awaitTermination()
