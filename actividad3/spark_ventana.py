"""Actividad 3 - Script B. Temperatura media por sensor con ventana deslizante
de 30 s (slide 10 s), usando el timestamp del mensaje como tiempo del evento."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
    .appName("spark_ventana")
    .master("local[2]")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

kafka_df = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load())

alertas = (kafka_df
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp(col("timestamp"))))

resultado = (alertas
    .withWatermark("event_time", "30 seconds")
    .groupBy(window(col("event_time"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media")))

query = (resultado.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start())

query.awaitTermination()
