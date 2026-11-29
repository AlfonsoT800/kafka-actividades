"""Actividad 3 - Script A. Cuenta en tiempo real las alertas por sensor
leyendo del topic 'alertas-criticas'. Salida en consola cada 5 segundos."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
    .appName("spark_conteo")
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
    .option("startingOffsets", "earliest")
    .load())

alertas = (kafka_df
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*"))

conteo = alertas.groupBy("sensor_id").count()

query = (conteo.writeStream
    .format("console")
    .outputMode("complete")
    .trigger(processingTime="5 seconds")
    .start())

query.awaitTermination()
