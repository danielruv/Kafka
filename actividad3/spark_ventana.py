from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as redondear
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Paso 1: sesion de Spark
spark = SparkSession.builder.appName("TemperaturaMediaPorVentana").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Paso 2: esquema del JSON
esquema_alerta = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType())
])

# Paso 3: leer el topic de Kafka
flujo_kafka = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load())

# Paso 4: deserializar y usar el timestamp del mensaje como tiempo del evento
alertas = (flujo_kafka
    .selectExpr("CAST(value AS STRING) AS json_texto")
    .select(from_json(col("json_texto"), esquema_alerta).alias("datos"))
    .select("datos.*")
    .withColumn("tiempo_evento", to_timestamp(col("timestamp"))))

# Paso 5: ventana de 30 segundos que se mueve cada 10, con watermark de 30 segundos
temperatura_media = (alertas
    .withWatermark("tiempo_evento", "30 seconds")
    .groupBy(window(col("tiempo_evento"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(redondear(avg("temperatura"), 2).alias("temp_media")))

# Paso 6: imprimir en consola
consulta = (temperatura_media.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .start())

consulta.awaitTermination()
