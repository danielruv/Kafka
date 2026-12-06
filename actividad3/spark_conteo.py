from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Paso 1: sesion de Spark
spark = SparkSession.builder.appName("ConteoAlertasPorSensor").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Paso 2: esquema del JSON que llega desde alertas-criticas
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
    .option("startingOffsets", "earliest")
    .load())

# Paso 4: deserializar el campo value
alertas = (flujo_kafka
    .selectExpr("CAST(value AS STRING) AS json_texto")
    .select(from_json(col("json_texto"), esquema_alerta).alias("datos"))
    .select("datos.*"))

# Paso 5: contar alertas por sensor
conteo_por_sensor = alertas.groupBy("sensor_id").count()

# Paso 6: imprimir en consola cada 5 segundos
consulta = (conteo_por_sensor.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start())

consulta.awaitTermination()
