# Kafka: actividades 1, 2 y 3

Scripts de las tres actividades del módulo de Kafka (KRaft con Docker, MongoDB y Spark Structured Streaming).

## Requisitos

- Clúster de Kafka corriendo (`docker-compose up -d` en `modulo02kafka`), contenedor `kafka-broker-1` en `localhost:9092`
- MongoDB corriendo en `localhost:27017`
- Python con las librerías de `requirements.txt`

```bash
pip install -r requirements.txt
```

## Actividad 1: enriquecimiento de datos en vuelo

Topic: `telemetria-iot`

```bash
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
```

- `actividad1/productor_iot.py`: manda cada 2 segundos un JSON con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 ºC).
- `actividad1/consumidor_iot.py`: lee el topic, busca ubicación y responsable en un diccionario, agrega el `timestamp` de recepción y guarda el documento en la colección `telemetria_enriquecida`.

## Actividad 2: pipeline de dos topics

Topics: `telemetria-bruta` y `alertas-criticas`

```bash
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

- `actividad2/productor_sensor.py`: manda cada segundo `sensor_id`, `temperatura` y `timestamp` a `telemetria-bruta`.
- `actividad2/filtro_alertas.py`: consume `telemetria-bruta` y si la temperatura es mayor a 30 re-publica en `alertas-criticas`; si no, descarta el mensaje.
- `actividad2/consumidor_mongodb.py`: lee solo `alertas-criticas` y guarda cada alerta en la colección `alertas_temperatura`.

Se necesitan 3 terminales abiertas al mismo tiempo.

## Actividad 3: Spark Structured Streaming

Requiere el pipeline de la actividad 2 enviando datos a `alertas-criticas`.

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 actividad3/spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 actividad3/spark_ventana.py
```

- `actividad3/spark_conteo.py`: cuenta alertas por sensor (`outputMode("complete")`) y las imprime en consola cada 5 segundos.
- `actividad3/spark_ventana.py`: temperatura media por sensor con ventana de 30 s que avanza cada 10 s, usando el `timestamp` del mensaje como tiempo del evento y watermark de 30 s (`outputMode("update")`).

### Notas para correrlo en Windows

- Se usó PySpark 4.3.0 con Java 21 (el conector de Kafka para Spark 4 es `spark-sql-kafka-0-10_2.13:4.3.0`).
- En Windows Spark necesita `winutils.exe` y `hadoop.dll` en `C:\hadoop\bin` y las variables `HADOOP_HOME`, `SPARK_HOME` y `PYSPARK_PYTHON` definidas en la terminal.
- El `docker-compose.yml` levanta el broker de Kafka en modo KRaft (`kafka-broker-1`, puerto 9092).