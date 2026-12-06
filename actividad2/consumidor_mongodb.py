from kafka import KafkaConsumer
from pymongo import MongoClient
import json

# Paso 1: conexion a MongoDB
cliente_mongo = MongoClient("mongodb://localhost:27017")
base_datos = cliente_mongo["invernadero"]
coleccion_alertas = base_datos["alertas_temperatura"]

# Paso 2: leemos exclusivamente del topic alertas-criticas
consumidor_alertas = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongodb',
    auto_offset_reset='earliest',
    value_deserializer=lambda mensaje: json.loads(mensaje.decode('utf-8'))
)

print("Consumidor MongoDB iniciado. Esperando alertas...")

# Paso 3: insertar cada alerta
for mensaje_kafka in consumidor_alertas:
    alerta = mensaje_kafka.value
    coleccion_alertas.insert_one(alerta)
    print(f"Alerta guardada en MongoDB: {alerta}")
