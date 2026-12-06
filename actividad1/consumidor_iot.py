from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# Paso 1: tabla de metadatos de cada sensor (vive fuera del mensaje)
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# Paso 2: conexion a MongoDB
cliente_mongo = MongoClient("mongodb://localhost:27017")
base_datos = cliente_mongo["invernadero"]
coleccion_enriquecida = base_datos["telemetria_enriquecida"]

# Paso 3: consumidor de Kafka
consumidor_iot = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda mensaje: json.loads(mensaje.decode('utf-8'))
)

print("Consumidor IoT iniciado. Esperando lecturas...")

# Paso 4: enriquecer cada mensaje y guardarlo
for mensaje_kafka in consumidor_iot:
    lectura = mensaje_kafka.value
    metadatos = sensores_info.get(lectura["sensor_id"])

    if metadatos is None:
        # sensor desconocido, no se puede enriquecer
        pass
    else:
        documento_final = {
            "sensor_id": lectura["sensor_id"],
            "temperatura": lectura["temperatura"],
            "ubicacion": metadatos["ubicacion"],
            "responsable": metadatos["responsable"],
            "timestamp": datetime.now().isoformat()
        }
        coleccion_enriquecida.insert_one(documento_final)
        print(f"Guardado en MongoDB: {lectura['sensor_id']} - {lectura['temperatura']} - {metadatos['ubicacion']}")
