from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

# Paso 1: productor que manda la telemetria bruta
productor_sensor = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda valor: json.dumps(valor).encode('utf-8')
)

lista_sensores = ["S-01", "S-02", "S-03", "S-04"]

print("Productor de sensores iniciado. Enviando a telemetria-bruta...")

# Paso 2: un mensaje por segundo
try:
    while True:
        mensaje_sensor = {
            "sensor_id": random.choice(lista_sensores),
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        productor_sensor.send('telemetria-bruta', value=mensaje_sensor)
        print(f"Enviado: {mensaje_sensor}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Productor detenido")
finally:
    productor_sensor.flush()
    productor_sensor.close()
