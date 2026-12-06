from kafka import KafkaProducer
import json
import random
import time

# Paso 1: configurar el productor, los mensajes salen como JSON
productor_iot = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda valor: json.dumps(valor).encode('utf-8')
)

nombre_topic = 'telemetria-iot'
lista_sensores = ["S-01", "S-02", "S-03", "S-04"]

print("Productor IoT iniciado. Enviando lecturas al topic", nombre_topic)

# Paso 2: cada 2 segundos mandamos solo el id y la temperatura bruta
try:
    while True:
        mensaje_sensor = {
            "sensor_id": random.choice(lista_sensores),
            "temperatura": round(random.uniform(15, 38), 1)
        }
        productor_iot.send(nombre_topic, value=mensaje_sensor)
        print(f"Enviado: {mensaje_sensor}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Productor detenido")
finally:
    productor_iot.flush()
    productor_iot.close()
