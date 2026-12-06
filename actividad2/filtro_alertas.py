from kafka import KafkaConsumer, KafkaProducer
import json

UMBRAL_TEMPERATURA = 30

# Paso 1: este script es consumidor y productor a la vez
consumidor_bruto = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='earliest',
    value_deserializer=lambda mensaje: json.loads(mensaje.decode('utf-8'))
)

productor_alertas = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda valor: json.dumps(valor).encode('utf-8')
)

print("Filtro de alertas iniciado. Umbral:", UMBRAL_TEMPERATURA)

# Paso 2: solo re-publicamos lo que pasa el umbral
for mensaje_kafka in consumidor_bruto:
    lectura = mensaje_kafka.value

    if lectura["temperatura"] > UMBRAL_TEMPERATURA:
        productor_alertas.send('alertas-criticas', value=lectura)
        print(f"ALERTA enviada: {lectura}")
    else:
        # temperatura normal, se descarta sin guardar
        pass
