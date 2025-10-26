import time
import json
import pandas as pd
from kafka import KafkaProducer

# Configurar el productor de Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Cargar el dataset
try:
    df = pd.read_csv('creditcard.csv')
except FileNotFoundError:
    print("Error: El archivo 'creditcard.csv' no se encontró.")
    exit()

print("Iniciando el envío de datos de transacciones a Kafka...")
# Iterar sobre cada fila del DataFrame y enviarla a Kafka
for index, row in df.iterrows():
    message = row.to_dict()
    # Enviar el mensaje al topic 'fraud_transactions'
    producer.send('fraud_transactions', value=message)
    print(f"Enviado: Tiempo={message['Time']}, Monto={message['Amount']}, Clase={message['Class']}")
    # Esperar un poco para simular un flujo en tiempo real
    time.sleep(0.01) # Se puede ajustar este valor para acelerar o ralentizar el stream

producer.flush()
print("Se han enviado todos los datos del dataset.")