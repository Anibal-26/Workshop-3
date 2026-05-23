import os
import time
import json
import pandas as pd
from confluent_kafka import Producer

# 1. Configuración del cliente de Kafka Producer
config = {
    'bootstrap.servers': 'localhost:9092',  # Ruta de nuestro contenedor de Kafka
    'client.id': 'uao-happiness-producer'
}

producer = Producer(config)

# Nombre del tópico requerido por la guía del taller
TOPIC_NAME = 'happiness-predictions'

# Callback para verificar si el mensaje se envió correctamente
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Error al entregar mensaje: {err}")
    else:
        print(f"📡 Evento enviado con éxito a {msg.topic()} [Partición: {msg.partition()}]")

def stream_csv_to_kafka(csv_path):
    # 2. Verificar que el archivo unificado exista
    if not os.path.exists(csv_path):
        print(f"❌ Error: No se encontró el archivo en {csv_path}. Generalo primero con el notebook.")
        return

    print(f"📖 Cargando datos para simular streaming desde: {csv_path}")
    df = pd.read_csv(csv_path)

    print(f"🚀 Iniciando transmisión en tiempo real en el tópico '{TOPIC_NAME}'...")
    print("Presiona Ctrl + C en la terminal si deseas detener el flujo.\n")

    # 3. Recorrer el DataFrame fila por fila para simular streaming
    for index, row in df.iterrows():
        # Crear la estructura exacta del evento en JSON
        event_data = {
            "country": str(row['country']),
            "year": int(row['year']),
            "gdp": float(row['gdp']),
            "family": float(row['family']),
            "health": float(row['health']),
            "freedom": float(row['freedom']),
            "generosity": float(row['generosity']),
            "corruption": float(row['corruption']),
            "actual_happiness_score": float(row['actual_happiness_score'])
        }

        # Convertir el diccionario de Python a un string JSON legible por Kafka
        json_payload = json.dumps(event_data)

        # Enviar el evento de forma asíncrona al tópico
        producer.produce(
            topic=TOPIC_NAME, 
            value=json_payload, 
            callback=delivery_report
        )
        
        # Obligar al productor a vaciar el buffer interno para enviar inmediatamente
        producer.flush()

        print(f"⏱️ Enviando país: {event_data['country']} ({event_data['year']})")
        
        # Simular un retraso de 1 segundo entre cada registro para que se note el streaming
        time.sleep(1)

if __name__ == "__main__":
    # BUENA PRÁCTICA: Calcular la raíz del proyecto usando rutas absolutas dinámicas
    # os.path.dirname(__file__) nos da la ruta de la carpeta 'kafka/' donde vive este script
    KAFKA_DIR = os.path.dirname(os.path.abspath(__file__))
    BASE_DIR = os.path.abspath(os.path.join(KAFKA_DIR, ".."))
    
    # Construcción robusta de la ruta del CSV sin depender de la terminal de ejecución
    CSV_FILE_PATH = os.path.join(BASE_DIR, "data", "processed", "unified_happiness.csv")
    
    try:
        stream_csv_to_kafka(CSV_FILE_PATH)
    except KeyboardInterrupt:
        print("\n🛑 Transmisión detenida manualmente por el usuario.")