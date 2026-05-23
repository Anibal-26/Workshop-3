import os
import json
import pickle
import psycopg2
from datetime import datetime
from confluent_kafka import Consumer, KafkaError

# 1. Rutas del sistema basadas en la estructura estricta
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
STREAMING_DATA_DIR = os.path.join(BASE_DIR, "data", "streaming")
MODEL_PATH = os.path.join(BASE_DIR, "models", "model.pkl")
SQL_SCRIPT_PATH = os.path.join(BASE_DIR, "sql", "create_tables.sql")

# Configuración de Kafka y Base de Datos
kafka_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'uao-happiness-architecture-group',
    'auto.offset.reset': 'earliest'
}

db_config = {
    'host': 'localhost',
    'database': 'happiness_db',
    'user': 'uao_user',
    'password': 'uao_password',
    'port': 5432
}

# Asegurar que la carpeta vacía de streaming exista en el sistema operativo
os.makedirs(STREAMING_DATA_DIR, exist_ok=True)

# 2. Inicializar base de datos leyendo el archivo SQL externo (Buena práctica)
def init_database():
    print("⏳ Leyendo especificaciones desde sql/create_tables.sql...")
    with open(SQL_SCRIPT_PATH, 'r', encoding='utf-8') as f:
        sql_commands = f.read()
        
    conn = psycopg2.connect(**db_config)
    cur = conn.cursor()
    cur.execute(sql_commands)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Base de datos dimensional inicializada de acuerdo al estándar.")

# 3. Carga limpia del modelo predictivo
def load_predictive_model():
    if not os.path.exists(MODEL_PATH):
        raise FileNotFoundError(f"❌ No se encontró el cerebro del modelo en: {MODEL_PATH}")
    with open(MODEL_PATH, 'rb') as f:
        return pickle.load(f)

# 4. Lógica para procesar y asegurar las dimensiones en el Modelo Estrella
def get_or_create_dimensions(cur, country_name, year_value):
    # Dimensión País
    cur.execute("INSERT INTO dim_country (country_name) VALUES (%s) ON CONFLICT (country_name) DO NOTHING;", (country_name,))
    cur.execute("SELECT country_id FROM dim_country WHERE country_name = %s;", (country_name,))
    country_id = cur.fetchone()[0]
    
    # Dimensión Fecha (Año)
    cur.execute("INSERT INTO dim_date (year_value) VALUES (%s) ON CONFLICT (year_value) DO NOTHING;", (year_value,))
    cur.execute("SELECT date_id FROM dim_date WHERE year_value = %s;", (year_value,))
    date_id = cur.fetchone()[0]
    
    return country_id, date_id

# Ejecutar Inicializaciones
init_database()
model = load_predictive_model()

consumer = Consumer(kafka_config)
consumer.subscribe(['happiness-predictions'])
print("🚀 Pipeline de Streaming escuchando eventos de Kafka...")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"❌ Error crítico en Kafka: {msg.error()}")
                break
        
        # --- EVENTO RECIBIDO ---
        raw_payload = msg.value().decode('utf-8')
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        
        # MALA PRÁCTICA CORREGIDA: Usar la carpeta data/streaming/ como Staging de respaldo local
        backup_filename = f"event_{timestamp_str}.json"
        with open(os.path.join(STREAMING_DATA_DIR, backup_filename), 'w', encoding='utf-8') as f:
            f.write(raw_payload)
            
        # Conexión transaccional a la BD
        conn = psycopg2.connect(**db_config)
        cur = conn.cursor()
        
        # Guardar inmediatamente en la tabla RAW (Paso 6 - Requerimiento)
        cur.execute(
            "INSERT INTO raw_happiness_events (payload, status) VALUES (%s, %s) RETURNING raw_event_id;",
            (raw_payload, "PENDING")
        )
        raw_event_id = cur.fetchone()[0]
        
        try:
            # Validación de Esquema y Datos (Paso 6)
            data = json.loads(raw_payload)
            required_fields = ["country", "year", "gdp", "family", "health", "freedom", "generosity", "corruption", "actual_happiness_score"]
            
            if not all(field in data for field in required_fields):
                raise ValueError("INVALID_SCHEMA")
                
            # Extraer variables para el modelo preservando el orden estricto del entrenamiento
            features = [[
                float(data["gdp"]),
                float(data["family"]),
                float(data["health"]),
                float(data["freedom"]),
                float(data["generosity"]),
                float(data["corruption"])
            ]]
            
            # Ejecutar Inferencia Real-Time
            predicted_score = float(model.predict(features)[0])
            actual_score = float(data["actual_happiness_score"])
            prediction_error = actual_score - predicted_score
            
            # Gestión del Modelo Estrella (Dimensiones)
            country_id, date_id = get_or_create_dimensions(cur, data["country"], int(data["year"]))
            
            # Insertar en la Tabla de Hechos
            cur.execute(
                """INSERT INTO fact_predictions 
                   (raw_event_id, country_id, date_id, actual_score, predicted_score, prediction_error) 
                   VALUES (%s, %s, %s, %s, %s, %s);""",
                (raw_event_id, country_id, date_id, actual_score, predicted_score, prediction_error)
            )
            
            # Actualizar estado de auditoría a VALID
            cur.execute("UPDATE raw_happiness_events SET status = 'VALID' WHERE raw_event_id = %s;", (raw_event_id,))
            print(f"✅ Procesado e Indexado: {data['country']} ({data['year']}) | Error: {prediction_error:.4f}")
            
        except (ValueError, KeyError) as err:
            status_error = str(err) if str(err) in ["INVALID_SCHEMA", "INVALID_VALUES"] else "INVALID_VALUES"
            cur.execute("UPDATE raw_happiness_events SET status = %s WHERE raw_event_id = %s;", (status_error, raw_event_id))
            print(f"⚠️ Registro ignorado por Calidad de Datos: {status_error}")
        except Exception as e:
            cur.execute("UPDATE raw_happiness_events SET status = 'PREDICTION_ERROR' WHERE raw_event_id = %s;", (raw_event_id,))
            print(f"💥 Error inesperado en la predicción: {e}")
            
        conn.commit()
        cur.close()
        conn.close()

except KeyboardInterrupt:
    print("🛑 Consumidor de streaming apagado con gracia y seguridad.")