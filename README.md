# 📊 Real-Time Happiness Prediction Architecture
### Data Engineering & Streaming ETL Pipeline (Star Schema Architecture)

**Autor:** Aníbal Granada Córdoba  
**Programa:** Ingeniería de Datos e Inteligencia Artificial  
**Institución:** Universidad Autónoma de Occidente (UAO) - Cali, Colombia  
**Semestre / Año:** 6to Semestre, 2026

---

##  1. Visión General del Proyecto

Este proyecto implementa un ecosistema de datos de nivel empresarial diseñado para la ingesta, validación, inferencia analítica en tiempo real y almacenamiento de los datos históricos del **World Happiness Report (2015-2019)**. 

A diferencia de los enfoques tradicionales de procesamiento por lotes (Batch Processing), esta arquitectura utiliza un paradigma de **procesamiento de flujo continuo (Streaming ETL)**. El sistema desacopla completamente el origen de los datos de la lógica de negocio mediante **Apache Kafka**, ejecuta inferencias sobre la marcha utilizando un modelo predictivo de **Regresión Lineal**, y persiste la información bajo un **Modelo Estrella Relacional** optimizado para consultas de Inteligencia de Negocios (BI) en **PostgreSQL**, visualizándose finalmente en un Dashboard interactivo con **Streamlit**.

---

##  2. Arquitectura del Sistema y Flujo de Datos

El pipeline se divide en dos fases macro fundamentales: **Fase Offline** (Preparación y Entrenamiento) y **Fase Online** (Ingesta y Predicción en Tiempo Real).

###  Flujo de Datos en Producción:
1. **Producer (`producer.py`):** Lee secuencialmente el archivo unificado fila por fila, empaqueta cada registro en un formato estandarizado JSON (Contrato de Datos) y lo publica de forma asíncrona en el tópico `happiness-predictions` de Kafka.
2. **Message Broker (Apache Kafka):** Actúa como la capa intermedia tolerante a fallos, reteniendo y distribuyendo los eventos con baja latencia.
3. **Consumer (`consumer.py`):**
   * **Staging Físico (Data Lake Local):** Recibe el evento e inmediatamente genera un archivo permanente de auditoría en la carpeta `data/streaming/`.
   * **Validación de Calidad:** Evalúa la integridad estructural (Schema Enforcement) y semántica del JSON.
   * **Inferencia Real-Time:** Alimenta el modelo predictivo `model.pkl` en memoria con las características (*features*) en el orden exacto del entrenamiento.
   * **Carga Dimensional:** Resuelve las dimensiones correspondientes (`dim_country`, `dim_date`) mediante sentencias transaccionales `UPSERT` e indexa la métrica junto con su residuo estadístico en la tabla de hechos (`fact_predictions`).
4. **Dashboard (`dashboard.py`):** Consume directamente el Data Warehouse relacional en Docker mediante conexiones concurrentes, desplegando KPIs de rendimiento estadístico e infraestructura.

---

##  3. Estructura Estricta del Repositorio

El proyecto se organiza bajo los estándares internacionales de proyectos de Ciencia e Ingeniería de Datos:

```text
project/
├── data/
│   ├── raw/                  # Datos históricos originales sin modificar (2015.csv - 2019.csv)
│   ├── processed/            # Dataset unificado y estandarizado (unified_happiness.csv)
│   └── streaming/            # Staging de persistencia local (Archivos JSON generados en caliente)
├── dashboards/
│   └── dashboard.py          # Dashboard web interactivo desarrollado en Streamlit
├── kafka/
│   ├── producer.py           # Productor de eventos de streaming hacia Apache Kafka
│   └── consumer.py           # Consumidor analítico principal, validador y cargador de la base de datos
├── models/
│   └── model.pkl             # Serialización binaria (Pickle) del modelo de Regresión Lineal entrenado
├── notebooks/
│   ├── eda.ipynb             # Notebook de análisis exploratorio, control de nulos y homologación
│   └── model_training.ipynb  # Notebook de entrenamiento, split de datos y evaluación del modelo
├── sql/
│   ├── create_tables.sql     # Sentencias DDL para la inicialización destructiva del Modelo Estrella
│   └── kpis.sql              # Repositorio de consultas SQL analíticas oficiales para el negocio
├── docker-compose.yml        # Orquestación de contenedores (Zookeeper, Kafka Broker y PostgreSQL)
├── requirements.txt          # Lista de dependencias del entorno de ejecución de Python
└── README.md                 # Documentación técnica principal del sistema