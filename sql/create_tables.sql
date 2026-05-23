-- LIMPIEZA DE TABLAS VIEJAS (Para evitar conflictos de columnas)
DROP TABLE IF EXISTS fact_predictions CASCADE;
DROP TABLE IF EXISTS dim_country CASCADE;
DROP TABLE IF EXISTS dim_date CASCADE;
DROP TABLE IF EXISTS raw_happiness_events CASCADE;

-- 1. Tabla para persistencia y auditoría de eventos en crudo (Streaming Raw)
CREATE TABLE raw_happiness_events (
    raw_event_id SERIAL PRIMARY KEY,
    payload TEXT NOT NULL,
    status VARCHAR(30) NOT NULL, -- VALID, INVALID_SCHEMA, INVALID_VALUES, etc.
    arrival_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Dimensión de Países
CREATE TABLE dim_country (
    country_id SERIAL PRIMARY KEY,
    country_name VARCHAR(100) UNIQUE NOT NULL
);

-- 3. Dimensión de Tiempo (Años analíticos)
CREATE TABLE dim_date (
    date_id SERIAL PRIMARY KEY,
    year_value INT UNIQUE NOT NULL
);

-- 4. Tabla de Hechos Analítica (Modelo Estrella Estricto)
CREATE TABLE fact_predictions (
    prediction_id SERIAL PRIMARY KEY,
    raw_event_id INT NOT NULL,
    country_id INT NOT NULL,
    date_id INT NOT NULL,
    actual_score FLOAT NOT NULL,
    predicted_score FLOAT NOT NULL,
    prediction_error FLOAT NOT NULL,
    prediction_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Llaves foráneas para garantizar la consistencia referencial de los datos
    CONSTRAINT fk_raw_event FOREIGN KEY (raw_event_id) REFERENCES raw_happiness_events(raw_event_id),
    CONSTRAINT fk_country FOREIGN KEY (country_id) REFERENCES dim_country(country_id),
    CONSTRAINT fk_date FOREIGN KEY (date_id) REFERENCES dim_date(date_id)
);