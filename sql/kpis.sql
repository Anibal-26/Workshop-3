-- KPI 1: Error Absoluto Medio (MAE) general del pipeline en tiempo real
SELECT AVG(ABS(fact.prediction_error)) as average_prediction_error 
FROM fact_predictions fact;

-- KPI 2: Volumen de predicciones distribuidas por País (Tratando con la Dimensión)
SELECT dc.country_name, COUNT(fact.prediction_id) as total_predictions
FROM fact_predictions fact
JOIN dim_country dc ON fact.country_id = dc.country_id
GROUP BY dc.country_name
ORDER BY total_predictions DESC;

-- KPI 3: Comparativo de valor Real vs Predicho para análisis de dispersión
SELECT dc.country_name, dd.year_value, fact.actual_score, fact.predicted_score
FROM fact_predictions fact
JOIN dim_country dc ON fact.country_id = dc.country_id
JOIN dim_date dd ON fact.date_id = dd.date_id
LIMIT 20;

-- KPI 4: Tendencia del error de predicción a lo largo del tiempo (Años analíticos)
SELECT dd.year_value, AVG(ABS(fact.prediction_error)) as mae_over_time
FROM fact_predictions fact
JOIN dim_date dd ON fact.date_id = dd.date_id
GROUP BY dd.year_value
ORDER BY dd.year_value ASC;