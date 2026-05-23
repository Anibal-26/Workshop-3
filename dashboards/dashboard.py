import streamlit as pd_st
import pandas as pd
import psycopg2
import matplotlib.pyplot as plt
import seaborn as sns

pd_st.set_page_config(page_title="UAO - Happiness Star Schema Dashboard", layout="wide")
pd_st.title("📊 Dashboard Analítico Avanzado - Modelo Estrella UAO")
pd_st.markdown("---")

db_config = {
    'host': 'localhost',
    'database': 'happiness_db',
    'user': 'uao_user',
    'password': 'uao_password',
    'port': 5432
}

def load_data():
    try:
        conn = psycopg2.connect(**db_config)
        # Consulta SQL relacional atacando el Modelo Estrella
        query = """
            SELECT 
                dc.country_name as country, 
                dd.year_value as year, 
                fact.actual_score, 
                fact.predicted_score, 
                fact.prediction_error, 
                fact.prediction_timestamp as processed_at
            FROM fact_predictions fact
            JOIN dim_country dc ON fact.country_id = dc.country_id
            JOIN dim_date dd ON fact.date_id = dd.date_id
            ORDER BY fact.prediction_timestamp DESC;
        """
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        pd_st.error(f"❌ Error de conexión: {e}")
        return pd.DataFrame()

df = load_data()

if df.empty:
    pd_st.warning("⚠️ Esperando flujo de datos desde el Modelo Estrella en Docker...")
else:
    # Métricas principales
    col1, col2, col3 = pd_st.columns(3)
    with col1:
        pd_st.metric(label="📈 Eventos Analizados (Fact Table)", value=len(df))
    with col2:
        pd_st.metric(label="📉 MAE Global del Sistema", value=f"{df['prediction_error'].abs().mean():.4f}")
    with col3:
        pd_st.metric(label="🚨 Desviación Máxima", value=f"{df['prediction_error'].abs().max():.4f}")
        
    pd_st.markdown("---")
    
    col_left, col_right = pd_st.columns(2)
    with col_left:
        pd_st.subheader("🎯 Valores Reales vs Predicciones")
        fig, ax = plt.subplots(figsize=(6, 4))
        sns.scatterplot(data=df, x='actual_score', y='predicted_score', alpha=0.6, ax=ax, color='blue')
        ax.plot([df['actual_score'].min(), df['actual_score'].max()], [df['actual_score'].min(), df['actual_score'].max()], 'r--', lw=2)
        ax.set_xlabel("Puntaje Real")
        ax.set_ylabel("Puntaje Predicho")
        pd_st.pyplot(fig)
        
    with col_right:
        pd_st.subheader("🔍 Densidad y Distribución de Errores Estadísticos")
        fig2, ax2 = plt.subplots(figsize=(6, 4))
        sns.histplot(df['prediction_error'], kde=True, ax=ax2, color='purple', bins=25)
        ax2.set_xlabel("Residuo (Real - Predicho)")
        pd_st.pyplot(fig2)

    pd_st.markdown("---")
    pd_st.subheader("📋 Vista de la Tabla de Hechos Consolidada")
    pd_st.dataframe(df, use_container_width=True)