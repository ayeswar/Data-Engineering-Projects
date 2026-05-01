import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px
import time

st.set_page_config(page_title="Data Pipeline Dashboard", layout="wide")

def get_db_connection():
    return psycopg2.connect(
        host="127.0.0.1",
        database="airflow",
        user="airflow",
        password="airflow"
    )

def load_data(query):
    conn = get_db_connection()
    df = pd.read_sql(query, conn)
    conn.close()
    return df

st.title("🚀 End-to-End Data Pipeline Dashboard")
st.markdown("### Real-Time & Batch Processing Monitoring")

# Sidebar for controls
st.sidebar.header("Settings")
refresh_rate = st.sidebar.slider("Refresh Rate (seconds)", 1, 10, 5)

try:
    # Load raw transactions for real-time view
    df_raw = load_data("SELECT * FROM transactions ORDER BY timestamp DESC LIMIT 100")
    
    # Load aggregated daily data (check if table exists first)
    try:
        df_agg = load_data("SELECT * FROM daily_category_sales ORDER BY sale_date DESC")
    except:
        df_agg = pd.DataFrame() # Empty if table not created yet

    # Metrics
    col1, col2, col3 = st.columns(3)
    if not df_raw.empty:
        col1.metric("Total Transactions", len(df_raw))
        col2.metric("Total Volume", f"${df_raw['amount'].sum():,.2f}")
        col3.metric("Avg Transaction", f"${df_raw['amount'].mean():,.2f}")

        # Charts
        c1, c2 = st.columns(2)
        
        with c1:
            st.subheader("Sales by Category (Real-Time)")
            fig_cat = px.bar(df_raw.groupby('category')['amount'].sum().reset_index(), 
                             x='category', y='amount', color='category',
                             template="plotly_dark")
            st.plotly_chart(fig_cat, use_container_width=True, key="bar_chart")

        with c2:
            st.subheader("Transaction Volume Over Time")
            df_raw['timestamp'] = pd.to_datetime(df_raw['timestamp'])
            fig_time = px.line(df_raw.sort_values('timestamp'), x='timestamp', y='amount',
                               template="plotly_dark")
            st.plotly_chart(fig_time, use_container_width=True, key="line_chart")
    else:
        st.warning("Waiting for data from Kafka...")

    st.subheader("Aggregated Daily Sales (Batch Processed)")
    if not df_agg.empty:
        st.dataframe(df_agg, use_container_width=True)
    else:
        st.info("No aggregated data yet. The Airflow DAG is currently processing...")

except Exception as e:
    st.error(f"Error loading data: {e}")

# Trigger re-run
time.sleep(refresh_rate)
st.rerun()
