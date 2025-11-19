import streamlit as st
import pandas as pd
import plotly.express as px
import time
from sqlalchemy import create_engine

# --- CONFIGURATION ---
# We use Port 5433 because that is what we exposed in docker-compose.yml
DB_URL = "postgresql://ledger_admin:ledger_admin_password@localhost:5433/financial_ledger"

st.set_page_config(
    page_title="🚨 Fraud Monitor",
    page_icon="🚨",
    layout="wide",
)

# --- DATABASE CONNECTION ---
@st.cache_resource
def get_database_connection():
    return create_engine(DB_URL)

def load_data():
    engine = get_database_connection()
    # Load the last 100 suspicious transactions
    query = """
    SELECT * FROM suspicious_transactions 
    ORDER BY timestamp DESC 
    LIMIT 100
    """
    try:
        return pd.read_sql(query, engine)
    except Exception as e:
        st.error(f"Error connecting to database: {e}")
        return pd.DataFrame()

# --- MAIN DASHBOARD UI ---
st.title("🏦 Real-Time Fraud Detection System")

# 1. Fetch Data
df = load_data()

if not df.empty:
    # Create KPI Columns
    kpi1, kpi2, kpi3 = st.columns(3)
    
    with kpi1:
        st.metric(
            label="Total Fraud Detected",
            value=len(df),
            delta=f"+{len(df[df['timestamp'] > (pd.Timestamp.now() - pd.Timedelta(minutes=1))])} last min"
        )
    
    with kpi2:
        latest_amount = df.iloc[0]['amount']
        st.metric(
            label="Latest Fraud Amount",
            value=f"${latest_amount:,.2f}"
        )
        
    with kpi3:
        top_reason = df['reason'].mode()[0] if 'reason' in df.columns else "N/A"
        st.metric(label="Most Common Reason", value=top_reason)

    # 2. Charts Row
    col_chart1, col_chart2 = st.columns(2)
    
    with col_chart1:
        st.subheader("⚠️ Recent Suspicious Activity")
        # Show a nice interactive table
        st.dataframe(
            df[['timestamp', 'account_id', 'amount', 'currency', 'reason']],
            use_container_width=True,
            hide_index=True
        )

    with col_chart2:
        st.subheader("📊 Fraud Amount Distribution")
        # Histogram of fraud amounts
        fig = px.histogram(df, x="amount", nbins=20, title="Frequency of Fraud Amounts", color_discrete_sequence=['#EF553B'])
        st.plotly_chart(fig, use_container_width=True)

else:
    st.info("Waiting for data... Start your Transaction Engine!")

# --- AUTO REFRESH LOGIC ---
time.sleep(2) # Wait for 2 seconds
st.rerun()    # Rerun the script to fetch new data