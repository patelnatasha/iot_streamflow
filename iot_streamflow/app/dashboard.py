import os
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(page_title="IoT StreamFlow", page_icon="🌦️", layout="wide")
st.title("IoT StreamFlow | Live Operations")
st.caption("Open-Meteo live telemetry → Kafka-compatible stream → schema-aware consumer → PostgreSQL")

def db():
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")), dbname=os.getenv("POSTGRES_DB", "iot_warehouse"),
        user=os.getenv("POSTGRES_USER", "streamflow"), password=os.getenv("POSTGRES_PASSWORD", "streamflow_dev"))

try:
    with db() as conn:
        summary = pd.read_sql("SELECT COUNT(*) total, COUNT(*) FILTER(WHERE quality_status='valid') valid, COUNT(*) FILTER(WHERE quality_status='warning') warnings, COUNT(DISTINCT schema_version) versions, MAX(ingested_at) last_seen FROM telemetry", conn)
        latest = pd.read_sql("SELECT event_time,location_name,device_id,schema_version,temperature_c,humidity_pct,wind_speed_kmh,uv_index,quality_status FROM telemetry ORDER BY ingested_at DESC LIMIT 200", conn)
        versions = pd.read_sql("SELECT schema_version,COUNT(*) events FROM telemetry GROUP BY schema_version ORDER BY schema_version", conn)
        averages = pd.read_sql("SELECT location_name,AVG(temperature_c) avg_temp,AVG(humidity_pct) avg_humidity FROM telemetry WHERE event_time > NOW()-INTERVAL '24 hours' GROUP BY location_name", conn)
        alerts = pd.read_sql("SELECT created_at,severity,event_type,message FROM pipeline_events ORDER BY created_at DESC LIMIT 20", conn)
    s = summary.iloc[0]
    a,b,c,d = st.columns(4)
    a.metric("Events stored", f"{int(s.total):,}")
    b.metric("Valid records", f"{int(s.valid):,}")
    c.metric("Quality warnings", f"{int(s.warnings):,}")
    d.metric("Schema versions", int(s.versions))
    st.caption(f"Latest warehouse ingestion: {s.last_seen}")
    left,right = st.columns(2)
    with left:
        st.subheader("Schema version adoption")
        if not versions.empty:
            st.plotly_chart(px.bar(versions, x="schema_version", y="events"), use_container_width=True)
    with right:
        st.subheader("Average temperature by location (24h)")
        if not averages.empty:
            st.plotly_chart(px.bar(averages, x="location_name", y="avg_temp",
                labels={"avg_temp":"Temperature °C","location_name":"Location"}), use_container_width=True)
    st.subheader("Latest telemetry")
    st.dataframe(latest, use_container_width=True, hide_index=True)
    st.subheader("Schema and data-quality events")
    st.dataframe(alerts, use_container_width=True, hide_index=True)
except Exception as exc:
    st.error(f"Warehouse not ready: {exc}")
    st.info("Start the stack using docker compose up --build, then refresh.")
st.caption("Refresh the browser to load the latest warehouse records.")
