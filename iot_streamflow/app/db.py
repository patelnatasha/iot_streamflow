import logging, time, psycopg2
from psycopg2.extras import Json, execute_values
from .config import settings
log = logging.getLogger("warehouse")

INSERT = """
INSERT INTO telemetry (
event_id,event_time,device_id,location_name,latitude,longitude,schema_version,
temperature_c,feels_like_c,humidity_pct,pressure_hpa,wind_speed_kmh,wind_direction_deg,
precipitation_mm,cloud_cover_pct,uv_index,weather_code,battery_voltage,firmware_version,
quality_status,quality_errors,extra_fields,raw_payload
) VALUES %s ON CONFLICT(event_id) DO NOTHING
"""

def connect():
    while True:
        try:
            return psycopg2.connect(host=settings.pg_host, port=settings.pg_port, dbname=settings.pg_db,
                user=settings.pg_user, password=settings.pg_password, connect_timeout=5)
        except psycopg2.OperationalError as exc:
            log.warning("Postgres not ready (%s); retrying", exc)
            time.sleep(3)

def insert_batch(conn, records):
    if not records:
        return 0
    rows = []
    for r in records:
        rows.append((
            r["event_id"], r["event_time"], r["device_id"], r["location_name"], r["latitude"],
            r["longitude"], r["schema_version"], r["temperature_c"], r["feels_like_c"],
            r["humidity_pct"], r["pressure_hpa"], r["wind_speed_kmh"], r["wind_direction_deg"],
            r["precipitation_mm"], r["cloud_cover_pct"], r["uv_index"], r["weather_code"],
            r["battery_voltage"], r["firmware_version"], r["quality_status"],
            Json(r["quality_errors"]), Json(r["extra_fields"]), Json(r["raw_payload"])
        ))
    try:
        with conn.cursor() as cur:
            execute_values(cur, INSERT, rows, page_size=100)
        conn.commit()
        return len(rows)
    except Exception:
        conn.rollback()
        raise

def alert(conn, severity, event_type, message, details=None):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO pipeline_events(severity,event_type,message,details) VALUES(%s,%s,%s,%s)",
                    (severity, event_type, message, Json(details or {})))
    conn.commit()
