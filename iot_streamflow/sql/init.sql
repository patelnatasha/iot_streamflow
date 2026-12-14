CREATE TABLE IF NOT EXISTS telemetry (
 event_id TEXT PRIMARY KEY,
 event_time TIMESTAMPTZ NOT NULL,
 ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 device_id TEXT NOT NULL,
 location_name TEXT NOT NULL,
 latitude DOUBLE PRECISION NOT NULL,
 longitude DOUBLE PRECISION NOT NULL,
 schema_version INTEGER NOT NULL,
 temperature_c DOUBLE PRECISION,
 feels_like_c DOUBLE PRECISION,
 humidity_pct INTEGER,
 pressure_hpa DOUBLE PRECISION,
 wind_speed_kmh DOUBLE PRECISION,
 wind_direction_deg INTEGER,
 precipitation_mm DOUBLE PRECISION,
 cloud_cover_pct INTEGER,
 uv_index DOUBLE PRECISION,
 weather_code INTEGER,
 battery_voltage DOUBLE PRECISION,
 firmware_version TEXT,
 quality_status TEXT NOT NULL,
 quality_errors JSONB NOT NULL DEFAULT '[]'::jsonb,
 extra_fields JSONB NOT NULL DEFAULT '{}'::jsonb,
 raw_payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_telemetry_time ON telemetry(event_time DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_location ON telemetry(location_name,event_time DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_quality ON telemetry(quality_status);
CREATE TABLE IF NOT EXISTS pipeline_events (
 id BIGSERIAL PRIMARY KEY,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 severity TEXT NOT NULL,
 event_type TEXT NOT NULL,
 message TEXT NOT NULL,
 details JSONB NOT NULL DEFAULT '{}'::jsonb
);
