from datetime import datetime, timezone

KNOWN = {
    "temperature_c", "humidity_pct", "wind_speed_kmh", "feels_like_c", "pressure_hpa",
    "weather_code", "uv_index", "precipitation_mm", "cloud_cover_pct",
    "wind_direction_deg", "battery_voltage", "firmware_version"
}

def number(value):
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None

def integer(value):
    value = number(value)
    return int(value) if value is not None else None

def normalize(payload, validation_errors):
    loc, t = payload.get("location") or {}, payload.get("telemetry") or {}
    errors = list(validation_errors)
    temp, humidity, wind = number(t.get("temperature_c")), integer(t.get("humidity_pct")), number(t.get("wind_speed_kmh"))
    if temp is not None and not -90 <= temp <= 65:
        errors.append("temperature_c outside expected range (-90, 65)")
    if humidity is not None and not 0 <= humidity <= 100:
        errors.append("humidity_pct outside expected range (0, 100)")
    if wind is not None and wind < 0:
        errors.append("wind_speed_kmh cannot be negative")
    try:
        event_time = datetime.fromisoformat(payload["event_time"].replace("Z", "+00:00"))
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
    except Exception:
        event_time = datetime.now(timezone.utc)
        errors.append("Invalid event_time; ingestion time substituted")
    extra = {k: v for k, v in t.items() if k not in KNOWN}
    extra_top = {k: v for k, v in payload.items() if k not in {
        "event_id", "event_time", "device_id", "schema_version", "location", "telemetry"
    }}
    if extra_top:
        extra["_top_level"] = extra_top
    return {
        "event_id": str(payload.get("event_id", "")), "event_time": event_time,
        "device_id": str(payload.get("device_id", "unknown")),
        "location_name": str(loc.get("name", "unknown")),
        "latitude": number(loc.get("latitude")) or 0.0, "longitude": number(loc.get("longitude")) or 0.0,
        "schema_version": integer(payload.get("schema_version")) or 0,
        "temperature_c": temp, "feels_like_c": number(t.get("feels_like_c")),
        "humidity_pct": humidity, "pressure_hpa": number(t.get("pressure_hpa")),
        "wind_speed_kmh": wind, "wind_direction_deg": integer(t.get("wind_direction_deg")),
        "precipitation_mm": number(t.get("precipitation_mm")),
        "cloud_cover_pct": integer(t.get("cloud_cover_pct")), "uv_index": number(t.get("uv_index")),
        "weather_code": integer(t.get("weather_code")), "battery_voltage": number(t.get("battery_voltage")),
        "firmware_version": t.get("firmware_version"),
        "quality_status": "valid" if not errors else "warning",
        "quality_errors": errors, "extra_fields": extra, "raw_payload": payload
    }
