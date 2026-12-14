from jsonschema import Draft202012Validator

BASE = {
    "type": "object",
    "required": ["event_id", "event_time", "device_id", "schema_version", "location", "telemetry"],
    "properties": {
        "event_id": {"type": "string"},
        "event_time": {"type": "string"},
        "device_id": {"type": "string"},
        "schema_version": {"type": "integer"},
        "location": {
            "type": "object",
            "required": ["name", "latitude", "longitude"],
            "properties": {
                "name": {"type": "string"},
                "latitude": {"type": "number"},
                "longitude": {"type": "number"}
            },
            "additionalProperties": True
        },
        "telemetry": {"type": "object"}
    },
    "additionalProperties": True
}

def schema(version):
    fields = {
        "temperature_c": {"type": "number"},
        "humidity_pct": {"type": "integer"},
        "wind_speed_kmh": {"type": "number"},
    }
    if version >= 2:
        fields.update({
            "feels_like_c": {"type": "number"}, "pressure_hpa": {"type": "number"},
            "weather_code": {"type": "integer"}, "uv_index": {"type": "number"}
        })
    if version >= 3:
        fields.update({
            "precipitation_mm": {"type": "number"}, "cloud_cover_pct": {"type": "integer"},
            "wind_direction_deg": {"type": "integer"}, "battery_voltage": {"type": "number"},
            "firmware_version": {"type": "string"}
        })
    result = dict(BASE)
    result["properties"] = dict(BASE["properties"])
    result["properties"]["telemetry"] = {
        "type": "object",
        "required": ["temperature_c", "humidity_pct", "wind_speed_kmh"],
        "properties": fields,
        "additionalProperties": True
    }
    return result

SCHEMAS = {v: schema(v) for v in (1, 2, 3)}

def validate_payload(payload):
    version = payload.get("schema_version")
    if not isinstance(version, int):
        return False, ["schema_version must be an integer"], "unknown"
    if version not in SCHEMAS:
        return True, [f"Unregistered schema version {version}; accepted in permissive mode"], "unknown_version"
    errors = sorted(Draft202012Validator(SCHEMAS[version]).iter_errors(payload), key=lambda e: list(e.path))
    messages = [f"{'.'.join(map(str, e.path)) or '$'}: {e.message}" for e in errors]
    return not messages, messages, "registered"
