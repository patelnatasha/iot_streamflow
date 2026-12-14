from app.transform import normalize
from app.schema_registry import validate_payload

def sample():
    return {"event_id":"evt-1","event_time":"2026-12-14T10:00:00Z","device_id":"node-1",
        "schema_version":3,"location":{"name":"Kolhapur","latitude":16.7,"longitude":74.2},
        "telemetry":{"temperature_c":29.5,"humidity_pct":60,"wind_speed_kmh":8.2,
                     "new_firmware_metric":12}}

def test_new_fields_are_preserved():
    p = sample()
    valid, errors, _ = validate_payload(p)
    assert valid
    assert normalize(p, errors)["extra_fields"]["new_firmware_metric"] == 12

def test_out_of_range_humidity_is_flagged():
    p = sample()
    p["telemetry"]["humidity_pct"] = 150
    _, errors, _ = validate_payload(p)
    result = normalize(p, errors)
    assert result["quality_status"] == "warning"
    assert any("humidity_pct" in e for e in result["quality_errors"])
