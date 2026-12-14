import json, logging, time, uuid
from datetime import datetime, timezone
import requests
from confluent_kafka import Producer
from .config import settings
from .locations import LOCATIONS

logging.basicConfig(level=settings.log_level, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("producer")
URL = "https://api.open-meteo.com/v1/forecast"
FIELDS = "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,cloud_cover,pressure_msl,wind_speed_10m,wind_direction_10m,uv_index"

def fetch(location):
    response = requests.get(URL, params={
        "latitude": location["latitude"], "longitude": location["longitude"],
        "current": FIELDS, "timezone": "auto"
    }, timeout=settings.timeout)
    response.raise_for_status()
    return response.json()

def build_event(location, response, sequence):
    current = response.get("current", {})
    version = (sequence % 3) + 1
    telemetry = {
        "temperature_c": current.get("temperature_2m"),
        "humidity_pct": current.get("relative_humidity_2m"),
        "wind_speed_kmh": current.get("wind_speed_10m")
    }
    if version >= 2:
        telemetry.update({
            "feels_like_c": current.get("apparent_temperature"),
            "pressure_hpa": current.get("pressure_msl"),
            "weather_code": current.get("weather_code"),
            "uv_index": current.get("uv_index")
        })
    if version >= 3:
        telemetry.update({
            "precipitation_mm": current.get("precipitation"),
            "cloud_cover_pct": current.get("cloud_cover"),
            "wind_direction_deg": current.get("wind_direction_10m"),
            # Illustrative device metadata; not a field supplied by the weather API.
            "battery_voltage": round(3.55 + (sequence % 8) * 0.01, 2),
            "firmware_version": "2.1.0"
        })
    return {
        "event_id": str(uuid.uuid4()),
        "event_time": current.get("time") or datetime.now(timezone.utc).isoformat(),
        "device_id": f"weather-node-{location['name'].lower()}-01",
        "schema_version": version,
        "location": location,
        "telemetry": telemetry,
        "source": "open-meteo",
        "source_timezone": response.get("timezone", "UTC")
    }

def main():
    producer = Producer({"bootstrap.servers": settings.kafka, "client.id": "streamflow-producer",
                         "enable.idempotence": True, "acks": "all"})
    sequence = 0
    log.info("Polling live Open-Meteo data every %s seconds", settings.poll_seconds)
    while True:
        for location in LOCATIONS:
            try:
                event = build_event(location, fetch(location), sequence)
                producer.produce(settings.topic, key=event["device_id"],
                                 value=json.dumps(event).encode("utf-8"))
                producer.poll(0)
                log.info("Published %s v%s temp=%s C", location["name"], event["schema_version"],
                         event["telemetry"].get("temperature_c"))
                sequence += 1
            except requests.RequestException:
                log.exception("API request failed for %s; next cycle will retry", location["name"])
            except Exception:
                log.exception("Could not publish event for %s", location["name"])
        producer.flush(10)
        time.sleep(settings.poll_seconds)

if __name__ == "__main__":
    main()
