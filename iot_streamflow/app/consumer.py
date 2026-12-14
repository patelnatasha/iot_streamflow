import json, logging, time
from confluent_kafka import Consumer, Producer, KafkaError
from .config import settings
from .db import connect, insert_batch, alert
from .schema_registry import validate_payload
from .transform import normalize

logging.basicConfig(level=settings.log_level, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("consumer")

def main():
    consumer = Consumer({
        "bootstrap.servers": settings.kafka, "group.id": settings.group,
        "auto.offset.reset": "earliest", "enable.auto.commit": False
    })
    dlq = Producer({"bootstrap.servers": settings.kafka, "enable.idempotence": True})
    consumer.subscribe([settings.topic])
    conn = connect()
    batch, pending = [], []
    last_flush = time.monotonic()
    log.info("Listening to %s", settings.topic)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka error: %s", msg.error())
                    continue
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                    valid, errors, state = validate_payload(payload)
                    if state == "unknown_version":
                        alert(conn, "WARNING", "SCHEMA_DRIFT", errors[0],
                              {"schema_version": payload.get("schema_version")})
                        log.warning("Schema drift: %s", errors[0])
                    if not valid:
                        dlq.produce(settings.dlq, key=msg.key(),
                            value=json.dumps({"errors": errors, "payload": payload}).encode())
                        dlq.poll(0)
                        alert(conn, "ERROR", "SCHEMA_VALIDATION_FAILED", "Message sent to DLQ",
                              {"errors": errors})
                    else:
                        record = normalize(payload, errors)
                        if record["quality_status"] == "warning":
                            alert(conn, "WARNING", "DATA_QUALITY", "Record has quality warnings",
                                  {"event_id": record["event_id"], "errors": record["quality_errors"]})
                        batch.append(record)
                    pending.append(msg)
                except Exception as exc:
                    log.exception("Malformed message; routing to DLQ")
                    dlq.produce(settings.dlq, key=msg.key(),
                        value=json.dumps({"error": str(exc),
                            "raw": msg.value().decode("utf-8", "replace")}).encode())
                    dlq.poll(0)
                    pending.append(msg)

            due = time.monotonic() - last_flush >= settings.flush_seconds
            if pending and (len(batch) >= settings.batch_size or due or not batch):
                try:
                    count = insert_batch(conn, batch)
                    consumer.commit(asynchronous=False)
                    log.info("Micro-batch committed (%s records)", count)
                    batch.clear()
                    pending.clear()
                    last_flush = time.monotonic()
                except Exception:
                    log.exception("Warehouse write failed; will retry without committing offsets")
                    time.sleep(2)
    except KeyboardInterrupt:
        log.info("Shutdown requested")
    finally:
        try:
            if batch:
                insert_batch(conn, batch)
                consumer.commit(asynchronous=False)
        except Exception:
            log.exception("Final batch could not be committed")
        dlq.flush(5)
        consumer.close()
        conn.close()

if __name__ == "__main__":
    main()
