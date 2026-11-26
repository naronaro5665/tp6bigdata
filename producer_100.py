import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"
TOTAL_EVENTS = 100
DEPARTMENTS = ["Computer Science", "Mathematics", "Physics"]

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

start_time = time.perf_counter()

try:
    for i in range(TOTAL_EVENTS):
        event = {
            "eventId": 1001 + i,
            "studentId": f"S{100 + (i % 20)}",
            "eventType": "check-in",
            "department": DEPARTMENTS[i % len(DEPARTMENTS)],
            "eventTime": datetime.now(timezone.utc).isoformat()
        }

        producer.send(TOPIC, value=event)

        if (i + 1) % 10 == 0:
            print(f"Sent {i + 1}/{TOTAL_EVENTS} events")

        time.sleep(0.05)

    producer.flush()

finally:
    producer.close()

elapsed = time.perf_counter() - start_time
rate = TOTAL_EVENTS / elapsed

print("\n========== INGESTION SUMMARY ==========")
print(f"Total events : {TOTAL_EVENTS}")
print(f"Elapsed time : {elapsed:.2f} seconds")
print(f"Ingestion rate: {rate:.2f} events/second")
