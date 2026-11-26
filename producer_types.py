import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"

DEPARTMENTS = [
    "Computer Science",
    "Mathematics",
    "Physics"
]

EVENT_TYPES = [
    "check-in",
    "library-entry"
]

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

try:
    for i in range(100):
        event = {
            "eventId": 2001 + i,
            "studentId": f"S{100 + (i % 20)}",
            "eventType": EVENT_TYPES[i % 2],
            "department": DEPARTMENTS[i % 3],
            "eventTime": datetime.now(timezone.utc).isoformat()
        }

        producer.send(TOPIC, value=event)

        if (i + 1) % 10 == 0:
            print(f"Sent {i + 1}/100 events")

        time.sleep(0.05)

    producer.flush()

finally:
    producer.close()

print("Finished sending 100 events.")
