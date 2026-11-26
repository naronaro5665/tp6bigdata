import json
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

base = datetime.now(timezone.utc).replace(microsecond=0)

events = [
    ("S101", "Computer Science", 0),
    ("S204", "Mathematics", 20),
    ("S305", "Physics", 40),
    ("S411", "Computer Science", 25),
    ("S512", "Mathematics", -10),
]

try:
    for i, (student, department, offset) in enumerate(events, 1):
        event_time = base + timedelta(seconds=offset)

        event = {
            "eventId": 3000 + i,
            "studentId": student,
            "eventType": "check-in",
            "department": department,
            "eventTime": event_time.isoformat()
        }

        producer.send(TOPIC, value=event)
        print("Sent:", event)

        time.sleep(2)

    producer.flush()

finally:
    producer.close()

print("Late-event experiment completed.")
