import json, time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

T0 = datetime.now(timezone.utc).replace(second=0, microsecond=0)

events = [
    (201, "W1", "Computer Science",   5, "normal event"),
    (202, "W2", "Mathematics",      605, "event 10 min later: moves event time forward"),
    (203, "W3", "Physics",          510, "LATE event: 95 s older than W2"),
]

for eid, student, dept, secs, note in events:
    e = {"eventId": eid, "studentId": student, "eventType": "check-in",
         "department": dept, "eventTime": (T0 + timedelta(seconds=secs)).isoformat()}
    producer.send("campus-events", value=e)
    producer.flush()
    print("Sent:", note, e)
    time.sleep(8)

producer.close()
