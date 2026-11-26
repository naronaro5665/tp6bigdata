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
    (401, "W1",  "Computer Science",   5, "normal event"),
    (402, "W2",  "Mathematics",      605, "event 10 min later: moves event time forward"),
    (403, "W2b", "Computer Science", 615, "another recent event: watermark advances again"),
    (404, "W3",  "Physics",          510, "LATE event: 105 s older than W2b"),
]

for eid, student, dept, secs, note in events:
    e = {"eventId": eid, "studentId": student, "eventType": "check-in",
         "department": dept, "eventTime": (T0 + timedelta(seconds=secs)).isoformat()}
    producer.send("campus-events", value=e)
    producer.flush()
    print("Sent:", note, e)
    time.sleep(8)

producer.close()
