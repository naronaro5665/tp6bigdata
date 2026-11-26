import json, time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

now = datetime.now(timezone.utc)
T0 = now.replace(minute=now.minute - now.minute % 2, second=0, microsecond=0)

events = [
    (301, "B1", "Computer Science", 40),
    (302, "B2", "Mathematics",      50),
    (303, "B3", "Physics",          55),
    (304, "B4", "Computer Science", 65),
    (305, "B5", "Mathematics",      75),
    (306, "B6", "Physics",          85),
]

for eid, student, dept, secs in events:
    e = {"eventId": eid, "studentId": student, "eventType": "check-in",
         "department": dept, "eventTime": (T0 + timedelta(seconds=secs)).isoformat()}
    producer.send("campus-events", value=e)
    producer.flush()
    print("Sent:", e)
    time.sleep(1)

producer.close()
