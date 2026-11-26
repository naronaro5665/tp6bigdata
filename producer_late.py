import json
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"
ALGIERS = timezone(timedelta(hours=1))   # UTC+1

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

today = datetime.now(ALGIERS).replace(second=0, microsecond=0)

# (طالب, قسم, ساعة, دقيقة)
events = [
    ("S701", "Computer Science", 7, 50),   # في الوقت
    ("S702", "Mathematics",      8, 10),   # في الوقت
    ("S703", "Physics",          8, 20),   # متأخر
    ("S704", "Computer Science", 8, 45),   # متأخر
]

try:
    for i, (student, dept, h, m) in enumerate(events, 101):
        t = today.replace(hour=h, minute=m)
        event = {
            "eventId": i,
            "studentId": student,
            "eventType": "check-in",
            "department": dept,
            "eventTime": t.isoformat()
        }
        producer.send(TOPIC, value=event)
        print("Sent:", event)
        time.sleep(1)
    producer.flush()
finally:
    producer.close()
