from kafka import KafkaProducer
import json
from datetime import datetime, timedelta
import time
import random

producer = KafkaProducer(
    bootstrap_servers='kafka:9092',  # use Kafka container service name here
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = 'taxi_data'

# Send sample messages
for i in range(20):
    msg = {
        "ride_id": f"r{i+1}",
        "pickup_datetime": (datetime.utcnow() - timedelta(seconds=random.randint(0, 90))).isoformat(),
        "pickup_latitude": round(random.uniform(40.70, 40.75), 4),
        "pickup_longitude": round(random.uniform(-74.02, -73.95), 4),
        "passenger_count": random.randint(1, 4),
        "payment_type": random.choice(["card", "cash"])
    }
    print(f"Producing: {msg}")
    producer.send(topic, msg)
    time.sleep(0.5)  # simulate stream delay

producer.flush()
print("✅ Done sending messages")