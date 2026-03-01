import json
import time
import random
from kafka import KafkaProducer, KafkaConsumer
from datetime import datetime

KAFKA_BROKER = "kafka:9092"
TOPIC_NAME = "taxi_booking"

# -----------------------
# Fake data generator
# -----------------------
def generate_taxi_booking():
    return {
        "booking_id": random.randint(1000, 9999),
        "pickup_location": random.choice(["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]),
        "dropoff_location": random.choice(["JFK Airport", "Times Square", "Central Park", "Wall Street"]),
        "passenger_count": random.randint(1, 4),
        "fare_amount": round(random.uniform(5.0, 50.0), 2),
        "timestamp": datetime.utcnow().isoformat()
    }

# -----------------------
# Kafka Producer
# -----------------------
def produce_data():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    for _ in range(5):  # produce 5 messages for testing
        data = generate_taxi_booking()
        producer.send(TOPIC_NAME, value=data)
        print(f"🚕 Produced: {data}")
        time.sleep(1)

    producer.flush()
    producer.close()
    print("✅ Producer finished.")

# -----------------------
# Kafka Consumer
# -----------------------
def consume_data():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id="taxi_consumer_group",
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    print("📡 Consumer started...")
    for message in consumer:
        print(f"📥 Consumed: {message.value}")

# -----------------------
# Main execution
# -----------------------
if __name__ == "__main__":
    produce_data()
    consume_data()
