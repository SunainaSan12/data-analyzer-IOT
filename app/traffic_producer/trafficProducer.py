import time
import json
import requests
from kafka import KafkaProducer
from datetime import datetime
import os

# Set the Kafka broker address from the environment or default to 'kafka:9092'
kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Retry logic for establishing Kafka producer connection
def initialize_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=kafka_server,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Connected to Kafka successfully.")
            return producer
        except Exception as e:
            print(f"Failed to connect to Kafka, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Initialize the producer with retry logic
producer = initialize_kafka_producer()

def fetch_tfl_status():
    """Fetches tube status from TfL API."""
    url = "https://api.tfl.gov.uk/Line/Mode/tube/Status"
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()

        # Parse each line status and send it to Kafka
        for line in data:
            line_status = {
                "line_id": line["id"],
                "line_name": line["name"],
                "status": line["lineStatuses"][0]["statusSeverityDescription"],
                "timestamp": datetime.utcnow().isoformat()
            }
            producer.send('tfl_tube_status', value=line_status)
            print(f"Sent to Kafka: {line_status}")
    except requests.exceptions.RequestException as e:
        print(f"Failed to fetch TfL data: {e}")

# Run the producer every 5 minutes
try:
    while True:
        fetch_tfl_status()
        time.sleep(300)  # Fetch every 5 minutes
except KeyboardInterrupt:
    print("Stopping producer.")
finally:
    producer.close()
