import time
import json
import requests
from kafka import KafkaProducer
from datetime import datetime
import os


kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# kafka connection with retry logic, issue noticed when dockerized this script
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
            print(f"Failed to connect to Kafka at {kafka_server}, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Initialize the Kafka producer with retry
producer = initialize_kafka_producer()

# Thingspeak API
url = "https://thingspeak.mathworks.com/channels/1293177/feeds.json"

# tracking the last processed entry_id to stop redundent data entering
last_processed_entry_id = None

def fetch_weather_data():
    """Fetches weather data from the Thingspeak API."""
    global last_processed_entry_id
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()

        # Extract and format each feed entry
        feeds = data.get("feeds", [])
        formatted_data = []

        for feed in feeds:
            entry_id = feed.get("entry_id")

            # Skip already processed data
            if last_processed_entry_id and entry_id <= last_processed_entry_id:
                continue

            formatted_feed = {
                "entry_id": entry_id,  
                "sensor_id": data["channel"]["name"],
                "timestamp": feed["created_at"],
                "temperature": feed.get("field1"),
                "humidity": feed.get("field2"),
                "pressure": feed.get("field3"),
                "gas": feed.get("field4"),
                "wind_speed": feed.get("field5"),
                "precipitation": feed.get("field6"),
                "wind_direction": feed.get("field7"),
                "uv_index": feed.get("field8")
            }
            formatted_data.append(formatted_feed)

        # Update last processed entry_id
        if feeds:
            last_processed_entry_id = feeds[-1].get("entry_id", last_processed_entry_id)

        return formatted_data
    except requests.exceptions.RequestException as e:
        print(f"Network error fetching data: {e}")
    except KeyError as e:
        print(f"Data parsing error: Missing key {e}")
    return None

def send_weather_data():
    """Fetches and sends weather data to Kafka every 60 seconds."""
    try:
        while True:
            weather_data = fetch_weather_data()
            if weather_data:
                for feed in weather_data:
                    producer.send('weather_data', value=feed)
                    print(f"Sent to Kafka: {feed}")
            else:
                print("No new data to send.")
            time.sleep(60)  # hit API every 60 seconds
    except KeyboardInterrupt:
        print("Stopping producer.")
    finally:
        producer.close()


send_weather_data()
