import time
import json
import requests
from kafka import KafkaProducer
from datetime import datetime
import os

# Set the Kafka broker address from environment or default to 'kafka:9092'
kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Retry logic for establishing Kafka connection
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

# List of locations with sensor IDs and coordinates
locations = [
    {"sensor_id": "Berlin_Weather_Sensor", "latitude": 52.52, "longitude": 13.405},
    {"sensor_id": "New_York_Weather_Sensor", "latitude": 40.7128, "longitude": -74.0060},
    {"sensor_id": "Tokyo_Weather_Sensor", "latitude": 35.6895, "longitude": 139.6917}
]

def fetch_weather_data(latitude, longitude, sensor_id):
    """Fetches current weather data from Open-Meteo API for a specific location."""
    url = f"https://api.open-meteo.com/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true"
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        
        # Parsing and formatting the relevant data
        weather_data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.utcnow().isoformat(),
            "temperature": data["current_weather"]["temperature"],
            "wind_speed": data["current_weather"]["windspeed"],
            "precipitation": data["current_weather"].get("precipitation", 0)
        }
        return weather_data
    except requests.exceptions.RequestException as e:
        print(f"Network error fetching data for {sensor_id}: {e}")
    except KeyError as e:
        print(f"Data parsing error for {sensor_id}: Missing key {e}")
    return None

def send_weather_data():
    """Fetches and sends weather data for each location to Kafka every hour."""
    try:
        while True:
            for location in locations:
                weather_data = fetch_weather_data(location["latitude"], location["longitude"], location["sensor_id"])
                if weather_data:
                    producer.send('weather_data', value=weather_data)
                    print(f"Sent to Kafka: {weather_data}")
                else:
                    print(f"Failed to retrieve data for {location['sensor_id']}")
            time.sleep(3600)
    except KeyboardInterrupt:
        print("Stopping producer.")
    finally:
        producer.close()

# Start the weather data fetching and sending process
send_weather_data()
