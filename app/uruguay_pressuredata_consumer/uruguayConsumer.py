import os
import time
import json
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from datetime import datetime

# Kafka and Cassandra configurations
KAFKA_TOPIC = "weather_data"
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOST", "localhost").split(",")
KEYSPACE = "uruguay_weather"

# Kafka consumer connection with retry
def initialize_kafka_consumer():
    while True:
        try:
            print("Attempting to connect to Kafka...")
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_SERVER],
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                auto_offset_reset='earliest',
                enable_auto_commit=True
            )
            print("Connected to Kafka successfully.")
            return consumer
        except Exception as e:
            print(f"Failed to connect to Kafka, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Retry logic for initializing Cassandra connection
def initialize_cassandra_session():
    while True:
        try:
            print("Attempting to connect to Cassandra...")
            cluster = Cluster(CASSANDRA_HOSTS)
            session = cluster.connect()
            session.set_keyspace(KEYSPACE)
            print("Connected to Cassandra successfully.")
            return session
        except Exception as e:
            print(f"Failed to connect to Cassandra, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Insert data into Cassandra table
def insert_data(session, data):
    try:
        query = """
        INSERT INTO uruguay_weather_data (
            entry_id, sensor_id, timestamp, temperature, humidity, pressure,
            gas, wind_speed, precipitation, wind_direction, uv_index
        )
        VALUES (
            %(entry_id)s, %(sensor_id)s, %(timestamp)s, %(temperature)s,
            %(humidity)s, %(pressure)s, %(gas)s, %(wind_speed)s,
            %(precipitation)s, %(wind_direction)s, %(uv_index)s
        ) IF NOT EXISTS;
        """
        session.execute(SimpleStatement(query), data)
        print(f"Inserted data: {data}")
    except Exception as e:
        print(f"Error inserting data: {e}")

# Validate and format data before insertion
def format_and_validate_data(raw_data):
    try:
        data = {
            "entry_id": int(raw_data.get("entry_id")),  # Ensure it's an integer
            "sensor_id": raw_data.get("sensor_id"),
            "timestamp": raw_data.get("timestamp"),
            "temperature": float(raw_data.get("temperature")) if raw_data.get("temperature") else None,
            "humidity": float(raw_data.get("humidity")) if raw_data.get("humidity") else None,
            "pressure": float(raw_data.get("pressure")) if raw_data.get("pressure") else None,
            "gas": float(raw_data.get("gas")) if raw_data.get("gas") else None,
            "wind_speed": float(raw_data.get("wind_speed")) if raw_data.get("wind_speed") else None,
            "precipitation": float(raw_data.get("precipitation")) if raw_data.get("precipitation") else None,
            "wind_direction": float(raw_data.get("wind_direction")) if raw_data.get("wind_direction") else None,
            "uv_index": float(raw_data.get("uv_index")) if raw_data.get("uv_index") else None,
        }

        # Validate temperature range (example)
        if data["temperature"] is not None and not (-50 <= data["temperature"] <= 60):
            print(f"Invalid temperature value: {data['temperature']}. Skipping this record.")
            return None

        return data
    except ValueError as e:
        print(f"Data conversion error: {e}. Skipping this record.")
        return None
    except Exception as e:
        print(f"Unexpected error during data formatting: {e}. Skipping this record.")
        return None

# Main function to consume and store data
def consume_and_store():
    consumer = initialize_kafka_consumer()
    session = initialize_cassandra_session()

    try:
        print("Consumer is running and waiting for messages...")
        for message in consumer:
            raw_data = message.value
            data = format_and_validate_data(raw_data)
            if data:
                insert_data(session, data)
            else:
                print("Skipped invalid data.")
    except KeyboardInterrupt:
        print("Consumer stopping...")
    except Exception as e:
        print(f"Unexpected error in consumer loop: {e}")
    finally:
        consumer.close()
        session.shutdown()
        print("Consumer and session closed.")

if __name__ == "__main__":
    consume_and_store()
