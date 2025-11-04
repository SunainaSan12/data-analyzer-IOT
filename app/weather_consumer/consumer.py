from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
import json
from datetime import datetime
import os
import time

# Get Kafka server address from environment variable or use a default value
kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Initialize Cassandra session
cassandra_host = os.getenv("CASSANDRA_HOST", "cassandra_dc1_seed")  # Cassandra hostname from Docker Compose

# Retry logic for establishing connections
def initialize_kafka_consumer():
    while True:
        try:
            consumer = KafkaConsumer(
                'weather_data',
                bootstrap_servers=[kafka_server],  # Use environment variable for Kafka server
                auto_offset_reset='earliest',  # Start reading at the earliest message if offset is not committed
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            print("Connected to Kafka successfully.")
            return consumer
        except Exception as e:
            print(f"Failed to connect to Kafka at {kafka_server}, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

def initialize_cassandra_session():
    while True:
        try:
            cluster = Cluster([cassandra_host])  # Connect to Cassandra using Docker service name
            session = cluster.connect('iot_weather_data')  # Connect to the keyspace
            print("Connected to Cassandra successfully.")
            return session
        except Exception as e:
            print(f"Failed to connect to Cassandra at {cassandra_host}, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Initialize Kafka consumer and Cassandra session with retry logic
consumer = initialize_kafka_consumer()
session = initialize_cassandra_session()

# Cassandra insert query (prepared statement for efficiency)
insert_query = session.prepare("""
    INSERT INTO weather_data (sensor_id, timestamp, temperature, wind_speed, humidity)
    VALUES (?, ?, ?, ?, ?)
""")

# Function to process each message and insert into Cassandra
def consume_and_store():
    print("Consumer is running and waiting for messages...")
    for message in consumer:
        weather_data = message.value
        print("Received message:", weather_data)  # Debugging line to confirm receipt

        try:
            # Parse the data from Kafka message
            sensor_id = weather_data["sensor_id"]
            timestamp = datetime.fromisoformat(weather_data["timestamp"])
            temperature = weather_data.get("temperature")
            wind_speed = weather_data.get("wind_speed")
            humidity = weather_data.get("humidity", None)  # Optional

            # Insert data into Cassandra
            session.execute(insert_query, (sensor_id, timestamp, temperature, wind_speed, humidity))
            print(f"Inserted data for {sensor_id} at {timestamp}")

        except Exception as e:
            print(f"Error inserting data: {e}")

# Run the consumer
consume_and_store()
