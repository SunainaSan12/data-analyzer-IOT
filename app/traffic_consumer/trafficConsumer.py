import os
import time
import json
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from datetime import datetime
print("help")
# Fetch Kafka and Cassandra addresses from environment variables with defaults
kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
cassandra_host = os.getenv("CASSANDRA_HOST", "localhost")

# Function to initialize Kafka consumer with retry and detailed logging
def initialize_kafka_consumer():
    while True:
        try:
            print("Attempting to connect to Kafka...")
            consumer = KafkaConsumer(
                'tfl_tube_status',
                bootstrap_servers=[kafka_server],
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            print("Connected to Kafka successfully.")
            return consumer
        except Exception as e:
            print(f"Failed to connect to Kafka, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Function to initialize Cassandra session with retry and detailed logging
def initialize_cassandra_session():
    while True:
        try:
            print("Attempting to connect to Cassandra...")
            cluster = Cluster([cassandra_host])
            session = cluster.connect('tfl_traffic_data')
            print("Connected to Cassandra successfully.")
            return session
        except Exception as e:
            print(f"Failed to connect to Cassandra, retrying in 5 seconds. Error: {e}")
            time.sleep(5)

# Initialize Kafka consumer and Cassandra session with retry logic
consumer = initialize_kafka_consumer()
session = initialize_cassandra_session()

# Prepare the insert query for efficiency
insert_query = session.prepare("""
    INSERT INTO tube_status (line_id, line_name, timestamp, status)
    VALUES (?, ?, ?, ?)
""")

# Function to process each message and insert into Cassandra
def consume_and_store():
    print("Consumer is running and waiting for messages...")
    for message in consumer:
        data = message.value
        try:
            # Parse data fields from Kafka message
            line_id = data["line_id"]
            line_name = data["line_name"]
            timestamp = datetime.fromisoformat(data["timestamp"])
            status = data["status"]

            # Insert data into Cassandra
            session.execute(insert_query, (line_id, line_name, timestamp, status))
            print(f"Inserted data for line {line_name} at {timestamp}")

        except Exception as e:
            print(f"Error inserting data: {e}")

# Run the consumer
consume_and_store()
