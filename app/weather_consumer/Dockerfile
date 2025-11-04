FROM python:3.8-slim
WORKDIR /app/weather_consumer
COPY consumer.py .
# Install dependencies
RUN pip install kafka-python cassandra-driver requests
# Set environment variables for Kafka and Cassandra
ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ENV CASSANDRA_HOST=cassandra_dc1_seed
CMD ["python", "consumer.py"]
