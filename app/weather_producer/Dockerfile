FROM python:3.8-slim
WORKDIR /app/weather_producer
COPY producer.py .
# Install dependencies
RUN pip install kafka-python cassandra-driver requests
# Set the default environment variable for Kafka
ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
CMD ["python", "producer.py"]
