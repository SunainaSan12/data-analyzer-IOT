FROM python:3.8-slim
WORKDIR /app/traffic_consumer
COPY trafficConsumer.py .
# Install dependencies
RUN pip install kafka-python cassandra-driver requests
CMD ["python", "trafficConsumer.py"]
