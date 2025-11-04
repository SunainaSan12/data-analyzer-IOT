FROM python:3.8-slim
WORKDIR /app/traffic_producer
COPY trafficProducer.py .
# Install dependencies
RUN pip install kafka-python cassandra-driver requests
CMD ["python", "trafficProducer.py"]
