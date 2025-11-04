FROM python:3.8-slim

WORKDIR /app/uruguay_pressuredata_consumer

COPY uruguayConsumer.py .

RUN pip install kafka-python cassandra-driver


CMD ["python", "uruguayConsumer.py"]