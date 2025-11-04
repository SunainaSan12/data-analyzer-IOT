FROM python:3.8-slim


WORKDIR /app/uruguay_pressuredata_producer

COPY uruguayProducer.py .

RUN pip install kafka-python requests

CMD ["python", "uruguayProducer.py"]