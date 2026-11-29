FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.5.0
COPY . /app
ENV PYTHONUNBUFFERED=1

CMD ["python", "producer.py"]
