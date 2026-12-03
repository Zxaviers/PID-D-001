FROM python:3.12-slim
WORKDIR /app
COPY src/consumer/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src/consumer/kafka_to_mongo.py /app/kafka_to_mongo.py
CMD ["python", "-u", "/app/kafka_to_mongo.py"]
