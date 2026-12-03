FROM python:3.12-slim
WORKDIR /app
COPY src/bridge/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src/bridge/mqtt_to_kafka.py /app/mqtt_to_kafka.py
CMD ["python", "-u", "/app/mqtt_to_kafka.py"]
