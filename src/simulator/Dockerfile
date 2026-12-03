FROM python:3.12-slim
WORKDIR /app
COPY src/simulator/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src/simulator/simulator.py /app/simulator.py
COPY config /app/config
ENTRYPOINT ["python", "/app/simulator.py"]
