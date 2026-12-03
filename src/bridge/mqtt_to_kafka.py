#!/usr/bin/env python3
"""Bridge MQTT -> Kafka untuk PID-D-001.

Berlangganan topik MQTT factory/cnc/# dan meneruskan setiap pesan ke satu topik Kafka (cnc.raw).
Payload diteruskan apa adanya (byte asli), tanpa diubah, karena data mentah harus tetap mentah dan
pembersihan dilakukan di Spark dan ETL. Kunci Kafka = device_id (diambil dari payload bila JSON valid,
jika tidak dari segmen topik MQTT), sehingga pesan satu perangkat selalu masuk partisi yang sama.

Pola dasar diadaptasi dari modul praktikum PID (iot-kafka/bridge), memakai confluent-kafka.
"""
import json
import os
import signal
import sys
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "factory/cnc/#")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "cnc.raw")

stats = {"in": 0, "delivered": 0, "failed": 0, "bad_json": 0}

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "linger.ms": 20,
    "acks": "all",
    "enable.idempotence": True,
})


def on_delivery(err, msg):
    if err is None:
        stats["delivered"] += 1
    else:
        stats["failed"] += 1
        print("gagal kirim ke Kafka: %s" % err, file=sys.stderr, flush=True)


def device_key(topic, payload):
    try:
        return str(json.loads(payload)["device_id"]).encode("utf-8")
    except Exception:
        stats["bad_json"] += 1
        return topic.encode("utf-8")  # payload rusak tetap diteruskan, kuncinya topik MQTT


def on_connect(client, userdata, flags, reason_code, properties=None):
    print("MQTT terhubung (%s), langganan %s" % (reason_code, MQTT_TOPIC), flush=True)
    client.subscribe(MQTT_TOPIC, qos=1)


def on_message(client, userdata, msg):
    stats["in"] += 1
    while True:
        try:
            producer.produce(KAFKA_TOPIC, key=device_key(msg.topic, msg.payload),
                             value=msg.payload, on_delivery=on_delivery)
            break
        except BufferError:  # antrean lokal penuh: beri waktu Kafka mengosongkan
            producer.poll(0.5)
    producer.poll(0)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pid-bridge")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)

    running = {"on": True}

    def stop(*_):
        running["on"] = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    client.loop_start()  # paho menangani reconnect ke broker sendiri
    print("bridge jalan: %s:%s %s -> %s %s" % (MQTT_HOST, MQTT_PORT, MQTT_TOPIC, KAFKA_BOOTSTRAP, KAFKA_TOPIC), flush=True)
    last = time.time()
    try:
        while running["on"]:
            time.sleep(1)
            producer.poll(0)
            if time.time() - last >= 10:
                print("stat", json.dumps(stats), flush=True)
                last = time.time()
    finally:
        client.loop_stop()
        client.disconnect()
        producer.flush(10)
        print("berhenti", json.dumps(stats), flush=True)


if __name__ == "__main__":
    main()
