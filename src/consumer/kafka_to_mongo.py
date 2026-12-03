#!/usr/bin/env python3
"""Consumer Kafka -> MongoDB (data mentah) untuk PID-D-001.

Membaca topik cnc.raw dan menyimpan setiap pesan apa adanya ke koleksi raw di MongoDB. Payload yang bukan
JSON valid tidak dibuang: disimpan sebagai {"_raw": "...", "_parse_error": true} supaya tetap bisa dihitung.
Offset Kafka di-commit setelah batch berhasil masuk ke MongoDB (at-least-once). Duplikat akibat pengiriman ulang
ditangani oleh pemeriksaan data quality di ETL, bukan di sini.

Dokumen live diberi _source="stream" dan _ingested_at. Dokumen backfill (ditulis simulator) tidak punya _source.
"""
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException
from pymongo import MongoClient

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "cnc.raw")
GROUP = os.getenv("CONSUMER_GROUP", "mongo-raw")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "pid")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "raw")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
FLUSH_SECONDS = float(os.getenv("FLUSH_SECONDS", "1.0"))

running = {"on": True}


def stop(*_):
    running["on"] = False


def to_doc(value):
    text = value.decode("utf-8", errors="replace")
    try:
        doc = json.loads(text)
        if not isinstance(doc, dict):
            raise ValueError("bukan objek JSON")
    except Exception:
        doc = {"_raw": text, "_parse_error": True}
    doc["_source"] = "stream"
    doc["_ingested_at"] = datetime.now(timezone.utc)
    return doc


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    col = MongoClient(MONGO_URI)[MONGO_DB][MONGO_COLLECTION]
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    print("consumer jalan: %s %s -> %s.%s" % (BOOTSTRAP, TOPIC, MONGO_DB, MONGO_COLLECTION), flush=True)

    batch, total, last_flush, last_stat = [], 0, time.time(), time.time()

    def flush():
        nonlocal batch, total, last_flush
        if batch:
            col.insert_many(batch, ordered=False)
            consumer.commit(asynchronous=False)
            total += len(batch)
            batch = []
        last_flush = time.time()

    try:
        while running["on"]:
            msg = consumer.poll(0.2)
            if msg is not None:
                if msg.error():
                    # topik belum ada atau broker belum siap: tunggu, jangan mati
                    print("kafka: %s" % msg.error(), file=sys.stderr, flush=True)
                    time.sleep(1)
                else:
                    batch.append(to_doc(msg.value()))
            if len(batch) >= BATCH_SIZE or (batch and time.time() - last_flush >= FLUSH_SECONDS):
                flush()
            if time.time() - last_stat >= 10:
                print("stat total_ke_mongo=%d" % total, flush=True)
                last_stat = time.time()
    except KafkaException as e:
        print("fatal: %s" % e, file=sys.stderr, flush=True)
        raise
    finally:
        flush()
        consumer.close()
        print("berhenti total_ke_mongo=%d" % total, flush=True)


if __name__ == "__main__":
    main()
