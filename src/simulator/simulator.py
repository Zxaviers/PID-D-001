#!/usr/bin/env python3
"""Simulator CNC untuk PID-D-001 (Topik 2A: lini produksi CNC).

Menghasilkan pesan JSON untuk 25 perangkat: 10 sensor getaran (CNC-xx-VIB), 10 sensor
spindle (CNC-xx-SPN) dan 5 penghitung produksi (PRD-01..05, masing-masing mencakup 2 mesin).
Data kotor disisipkan secara terkontrol dan setiap penyisipan dicatat di log kebenaran
(truth_log.jsonl), sehingga angka "disisipkan vs tertangkap" bisa dihitung pasti.

Mode:
  backfill : membangkitkan data historis (waktu simulasi, secepat mungkin).
  live     : membangkitkan data real-time (1 pesan per detik per perangkat).

Sink:
  file  : JSONL (tanpa Docker, MQTT, atau Kafka), untuk dipakai anggota tim tanpa Mac mini.
  mqtt  : publish ke topik factory/cnc/{machine_id}/{device_type}.
  mongo : tulis langsung ke MongoDB (koleksi raw), dipakai untuk backfill 7 hari.

Contoh:
  python simulator.py backfill --sink file --out data/out
  python simulator.py live --sink mqtt --t0 2026-11-26T09:00:00Z
"""
import argparse
import heapq
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

import yaml

VIB_CRITICAL = 7.1
STATUS_VARIANTS = ["run", "Running", "RUN ", "idle", "Idle", "IDLE ", "down", "Down", "stopped"]


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def load_config(path):
    with open(path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    dirty = cfg.setdefault("dirty", {})
    for key in ("out_of_range", "bad_status", "duplicate", "late"):
        v = os.getenv("DIRTY_" + key.upper(), "").strip()
        if v:
            dirty[key] = float(v)
    if os.getenv("SIM_SEED", "").strip():
        cfg["seed"] = int(os.environ["SIM_SEED"])
    return cfg


class Machine:
    """Model satu mesin CNC: tren getaran, status, suhu, beban, dan penghitung produksi."""

    def __init__(self, idx, mcfg, history_h, rng):
        self.id = "CNC-%02d" % idx
        self.cfg = mcfg or {}
        self.profile = self.cfg.get("profile", "healthy")
        self.rng = rng
        self.history_h = history_h
        self.parts = rng.randint(1000, 5000)
        self.status = "RUN"
        self.next_change_h = -1e9
        self.spike_rate = float(self.cfg.get("spike_rate", 0.0))
        start = float(self.cfg.get("start_vib", 1.5))
        crit = float(self.cfg.get("critical_vib", VIB_CRITICAL))
        self.start_vib, self.crit_vib = start, crit
        if self.profile == "degrade_alive":
            self.slope = (crit - start) / (history_h + float(self.cfg.get("rul_hours_at_end", 40)))
        elif self.profile == "degrade_fail":
            self.slope = (crit - start) / float(self.cfg.get("fail_at_hour", 132))
        else:
            self.slope = 0.0

    def vib_mean(self, t_h):
        if self.profile in ("degrade_alive", "degrade_fail"):
            return min(self.start_vib + self.slope * max(t_h, 0.0), 12.0)
        return 1.8

    def degradation(self, t_h):
        return max(0.0, min(1.0, (self.vib_mean(t_h) - 1.8) / (self.crit_vib - 1.8)))

    def status_at(self, t_h):
        if self.profile == "degrade_fail" and t_h >= float(self.cfg.get("fail_at_hour", 132)):
            return "DOWN"
        if t_h >= self.next_change_h:
            if self.status == "RUN" and self.rng.random() < 0.2:
                self.status = "IDLE"
                self.next_change_h = t_h + self.rng.uniform(0.15, 0.6)
            else:
                self.status = "RUN"
                self.next_change_h = t_h + self.rng.uniform(1.0, 4.0)
        return self.status

    def read(self, t_h, interval_s):
        """Kembalikan (data getaran, data spindle, data produksi) untuk satu tick."""
        r = self.rng
        status = self.status_at(t_h)
        d = self.degradation(t_h)
        if status == "RUN":
            vib = self.vib_mean(t_h) + r.gauss(0, 0.15 + 0.1 * d)
            rpm = r.gauss(10000, 300)
            load = r.gauss(60, 6) + 10 * d
            temp = 55 + 0.15 * (load - 60) + 12 * d + r.gauss(0, 1.0)
            expected = interval_s / 40.0
            n = int(expected) + (1 if r.random() < expected - int(expected) else 0)
            self.parts += n
        elif status == "IDLE":
            vib = 0.4 + r.gauss(0, 0.05)
            rpm, load, temp = 0.0, 5 + r.gauss(0, 1), 38 + r.gauss(0, 0.8)
        else:
            vib = 0.2 + r.gauss(0, 0.03)
            rpm, load, temp = 0.0, 0.0, 30 + r.gauss(0, 0.5)
        vib = max(vib, 0.05)
        peak = max(vib * 0.35 + r.gauss(0, 0.05), 0.0)
        vdata = {"vibration_rms_mms": round(vib, 3), "peak_g": round(peak, 3)}
        sdata = {
            "spindle_temp_c": round(temp, 2),
            "rpm": int(max(0, min(rpm, 12000))),
            "load_pct": round(max(0.0, min(load, 100.0)), 1),
        }
        pdata = {"parts_count": self.parts, "status": status}
        return vdata, sdata, pdata


class Simulator:
    def __init__(self, cfg, history_h, truth_cb):
        self.cfg = cfg
        self.rng = random.Random(int(cfg.get("seed", 42)))
        self.dirty = cfg["dirty"]
        self.truth_cb = truth_cb
        n = int(cfg.get("num_machines", 10))
        mcfgs = cfg.get("machines", {})
        self.machines = [Machine(i, mcfgs.get("CNC-%02d" % i), history_h, self.rng) for i in range(1, n + 1)]
        self.seq = {}
        self.emitted = 0

    def _next_seq(self, device_id):
        self.seq[device_id] = self.seq.get(device_id, 0) + 1
        return self.seq[device_id]

    def _finish(self, msg, ts, out, device_kind, machine):
        """Terapkan data kotor ke satu pesan dasar lalu masukkan ke antrean keluaran."""
        r, dirty = self.rng, self.dirty
        dev, seq, mid = msg["device_id"], msg["seq"], msg["machine_id"]
        deliver = ts.timestamp()

        def log(kind, detail):
            self.truth_cb({"device_id": dev, "seq": seq, "machine_id": mid,
                           "timestamp": msg["timestamp"], "dirty_type": kind, "detail": detail})

        if device_kind in ("vibration", "spindle"):
            p = float(dirty.get("out_of_range", 0))
            if device_kind == "vibration":
                p += machine.spike_rate
            if r.random() < p:
                data = msg["data"]
                if device_kind == "vibration":
                    data["vibration_rms_mms"] = r.choice([500.0, 350.0, 800.0, 99.9])
                    log("out_of_range", {"field": "vibration_rms_mms", "value": data["vibration_rms_mms"]})
                else:
                    field, val = r.choice([("spindle_temp_c", 400.0), ("spindle_temp_c", -50.0), ("rpm", 99999)])
                    data[field] = val
                    log("out_of_range", {"field": field, "value": val})
        elif r.random() < float(dirty.get("bad_status", 0)):
            orig = msg["data"]["status"]
            msg["data"]["status"] = r.choice(STATUS_VARIANTS)
            log("bad_status", {"original": orig, "value": msg["data"]["status"]})

        if r.random() < float(dirty.get("late", 0)):
            if r.random() < float(dirty.get("late_long_share", 0.1)):
                delay = float(dirty.get("late_long_s", 400)) + r.uniform(0, 120)
            else:
                delay = r.uniform(float(dirty.get("late_min_s", 5)), float(dirty.get("late_max_s", 90)))
            deliver += delay
            log("late", {"delay_s": round(delay, 1)})

        out.append((deliver, msg))
        self.emitted += 1
        if r.random() < float(dirty.get("duplicate", 0)):
            dup = json.loads(json.dumps(msg))
            out.append((deliver + r.uniform(0, 2), dup))
            self.emitted += 1
            log("duplicate", {})

    def tick(self, ts, t0, interval_s):
        """Bangkitkan semua pesan untuk satu waktu simulasi. Hasil: daftar (waktu_kirim, pesan)."""
        t_h = (ts - t0).total_seconds() / 3600.0
        stamp = iso(ts)
        out = []
        prd_msgs = {}
        for m in self.machines:
            vdata, sdata, pdata = m.read(t_h, interval_s)
            for kind, suffix, data in (("vibration", "VIB", vdata), ("spindle", "SPN", sdata)):
                dev = "%s-%s" % (m.id, suffix)
                msg = {"device_id": dev, "device_type": kind, "machine_id": m.id,
                       "timestamp": stamp, "seq": self._next_seq(dev), "data": data}
                self._finish(msg, ts, out, kind, m)
            k = (int(m.id.split("-")[1]) + 1) // 2
            prd_msgs.setdefault("PRD-%02d" % k, []).append((m, pdata))
        for dev in sorted(prd_msgs):
            for m, pdata in prd_msgs[dev]:
                msg = {"device_id": dev, "device_type": "production_counter", "machine_id": m.id,
                       "timestamp": stamp, "seq": self._next_seq(dev), "data": pdata}
                self._finish(msg, ts, out, "production_counter", m)
        return out


class FileSink:
    def __init__(self, path):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.f = open(path, "w", encoding="utf-8", newline="\n")

    def write(self, msg):
        self.f.write(json.dumps(msg, separators=(",", ":")) + "\n")

    def close(self):
        self.f.close()


class MqttSink:
    def __init__(self):
        import paho.mqtt.client as mqtt
        self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.c.connect(os.getenv("MQTT_HOST", "localhost"), int(os.getenv("MQTT_PORT", "1883")), 60)
        self.c.loop_start()

    def write(self, msg):
        topic = "factory/cnc/%s/%s" % (msg["machine_id"], msg["device_type"])
        self.c.publish(topic, json.dumps(msg, separators=(",", ":")), qos=1)

    def close(self):
        self.c.loop_stop()
        self.c.disconnect()


class MongoSink:
    def __init__(self):
        from pymongo import MongoClient
        cli = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"))
        self.col = cli[os.getenv("MONGO_DB", "pid")][os.getenv("MONGO_COLLECTION", "raw")]
        self.buf = []

    def write(self, msg):
        self.buf.append(dict(msg))
        if len(self.buf) >= 5000:
            self.flush()

    def flush(self):
        if self.buf:
            self.col.insert_many(self.buf, ordered=False)
            self.buf = []

    def close(self):
        self.flush()


def make_sink(name, out_dir):
    if name == "file":
        return FileSink(os.path.join(out_dir, "messages.jsonl"))
    if name == "mqtt":
        return MqttSink()
    if name == "mongo":
        return MongoSink()
    raise SystemExit("sink tidak dikenal: " + name)


def drain(heap, upto, sink):
    while heap and heap[0][0] <= upto:
        sink.write(heapq.heappop(heap)[2])


def run_backfill(sim, sink, start, end, t0, interval):
    heap, counter, ts = [], 0, start
    while ts <= end:
        for deliver, msg in sim.tick(ts, t0, interval):
            heapq.heappush(heap, (deliver, counter, msg))
            counter += 1
        drain(heap, ts.timestamp(), sink)
        ts += timedelta(seconds=interval)
    drain(heap, float("inf"), sink)


def save_state(path, t0_s, seq):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"t0": t0_s, "seq": seq}, f)
    os.replace(tmp, path)


def run_live(sim, sink, t0, interval, state_path=None, t0_s=None):
    heap, counter = [], 0
    next_t = math.ceil(time.time())
    last_save = 0.0
    print("live dimulai, Ctrl+C untuk berhenti", flush=True)
    while True:
        now = time.time()
        if state_path and now - last_save >= 5:
            save_state(state_path, t0_s, sim.seq)
            last_save = now
        if now >= next_t:
            ts = datetime.fromtimestamp(next_t, timezone.utc)
            for deliver, msg in sim.tick(ts, t0, interval):
                heapq.heappush(heap, (deliver, counter, msg))
                counter += 1
            next_t += interval
        drain(heap, time.time(), sink)
        time.sleep(0.02)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["backfill", "live"])
    ap.add_argument("--config", default="config/scenario.yaml")
    ap.add_argument("--sink", choices=["file", "mqtt", "mongo"], default="file")
    ap.add_argument("--out", default="data/out", help="folder keluaran (sink file) dan log kebenaran")
    ap.add_argument("--end", help="akhir data backfill, ISO UTC berakhiran Z (bawaan: sekarang)")
    ap.add_argument("--window-hours", type=float, help="ambil hanya N jam terakhir dari skenario")
    ap.add_argument("--interval", type=float, help="detik antar pesan (bawaan dari config)")
    ap.add_argument("--t0", help="awal tren degradasi (mode live), ISO UTC berakhiran Z")
    ap.add_argument("--skip-if-exists", action="store_true",
                    help="backfill ke MongoDB dilewati bila koleksi raw sudah berisi data (aman dijalankan berulang)")
    args = ap.parse_args()

    if args.mode == "backfill" and args.sink == "mongo" and args.skip_if_exists:
        from pymongo import MongoClient
        cli = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"))
        col = cli[os.getenv("MONGO_DB", "pid")][os.getenv("MONGO_COLLECTION", "raw")]
        if col.find_one({}) is not None:
            print("koleksi raw sudah berisi data, backfill dilewati", flush=True)
            return

    cfg = load_config(args.config)
    days = float(cfg.get("history_days", 7))
    history_h = days * 24
    os.makedirs(args.out, exist_ok=True)

    # Log kebenaran live dipisah dari backfill supaya tidak saling menimpa.
    truth_name = "truth_log.jsonl" if args.mode == "backfill" else "truth_log_live.jsonl"
    truth = open(os.path.join(args.out, truth_name), "w", encoding="utf-8", newline="\n")
    counts = {}

    def truth_cb(rec):
        counts[rec["dirty_type"]] = counts.get(rec["dirty_type"], 0) + 1
        truth.write(json.dumps(rec, separators=(",", ":")) + "\n")
        if args.mode == "live":
            truth.flush()

    sim = Simulator(cfg, history_h, truth_cb)
    sink = make_sink(args.sink, args.out)
    try:
        if args.mode == "backfill":
            interval = args.interval or float(cfg.get("backfill_interval_s", 30))
            if args.end:
                end = parse_iso(args.end)
            else:
                end = datetime.fromtimestamp(math.floor(time.time() / interval) * interval, timezone.utc)
            t0 = end - timedelta(hours=history_h)
            start = end - timedelta(hours=args.window_hours or history_h)
            run_backfill(sim, sink, start, end, t0, interval)
            meta = {"mode": "backfill", "t0": iso(t0), "start": iso(start), "end": iso(end),
                    "interval_s": interval, "seed": cfg.get("seed"), "messages": sim.emitted,
                    "dirty_inserted": counts, "seq_end": sim.seq}
            with open(os.path.join(args.out, "meta.json"), "w", encoding="utf-8", newline="\n") as f:
                json.dump(meta, f, indent=2)
            print(json.dumps(meta, indent=2))
        else:
            interval = args.interval or float(cfg.get("live_interval_s", 1))
            t0_s = args.t0 or os.getenv("SIM_T0", "").strip()
            meta_path = os.path.join(args.out, "meta.json")
            meta = None
            if os.path.exists(meta_path):
                with open(meta_path, encoding="utf-8") as f:
                    meta = json.load(f)
            if not t0_s and meta and meta.get("mode") == "backfill":
                # Lanjutkan dari backfill: tren degradasi menyambung dan seq tidak bertabrakan.
                t0_s = meta["t0"]
                sim.seq = dict(meta.get("seq_end", {}))
                print("live melanjutkan backfill: t0=%s" % t0_s, flush=True)
            state_path = os.path.join(args.out, "live_state.json")
            if t0_s and os.path.exists(state_path):
                # Restart live: lanjutkan nomor seq terakhir agar (device_id, seq) tidak terpakai dua kali.
                with open(state_path, encoding="utf-8") as f:
                    state = json.load(f)
                if state.get("t0") == t0_s:
                    sim.seq = {k: v + 200 for k, v in state["seq"].items()}  # margin: state ditulis tiap 5 detik
                    print("live dilanjutkan dari live_state.json", flush=True)
            t0 = parse_iso(t0_s) if t0_s else datetime.now(timezone.utc) - timedelta(hours=history_h)
            run_live(sim, sink, t0, interval, state_path if t0_s else None, t0_s)
    except KeyboardInterrupt:
        print("berhenti", counts, file=sys.stderr)
    finally:
        sink.close()
        truth.close()


if __name__ == "__main__":
    main()
