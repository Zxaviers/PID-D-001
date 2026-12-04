"""Jalankan: python src/etl/run_sample.py   (dari akar repo). Mencetak ringkasan data quality, HI per hari, dan RUL."""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from etl import dq, features, health  # noqa: E402

SAMPLE = os.path.join(os.path.dirname(__file__), "..", "..", "data", "sample")
pd.set_option("display.width", 160)


def run(name):
    path = os.path.join(SAMPLE, name + ".jsonl")
    df = dq.flag_dirty(dq.load_messages(path))
    print("\n=== %s: %d pesan ===" % (name, len(df)))
    print(dq.dq_report(df, os.path.join(SAMPLE, name + "_truth_log.jsonl")).to_string(index=False))
    return dq.clean(df)


clean_week = run("week_900s")
run("last3h_30s")

hourly = health.health_index(features.hourly(clean_week))
hourly["hari"] = hourly["ts_hour"].dt.date
print("\n=== HI rata-rata per hari ===")
print(hourly[hourly["machine_id"].isin(["CNC-01", "CNC-02", "CNC-03"])]
      .pivot_table(index="hari", columns="machine_id", values="health_index", aggfunc="mean").round(1).to_string())
down = hourly[hourly["machine_id"] == "CNC-01"].groupby("hari")["down_minutes"].sum().round(0)
print("\nMenit DOWN CNC-01 per hari:", down.to_dict())

print("\n=== RUL terkini ===")
r = health.rul(hourly)
print(r[r["machine_id"].isin(["CNC-01", "CNC-02", "CNC-03"])].to_string(index=False))
