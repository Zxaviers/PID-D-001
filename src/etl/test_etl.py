"""Tes: jalankan `pytest src/etl` dari akar repo."""
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from etl import dq, features, health  # noqa: E402


def msg(dev, seq, ts="2026-11-26T00:00:00Z", machine="CNC-01", **data):
    return {"device_id": dev, "device_type": "x", "machine_id": machine, "timestamp": ts, "seq": seq, "data": data}


def test_out_of_range():
    df = dq.flag_dirty(dq.load_messages([msg("A", 1, vibration_rms_mms=1.0), msg("A", 2, vibration_rms_mms=99.0),
                                         msg("B", 1, load_pct=120.0), msg("B", 2, spindle_temp_c=70.0)]))
    assert df.sort_values("arrival_idx")["is_out_of_range"].tolist() == [False, True, True, False]


def test_bad_status_and_normalisasi():
    df = dq.flag_dirty(dq.load_messages([msg("P", i + 1, status=s, parts_count=1) for i, s in
                                         enumerate(["RUN", "run", "RUN ", "Running", "Idle", "stopped", "DOWN", None,
                                                    "UNKNOWN"])]))
    assert df["is_bad_status"].tolist() == [False, True, True, True, True, True, False, False, True]
    statuses = dq.clean(df)["status"].tolist()
    assert statuses[:7] == ["RUN", "RUN", "RUN", "RUN", "IDLE", "DOWN", "DOWN"]
    assert pd.isna(statuses[7]) and statuses[8] == "UNKNOWN"


def test_duplicate():
    df = dq.flag_dirty(dq.load_messages([msg("A", 1, vibration_rms_mms=1), msg("A", 2, vibration_rms_mms=1),
                                         msg("A", 2, vibration_rms_mms=1), msg("B", 2, vibration_rms_mms=1)]))
    assert df["is_duplicate"].tolist() == [False, False, True, False]
    assert len(dq.clean(df)) == 3


def test_late():
    df = dq.flag_dirty(dq.load_messages([msg("A", 1, vibration_rms_mms=1), msg("A", 3, vibration_rms_mms=1),
                                         msg("A", 2, vibration_rms_mms=1), msg("B", 1, vibration_rms_mms=1)]))
    assert df["is_late"].tolist() == [False, False, True, False]
    assert len(dq.clean(df)) == 4  # pesan terlambat tetap dipakai


def test_duplicate_is_not_counted_as_late():
    df = dq.flag_dirty(dq.load_messages([
        msg("A", 3, vibration_rms_mms=1),
        msg("A", 5, vibration_rms_mms=1),
        msg("A", 3, vibration_rms_mms=1),
    ]))
    assert df["is_duplicate"].tolist() == [False, False, True]
    assert df["is_late"].tolist() == [False, False, False]


def test_hi_batas():
    h = pd.DataFrame({"vib_avg": [2.0, 7.1], "temp_avg": [60.0, 90.0], "load_avg": [70.0, 100.0]})
    out = health.health_index(h)
    assert out["health_index"].tolist() == [100.0, 0.0]
    assert out["hi_status"].tolist() == ["sehat", "kritis"]


def hourly_vib(values):
    ts = pd.date_range("2026-11-26", periods=len(values), freq="h", tz="UTC")
    return pd.DataFrame({"machine_id": "M", "ts_hour": ts, "vib_avg": values})


def test_rul_linear():
    # naik 0.1 mm/s per jam; di jam ke-47 nilainya 2.0 + 4.7 = 6.7 -> sisa (7.1-6.7)/0.1 = 4 jam
    r = health.rul(hourly_vib(2.0 + 0.1 * np.arange(48))).iloc[0]
    assert r["status"] == "terhitung" and abs(r["rul_hours"] - 4.0) < 0.05 and bool(r["alert"])


def test_rul_datar_stabil():
    r = health.rul(hourly_vib(np.full(48, 2.0))).iloc[0]
    assert r["status"] == "stabil" and np.isnan(r["rul_hours"]) and not r["alert"]


def test_rul_data_kurang():
    r = health.rul(hourly_vib(2.0 + 0.1 * np.arange(20))).iloc[0]
    assert r["status"] == "stabil"


def test_hourly_menit_dan_produksi():
    docs = [msg("P", i + 1, ts="2026-11-26T00:%02d:00Z" % (i * 15), status="RUN", parts_count=10 + i * 2) for i in range(4)]
    h = features.hourly(dq.clean(dq.flag_dirty(dq.load_messages(docs))))
    assert h.iloc[0]["run_minutes"] == 60 and h.iloc[0]["parts_count"] == 6


def test_hourly_status_durasi_dan_mesin_tanpa_status():
    docs = [
        msg("P-A", i + 1, ts="2026-11-26T00:%02d:00Z" % (i * 15), machine="CNC-01",
            status=status, parts_count=count)
        for i, (status, count) in enumerate([
            ("RUN", 100), ("RUN", 102), ("IDLE", 102), ("DOWN", 102)
        ])
    ]
    docs.extend([
        msg("VIB-B", i + 1, ts="2026-11-26T00:%02d:00Z" % (i * 15), machine="CNC-02",
            vibration_rms_mms=2.0)
        for i in range(4)
    ])
    clean_df = dq.clean(dq.flag_dirty(dq.load_messages(docs)))

    hourly_df = features.hourly(clean_df)
    assert list(hourly_df.columns) == features.COLUMNS
    h = hourly_df.set_index("machine_id")

    assert h.loc["CNC-01", "parts_count"] == 2
    assert h.loc["CNC-01", ["run_minutes", "idle_minutes", "down_minutes"]].tolist() == [30, 15, 15]
    assert h.loc["CNC-02", ["run_minutes", "idle_minutes", "down_minutes"]].tolist() == [0, 0, 0]


def test_rul_abaikan_jam_idle():
    v = 2.0 + 0.1 * np.arange(48)
    df = hourly_vib(v)
    df["idle_minutes"] = 0.0
    df["down_minutes"] = 0.0
    df.loc[df.index % 5 == 0, "vib_avg"] = 0.2   # jam IDLE: getaran anjlok
    df.loc[df.index % 5 == 0, "idle_minutes"] = 60.0
    r = health.rul(df).iloc[0]
    assert r["status"] == "terhitung" and abs(r["rul_hours"] - 4.0) < 0.05


def test_hi_mesin_mati_nol():
    h = pd.DataFrame({"vib_avg": [0.2], "temp_avg": [30.0], "load_avg": [0.0], "down_minutes": [60.0]})
    assert health.health_index(h)["health_index"].iloc[0] == 0.0
