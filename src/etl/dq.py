"""Data quality untuk pesan sensor CNC: muat, tandai data kotor, bersihkan, dan bandingkan dengan log kebenaran.

Empat jenis data kotor: out_of_range, bad_status, duplicate, late.
"""
import json

import numpy as np
import pandas as pd

VALID_RANGE = {
    "vibration_rms_mms": (0, 25),
    "spindle_temp_c": (0, 150),
    "rpm": (0, 12000),
    "load_pct": (0, 100),
}
DATA_COLS = ["vibration_rms_mms", "peak_g", "spindle_temp_c", "rpm", "load_pct", "parts_count", "status"]
VALID_STATUS = {"RUN", "IDLE", "DOWN"}
STATUS_MAP = {"run": "RUN", "running": "RUN", "idle": "IDLE", "down": "DOWN", "stopped": "DOWN"}
KINDS = ["out_of_range", "bad_status", "duplicate", "late"]
FLAG_COL = {k: "is_" + k for k in KINDS}


def load_messages(src):
    """Baca JSONL (path) atau daftar dokumen (mis. dari MongoDB) menjadi DataFrame datar.

    Kolom `data.*` diratakan, `timestamp` menjadi datetime UTC, dan urutan kedatangan disimpan di `arrival_idx`.
    """
    if isinstance(src, (str, bytes)) or hasattr(src, "__fspath__"):
        with open(src, encoding="utf-8") as f:
            docs = [json.loads(line) for line in f if line.strip()]
    else:
        docs = list(src)
    rows = []
    for d in docs:
        r = {k: d.get(k) for k in ("device_id", "device_type", "machine_id", "timestamp", "seq")}
        data = d.get("data") or {}
        for c in DATA_COLS:
            r[c] = data.get(c)
        rows.append(r)
    df = pd.DataFrame(rows, columns=["device_id", "device_type", "machine_id", "timestamp", "seq"] + DATA_COLS)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    for c in ["vibration_rms_mms", "peak_g", "spindle_temp_c", "rpm", "load_pct", "parts_count", "seq"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["arrival_idx"] = np.arange(len(df))
    return df


def flag_dirty(df):
    """Tambah kolom boolean is_out_of_range, is_bad_status, is_duplicate, is_late (satu per jenis)."""
    df = df.sort_values("arrival_idx").copy()
    oor = pd.Series(False, index=df.index)
    for col, (lo, hi) in VALID_RANGE.items():
        v = df[col]
        oor |= v.notna() & ((v < lo) | (v > hi))
    df["is_out_of_range"] = oor
    st = df["status"]
    df["is_bad_status"] = st.notna() & ~st.isin(VALID_STATUS)
    df["is_duplicate"] = df.duplicated(["device_id", "seq"], keep="first")
    # A replay is classified as duplicate, not also as a late message.
    first_seen = df[~df["is_duplicate"]]
    prev_max = first_seen.groupby("device_id")["seq"].transform(lambda s: s.cummax().shift())
    df["is_late"] = df["seq"].lt(prev_max).reindex(df.index, fill_value=False)
    return df


def clean(df):
    """Buang out_of_range dan duplicate, normalisasi status, urutkan menurut event time. Pesan terlambat tetap dipakai."""
    out = df[~df["is_out_of_range"] & ~df["is_duplicate"]].copy()
    status = out["status"].astype("string")
    normalized = status.str.strip().str.lower().map(STATUS_MAP)
    out["status"] = normalized.fillna(status).astype(object)
    return out.sort_values(["timestamp", "arrival_idx"], kind="stable").reset_index(drop=True)


def _truth_keys(truth_path):
    keys = {k: set() for k in KINDS}
    with open(truth_path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            t = json.loads(line)
            if t["dirty_type"] in keys:
                keys[t["dirty_type"]].add((t["device_id"], int(t["seq"])))
    return keys


def dq_report(df, truth_path=None):
    """Satu baris per jenis. Tanpa `truth_path` hanya kolom `tertangkap`; dengan log kebenaran ditambah
    `disisipkan`, `benar`, `salah_tangkap`, `terlewat` (dicocokkan lewat device_id, seq, jenis)."""
    truth = _truth_keys(truth_path) if truth_path else None
    rows = []
    for k in KINDS:
        flagged = df[df[FLAG_COL[k]]]
        row = {"jenis": k, "tertangkap": int(len(flagged))}
        if truth is not None:
            fk = set(zip(flagged["device_id"], flagged["seq"].astype(int)))
            tk = truth[k]
            row.update(disisipkan=len(tk), benar=len(fk & tk), salah_tangkap=len(fk - tk), terlewat=len(tk - fk))
        rows.append(row)
    cols = ["jenis", "disisipkan", "tertangkap", "benar", "salah_tangkap", "terlewat"] if truth else ["jenis", "tertangkap"]
    return pd.DataFrame(rows)[cols]
