"""Fitur per mesin per jam dari data bersih (keluaran dq.clean)."""
import numpy as np
import pandas as pd

COLUMNS = ["machine_id", "ts_hour", "vib_avg", "vib_max", "temp_avg", "load_avg",
           "parts_count", "run_minutes", "idle_minutes", "down_minutes"]


def hourly(clean_df):
    """Satu baris per mesin per jam (UTC).

    vib/temp/load: rata-rata dan maksimum dari sensor. parts_count: selisih penghitung produksi (kenaikan per jam,
    penurunan akibat reset diabaikan). *_minutes: jumlah pesan status dikali jeda tipikal antar pesan status mesin itu, maksimal 60.
    """
    df = clean_df.copy()
    if df.empty:
        return pd.DataFrame(columns=COLUMNS)
    df["ts_hour"] = df["timestamp"].dt.floor("h")
    g = df.groupby(["machine_id", "ts_hour"])
    out = pd.DataFrame({
        "vib_avg": g["vibration_rms_mms"].mean(),
        "vib_max": g["vibration_rms_mms"].max(),
        "temp_avg": g["spindle_temp_c"].mean(),
        "load_avg": g["load_pct"].mean(),
    })
    # produksi per jam
    prod = df[df["parts_count"].notna()].sort_values(["machine_id", "timestamp"]).copy()
    prod["d"] = prod.groupby("machine_id")["parts_count"].diff().clip(lower=0)
    out["parts_count"] = prod.groupby(["machine_id", "ts_hour"])["d"].sum()
    # menit per status
    st = df[df["status"].notna()].sort_values(["machine_id", "timestamp"])
    if len(st):
        step = st.groupby("machine_id")["timestamp"].apply(lambda s: s.diff().dt.total_seconds().median() / 60.0)
        cnt = st.groupby(["machine_id", "ts_hour", "status"]).size().unstack("status").reindex(columns=["RUN", "IDLE", "DOWN"]).fillna(0)
        for s_name, col in (("RUN", "run_minutes"), ("IDLE", "idle_minutes"), ("DOWN", "down_minutes")):
            mins = cnt[s_name] * cnt.index.get_level_values("machine_id").map(step).to_numpy()
            out[col] = mins.clip(upper=60)
    for col in ("run_minutes", "idle_minutes", "down_minutes", "parts_count"):
        if col not in out:
            out[col] = np.nan
    out = out.reset_index()
    out[["parts_count", "run_minutes", "idle_minutes", "down_minutes"]] = out[
        ["parts_count", "run_minutes", "idle_minutes", "down_minutes"]].fillna(0).round(2)
    return out[COLUMNS].sort_values(["machine_id", "ts_hour"]).reset_index(drop=True)
