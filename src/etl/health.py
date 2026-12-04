"""Health index (0-100) dan RUL (sisa umur, jam) dari fitur per jam."""
import numpy as np
import pandas as pd

# (bobot, referensi sehat, titik kritis, kolom)
COMPONENTS = [(0.5, 2.0, 7.1, "vib_avg"), (0.3, 60.0, 90.0, "temp_avg"), (0.2, 70.0, 100.0, "load_avg")]
VIB_CRITICAL = 7.1
WINDOW_H = 48
MIN_POINTS = 36
MIN_R2 = 0.6
ALERT_H = 48


def penalty(value, ref, crit):
    """P = clamp((nilai - referensi) / (kritis - referensi) * 100, 0, 100). Nilai kosong dianggap sehat (P=0)."""
    p = ((value - ref) / (crit - ref) * 100.0).clip(lower=0, upper=100)
    return p.fillna(0.0)


def hi_status(hi):
    return np.where(hi > 70, "sehat", np.where(hi >= 40, "waspada", "kritis"))


IDLE_TOLERANCE_MIN = 10
DOWN_HOUR_MIN = 30  # jam dengan >= 30 menit DOWN dianggap mesin mati


def health_index(hourly_df):
    """Tambah kolom `health_index` (0-100) dan `hi_status` (sehat/waspada/kritis).

    Jam saat mesin mati (>= 30 menit berstatus DOWN) diberi HI = 0: getaran, suhu, dan beban yang rendah pada mesin mati
    bukan tanda mesin sehat, jadi rumus biasa akan memberi HI = 100 yang menyesatkan.
    """
    df = hourly_df.copy()
    pen = sum(w * penalty(df[c], ref, crit) for w, ref, crit, c in COMPONENTS)
    hi = 100.0 - pen
    if "down_minutes" in df:
        hi = hi.where(df["down_minutes"] < DOWN_HOUR_MIN, 0.0)
    df["health_index"] = hi.round(2)
    df["hi_status"] = hi_status(df["health_index"])
    return df


def _usable(window):
    """Jam yang dipakai untuk regresi: ada getaran dan tidak ada menit IDLE/DOWN (getaran turun saat mesin diam,
    sehingga jam seperti itu mengacaukan tren degradasi)."""
    w = window.dropna(subset=["vib_avg"])
    if "idle_minutes" in w and "down_minutes" in w:
        # Toleransi 10 menit: pada data jarang (1 pesan per 15 menit) satu pesan IDLE sudah menyingkirkan jamnya,
        # pada data rapat (1 pesan per 30 detik) beberapa pesan IDLE tersebar tidak mengubah rata-rata jam itu.
        w = w[(w["idle_minutes"] + w["down_minutes"]) <= IDLE_TOLERANCE_MIN]
    return w


def _fit(window, as_of):
    """Regresi linear getaran per jam di jendela 48 jam. Mengembalikan (rul_jam atau None, slope, r2)."""
    w = _usable(window)
    if len(w) < MIN_POINTS:
        return None, np.nan, np.nan
    x = (w["ts_hour"] - as_of).dt.total_seconds().to_numpy() / 3600.0  # jam relatif terhadap sekarang (<= 0)
    y = w["vib_avg"].to_numpy()
    slope, intercept = np.polyfit(x, y, 1)
    pred = slope * x + intercept
    ss_res = float(((y - pred) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum())
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 0.0
    if slope <= 0 or r2 < MIN_R2:
        return None, slope, r2
    now_fit = intercept  # nilai fit pada x = 0
    return max(0.0, (VIB_CRITICAL - now_fit) / slope), slope, r2


def rul_series(hourly_df):
    """RUL untuk setiap baris (jendela 48 jam yang berakhir di jam itu). Kolom baru: rul_hours (NaN = stabil), slope, r2."""
    parts = []
    for _, m in hourly_df.sort_values("ts_hour").groupby("machine_id"):
        m = m.reset_index(drop=True)
        res = []
        for i, t in enumerate(m["ts_hour"]):
            win = m[(m["ts_hour"] > t - pd.Timedelta(hours=WINDOW_H)) & (m["ts_hour"] <= t)]
            res.append(_fit(win, t))
        m["rul_hours"] = [r[0] if r[0] is not None else np.nan for r in res]
        m["slope"] = [r[1] for r in res]
        m["r2"] = [r[2] for r in res]
        parts.append(m)
    return pd.concat(parts, ignore_index=True) if parts else hourly_df.assign(rul_hours=np.nan, slope=np.nan, r2=np.nan)


def rul(hourly_df, as_of=None):
    """RUL terkini per mesin. Kolom: machine_id, as_of, rul_hours (NaN = stabil), slope, r2, status, alert (RUL < 48 jam)."""
    df = hourly_df if as_of is None else hourly_df[hourly_df["ts_hour"] <= pd.Timestamp(as_of)]
    rows = []
    for mid, m in df.groupby("machine_id"):
        t = m["ts_hour"].max()
        win = m[m["ts_hour"] > t - pd.Timedelta(hours=WINDOW_H)]
        r, slope, r2 = _fit(win, t)
        rows.append({"machine_id": mid, "as_of": t, "rul_hours": np.nan if r is None else round(r, 1), "slope": slope, "r2": r2,
                     "status": "stabil" if r is None else "terhitung", "alert": bool(r is not None and r < ALERT_H)})
    return pd.DataFrame(rows, columns=["machine_id", "as_of", "rul_hours", "slope", "r2", "status", "alert"])
