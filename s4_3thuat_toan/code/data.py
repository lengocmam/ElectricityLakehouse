from dataclasses import dataclass
import numpy as np
import pandas as pd

FEATURE_GROUPS = {
    "cal": ["dow_sin", "dow_cos", "month_sin", "month_cos", "is_weekend"],
    "wx": ["wx_temp_c", "wx_humidity_pct", "wx_precip_mm", "wx_solar_rad_wm2", "wx_wind_ms"],
    "hydro": ["hy_inflow_total_m3s", "hy_fill_ratio_mean", "hy_powerhouse_total_m3s"],
    "mix": ["gen_hydro", "gen_thermal", "gen_wind", "gen_solar_other", "gen_import"],
    "hol": ["is_public_holiday", "is_holiday_break", "is_tet_break", "days_to_next_break",
            "days_since_break", "tet_offset", "is_working_day"],

    "load_high_corr": [
        "wx_temp_c",
        "wx_solar_rad_wm2",
        "wx_precip_mm",
        "month_cos",
        "is_tet_break",
        "is_public_holiday",
        "is_working_day",
        "days_since_break",
    ],
    "hydro_high_corr": [
        "hy_powerhouse_total_m3s",
        "hy_inflow_total_m3s",
        "hy_inflow_da",
        "hy_inflow_lo_gam",
        "hy_inflow_sesan",
        "month_cos",
        "month_sin",
        "wx_precip_mm",
        "wx_humidity_pct",
        "hy_fill_ratio_mean",
    ]
}


def add_calendar(df: pd.DataFrame) -> pd.DataFrame:
    d = pd.to_datetime(df["date"])
    dow = d.dt.dayofweek
    df["dow_sin"] = np.sin(2 * np.pi * dow / 7)
    df["dow_cos"] = np.cos(2 * np.pi * dow / 7)
    df["month_sin"] = np.sin(2 * np.pi * (d.dt.month - 1) / 12)
    df["month_cos"] = np.cos(2 * np.pi * (d.dt.month - 1) / 12)
    df["is_weekend"] = (dow >= 5).astype(float)
    return df


FUTURE_COLS = ["dow_sin", "dow_cos", "month_sin", "month_cos", "is_weekend", "is_public_holiday",
               "is_holiday_break", "is_tet_break", "days_to_next_break", "days_since_break",
               "tet_offset", "is_working_day"]


@dataclass
class Windows:
    X: np.ndarray
    Y: np.ndarray
    dates: np.ndarray
    split: np.ndarray
    F: np.ndarray = None


@dataclass
class Prepared:
    win: Windows
    feature_names: list
    t_mean: float
    t_std: float
    df: pd.DataFrame


def prepare(csv_path, target, features, lookback, horizon,
            train_end="2025-06-30", val_end="2025-12-31",
            start="2023-06-01", end=None, test_end=None) -> Prepared:
    df = pd.read_csv(csv_path)
    df = add_calendar(df)
    df["date"] = pd.to_datetime(df["date"])
    df = df[df.date >= pd.Timestamp(start)]
    if end:
        df = df[df.date <= pd.Timestamp(end)]
    df = df.sort_values("date").reset_index(drop=True)

    cols = [target]
    for g in features:
        if g not in FEATURE_GROUPS:
            raise ValueError(f"nhom dac trung khong hop le: {g}  (chon trong {list(FEATURE_GROUPS)})")
        cols += [c for c in FEATURE_GROUPS[g] if c not in cols]
    raw = df[cols].astype(float).copy()
    target_raw = raw[target].values.copy()
    raw = raw.ffill()

    date = df["date"].values
    is_train_row = date <= np.datetime64(train_end)
    med = raw[is_train_row].median()
    raw = raw.fillna(med)
    mean = raw[is_train_row].mean()
    std = raw[is_train_row].std().replace(0, 1.0)
    Z = ((raw - mean) / std).values.astype(np.float32)
    tz = ((pd.Series(target_raw) - mean[target]) / std[target]).values.astype(np.float32)

    if any("high_corr" in g for g in features):
        fcols = [c for c in ["month_cos", "month_sin", "is_tet_break", "is_public_holiday", "is_working_day", "days_since_break"] if c in df.columns]
    else:
        fcols = [c for c in FUTURE_COLS if c in df.columns]
    fraw = df[fcols].astype(float).ffill().bfill()
    fz = ((fraw - fraw[is_train_row].mean()) / fraw[is_train_row].std().replace(0, 1.0)).values.astype(np.float32)

    T = len(df)
    Xs, Ys, Ds, Ss, Fs = [], [], [], [], []
    for t in range(lookback - 1, T - horizon):
        y = tz[t + 1: t + 1 + horizon]
        if np.isnan(y).any():
            continue
        d0 = date[t + 1]
        s = 0 if d0 <= np.datetime64(train_end) else (1 if d0 <= np.datetime64(val_end) else 2)
        if s == 2 and test_end is not None and d0 > np.datetime64(test_end):
            continue
        Xs.append(Z[t - lookback + 1: t + 1])
        Ys.append(y)
        Fs.append(fz[t + 1: t + 1 + horizon])
        Ds.append(d0)
        Ss.append(s)
    win = Windows(np.stack(Xs), np.stack(Ys).astype(np.float32), np.array(Ds), np.array(Ss), np.stack(Fs))
    return Prepared(win, cols, float(mean[target]), float(std[target]), df)
