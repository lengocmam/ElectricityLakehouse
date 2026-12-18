import gc
import io
import json
import math
import os
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone

os.environ["KMP_DUPLICATE_LIB_OK"] = "TRUE"
os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("MKL_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_WAIT_POLICY", "PASSIVE")
import torch
import torch.nn as nn

torch.set_num_threads(int(os.environ.get("ML_TORCH_THREADS", "1")))
try:
    torch.set_num_interop_threads(1)
except RuntimeError:
    pass

import boto3
import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.preprocessing import StandardScaler

try:
    import psycopg2
except ImportError:
    import psycopg as psycopg2

CODE_DIR_CANDIDATES = [
    "/opt/lakehouse/s4_3thuat_toan/code",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "s4_3thuat_toan", "code")),
]
for _p in CODE_DIR_CANDIDATES:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

from models import SMamba, iTransformer

STD_FEATURES = [
    "dow_cos", "dow_sin", "hour_cos", "hour_sin", "is_weekend",
    "load_national_lag1", "load_national_lag2", "load_national_lag24",
    "month_cos", "month_sin", "wx_cloud_cover_pct", "wx_humidity_pct",
    "wx_precip_mm", "wx_solar_rad_wm2", "wx_temp_c", "wx_wind_speed_ms",
]
EXOG_COLS = [c for c in STD_FEATURES if not c.startswith("load_national_lag")]
SEQ_COLS_14 = ["load_causal"] + EXOG_COLS
LOOKBACK = 168
CALIB_HOURS = 1104
VAL_HOURS = 336
WARM_START_HOURS = 4320
ACI_WINDOW = 168
ACI_ALPHA = 0.10
ACI_GAMMA = 0.005
DRIFT_MAE_THRESHOLD = 650.0
DRIFT_COV_MIN = 85.0
DRIFT_COV_MAX = 95.0


def _trino_url():
    host = os.environ.get("TRINO_HOST", "127.0.0.1")
    port = os.environ.get("TRINO_PORT", "8082")
    return f"http://{host}:{port}/v1/statement"


def trino_execute(sql, catalog="iceberg", schema="gold", timeout=120):
    req = urllib.request.Request(
        _trino_url(),
        data=sql.strip().rstrip(";").encode("utf-8"),
        headers={
            "X-Trino-User": "admin",
            "X-Trino-Catalog": catalog,
            "X-Trino-Schema": schema,
            "Content-Type": "text/plain; charset=utf-8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        res = json.loads(resp.read().decode("utf-8"))
    cols = [c["name"] for c in res.get("columns", [])]
    rows = list(res.get("data", []))
    nxt = res.get("nextUri")
    while nxt:
        time.sleep(0.05)
        with urllib.request.urlopen(urllib.request.Request(nxt, headers={"X-Trino-User": "admin"}), timeout=timeout) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        if not cols and "columns" in res:
            cols = [c["name"] for c in res["columns"]]
        if "data" in res:
            rows.extend(res["data"])
        nxt = res.get("nextUri")
    if "error" in res:
        raise RuntimeError(res["error"].get("message", str(res["error"])))
    return cols, rows


def _pg_conn():
    return psycopg2.connect(
        host=os.environ.get("WATERMARK_DB_HOST", "127.0.0.1"),
        port=int(os.environ.get("WATERMARK_DB_PORT", "5433")),
        dbname=os.environ.get("WATERMARK_DB_NAME", "lakehouse_control"),
        user=os.environ.get("WATERMARK_DB_USER", "lakehouse_control"),
        password=os.environ.get("WATERMARK_DB_PASSWORD", "lakehouse_control"),
        connect_timeout=5,
    )


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
    )


def _s3_bucket():
    return os.environ.get("ML_S3_BUCKET", "warehouse")


def _ensure_ml_tables():
    conn = _pg_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS ml_model_registry (
                        registry_id SERIAL PRIMARY KEY,
                        model_version VARCHAR(64) NOT NULL UNIQUE,
                        model_name VARCHAR(64) NOT NULL DEFAULT 'smamba_ensemble_v2',
                        run_id VARCHAR(150),
                        train_start_date DATE,
                        train_end_date DATE,
                        calib_hours INT,
                        val_hours INT,
                        val_mae_smamba DOUBLE PRECISION,
                        val_rmse_smamba DOUBLE PRECISION,
                        val_wape_smamba DOUBLE PRECISION,
                        val_mae_itransformer DOUBLE PRECISION,
                        val_mae_xgboost DOUBLE PRECISION,
                        aci_coverage_pct DOUBLE PRECISION,
                        aci_mpiw_mw DOUBLE PRECISION,
                        s3_uri TEXT NOT NULL,
                        status VARCHAR(32) NOT NULL DEFAULT 'CHALLENGER',
                        is_champion BOOLEAN NOT NULL DEFAULT FALSE,
                        promotion_note TEXT,
                        created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                    );
                    CREATE TABLE IF NOT EXISTS ml_drift_metrics (
                        drift_id SERIAL PRIMARY KEY,
                        eval_date DATE NOT NULL UNIQUE,
                        model_version VARCHAR(64) NOT NULL,
                        window_hours INT NOT NULL DEFAULT 168,
                        mae_7d DOUBLE PRECISION,
                        rmse_7d DOUBLE PRECISION,
                        wape_7d DOUBLE PRECISION,
                        aci_coverage_7d DOUBLE PRECISION,
                        aci_mpiw_7d DOUBLE PRECISION,
                        drift_detected BOOLEAN NOT NULL DEFAULT FALSE,
                        drift_reason TEXT,
                        created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                    );
                    """
                )
    finally:
        conn.close()


def _apply_causal_locf(raw_series):
    arr = np.asarray(raw_series, dtype=np.float64).copy()
    last_valid = np.nan
    for idx in range(len(arr)):
        if np.isfinite(arr[idx]) and arr[idx] > 0.0:
            last_valid = arr[idx]
        elif np.isfinite(last_valid):
            arr[idx] = last_valid
    if np.isnan(arr[0]):
        valid_pos = np.where(np.isfinite(arr) & (arr > 0.0))[0]
        if len(valid_pos) > 0:
            arr[: valid_pos[0]] = arr[valid_pos[0]]
    return arr


def _calc_metrics(y_true, y_pred):
    y_t = np.asarray(y_true, dtype=np.float64)
    y_p = np.asarray(y_pred, dtype=np.float64)
    mae = float(mean_absolute_error(y_t, y_p))
    rmse = float(np.sqrt(mean_squared_error(y_t, y_p)))
    wape = float(np.sum(np.abs(y_t - y_p)) / max(np.sum(np.abs(y_t)), 1e-6) * 100.0)
    return {"mae": mae, "rmse": rmse, "wape": wape}


def build_sync_feature_store(run_id="manual", force_rebuild=False):
    _ensure_ml_tables()
    _, rows_max = trino_execute(
        """
        SELECT
            LEAST(
                (SELECT MAX(date_key) FROM iceberg.gold.fact_load_hourly WHERE region_key IN (1, 2, 3)),
                (SELECT MAX(date_key) FROM iceberg.gold.fact_generation_power_hourly),
                (SELECT MAX(date_key) FROM iceberg.gold.fact_weather_hourly)
            ) AS common_max_date_key
        """
    )
    common_max_key = int(rows_max[0][0])
    s3 = _s3_client()
    bucket = _s3_bucket()
    snap_key = f"ml_features/snapshot_{common_max_key}.parquet"
    latest_key = "ml_features/latest.parquet"

    if not force_rebuild:
        try:
            s3.head_object(Bucket=bucket, Key=snap_key)
            df_cached = _load_feature_df(snap_key)
            meta = {
                "run_id": run_id,
                "common_max_date_key": common_max_key,
                "min_date": df_cached["datetime"].min().strftime("%Y-%m-%d"),
                "max_date": df_cached["datetime"].max().strftime("%Y-%m-%d"),
                "total_hours": int(len(df_cached)),
                "s3_key": snap_key,
                "latest_s3_key": latest_key,
                "cache_hit": True,
            }
            print(f"[MLOps] Synchronized Feature Store cache HIT: {meta}", flush=True)
            return meta
        except Exception:
            pass

    c_gen, r_gen = trino_execute(
        f"""
        SELECT
            f.date_key,
            f.time_key,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) LIKE '%than%' THEN f.generation_power_mw END), 0.0) AS p_coal,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) LIKE '%thủy điện%' THEN f.generation_power_mw END), 0.0) AS p_hydro,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) LIKE '%khí%' THEN f.generation_power_mw END), 0.0) AS p_gas_total,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) LIKE '%mặt trời%' OR LOWER(s.source_name) LIKE '%đmt%' THEN f.generation_power_mw END), 0.0) AS p_solar_total,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) LIKE '%gió%' THEN f.generation_power_mw END), 0.0) AS p_wind,
            COALESCE(SUM(CASE WHEN LOWER(s.source_name) NOT LIKE '%than%'
                               AND LOWER(s.source_name) NOT LIKE '%thủy điện%'
                               AND LOWER(s.source_name) NOT LIKE '%khí%'
                               AND LOWER(s.source_name) NOT LIKE '%mặt trời%'
                               AND LOWER(s.source_name) NOT LIKE '%đmt%'
                               AND LOWER(s.source_name) NOT LIKE '%gió%'
                              THEN f.generation_power_mw END), 0.0) AS p_others,
            COALESCE(SUM(f.generation_power_mw), 0.0) AS gen_total
        FROM iceberg.gold.fact_generation_power_hourly f
        JOIN iceberg.gold.dim_energy_source s ON f.energy_source_key = s.energy_source_key
        WHERE f.date_key >= 20240101 AND f.date_key <= {common_max_key}
        GROUP BY f.date_key, f.time_key
        """
    )
    df_gen = pd.DataFrame(r_gen, columns=c_gen)

    c_load, r_load = trino_execute(
        f"""
        SELECT
            date_key,
            time_key,
            SUM(load_mw) AS load_national
        FROM iceberg.gold.fact_load_hourly
        WHERE region_key IN (1, 2, 3) AND date_key >= 20240101 AND date_key <= {common_max_key}
        GROUP BY date_key, time_key
        """
    )
    df_load = pd.DataFrame(r_load, columns=c_load)

    c_wx, r_wx = trino_execute(
        f"""
        SELECT
            date_key,
            time_key,
            ROUND(AVG(temperature_2m), 2) AS wx_temp_c,
            ROUND(AVG(relative_humidity_2m), 2) AS wx_humidity_pct,
            ROUND(AVG(shortwave_radiation), 2) AS wx_solar_rad_wm2,
            ROUND(AVG(wind_speed_10m), 2) AS wx_wind_speed_ms,
            ROUND(AVG(cloud_cover), 2) AS wx_cloud_cover_pct,
            ROUND(AVG(precipitation), 2) AS wx_precip_mm
        FROM iceberg.gold.fact_weather_hourly
        WHERE date_key >= 20240101 AND date_key <= {common_max_key}
        GROUP BY date_key, time_key
        """
    )
    df_wx = pd.DataFrame(r_wx, columns=c_wx)

    for frame in (df_gen, df_load, df_wx):
        for col in frame.columns:
            frame[col] = pd.to_numeric(frame[col], errors="coerce")

    df = df_gen.merge(df_load, on=["date_key", "time_key"], how="inner").merge(df_wx, on=["date_key", "time_key"], how="inner")
    df["date_key"] = df["date_key"].astype(int)
    df["time_key"] = df["time_key"].astype(int)
    df["datetime"] = pd.to_datetime(df["date_key"].astype(str), format="%Y%m%d") + pd.to_timedelta(df["time_key"], unit="h")
    df = df.sort_values("datetime").drop_duplicates("datetime").reset_index(drop=True)

    df["load_national_raw"] = df["load_national"].astype(np.float64)
    df["load_causal"] = _apply_causal_locf(df["load_national_raw"].values)
    df["load_national_lag1"] = df["load_causal"].shift(1)
    df["load_national_lag2"] = df["load_causal"].shift(2)
    df["load_national_lag24"] = df["load_causal"].shift(24)
    df["load_national_naive_week"] = df["load_national_raw"].shift(168)

    hour = df["datetime"].dt.hour.values
    dow = df["datetime"].dt.dayofweek.values
    month = df["datetime"].dt.month.values
    df["hour_sin"] = np.sin(2.0 * np.pi * hour / 24.0)
    df["hour_cos"] = np.cos(2.0 * np.pi * hour / 24.0)
    df["dow_sin"] = np.sin(2.0 * np.pi * dow / 7.0)
    df["dow_cos"] = np.cos(2.0 * np.pi * dow / 7.0)
    df["month_sin"] = np.sin(2.0 * np.pi * (month - 1) / 12.0)
    df["month_cos"] = np.cos(2.0 * np.pi * (month - 1) / 12.0)
    df["is_weekend"] = (dow >= 5).astype(np.float64)
    df["net_load_actual"] = df["load_national_raw"] - df["p_solar_total"] - df["p_wind"]

    df = df.dropna(subset=STD_FEATURES).reset_index(drop=True)

    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    s3 = _s3_client()
    bucket = _s3_bucket()
    snap_key = f"ml_features/snapshot_{common_max_key}.parquet"
    latest_key = "ml_features/latest.parquet"
    s3.put_object(Bucket=bucket, Key=snap_key, Body=buf.getvalue())
    s3.put_object(Bucket=bucket, Key=latest_key, Body=buf.getvalue())

    meta = {
        "run_id": run_id,
        "common_max_date_key": common_max_key,
        "min_date": df["datetime"].min().strftime("%Y-%m-%d"),
        "max_date": df["datetime"].max().strftime("%Y-%m-%d"),
        "total_hours": int(len(df)),
        "s3_key": snap_key,
        "latest_s3_key": latest_key,
    }
    print(f"[MLOps] Synchronized Feature Store built: {meta}", flush=True)
    return meta


def _load_feature_df(s3_key="ml_features/latest.parquet"):
    s3 = _s3_client()
    obj = s3.get_object(Bucket=_s3_bucket(), Key=s3_key)
    df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
    df["datetime"] = pd.to_datetime(df["datetime"])
    return df.sort_values("datetime").reset_index(drop=True)


def check_retrain_gate(feature_meta, force_retrain=False, min_new_hours=168):
    _ensure_ml_tables()
    if force_retrain:
        print("[MLOps] Retrain Gate: OPEN (force_retrain=True)", flush=True)
        return True

    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT model_version, train_end_date
                FROM ml_model_registry
                WHERE is_champion = TRUE
                ORDER BY created_at DESC LIMIT 1
                """
            )
            champ = cur.fetchone()
            cur.execute(
                """
                SELECT eval_date, drift_detected, drift_reason
                FROM ml_drift_metrics
                ORDER BY eval_date DESC LIMIT 1
                """
            )
            drift = cur.fetchone()
    finally:
        conn.close()

    if not champ:
        print("[MLOps] Retrain Gate: OPEN (no existing Champion — bootstrap)", flush=True)
        return True

    if drift and bool(drift[1]):
        print(f"[MLOps] Retrain Gate: OPEN (drift detected on {drift[0]}: {drift[2]})", flush=True)
        return True

    max_dt = pd.to_datetime(feature_meta["max_date"])
    last_train_end = pd.to_datetime(champ[1])
    new_hours = int((max_dt - last_train_end).total_seconds() / 3600.0)
    if new_hours >= min_new_hours:
        print(f"[MLOps] Retrain Gate: OPEN ({new_hours}h new data >= {min_new_hours}h threshold)", flush=True)
        return True

    print(f"[MLOps] Retrain Gate: SKIP ({new_hours}h new data < {min_new_hours}h and no drift)", flush=True)
    return False


def _prepare_raw_seq(df, scaler):
    df_norm = df.copy()
    df_norm[EXOG_COLS] = scaler.transform(df[EXOG_COLS].values)
    return df_norm[SEQ_COLS_14].values.astype(np.float32)


def _train_torch_model_lazy(model, raw_seq, y_all, start_idx, end_idx, epochs, lr, loss_fn, seed, tag="model"):
    torch.manual_seed(seed)
    np.random.seed(seed)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)

    def lr_lambda(ep):
        if ep == 0:
            return 0.3
        return 0.5 * (1.0 + math.cos(math.pi * ep / max(epochs, 1)))

    sched = torch.optim.lr_scheduler.LambdaLR(opt, lr_lambda)
    batch_size = 128
    n_samples = end_idx - start_idx
    win_view = np.lib.stride_tricks.sliding_window_view(raw_seq, LOOKBACK, axis=0)
    win_view = np.swapaxes(win_view, 1, 2)
    offsets = np.arange(start_idx - LOOKBACK, end_idx - LOOKBACK)

    for ep in range(epochs):
        t_ep = time.time()
        model.train()
        perm = np.random.permutation(n_samples)
        for b in range(0, n_samples, batch_size):
            idx = perm[b : b + batch_size]
            xb = torch.from_numpy(np.ascontiguousarray(win_view[offsets[idx]]))
            yb = torch.from_numpy(y_all[start_idx + idx]).unsqueeze(1)
            opt.zero_grad()
            loss = loss_fn(model(xb), yb)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
        if (ep + 1) in (1, epochs) or (ep + 1) % 4 == 0:
            print(f"[MLOps]   {tag} epoch {ep + 1}/{epochs} ({time.time() - t_ep:.1f}s)", flush=True)
    return model


def _predict_torch_lazy(model, raw_seq, start_idx, end_idx, batch_size=256):
    model.eval()
    win_view = np.lib.stride_tricks.sliding_window_view(raw_seq, LOOKBACK, axis=0)
    win_view = np.swapaxes(win_view, 1, 2)
    preds = []
    with torch.no_grad():
        for i0 in range(start_idx, end_idx, batch_size):
            i1 = min(i0 + batch_size, end_idx)
            xb = torch.from_numpy(np.ascontiguousarray(win_view[i0 - LOOKBACK : i1 - LOOKBACK]))
            preds.append(model(xb).cpu().numpy().reshape(-1))
    return np.concatenate(preds, axis=0)


def _fit_and_run_hour_aci(y_cal, p_cal, cal_hours, y_eval, p_eval, eval_hours):
    cal_scores = np.abs(y_cal - p_cal)
    sigma_h = np.array([max(float(np.mean(cal_scores[cal_hours == h])), 1.0) for h in range(24)], dtype=np.float64)
    cal_norm = cal_scores / sigma_h[cal_hours]
    eval_scores = np.abs(y_eval - p_eval)
    eval_norm = eval_scores / sigma_h[eval_hours]

    hist_norm = list(cal_norm[-ACI_WINDOW:])
    alpha_t = ACI_ALPHA
    radii = np.zeros(len(y_eval), dtype=np.float64)
    covered = np.zeros(len(y_eval), dtype=np.bool_)

    for t in range(len(y_eval)):
        win = np.asarray(hist_norm[-ACI_WINDOW:], dtype=np.float64)
        q_lvl = float(np.clip(np.ceil((len(win) + 1) * (1.0 - alpha_t)) / len(win), 0.01, 1.0))
        q_norm = float(np.quantile(win, q_lvl))
        rad = q_norm * sigma_h[eval_hours[t]]
        radii[t] = rad
        lo, hi = p_eval[t] - rad, p_eval[t] + rad
        is_cov = (y_eval[t] >= lo) and (y_eval[t] <= hi)
        covered[t] = is_cov
        err_ind = 0.0 if is_cov else 1.0
        alpha_t = float(np.clip(alpha_t + ACI_GAMMA * (ACI_ALPHA - err_ind), 0.005, 0.5))
        hist_norm.append(float(eval_norm[t]))

    return {
        "sigma_h": sigma_h.tolist(),
        "init_norm_window": [float(x) for x in cal_norm[-ACI_WINDOW:]],
        "radii": radii,
        "coverage_pct": float(np.mean(covered) * 100.0),
        "mpiw_mw": float(np.mean(2.0 * radii)),
    }


def _run_hour_aci_from_state(sigma_h, init_norm_window, y_eval, p_eval, eval_hours):
    sigma_arr = np.asarray(sigma_h, dtype=np.float64)
    hist_norm = list(init_norm_window[-ACI_WINDOW:])
    alpha_t = ACI_ALPHA
    radii = np.zeros(len(y_eval), dtype=np.float64)
    covered = np.zeros(len(y_eval), dtype=np.bool_)

    for t in range(len(y_eval)):
        win = np.asarray(hist_norm[-ACI_WINDOW:], dtype=np.float64)
        q_lvl = float(np.clip(np.ceil((len(win) + 1) * (1.0 - alpha_t)) / len(win), 0.01, 1.0))
        q_norm = float(np.quantile(win, q_lvl))
        rad = q_norm * sigma_arr[eval_hours[t]]
        radii[t] = rad
        lo, hi = p_eval[t] - rad, p_eval[t] + rad
        is_cov = (y_eval[t] >= lo) and (y_eval[t] <= hi)
        covered[t] = is_cov
        err_ind = 0.0 if is_cov else 1.0
        alpha_t = float(np.clip(alpha_t + ACI_GAMMA * (ACI_ALPHA - err_ind), 0.005, 0.5))
        norm_s = abs(y_eval[t] - p_eval[t]) / sigma_arr[eval_hours[t]]
        hist_norm.append(float(norm_s))

    return radii, float(np.mean(covered) * 100.0), float(np.mean(2.0 * radii))


def _champion_exists_in_s3():
    s3 = _s3_client()
    bucket = _s3_bucket()
    try:
        s3.head_object(Bucket=bucket, Key="ml_models/champion/smamba.pt")
        s3.head_object(Bucket=bucket, Key="ml_models/champion/itransformer.pt")
        return True
    except Exception:
        return False


def train_challenger_bundle(feature_meta, run_id="manual", seed=42, train_mode="auto"):
    df = _load_feature_df(feature_meta["s3_key"])
    n_total = len(df)
    val_start = n_total - VAL_HOURS
    cal_start = val_start - CALIB_HOURS
    tr_start = LOOKBACK
    assert cal_start - tr_start >= 4000, f"Insufficient training hours: {cal_start - tr_start}"

    has_champ = _champion_exists_in_s3()
    use_warm = (train_mode == "warm_start" and has_champ) or (train_mode == "auto" and has_champ)
    effective_mode = "warm_start" if use_warm else "scratch"
    it_epochs, it_lr = (3, 0.0006) if use_warm else (18, 0.003)
    sm_epochs, sm_lr = (2, 0.001) if use_warm else (8, 0.005)
    print(f"[MLOps] Training mode={effective_mode} | iTransformer({it_epochs}ep, lr={it_lr}) | S-Mamba({sm_epochs}ep, lr={sm_lr})", flush=True)

    champ_bundle = _load_bundle_from_s3("ml_models/champion") if use_warm else None

    df_train = df.iloc[:cal_start].reset_index(drop=True)
    df_cal = df.iloc[cal_start:val_start].reset_index(drop=True)
    df_val = df.iloc[val_start:].reset_index(drop=True)

    y_cal_raw = df_cal["load_national_raw"].values
    y_val_raw = df_val["load_national_raw"].values
    cal_hours = df_cal["datetime"].dt.hour.values
    val_hours = df_val["datetime"].dt.hour.values

    t0 = time.time()
    n_tr_in = int(len(df_train) * 0.9)
    tr_in = df_train.iloc[:n_tr_in]
    va_in = df_train.iloc[n_tr_in:]
    model_xgb = xgb.XGBRegressor(
        n_estimators=1500,
        learning_rate=0.05,
        max_depth=6,
        min_child_weight=5,
        subsample=0.8,
        colsample_bytree=0.8,
        early_stopping_rounds=40,
        tree_method="hist",
        random_state=seed,
        n_jobs=int(os.environ.get("ML_TORCH_THREADS", "2")),
    )
    model_xgb.fit(
        tr_in[STD_FEATURES].values,
        tr_in["load_causal"].values - tr_in["load_national_lag1"].values,
        eval_set=[(va_in[STD_FEATURES].values, va_in["load_causal"].values - va_in["load_national_lag1"].values)],
        verbose=False,
    )
    p_val_xgb = df_val["load_national_lag1"].values + model_xgb.predict(df_val[STD_FEATURES].values)
    m_xgb = _calc_metrics(y_val_raw, p_val_xgb)
    print(f"[MLOps] XGBoost Diff-1 trained ({time.time()-t0:.1f}s): Val MAE={m_xgb['mae']:.2f} MW", flush=True)

    scaler = StandardScaler()
    scaler.fit(df_train[EXOG_COLS].values)
    raw_seq = _prepare_raw_seq(df, scaler)
    y_all_causal = df["load_causal"].values.astype(np.float32)
    dl_tr_start = max(tr_start, cal_start - WARM_START_HOURS) if use_warm else tr_start
    print(f"[MLOps] DL train window: {cal_start - dl_tr_start:,}h (indices {dl_tr_start}..{cal_start})", flush=True)

    t1 = time.time()
    model_it = iTransformer(
        n_feat=len(SEQ_COLS_14), lookback=LOOKBACK, horizon=1,
        d_model=64, n_layers=2, n_heads=4, dropout=0.1, anchor="last", norm_first=True,
    )
    if champ_bundle is not None:
        model_it.load_state_dict(champ_bundle["itransformer"].state_dict())
    model_it = _train_torch_model_lazy(model_it, raw_seq, y_all_causal, dl_tr_start, cal_start, epochs=it_epochs, lr=it_lr, loss_fn=nn.L1Loss(), seed=seed, tag="iTransformer")
    p_val_it = _predict_torch_lazy(model_it, raw_seq, val_start, n_total)
    m_it = _calc_metrics(y_val_raw, p_val_it)
    it_state = {k: v.cpu() for k, v in model_it.state_dict().items()}
    del model_it
    gc.collect()
    print(f"[MLOps] iTransformer trained ({time.time()-t1:.1f}s): Val MAE={m_it['mae']:.2f} MW", flush=True)

    t2 = time.time()
    model_sm = SMamba(
        n_feat=len(SEQ_COLS_14), lookback=LOOKBACK, horizon=1,
        d_model=64, n_layers=2, d_state=16, dropout=0.1, anchor="last",
    )
    if champ_bundle is not None:
        model_sm.load_state_dict(champ_bundle["smamba"].state_dict())
    model_sm = _train_torch_model_lazy(model_sm, raw_seq, y_all_causal, dl_tr_start, cal_start, epochs=sm_epochs, lr=sm_lr, loss_fn=nn.MSELoss(), seed=seed, tag="S-Mamba")
    p_cal_sm = _predict_torch_lazy(model_sm, raw_seq, cal_start, val_start)
    p_val_sm = _predict_torch_lazy(model_sm, raw_seq, val_start, n_total)
    m_sm = _calc_metrics(y_val_raw, p_val_sm)
    sm_state = {k: v.cpu() for k, v in model_sm.state_dict().items()}
    del model_sm, raw_seq, champ_bundle
    gc.collect()
    print(f"[MLOps] S-Mamba trained ({time.time()-t2:.1f}s): Val MAE={m_sm['mae']:.2f} MW | RMSE={m_sm['rmse']:.2f} MW", flush=True)

    aci = _fit_and_run_hour_aci(y_cal_raw, p_cal_sm, cal_hours, y_val_raw, p_val_sm, val_hours)
    print(f"[MLOps] Hour-ACI 90% calibrated: Val Coverage={aci['coverage_pct']:.2f}% | MPIW={aci['mpiw_mw']:.1f} MW", flush=True)

    ts_ver = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    version = f"v2_{feature_meta['common_max_date_key']}_{ts_ver}"
    prefix = f"ml_models/candidates/{version}"
    bucket = _s3_bucket()
    s3 = _s3_client()

    with tempfile.TemporaryDirectory() as tmp:
        sm_path = os.path.join(tmp, "smamba.pt")
        it_path = os.path.join(tmp, "itransformer.pt")
        xgb_path = os.path.join(tmp, "xgb.json")
        torch.save(sm_state, sm_path)
        torch.save(it_state, it_path)
        model_xgb.save_model(xgb_path)

        scaler_json = {"mean": scaler.mean_.tolist(), "scale": scaler.scale_.tolist(), "cols": EXOG_COLS}
        aci_json = {
            "sigma_h": aci["sigma_h"],
            "init_norm_window": aci["init_norm_window"],
            "alpha": ACI_ALPHA,
            "gamma": ACI_GAMMA,
            "window": ACI_WINDOW,
        }
        metadata = {
            "model_version": version,
            "run_id": run_id,
            "train_mode": effective_mode,
            "seed": seed,
            "train_start_date": df_train["datetime"].min().strftime("%Y-%m-%d"),
            "train_end_date": df_train["datetime"].max().strftime("%Y-%m-%d"),
            "calib_end_date": df_cal["datetime"].max().strftime("%Y-%m-%d"),
            "val_end_date": df_val["datetime"].max().strftime("%Y-%m-%d"),
            "calib_hours": int(len(df_cal)),
            "val_hours": int(len(df_val)),
            "val_mae_smamba": m_sm["mae"],
            "val_rmse_smamba": m_sm["rmse"],
            "val_wape_smamba": m_sm["wape"],
            "val_mae_itransformer": m_it["mae"],
            "val_mae_xgboost": m_xgb["mae"],
            "aci_coverage_pct": aci["coverage_pct"],
            "aci_mpiw_mw": aci["mpiw_mw"],
            "s3_prefix": prefix,
            "s3_uri": f"s3://{bucket}/{prefix}/",
        }

        s3.upload_file(sm_path, bucket, f"{prefix}/smamba.pt")
        s3.upload_file(it_path, bucket, f"{prefix}/itransformer.pt")
        s3.upload_file(xgb_path, bucket, f"{prefix}/xgb.json")
        s3.put_object(Bucket=bucket, Key=f"{prefix}/scaler.json", Body=json.dumps(scaler_json).encode("utf-8"))
        s3.put_object(Bucket=bucket, Key=f"{prefix}/hour_aci.json", Body=json.dumps(aci_json).encode("utf-8"))
        s3.put_object(Bucket=bucket, Key=f"{prefix}/metadata.json", Body=json.dumps(metadata, indent=2).encode("utf-8"))

    return metadata


def _load_bundle_from_s3(prefix):
    s3 = _s3_client()
    bucket = _s3_bucket()
    with tempfile.TemporaryDirectory() as tmp:
        sm_path = os.path.join(tmp, "smamba.pt")
        it_path = os.path.join(tmp, "itransformer.pt")
        xgb_path = os.path.join(tmp, "xgb.json")
        s3.download_file(bucket, f"{prefix}/smamba.pt", sm_path)
        s3.download_file(bucket, f"{prefix}/itransformer.pt", it_path)
        s3.download_file(bucket, f"{prefix}/xgb.json", xgb_path)

        scaler_d = json.loads(s3.get_object(Bucket=bucket, Key=f"{prefix}/scaler.json")["Body"].read().decode("utf-8"))
        aci_d = json.loads(s3.get_object(Bucket=bucket, Key=f"{prefix}/hour_aci.json")["Body"].read().decode("utf-8"))
        meta_d = json.loads(s3.get_object(Bucket=bucket, Key=f"{prefix}/metadata.json")["Body"].read().decode("utf-8"))

        scaler = StandardScaler()
        scaler.mean_ = np.asarray(scaler_d["mean"], dtype=np.float64)
        scaler.scale_ = np.asarray(scaler_d["scale"], dtype=np.float64)
        scaler.var_ = scaler.scale_ ** 2
        scaler.n_features_in_ = len(scaler_d["cols"])

        model_sm = SMamba(
            n_feat=len(SEQ_COLS_14), lookback=LOOKBACK, horizon=1,
            d_model=64, n_layers=2, d_state=16, dropout=0.1, anchor="last",
        )
        model_sm.load_state_dict(torch.load(sm_path, map_location="cpu", weights_only=True))
        model_sm.eval()

        model_it = iTransformer(
            n_feat=len(SEQ_COLS_14), lookback=LOOKBACK, horizon=1,
            d_model=64, n_layers=2, n_heads=4, dropout=0.1, anchor="last", norm_first=True,
        )
        model_it.load_state_dict(torch.load(it_path, map_location="cpu", weights_only=True))
        model_it.eval()

        model_xgb = xgb.XGBRegressor()
        model_xgb.load_model(xgb_path)

    return {
        "smamba": model_sm,
        "itransformer": model_it,
        "xgboost": model_xgb,
        "scaler": scaler,
        "aci": aci_d,
        "metadata": meta_d,
    }


def evaluate_champion_vs_challenger(feature_meta, candidate_meta, run_id="manual"):
    _ensure_ml_tables()
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT model_version, s3_uri
                FROM ml_model_registry
                WHERE is_champion = TRUE
                ORDER BY created_at DESC LIMIT 1
                """
            )
            prev_champ = cur.fetchone()
    finally:
        conn.close()

    champ_val_mae = None
    if prev_champ:
        df = _load_feature_df(feature_meta["s3_key"])
        n_total = len(df)
        val_start = n_total - VAL_HOURS
        y_val_raw = df["load_national_raw"].values[val_start:]
        champ_bundle = _load_bundle_from_s3("ml_models/champion")
        raw_seq_c = _prepare_raw_seq(df, champ_bundle["scaler"])
        p_val_c = _predict_torch_lazy(champ_bundle["smamba"], raw_seq_c, val_start, n_total)
        champ_val_mae = _calc_metrics(y_val_raw, p_val_c)["mae"]
        print(f"[MLOps] Existing Champion ({prev_champ[0]}) Holdout Val MAE={champ_val_mae:.2f} MW vs Challenger MAE={candidate_meta['val_mae_smamba']:.2f} MW", flush=True)

    cov_ok = 82.0 <= candidate_meta["aci_coverage_pct"] <= 98.0
    wape_ok = candidate_meta["val_wape_smamba"] < 3.0
    mae_ok = (champ_val_mae is None) or (candidate_meta["val_mae_smamba"] <= champ_val_mae * 1.005)
    promoted = bool(cov_ok and wape_ok and mae_ok)

    if promoted:
        note = (
            f"Bootstrap Champion promoted (Val MAE={candidate_meta['val_mae_smamba']:.2f} MW, Cov={candidate_meta['aci_coverage_pct']:.2f}%)"
            if champ_val_mae is None
            else f"Challenger beat Champion ({candidate_meta['val_mae_smamba']:.2f} vs {champ_val_mae:.2f} MW, Cov={candidate_meta['aci_coverage_pct']:.2f}%)"
        )
        s3 = _s3_client()
        bucket = _s3_bucket()
        src_prefix = candidate_meta["s3_prefix"]
        for fname in ("smamba.pt", "itransformer.pt", "xgb.json", "scaler.json", "hour_aci.json", "metadata.json"):
            s3.copy_object(
                Bucket=bucket,
                CopySource={"Bucket": bucket, "Key": f"{src_prefix}/{fname}"},
                Key=f"ml_models/champion/{fname}",
            )
    else:
        note = (
            f"Rejected Challenger (MAE={candidate_meta['val_mae_smamba']:.2f} vs Champ={champ_val_mae}, "
            f"Cov={candidate_meta['aci_coverage_pct']:.2f}%, WAPE={candidate_meta['val_wape_smamba']:.2f}%)"
        )

    conn = _pg_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                if promoted:
                    cur.execute(
                        "UPDATE ml_model_registry SET is_champion = FALSE, status = 'ARCHIVED' WHERE is_champion = TRUE"
                    )
                cur.execute(
                    """
                    INSERT INTO ml_model_registry (
                        model_version, model_name, run_id, train_start_date, train_end_date,
                        calib_hours, val_hours, val_mae_smamba, val_rmse_smamba, val_wape_smamba,
                        val_mae_itransformer, val_mae_xgboost, aci_coverage_pct, aci_mpiw_mw,
                        s3_uri, status, is_champion, promotion_note
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (model_version) DO UPDATE SET
                        status = EXCLUDED.status,
                        is_champion = EXCLUDED.is_champion,
                        promotion_note = EXCLUDED.promotion_note
                    """,
                    (
                        candidate_meta["model_version"],
                        "smamba_ensemble_v2",
                        run_id,
                        candidate_meta["train_start_date"],
                        candidate_meta["train_end_date"],
                        candidate_meta["calib_hours"],
                        candidate_meta["val_hours"],
                        candidate_meta["val_mae_smamba"],
                        candidate_meta["val_rmse_smamba"],
                        candidate_meta["val_wape_smamba"],
                        candidate_meta["val_mae_itransformer"],
                        candidate_meta["val_mae_xgboost"],
                        candidate_meta["aci_coverage_pct"],
                        candidate_meta["aci_mpiw_mw"],
                        candidate_meta["s3_uri"],
                        "CHAMPION" if promoted else "REJECTED",
                        promoted,
                        note,
                    ),
                )
                if promoted:
                    for src_tbl in ("iceberg.gold.fact_load_hourly", "iceberg.gold.fact_weather_hourly", "iceberg.gold.fact_generation_power_hourly"):
                        cur.execute(
                            """
                            INSERT INTO data_lineage (run_id, dag_id, task_id, source_name, source_layer, target_name, target_layer, transformation_name)
                            VALUES (%s, 'ml_retrain_pipeline', 'champion_challenger_gate', %s, 'GOLD', 's3://warehouse/ml_models/champion', 'ML_MODEL', 'mlops_pipeline.py:v2_retrain')
                            ON CONFLICT DO NOTHING
                            """,
                            (run_id, src_tbl),
                        )
                else:
                    cur.execute(
                        """
                        INSERT INTO alert_event (dag_id, task_id, run_id, dataset_name, alert_type, severity, status, message, notification_status)
                        VALUES ('ml_retrain_pipeline', 'champion_challenger_gate', %s, 'smamba_ensemble_v2', 'ML_CHALLENGER_REJECTED', 'WARNING', 'OPEN', %s, 'LOGGED')
                        """,
                        (run_id, note),
                    )
    finally:
        conn.close()

    print(f"[MLOps] Gate decision: promoted={promoted} | {note}", flush=True)
    return {"promoted": promoted, "note": note, "model_version": candidate_meta["model_version"]}


def run_inference_and_publish_gold(run_id="manual", feature_s3_key=None, start_date="2026-07-01"):
    _ensure_ml_tables()
    if feature_s3_key is None:
        feature_meta = build_sync_feature_store(run_id=run_id)
        feature_s3_key = feature_meta["s3_key"]

    df = _load_feature_df(feature_s3_key)
    bundle = _load_bundle_from_s3("ml_models/champion")
    model_version = bundle["metadata"]["model_version"]

    eval_mask = df["datetime"] >= pd.Timestamp(start_date)
    start_idx = int(np.where(eval_mask.values)[0][0])
    start_idx = max(start_idx, LOOKBACK)
    n_total = len(df)

    df_eval = df.iloc[start_idx:].copy().reset_index(drop=True)
    raw_seq_e = _prepare_raw_seq(df, bundle["scaler"])
    p_sm = _predict_torch_lazy(bundle["smamba"], raw_seq_e, start_idx, n_total)
    p_it = _predict_torch_lazy(bundle["itransformer"], raw_seq_e, start_idx, n_total)
    p_xgb = df_eval["load_national_lag1"].values + bundle["xgboost"].predict(df_eval[STD_FEATURES].values)

    y_eval = df_eval["load_national_raw"].values
    eval_hours = df_eval["datetime"].dt.hour.values
    radii, cov_all, mpiw_all = _run_hour_aci_from_state(
        bundle["aci"]["sigma_h"], bundle["aci"]["init_norm_window"], y_eval, p_sm, eval_hours
    )

    naive_arr = df_eval["load_national_naive_week"].to_numpy(dtype=np.float64)
    naive_arr = np.where(np.isnan(naive_arr), y_eval, naive_arr)

    out = pd.DataFrame(
        {
            "datetime": df_eval["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S"),
            "date_value": df_eval["datetime"].dt.strftime("%Y-%m-%d"),
            "hour_of_day": df_eval["datetime"].dt.hour.astype(int),
            "hour_str": df_eval["datetime"].dt.strftime("%H:00"),
            "load_actual": np.round(y_eval, 1),
            "load_pred_smamba": np.round(p_sm, 1),
            "load_pred_itransformer": np.round(p_it, 1),
            "load_pred_xgb": np.round(p_xgb, 1),
            "load_pred_naive": np.round(naive_arr, 1),
            "conformal_lower_90": np.round(np.maximum(0.0, p_sm - radii), 1),
            "conformal_upper_90": np.round(p_sm + radii, 1),
            "conformal_radius_90": np.round(radii, 1),
            "err_smamba": np.round(np.abs(y_eval - p_sm), 1),
            "err_itransformer": np.round(np.abs(y_eval - p_it), 1),
            "err_xgb": np.round(np.abs(y_eval - p_xgb), 1),
            "err_naive": np.round(np.abs(y_eval - naive_arr), 1),
            "net_load_actual": np.round(df_eval["net_load_actual"].values, 1),
            "net_load_pred_smamba": np.round(p_sm - df_eval["p_solar_total"].values - df_eval["p_wind"].values, 1),
            "p_coal": np.round(df_eval["p_coal"].values, 1),
            "p_hydro": np.round(df_eval["p_hydro"].values, 1),
            "p_gas": np.round(df_eval["p_gas_total"].values, 1),
            "p_solar": np.round(df_eval["p_solar_total"].values, 1),
            "p_wind": np.round(df_eval["p_wind"].values, 1),
            "p_others": np.round(df_eval["p_others"].values, 1),
            "p_total_gen": np.round(df_eval["gen_total"].values, 1),
            "wx_temp_c": np.round(df_eval["wx_temp_c"].values, 1),
            "wx_solar_rad_wm2": np.round(df_eval["wx_solar_rad_wm2"].values, 1),
        }
    )

    trino_execute("DROP TABLE IF EXISTS iceberg.gold.fact_ml_day_ahead_dispatch")
    trino_execute(
        """
        CREATE TABLE iceberg.gold.fact_ml_day_ahead_dispatch (
            datetime VARCHAR,
            date_value DATE,
            hour_of_day INTEGER,
            hour_str VARCHAR,
            load_actual DOUBLE,
            load_pred_smamba DOUBLE,
            load_pred_itransformer DOUBLE,
            load_pred_xgb DOUBLE,
            load_pred_naive DOUBLE,
            conformal_lower_90 DOUBLE,
            conformal_upper_90 DOUBLE,
            conformal_radius_90 DOUBLE,
            err_smamba DOUBLE,
            err_itransformer DOUBLE,
            err_xgb DOUBLE,
            err_naive DOUBLE,
            net_load_actual DOUBLE,
            net_load_pred_smamba DOUBLE,
            p_coal DOUBLE,
            p_hydro DOUBLE,
            p_gas DOUBLE,
            p_solar DOUBLE,
            p_wind DOUBLE,
            p_others DOUBLE,
            p_total_gen DOUBLE,
            wx_temp_c DOUBLE,
            wx_solar_rad_wm2 DOUBLE
        )
        """
    )

    batch_size = 400
    for s_idx in range(0, len(out), batch_size):
        chunk = out.iloc[s_idx : s_idx + batch_size]
        vals = []
        for row in chunk.itertuples(index=False):
            vals.append(
                f"('{row.datetime}', DATE '{row.date_value}', {row.hour_of_day}, '{row.hour_str}', "
                f"{row.load_actual}, {row.load_pred_smamba}, {row.load_pred_itransformer}, "
                f"{row.load_pred_xgb}, {row.load_pred_naive}, "
                f"{row.conformal_lower_90}, {row.conformal_upper_90}, {row.conformal_radius_90}, "
                f"{row.err_smamba}, {row.err_itransformer}, {row.err_xgb}, {row.err_naive}, "
                f"{row.net_load_actual}, {row.net_load_pred_smamba}, "
                f"{row.p_coal}, {row.p_hydro}, {row.p_gas}, {row.p_solar}, {row.p_wind}, "
                f"{row.p_others}, {row.p_total_gen}, {row.wx_temp_c}, {row.wx_solar_rad_wm2})"
            )
        trino_execute(f"INSERT INTO iceberg.gold.fact_ml_day_ahead_dispatch VALUES {', '.join(vals)}")

    trino_execute(
        """
        CREATE OR REPLACE VIEW iceberg.gold.v_ml_day_ahead_dispatch AS
        SELECT
            datetime,
            date_value,
            hour_of_day,
            hour_str,
            load_actual AS phu_tai_thuc_te_mw,
            load_pred_smamba AS du_bao_smamba_mw,
            load_pred_itransformer AS du_bao_itransformer_mw,
            load_pred_xgb AS du_bao_xgboost_mw,
            load_pred_naive AS kinh_nghiem_tuan_truoc_mw,
            conformal_lower_90 AS gioi_han_duoi_90_mw,
            conformal_upper_90 AS gioi_han_tren_90_mw,
            conformal_radius_90 AS ban_kinh_conformal_90_mw,
            err_smamba AS sai_so_smamba_mw,
            err_itransformer AS sai_so_itransformer_mw,
            err_xgb AS sai_so_xgboost_mw,
            err_naive AS sai_so_naive_mw,
            net_load_actual AS phu_tai_rong_thuc_te_mw,
            net_load_pred_smamba AS phu_tai_rong_du_bao_mw,
            p_coal AS npt_nhiet_dien_than_mw,
            p_hydro AS npt_thuy_dien_mw,
            p_gas AS npt_tua_bin_khi_mw,
            p_solar AS npt_dien_mat_troi_mw,
            p_wind AS npt_dien_gio_mw,
            p_others AS npt_nguon_khac_mw,
            p_total_gen AS tong_phat_he_thong_mw,
            wx_temp_c AS nhiet_do_c,
            wx_solar_rad_wm2 AS buc_xa_wm2
        FROM iceberg.gold.fact_ml_day_ahead_dispatch
        """
    )

    last_w = min(168, len(out))
    tail_y = y_eval[-last_w:]
    tail_p = p_sm[-last_w:]
    tail_rad = radii[-last_w:]
    m_7d = _calc_metrics(tail_y, tail_p)
    cov_7d = float(np.mean((tail_y >= tail_p - tail_rad) & (tail_y <= tail_p + tail_rad)) * 100.0)
    mpiw_7d = float(np.mean(2.0 * tail_rad))
    eval_date = out["date_value"].iloc[-1]

    reasons = []
    if m_7d["mae"] > DRIFT_MAE_THRESHOLD:
        reasons.append(f"MAE_7d={m_7d['mae']:.1f} MW > {DRIFT_MAE_THRESHOLD:.0f} MW")
    if cov_7d < DRIFT_COV_MIN or cov_7d > DRIFT_COV_MAX:
        reasons.append(f"Coverage_7d={cov_7d:.1f}% outside [{DRIFT_COV_MIN:.0f}%, {DRIFT_COV_MAX:.0f}%]")
    drift_detected = len(reasons) > 0
    drift_reason = "; ".join(reasons) if reasons else "OK"

    conn = _pg_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ml_drift_metrics (
                        eval_date, model_version, window_hours,
                        mae_7d, rmse_7d, wape_7d, aci_coverage_7d, aci_mpiw_7d,
                        drift_detected, drift_reason
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (eval_date) DO UPDATE SET
                        model_version = EXCLUDED.model_version,
                        mae_7d = EXCLUDED.mae_7d,
                        rmse_7d = EXCLUDED.rmse_7d,
                        wape_7d = EXCLUDED.wape_7d,
                        aci_coverage_7d = EXCLUDED.aci_coverage_7d,
                        aci_mpiw_7d = EXCLUDED.aci_mpiw_7d,
                        drift_detected = EXCLUDED.drift_detected,
                        drift_reason = EXCLUDED.drift_reason,
                        created_at = CURRENT_TIMESTAMP
                    """,
                    (
                        eval_date, model_version, last_w,
                        m_7d["mae"], m_7d["rmse"], m_7d["wape"], cov_7d, mpiw_7d,
                        drift_detected, drift_reason,
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO data_lineage (run_id, dag_id, task_id, source_name, source_layer, target_name, target_layer, transformation_name)
                    VALUES (%s, 'ml_daily_inference', 'publish_predictions', 's3://warehouse/ml_models/champion', 'ML_MODEL', 'iceberg.gold.fact_ml_day_ahead_dispatch', 'GOLD', 'mlops_pipeline.py:inference')
                    ON CONFLICT DO NOTHING
                    """,
                    (run_id,),
                )
                if drift_detected:
                    cur.execute(
                        """
                        INSERT INTO alert_event (dag_id, task_id, run_id, dataset_name, alert_type, severity, status, message, notification_status)
                        VALUES ('ml_daily_inference', 'publish_predictions', %s, 'smamba_ensemble_v2', 'ML_CONCEPT_DRIFT', 'WARNING', 'OPEN', %s, 'LOGGED')
                        """,
                        (run_id, f"Drift detected on {eval_date} ({model_version}): {drift_reason}"),
                    )
    finally:
        conn.close()

    summary = {
        "model_version": model_version,
        "rows_published": int(len(out)),
        "eval_date": eval_date,
        "overall_aci_cov_pct": round(cov_all, 2),
        "overall_aci_mpiw_mw": round(mpiw_all, 1),
        "mae_7d": round(m_7d["mae"], 2),
        "rmse_7d": round(m_7d["rmse"], 2),
        "wape_7d": round(m_7d["wape"], 2),
        "aci_coverage_7d": round(cov_7d, 2),
        "drift_detected": drift_detected,
        "drift_reason": drift_reason,
    }
    print(f"[MLOps] Published Gold predictions & drift metrics: {summary}", flush=True)
    return summary
