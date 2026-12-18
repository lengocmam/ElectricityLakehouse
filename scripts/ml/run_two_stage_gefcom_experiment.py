import os
import sys
import time
import math

os.environ["KMP_DUPLICATE_LIB_OK"] = "TRUE"
import torch
import torch.nn as nn
torch.set_num_threads(min(8, os.cpu_count() or 4))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import xgboost as xgb

sys.path.append(os.path.abspath("s4_3thuat_toan/code"))
from models import SMamba, iTransformer

OUT_DIR = "data_exports/ml_results"
os.makedirs(OUT_DIR, exist_ok=True)

SEEDS = [42, 101, 2024, 777, 999]
L_IT = 168
L_SM = 168

WX_6 = [
    "wx_temp_c", "wx_humidity_pct", "wx_solar_rad_wm2",
    "wx_wind_speed_ms", "wx_cloud_cover_pct", "wx_precip_mm"
]
CAL_7 = [
    "dow_cos", "dow_sin", "hour_cos", "hour_sin",
    "is_weekend", "month_cos", "month_sin"
]
EXOG_13 = CAL_7 + WX_6

XGB_16_M1 = [
    "dow_cos", "dow_sin", "hour_cos", "hour_sin", "is_weekend",
    "load_national_lag1", "load_national_lag2", "load_national_lag24",
    "month_cos", "month_sin", "wx_cloud_cover_pct", "wx_humidity_pct",
    "wx_precip_mm", "wx_solar_rad_wm2", "wx_temp_c", "wx_wind_speed_ms"
]
XGB_16_M0 = [
    f"{c}_lag1" if c in WX_6 else c for c in XGB_16_M1
]


def calc_metrics(y_true, y_pred):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    return {"MAE": mae, "RMSE": rmse, "WAPE%": wape, "R2": r2}


def diebold_mariano_hac(y_true, y_pred_a, y_pred_b, h=24):
    d = np.abs(y_true - y_pred_a) - np.abs(y_true - y_pred_b)
    n = len(d)
    d_mean = float(np.mean(d))
    gamma_0 = float(np.var(d, ddof=0))
    gamma_sum = 0.0
    for k in range(1, h + 1):
        gamma_k = float(np.mean((d[k:] - d_mean) * (d[:-k] - d_mean)))
        w = 1.0 - k / (h + 1.0)
        gamma_sum += 2.0 * w * gamma_k
    var_d = (gamma_0 + gamma_sum) / n
    std_d = math.sqrt(max(var_d, 1e-12))
    dm_stat = d_mean / std_d
    p_val = float(2.0 * (1.0 - stats.norm.cdf(abs(dm_stat))))
    return float(dm_stat), p_val, d_mean


def block_bootstrap_diff_mae(y_true, y_pred_a, y_pred_b, block_size=24, n_boot=1000, seed=42):
    rng = np.random.default_rng(seed)
    n = len(y_true)
    n_blocks = int(math.ceil(n / block_size))
    abs_a = np.abs(y_true - y_pred_a)
    abs_b = np.abs(y_true - y_pred_b)
    diff_arr = abs_a - abs_b
    diffs = np.empty(n_boot, dtype=np.float64)
    for b in range(n_boot):
        starts = rng.integers(0, n - block_size + 1, size=n_blocks)
        idx = np.concatenate([np.arange(s, s + block_size) for s in starts])[:n]
        diffs[b] = np.mean(diff_arr[idx])
    return float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))


def holm_adjust(p_values):
    m = len(p_values)
    order = np.argsort(p_values)
    adj = np.empty(m, dtype=np.float64)
    running_max = 0.0
    for rank, idx in enumerate(order):
        val = (m - rank) * p_values[idx]
        running_max = max(running_max, val)
        adj[idx] = min(running_max, 1.0)
    return adj.tolist()


def classify_outcome(delta, ci_lo, ci_hi, p_holm, ref_mae, margin_pct=0.01):
    delta_tol = margin_pct * ref_mae
    if ci_lo >= -delta_tol and ci_hi <= delta_tol:
        return "Tương đương thực tế"
    if delta < -delta_tol and p_holm < 0.05 and ci_hi < 0.0:
        return "Cải thiện thực tế"
    if delta > delta_tol and p_holm < 0.05 and ci_lo > 0.0:
        return "Tệ hơn thực tế"
    return "Chưa đủ bằng chứng kết luận"


def apply_physical_bounds(var_name, preds, hours_series, night_hours):
    out = np.asarray(preds, dtype=np.float64).copy()
    if var_name in ("wx_humidity_pct", "wx_cloud_cover_pct"):
        out = np.clip(out, 0.0, 100.0)
    elif var_name in ("wx_wind_speed_ms", "wx_precip_mm"):
        out = np.clip(out, 0.0, None)
    elif var_name == "wx_solar_rad_wm2":
        out = np.clip(out, 0.0, None)
        is_night = np.isin(hours_series.values, list(night_hours))
        out[is_night] = 0.0
    return out


def eval_batched(model, X_t, fut_t=None, batch_size=256):
    model.eval()
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_t), batch_size):
            xb = X_t[b : b + batch_size]
            if fut_t is not None:
                fb = fut_t[b : b + batch_size]
                preds.append(model(xb, fb))
            else:
                preds.append(model(xb))
    return torch.cat(preds, dim=0).cpu().numpy().flatten()


print("=" * 88, flush=True)
print("THỰC NGHIỆM KIẾN TRÚC 2 TẦNG (GEFCom2012 / NEDELLEC 2014 & FAY-RINGWOOD 2010)", flush=True)
print("=" * 88, flush=True)

df = pd.read_csv("data_exports/hourly_feature_store.csv")
df["datetime"] = pd.to_datetime(df["datetime"])
df = df.sort_values("datetime").reset_index(drop=True)

df["load_national_raw"] = df["load_national"].copy()
df["load_causal"] = df["load_national"].mask(df["load_national"] <= 0).ffill()
_tr_clean_mask = df["datetime"] <= pd.Timestamp("2026-04-16 23:00:00")
df["load_target_train_clean"] = np.where(_tr_clean_mask, df["load_causal"], df["load_national_raw"])

for lag in range(1, 25):
    df[f"load_national_lag{lag}"] = df["load_causal"].shift(lag)
for w in (6, 12, 24):
    df[f"load_rolling_mean_{w}h"] = df["load_causal"].shift(1).rolling(w).mean()
    df[f"load_rolling_std_{w}h"] = df["load_causal"].shift(1).rolling(w).std()

for c in WX_6:
    for lag in (1, 2, 3, 24, 48):
        df[f"{c}_lag{lag}"] = df[c].shift(lag)

df = df.bfill().reset_index(drop=True)

hr = df["datetime"].dt.hour.values
doy = df["datetime"].dt.dayofyear.values
harm_cols = []
for k in (1, 2, 3):
    df[f"h_sin_{k}"] = np.sin(2.0 * np.pi * k * hr / 24.0)
    df[f"h_cos_{k}"] = np.cos(2.0 * np.pi * k * hr / 24.0)
    harm_cols.extend([f"h_sin_{k}", f"h_cos_{k}"])
for k in (1, 2):
    df[f"y_sin_{k}"] = np.sin(2.0 * np.pi * k * doy / 365.25)
    df[f"y_cos_{k}"] = np.cos(2.0 * np.pi * k * doy / 365.25)
    harm_cols.extend([f"y_sin_{k}", f"y_cos_{k}"])

T_TRAIN_END = pd.Timestamp("2026-04-16 23:00:00")
T_CALIB_START = pd.Timestamp("2026-04-24 00:00:00")
T_CALIB_END = pd.Timestamp("2026-06-23 23:00:00")
T_TEST_START = pd.Timestamp("2026-07-01 00:00:00")
T_TEST_END = pd.Timestamp("2026-11-16 23:00:00")

mask_train = df["datetime"] <= T_TRAIN_END
mask_calib = (df["datetime"] >= T_CALIB_START) & (df["datetime"] <= T_CALIB_END)
mask_test = (df["datetime"] >= T_TEST_START) & (df["datetime"] <= T_TEST_END)

df_train = df[mask_train].copy().reset_index(drop=True)
df_calib = df[mask_calib].copy().reset_index(drop=True)
df_test = df[mask_test].copy().reset_index(drop=True)

print(f"Phân hoạch: Train={len(df_train):,}h | Calib={len(df_calib):,}h | Test={len(df_test):,}h", flush=True)

train_hours = df_train["datetime"].dt.hour
night_hours = sorted(
    int(h) for h in range(24)
    if df_train.loc[train_hours == h, "wx_solar_rad_wm2"].max() <= 1e-6
)
print(f"Giờ ban đêm rút từ Final Train (solar max == 0): {night_hours}", flush=True)


print("\n" + "-" * 88, flush=True)
print("BƯỚC 1 (TẦNG 1): DỰ BÁO 6 BIẾN KHÍ TƯỢNG GIỜ t CHỈ TỪ LỊCH SỬ <= t-1", flush=True)
print("-" * 88, flush=True)

weather_quality_rows = []
selected_stage1_method = {}
df_wx_hat_all = pd.DataFrame(index=df.index)

n_tr_s1 = len(df_train)
n_val_s1 = int(n_tr_s1 * 0.1)
df_s1_tr = df_train.iloc[:-n_val_s1]
df_s1_val = df_train.iloc[-n_val_s1:]

hours_all = df["datetime"].dt.hour
hours_cal = df_calib["datetime"].dt.hour
hours_tst = df_test["datetime"].dt.hour

for var in WX_6:
    y_all = df[var].values
    y_cal = df_calib[var].values
    y_tst = df_test[var].values

    p_pers_cal = df_calib[f"{var}_lag1"].values
    p_pers_tst = df_test[f"{var}_lag1"].values

    ridge_harm = Ridge(alpha=1.0)
    ridge_harm.fit(df_train[harm_cols].values, df_train[var].values)
    mu_all = ridge_harm.predict(df[harm_cols].values)
    res_all = y_all - mu_all

    AR_P = 24
    R_lags = np.column_stack([pd.Series(res_all).shift(k).bfill().values for k in range(1, AR_P + 1)])
    R_tr = R_lags[mask_train.values]
    y_res_tr = res_all[mask_train.values]
    ar_model = Ridge(alpha=1e-2)
    ar_model.fit(R_tr, y_res_tr)

    p_har_all = mu_all + ar_model.predict(R_lags)
    p_har_all = apply_physical_bounds(var, p_har_all, hours_all, night_hours)
    p_har_cal = p_har_all[mask_calib.values]
    p_har_tst = p_har_all[mask_test.values]

    own_lags = [f"{var}_lag{k}" for k in (1, 2, 3, 24, 48)]
    cross_lags = [f"{oc}_lag1" for oc in WX_6 if oc != var]
    s1_feats = own_lags + cross_lags + CAL_7

    m_s1 = xgb.XGBRegressor(
        n_estimators=600, learning_rate=0.03, max_depth=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        random_state=42, n_jobs=-1
    )
    m_s1.fit(
        df_s1_tr[s1_feats].values, df_s1_tr[var].values,
        eval_set=[(df_s1_val[s1_feats].values, df_s1_val[var].values)],
        verbose=False
    )
    p_xgb_all = m_s1.predict(df[s1_feats].values)
    p_xgb_all = apply_physical_bounds(var, p_xgb_all, hours_all, night_hours)
    p_xgb_cal = p_xgb_all[mask_calib.values]
    p_xgb_tst = p_xgb_all[mask_test.values]

    m_pers_cal = calc_metrics(y_cal, p_pers_cal)
    m_har_cal = calc_metrics(y_cal, p_har_cal)
    m_xgb_cal = calc_metrics(y_cal, p_xgb_cal)

    if m_xgb_cal["MAE"] <= m_har_cal["MAE"]:
        chosen = "XGBoost_S1"
        df_wx_hat_all[var] = p_xgb_all
    else:
        chosen = "Harmonic_AR24"
        df_wx_hat_all[var] = p_har_all
    selected_stage1_method[var] = chosen

    for m_name, pc, pt in [
        ("Persistence_lag1", p_pers_cal, p_pers_tst),
        ("Harmonic_AR24", p_har_cal, p_har_tst),
        ("XGBoost_S1", p_xgb_cal, p_xgb_tst),
    ]:
        mc = calc_metrics(y_cal, pc)
        mt = calc_metrics(y_tst, pt)
        weather_quality_rows.append({
            "weather_var": var,
            "stage1_model": m_name,
            "selected_by_calib": (m_name == chosen),
            "calib_MAE": round(mc["MAE"], 4),
            "calib_RMSE": round(mc["RMSE"], 4),
            "calib_R2": round(mc["R2"], 4),
            "test_MAE": round(mt["MAE"], 4),
            "test_RMSE": round(mt["RMSE"], 4),
            "test_R2": round(mt["R2"], 4),
        })

    print(
        f"  * {var:<20} | Calib MAE: Pers={m_pers_cal['MAE']:.3f}, "
        f"HarmAR={m_har_cal['MAE']:.3f}, XGB={m_xgb_cal['MAE']:.3f} -> CHỌN: {chosen}",
        flush=True
    )

df_wx_quality = pd.DataFrame(weather_quality_rows)
wx_csv = os.path.join(OUT_DIR, "two_stage_weather_quality.csv")
df_wx_quality.to_csv(wx_csv, index=False, encoding="utf-8-sig")
print(f">>> Đã lưu chất lượng Tầng 1: {wx_csv}", flush=True)


print("\n" + "-" * 88, flush=True)
print("BƯỚC 2 (TẦNG 2): HUẤN LUYỆN 3 MÔ HÌNH x 5 SEEDS (M0, M1 ORACLE, TWO-STAGE EX-ANTE)", flush=True)
print("-" * 88, flush=True)

y_test = df_test["load_national_raw"].values
assert int(np.sum(y_test <= 0)) == 1, "y_test phải giữ nguyên 100% nguyên bản!"

df_test_twostage = df_test.copy()
for c in WX_6:
    df_test_twostage[c] = df_wx_hat_all.loc[mask_test, c].values

preds_store = {
    m: {"M0_PurePast": {}, "M1_Oracle": {}, "TwoStage_ExAnte": {}}
    for m in ("XGBoost_16", "iTransformer_14", "SMamba_14")
}
per_seed_rows = []

print("\n>>> [1/3] XGBoost (16 biến chuẩn — Diff-1 d=6, lr=0.05, mcw=5)...", flush=True)
n_tr = len(df_train)
n_val = int(n_tr * 0.1)
df_tr_in = df_train.iloc[:-n_val]
df_val_in = df_train.iloc[-n_val:]

y_tr_d1 = df_tr_in["load_causal"].values - df_tr_in["load_national_lag1"].values
y_val_d1 = df_val_in["load_causal"].values - df_val_in["load_national_lag1"].values

for s in SEEDS:
    m0 = xgb.XGBRegressor(
        n_estimators=1500, learning_rate=0.05, max_depth=6, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        tree_method="hist", random_state=s, n_jobs=-1
    )
    m0.fit(
        df_tr_in[XGB_16_M0].values, y_tr_d1,
        eval_set=[(df_val_in[XGB_16_M0].values, y_val_d1)],
        verbose=False
    )
    p_m0 = df_test["load_national_lag1"].values + m0.predict(df_test[XGB_16_M0].values)

    m1 = xgb.XGBRegressor(
        n_estimators=1500, learning_rate=0.05, max_depth=6, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        tree_method="hist", random_state=s, n_jobs=-1
    )
    m1.fit(
        df_tr_in[XGB_16_M1].values, y_tr_d1,
        eval_set=[(df_val_in[XGB_16_M1].values, y_val_d1)],
        verbose=False
    )
    p_m1 = df_test["load_national_lag1"].values + m1.predict(df_test[XGB_16_M1].values)
    p_ts = df_test["load_national_lag1"].values + m1.predict(df_test_twostage[XGB_16_M1].values)

    preds_store["XGBoost_16"]["M0_PurePast"][s] = p_m0
    preds_store["XGBoost_16"]["M1_Oracle"][s] = p_m1
    preds_store["XGBoost_16"]["TwoStage_ExAnte"][s] = p_ts

    for mode, p in [("M0_PurePast", p_m0), ("M1_Oracle", p_m1), ("TwoStage_ExAnte", p_ts)]:
        mt = calc_metrics(y_test, p)
        per_seed_rows.append({"model": "XGBoost_16", "mode": mode, "seed": s, **mt})

    print(
        f"  Seed {s:4d} | M0={calc_metrics(y_test, p_m0)['MAE']:.2f} | "
        f"M1(Oracle)={calc_metrics(y_test, p_m1)['MAE']:.2f} | "
        f"TwoStage={calc_metrics(y_test, p_ts)['MAE']:.2f} MW",
        flush=True
    )


scaler_wx_fut = StandardScaler()
scaler_wx_fut.fit(df_train[WX_6].values)
wx_true_norm_all = scaler_wx_fut.transform(df[WX_6].values).astype(np.float32)
wx_hat_norm_all = scaler_wx_fut.transform(df_wx_hat_all[WX_6].values).astype(np.float32)

N_all = len(df)


def build_seq_tensors(channel_list, L_val):
    exog = [c for c in channel_list if c != "load_causal"]
    sc = StandardScaler()
    sc.fit(df_train[exog].values)
    df_n = df.copy()
    df_n[exog] = sc.transform(df[exog].values)
    raw = df_n[channel_list].values.astype(np.float32)
    y_target_series = df["load_target_train_clean"].values.astype(np.float32)
    F_num = len(channel_list)
    X_all = np.zeros((N_all - L_val, L_val, F_num), dtype=np.float32)
    y_all = np.zeros((N_all - L_val, 1), dtype=np.float32)
    ts_a = df["datetime"].iloc[L_val:].reset_index(drop=True)
    for i in range(L_val, N_all):
        X_all[i - L_val] = raw[i - L_val : i]
        y_all[i - L_val, 0] = y_target_series[i]
    i_tr = np.where(ts_a <= T_TRAIN_END)[0]
    i_te = np.where((ts_a >= T_TEST_START) & (ts_a <= T_TEST_END))[0]
    fut_true = wx_true_norm_all[L_val:, None, :]
    fut_hat = wx_hat_norm_all[L_val:, None, :]
    return (
        torch.tensor(X_all[i_tr], dtype=torch.float32),
        torch.tensor(y_all[i_tr], dtype=torch.float32),
        torch.tensor(X_all[i_te], dtype=torch.float32),
        y_all[i_te].flatten(),
        torch.tensor(fut_true[i_tr], dtype=torch.float32),
        torch.tensor(fut_true[i_te], dtype=torch.float32),
        torch.tensor(fut_hat[i_te], dtype=torch.float32),
    )


SMAMBA_14_CHANNELS = ["load_causal"] + EXOG_13


def train_ssm(model, X_tr_t, y_tr_t, fut_t, epochs, lr, loss_fn, seed, warmup=True):
    torch.manual_seed(seed)
    np.random.seed(seed)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    if warmup:
        def lr_lambda(ep):
            if ep == 0:
                return 0.3
            return 0.5 * (1.0 + math.cos(math.pi * ep / max(epochs, 1)))
        sched = torch.optim.lr_scheduler.LambdaLR(opt, lr_lambda)
    else:
        sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    n_samples = len(X_tr_t)
    for _ in range(epochs):
        model.train()
        perm = torch.randperm(n_samples)
        for b in range(0, n_samples, 256):
            idx = perm[b : b + 256]
            opt.zero_grad()
            out = model(X_tr_t[idx], fut_t[idx]) if fut_t is not None else model(X_tr_t[idx])
            loss = loss_fn(out, y_tr_t[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
    return model


import json, shutil, subprocess, tempfile
from concurrent.futures import ThreadPoolExecutor

print("\n>>> [2-3/3] iTransformer (I10: L=168h, PreNorm, L1, 18ep) & S-Mamba (S7: L=168h, MSE, 8ep)...", flush=True)
X_tr_it, y_tr_it, X_te_it, y_te_chk, fut_tr_it, fut_te_true_it, fut_te_hat_it = build_seq_tensors(SMAMBA_14_CHANNELS, L_IT)
assert np.allclose(y_te_chk, y_test, atol=1e-2), "Lệch trục Test giữa XGBoost và mô hình chuỗi!"

ts_tmp = tempfile.mkdtemp(prefix="v2_twostage_workers_")
data_npz = os.path.join(ts_tmp, "data_14_L168.npz")
np.savez(
    data_npz,
    X_tr=X_tr_it.numpy(), y_tr=y_tr_it.numpy(), X_te=X_te_it.numpy(),
    fut_tr=fut_tr_it.numpy(), fut_te_true=fut_te_true_it.numpy(), fut_te_hat=fut_te_hat_it.numpy(),
)

ts_jobs = []
for s in SEEDS:
    for nf in (0, 6):
        ts_jobs.append(("iTransformer_14", nf, s, {
            "arch": "itransformer", "n_feat": 14, "lookback": L_IT, "d_model": 64, "n_layers": 2,
            "n_heads": 4, "dropout": 0.1, "n_future": nf, "anchor": "last", "norm_first": True,
            "loss": "L1", "lr": 0.003, "epochs": 18, "seed": s,
            "data_npz": data_npz, "out_npz": os.path.join(ts_tmp, f"it_nf{nf}_{s}.npz"),
        }))
        ts_jobs.append(("SMamba_14", nf, s, {
            "arch": "smamba", "n_feat": 14, "lookback": L_SM, "d_model": 64, "n_layers": 2,
            "d_state": 16, "dropout": 0.1, "n_future": nf, "anchor": "last",
            "loss": "MSE", "lr": 0.005, "epochs": 8, "seed": s,
            "data_npz": data_npz, "out_npz": os.path.join(ts_tmp, f"sm_nf{nf}_{s}.npz"),
        }))


def _run_ts_worker(item):
    mname, nf, s, cfg = item
    cfg_p = os.path.join(ts_tmp, f"cfg_{mname}_nf{nf}_{s}.json")
    with open(cfg_p, "w", encoding="utf-8") as f:
        json.dump(cfg, f)
    res = subprocess.run([sys.executable, "scripts/ml/_dl_seed_worker.py", cfg_p], capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Worker {mname} nf={nf} seed={s} failed:\n{res.stderr}")
    out = np.load(cfg["out_npz"])
    dt = float(out["train_time_sec"][0])
    if nf == 0:
        p0 = out["pred_te"]
        print(f"  {mname:<15} Seed {s:4d} M0 ({dt:5.1f}s) | MAE={calc_metrics(y_test, p0)['MAE']:.2f} MW", flush=True)
        return mname, nf, s, {"M0": p0}
    p1 = out["pred_te_oracle"]
    pts = out["pred_te_twostage"]
    print(f"  {mname:<15} Seed {s:4d} M1/TS ({dt:5.1f}s) | M1={calc_metrics(y_test, p1)['MAE']:.2f} | TwoStage={calc_metrics(y_test, pts)['MAE']:.2f} MW", flush=True)
    return mname, nf, s, {"M1": p1, "TS": pts}


ts_done = {}
with ThreadPoolExecutor(max_workers=3) as pool:
    for mname, nf, s, d in pool.map(_run_ts_worker, ts_jobs):
        ts_done[(mname, nf, s)] = d

for mname in ("iTransformer_14", "SMamba_14"):
    for s in SEEDS:
        p_m0 = ts_done[(mname, 0, s)]["M0"]
        p_m1 = ts_done[(mname, 6, s)]["M1"]
        p_ts = ts_done[(mname, 6, s)]["TS"]
        preds_store[mname]["M0_PurePast"][s] = p_m0
        preds_store[mname]["M1_Oracle"][s] = p_m1
        preds_store[mname]["TwoStage_ExAnte"][s] = p_ts
        for mode, p in [("M0_PurePast", p_m0), ("M1_Oracle", p_m1), ("TwoStage_ExAnte", p_ts)]:
            per_seed_rows.append({"model": mname, "mode": mode, "seed": s, **calc_metrics(y_test, p)})

shutil.rmtree(ts_tmp, ignore_errors=True)

df_per_seed = pd.DataFrame(per_seed_rows)
per_seed_csv = os.path.join(OUT_DIR, "two_stage_load_per_seed.csv")
df_per_seed.to_csv(per_seed_csv, index=False, encoding="utf-8-sig")


print("\n" + "=" * 88, flush=True)
print("BƯỚC 3: TỔNG HỢP BẢNG ĐỐI CHUẨN & KIỂM ĐỊNH THỐNG KÊ (5 SEEDS ENSEMBLE)", flush=True)
print("=" * 88, flush=True)

summary_rows = []
for model_name in ("XGBoost_16", "iTransformer_14", "SMamba_14"):
    ens = {
        mode: np.mean([preds_store[model_name][mode][s] for s in SEEDS], axis=0)
        for mode in ("M0_PurePast", "M1_Oracle", "TwoStage_ExAnte")
    }
    stats_by_mode = {}
    for mode in ("M0_PurePast", "M1_Oracle", "TwoStage_ExAnte"):
        sub = df_per_seed[(df_per_seed["model"] == model_name) & (df_per_seed["mode"] == mode)]
        stats_by_mode[mode] = {
            "MAE_mean": float(sub["MAE"].mean()),
            "MAE_std": float(sub["MAE"].std(ddof=1)),
            "RMSE_mean": float(sub["RMSE"].mean()),
            "RMSE_std": float(sub["RMSE"].std(ddof=1)),
            "WAPE_mean": float(sub["WAPE%"].mean()),
            "WAPE_std": float(sub["WAPE%"].std(ddof=1)),
            "R2_mean": float(sub["R2"].mean()),
            "R2_std": float(sub["R2"].std(ddof=1)),
            "seed_maes": sub.sort_values("seed")["MAE"].values,
        }

    comps = [
        ("M1_vs_M0", "M1_Oracle", "M0_PurePast"),
        ("TwoStage_vs_M0", "TwoStage_ExAnte", "M0_PurePast"),
        ("TwoStage_vs_M1_DeltaWeather", "TwoStage_ExAnte", "M1_Oracle"),
    ]
    raw_pvals = []
    comp_data = []
    for cname, ma, mb in comps:
        dm_stat, p_val, d_ens = diebold_mariano_hac(y_test, ens[ma], ens[mb], h=24)
        ci_lo, ci_hi = block_bootstrap_diff_mae(y_test, ens[ma], ens[mb], block_size=24, n_boot=1000, seed=42)
        delta_mean = stats_by_mode[ma]["MAE_mean"] - stats_by_mode[mb]["MAE_mean"]
        n_better = int(np.sum(stats_by_mode[ma]["seed_maes"] < stats_by_mode[mb]["seed_maes"]))
        raw_pvals.append(p_val)
        comp_data.append({
            "comp": cname, "ma": ma, "mb": mb,
            "delta_mean_MW": delta_mean,
            "delta_ens_MW": d_ens,
            "seeds_A_better": f"{n_better}/5",
            "DM_HAC_h24": dm_stat,
            "p_raw": p_val,
            "CI95_lo": ci_lo,
            "CI95_hi": ci_hi,
            "ref_mae": stats_by_mode[mb]["MAE_mean"],
        })

    p_holms = holm_adjust(raw_pvals)
    for cd, ph in zip(comp_data, p_holms):
        cd["p_holm"] = ph
        cd["verdict"] = classify_outcome(cd["delta_ens_MW"], cd["CI95_lo"], cd["CI95_hi"], ph, cd["ref_mae"], margin_pct=0.01)

    comp_map = {cd["comp"]: cd for cd in comp_data}

    print(f"\n--- {model_name} ---", flush=True)
    for mode in ("M0_PurePast", "M1_Oracle", "TwoStage_ExAnte"):
        st = stats_by_mode[mode]
        print(
            f"  {mode:<16}: MAE = {st['MAE_mean']:6.2f} ± {st['MAE_std']:5.2f} MW | "
            f"RMSE = {st['RMSE_mean']:7.2f} ± {st['RMSE_std']:5.2f} | "
            f"WAPE = {st['WAPE_mean']:4.2f} ± {st['WAPE_std']:4.2f}%",
            flush=True
        )
        row = {
            "model": model_name,
            "mode": mode,
            "MAE_mean_MW": round(st["MAE_mean"], 2),
            "MAE_std_MW": round(st["MAE_std"], 2),
            "RMSE_mean_MW": round(st["RMSE_mean"], 2),
            "RMSE_std_MW": round(st["RMSE_std"], 2),
            "WAPE_mean_pct": round(st["WAPE_mean"], 3),
            "WAPE_std_pct": round(st["WAPE_std"], 3),
            "R2_mean": round(st["R2_mean"], 4),
            "Delta_vs_M0_mean_MW": "",
            "Delta_weather_vs_Oracle_mean_MW": "",
            "DM_HAC_stat": "",
            "p_raw": "",
            "p_holm": "",
            "CI95_Bootstrap_MW": "",
            "seeds_better_count": "",
            "verdict_1pct_margin": "",
        }
        if mode == "M1_Oracle":
            c = comp_map["M1_vs_M0"]
            row.update({
                "Delta_vs_M0_mean_MW": round(c["delta_mean_MW"], 2),
                "DM_HAC_stat": round(c["DM_HAC_h24"], 3),
                "p_raw": round(c["p_raw"], 5),
                "p_holm": round(c["p_holm"], 5),
                "CI95_Bootstrap_MW": f"[{c['CI95_lo']:+.2f}, {c['CI95_hi']:+.2f}]",
                "seeds_better_count": c["seeds_A_better"],
                "verdict_1pct_margin": f"M1 vs M0: {c['verdict']}",
            })
        elif mode == "TwoStage_ExAnte":
            c0 = comp_map["TwoStage_vs_M0"]
            c1 = comp_map["TwoStage_vs_M1_DeltaWeather"]
            row.update({
                "Delta_vs_M0_mean_MW": round(c0["delta_mean_MW"], 2),
                "Delta_weather_vs_Oracle_mean_MW": round(c1["delta_mean_MW"], 2),
                "DM_HAC_stat": f"vsM0:{c0['DM_HAC_h24']:+.2f} | vsM1:{c1['DM_HAC_h24']:+.2f}",
                "p_raw": f"vsM0:{c0['p_raw']:.4f} | vsM1:{c1['p_raw']:.4f}",
                "p_holm": f"vsM0:{c0['p_holm']:.4f} | vsM1:{c1['p_holm']:.4f}",
                "CI95_Bootstrap_MW": f"vsM0:[{c0['CI95_lo']:+.2f},{c0['CI95_hi']:+.2f}] | vsM1:[{c1['CI95_lo']:+.2f},{c1['CI95_hi']:+.2f}]",
                "seeds_better_count": f"vsM0:{c0['seeds_A_better']} | vsM1:{c1['seeds_A_better']}",
                "verdict_1pct_margin": f"vsM0: {c0['verdict']} | vsM1: {c1['verdict']}",
            })
        summary_rows.append(row)

    for cd in comp_data:
        print(
            f"    [{cd['comp']:<27}] Δmean={cd['delta_mean_MW']:+6.2f} MW (ens {cd['delta_ens_MW']:+6.2f}) | "
            f"seeds={cd['seeds_A_better']} | DM={cd['DM_HAC_h24']:+5.2f} | p_holm={cd['p_holm']:.4f} | "
            f"CI95=[{cd['CI95_lo']:+6.2f}, {cd['CI95_hi']:+6.2f}] -> {cd['verdict']}",
            flush=True
        )

df_summary = pd.DataFrame(summary_rows)
bench_csv = os.path.join(OUT_DIR, "two_stage_load_benchmark.csv")
df_summary.to_csv(bench_csv, index=False, encoding="utf-8-sig")

print("\n" + "=" * 88, flush=True)
print(f"HOÀN TẤT! Đã xuất 3 file CSV độc lập trong {OUT_DIR}:", flush=True)
print(f"  1. {wx_csv}", flush=True)
print(f"  2. {bench_csv}", flush=True)
print(f"  3. {per_seed_csv}", flush=True)
print("=" * 88, flush=True)
