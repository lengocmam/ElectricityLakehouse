import os
import sys

os.environ['KMP_DUPLICATE_LIB_OK'] = 'TRUE'
import torch
import torch.nn as nn
torch.set_num_threads(min(8, os.cpu_count() or 4))

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', line_buffering=True)

import gc
import json
import time
import math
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
os.environ['MPLCONFIGDIR'] = os.path.join(OUT_DIR, '.mpl_cache')

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ARTIFACT_DIR = os.path.join("data_exports", "ml_results")

def calc_all_metrics(y_true, y_pred, y_train_naive):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    mape = float(np.mean(np.abs((y_true - y_pred) / np.maximum(y_true, 1e-6))) * 100.0)
    smape = float(np.mean(2.0 * np.abs(y_true - y_pred) / (np.abs(y_true) + np.abs(y_pred) + 1e-6)) * 100.0)
    mae_naive_train = float(np.mean(np.abs(np.diff(y_train_naive))))
    mase = float(mae / max(mae_naive_train, 1e-6))
    return {
        "MAE": mae, "RMSE": rmse, "WAPE%": wape, "R2": r2,
        "MAPE%": mape, "sMAPE%": smape, "MASE": mase
    }

def diebold_mariano_test(y_true, y_pred1, y_pred2, h=24, loss='mae'):
    e1 = y_true - y_pred1
    e2 = y_true - y_pred2
    d = (np.abs(e1) - np.abs(e2)) if loss == 'mae' else (e1**2 - e2**2)
    n = len(d)
    d_mean = np.mean(d)

    gamma_0 = np.var(d, ddof=0)
    gamma_sum = 0.0
    for k in range(1, h + 1):
        gamma_k = np.mean((d[k:] - d_mean) * (d[:-k] - d_mean))
        weight = 1.0 - k / (h + 1.0)
        gamma_sum += 2.0 * weight * gamma_k

    var_d = (gamma_0 + gamma_sum) / n
    std_d = np.sqrt(max(var_d, 1e-12))
    dm_stat = d_mean / std_d
    p_val = 2.0 * (1.0 - stats.norm.cdf(np.abs(dm_stat)))
    return float(dm_stat), float(p_val), float(d_mean)

def block_bootstrap_ci(y_true, y_pred1, y_pred2, block_size=24, n_boot=1000, seed=42):
    np.random.seed(seed)
    n = len(y_true)
    n_blocks = int(np.ceil(n / block_size))

    diff_mae_dist = []
    diff_rmse_dist = []
    for _ in range(n_boot):
        start_indices = np.random.randint(0, n - block_size + 1, size=n_blocks)
        sample_indices = np.concatenate([np.arange(idx, idx + block_size) for idx in start_indices])[:n]
        yb = y_true[sample_indices]
        p1b = y_pred1[sample_indices]
        p2b = y_pred2[sample_indices]

        diff_mae_dist.append(np.mean(np.abs(yb - p1b)) - np.mean(np.abs(yb - p2b)))
        diff_rmse_dist.append(np.sqrt(np.mean((yb - p1b)**2)) - np.sqrt(np.mean((yb - p2b)**2)))

    return {
        "MAE_diff_mean": float(np.mean(diff_mae_dist)),
        "MAE_CI_95": [float(np.percentile(diff_mae_dist, 2.5)), float(np.percentile(diff_mae_dist, 97.5))],
        "RMSE_diff_mean": float(np.mean(diff_rmse_dist)),
        "RMSE_CI_95": [float(np.percentile(diff_rmse_dist, 2.5)), float(np.percentile(diff_rmse_dist, 97.5))]
    }

def calc_winkler_score(y_true, lower, upper, alpha):
    width = upper - lower
    under = (lower - y_true) * (y_true < lower)
    over = (y_true - upper) * (y_true > upper)
    score = width + (2.0 / alpha) * under + (2.0 / alpha) * over
    return float(np.mean(score))

def calc_acf(x, max_lag=24):
    n = len(x)
    x_mean = np.mean(x)
    var = np.var(x)
    acf_vals = []
    for lag in range(1, max_lag + 1):
        cov = np.sum((x[:n - lag] - x_mean) * (x[lag:] - x_mean)) / n
        acf_vals.append(float(cov / max(var, 1e-6)))
    return acf_vals

def eval_batched(model, X_tensor, batch_size=256):
    model.eval()
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_tensor), batch_size):
            preds.append(model(X_tensor[b : b + batch_size]))
    return torch.cat(preds, dim=0)

print("="*80, flush=True)
print("KHỞI CHẠY PIPELINE THỐNG NHẤT 100% SỐ LIỆU CHO MỤC 3.3", flush=True)
print("="*80, flush=True)

df = pd.read_csv("data_exports/hourly_feature_store.csv")
df['datetime'] = pd.to_datetime(df['datetime'])
df = df.sort_values('datetime').reset_index(drop=True)

T_FINAL_TRAIN_END = pd.Timestamp('2026-04-16 23:00:00')
T_CALIB_START     = pd.Timestamp('2026-04-24 00:00:00')
T_CALIB_END       = pd.Timestamp('2026-06-23 23:00:00')
T_TEST_START      = pd.Timestamp('2026-07-01 00:00:00')
T_TEST_END        = pd.Timestamp('2026-11-16 23:00:00')

df['load_national_raw'] = df['load_national'].copy()

n_zero_all = int((df['load_national'] <= 0).sum())
df['load_causal'] = df['load_national'].mask(df['load_national'] <= 0).ffill()
print(f"Causal SCADA Bad-Data Guard (LOCF): lọc {n_zero_all} giờ 0 MW trên luồng đầu vào lịch sử; giữ nguyên 100% y_calib & y_test gốc.", flush=True)

df['naive_pers'] = df['load_national_raw'].shift(1)
df['naive_week'] = df['load_national_raw'].shift(168)
df['naive_year'] = df['load_national_raw'].shift(8760)

for lag in range(1, 25):
    df[f'load_national_lag{lag}'] = df['load_causal'].shift(lag)
df['load_rolling_mean_6h']  = df['load_causal'].shift(1).rolling(6).mean()
df['load_rolling_std_6h']   = df['load_causal'].shift(1).rolling(6).std()
df['load_rolling_mean_12h'] = df['load_causal'].shift(1).rolling(12).mean()
df['load_rolling_std_12h']  = df['load_causal'].shift(1).rolling(12).std()
df['load_rolling_mean_24h'] = df['load_causal'].shift(1).rolling(24).mean()
df['load_rolling_std_24h']  = df['load_causal'].shift(1).rolling(24).std()
df = df.bfill()

tr_mask_full = df['datetime'] <= T_FINAL_TRAIN_END
df['load_target_train_clean'] = np.where(tr_mask_full, df['load_causal'], df['load_national_raw'])

df_train = df[df['datetime'] <= T_FINAL_TRAIN_END].copy().reset_index(drop=True)
df_calib = df[(df['datetime'] >= T_CALIB_START) & (df['datetime'] <= T_CALIB_END)].copy().reset_index(drop=True)
df_test  = df[(df['datetime'] >= T_TEST_START) & (df['datetime'] <= T_TEST_END)].copy().reset_index(drop=True)

y_train = df_train['load_causal'].values
y_calib = df_calib['load_national_raw'].values
y_test  = df_test['load_national_raw'].values
assert int(np.sum(y_test <= 0)) == 1, "Tập Test phải giữ nguyên 100% nguyên bản (kể cả 1 giờ 0 MW)!"

print(f"Dữ liệu: Train={len(df_train)}h | Calib={len(df_calib)}h | Test={len(df_test)}h (3,336h: ~4.5 tháng)")

std_features = [
    'dow_cos', 'dow_sin', 'hour_cos', 'hour_sin', 'is_weekend',
    'load_national_lag1', 'load_national_lag2', 'load_national_lag24',
    'month_cos', 'month_sin', 'wx_cloud_cover_pct', 'wx_humidity_pct',
    'wx_precip_mm', 'wx_solar_rad_wm2', 'wx_temp_c', 'wx_wind_speed_ms'
]

expanded_features = [c for c in std_features if not c.startswith('load_national_lag')] + \
                    [f'load_national_lag{l}' for l in range(1, 25)] + [
                        'load_rolling_mean_6h', 'load_rolling_std_6h',
                        'load_rolling_mean_12h', 'load_rolling_std_12h',
                        'load_rolling_mean_24h', 'load_rolling_std_24h'
                    ]

print(f"Số lượng đặc trưng: Standard={len(std_features)} | Expanded={len(expanded_features)} (Chính xác 43 đặc trưng!)")

SEEDS = [42, 101, 2024, 777, 999]

print("\n>>> BƯỚC 1: TÍNH TOÁN BASELINES:", flush=True)
scaler_ridge = StandardScaler()
X_tr_r = scaler_ridge.fit_transform(df_train[std_features].bfill().values)
X_te_r = scaler_ridge.transform(df_test[std_features].bfill().values)
ridge = Ridge(alpha=10.0)
ridge.fit(X_tr_r, y_train)
p_ridge = ridge.predict(X_te_r)

baselines_dict = {
    "Seasonal-Naive Năm (t-8760)": df_test['naive_year'].values,
    "Seasonal-Naive Tuần (t-168)": df_test['naive_week'].values,
    "Persistence (y_t-1)":         df_test['naive_pers'].values,
    "Ridge Regression (Tuyến tính)": p_ridge
}

baseline_metrics = {}
for name, p_val in baselines_dict.items():
    m = calc_all_metrics(y_test, p_val, y_train)
    baseline_metrics[name] = m
    print(f"  * {name:<30}: MAE={m['MAE']:8.2f} MW | RMSE={m['RMSE']:8.2f} MW | WAPE={m['WAPE%']:5.2f}% | R2={m['R2']:6.4f}")

print("\n>>> BƯỚC 2: HUẤN LUYỆN 5 SEEDS CHO XGBOOST (TỐI ƯU FOLD 2: DIFF-1 d=6, lr=0.05, mcw=5):", flush=True)
n_tr = len(df_train)
n_val = int(n_tr * 0.1)
df_tr_in = df_train.iloc[:-n_val]
df_val_in = df_train.iloc[-n_val:]

xgb_std_runs, xgb_lvl_runs, xgb_exp_runs, xgb_res_runs = [], [], [], []
xgb_std_preds, xgb_lvl_preds, xgb_exp_preds, xgb_res_preds = {}, {}, {}, {}
xgb_std_cal_preds = {}
xgb_std_times = []

y_tr_d1  = df_tr_in['load_causal'].values - df_tr_in['load_national_lag1'].values
y_val_d1 = df_val_in['load_causal'].values - df_val_in['load_national_lag1'].values

y_tr_res = df_tr_in['load_causal'].values - df_tr_in['load_national_lag24'].values
y_val_res = df_val_in['load_causal'].values - df_val_in['load_national_lag24'].values

for s in SEEDS:
    t0 = time.time()
    m_std = xgb.XGBRegressor(
        n_estimators=1500, learning_rate=0.05, max_depth=6, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        tree_method='hist', random_state=s, n_jobs=-1
    )
    m_std.fit(
        df_tr_in[std_features].values, y_tr_d1,
        eval_set=[(df_val_in[std_features].values, y_val_d1)],
        verbose=False
    )
    xgb_std_times.append(time.time() - t0)
    p_std = df_test['load_national_lag1'].values + m_std.predict(df_test[std_features].values)
    p_std_cal = df_calib['load_national_lag1'].values + m_std.predict(df_calib[std_features].values)
    xgb_std_preds[s] = p_std
    xgb_std_cal_preds[s] = p_std_cal
    xgb_std_runs.append(calc_all_metrics(y_test, p_std, y_train))

    m_lvl = xgb.XGBRegressor(
        n_estimators=1000, learning_rate=0.05, max_depth=4, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        tree_method='hist', random_state=s, n_jobs=-1
    )
    m_lvl.fit(
        df_tr_in[std_features].values, df_tr_in['load_causal'].values,
        eval_set=[(df_val_in[std_features].values, df_val_in['load_causal'].values)],
        verbose=False
    )
    p_lvl = m_lvl.predict(df_test[std_features].values)
    xgb_lvl_preds[s] = p_lvl
    xgb_lvl_runs.append(calc_all_metrics(y_test, p_lvl, y_train))

    m_exp = xgb.XGBRegressor(
        n_estimators=1500, learning_rate=0.05, max_depth=6, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        tree_method='hist', random_state=s, n_jobs=-1
    )
    m_exp.fit(
        df_tr_in[expanded_features].values, y_tr_d1,
        eval_set=[(df_val_in[expanded_features].values, y_val_d1)],
        verbose=False
    )
    p_exp = df_test['load_national_lag1'].values + m_exp.predict(df_test[expanded_features].values)
    xgb_exp_preds[s] = p_exp
    xgb_exp_runs.append(calc_all_metrics(y_test, p_exp, y_train))

    m_res = xgb.XGBRegressor(
        n_estimators=1500, learning_rate=0.05, max_depth=6, min_child_weight=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        tree_method='hist', random_state=s, n_jobs=-1
    )
    m_res.fit(
        df_tr_in[std_features].values, y_tr_res,
        eval_set=[(df_val_in[std_features].values, y_val_res)],
        verbose=False
    )
    p_res = df_test['load_national_lag24'].values + m_res.predict(df_test[std_features].values)
    xgb_res_preds[s] = p_res
    xgb_res_runs.append(calc_all_metrics(y_test, p_res, y_train))

print("\n>>> BƯỚC 3: HUẤN LUYỆN 5 SEEDS VỚI CẤU HÌNH TỐI ƯU V2 (iTransformer L=168h | S-Mamba L=168h):", flush=True)
L_IT = 168
L_SM = 168
exog_cols = [c for c in std_features if not c.startswith('load_national_lag')]
seq_cols_14 = ['load_causal'] + exog_cols
seq_cols_43 = (
    ['load_causal'] + exog_cols
    + [f'load_national_lag{lag}' for lag in range(2, 25)]
    + [
        'load_rolling_mean_6h', 'load_rolling_std_6h',
        'load_rolling_mean_12h', 'load_rolling_std_12h',
        'load_rolling_mean_24h', 'load_rolling_std_24h'
    ]
)

N_all = len(df)


def make_seq_tensors(channel_list, L_val):
    ex = [c for c in channel_list if c != 'load_causal']
    sc = StandardScaler()
    sc.fit(df_train[ex].values)
    df_n = df.copy()
    df_n[ex] = sc.transform(df[ex].values)
    raw = df_n[channel_list].values.astype(np.float32)
    y_target_series = df['load_target_train_clean'].values.astype(np.float32)
    F_n = len(channel_list)
    X_a = np.zeros((N_all - L_val, L_val, F_n), dtype=np.float32)
    y_a = np.zeros((N_all - L_val, 1), dtype=np.float32)
    ts_a = df['datetime'].iloc[L_val:].reset_index(drop=True)
    for i in range(L_val, N_all):
        X_a[i - L_val] = raw[i - L_val : i]
        y_a[i - L_val, 0] = y_target_series[i]
    i_tr = np.where(ts_a <= T_FINAL_TRAIN_END)[0]
    i_cal = np.where((ts_a >= T_CALIB_START) & (ts_a <= T_CALIB_END))[0]
    i_te = np.where((ts_a >= T_TEST_START) & (ts_a <= T_TEST_END))[0]
    assert np.allclose(y_a[i_te].flatten(), y_test, atol=1e-2), f"Lệch trục Test ở L={L_val}"
    assert np.allclose(y_a[i_cal].flatten(), y_calib, atol=1e-2), f"Lệch trục Calib ở L={L_val}"
    return (
        torch.tensor(X_a[i_tr], dtype=torch.float32),
        torch.tensor(y_a[i_tr], dtype=torch.float32),
        torch.tensor(X_a[i_cal], dtype=torch.float32),
        torch.tensor(X_a[i_te], dtype=torch.float32),
    )


X_tr_it14, y_tr_it14, X_cal_it14, X_te_it14 = make_seq_tensors(seq_cols_14, L_IT)
X_tr_it43, y_tr_it43, X_cal_it43, X_te_it43 = make_seq_tensors(seq_cols_43, L_IT)
X_tr_sm14, y_tr_sm14, X_cal_sm14, X_te_sm14 = X_tr_it14, y_tr_it14, X_cal_it14, X_te_it14


def train_seq_model(model, X_t, y_t, epochs, lr, loss_fn, seed, warmup=True):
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
    for _ in range(epochs):
        model.train()
        perm = torch.randperm(len(X_t))
        for b in range(0, len(perm), 256):
            idx = perm[b : b + 256]
            opt.zero_grad()
            loss = loss_fn(model(X_t[idx]), y_t[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
    return model


import subprocess, tempfile
from concurrent.futures import ThreadPoolExecutor

tmp_dir = tempfile.mkdtemp(prefix="v2_dl_workers_")
npz_it14 = os.path.join(tmp_dir, "data_it14.npz")
npz_it43 = os.path.join(tmp_dir, "data_it43.npz")
np.savez(npz_it14, X_tr=X_tr_it14.numpy(), y_tr=y_tr_it14.numpy(), X_cal=X_cal_it14.numpy(), X_te=X_te_it14.numpy())
np.savez(npz_it43, X_tr=X_tr_it43.numpy(), y_tr=y_tr_it43.numpy(), X_te=X_te_it43.numpy())

jobs = []
for s in SEEDS:
    jobs.append(("it14", s, {
        "arch": "itransformer", "n_feat": 14, "lookback": L_IT, "d_model": 64, "n_layers": 2,
        "n_heads": 4, "dropout": 0.1, "anchor": "last", "norm_first": True,
        "loss": "L1", "lr": 0.003, "epochs": 18, "seed": s,
        "data_npz": npz_it14, "out_npz": os.path.join(tmp_dir, f"out_it14_{s}.npz"),
    }))
    jobs.append(("it43", s, {
        "arch": "itransformer", "n_feat": 43, "lookback": L_IT, "d_model": 64, "n_layers": 2,
        "n_heads": 4, "dropout": 0.1, "anchor": "last", "norm_first": True,
        "loss": "L1", "lr": 0.003, "epochs": 18, "seed": s,
        "data_npz": npz_it43, "out_npz": os.path.join(tmp_dir, f"out_it43_{s}.npz"),
    }))
    jobs.append(("sm14", s, {
        "arch": "smamba", "n_feat": 14, "lookback": L_SM, "d_model": 64, "n_layers": 2,
        "d_state": 16, "dropout": 0.1, "anchor": "last",
        "loss": "MSE", "lr": 0.005, "epochs": 8, "seed": s,
        "data_npz": npz_it14, "out_npz": os.path.join(tmp_dir, f"out_sm14_{s}.npz"),
    }))


def launch_worker(item):
    tag, s, cfg = item
    cfg_path = os.path.join(tmp_dir, f"cfg_{tag}_{s}.json")
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)
    res = subprocess.run([sys.executable, "scripts/ml/_dl_seed_worker.py", cfg_path], capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Worker {tag} seed {s} failed:\n{res.stderr}")
    out = np.load(cfg["out_npz"])
    dt = float(out["train_time_sec"][0])
    p_te = out["pred_te"]
    p_cal = out["pred_cal"] if "pred_cal" in out else None
    m = calc_all_metrics(y_test, p_te, y_train)
    print(f"    {tag:<6} Seed {s:4d}: MAE = {m['MAE']:6.2f} MW | RMSE = {m['RMSE']:7.2f} | WAPE = {m['WAPE%']:.2f}% | Time = {dt:5.1f}s", flush=True)
    return tag, s, p_te, p_cal, dt, m


print("  >>> Khởi chạy song song 15 lượt học sâu (3 tiến trình đồng thời x 4 CPU threads)...", flush=True)
worker_results = {}
with ThreadPoolExecutor(max_workers=3) as pool:
    for tag, s, p_te, p_cal, dt, m in pool.map(launch_worker, jobs):
        worker_results[(tag, s)] = (p_te, p_cal, dt, m)

it14_runs, it43_runs, sm14_runs = [], [], []
it14_preds, it43_preds, sm14_preds = {}, {}, {}
it14_cal_preds, sm14_cal_preds = {}, {}
it14_times, it43_times, sm14_times = [], [], []

for s in SEEDS:
    p_te, p_cal, dt, m = worker_results[("it14", s)]
    it14_preds[s] = p_te; it14_cal_preds[s] = p_cal; it14_times.append(dt); it14_runs.append(m)
    p_te, _, dt, m = worker_results[("it43", s)]
    it43_preds[s] = p_te; it43_times.append(dt); it43_runs.append(m)
    p_te, p_cal, dt, m = worker_results[("sm14", s)]
    sm14_preds[s] = p_te; sm14_cal_preds[s] = p_cal; sm14_times.append(dt); sm14_runs.append(m)

import shutil as _shutil_tmp
_shutil_tmp.rmtree(tmp_dir, ignore_errors=True)


def summarize_5_seeds(runs_list):
    keys = ["MAE", "RMSE", "WAPE%", "R2", "MAPE%", "sMAPE%", "MASE"]
    out = {}
    for k in keys:
        v = [r[k] for r in runs_list]
        out[k] = {"mean": float(np.mean(v)), "std": float(np.std(v, ddof=1))}
    return out


sum_xgb_std = summarize_5_seeds(xgb_std_runs)
sum_xgb_lvl = summarize_5_seeds(xgb_lvl_runs)
sum_xgb_exp = summarize_5_seeds(xgb_exp_runs)
sum_xgb_res = summarize_5_seeds(xgb_res_runs)
sum_it14    = summarize_5_seeds(it14_runs)
sum_it43    = summarize_5_seeds(it43_runs)
sum_sm14    = summarize_5_seeds(sm14_runs)

print("\n>>> TỔNG HỢP 5 SEEDS MEAN ± STD (ddof=1, ĐỒNG BỘ CẢ 3 MÔ HÌNH TỐI ƯU V2):", flush=True)
for lbl, smry in [
    ("XGBoost Level v1 (16)",      sum_xgb_lvl),
    ("XGBoost Standard Diff1 (16)",sum_xgb_std),
    ("XGBoost Expanded Diff1 (43)",sum_xgb_exp),
    ("XGBoost Diff-24 (16)",       sum_xgb_res),
    ("iTransformer Standard (14)", sum_it14),
    ("iTransformer Expanded (43)", sum_it43),
    ("S-Mamba Standard (14)",      sum_sm14),
]:
    print(
        f"  * {lbl:<26}: MAE = {smry['MAE']['mean']:6.2f} ± {smry['MAE']['std']:5.2f} MW | "
        f"RMSE = {smry['RMSE']['mean']:7.2f} ± {smry['RMSE']['std']:5.2f} | "
        f"WAPE = {smry['WAPE%']['mean']:.2f} ± {smry['WAPE%']['std']:.2f}% | "
        f"R2 = {smry['R2']['mean']:.4f} ± {smry['R2']['std']:.4f}",
        flush=True,
    )

CAN_SEED = 42
p_xgb_can     = xgb_std_preds[CAN_SEED]
p_xgb_res_can = xgb_res_preds[CAN_SEED]
p_it_can      = it14_preds[CAN_SEED]
p_sm_can      = sm14_preds[CAN_SEED]

m_xgb_can = calc_all_metrics(y_test, p_xgb_can, y_train)
m_it_can  = calc_all_metrics(y_test, p_it_can, y_train)
m_sm_can  = calc_all_metrics(y_test, p_sm_can, y_train)

print(f"\n>>> CANONICAL RUN (SEED {CAN_SEED}) CHÍNH XÁC:", flush=True)
print(f"  * XGBoost      : MAE = {m_xgb_can['MAE']:.2f} MW | RMSE = {m_xgb_can['RMSE']:.2f} MW | WAPE = {m_xgb_can['WAPE%']:.2f}% | R2 = {m_xgb_can['R2']:.4f}")
print(f"  * iTransformer : MAE = {m_it_can['MAE']:.2f} MW | RMSE = {m_it_can['RMSE']:.2f} MW | WAPE = {m_it_can['WAPE%']:.2f}% | R2 = {m_it_can['R2']:.4f}")
print(f"  * S-Mamba      : MAE = {m_sm_can['MAE']:.2f} MW | RMSE = {m_sm_can['RMSE']:.2f} MW | WAPE = {m_sm_can['WAPE%']:.2f}% | R2 = {m_sm_can['R2']:.4f}")

print("\n>>> BƯỚC 4: KIỂM ĐỊNH THỐNG KÊ CẶP:", flush=True)
pairs = [
    ("S-Mamba vs iTransformer", p_sm_can, p_it_can),
    ("S-Mamba vs XGBoost", p_sm_can, p_xgb_can),
    ("iTransformer vs XGBoost", p_it_can, p_xgb_can),
    ("S-Mamba vs Persistence", p_sm_can, baselines_dict["Persistence (y_t-1)"]),
    ("iTransformer vs Persistence", p_it_can, baselines_dict["Persistence (y_t-1)"]),
    ("XGBoost vs Persistence", p_xgb_can, baselines_dict["Persistence (y_t-1)"]),
    ("iTransformer(43) vs iTransformer(14)", it43_preds[CAN_SEED], p_it_can),
]

stat_tests_results = {}
alpha_bonf = 0.05 / len(pairs)
for pair_name, p1, p2 in pairs:
    stat_mae, pval_mae, d_mae = diebold_mariano_test(y_test, p1, p2, h=24, loss='mae')
    stat_mse, pval_mse, d_mse = diebold_mariano_test(y_test, p1, p2, h=24, loss='mse')
    boot_ci = block_bootstrap_ci(y_test, p1, p2, block_size=24, n_boot=1000, seed=42)
    bonferroni_sig = pval_mae < alpha_bonf
    stat_tests_results[pair_name] = {
        "DM_MAE_stat": stat_mae, "p_val_MAE": pval_mae, "Delta_MAE_MW": d_mae,
        "DM_MSE_stat": stat_mse, "p_val_MSE": pval_mse, "Delta_MSE": d_mse,
        "Bonferroni_significant": bonferroni_sig,
        "Block_Bootstrap_95CI_MAE": boot_ci["MAE_CI_95"],
        "Block_Bootstrap_95CI_RMSE": boot_ci["RMSE_CI_95"]
    }
    bonf_str = f"Ý nghĩa (Bonferroni p < {alpha_bonf:.4f})" if bonferroni_sig else "Không ý nghĩa sau Bonferroni"
    print(f"  * {pair_name:<36}: DM={stat_mae:+6.2f} (p={pval_mae:.4f}) | ΔMAE={d_mae:+7.2f} MW | 95% CI=[{boot_ci['MAE_CI_95'][0]:+7.2f}, {boot_ci['MAE_CI_95'][1]:+7.2f}] MW | {bonf_str}", flush=True)

print("\n>>> BƯỚC 5: CHẨN ĐOÁN PHẦN DƯ VÀ ĐỘ LỆCH HỆ THỐNG:", flush=True)
res_diag = {}
for m_label, p_arr in [("XGBoost", p_xgb_can), ("iTransformer", p_it_can), ("S-Mamba", p_sm_can), ("XGBoost Residual", p_xgb_res_can)]:
    res = p_arr - y_test
    mean_err = float(np.mean(res))
    std_err  = float(np.std(res))
    calc_rmse = float(np.sqrt(mean_err**2 + std_err**2))
    res_diag[m_label] = {
        "Mean_Error_Bias_MW": mean_err,
        "Median_Error_MW": float(np.median(res)),
        "Std_Error_MW": std_err,
        "Calculated_RMSE_MW": calc_rmse,
        "Skewness": float(stats.skew(res)),
        "Kurtosis": float(stats.kurtosis(res)),
        "ACF_lag1": float(calc_acf(res, 1)[0]),
        "ACF_lag24": float(calc_acf(res, 24)[23])
    }
    print(f"  * {m_label:<18}: Bias = {mean_err:+7.2f} MW | Std = {std_err:7.2f} MW | sqrt(Bias^2+Std^2) = {calc_rmse:7.2f} MW | ACF(24) = {res_diag[m_label]['ACF_lag24']:.3f}", flush=True)

print("\n>>> BƯỚC 6: PHÂN TÍCH SAI SỐ THEO CÁC MỨC PHỤ TẢI:", flush=True)
q95_load = float(np.percentile(y_test, 95))
max_train_load = float(np.max(y_train))
max_test_load  = float(np.max(y_test))
print(f"  * Kiểm tra ngoại suy: Max Tải Train = {max_train_load:,.1f} MW | Max Tải Test = {max_test_load:,.1f} MW")

tiers = {
    "Low Load (< 35,000 MW)": y_test < 35000,
    "Medium Load (35,000 - 44,000 MW)": (y_test >= 35000) & (y_test <= 44000),
    "Peak Load (> 44,000 MW)": y_test > 44000,
    f"Top 5% Extreme Peak (>= {q95_load:,.0f} MW)": y_test >= q95_load,
    "Extrapolation (> 55,415 MW)": y_test > 55414.9,
}

load_tier_results = {}
for t_name, mask in tiers.items():
    sub_y = y_test[mask]
    load_tier_results[t_name] = {
        "samples": int(np.sum(mask)),
        "percentage%": float(np.sum(mask) / len(y_test) * 100.0),
        "XGBoost":          {"MAE": float(mean_absolute_error(sub_y, p_xgb_can[mask])),     "MAPE%": float(np.mean(np.abs((sub_y - p_xgb_can[mask])/sub_y)*100))},
        "XGBoost Residual": {"MAE": float(mean_absolute_error(sub_y, p_xgb_res_can[mask])), "MAPE%": float(np.mean(np.abs((sub_y - p_xgb_res_can[mask])/sub_y)*100))},
        "iTransformer":     {"MAE": float(mean_absolute_error(sub_y, p_it_can[mask])),      "MAPE%": float(np.mean(np.abs((sub_y - p_it_can[mask])/sub_y)*100))},
        "S-Mamba":          {"MAE": float(mean_absolute_error(sub_y, p_sm_can[mask])),      "MAPE%": float(np.mean(np.abs((sub_y - p_sm_can[mask])/sub_y)*100))}
    }
    print(f"  * {t_name:<35}: iTransformer MAE={load_tier_results[t_name]['iTransformer']['MAE']:6.2f} | S-Mamba MAE={load_tier_results[t_name]['S-Mamba']['MAE']:6.2f} | XGBoost MAE={load_tier_results[t_name]['XGBoost']['MAE']:6.2f}", flush=True)

print("\n>>> BƯỚC 7: HIỆU CHUẨN CONFORMAL TRÊN ĐÚNG CANONICAL PREDICTIONS:", flush=True)
p_cal_xgb = xgb_std_cal_preds[CAN_SEED]
p_cal_it  = it14_cal_preds[CAN_SEED]
p_cal_sm  = sm14_cal_preds[CAN_SEED]

cal_models_dict = {
    "XGBoost":      {"p_cal": p_cal_xgb, "p_test": p_xgb_can},
    "iTransformer": {"p_cal": p_cal_it,  "p_test": p_it_can},
    "S-Mamba":      {"p_cal": p_cal_sm,  "p_test": p_sm_can}
}

N_cal = len(y_calib)
cal_hours = df_calib['datetime'].dt.hour.values
test_hours = df_test['datetime'].dt.hour.values
target_alphas = [0.20, 0.10, 0.05]
conformal_marginal_results = {}

for m_name, d_pack in cal_models_dict.items():
    conformal_marginal_results[m_name] = {}
    cal_scores = np.abs(y_calib - d_pack["p_cal"])
    for alpha in target_alphas:
        cov_target = int((1.0 - alpha) * 100)
        q_level = min(1.0, np.ceil((N_cal + 1) * (1.0 - alpha)) / N_cal)
        q_val = float(np.quantile(cal_scores, q_level))
        lower_bound = d_pack["p_test"] - q_val
        upper_bound = d_pack["p_test"] + q_val
        emp_coverage = float(np.mean((y_test >= lower_bound) & (y_test <= upper_bound)) * 100.0)
        mpiw = float(2.0 * q_val)
        winkler = calc_winkler_score(y_test, lower_bound, upper_bound, alpha)
        conformal_marginal_results[m_name][f"target_{cov_target}"] = {
            "quantile_q_MW": q_val, "MPIW_MW": mpiw,
            "empirical_coverage%": emp_coverage, "winkler_score": winkler
        }
        print(f"  * {m_name:<12} ({cov_target}%): Coverage = {emp_coverage:5.2f}% | q = ±{q_val:6.1f} MW | MPIW = {mpiw:7.1f} MW | Winkler = {winkler:8.1f}", flush=True)

print("\n>>> TRIỂN KHAI ADAPTIVE ROLLING CONFORMAL (W=168h):", flush=True)
adaptive_results = {}
W = 168
for m_name, d_pack in cal_models_dict.items():
    adaptive_results[m_name] = {}
    cal_scores = np.abs(y_calib - d_pack["p_cal"])
    test_scores = np.abs(y_test - d_pack["p_test"])
    for alpha in target_alphas:
        cov_target = int((1.0 - alpha) * 100)
        history_scores = list(cal_scores[-W:])
        ad_covered, ad_widths, ad_winkler = [], [], []
        for t_idx in range(len(y_test)):
            curr_window = np.array(history_scores[-W:])
            q_ad = float(np.quantile(curr_window, min(1.0, np.ceil((len(curr_window)+1)*(1-alpha))/len(curr_window))))
            y_t, p_t = y_test[t_idx], d_pack["p_test"][t_idx]
            lo, hi = p_t - q_ad, p_t + q_ad
            ad_covered.append((y_t >= lo) and (y_t <= hi))
            ad_widths.append(2.0 * q_ad)
            ad_winkler.append((hi - lo) + (2.0/alpha)*(lo - y_t)*(y_t < lo) + (2.0/alpha)*(y_t - hi)*(y_t > hi))
            history_scores.append(test_scores[t_idx])
        emp_ad_cov = float(np.mean(ad_covered) * 100.0)
        mean_ad_mpiw = float(np.mean(ad_widths))
        mean_ad_wink = float(np.mean(ad_winkler))
        adaptive_results[m_name][f"target_{cov_target}"] = {
            "adaptive_coverage%": emp_ad_cov, "adaptive_MPIW_MW": mean_ad_mpiw, "winkler_score": mean_ad_wink
        }
        print(f"  * [Adaptive] {m_name:<12} ({cov_target}%): Coverage = {emp_ad_cov:5.2f}% | MPIW = {mean_ad_mpiw:7.1f} MW | Winkler = {mean_ad_wink:8.1f}", flush=True)

print("\n>>> TRIỂN KHAI HOUR-CONDITIONED LOCALLY-WEIGHTED ACI (Gibbs & Candès 2021 + Lei et al. 2018):", flush=True)
hour_aci_results = {}
hour_aci_sm_radii = None
gamma_aci = 0.005
for m_name, d_pack in cal_models_dict.items():
    hour_aci_results[m_name] = {}
    cal_scores = np.abs(y_calib - d_pack["p_cal"])
    test_scores = np.abs(y_test - d_pack["p_test"])
    sigma_h = np.array([max(float(np.mean(cal_scores[cal_hours == h])), 1.0) for h in range(24)])
    cal_norm_scores = cal_scores / sigma_h[cal_hours]
    test_norm_scores = test_scores / sigma_h[test_hours]
    for alpha in target_alphas:
        cov_target = int((1.0 - alpha) * 100)
        hist_norm = list(cal_norm_scores[-W:])
        alpha_t = alpha
        hc_covered, hc_widths, hc_winkler, hc_radii = [], [], [], []
        for t_idx in range(len(y_test)):
            win = np.array(hist_norm[-W:])
            q_lvl = float(np.clip(np.ceil((len(win) + 1) * (1.0 - alpha_t)) / len(win), 0.01, 1.0))
            q_norm = float(np.quantile(win, q_lvl))
            radius = q_norm * sigma_h[test_hours[t_idx]]
            y_t, p_t = y_test[t_idx], d_pack["p_test"][t_idx]
            lo, hi = p_t - radius, p_t + radius
            err_ind = 0.0 if ((y_t >= lo) and (y_t <= hi)) else 1.0
            hc_covered.append(err_ind == 0.0)
            hc_widths.append(2.0 * radius)
            hc_radii.append(radius)
            hc_winkler.append((hi - lo) + (2.0/alpha)*(lo - y_t)*(y_t < lo) + (2.0/alpha)*(y_t - hi)*(y_t > hi))
            alpha_t = float(np.clip(alpha_t + gamma_aci * (alpha - err_ind), 0.005, 0.5))
            hist_norm.append(test_norm_scores[t_idx])
        if m_name == "S-Mamba" and cov_target == 90:
            hour_aci_sm_radii = np.array(hc_radii)
        hour_aci_results[m_name][f"target_{cov_target}"] = {
            "hour_aci_coverage%": float(np.mean(hc_covered) * 100.0),
            "hour_aci_MPIW_MW": float(np.mean(hc_widths)),
            "winkler_score": float(np.mean(hc_winkler)),
            "mean_radius_MW": float(np.mean(hc_radii)),
            "min_hour_sigma_MW": round(float(sigma_h.min()), 1),
            "max_hour_sigma_MW": round(float(sigma_h.max()), 1),
        }
        print(
            f"  * [Hour-ACI] {m_name:<12} ({cov_target}%): Coverage = {hour_aci_results[m_name][f'target_{cov_target}']['hour_aci_coverage%']:5.2f}% | "
            f"MPIW = {hour_aci_results[m_name][f'target_{cov_target}']['hour_aci_MPIW_MW']:7.1f} MW | "
            f"Winkler = {hour_aci_results[m_name][f'target_{cov_target}']['winkler_score']:8.1f}",
            flush=True,
        )

n_params_it14 = sum(p.numel() for p in iTransformer(14, L_IT, 1, d_model=64, n_layers=2, n_heads=4, dropout=0.1, anchor="last", norm_first=True).parameters())
n_params_sm14 = sum(p.numel() for p in SMamba(14, L_SM, 1, d_model=64, n_layers=2, d_state=16, dropout=0.1, anchor="last").parameters())

full_unified_data = {
    "metadata": {
        "problem": "Dự báo phụ tải hệ thống điện 1 giờ tới (H=1) — Bộ 3 mô hình tối ưu V2 theo bài báo (XGBoost | iTransformer | S-Mamba)",
        "test_period": "01/07/2026 00:00 -> 16/11/2026 23:00 (3,336 giờ, ~4.5 tháng)",
        "seeds": SEEDS,
        "std_ddof": 1,
        "canonical_seed": CAN_SEED,
        "train_clean_zeros_interpolated": n_zero_all,
        "best_hyperparams": {
            "XGBoost": {"target_mode": "diff1 (y_t - y_{t-1})", "max_depth": 6, "learning_rate": 0.05, "min_child_weight": 5, "n_estimators": 1500, "early_stopping": 40},
            "iTransformer": {"lookback": L_IT, "d_model": 64, "n_layers": 2, "n_heads": 4, "anchor": "last", "norm_first": True, "lr": 0.003, "loss": "L1", "epochs": 18, "warmup": True},
            "S_Mamba": {"lookback": L_SM, "d_model": 64, "n_layers": 2, "d_state": 16, "anchor": "last", "lr": 0.005, "loss": "MSE", "epochs": 8, "warmup": True},
        },
        "param_count": {"iTransformer_14": n_params_it14, "S_Mamba_14": n_params_sm14},
        "avg_train_time_sec": {
            "XGBoost_16": round(float(np.mean(xgb_std_times)), 2),
            "iTransformer_14": round(float(np.mean(it14_times)), 2),
            "iTransformer_43": round(float(np.mean(it43_times)), 2),
            "S_Mamba_14": round(float(np.mean(sm14_times)), 2),
        }
    },
    "baselines": baseline_metrics,
    "multi_seed_summary": {
        "XGBoost_Level_v1": sum_xgb_lvl,
        "XGBoost_Standard": sum_xgb_std,
        "XGBoost_Expanded": sum_xgb_exp,
        "XGBoost_Residual": sum_xgb_res,
        "iTransformer_Standard": sum_it14,
        "iTransformer_Expanded": sum_it43,
        "S_Mamba_Standard": sum_sm14
    },
    "canonical_run": {
        "XGBoost": m_xgb_can,
        "iTransformer": m_it_can,
        "S_Mamba": m_sm_can
    },
    "statistical_tests": stat_tests_results,
    "residual_diagnostics": res_diag,
    "load_tier_analysis": load_tier_results,
    "conformal_marginal": conformal_marginal_results,
    "conformal_adaptive": adaptive_results,
    "conformal_hour_aci": hour_aci_results
}

json_path = os.path.join(OUT_DIR, "unified_academic_benchmark_results.json")
with open(json_path, 'w', encoding='utf-8') as f:
    json.dump(full_unified_data, f, ensure_ascii=False, indent=2)
print(f"\n>>> ĐÃ LƯU TẬP TIN JSON ĐỒNG NHẤT: {json_path}", flush=True)

df_canonical_preds = pd.DataFrame({
    'datetime': df_test['datetime'],
    'y_true': y_test,
    'pred_persistence': baselines_dict["Persistence (y_t-1)"],
    'pred_ridge': baselines_dict["Ridge Regression (Tuyến tính)"],
    'pred_xgboost': p_xgb_can,
    'pred_xgboost_residual': p_xgb_res_can,
    'pred_itransformer': p_it_can,
    'pred_smamba': p_sm_can
})
df_canonical_preds.to_csv("data_exports/ml_results/unified_test_predictions.csv", index=False)
print(">>> ĐÃ LƯU DỰ BÁO CANONICAL: data_exports/ml_results/unified_test_predictions.csv", flush=True)

import shutil
mask_aug = (df_test['datetime'] >= '2026-08-03 00:00:00') & (df_test['datetime'] <= '2026-08-09 23:00:00')
sub_dt = df_test.loc[mask_aug, 'datetime']
fig, ax = plt.subplots(figsize=(14, 5.5), dpi=200)
q90_sm = conformal_marginal_results["S-Mamba"]["target_90"]["quantile_q_MW"]
ax.fill_between(sub_dt, p_sm_can[mask_aug] - q90_sm, p_sm_can[mask_aug] + q90_sm,
                color='#27ae60', alpha=0.14, label=f'Dải tin cậy Conformal 90% S-Mamba (±{q90_sm:,.0f} MW)')
ax.plot(sub_dt, y_test[mask_aug], color='#111111', linewidth=2.2, label='Phụ tải thực tế (Actual)')
ax.plot(sub_dt, p_xgb_can[mask_aug], color='#e67e22', linestyle='--', linewidth=1.6, alpha=0.9, label=f'XGBoost (16 biến) — MAE {m_xgb_can["MAE"]:.0f} MW')
ax.plot(sub_dt, p_it_can[mask_aug], color='#2980b9', linestyle='-.', linewidth=1.8, alpha=0.92, label=f'iTransformer (14 kênh) — MAE {m_it_can["MAE"]:.0f} MW')
ax.plot(sub_dt, p_sm_can[mask_aug], color='#27ae60', linestyle='-', linewidth=2.0, alpha=0.95, label=f'S-Mamba (14 kênh) — MAE {m_sm_can["MAE"]:.0f} MW')
ax.set_title("SO SÁNH ĐƯỜNG CONG DỰ BÁO PHỤ TẢI HỆ THỐNG ĐIỆN QUỐC GIA (TUẦN CAO ĐIỂM 03–09/08/2026)", fontsize=12, fontweight='bold', pad=10)
ax.set_xlabel("Thời gian (Giờ)", fontsize=11)
ax.set_ylabel("Phụ tải toàn quốc (MW)", fontsize=11)
ax.grid(True, linestyle=':', alpha=0.6)
ax.legend(loc='upper right', frameon=True, fontsize=9.5)
plt.tight_layout()
p_curve = os.path.join(OUT_DIR, "final_test_forecast_curves.png")
plt.savefig(p_curve, dpi=220)
plt.close()

fig, axes = plt.subplots(1, 2, figsize=(16, 6))
df_eval = pd.DataFrame({'hour': df_test['datetime'].dt.hour, 'y_true': y_test, 'p_xgb': p_xgb_can, 'p_it': p_it_can, 'p_sm': p_sm_can})
hours = list(range(24))
h_xgb = [float(mean_absolute_error(df_eval[df_eval['hour']==h]['y_true'], df_eval[df_eval['hour']==h]['p_xgb'])) for h in hours]
h_it  = [float(mean_absolute_error(df_eval[df_eval['hour']==h]['y_true'], df_eval[df_eval['hour']==h]['p_it'])) for h in hours]
h_sm  = [float(mean_absolute_error(df_eval[df_eval['hour']==h]['y_true'], df_eval[df_eval['hour']==h]['p_sm'])) for h in hours]

axes[0].plot(hours, h_xgb, 'o--', color='#e67e22', label='XGBoost (16 biến)', linewidth=2)
axes[0].plot(hours, h_it,  's-',  color='#2980b9', label='iTransformer (14 kênh)', linewidth=2)
axes[0].plot(hours, h_sm,  '^-',  color='#27ae60', label='S-Mamba (14 kênh)', linewidth=2.5)
axes[0].set_title("DIỄN BIẾN SAI SỐ MAE THEO 24 KHUNG GIỜ TRONG NGÀY", fontsize=12, fontweight='bold')
axes[0].set_xlabel("Giờ trong ngày (0h → 23h)", fontsize=11)
axes[0].set_ylabel("MAE (MW)", fontsize=11)
axes[0].set_xticks(hours)
axes[0].grid(True, linestyle=':', alpha=0.6)
axes[0].legend(frameon=True, fontsize=10)

t_labels = ["Tải thấp\n(<35 GW)", "Trung bình\n(35–44 GW)", "Tải đỉnh\n(>44 GW)", f"Top 5% Cực đại\n(≥{q95_load:,.0f} MW)"]
t_keys   = ["Low Load (< 35,000 MW)", "Medium Load (35,000 - 44,000 MW)", "Peak Load (> 44,000 MW)", f"Top 5% Extreme Peak (>= {q95_load:,.0f} MW)"]
x_pos = np.arange(len(t_labels)); w = 0.25
axes[1].bar(x_pos - w, [load_tier_results[k]["XGBoost"]["MAE"] for k in t_keys], w, label='XGBoost (16 biến)', color='#e67e22', alpha=0.85)
axes[1].bar(x_pos,     [load_tier_results[k]["iTransformer"]["MAE"] for k in t_keys], w, label='iTransformer (14 kênh)', color='#2980b9', alpha=0.85)
axes[1].bar(x_pos + w, [load_tier_results[k]["S-Mamba"]["MAE"] for k in t_keys], w, label='S-Mamba (14 kênh)', color='#27ae60', alpha=0.9)
axes[1].set_title("SO SÁNH SAI SỐ MAE THEO CÁC MỨC PHỤ TẢI HỆ THỐNG", fontsize=12, fontweight='bold')
axes[1].set_xticks(x_pos); axes[1].set_xticklabels(t_labels, fontsize=10)
axes[1].set_ylabel("MAE (MW)", fontsize=11)
axes[1].grid(True, linestyle=':', alpha=0.6, axis='y')
axes[1].legend(frameon=True, fontsize=10)

plt.tight_layout()
p_diag = os.path.join(OUT_DIR, "deep_error_diagnostics_24h_and_load_tiers.png")
plt.savefig(p_diag, dpi=220)
plt.close()

print(">>> ĐÃ CẬP NHẬT BIỂU ĐỒ: final_test_forecast_curves.png & deep_error_diagnostics_24h_and_load_tiers.png", flush=True)
print("="*80, flush=True)
print("HOÀN TẤT PIPELINE ĐỒNG BỘ 100% CHO BỘ 3: XGBoost | iTransformer | S-Mamba!", flush=True)
print("="*80, flush=True)
