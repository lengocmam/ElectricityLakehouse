import os
import sys
os.environ['KMP_DUPLICATE_LIB_OK'] = 'TRUE'
import torch
import torch.nn as nn
torch.set_num_threads(min(12, os.cpu_count() or 4))

import gc
import json
import time
import math
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import xgboost as xgb

sys.path.append(os.path.abspath("s4_3thuat_toan/code"))
from models import SMamba, S4Forecaster

OUT_DIR = "data_exports/ml_results"
os.makedirs(OUT_DIR, exist_ok=True)

DATA_PATH = "data_exports/hourly_feature_store.csv"
df = pd.read_csv(DATA_PATH)
df['datetime'] = pd.to_datetime(df['datetime'])
df = df.sort_values("datetime").reset_index(drop=True)

df['naive_pers'] = df['load_national'].shift(1)
df['naive_week'] = df['load_national'].shift(168)
df['naive_year'] = df['load_national'].shift(8760)
df = df.bfill()

T_FINAL_TRAIN_END = pd.Timestamp("2026-04-16 23:00:00")
T_CALIB_START     = pd.Timestamp("2026-04-24 00:00:00")
T_CALIB_END       = pd.Timestamp("2026-06-23 23:00:00")
T_TEST_START      = pd.Timestamp("2026-07-01 00:00:00")
T_TEST_END        = pd.Timestamp("2026-11-16 23:00:00")

df_train = df[df['datetime'] <= T_FINAL_TRAIN_END].copy()
df_calib = df[(df['datetime'] >= T_CALIB_START) & (df['datetime'] <= T_CALIB_END)].copy()
df_test  = df[(df['datetime'] >= T_TEST_START)  & (df['datetime'] <= T_TEST_END)].copy()

y_train = df_train['load_national'].values
y_test  = df_test['load_national'].values

std_features = [
    'dow_cos', 'dow_sin', 'hour_cos', 'hour_sin', 'is_working_day',
    'load_national_lag1', 'load_national_lag2', 'load_national_lag24',
    'month_cos', 'month_sin', 'wx_cloud_cover_pct', 'wx_humidity_pct',
    'wx_precip_mm', 'wx_solar_rad_wm2', 'wx_temp_c', 'wx_wind_speed_ms'
]

SEEDS = [42, 101, 2024, 777, 999]

def calc_metrics(y_true, y_pred, y_train_naive):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    mape = float(np.mean(np.abs((y_true[y_true > 0] - y_pred[y_true > 0]) / y_true[y_true > 0])) * 100.0)
    smape = float(np.mean(2.0 * np.abs(y_true - y_pred) / (np.abs(y_true) + np.abs(y_pred) + 1e-6)) * 100.0)
    mae_naive_train = float(np.mean(np.abs(np.diff(y_train_naive))))
    mase = float(mae / max(mae_naive_train, 1e-6))
    return {"MAE": mae, "RMSE": rmse, "WAPE%": wape, "R2": r2, "MAPE%": mape, "sMAPE%": smape, "MASE": mase}

def diebold_mariano_test(y_true, y_pred1, y_pred2, h=24):
    e1 = y_true - y_pred1
    e2 = y_true - y_pred2
    d = np.abs(e1) - np.abs(e2)
    n = len(d)
    mean_d = float(np.mean(d))
    gamma0 = float(np.var(d, ddof=0))
    gamma_sum = 0.0
    for lag in range(1, h):
        cov = float(np.mean((d[lag:] - mean_d) * (d[:-lag] - mean_d)))
        w = 1.0 - (lag / float(h))
        gamma_sum += 2.0 * w * cov
    lr_var = max(gamma0 + gamma_sum, 1e-12)
    stat = mean_d / np.sqrt(lr_var / float(n))
    p_val = 2.0 * (1.0 - stats.norm.cdf(abs(stat)))
    return {"dm_stat": float(stat), "p_val": float(p_val), "mean_d": float(mean_d)}

def block_bootstrap_ci(y_true, y_pred1, y_pred2, block_size=24, n_boot=1000, seed=42):
    np.random.seed(seed)
    n = len(y_true)
    n_blocks = int(np.ceil(n / block_size))
    diff_mae_list = []
    for _ in range(n_boot):
        start_indices = np.random.randint(0, n - block_size + 1, size=n_blocks)
        indices = np.concatenate([np.arange(idx, idx + block_size) for idx in start_indices])[:n]
        yt_boot = y_true[indices]
        p1_boot = y_pred1[indices]
        p2_boot = y_pred2[indices]
        diff_mae = np.mean(np.abs(yt_boot - p1_boot)) - np.mean(np.abs(yt_boot - p2_boot))
        diff_mae_list.append(diff_mae)
    ci_lower = float(np.percentile(diff_mae_list, 2.5))
    ci_upper = float(np.percentile(diff_mae_list, 97.5))
    return {"ci_95_lower": ci_lower, "ci_95_upper": ci_upper}

n_tr = len(df_train)
n_val = int(n_tr * 0.1)
df_tr_in = df_train.iloc[:-n_val]
df_val_in = df_train.iloc[-n_val:]

xgb_preds = {}
xgb_times = []
for s in SEEDS:
    t0 = time.time()
    m = xgb.XGBRegressor(
        n_estimators=1000, learning_rate=0.03, max_depth=6,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        random_state=s, n_jobs=-1
    )
    m.fit(
        df_tr_in[std_features].values, df_tr_in['load_national'].values,
        eval_set=[(df_val_in[std_features].values, df_val_in['load_national'].values)],
        verbose=False
    )
    xgb_times.append(time.time() - t0)
    xgb_preds[s] = m.predict(df_test[std_features].values)

t_inf_xgb = []
X_te_sample = df_test[std_features].values[:1]
for _ in range(100):
    t0 = time.time()
    _ = m.predict(X_te_sample)
    t_inf_xgb.append((time.time() - t0) * 1000.0)

L = 24
exog_cols = [c for c in std_features if not c.startswith('load_national_lag')]
scaler_ssm = StandardScaler()
scaler_ssm.fit(df_train[exog_cols].values)

seq_cols = ['load_national'] + exog_cols
F_num = len(seq_cols)

df_norm = df.copy()
df_norm[exog_cols] = scaler_ssm.transform(df[exog_cols].values)
raw_all = df_norm[seq_cols].values

N_all = len(df)
X_seq_all = np.zeros((N_all - L, L, F_num), dtype=np.float32)
y_seq_all = np.zeros((N_all - L, 1), dtype=np.float32)
ts_all = df['datetime'].iloc[L:].reset_index(drop=True)

for i in range(L, N_all):
    X_seq_all[i - L] = raw_all[i - L : i]
    y_seq_all[i - L, 0] = raw_all[i, 0]

idx_train = np.where(ts_all <= T_FINAL_TRAIN_END)[0]
idx_calib = np.where((ts_all >= T_CALIB_START) & (ts_all <= T_CALIB_END))[0]
idx_test  = np.where((ts_all >= T_TEST_START) & (ts_all <= T_TEST_END))[0]

X_tr_t = torch.tensor(X_seq_all[idx_train], dtype=torch.float32)
y_tr_t = torch.tensor(y_seq_all[idx_train], dtype=torch.float32)
X_cal_t = torch.tensor(X_seq_all[idx_calib], dtype=torch.float32)
X_test_t = torch.tensor(X_seq_all[idx_test], dtype=torch.float32)

loss_fn = nn.SmoothL1Loss(beta=0.5)

def eval_batched(model, X_tensor, batch_size=256):
    model.eval()
    outs = []
    with torch.no_grad():
        for i in range(0, len(X_tensor), batch_size):
            batch = X_tensor[i : i + batch_size]
            outs.append(model(batch))
    return torch.cat(outs, dim=0)

s4d_preds = {}
smamba_preds = {}
s4d_times = []
smamba_times = []

for s in SEEDS:
    torch.manual_seed(s)
    np.random.seed(s)

    t0 = time.time()
    s4 = S4Forecaster(n_feat=F_num, horizon=1, d_model=32, n_layers=2, d_state=32, dropout=0.1)
    opt_s4 = torch.optim.AdamW(s4.parameters(), lr=3e-3, weight_decay=1e-4)
    sched_s4 = torch.optim.lr_scheduler.CosineAnnealingLR(opt_s4, T_max=8)
    for ep in range(8):
        s4.train()
        perm = torch.randperm(len(X_tr_t))
        for b in range(0, len(perm), 256):
            idx = perm[b : b + 256]
            opt_s4.zero_grad()
            loss = loss_fn(s4(X_tr_t[idx]), y_tr_t[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(s4.parameters(), 1.0)
            opt_s4.step()
        sched_s4.step()
    s4d_times.append(time.time() - t0)
    s4d_preds[s] = eval_batched(s4, X_test_t, batch_size=256).cpu().numpy().flatten()

    t0 = time.time()
    sm = SMamba(n_feat=F_num, lookback=L, horizon=1, d_model=32, n_layers=2, d_state=16, dropout=0.1)
    opt_sm = torch.optim.AdamW(sm.parameters(), lr=3e-3, weight_decay=1e-4)
    sched_sm = torch.optim.lr_scheduler.CosineAnnealingLR(opt_sm, T_max=5)
    for ep in range(5):
        sm.train()
        perm = torch.randperm(len(X_tr_t))
        for b in range(0, len(perm), 256):
            idx = perm[b : b + 256]
            opt_sm.zero_grad()
            loss = loss_fn(sm(X_tr_t[idx]), y_tr_t[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(sm.parameters(), 1.0)
            opt_sm.step()
        sched_sm.step()
    smamba_times.append(time.time() - t0)
    smamba_preds[s] = eval_batched(sm, X_test_t, batch_size=256).cpu().numpy().flatten()

s4_params = sum(p.numel() for p in s4.parameters())
sm_params = sum(p.numel() for p in sm.parameters())

X_single = X_test_t[:1]
t_inf_s4 = []
t_inf_sm = []
with torch.no_grad():
    for _ in range(100):
        t0 = time.time()
        _ = s4(X_single)
        t_inf_s4.append((time.time() - t0) * 1000.0)

        t0 = time.time()
        _ = sm(X_single)
        t_inf_sm.append((time.time() - t0) * 1000.0)

xgb_ens   = np.mean([xgb_preds[s] for s in SEEDS], axis=0)
s4d_ens   = np.mean([s4d_preds[s] for s in SEEDS], axis=0)
smamba_ens= np.mean([smamba_preds[s] for s in SEEDS], axis=0)

m_xgb_ens = calc_metrics(y_test, xgb_ens, y_train)
m_s4d_ens = calc_metrics(y_test, s4d_ens, y_train)
m_sm_ens  = calc_metrics(y_test, smamba_ens, y_train)

df_out = pd.DataFrame({
    'datetime': df_test['datetime'].values,
    'y_true': y_test,
    'pred_persistence': df_test['naive_pers'].values,
    'pred_xgboost_ens': xgb_ens,
    'pred_s4d_ens': s4d_ens,
    'pred_smamba_ens': smamba_ens,
    'pred_xgboost_can': xgb_preds[42],
    'pred_s4d_can': s4d_preds[42],
    'pred_smamba_can': smamba_preds[42]
})
df_out.to_csv('data_exports/ml_results/multi_seed_and_ensemble_test_predictions.csv', index=False)

dm_ens_sm_vs_s4d = diebold_mariano_test(y_test, smamba_ens, s4d_ens)
dm_ens_sm_vs_xgb = diebold_mariano_test(y_test, smamba_ens, xgb_ens)
dm_ens_s4d_vs_xgb= diebold_mariano_test(y_test, s4d_ens, xgb_ens)

ci_ens_sm_vs_s4d = block_bootstrap_ci(y_test, smamba_ens, s4d_ens)
ci_ens_sm_vs_xgb = block_bootstrap_ci(y_test, smamba_ens, xgb_ens)
ci_ens_s4d_vs_xgb= block_bootstrap_ci(y_test, s4d_ens, xgb_ens)

dm_per_seed = {'sm_vs_s4d': [], 'sm_vs_xgb': [], 's4d_vs_xgb': []}
for s in SEEDS:
    d1 = diebold_mariano_test(y_test, smamba_preds[s], s4d_preds[s])
    d2 = diebold_mariano_test(y_test, smamba_preds[s], xgb_preds[s])
    d3 = diebold_mariano_test(y_test, s4d_preds[s], xgb_preds[s])
    dm_per_seed['sm_vs_s4d'].append(d1)
    dm_per_seed['sm_vs_xgb'].append(d2)
    dm_per_seed['s4d_vs_xgb'].append(d3)

def get_residual_stats(y_t, p):
    res = p - y_t
    bias = float(np.mean(res))
    med_err = float(np.median(res))
    std = float(np.std(res))
    rmse = float(np.sqrt(np.mean(res**2)))
    skew = float(stats.skew(res))
    kurt = float(stats.kurtosis(res))
    acf1 = float(np.corrcoef(res[:-1], res[1:])[0, 1])
    acf24 = float(np.corrcoef(res[:-24], res[24:])[0, 1])
    return {
        "Bias_ME": bias, "Median_Error": med_err, "Std": std,
        "RMSE": rmse, "sqrt_bias2_std2": float(np.sqrt(bias**2 + std**2)),
        "Skewness": skew, "Kurtosis": kurt, "ACF1": acf1, "ACF24": acf24
    }

res_ens_xgb = get_residual_stats(y_test, xgb_ens)
res_ens_s4d = get_residual_stats(y_test, s4d_ens)
res_ens_sm  = get_residual_stats(y_test, smamba_ens)

print("=== ENSEMBLE PERFORMANCE ===")
print("  XGBoost Ens :", m_xgb_ens)
print("  S4D Ens     :", m_s4d_ens)
print("  S-Mamba Ens :", m_sm_ens)

print("\n=== DIEBOLD-MARIANO ON ENSEMBLE ===")
print(f"  S-Mamba vs S4D : DM={dm_ens_sm_vs_s4d['dm_stat']:.2f} | p={dm_ens_sm_vs_s4d['p_val']:.2e} | dMAE={dm_ens_sm_vs_s4d['mean_d']:.2f} | 95% CI=[{ci_ens_sm_vs_s4d['ci_95_lower']:.2f}, {ci_ens_sm_vs_s4d['ci_95_upper']:.2f}]")
print(f"  S-Mamba vs XGB : DM={dm_ens_sm_vs_xgb['dm_stat']:.2f} | p={dm_ens_sm_vs_xgb['p_val']:.2e} | dMAE={dm_ens_sm_vs_xgb['mean_d']:.2f} | 95% CI=[{ci_ens_sm_vs_xgb['ci_95_lower']:.2f}, {ci_ens_sm_vs_xgb['ci_95_upper']:.2f}]")
print(f"  S4D vs XGB     : DM={dm_ens_s4d_vs_xgb['dm_stat']:.2f} | p={dm_ens_s4d_vs_xgb['p_val']:.2e} | dMAE={dm_ens_s4d_vs_xgb['mean_d']:.2f} | 95% CI=[{ci_ens_s4d_vs_xgb['ci_95_lower']:.2f}, {ci_ens_s4d_vs_xgb['ci_95_upper']:.2f}]")

print("\n=== PER-SEED DM STATISTIC RANGE ===")
for pair, lst in dm_per_seed.items():
    dms = [x['dm_stat'] for x in lst]
    dmaes = [x['mean_d'] for x in lst]
    pvals = [x['p_val'] for x in lst]
    print(f"  {pair:<12}: DM range=[{min(dms):.2f}, {max(dms):.2f}] | dMAE range=[{min(dmaes):.2f}, {max(dmaes):.2f}] | max p-val={max(pvals):.2e}")

print("\n=== COMPUTATIONAL PROFILE ===")
print(f"  XGBoost: Params ~ 1000 trees x ~63 nodes | Train time: {np.mean(xgb_times):.1f}s | Latency (1 step): {np.mean(t_inf_xgb):.2f} ms")
print(f"  S4D    : Params = {s4_params:,} | Train time: {np.mean(s4d_times):.1f}s | Latency (1 step): {np.mean(t_inf_s4):.2f} ms")
print(f"  S-Mamba: Params = {sm_params:,} | Train time: {np.mean(smamba_times):.1f}s | Latency (1 step): {np.mean(t_inf_sm):.2f} ms")

full_summary = {
    "ensemble_metrics": {
        "XGBoost": m_xgb_ens,
        "S4D": m_s4d_ens,
        "S-Mamba": m_sm_ens
    },
    "ensemble_dm_tests": {
        "sm_vs_s4d": {**dm_ens_sm_vs_s4d, **ci_ens_sm_vs_s4d},
        "sm_vs_xgb": {**dm_ens_sm_vs_xgb, **ci_ens_sm_vs_xgb},
        "s4d_vs_xgb": {**dm_ens_s4d_vs_xgb, **ci_ens_s4d_vs_xgb}
    },
    "per_seed_dm_range": {
        pair: {
            "dm_min": float(min(x['dm_stat'] for x in lst)),
            "dm_max": float(max(x['dm_stat'] for x in lst)),
            "dmae_min": float(min(x['mean_d'] for x in lst)),
            "dmae_max": float(max(x['mean_d'] for x in lst)),
            "max_pval": float(max(x['p_val'] for x in lst))
        } for pair, lst in dm_per_seed.items()
    },
    "residual_diagnostics_ensemble": {
        "XGBoost": res_ens_xgb,
        "S4D": res_ens_s4d,
        "S-Mamba": res_ens_sm
    },
    "computational_profile": {
        "XGBoost": {"train_time_sec": float(np.mean(xgb_times)), "latency_ms": float(np.mean(t_inf_xgb))},
        "S4D": {"params": s4_params, "train_time_sec": float(np.mean(s4d_times)), "latency_ms": float(np.mean(t_inf_s4))},
        "S-Mamba": {"params": sm_params, "train_time_sec": float(np.mean(smamba_times)), "latency_ms": float(np.mean(t_inf_sm))}
    }
}

with open('data_exports/ml_results/verified_academic_data_v2.json', 'w', encoding='utf-8') as f:
    json.dump(full_summary, f, indent=2, ensure_ascii=False)
print("\n>>> HOÀN TẤT VÀ LƯU VÀO data_exports/ml_results/verified_academic_data_v2.json!")
