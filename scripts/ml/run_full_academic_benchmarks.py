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

from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import xgboost as xgb

sys.path.append(os.path.abspath("s4_3thuat_toan/code"))
from models import SMamba, S4Forecaster

OUT_DIR = "data_exports/ml_results"
os.makedirs(OUT_DIR, exist_ok=True)
os.environ['MPLCONFIGDIR'] = os.path.join(OUT_DIR, '.mpl_cache')

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns

ARTIFACT_DIR = os.path.join("data_exports", "ml_results")

def calc_metrics(y_true, y_pred, y_train_naive=None):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    mape = float(np.mean(np.abs((y_true - y_pred) / np.maximum(y_true, 1e-6))) * 100.0)
    smape = float(np.mean(2.0 * np.abs(y_true - y_pred) / (np.abs(y_true) + np.abs(y_pred) + 1e-6)) * 100.0)

    if y_train_naive is not None:
        mae_naive_train = np.mean(np.abs(np.diff(y_train_naive)))
        mase = float(mae / max(mae_naive_train, 1e-6))
    else:
        mase = None

    return {
        "MAE": mae,
        "RMSE": rmse,
        "WAPE%": wape,
        "R2": r2,
        "MAPE%": mape,
        "sMAPE%": smape,
        "MASE": mase
    }


def diebold_mariano_test(y_true, y_pred1, y_pred2, h=24, loss='mae'):
    e1 = y_true - y_pred1
    e2 = y_true - y_pred2
    if loss == 'mae':
        d = np.abs(e1) - np.abs(e2)
    else:
        d = e1**2 - e2**2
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

        y_b = y_true[sample_indices]
        p1_b = y_pred1[sample_indices]
        p2_b = y_pred2[sample_indices]

        mae1 = np.mean(np.abs(y_b - p1_b))
        mae2 = np.mean(np.abs(y_b - p2_b))
        diff_mae_dist.append(mae1 - mae2)

        rmse1 = np.sqrt(np.mean((y_b - p1_b)**2))
        rmse2 = np.sqrt(np.mean((y_b - p2_b)**2))
        diff_rmse_dist.append(rmse1 - rmse2)

    ci_mae_lower = float(np.percentile(diff_mae_dist, 2.5))
    ci_mae_upper = float(np.percentile(diff_mae_dist, 97.5))
    ci_rmse_lower = float(np.percentile(diff_rmse_dist, 2.5))
    ci_rmse_upper = float(np.percentile(diff_rmse_dist, 97.5))

    return {
        "MAE_diff_mean": float(np.mean(diff_mae_dist)),
        "MAE_CI_95": [ci_mae_lower, ci_mae_upper],
        "RMSE_diff_mean": float(np.mean(diff_rmse_dist)),
        "RMSE_CI_95": [ci_rmse_lower, ci_rmse_upper]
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


print("="*80)
print("KHỞI CHẠY BỔ SUNG TOÀN DIỆN MỤC 3.3 CHUẨN HỌC THUẬT QUỐC TẾ")
print("="*80)

CSV_PATH = "data_exports/hourly_feature_store.csv"
df = pd.read_csv(CSV_PATH)
df['datetime'] = pd.to_datetime(df['datetime'])
df = df.sort_values('datetime').reset_index(drop=True)

T_FINAL_TRAIN_END = pd.Timestamp('2026-04-16 23:00:00')
T_GAP1_START      = pd.Timestamp('2026-04-17 00:00:00')
T_GAP1_END        = pd.Timestamp('2026-04-23 23:00:00')
T_CALIB_START     = pd.Timestamp('2026-04-24 00:00:00')
T_CALIB_END       = pd.Timestamp('2026-06-23 23:00:00')
T_GAP2_START      = pd.Timestamp('2026-06-24 00:00:00')
T_GAP2_END        = pd.Timestamp('2026-06-30 23:00:00')
T_TEST_START      = pd.Timestamp('2026-07-01 00:00:00')
T_TEST_END        = pd.Timestamp('2026-11-16 23:00:00')

df['naive_pers'] = df['load_national'].shift(1)
df['naive_week'] = df['load_national'].shift(168)
df['naive_year'] = df['load_national'].shift(8760)

for lag in range(3, 25):
    df[f'load_national_lag{lag}'] = df['load_national'].shift(lag)
df['load_rolling_mean_6h'] = df['load_national'].shift(1).rolling(6).mean()
df['load_rolling_std_6h']  = df['load_national'].shift(1).rolling(6).std()
df['load_rolling_mean_12h'] = df['load_national'].shift(1).rolling(12).mean()
df['load_rolling_std_12h']  = df['load_national'].shift(1).rolling(12).std()
df['load_rolling_mean_24h'] = df['load_national'].shift(1).rolling(24).mean()
df['load_rolling_std_24h']  = df['load_national'].shift(1).rolling(24).std()

df_train = df[df['datetime'] <= T_FINAL_TRAIN_END].copy().reset_index(drop=True)
df_calib = df[(df['datetime'] >= T_CALIB_START) & (df['datetime'] <= T_CALIB_END)].copy().reset_index(drop=True)
df_test  = df[(df['datetime'] >= T_TEST_START) & (df['datetime'] <= T_TEST_END)].copy().reset_index(drop=True)

y_train = df_train['load_national'].values
y_calib = df_calib['load_national'].values
y_test  = df_test['load_national'].values

pred_csv_path = "data_exports/ml_results/hourly_ml_test_predictions.csv"
df_preds = pd.read_csv(pred_csv_path)

output_full_report = {}

print("\n>>> 1. ĐÁNH GIÁ CÁC BASELINES:")
baselines_dict = {
    "Persistence (y_t-1)": df_test['naive_pers'].values,
    "Seasonal-Naive Tuần (t-168)": df_test['naive_week'].values,
    "Seasonal-Naive Năm (t-8760)": df_test['naive_year'].values
}

std_features = [
    'dow_cos', 'dow_sin', 'hour_cos', 'hour_sin', 'is_working_day',
    'load_national_lag1', 'load_national_lag2', 'load_national_lag24',
    'month_cos', 'month_sin', 'wx_cloud_cover_pct', 'wx_humidity_pct',
    'wx_precip_mm', 'wx_solar_rad_wm2', 'wx_temp_c', 'wx_wind_speed_ms'
]
scaler_ridge = StandardScaler()
X_tr_ridge = scaler_ridge.fit_transform(df_train[std_features].bfill().values)
X_te_ridge = scaler_ridge.transform(df_test[std_features].bfill().values)

ridge_model = Ridge(alpha=10.0)
ridge_model.fit(X_tr_ridge, y_train)
p_ridge = ridge_model.predict(X_te_ridge)
baselines_dict["Ridge Regression (Linear Baseline)"] = p_ridge

baseline_results = {}
for b_name, b_pred in baselines_dict.items():
    m = calc_metrics(y_test, b_pred, y_train_naive=y_train)
    baseline_results[b_name] = m
    print(f"  * {b_name:<35}: MAE={m['MAE']:8.2f} MW | RMSE={m['RMSE']:8.2f} MW | WAPE={m['WAPE%']:5.2f}% | R2={m['R2']:6.4f} | MASE={m['MASE']:.3f}")

output_full_report["baselines"] = baseline_results

print("\n>>> 2. HUẤN LUYỆN ĐA SEED XGBOOST (STANDARD VS EXPANDED 24h LOOKBACK):")
seeds = [42, 101, 2024, 777, 999]

expanded_features = std_features + [f'load_national_lag{l}' for l in range(3, 25)] + [
    'load_rolling_mean_6h', 'load_rolling_std_6h',
    'load_rolling_mean_12h', 'load_rolling_std_12h',
    'load_rolling_mean_24h', 'load_rolling_std_24h'
]

n_tr = len(df_train)
n_val_int = int(n_tr * 0.1)
df_tr_in = df_train.iloc[:-n_val_int]
df_val_in = df_train.iloc[-n_val_int:]

xgb_std_seeds = []
xgb_exp_seeds = []
xgb_std_preds = []
xgb_exp_preds = []

for s in seeds:
    m_std = xgb.XGBRegressor(
        n_estimators=1200, learning_rate=0.03, max_depth=6,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        random_state=s, n_jobs=-1
    )
    m_std.fit(
        df_tr_in[std_features].values, df_tr_in['load_national'].values,
        eval_set=[(df_val_in[std_features].values, df_val_in['load_national'].values)],
        verbose=False
    )
    p_te_std = m_std.predict(df_test[std_features].values)
    xgb_std_preds.append(p_te_std)
    xgb_std_seeds.append(calc_metrics(y_test, p_te_std, y_train_naive=y_train))

    m_exp = xgb.XGBRegressor(
        n_estimators=1200, learning_rate=0.03, max_depth=6,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=40,
        random_state=s, n_jobs=-1
    )
    m_exp.fit(
        df_tr_in[expanded_features].values, df_tr_in['load_national'].values,
        eval_set=[(df_val_in[expanded_features].values, df_val_in['load_national'].values)],
        verbose=False
    )
    p_te_exp = m_exp.predict(df_test[expanded_features].values)
    xgb_exp_preds.append(p_te_exp)
    xgb_exp_seeds.append(calc_metrics(y_test, p_te_exp, y_train_naive=y_train))

def summarize_seed_runs(runs_list):
    keys = ["MAE", "RMSE", "WAPE%", "R2", "MAPE%", "sMAPE%", "MASE"]
    res = {}
    for k in keys:
        vals = [r[k] for r in runs_list]
        res[f"{k}_mean"] = float(np.mean(vals))
        res[f"{k}_std"]  = float(np.std(vals))
    return res

output_full_report["xgb_standard_seeds"] = summarize_seed_runs(xgb_std_seeds)
output_full_report["xgb_expanded_seeds"] = summarize_seed_runs(xgb_exp_seeds)

print(f"  * XGBoost Standard (5 seeds): MAE = {output_full_report['xgb_standard_seeds']['MAE_mean']:.2f} ± {output_full_report['xgb_standard_seeds']['MAE_std']:.2f} MW | RMSE = {output_full_report['xgb_standard_seeds']['RMSE_mean']:.2f} ± {output_full_report['xgb_standard_seeds']['RMSE_std']:.2f} MW")
print(f"  * XGBoost Expanded (5 seeds): MAE = {output_full_report['xgb_expanded_seeds']['MAE_mean']:.2f} ± {output_full_report['xgb_expanded_seeds']['MAE_std']:.2f} MW | RMSE = {output_full_report['xgb_expanded_seeds']['RMSE_mean']:.2f} ± {output_full_report['xgb_expanded_seeds']['RMSE_std']:.2f} MW")

print("\n>>> 3. HUẤN LUYỆN ĐA SEED S4D VÀ S-MAMBA:")
L = 24
exog_cols = [c for c in std_features if not ('_lag1' in c or '_lag2' in c or '_lag24' in c)]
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
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_tensor), batch_size):
            preds.append(model(X_tensor[b : b + batch_size]))
    return torch.cat(preds, dim=0)

s4d_seeds_runs = []
smamba_seeds_runs = []
s4d_test_preds_list = []
smamba_test_preds_list = []

ssm_seeds = [42, 101, 2024]
for s_idx, s in enumerate(ssm_seeds):
    print(f"  --- Chạy Seed {s} ({s_idx+1}/{len(ssm_seeds)}) ---")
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

    p_s4_te = eval_batched(s4, X_test_t, batch_size=256).cpu().numpy().flatten()
    s4d_test_preds_list.append(p_s4_te)
    m_s4 = calc_metrics(y_test, p_s4_te, y_train_naive=y_train)
    s4d_seeds_runs.append(m_s4)
    print(f"    S4D Seed {s}: MAE={m_s4['MAE']:.2f} MW | RMSE={m_s4['RMSE']:.2f} MW | Time={time.time()-t0:.1f}s")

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

    p_sm_te = eval_batched(sm, X_test_t, batch_size=256).cpu().numpy().flatten()
    smamba_test_preds_list.append(p_sm_te)
    m_sm = calc_metrics(y_test, p_sm_te, y_train_naive=y_train)
    smamba_seeds_runs.append(m_sm)
    print(f"    S-Mamba Seed {s}: MAE={m_sm['MAE']:.2f} MW | RMSE={m_sm['RMSE']:.2f} MW | Time={time.time()-t0:.1f}s")

output_full_report["s4d_seeds"] = summarize_seed_runs(s4d_seeds_runs)
output_full_report["smamba_seeds"] = summarize_seed_runs(smamba_seeds_runs)

print(f"\n>>> TỔNG HỢP MULTI-SEED TRÊN TEST SET:")
print(f"  * S4D     (mean ± std): MAE = {output_full_report['s4d_seeds']['MAE_mean']:.2f} ± {output_full_report['s4d_seeds']['MAE_std']:.2f} MW | RMSE = {output_full_report['s4d_seeds']['RMSE_mean']:.2f} ± {output_full_report['s4d_seeds']['RMSE_std']:.2f} MW")
print(f"  * S-Mamba (mean ± std): MAE = {output_full_report['smamba_seeds']['MAE_mean']:.2f} ± {output_full_report['smamba_seeds']['MAE_std']:.2f} MW | RMSE = {output_full_report['smamba_seeds']['RMSE_mean']:.2f} ± {output_full_report['smamba_seeds']['RMSE_std']:.2f} MW")

p_best_xgb = df_preds['load_national_pred_xgb'].values
p_best_s4d = df_preds['load_national_pred_s4d'].values
p_best_sm  = df_preds['load_national_pred_smamba'].values

print("\n>>> 4. KIỂM ĐỊNH THỐNG KÊ CẶP:")
dm_tests = {}
pairs = [
    ("S-Mamba vs S4D", p_best_sm, p_best_s4d),
    ("S-Mamba vs XGBoost", p_best_sm, p_best_xgb),
    ("S4D vs XGBoost", p_best_s4d, p_best_xgb),
    ("S-Mamba vs Persistence", p_best_sm, baselines_dict["Persistence (y_t-1)"]),
    ("XGBoost vs Persistence", p_best_xgb, baselines_dict["Persistence (y_t-1)"])
]

for pair_name, p1, p2 in pairs:
    stat_mae, pval_mae, d_mae = diebold_mariano_test(y_test, p1, p2, h=24, loss='mae')
    stat_mse, pval_mse, d_mse = diebold_mariano_test(y_test, p1, p2, h=24, loss='mse')
    boot_ci = block_bootstrap_ci(y_test, p1, p2, block_size=24, n_boot=1000, seed=42)

    dm_tests[pair_name] = {
        "DM_MAE_stat": stat_mae, "p_val_MAE": pval_mae, "Delta_MAE_MW": d_mae,
        "DM_MSE_stat": stat_mse, "p_val_MSE": pval_mse, "Delta_MSE": d_mse,
        "Block_Bootstrap_95CI_MAE": boot_ci["MAE_CI_95"],
        "Block_Bootstrap_95CI_RMSE": boot_ci["RMSE_CI_95"]
    }
    sig_str = "*** (p < 0.001)" if pval_mae < 0.001 else ("* (p < 0.05)" if pval_mae < 0.05 else "n.s. (Không ý nghĩa)")
    print(f"  * {pair_name:<25}: DM={stat_mae:+6.2f} ({sig_str}) | ΔMAE={d_mae:+6.2f} MW | 95% CI=[{boot_ci['MAE_CI_95'][0]:+6.2f}, {boot_ci['MAE_CI_95'][1]:+6.2f}] MW")

output_full_report["statistical_tests"] = dm_tests

print("\n>>> 5. PHÂN TÍCH SAI SỐ ĐA CHIỀU:")
df_eval = pd.DataFrame({
    'datetime': df_test['datetime'],
    'hour': df_test['datetime'].dt.hour,
    'dow': df_test['datetime'].dt.dayofweek,
    'is_weekend': df_test['datetime'].dt.dayofweek >= 5,
    'y_true': y_test,
    'p_xgb': p_best_xgb,
    'p_s4d': p_best_s4d,
    'p_sm':  p_best_sm
})

hourly_stats = {}
for h in range(24):
    sub = df_eval[df_eval['hour'] == h]
    hourly_stats[h] = {
        "samples": len(sub),
        "mean_load": float(np.mean(sub['y_true'])),
        "XGBoost_MAE": float(mean_absolute_error(sub['y_true'], sub['p_xgb'])),
        "S4D_MAE":     float(mean_absolute_error(sub['y_true'], sub['p_s4d'])),
        "SMamba_MAE":  float(mean_absolute_error(sub['y_true'], sub['p_sm']))
    }

q95_load = float(np.percentile(y_test, 95))
tiers = {
    "Low Load (< 35,000 MW)": df_eval['y_true'] < 35000,
    "Medium Load (35,000 - 44,000 MW)": (df_eval['y_true'] >= 35000) & (df_eval['y_true'] <= 44000),
    "Peak Load (> 44,000 MW)": df_eval['y_true'] > 44000,
    f"Top 5% Extreme Peak (>= {q95_load:,.0f} MW)": df_eval['y_true'] >= q95_load
}

load_tier_stats = {}
for t_name, mask in tiers.items():
    sub = df_eval[mask]
    load_tier_stats[t_name] = {
        "samples": int(len(sub)),
        "percentage%": float(len(sub) / len(df_eval) * 100.0),
        "XGBoost": {"MAE": float(mean_absolute_error(sub['y_true'], sub['p_xgb'])), "MAPE%": float(np.mean(np.abs((sub['y_true']-sub['p_xgb'])/sub['y_true'])*100))},
        "S4D":     {"MAE": float(mean_absolute_error(sub['y_true'], sub['p_s4d'])), "MAPE%": float(np.mean(np.abs((sub['y_true']-sub['p_s4d'])/sub['y_true'])*100))},
        "S-Mamba": {"MAE": float(mean_absolute_error(sub['y_true'], sub['p_sm'])),  "MAPE%": float(np.mean(np.abs((sub['y_true']-sub['p_sm'])/sub['y_true'])*100))}
    }
    print(f"  * {t_name:<35}: S-Mamba MAE={load_tier_stats[t_name]['S-Mamba']['MAE']:6.2f} MW | S4D MAE={load_tier_stats[t_name]['S4D']['MAE']:6.2f} MW | XGBoost MAE={load_tier_stats[t_name]['XGBoost']['MAE']:6.2f} MW")

day_stats = {}
for is_wk, name in [(False, "Ngày làm việc (Weekday)"), (True, "Cuối tuần (Weekend)")]:
    sub = df_eval[df_eval['is_weekend'] == is_wk]
    day_stats[name] = {
        "samples": len(sub),
        "XGBoost_MAE": float(mean_absolute_error(sub['y_true'], sub['p_xgb'])),
        "S4D_MAE":     float(mean_absolute_error(sub['y_true'], sub['p_s4d'])),
        "SMamba_MAE":  float(mean_absolute_error(sub['y_true'], sub['p_sm']))
    }

output_full_report["error_breakdown"] = {
    "hourly": hourly_stats,
    "load_tiers": load_tier_stats,
    "day_types": day_stats
}

print("\n>>> 6. CHẨN ĐOÁN PHẦN DƯ & BIAS:")
res_diag = {}
for m_label, p_arr in [("XGBoost", p_best_xgb), ("S4D", p_best_s4d), ("S-Mamba", p_best_sm)]:
    res = p_arr - y_test
    res_diag[m_label] = {
        "Mean_Error_Bias_MW": float(np.mean(res)),
        "Median_Error_MW": float(np.median(res)),
        "Std_Error_MW": float(np.std(res)),
        "Skewness": float(stats.skew(res)),
        "Kurtosis": float(stats.kurtosis(res)),
        "ACF_lag1": float(calc_acf(res, 1)[0]),
        "ACF_lag24": float(calc_acf(res, 24)[23])
    }
    print(f"  * {m_label:<10}: Bias (Mean Error) = {res_diag[m_label]['Mean_Error_Bias_MW']:+7.2f} MW | ACF(1) = {res_diag[m_label]['ACF_lag1']:.3f} | ACF(24) = {res_diag[m_label]['ACF_lag24']:.3f}")

output_full_report["residual_diagnostics"] = res_diag

print("\n>>> 7. ĐÁNH GIÁ KHOẢNG DỰ BÁO CONFORMAL PREDICTION TOÀN DIỆN:")
p_cal_xgb = m_std.predict(df_calib[std_features].values)
p_cal_s4  = eval_batched(s4, X_cal_t, batch_size=256).cpu().numpy().flatten()
p_cal_sm  = eval_batched(sm, X_cal_t, batch_size=256).cpu().numpy().flatten()

cal_models = {
    "XGBoost": {"p_cal": p_cal_xgb, "p_test": p_best_xgb},
    "S4D":     {"p_cal": p_cal_s4,  "p_test": p_best_s4d},
    "S-Mamba": {"p_cal": p_cal_sm,  "p_test": p_best_sm}
}

conformal_full_eval = {}
N_cal = len(y_calib)
target_alphas = [0.20, 0.10, 0.05]

for m_name, d_pack in cal_models.items():
    conformal_full_eval[m_name] = {}
    cal_scores = np.abs(y_calib - d_pack["p_cal"])

    for alpha in target_alphas:
        cov_target = int((1.0 - alpha) * 100)
        q_level = min(1.0, np.ceil((N_cal + 1) * (1.0 - alpha)) / N_cal)
        q_val = float(np.quantile(cal_scores, q_level))

        lower_bound = d_pack["p_test"] - q_val
        upper_bound = d_pack["p_test"] + q_val

        covered = (y_test >= lower_bound) & (y_test <= upper_bound)
        emp_coverage = float(np.mean(covered) * 100.0)
        mpiw = float(2.0 * q_val)
        winkler = calc_winkler_score(y_test, lower_bound, upper_bound, alpha)

        conformal_full_eval[m_name][f"target_{cov_target}"] = {
            "quantile_q_MW": q_val,
            "MPIW_MW": mpiw,
            "empirical_coverage%": emp_coverage,
            "winkler_score": winkler
        }
        print(f"  * {m_name:<7} ({cov_target}%): Coverage = {emp_coverage:5.2f}% | MPIW = {mpiw:7.1f} MW | Winkler Score = {winkler:8.1f}")

print("\n>>> TRIỂN KHAI ADAPTIVE ROLLING CONFORMAL (W=168h) CHO CẢ 3 MÔ HÌNH:")
rolling_results = {}
W = 168
for m_name, d_pack in cal_models.items():
    rolling_results[m_name] = {}
    test_scores = np.abs(y_test - d_pack["p_test"])

    for alpha in target_alphas:
        cov_target = int((1.0 - alpha) * 100)
        history_scores = list(cal_scores[-W:])
        ad_covered = []
        ad_widths = []

        for t_idx in range(len(y_test)):
            curr_window = np.array(history_scores[-W:])
            q_ad = float(np.quantile(curr_window, min(1.0, np.ceil((len(curr_window)+1)*(1-alpha))/len(curr_window))))

            y_t = y_test[t_idx]
            p_t = d_pack["p_test"][t_idx]

            is_cov = (y_t >= p_t - q_ad) and (y_t <= p_t + q_ad)
            ad_covered.append(is_cov)
            ad_widths.append(2.0 * q_ad)

            history_scores.append(test_scores[t_idx])

        emp_ad_cov = float(np.mean(ad_covered) * 100.0)
        mean_ad_mpiw = float(np.mean(ad_widths))

        rolling_results[m_name][f"target_{cov_target}"] = {
            "adaptive_coverage%": emp_ad_cov,
            "adaptive_MPIW_MW": mean_ad_mpiw
        }
        print(f"  * [Adaptive] {m_name:<7} ({cov_target}%): Coverage = {emp_ad_cov:5.2f}% | MPIW = {mean_ad_mpiw:7.1f} MW")

output_full_report["conformal_evaluation"] = {
    "standard_marginal": conformal_full_eval,
    "adaptive_rolling": rolling_results
}

json_out_path = os.path.join(OUT_DIR, "academic_rigorous_benchmarks.json")
with open(json_out_path, 'w', encoding='utf-8') as f:
    json.dump(output_full_report, f, ensure_ascii=False, indent=2)
print(f"\n>>> ĐÃ LƯU BÁO CÁO JSON HỌC THUẬT: {json_out_path}")

fig, axes = plt.subplots(1, 2, figsize=(16, 6))

hours = list(range(24))
xgb_h_mae = [hourly_stats[h]['XGBoost_MAE'] for h in hours]
s4d_h_mae = [hourly_stats[h]['S4D_MAE'] for h in hours]
sm_h_mae  = [hourly_stats[h]['SMamba_MAE'] for h in hours]

axes[0].plot(hours, xgb_h_mae, 'o--', color='#e67e22', label='XGBoost', linewidth=2)
axes[0].plot(hours, s4d_h_mae, 's-',  color='#2980b9', label='S4D', linewidth=2)
axes[0].plot(hours, sm_h_mae,  '^-',  color='#27ae60', label='S-Mamba', linewidth=2.5)
axes[0].set_title("DIỄN BIẾN SAI SỐ MAE THEO 24 KHUNG GIỜ TRONG NGÀY\n(3,336 Giờ Test Độc Lập: 01/07 -> 16/11/2026)", fontsize=12, fontweight='bold')
axes[0].set_xlabel("Giờ trong ngày (0h -> 23h)", fontsize=11)
axes[0].set_ylabel("MAE (MW)", fontsize=11)
axes[0].set_xticks(hours)
axes[0].grid(True, linestyle=':', alpha=0.6)
axes[0].legend(frameon=True, fontsize=10)

tier_names_short = ["Tải thấp (<35GW)", "Trung bình (35-44GW)", "Tải đỉnh (>44GW)", "Top 5% Cực đại"]
xgb_t = [load_tier_stats[k]['XGBoost']['MAE'] for k in tiers.keys()]
s4d_t = [load_tier_stats[k]['S4D']['MAE'] for k in tiers.keys()]
sm_t  = [load_tier_stats[k]['S-Mamba']['MAE'] for k in tiers.keys()]

x_pos = np.arange(len(tier_names_short))
width = 0.25

axes[1].bar(x_pos - width, xgb_t, width, label='XGBoost', color='#e67e22', alpha=0.85)
axes[1].bar(x_pos,         s4d_t, width, label='S4D',     color='#2980b9', alpha=0.85)
axes[1].bar(x_pos + width, sm_t,  width, label='S-Mamba', color='#27ae60', alpha=0.9)
axes[1].set_title("SO SÁNH SAI SỐ MAE THEO CÁC MỨC PHỤ TẢI HỆ THỐNG\n(Đặc biệt nhóm giờ cao điểm khốc liệt)", fontsize=12, fontweight='bold')
axes[1].set_xticks(x_pos)
axes[1].set_xticklabels(tier_names_short, fontsize=10)
axes[1].set_ylabel("MAE (MW)", fontsize=11)
axes[1].grid(True, linestyle=':', alpha=0.6, axis='y')
axes[1].legend(frameon=True, fontsize=10)

plt.tight_layout()
plot_path = os.path.join(OUT_DIR, "deep_error_diagnostics_24h_and_load_tiers.png")
plt.savefig(plot_path, dpi=200)
plt.close()
import shutil
print(f">>> ĐÃ XUẤT HÌNH ẢNH CHẨN ĐOÁN SAI SỐ: {plot_path}")

print("="*80)
print("HOÀN TẤT THỰC NGHIỆM HỌC THUẬT TOÀN DIỆN!")
print("="*80)
