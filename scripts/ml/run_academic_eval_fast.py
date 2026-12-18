import os
import sys

os.environ['KMP_DUPLICATE_LIB_OK'] = 'TRUE'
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

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', line_buffering=True)

OUT_DIR = "data_exports/ml_results"
os.makedirs(OUT_DIR, exist_ok=True)
os.environ['MPLCONFIGDIR'] = os.path.join(OUT_DIR, '.mpl_cache')

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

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

def block_bootstrap_distribution(y_true, y_pred, block_size=24, n_boot=1000, seed=42):
    np.random.seed(seed)
    n = len(y_true)
    n_blocks = int(np.ceil(n / block_size))

    mae_list, rmse_list, wape_list, r2_list = [], [], [], []
    for _ in range(n_boot):
        start_indices = np.random.randint(0, n - block_size + 1, size=n_blocks)
        sample_indices = np.concatenate([np.arange(idx, idx + block_size) for idx in start_indices])[:n]

        yb = y_true[sample_indices]
        pb = y_pred[sample_indices]

        mae_list.append(mean_absolute_error(yb, pb))
        rmse_list.append(np.sqrt(mean_squared_error(yb, pb)))
        wape_list.append(np.sum(np.abs(yb - pb)) / max(np.sum(np.abs(yb)), 1e-6) * 100.0)
        r2_list.append(r2_score(yb, pb))

    return {
        "MAE":  {"mean": float(np.mean(mae_list)),  "std": float(np.std(mae_list))},
        "RMSE": {"mean": float(np.mean(rmse_list)), "std": float(np.std(rmse_list))},
        "WAPE%":{"mean": float(np.mean(wape_list)), "std": float(np.std(wape_list))},
        "R2":   {"mean": float(np.mean(r2_list)),   "std": float(np.std(r2_list))}
    }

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

print("="*80, flush=True)
print("BẮT ĐẦU TÍNH TOÁN VÀ ĐÁNH GIÁ HỌC THUẬT MỤC 3.3", flush=True)
print("="*80, flush=True)

df = pd.read_csv("data_exports/hourly_feature_store.csv")
df['datetime'] = pd.to_datetime(df['datetime'])
df = df.sort_values('datetime').reset_index(drop=True)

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

T_FINAL_TRAIN_END = pd.Timestamp('2026-04-16 23:00:00')
T_CALIB_START     = pd.Timestamp('2026-04-24 00:00:00')
T_CALIB_END       = pd.Timestamp('2026-06-23 23:00:00')
T_TEST_START      = pd.Timestamp('2026-07-01 00:00:00')
T_TEST_END        = pd.Timestamp('2026-11-16 23:00:00')

df_train = df[df['datetime'] <= T_FINAL_TRAIN_END].copy().reset_index(drop=True)
df_calib = df[(df['datetime'] >= T_CALIB_START) & (df['datetime'] <= T_CALIB_END)].copy().reset_index(drop=True)
df_test  = df[(df['datetime'] >= T_TEST_START) & (df['datetime'] <= T_TEST_END)].copy().reset_index(drop=True)

y_train = df_train['load_national'].values
y_calib = df_calib['load_national'].values
y_test  = df_test['load_national'].values

df_preds = pd.read_csv("data_exports/ml_results/hourly_ml_test_predictions.csv")
p_best_xgb = df_preds['load_national_pred_xgb'].values
p_best_s4d = df_preds['load_national_pred_s4d'].values
p_best_sm  = df_preds['load_national_pred_smamba'].values

full_report = {}

print("\n>>> 1. ĐÁNH GIÁ CÁC BASELINES:")
baselines = {
    "Persistence (y_t-1)": df_test['naive_pers'].values,
    "Seasonal-Naive (t-168 Tuần)": df_test['naive_week'].values,
    "Seasonal-Naive (t-8760 Năm)": df_test['naive_year'].values
}

std_features = [
    'dow_cos', 'dow_sin', 'hour_cos', 'hour_sin', 'is_working_day',
    'load_national_lag1', 'load_national_lag2', 'load_national_lag24',
    'month_cos', 'month_sin', 'wx_cloud_cover_pct', 'wx_humidity_pct',
    'wx_precip_mm', 'wx_solar_rad_wm2', 'wx_temp_c', 'wx_wind_speed_ms'
]
scaler_ridge = StandardScaler()
X_tr_r = scaler_ridge.fit_transform(df_train[std_features].bfill().values)
X_te_r = scaler_ridge.transform(df_test[std_features].bfill().values)
ridge = Ridge(alpha=10.0)
ridge.fit(X_tr_r, y_train)
p_ridge = ridge.predict(X_te_r)
baselines["Ridge Regression (Linear Baseline)"] = p_ridge

baseline_metrics = {}
for name, p_val in baselines.items():
    m = calc_metrics(y_test, p_val, y_train_naive=y_train)
    baseline_metrics[name] = m
    print(f"  * {name:<35}: MAE={m['MAE']:8.2f} MW | RMSE={m['RMSE']:8.2f} MW | WAPE={m['WAPE%']:5.2f}% | R2={m['R2']:6.4f} | MASE={m['MASE']:.3f}", flush=True)

full_report["baselines"] = baseline_metrics

print("\n>>> 2. HUẤN LUYỆN ĐA SEED CHO XGBOOST:")
expanded_features = std_features + [f'load_national_lag{l}' for l in range(3, 25)] + [
    'load_rolling_mean_6h', 'load_rolling_std_6h',
    'load_rolling_mean_12h', 'load_rolling_std_12h',
    'load_rolling_mean_24h', 'load_rolling_std_24h'
]

n_tr = len(df_train)
n_val = int(n_tr * 0.1)
df_tr_in = df_train.iloc[:-n_val]
df_val_in = df_train.iloc[-n_val:]

seeds = [42, 101, 2024, 777, 999]
xgb_std_runs = []
xgb_exp_runs = []

for s in seeds:
    m_std = xgb.XGBRegressor(
        n_estimators=1000, learning_rate=0.03, max_depth=6,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        random_state=s, n_jobs=-1
    )
    m_std.fit(
        df_tr_in[std_features].values, df_tr_in['load_national'].values,
        eval_set=[(df_val_in[std_features].values, df_val_in['load_national'].values)],
        verbose=False
    )
    p_std = m_std.predict(df_test[std_features].values)
    xgb_std_runs.append(calc_metrics(y_test, p_std, y_train_naive=y_train))

    m_exp = xgb.XGBRegressor(
        n_estimators=1000, learning_rate=0.03, max_depth=6,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        random_state=s, n_jobs=-1
    )
    m_exp.fit(
        df_tr_in[expanded_features].values, df_tr_in['load_national'].values,
        eval_set=[(df_val_in[expanded_features].values, df_val_in['load_national'].values)],
        verbose=False
    )
    p_exp = m_exp.predict(df_test[expanded_features].values)
    xgb_exp_runs.append(calc_metrics(y_test, p_exp, y_train_naive=y_train))

def summarize_runs(run_list):
    keys = ["MAE", "RMSE", "WAPE%", "R2", "MAPE%", "sMAPE%", "MASE"]
    out = {}
    for k in keys:
        v = [r[k] for r in run_list]
        out[k] = {"mean": float(np.mean(v)), "std": float(np.std(v))}
    return out

full_report["xgb_standard_seeds"] = summarize_runs(xgb_std_runs)
full_report["xgb_expanded_seeds"] = summarize_runs(xgb_exp_runs)

print(f"  * XGBoost Standard (5 seeds): MAE = {full_report['xgb_standard_seeds']['MAE']['mean']:.2f} ± {full_report['xgb_standard_seeds']['MAE']['std']:.2f} MW | RMSE = {full_report['xgb_standard_seeds']['RMSE']['mean']:.2f} ± {full_report['xgb_standard_seeds']['RMSE']['std']:.2f} MW", flush=True)
print(f"  * XGBoost Expanded (5 seeds): MAE = {full_report['xgb_expanded_seeds']['MAE']['mean']:.2f} ± {full_report['xgb_expanded_seeds']['MAE']['std']:.2f} MW | RMSE = {full_report['xgb_expanded_seeds']['RMSE']['mean']:.2f} ± {full_report['xgb_expanded_seeds']['RMSE']['std']:.2f} MW", flush=True)

print("\n>>> 3. ĐÁNH GIÁ ĐỘ BẤT ĐỊNH & ỔN ĐỊNH TEST (BLOCK BOOTSTRAP 1000 REPLICATES):")
boot_xgb = block_bootstrap_distribution(y_test, p_best_xgb, block_size=24, n_boot=1000)
boot_s4d = block_bootstrap_distribution(y_test, p_best_s4d, block_size=24, n_boot=1000)
boot_sm  = block_bootstrap_distribution(y_test, p_best_sm,  block_size=24, n_boot=1000)

full_report["bootstrap_uncertainty"] = {
    "XGBoost": boot_xgb,
    "S4D": boot_s4d,
    "S-Mamba": boot_sm
}

print(f"  * XGBoost (mean ± std): MAE = {boot_xgb['MAE']['mean']:.2f} ± {boot_xgb['MAE']['std']:.2f} MW | RMSE = {boot_xgb['RMSE']['mean']:.2f} ± {boot_xgb['RMSE']['std']:.2f} MW | WAPE = {boot_xgb['WAPE%']['mean']:.2f} ± {boot_xgb['WAPE%']['std']:.2f}% | R2 = {boot_xgb['R2']['mean']:.4f} ± {boot_xgb['R2']['std']:.4f}")
print(f"  * S4D     (mean ± std): MAE = {boot_s4d['MAE']['mean']:.2f} ± {boot_s4d['MAE']['std']:.2f} MW | RMSE = {boot_s4d['RMSE']['mean']:.2f} ± {boot_s4d['RMSE']['std']:.2f} MW | WAPE = {boot_s4d['WAPE%']['mean']:.2f} ± {boot_s4d['WAPE%']['std']:.2f}% | R2 = {boot_s4d['R2']['mean']:.4f} ± {boot_s4d['R2']['std']:.4f}")
print(f"  * S-Mamba (mean ± std): MAE = {boot_sm['MAE']['mean']:.2f} ± {boot_sm['MAE']['std']:.2f} MW | RMSE = {boot_sm['RMSE']['mean']:.2f} ± {boot_sm['RMSE']['std']:.2f} MW | WAPE = {boot_sm['WAPE%']['mean']:.2f} ± {boot_sm['WAPE%']['std']:.2f}% | R2 = {boot_sm['R2']['mean']:.4f} ± {boot_sm['R2']['std']:.4f}")

print("\n>>> 4. KIỂM ĐỊNH THỐNG KÊ CẶP:")
dm_tests = {}
pairs = [
    ("S-Mamba vs S4D", p_best_sm, p_best_s4d),
    ("S-Mamba vs XGBoost", p_best_sm, p_best_xgb),
    ("S4D vs XGBoost", p_best_s4d, p_best_xgb),
    ("S-Mamba vs Persistence", p_best_sm, baselines["Persistence (y_t-1)"]),
    ("XGBoost vs Persistence", p_best_xgb, baselines["Persistence (y_t-1)"])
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
    print(f"  * {pair_name:<25}: DM={stat_mae:+6.2f} ({sig_str}) | ΔMAE={d_mae:+6.2f} MW | 95% CI=[{boot_ci['MAE_CI_95'][0]:+6.2f}, {boot_ci['MAE_CI_95'][1]:+6.2f}] MW", flush=True)

full_report["statistical_tests"] = dm_tests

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
    print(f"  * {t_name:<35}: S-Mamba MAE={load_tier_stats[t_name]['S-Mamba']['MAE']:6.2f} MW | S4D MAE={load_tier_stats[t_name]['S4D']['MAE']:6.2f} MW | XGBoost MAE={load_tier_stats[t_name]['XGBoost']['MAE']:6.2f} MW", flush=True)

day_stats = {}
for is_wk, name in [(False, "Ngày làm việc (Weekday)"), (True, "Cuối tuần (Weekend)")]:
    sub = df_eval[df_eval['is_weekend'] == is_wk]
    day_stats[name] = {
        "samples": len(sub),
        "XGBoost_MAE": float(mean_absolute_error(sub['y_true'], sub['p_xgb'])),
        "S4D_MAE":     float(mean_absolute_error(sub['y_true'], sub['p_s4d'])),
        "SMamba_MAE":  float(mean_absolute_error(sub['y_true'], sub['p_sm']))
    }

full_report["error_breakdown"] = {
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
    print(f"  * {m_label:<10}: Bias (Mean Error) = {res_diag[m_label]['Mean_Error_Bias_MW']:+7.2f} MW | ACF(1) = {res_diag[m_label]['ACF_lag1']:.3f} | ACF(24) = {res_diag[m_label]['ACF_lag24']:.3f}", flush=True)

full_report["residual_diagnostics"] = res_diag

print("\n>>> 7. ĐÁNH GIÁ KHOẢNG DỰ BÁO CONFORMAL (MPIW, WINKLER, ADAPTIVE):")
with open("data_exports/ml_results/final_test_conformal_evaluation.json", "r", encoding="utf-8") as f:
    orig_conf = json.load(f)

cal_models = {
    "XGBoost": p_best_xgb,
    "S4D":     p_best_s4d,
    "S-Mamba": p_best_sm
}

conformal_eval = {}
for m_name, p_te in cal_models.items():
    conformal_eval[m_name] = {}
    for cov_target in [80, 90, 95]:
        alpha = 1.0 - (cov_target / 100.0)
        q_val = orig_conf["conformal_coverage"][m_name][f"target_{cov_target}"]["quantile_MW"]
        mpiw = orig_conf["conformal_coverage"][m_name][f"target_{cov_target}"]["interval_width_MW"]
        cov_pct = orig_conf["conformal_coverage"][m_name][f"target_{cov_target}"]["overall_empirical_coverage%"]

        lower = p_te - q_val
        upper = p_te + q_val
        winkler = calc_winkler_score(y_test, lower, upper, alpha)

        conformal_eval[m_name][f"target_{cov_target}"] = {
            "quantile_q_MW": q_val,
            "MPIW_MW": mpiw,
            "empirical_coverage%": cov_pct,
            "winkler_score": winkler
        }
        print(f"  * {m_name:<7} ({cov_target}%): Coverage = {cov_pct:5.2f}% | MPIW = {mpiw:7.1f} MW | Winkler Score = {winkler:8.1f}", flush=True)

print("\n>>> TRIỂN KHAI ADAPTIVE ROLLING CONFORMAL (W=168h) CHO CẢ 3 MÔ HÌNH:")
rolling_results = {}
W = 168
for m_name, p_te in cal_models.items():
    rolling_results[m_name] = {}
    test_scores = np.abs(y_test - p_te)

    for cov_target in [80, 90, 95]:
        alpha = 1.0 - (cov_target / 100.0)
        q_init = orig_conf["conformal_coverage"][m_name][f"target_{cov_target}"]["quantile_MW"]

        history_scores = [q_init] * W
        ad_covered = []
        ad_widths = []

        for t_idx in range(len(y_test)):
            curr_window = np.array(history_scores[-W:])
            q_ad = float(np.quantile(curr_window, min(1.0, np.ceil((len(curr_window)+1)*(1-alpha))/len(curr_window))))

            y_t = y_test[t_idx]
            p_t = p_te[t_idx]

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
        print(f"  * [Adaptive] {m_name:<7} ({cov_target}%): Coverage = {emp_ad_cov:5.2f}% | MPIW = {mean_ad_mpiw:7.1f} MW", flush=True)

full_report["conformal_evaluation"] = {
    "standard_marginal": conformal_eval,
    "adaptive_rolling": rolling_results
}

json_out_path = os.path.join(OUT_DIR, "academic_rigorous_benchmarks.json")
with open(json_out_path, 'w', encoding='utf-8') as f:
    json.dump(full_report, f, ensure_ascii=False, indent=2)
print(f"\n>>> ĐÃ LƯU BÁO CÁO JSON: {json_out_path}", flush=True)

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
print(f">>> ĐÃ XUẤT HÌNH ẢNH: {plot_path}", flush=True)

print("="*80, flush=True)
print("HOÀN TẤT THỰC NGHIỆM HỌC THUẬT TOÀN DIỆN!", flush=True)
print("="*80, flush=True)
