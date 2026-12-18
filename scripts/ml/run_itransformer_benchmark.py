import os
import sys
import json
import time
import math
import warnings

warnings.filterwarnings("ignore")

os.environ["KMP_DUPLICATE_LIB_OK"] = "TRUE"
import torch
import torch.nn as nn

torch.set_num_threads(min(12, os.cpu_count() or 4))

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
from models import _norm0, _anchor, SMamba, S4Forecaster

OUT_DIR = "data_exports/ml_results"
os.makedirs(OUT_DIR, exist_ok=True)

SEEDS = [42, 101, 2024, 777, 999]
CAN_SEED = 42
L = 24
EPOCHS_ITRANS = 8

WX_6 = [
    "wx_temp_c", "wx_humidity_pct", "wx_solar_rad_wm2",
    "wx_wind_speed_ms", "wx_cloud_cover_pct", "wx_precip_mm",
]
CAL_7 = [
    "dow_cos", "dow_sin", "hour_cos", "hour_sin",
    "is_working_day", "month_cos", "month_sin",
]
EXOG_13 = CAL_7 + WX_6

STD_14_CHANNELS = ["load_national"] + EXOG_13
EXP_43_CHANNELS = (
    ["load_national"] + EXOG_13
    + [f"load_national_lag{k}" for k in range(2, 25)]
    + [
        "load_rolling_mean_6h", "load_rolling_std_6h",
        "load_rolling_mean_12h", "load_rolling_std_12h",
        "load_rolling_mean_24h", "load_rolling_std_24h",
    ]
)


class iTransformer(nn.Module):

    def __init__(
        self,
        n_feat,
        lookback,
        horizon=1,
        d_model=32,
        n_layers=2,
        n_heads=4,
        dropout=0.1,
        n_future=0,
        anchor="none",
    ):
        super().__init__()
        self.n_future = n_future
        self.anchor = anchor
        self.horizon = horizon
        self.embed = nn.Linear(lookback, d_model)
        enc_layer = nn.TransformerEncoderLayer(
            d_model=d_model,
            nhead=n_heads,
            dim_feedforward=2 * d_model,
            dropout=dropout,
            activation="gelu",
            batch_first=True,
            norm_first=False,
        )
        self.encoder = nn.TransformerEncoder(enc_layer, num_layers=n_layers)
        self.norm = nn.LayerNorm(d_model)
        if n_future:
            self.head = nn.Sequential(
                nn.Linear(d_model + horizon * n_future, d_model),
                nn.GELU(),
                nn.Dropout(dropout),
                nn.Linear(d_model, horizon),
            )
        else:
            self.head = nn.Linear(d_model, horizon)

    def forward(self, x, fut=None):
        t, m, s = _norm0(x)
        xs = torch.cat([t.unsqueeze(-1), x[..., 1:]], dim=-1)
        tok = self.embed(xs.transpose(1, 2))
        tok = self.encoder(tok)
        z = self.norm(tok)[:, 0]
        if self.n_future:
            z = torch.cat([z, fut.flatten(1)], dim=1)
        return (self.head(z) + _anchor(t, self.horizon, self.anchor)) * s + m


def calc_all_metrics(y_true, y_pred, y_train_naive=None):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    smape = float(np.mean(2.0 * np.abs(y_true - y_pred) / (np.abs(y_true) + np.abs(y_pred) + 1e-6)) * 100.0)
    mase = None
    if y_train_naive is not None:
        mae_naive_train = float(np.mean(np.abs(np.diff(y_train_naive))))
        mase = float(mae / max(mae_naive_train, 1e-6))
    return {"MAE": mae, "RMSE": rmse, "WAPE%": wape, "R2": r2, "sMAPE%": smape, "MASE": mase}


def diebold_mariano_hac(y_true, y_pred_a, y_pred_b, h=24, loss="mae"):
    e_a = y_true - y_pred_a
    e_b = y_true - y_pred_b
    d = np.abs(e_a) - np.abs(e_b) if loss == "mae" else e_a**2 - e_b**2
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
    diff_arr = np.abs(y_true - y_pred_a) - np.abs(y_true - y_pred_b)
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


def calc_winkler_score(y_true, lower, upper, alpha):
    width = upper - lower
    under = (lower - y_true) * (y_true < lower)
    over = (y_true - upper) * (y_true > upper)
    return float(np.mean(width + (2.0 / alpha) * under + (2.0 / alpha) * over))


def calc_acf_lag(x, lag=24):
    x_c = x - np.mean(x)
    var = float(np.var(x))
    if var < 1e-12:
        return 0.0
    return float(np.sum(x_c[:-lag] * x_c[lag:]) / (len(x) * var))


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
                preds.append(model(xb, fut_t[b : b + batch_size]))
            else:
                preds.append(model(xb))
    return torch.cat(preds, dim=0).cpu().numpy().flatten()


def train_model(model, X_tr_t, y_tr_t, fut_t=None, epochs=EPOCHS_ITRANS, seed=42):
    torch.manual_seed(seed)
    np.random.seed(seed)
    loss_fn = nn.SmoothL1Loss(beta=0.5)
    opt = torch.optim.AdamW(model.parameters(), lr=3e-3, weight_decay=1e-4)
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


def summarize_runs(runs_list):
    keys = ["MAE", "RMSE", "WAPE%", "R2", "sMAPE%", "MASE"]
    out = {}
    for k in keys:
        vals = [r[k] for r in runs_list if r[k] is not None]
        if vals:
            out[k] = {"mean": float(np.mean(vals)), "std": float(np.std(vals))}
    return out


print("=" * 88, flush=True)
print("THỰC NGHIỆM ĐỐI CHUẨN iTransformer (Liu et al., ICLR 2024) — 5 SEEDS & 2 TẦNG EX-ANTE", flush=True)
print("=" * 88, flush=True)

df = pd.read_csv("data_exports/hourly_feature_store.csv")
df["datetime"] = pd.to_datetime(df["datetime"])
df = df.sort_values("datetime").reset_index(drop=True)

for lag in range(3, 25):
    df[f"load_national_lag{lag}"] = df["load_national"].shift(lag)
for w in (6, 12, 24):
    df[f"load_rolling_mean_{w}h"] = df["load_national"].shift(1).rolling(w).mean()
    df[f"load_rolling_std_{w}h"] = df["load_national"].shift(1).rolling(w).std()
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

y_train = df_train["load_national"].values
y_calib = df_calib["load_national"].values
y_test = df_test["load_national"].values

N_all = len(df)
ts_all = df["datetime"].iloc[L:].reset_index(drop=True)
idx_tr = np.where(ts_all <= T_TRAIN_END)[0]
idx_cal = np.where((ts_all >= T_CALIB_START) & (ts_all <= T_CALIB_END))[0]
idx_te = np.where((ts_all >= T_TEST_START) & (ts_all <= T_TEST_END))[0]

print(f"Phân hoạch đồng bộ: Train={len(idx_tr):,}h | Calib={len(idx_cal):,}h | Test={len(idx_te):,}h", flush=True)


def build_seq_tensors(channel_list):
    exog = [c for c in channel_list if c != "load_national"]
    sc = StandardScaler()
    sc.fit(df_train[exog].values)
    df_n = df.copy()
    df_n[exog] = sc.transform(df[exog].values)
    raw = df_n[channel_list].values.astype(np.float32)
    F_num = len(channel_list)
    X_all = np.zeros((N_all - L, L, F_num), dtype=np.float32)
    y_all = np.zeros((N_all - L, 1), dtype=np.float32)
    for i in range(L, N_all):
        X_all[i - L] = raw[i - L : i]
        y_all[i - L, 0] = raw[i, 0]
    return (
        torch.tensor(X_all[idx_tr], dtype=torch.float32),
        torch.tensor(y_all[idx_tr], dtype=torch.float32),
        torch.tensor(X_all[idx_cal], dtype=torch.float32),
        torch.tensor(X_all[idx_te], dtype=torch.float32),
        y_all[idx_te].flatten(),
    )


n_params_it14 = sum(p.numel() for p in iTransformer(14, L, 1, d_model=32, n_layers=2, n_heads=4, dropout=0.1).parameters())
n_params_sm14 = sum(p.numel() for p in SMamba(14, L, 1, d_model=32, n_layers=2, d_state=16, dropout=0.1).parameters())
n_params_s4_43 = sum(p.numel() for p in S4Forecaster(43, 1, d_model=32, n_layers=2, d_state=32, dropout=0.1).parameters())
print(
    f"Số tham số (d_model=32, n_layers=2): iTransformer(14)={n_params_it14:,} | "
    f"S-Mamba(14)={n_params_sm14:,} | S4D(43)={n_params_s4_43:,}",
    flush=True,
)


print("\n" + "-" * 88, flush=True)
print("PHẦN A: HUẤN LUYỆN iTransformer (14 KÊNH CHUẨN & 43 KÊNH MỞ RỘNG) × 5 SEEDS", flush=True)
print("-" * 88, flush=True)

X_tr_14, y_tr_14, X_cal_14, X_te_14, y_chk_14 = build_seq_tensors(STD_14_CHANNELS)
assert np.allclose(y_chk_14, y_test, atol=1e-2)

X_tr_43, y_tr_43, X_cal_43, X_te_43, y_chk_43 = build_seq_tensors(EXP_43_CHANNELS)
assert np.allclose(y_chk_43, y_test, atol=1e-2)

it14_runs, it43_runs = [], []
it14_preds, it43_preds = {}, {}
it14_cal_preds, it43_cal_preds = {}, {}
it14_times, it43_times = [], []

for s in SEEDS:
    t0 = time.time()
    torch.manual_seed(s)
    np.random.seed(s)
    m14 = iTransformer(n_feat=14, lookback=L, horizon=1, d_model=32, n_layers=2, n_heads=4, dropout=0.1)
    train_model(m14, X_tr_14, y_tr_14, fut_t=None, epochs=EPOCHS_ITRANS, seed=s)
    dt14 = time.time() - t0
    p14_te = eval_batched(m14, X_te_14)
    p14_cal = eval_batched(m14, X_cal_14)
    it14_preds[s] = p14_te
    it14_cal_preds[s] = p14_cal
    it14_times.append(dt14)
    it14_runs.append(calc_all_metrics(y_test, p14_te, y_train))

    t1 = time.time()
    torch.manual_seed(s)
    np.random.seed(s)
    m43 = iTransformer(n_feat=43, lookback=L, horizon=1, d_model=32, n_layers=2, n_heads=4, dropout=0.1)
    train_model(m43, X_tr_43, y_tr_43, fut_t=None, epochs=EPOCHS_ITRANS, seed=s)
    dt43 = time.time() - t1
    p43_te = eval_batched(m43, X_te_43)
    p43_cal = eval_batched(m43, X_cal_43)
    it43_preds[s] = p43_te
    it43_cal_preds[s] = p43_cal
    it43_times.append(dt43)
    it43_runs.append(calc_all_metrics(y_test, p43_te, y_train))

    print(
        f"  Seed {s:4d} | iTrans-14: MAE={it14_runs[-1]['MAE']:6.2f} MW ({dt14:4.1f}s) | "
        f"iTrans-43: MAE={it43_runs[-1]['MAE']:6.2f} MW ({dt43:4.1f}s)",
        flush=True,
    )

sum_it14 = summarize_runs(it14_runs)
sum_it43 = summarize_runs(it43_runs)
print(
    f"\n>>> TỔNG HỢP 5 SEEDS:\n"
    f"  * iTransformer (14 kênh): MAE={sum_it14['MAE']['mean']:.2f} ± {sum_it14['MAE']['std']:.2f} MW | "
    f"RMSE={sum_it14['RMSE']['mean']:.2f} ± {sum_it14['RMSE']['std']:.2f} | "
    f"WAPE={sum_it14['WAPE%']['mean']:.2f} ± {sum_it14['WAPE%']['std']:.2f}% | "
    f"R2={sum_it14['R2']['mean']:.4f} | Avg Time={np.mean(it14_times):.1f}s\n"
    f"  * iTransformer (43 kênh): MAE={sum_it43['MAE']['mean']:.2f} ± {sum_it43['MAE']['std']:.2f} MW | "
    f"RMSE={sum_it43['RMSE']['mean']:.2f} ± {sum_it43['RMSE']['std']:.2f} | "
    f"WAPE={sum_it43['WAPE%']['mean']:.2f} ± {sum_it43['WAPE%']['std']:.2f}% | "
    f"R2={sum_it43['R2']['mean']:.4f} | Avg Time={np.mean(it43_times):.1f}s",
    flush=True,
)

def diag_and_conformal(p_cal, p_te):
    res = p_te - y_test
    q95 = float(np.percentile(y_test, 95))
    peak_mask = y_test >= q95
    high_mask = y_test > 55415.0
    diag = {
        "metrics_seed42": calc_all_metrics(y_test, p_te, y_train),
        "Bias_MW": float(np.mean(res)),
        "Std_MW": float(np.std(res)),
        "ACF_lag24": calc_acf_lag(res, 24),
        "Top5pct_Peak_MAE_MW": float(mean_absolute_error(y_test[peak_mask], p_te[peak_mask])),
        "Extreme_gt55415_MAE_MW": float(mean_absolute_error(y_test[high_mask], p_te[high_mask])) if np.any(high_mask) else None,
    }
    cal_scores = np.abs(y_calib - p_cal)
    test_scores = np.abs(y_test - p_te)
    N_cal = len(y_calib)
    conf_m, conf_a = {}, {}
    for alpha in (0.20, 0.10, 0.05):
        cov_tgt = int(round((1.0 - alpha) * 100))
        q_lvl = min(1.0, math.ceil((N_cal + 1) * (1.0 - alpha)) / N_cal)
        q_val = float(np.quantile(cal_scores, q_lvl))
        lo, hi = p_te - q_val, p_te + q_val
        conf_m[f"target_{cov_tgt}"] = {
            "quantile_q_MW": q_val,
            "MPIW_MW": float(2.0 * q_val),
            "empirical_coverage%": float(np.mean((y_test >= lo) & (y_test <= hi)) * 100.0),
            "winkler_score": calc_winkler_score(y_test, lo, hi, alpha),
        }
        W = 168
        hist = list(cal_scores[-W:])
        covs, widths = [], []
        for idx_t in range(len(y_test)):
            win = np.asarray(hist[-W:])
            q_ad = float(np.quantile(win, min(1.0, math.ceil((len(win) + 1) * (1.0 - alpha)) / len(win))))
            covs.append((y_test[idx_t] >= p_te[idx_t] - q_ad) and (y_test[idx_t] <= p_te[idx_t] + q_ad))
            widths.append(2.0 * q_ad)
            hist.append(test_scores[idx_t])
        conf_a[f"target_{cov_tgt}"] = {
            "adaptive_coverage%": float(np.mean(covs) * 100.0),
            "adaptive_MPIW_MW": float(np.mean(widths)),
        }
    return diag, conf_m, conf_a


diag14, conf_m14, conf_a14 = diag_and_conformal(it14_cal_preds[CAN_SEED], it14_preds[CAN_SEED])
diag43, conf_m43, conf_a43 = diag_and_conformal(it43_cal_preds[CAN_SEED], it43_preds[CAN_SEED])

print("\n>>> CONFORMAL PREDICTION 90% (SEED 42):", flush=True)
print(
    f"  * iTransformer-14 (Marginal 90%): Cov={conf_m14['target_90']['empirical_coverage%']:.2f}% | "
    f"q=±{conf_m14['target_90']['quantile_q_MW']:.1f} MW | MPIW={conf_m14['target_90']['MPIW_MW']:.1f} MW | "
    f"Adaptive Cov={conf_a14['target_90']['adaptive_coverage%']:.2f}%",
    flush=True,
)
print(
    f"  * iTransformer-43 (Marginal 90%): Cov={conf_m43['target_90']['empirical_coverage%']:.2f}% | "
    f"q=±{conf_m43['target_90']['quantile_q_MW']:.1f} MW | MPIW={conf_m43['target_90']['MPIW_MW']:.1f} MW | "
    f"Adaptive Cov={conf_a43['target_90']['adaptive_coverage%']:.2f}%",
    flush=True,
)

df_can = pd.read_csv(os.path.join(OUT_DIR, "unified_test_predictions.csv"))
assert np.allclose(df_can["y_true"].values, y_test, atol=1e-2)

stat_vs_existing = {}
print("\n>>> KIỂM ĐỊNH THỐNG KÊ (DM HAC h=24 & 95% BLOCK BOOTSTRAP, SEED 42):", flush=True)
p_it14_can = it14_preds[CAN_SEED]
p_it43_can = it43_preds[CAN_SEED]
pairs_check = [
    ("iTransformer(14) vs S-Mamba(14)", p_it14_can, df_can["pred_smamba"].values),
    ("iTransformer(14) vs S4D(14)", p_it14_can, df_can["pred_s4d"].values),
    ("iTransformer(14) vs XGBoost(16)", p_it14_can, df_can["pred_xgboost"].values),
    ("iTransformer(14) vs Persistence", p_it14_can, df_can["pred_persistence"].values),
    ("iTransformer(43) vs iTransformer(14)", p_it43_can, p_it14_can),
]
for label, pa, pb in pairs_check:
    dm, pv, d_mean = diebold_mariano_hac(y_test, pa, pb, h=24, loss="mae")
    ci_lo, ci_hi = block_bootstrap_diff_mae(y_test, pa, pb, block_size=24, n_boot=1000, seed=42)
    stat_vs_existing[label] = {
        "DM_HAC_stat": dm,
        "p_val_MAE": pv,
        "Delta_MAE_MW": d_mean,
        "CI95_Bootstrap_MW": [ci_lo, ci_hi],
    }
    print(
        f"  * {label:<38}: DM={dm:+6.2f} (p={pv:.4f}) | ΔMAE={d_mean:+7.2f} MW | 95% CI=[{ci_lo:+7.2f}, {ci_hi:+7.2f}]",
        flush=True,
    )


print("\n" + "-" * 88, flush=True)
print("PHẦN B: KIẾN TRÚC 2 TẦNG EX-ANTE CHO iTransformer (M0, M1 ORACLE, TWO-STAGE × 5 SEEDS)", flush=True)
print("-" * 88, flush=True)

train_hours = df_train["datetime"].dt.hour
night_hours = sorted(
    int(h) for h in range(24) if df_train.loc[train_hours == h, "wx_solar_rad_wm2"].max() <= 1e-6
)
n_tr_s1 = len(df_train)
n_val_s1 = int(n_tr_s1 * 0.1)
df_s1_tr = df_train.iloc[:-n_val_s1]
df_s1_val = df_train.iloc[-n_val_s1:]
hours_all = df["datetime"].dt.hour

df_wx_hat_all = pd.DataFrame(index=df.index)
for var in WX_6:
    y_all_v = df[var].values
    y_cal_v = df_calib[var].values

    ridge_harm = Ridge(alpha=1.0)
    ridge_harm.fit(df_train[harm_cols].values, df_train[var].values)
    mu_all = ridge_harm.predict(df[harm_cols].values)
    res_all = y_all_v - mu_all
    R_lags = np.column_stack([pd.Series(res_all).shift(k).bfill().values for k in range(1, 25)])
    ar_model = Ridge(alpha=1e-2)
    ar_model.fit(R_lags[mask_train.values], res_all[mask_train.values])
    p_har_all = apply_physical_bounds(var, mu_all + ar_model.predict(R_lags), hours_all, night_hours)

    own_lags = [f"{var}_lag{k}" for k in (1, 2, 3, 24, 48)]
    cross_lags = [f"{oc}_lag1" for oc in WX_6 if oc != var]
    s1_feats = own_lags + cross_lags + CAL_7
    m_s1 = xgb.XGBRegressor(
        n_estimators=600, learning_rate=0.03, max_depth=5,
        subsample=0.8, colsample_bytree=0.8, early_stopping_rounds=30,
        random_state=42, n_jobs=-1,
    )
    m_s1.fit(
        df_s1_tr[s1_feats].values, df_s1_tr[var].values,
        eval_set=[(df_s1_val[s1_feats].values, df_s1_val[var].values)],
        verbose=False,
    )
    p_xgb_all = apply_physical_bounds(var, m_s1.predict(df[s1_feats].values), hours_all, night_hours)

    if mean_absolute_error(y_cal_v, p_xgb_all[mask_calib.values]) <= mean_absolute_error(y_cal_v, p_har_all[mask_calib.values]):
        df_wx_hat_all[var] = p_xgb_all
    else:
        df_wx_hat_all[var] = p_har_all

wx_q_ref = pd.read_csv(os.path.join(OUT_DIR, "two_stage_weather_quality.csv"))
for var in WX_6:
    ref_mae = float(wx_q_ref[(wx_q_ref["weather_var"] == var) & (wx_q_ref["selected_by_calib"] == True)]["test_MAE"].iloc[0])
    cur_mae = float(mean_absolute_error(df_test[var].values, df_wx_hat_all.loc[mask_test, var].values))
    assert abs(ref_mae - cur_mae) < 1e-3, f"Lệch Tầng 1 ở {var}: ref={ref_mae} vs cur={cur_mae}"
print(">>> Đã xác minh chuỗi W_hat_t Tầng 1 khớp 100% với two_stage_weather_quality.csv!", flush=True)

sc_wx_fut = StandardScaler()
sc_wx_fut.fit(df_train[WX_6].values)
fut_true_all = sc_wx_fut.transform(df[WX_6].values).astype(np.float32)
fut_hat_all = sc_wx_fut.transform(df_wx_hat_all[WX_6].values).astype(np.float32)

fut_tr_t = torch.tensor(fut_true_all[L:][idx_tr][:, None, :], dtype=torch.float32)
fut_te_true_t = torch.tensor(fut_true_all[L:][idx_te][:, None, :], dtype=torch.float32)
fut_te_hat_t = torch.tensor(fut_hat_all[L:][idx_te][:, None, :], dtype=torch.float32)

ts_preds = {"M0_PurePast": {}, "M1_Oracle": {}, "TwoStage_ExAnte": {}}
ts_per_seed = []

for s in SEEDS:
    t0 = time.time()
    p_m0 = it14_preds[s]

    torch.manual_seed(s)
    np.random.seed(s)
    m1 = iTransformer(n_feat=14, lookback=L, horizon=1, d_model=32, n_layers=2, n_heads=4, dropout=0.1, n_future=6)
    train_model(m1, X_tr_14, y_tr_14, fut_t=fut_tr_t, epochs=EPOCHS_ITRANS, seed=s)
    p_m1 = eval_batched(m1, X_te_14, fut_te_true_t)
    p_ts = eval_batched(m1, X_te_14, fut_te_hat_t)

    ts_preds["M0_PurePast"][s] = p_m0
    ts_preds["M1_Oracle"][s] = p_m1
    ts_preds["TwoStage_ExAnte"][s] = p_ts

    for mode, p_arr in [("M0_PurePast", p_m0), ("M1_Oracle", p_m1), ("TwoStage_ExAnte", p_ts)]:
        ts_per_seed.append({"model": "iTransformer_14", "mode": mode, "seed": s, **calc_all_metrics(y_test, p_arr, y_train)})

    print(
        f"  Seed {s:4d} ({time.time()-t0:4.1f}s) | M0={mean_absolute_error(y_test, p_m0):.2f} | "
        f"M1(Oracle)={mean_absolute_error(y_test, p_m1):.2f} | "
        f"TwoStage={mean_absolute_error(y_test, p_ts):.2f} MW",
        flush=True,
    )

df_ts_ps = pd.DataFrame(ts_per_seed)
ens_m0 = np.mean([ts_preds["M0_PurePast"][s] for s in SEEDS], axis=0)
ens_m1 = np.mean([ts_preds["M1_Oracle"][s] for s in SEEDS], axis=0)
ens_ts = np.mean([ts_preds["TwoStage_ExAnte"][s] for s in SEEDS], axis=0)

dm_m1_m0, p_m1_m0, d_m1_m0 = diebold_mariano_hac(y_test, ens_m1, ens_m0, h=24)
ci_m1_m0 = block_bootstrap_diff_mae(y_test, ens_m1, ens_m0, block_size=24, n_boot=1000, seed=42)

dm_ts_m0, p_ts_m0, d_ts_m0 = diebold_mariano_hac(y_test, ens_ts, ens_m0, h=24)
ci_ts_m0 = block_bootstrap_diff_mae(y_test, ens_ts, ens_m0, block_size=24, n_boot=1000, seed=42)

dm_ts_m1, p_ts_m1, d_ts_m1 = diebold_mariano_hac(y_test, ens_ts, ens_m1, h=24)
ci_ts_m1 = block_bootstrap_diff_mae(y_test, ens_ts, ens_m1, block_size=24, n_boot=1000, seed=42)

p_holm_3 = holm_adjust([p_m1_m0, p_ts_m0, p_ts_m1])

m0_maes = df_ts_ps[df_ts_ps["mode"] == "M0_PurePast"]["MAE"].values
m1_maes = df_ts_ps[df_ts_ps["mode"] == "M1_Oracle"]["MAE"].values
ts_maes = df_ts_ps[df_ts_ps["mode"] == "TwoStage_ExAnte"]["MAE"].values

ref_m0_mae = float(np.mean(m0_maes))
ref_m1_mae = float(np.mean(m1_maes))

v_m1_m0 = classify_outcome(d_m1_m0, ci_m1_m0[0], ci_m1_m0[1], p_holm_3[0], ref_m0_mae)
v_ts_m0 = classify_outcome(d_ts_m0, ci_ts_m0[0], ci_ts_m0[1], p_holm_3[1], ref_m0_mae)
v_ts_m1 = classify_outcome(d_ts_m1, ci_ts_m1[0], ci_ts_m1[1], p_holm_3[2], ref_m1_mae)

ts_summary_rows = []
for mode in ("M0_PurePast", "M1_Oracle", "TwoStage_ExAnte"):
    sub = df_ts_ps[df_ts_ps["mode"] == mode]
    row = {
        "model": "iTransformer_14",
        "mode": mode,
        "MAE_mean_MW": round(float(sub["MAE"].mean()), 2),
        "MAE_std_MW": round(float(sub["MAE"].std(ddof=0)), 2),
        "RMSE_mean_MW": round(float(sub["RMSE"].mean()), 2),
        "RMSE_std_MW": round(float(sub["RMSE"].std(ddof=0)), 2),
        "WAPE_mean_pct": round(float(sub["WAPE%"].mean()), 3),
        "WAPE_std_pct": round(float(sub["WAPE%"].std(ddof=0)), 3),
        "R2_mean": round(float(sub["R2"].mean()), 4),
    }
    if mode == "M0_PurePast":
        row.update({
            "Delta_vs_M0_mean_MW": "", "Delta_weather_vs_Oracle_mean_MW": "",
            "DM_HAC_stat": "", "p_raw": "", "p_holm": "",
            "CI95_Bootstrap_MW": "", "seeds_better_count": "", "verdict_1pct_margin": "",
        })
    elif mode == "M1_Oracle":
        row.update({
            "Delta_vs_M0_mean_MW": round(float(np.mean(m1_maes - m0_maes)), 2),
            "Delta_weather_vs_Oracle_mean_MW": "",
            "DM_HAC_stat": round(dm_m1_m0, 3),
            "p_raw": round(p_m1_m0, 5),
            "p_holm": round(p_holm_3[0], 5),
            "CI95_Bootstrap_MW": f"[{ci_m1_m0[0]:+.2f}, {ci_m1_m0[1]:+.2f}]",
            "seeds_better_count": f"{int(np.sum(m1_maes < m0_maes))}/5",
            "verdict_1pct_margin": f"M1 vs M0: {v_m1_m0}",
        })
    else:
        row.update({
            "Delta_vs_M0_mean_MW": round(float(np.mean(ts_maes - m0_maes)), 2),
            "Delta_weather_vs_Oracle_mean_MW": round(float(np.mean(ts_maes - m1_maes)), 2),
            "DM_HAC_stat": f"vsM0:{dm_ts_m0:+.2f} | vsM1:{dm_ts_m1:+.2f}",
            "p_raw": f"vsM0:{p_ts_m0:.4f} | vsM1:{p_ts_m1:.4f}",
            "p_holm": f"vsM0:{p_holm_3[1]:.4f} | vsM1:{p_holm_3[2]:.4f}",
            "CI95_Bootstrap_MW": f"vsM0:[{ci_ts_m0[0]:+.2f},{ci_ts_m0[1]:+.2f}] | vsM1:[{ci_ts_m1[0]:+.2f},{ci_ts_m1[1]:+.2f}]",
            "seeds_better_count": f"vsM0:{int(np.sum(ts_maes < m0_maes))}/5 | vsM1:{int(np.sum(ts_maes < m1_maes))}/5",
            "verdict_1pct_margin": f"vsM0: {v_ts_m0} | vsM1: {v_ts_m1}",
        })
    ts_summary_rows.append(row)

df_ts_sum = pd.DataFrame(ts_summary_rows)
ts_csv = os.path.join(OUT_DIR, "itransformer_two_stage_benchmark.csv")
df_ts_sum.to_csv(ts_csv, index=False, encoding="utf-8-sig")

print("\n>>> TỔNG HỢP 2 TẦNG EX-ANTE CHO iTransformer (14 KÊNH):", flush=True)
for r in ts_summary_rows:
    print(
        f"  * {r['mode']:<16}: MAE={r['MAE_mean_MW']:.2f} ± {r['MAE_std_MW']:.2f} MW | "
        f"RMSE={r['RMSE_mean_MW']:.2f} | WAPE={r['WAPE_mean_pct']:.3f}% | "
        f"Δ_weather={r['Delta_weather_vs_Oracle_mean_MW']} | {r['verdict_1pct_margin']}",
        flush=True,
    )

result_json = {
    "metadata": {
        "model": "iTransformer (Liu et al., ICLR 2024, arXiv 2310.06625)",
        "config": {
            "lookback": L, "horizon": 1, "d_model": 32, "n_layers": 2, "n_heads": 4,
            "dim_feedforward": 64, "dropout": 0.1, "epochs": EPOCHS_ITRANS,
            "lr": 3e-3, "weight_decay": 1e-4, "loss": "SmoothL1Loss(beta=0.5)",
            "seeds": SEEDS, "canonical_seed": CAN_SEED,
        },
        "param_count": {
            "iTransformer_14": n_params_it14,
            "S_Mamba_14": n_params_sm14,
            "S4D_43": n_params_s4_43,
        },
        "avg_train_time_sec": {
            "iTransformer_14": round(float(np.mean(it14_times)), 2),
            "iTransformer_43": round(float(np.mean(it43_times)), 2),
        },
    },
    "multi_seed_summary": {
        "iTransformer_14": sum_it14,
        "iTransformer_43": sum_it43,
    },
    "canonical_seed42": {
        "iTransformer_14": diag14,
        "iTransformer_43": diag43,
    },
    "conformal_marginal_seed42": {
        "iTransformer_14": conf_m14,
        "iTransformer_43": conf_m43,
    },
    "conformal_adaptive_seed42": {
        "iTransformer_14": conf_a14,
        "iTransformer_43": conf_a43,
    },
    "statistical_tests_vs_existing_seed42": stat_vs_existing,
    "two_stage_ex_ante": ts_summary_rows,
}

json_path = os.path.join(OUT_DIR, "itransformer_benchmark_results.json")
with open(json_path, "w", encoding="utf-8") as f:
    json.dump(result_json, f, ensure_ascii=False, indent=2)

pd.DataFrame({
    "datetime": df_test["datetime"],
    "y_true": y_test,
    "pred_itransformer_14_seed42": it14_preds[CAN_SEED],
    "pred_itransformer_43_seed42": it43_preds[CAN_SEED],
    "pred_itransformer_14_ens5": ens_m0,
    "pred_itransformer_14_oracle_ens5": ens_m1,
    "pred_itransformer_14_twostage_ens5": ens_ts,
}).to_csv(os.path.join(OUT_DIR, "itransformer_test_predictions.csv"), index=False)

print(f"\n>>> ĐÃ LƯU KẾT QUẢ:\n  - {json_path}\n  - {ts_csv}", flush=True)
print("=" * 88, flush=True)
print("HOÀN TẤT ĐỐI CHUẨN iTransformer!", flush=True)
print("=" * 88, flush=True)
