import json, math, os, sys, time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import torch
import torch.nn as nn
import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path("s4_3thuat_toan/code").resolve()))
from models import SMamba, iTransformer

DATA_PATH = "data_exports/hourly_feature_store.csv"
OUT_JSON = "data_exports/ml_results/dev_optimization_ablation_v2.json"

STD_16 = [
    "wx_temp_c", "wx_humidity_pct", "wx_solar_rad_wm2", "wx_wind_speed_ms",
    "wx_cloud_cover_pct", "wx_precip_mm",
    "hour_sin", "hour_cos", "dow_sin", "dow_cos", "month_sin", "month_cos",
    "is_weekend",
    "load_national_lag1", "load_national_lag2", "load_national_lag24",
]
EXOG_13 = [c for c in STD_16 if not c.startswith("load_national_lag")]
SEQ_14 = ["load_national"] + EXOG_13

T_TR_END = pd.Timestamp("2025-06-30 23:00:00")
T_VA_START = pd.Timestamp("2025-07-08 00:00:00")
T_VA_END = pd.Timestamp("2025-11-16 23:00:00")


def load_fold2(clean_train_zeros: bool):
    df = pd.read_csv(DATA_PATH)
    df["datetime"] = pd.to_datetime(df["datetime"])
    df = df.sort_values("datetime").reset_index(drop=True)
    if clean_train_zeros:
        tr_mask = df["datetime"] <= T_TR_END
        bad_idx = df.index[tr_mask & (df["load_national"] <= 0)].tolist()
        for idx in bad_idx:
            left = df.loc[idx - 1, "load_national"]
            right = df.loc[idx + 1, "load_national"]
            df.loc[idx, "load_national"] = 0.5 * (left + right)
        for lag in (1, 2, 24):
            shifted = df["load_national"].shift(lag)
            upd_mask = tr_mask & shifted.notna()
            df.loc[upd_mask, f"load_national_lag{lag}"] = shifted.loc[upd_mask]
    return df


def calc_metrics(y_true, y_pred):
    res = y_pred - y_true
    mae = float(np.mean(np.abs(res)))
    rmse = float(np.sqrt(np.mean(res ** 2)))
    wape = float(np.sum(np.abs(res)) / np.sum(np.abs(y_true)) * 100.0)
    bias = float(np.mean(res))
    r2 = float(1.0 - np.sum(res ** 2) / np.sum((y_true - np.mean(y_true)) ** 2))
    return {"MAE": round(mae, 2), "RMSE": round(rmse, 2), "WAPE%": round(wape, 3), "Bias": round(bias, 2), "R2": round(r2, 4)}


def make_loss(name):
    if name == "MSE":
        return nn.MSELoss()
    if name == "L1":
        return nn.L1Loss()
    if name == "Huber0.5":
        return nn.HuberLoss(delta=0.5)
    if name == "Huber1.0":
        return nn.HuberLoss(delta=1.0)
    if name == "Huber2.0":
        return nn.HuberLoss(delta=2.0)
    raise ValueError(name)


def run_deep_job(job):
    torch.set_num_threads(4)
    name = job["name"]
    arch = job["arch"]
    clean_tr = job["clean_train"]
    L = job["L"]
    d_model = job["d_model"]
    n_layers = job["n_layers"]
    anchor = job["anchor"]
    norm_first = job.get("norm_first", False)
    loss_name = job["loss"]
    lr = job["lr"]
    epochs = job["epochs"]
    warmup = job.get("warmup", False)
    weight_decay = job.get("wd", 1e-4)
    seed = job.get("seed", 42)
    batch_size = 256

    df = load_fold2(clean_tr)
    df_tr = df[df["datetime"] <= T_TR_END]
    sc = StandardScaler().fit(df_tr[EXOG_13].values)
    df_n = df.copy()
    df_n[EXOG_13] = sc.transform(df[EXOG_13].values)
    raw = df_n[SEQ_14].values.astype(np.float32)

    N_all = len(df)
    X_a = np.zeros((N_all - L, L, len(SEQ_14)), dtype=np.float32)
    y_a = np.zeros((N_all - L, 1), dtype=np.float32)
    ts_a = df["datetime"].iloc[L:].reset_index(drop=True)
    for i in range(L, N_all):
        X_a[i - L] = raw[i - L : i]
        y_a[i - L, 0] = raw[i, 0]

    i_tr = np.where(ts_a <= T_TR_END)[0]
    i_va = np.where((ts_a >= T_VA_START) & (ts_a <= T_VA_END))[0]
    X_tr = torch.tensor(X_a[i_tr], dtype=torch.float32)
    y_tr = torch.tensor(y_a[i_tr], dtype=torch.float32)
    X_va = torch.tensor(X_a[i_va], dtype=torch.float32)
    y_va = y_a[i_va].flatten()

    torch.manual_seed(seed)
    np.random.seed(seed)
    if arch == "itransformer":
        model = iTransformer(
            n_feat=len(SEQ_14), lookback=L, horizon=1,
            d_model=d_model, n_layers=n_layers, n_heads=4,
            dropout=0.1, anchor=anchor, norm_first=norm_first
        )
    else:
        model = SMamba(
            n_feat=len(SEQ_14), lookback=L, horizon=1,
            d_model=d_model, n_layers=n_layers, d_state=16,
            dropout=0.1, anchor=anchor
        )

    loss_fn = make_loss(loss_name)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)
    if warmup:
        def lr_lambda(ep):
            if ep == 0:
                return 0.3
            return 0.5 * (1.0 + math.cos(math.pi * ep / max(epochs, 1)))
        sched = torch.optim.lr_scheduler.LambdaLR(opt, lr_lambda)
    else:
        sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)

    t0 = time.perf_counter()
    n = len(X_tr)
    for _ in range(epochs):
        model.train()
        perm = torch.randperm(n)
        for b in range(0, n, batch_size):
            idx = perm[b : b + batch_size]
            opt.zero_grad()
            loss = loss_fn(model(X_tr[idx]), y_tr[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
    dt = time.perf_counter() - t0

    model.eval()
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_va), 256):
            preds.append(model(X_va[b : b + 256]))
    y_pred = torch.cat(preds, dim=0).numpy().flatten()
    m = calc_metrics(y_va, y_pred)
    m["time_s"] = round(dt, 2)
    m["params"] = int(sum(p.numel() for p in model.parameters()))
    m["config"] = job
    return name, m


def run_xgboost_ablations():
    print("\n=== 1. XGBOOST FOLD-2 ABLATION (CHÍNH XÁC 16 BIẾN CHUẨN) ===", flush=True)
    results = {}
    configs = [
        ("X0_v1_baseline",       False, "level",  "reg:squarederror",     4, 0.05, 5, 0.0, 1.0),
        ("X1_clean_train",       True,  "level",  "reg:squarederror",     4, 0.05, 5, 0.0, 1.0),
        ("X2_diff1_mse",         True,  "diff1",  "reg:squarederror",     4, 0.05, 5, 0.0, 1.0),
        ("X3_diff1_huber",       True,  "diff1",  "reg:pseudohubererror", 4, 0.05, 5, 0.0, 1.0),
        ("X4_diff1_l1",          True,  "diff1",  "reg:absoluteerror",    4, 0.05, 5, 0.0, 1.0),
        ("X5_diff24_mse",        True,  "diff24", "reg:squarederror",     4, 0.05, 5, 0.0, 1.0),
        ("X6_diff24_l1",         True,  "diff24", "reg:absoluteerror",    4, 0.05, 5, 0.0, 1.0),
        ("X7_diff1_d5_mcw5_mse", True,  "diff1",  "reg:squarederror",     5, 0.05, 5, 0.0, 1.0),
        ("X8_diff1_d6_mcw5_mse", True,  "diff1",  "reg:squarederror",     6, 0.05, 5, 0.0, 1.0),
        ("X9_diff1_d6_mcw10_reg",True,  "diff1",  "reg:squarederror",     6, 0.03,10, 1.0, 5.0),
        ("X10_diff1_d5_mcw10_l1",True,  "diff1",  "reg:absoluteerror",    5, 0.05,10, 1.0, 5.0),
        ("X11_diff1_d6_mcw10_l1",True,  "diff1",  "reg:absoluteerror",    6, 0.05,10, 1.0, 5.0),
        ("X12_diff1_d6_mcw5_l1", True,  "diff1",  "reg:absoluteerror",    6, 0.03, 5, 0.0, 2.0),
        ("X13_diff1_d4_mcw10_l1",True,  "diff1",  "reg:absoluteerror",    4, 0.05,10, 0.0, 2.0),
    ]
    for name, clean_tr, target_mode, obj, depth, lr, mcw, alpha, lam in configs:
        df = load_fold2(clean_tr)
        df_tr = df[df["datetime"] <= T_TR_END].copy()
        df_va = df[(df["datetime"] >= T_VA_START) & (df["datetime"] <= T_VA_END)].copy()
        n_val_in = int(len(df_tr) * 0.1)
        tr_in, val_in = df_tr.iloc[:-n_val_in], df_tr.iloc[-n_val_in:]

        def get_y(sub):
            if target_mode == "level":
                return sub["load_national"].values
            if target_mode == "diff1":
                return sub["load_national"].values - sub["load_national_lag1"].values
            return sub["load_national"].values - sub["load_national_lag24"].values

        t0 = time.perf_counter()
        model = xgb.XGBRegressor(
            n_estimators=1500, learning_rate=lr, max_depth=depth, min_child_weight=mcw,
            subsample=0.8, colsample_bytree=0.8, reg_alpha=alpha, reg_lambda=lam,
            objective=obj, early_stopping_rounds=40, tree_method="hist",
            random_state=42, n_jobs=-1
        )
        model.fit(
            tr_in[STD_16].values, get_y(tr_in),
            eval_set=[(val_in[STD_16].values, get_y(val_in))],
            verbose=False
        )
        raw_pred = model.predict(df_va[STD_16].values)
        if target_mode == "level":
            y_pred = raw_pred
        elif target_mode == "diff1":
            y_pred = df_va["load_national_lag1"].values + raw_pred
        else:
            y_pred = df_va["load_national_lag24"].values + raw_pred
        dt = time.perf_counter() - t0
        m = calc_metrics(df_va["load_national"].values, y_pred)
        m["time_s"] = round(dt, 2)
        m["best_iter"] = int(model.best_iteration)
        m["config"] = {
            "clean_train": clean_tr, "target_mode": target_mode, "objective": obj,
            "max_depth": depth, "learning_rate": lr, "min_child_weight": mcw,
            "reg_alpha": alpha, "reg_lambda": lam,
        }
        results[name] = m
        print(f"  {name:24s} | MAE={m['MAE']:7.2f} | RMSE={m['RMSE']:7.2f} | WAPE={m['WAPE%']:5.3f}% | Bias={m['Bias']:+7.2f} | {dt:4.1f}s", flush=True)
    return results


def main():
    t_all = time.perf_counter()
    xgb_res = run_xgboost_ablations()

    it_jobs = [
        {"name": "I0_v1_baseline",         "arch": "itransformer", "clean_train": False, "L": 72,  "d_model": 32, "n_layers": 2, "anchor": "none", "norm_first": False, "loss": "Huber1.0", "lr": 0.01,  "epochs": 8,  "warmup": False},
        {"name": "I1_clean_train",         "arch": "itransformer", "clean_train": True,  "L": 72,  "d_model": 32, "n_layers": 2, "anchor": "none", "norm_first": False, "loss": "Huber1.0", "lr": 0.01,  "epochs": 8,  "warmup": False},
        {"name": "I2_anchor_last_L72",     "arch": "itransformer", "clean_train": True,  "L": 72,  "d_model": 32, "n_layers": 2, "anchor": "last", "norm_first": False, "loss": "Huber1.0", "lr": 0.01,  "epochs": 8,  "warmup": False},
        {"name": "I3_anchor_last_L48",     "arch": "itransformer", "clean_train": True,  "L": 48,  "d_model": 32, "n_layers": 2, "anchor": "last", "norm_first": False, "loss": "Huber1.0", "lr": 0.01,  "epochs": 8,  "warmup": False},
        {"name": "I4_anchor_last_L168",    "arch": "itransformer", "clean_train": True,  "L": 168, "d_model": 32, "n_layers": 2, "anchor": "last", "norm_first": False, "loss": "Huber1.0", "lr": 0.01,  "epochs": 8,  "warmup": False},
        {"name": "I5_prenorm_L168_ep12",   "arch": "itransformer", "clean_train": True,  "L": 168, "d_model": 32, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "Huber1.0", "lr": 0.005, "epochs": 12, "warmup": True},
        {"name": "I6_prenorm_L168_d64_e12","arch": "itransformer", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "Huber1.0", "lr": 0.005, "epochs": 12, "warmup": True},
        {"name": "I7_prenorm_L168_L1_e12", "arch": "itransformer", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "L1",       "lr": 0.005, "epochs": 12, "warmup": True},
        {"name": "I8_prenorm_L168_MSE_e12","arch": "itransformer", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "MSE",      "lr": 0.005, "epochs": 12, "warmup": True},
        {"name": "I9_prenorm_L72_d64_e12", "arch": "itransformer", "clean_train": True,  "L": 72,  "d_model": 64, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "Huber1.0", "lr": 0.005, "epochs": 12, "warmup": True},
        {"name": "I10_prenorm_L168_d64_e18","arch":"itransformer", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "norm_first": True,  "loss": "L1",       "lr": 0.003, "epochs": 18, "warmup": True},
    ]

    sm_jobs = [
        {"name": "S0_v1_baseline",         "arch": "smamba", "clean_train": False, "L": 48,  "d_model": 64, "n_layers": 2, "anchor": "none", "loss": "MSE",      "lr": 0.01,  "epochs": 5,  "warmup": False},
        {"name": "S1_clean_train",         "arch": "smamba", "clean_train": True,  "L": 48,  "d_model": 64, "n_layers": 2, "anchor": "none", "loss": "MSE",      "lr": 0.01,  "epochs": 5,  "warmup": False},
        {"name": "S2_anchor_last_L48",     "arch": "smamba", "clean_train": True,  "L": 48,  "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "MSE",      "lr": 0.01,  "epochs": 5,  "warmup": False},
        {"name": "S3_anchor_last_L72",     "arch": "smamba", "clean_train": True,  "L": 72,  "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "MSE",      "lr": 0.01,  "epochs": 5,  "warmup": False},
        {"name": "S4_anchor_last_L168",    "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "MSE",      "lr": 0.01,  "epochs": 5,  "warmup": False},
        {"name": "S5_L168_Huber_ep8_w",    "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "Huber1.0", "lr": 0.005, "epochs": 8,  "warmup": True},
        {"name": "S6_L168_L1_ep8_w",       "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "L1",       "lr": 0.005, "epochs": 8,  "warmup": True},
        {"name": "S7_L168_MSE_ep8_w",      "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "MSE",      "lr": 0.005, "epochs": 8,  "warmup": True},
        {"name": "S8_L168_L1_ep12_w",      "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 64, "n_layers": 2, "anchor": "last", "loss": "L1",       "lr": 0.003, "epochs": 12, "warmup": True},
        {"name": "S9_L168_d32_L1_ep12_w",  "arch": "smamba", "clean_train": True,  "L": 168, "d_model": 32, "n_layers": 2, "anchor": "last", "loss": "L1",       "lr": 0.005, "epochs": 12, "warmup": True},
    ]

    print("\n=== 2. iTRANSFORMER FOLD-2 ABLATION (14 KÊNH, SONG SONG 4 WORKERS) ===", flush=True)
    it_res = {}
    with ProcessPoolExecutor(max_workers=2) as ex:
        for name, m in ex.map(run_deep_job, it_jobs):
            it_res[name] = m
            print(f"  {name:24s} | MAE={m['MAE']:7.2f} | RMSE={m['RMSE']:7.2f} | WAPE={m['WAPE%']:5.3f}% | Bias={m['Bias']:+7.2f} | {m['time_s']:5.1f}s | params={m['params']}", flush=True)

    print("\n=== 3. S-MAMBA FOLD-2 ABLATION (14 KÊNH, SONG SONG 2 WORKERS) ===", flush=True)
    sm_res = {}
    with ProcessPoolExecutor(max_workers=2) as ex:
        for name, m in ex.map(run_deep_job, sm_jobs):
            sm_res[name] = m
            print(f"  {name:24s} | MAE={m['MAE']:7.2f} | RMSE={m['RMSE']:7.2f} | WAPE={m['WAPE%']:5.3f}% | Bias={m['Bias']:+7.2f} | {m['time_s']:5.1f}s | params={m['params']}", flush=True)

    best_xgb = min(xgb_res.items(), key=lambda kv: kv[1]["MAE"])
    best_it = min(it_res.items(), key=lambda kv: kv[1]["MAE"])
    best_sm = min(sm_res.items(), key=lambda kv: kv[1]["MAE"])

    out = {
        "fold2_protocol": "Train <= 2025-06-30 23:00 | Gap 7 days | Val: 2025-07-08..2025-11-16 (3168h) | Locked 16/14 features",
        "best_summary": {
            "XGBoost": {"name": best_xgb[0], "MAE": best_xgb[1]["MAE"], "RMSE": best_xgb[1]["RMSE"], "config": best_xgb[1]["config"]},
            "iTransformer": {"name": best_it[0], "MAE": best_it[1]["MAE"], "RMSE": best_it[1]["RMSE"], "config": best_it[1]["config"]},
            "S_Mamba": {"name": best_sm[0], "MAE": best_sm[1]["MAE"], "RMSE": best_sm[1]["RMSE"], "config": best_sm[1]["config"]},
        },
        "xgboost_ablation": xgb_res,
        "itransformer_ablation": it_res,
        "smamba_ablation": sm_res,
        "total_wall_time_sec": round(time.perf_counter() - t_all, 1),
    }
    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)

    print("\n" + "=" * 88)
    print(f"HOÀN TẤT ABLATION FOLD 2 ({out['total_wall_time_sec']}s) -> {OUT_JSON}")
    print(f"  BEST XGBoost      : {best_xgb[0]} -> MAE={best_xgb[1]['MAE']} MW | RMSE={best_xgb[1]['RMSE']} MW")
    print(f"  BEST iTransformer : {best_it[0]} -> MAE={best_it[1]['MAE']} MW | RMSE={best_it[1]['RMSE']} MW")
    print(f"  BEST S-Mamba      : {best_sm[0]} -> MAE={best_sm[1]['MAE']} MW | RMSE={best_sm[1]['RMSE']} MW")
    print("=" * 88, flush=True)


if __name__ == "__main__":
    main()
