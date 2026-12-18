import os
import sys
import json
import time
import shutil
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
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import xgboost as xgb

OUT_DIR = "data_exports/ml_results"
ART_DIR = os.path.join("data_exports", "ml_results")
os.makedirs(OUT_DIR, exist_ok=True)
os.environ["MPLCONFIGDIR"] = os.path.join(OUT_DIR, ".mpl_cache")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

sys.path.append(os.path.abspath("s4_3thuat_toan/code"))
from models import SMamba, iTransformer


def calc_metrics(y_true, y_pred):
    mae = float(mean_absolute_error(y_true, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    wape = float(np.sum(np.abs(y_true - y_pred)) / max(np.sum(np.abs(y_true)), 1e-6) * 100.0)
    r2 = float(r2_score(y_true, y_pred))
    return {"mae": mae, "rmse": rmse, "wape": wape, "r2": r2}


def eval_batched(model, X_t, batch_size=256):
    model.eval()
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_t), batch_size):
            preds.append(model(X_t[b : b + batch_size]))
    return torch.cat(preds, dim=0).cpu().numpy().flatten()


def filter_collinear_features(df_tr, cand_cols, target_col, threshold=0.95):
    corr_target = df_tr[cand_cols].apply(lambda col: df_tr[target_col].corr(col)).abs()
    corr_mat = df_tr[cand_cols].corr().abs()
    dropped = set()
    for i in range(len(cand_cols)):
        ci = cand_cols[i]
        if ci in dropped:
            continue
        for j in range(i + 1, len(cand_cols)):
            cj = cand_cols[j]
            if cj in dropped:
                continue
            if corr_mat.loc[ci, cj] > threshold:
                if abs(corr_target[ci] - corr_target[cj]) < 1e-6:
                    if ci < cj:
                        dropped.add(cj)
                    else:
                        dropped.add(ci)
                        break
                elif corr_target[ci] >= corr_target[cj]:
                    dropped.add(cj)
                else:
                    dropped.add(ci)
                    break
    return [c for c in cand_cols if c not in dropped], sorted(list(dropped))


def make_loss(name):
    if name == "MSE":
        return nn.MSELoss()
    if name == "MAE":
        return nn.L1Loss()
    if name == "Huber":
        return nn.HuberLoss(delta=1.0)
    return nn.SmoothL1Loss(beta=0.5)


def train_and_eval_seq(model, X_tr, y_tr, X_va, y_va_true, lr, loss_name, epochs, batch_size=256, seed=42):
    torch.manual_seed(seed)
    np.random.seed(seed)
    loss_fn = make_loss(loss_name)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=epochs)
    t0 = time.time()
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
    dt = time.time() - t0
    pred = eval_batched(model, X_va, batch_size=256)
    m = calc_metrics(y_va_true, pred)
    m["time_s"] = round(dt, 2)
    return m


def main():
    print("=" * 88, flush=True)
    print("PHẦN 1: KIỂM CHỨNG CHỌN BIẾN ĐỒNG THUẬN TRÊN 3 FOLD WALK-FORWARD (DEV <= 23/06/2026)", flush=True)
    print("=" * 88, flush=True)

    df = pd.read_csv("data_exports/hourly_feature_store.csv")
    df["datetime"] = pd.to_datetime(df["datetime"])
    df = df.sort_values("datetime").reset_index(drop=True)

    target_col = "load_national"
    dev_cutoff = pd.Timestamp("2026-06-23 23:00:00")
    df_dev = df[df["datetime"] <= dev_cutoff].copy().reset_index(drop=True)

    cand_18 = [
        "wx_temp_c", "wx_apparent_temp_c", "wx_humidity_pct", "wx_solar_rad_wm2",
        "wx_wind_speed_ms", "wx_cloud_cover_pct", "wx_precip_mm",
        "hour_sin", "hour_cos", "dow_sin", "dow_cos", "month_sin", "month_cos",
        "is_weekend", "is_working_day",
        "load_national_lag1", "load_national_lag2", "load_national_lag24",
    ]
    folds_def = [
        ("fold_1", "2024-12-31 23:00:00"),
        ("fold_2", "2025-06-30 23:00:00"),
        ("fold_3", "2025-12-31 23:00:00"),
    ]

    fold_sets = []
    fs_report = {"candidate_count": len(cand_18), "folds": {}}
    for fid, tend in folds_def:
        dtr = df_dev[df_dev["datetime"] <= pd.Timestamp(tend)]
        sel, drp = filter_collinear_features(dtr, cand_18, target_col, threshold=0.95)
        fold_sets.append(set(sel))
        r_wknd = float(dtr[target_col].corr(dtr["is_weekend"]))
        r_work = float(dtr[target_col].corr(dtr["is_working_day"]))
        r_temp = float(dtr[target_col].corr(dtr["wx_temp_c"]))
        r_app  = float(dtr[target_col].corr(dtr["wx_apparent_temp_c"]))
        fs_report["folds"][fid] = {
            "train_end": tend, "n_train": int(len(dtr)),
            "selected": sorted(sel), "dropped": drp,
            "r_is_weekend": round(r_wknd, 5), "r_is_working_day": round(r_work, 5),
            "r_wx_temp_c": round(r_temp, 5), "r_wx_apparent_temp_c": round(r_app, 5),
        }
        print(
            f"  * {fid} (n={len(dtr):,}): Giữ {len(sel)} | Loại {drp} | "
            f"|r(weekend)|={abs(r_wknd):.5f} vs |r(working)|={abs(r_work):.5f} | "
            f"|r(temp)|={abs(r_temp):.5f} vs |r(app)|={abs(r_app):.5f}",
            flush=True,
        )

    consensus_16 = sorted(list(set.intersection(*fold_sets)))
    fs_report["consensus_16"] = consensus_16
    exog_13 = [c for c in consensus_16 if not c.startswith("load_national_lag")]
    fs_report["exog_13"] = exog_13
    print(f">>> CHỐT 16 BIẾN ĐỒNG THUẬN 3/3 FOLDS: {consensus_16}", flush=True)
    print(f">>> CHỐT 14 KÊNH CHUỖI (load + 13 ngoại sinh): {['load_national'] + exog_13}", flush=True)

    print("\n" + "=" * 88, flush=True)
    print("PHẦN 2: DÒ SIÊU THAM SỐ SẠCH TRÊN FOLD 2 (BATCH_SIZE=256, KHÔNG RÒ RỈ VAL/TEST)", flush=True)
    print("=" * 88, flush=True)

    t_tr_end = pd.Timestamp("2025-06-30 23:00:00")
    t_va_start = pd.Timestamp("2025-07-08 00:00:00")
    t_va_end = pd.Timestamp("2025-11-16 23:00:00")

    df_tr_f2 = df[df["datetime"] <= t_tr_end].copy().reset_index(drop=True)
    df_va_f2 = df[(df["datetime"] >= t_va_start) & (df["datetime"] <= t_va_end)].copy().reset_index(drop=True)
    print(f"Fold 2: Train={len(df_tr_f2):,}h | Gap=168h | Val={len(df_va_f2):,}h (KHÓA CỨNG TEST 2026)", flush=True)

    scaler_f2 = StandardScaler()
    scaler_f2.fit(df_tr_f2[exog_13].values)

    seq_cache = {}
    def get_seq_f2(L_val):
        if L_val in seq_cache:
            return seq_cache[L_val]
        df_sub = df[df["datetime"] <= t_va_end].copy().reset_index(drop=True)
        df_sub[exog_13] = scaler_f2.transform(df_sub[exog_13].values)
        seq_cols = [target_col] + exog_13
        raw = df_sub[seq_cols].values.astype(np.float32)
        N = len(df_sub)
        X_a = np.zeros((N - L_val, L_val, len(seq_cols)), dtype=np.float32)
        y_a = np.zeros((N - L_val, 1), dtype=np.float32)
        ts_a = df_sub["datetime"].iloc[L_val:].reset_index(drop=True)
        for i in range(L_val, N):
            X_a[i - L_val] = raw[i - L_val : i]
            y_a[i - L_val, 0] = raw[i, 0]
        idx_tr = np.where(ts_a <= t_tr_end)[0]
        idx_va = np.where((ts_a >= t_va_start) & (ts_a <= t_va_end))[0]
        pack = (
            torch.tensor(X_a[idx_tr], dtype=torch.float32),
            torch.tensor(y_a[idx_tr], dtype=torch.float32),
            torch.tensor(X_a[idx_va], dtype=torch.float32),
            y_a[idx_va, 0],
            len(seq_cols),
        )
        seq_cache[L_val] = pack
        return pack

    print("\n>>> [1/3] GRID SEARCH SẠCH CHO XGBOOST (CẮT 10% ĐUÔI TRAIN DỪNG SỚM, CHẤM TRÊN VAL FOLD 2):", flush=True)
    n_tr_f2 = len(df_tr_f2)
    n_val_in = int(n_tr_f2 * 0.1)
    df_xgb_in_tr = df_tr_f2.iloc[:-n_val_in]
    df_xgb_in_va = df_tr_f2.iloc[-n_val_in:]

    X_xgb_tr, y_xgb_tr = df_xgb_in_tr[consensus_16].values, df_xgb_in_tr[target_col].values
    X_xgb_es, y_xgb_es = df_xgb_in_va[consensus_16].values, df_xgb_in_va[target_col].values
    X_xgb_va, y_xgb_va = df_va_f2[consensus_16].values, df_va_f2[target_col].values

    xgb_grid_rows = []
    for depth in (4, 6, 8):
        for lr in (0.01, 0.03, 0.05, 0.10):
            for mcw in (1, 5):
                m_x = xgb.XGBRegressor(
                    n_estimators=1000, learning_rate=lr, max_depth=depth,
                    min_child_weight=mcw, subsample=0.8, colsample_bytree=0.8,
                    early_stopping_rounds=30, random_state=42, n_jobs=-1,
                )
                m_x.fit(X_xgb_tr, y_xgb_tr, eval_set=[(X_xgb_es, y_xgb_es)], verbose=False)
                p_va = m_x.predict(X_xgb_va)
                mt = calc_metrics(y_xgb_va, p_va)
                row = {
                    "max_depth": depth, "learning_rate": lr, "min_child_weight": mcw,
                    "best_iteration": int(m_x.best_iteration), **mt,
                }
                xgb_grid_rows.append(row)
                print(
                    f"  * depth={depth} | lr={lr:<4} | mcw={mcw} | trees={m_x.best_iteration:3d} -> "
                    f"Val MAE={mt['mae']:6.2f} MW | RMSE={mt['rmse']:7.2f} | WAPE={mt['wape']:.2f}%",
                    flush=True,
                )

    best_xgb = min(xgb_grid_rows, key=lambda r: r["mae"])
    print(
        f">>> CHỐT XGBOOST TỐI ƯU: max_depth={best_xgb['max_depth']}, lr={best_xgb['learning_rate']}, "
        f"min_child_weight={best_xgb['min_child_weight']} (Val MAE={best_xgb['mae']:.2f} MW)",
        flush=True,
    )

    print("\n>>> [2/3] DÒ SIÊU THAM SỐ CHO iTransformer (14 KÊNH, EPOCHS=8, BATCH=256):", flush=True)
    it_lookback_rows, it_lr_rows, it_loss_rows, it_arch_rows = [], [], [], []

    for L_v in (12, 24, 48, 72):
        Xtr, ytr, Xva, yva, Fn = get_seq_f2(L_v)
        m = iTransformer(Fn, L_v, 1, d_model=32, n_layers=2, n_heads=4, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=3e-3, loss_name="SmoothL1", epochs=8)
        it_lookback_rows.append({"lookback": L_v, **r})
        print(f"  [iTrans Lookback] L={L_v:2d}h -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_it_L = min(it_lookback_rows, key=lambda r: r["mae"])["lookback"]

    Xtr, ytr, Xva, yva, Fn = get_seq_f2(best_it_L)
    for lr_v in (5e-4, 1e-3, 3e-3, 5e-3, 1e-2):
        m = iTransformer(Fn, best_it_L, 1, d_model=32, n_layers=2, n_heads=4, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=lr_v, loss_name="SmoothL1", epochs=8)
        it_lr_rows.append({"learning_rate": lr_v, **r})
        print(f"  [iTrans LR @ L={best_it_L}h] lr={lr_v:<6} -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_it_lr = min(it_lr_rows, key=lambda r: r["mae"])["learning_rate"]

    for ls_v in ("MSE", "MAE", "Huber", "SmoothL1"):
        m = iTransformer(Fn, best_it_L, 1, d_model=32, n_layers=2, n_heads=4, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=best_it_lr, loss_name=ls_v, epochs=8)
        it_loss_rows.append({"loss_function": ls_v, **r})
        print(f"  [iTrans Loss @ L={best_it_L}h, lr={best_it_lr}] {ls_v:<8} -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f}", flush=True)
    best_it_loss = min(it_loss_rows, key=lambda r: r["mae"])["loss_function"]

    for dm, nl, nh in ((32, 2, 4), (64, 2, 4), (32, 3, 4)):
        m = iTransformer(Fn, best_it_L, 1, d_model=dm, n_layers=nl, n_heads=nh, dropout=0.1)
        n_p = sum(p.numel() for p in m.parameters())
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=best_it_lr, loss_name=best_it_loss, epochs=8)
        it_arch_rows.append({"d_model": dm, "n_layers": nl, "n_heads": nh, "params": n_p, **r})
        print(f"  [iTrans Arch] d={dm}, layers={nl}, heads={nh} ({n_p:,}p) -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_it_arch = min(it_arch_rows, key=lambda r: r["mae"])

    best_itrans = {
        "lookback": int(best_it_L),
        "learning_rate": float(best_it_lr),
        "loss_function": str(best_it_loss),
        "d_model": int(best_it_arch["d_model"]),
        "n_layers": int(best_it_arch["n_layers"]),
        "n_heads": int(best_it_arch["n_heads"]),
        "epochs": 8,
        "dropout": 0.1,
        "val_mae": round(best_it_arch["mae"], 2),
    }
    print(f">>> CHỐT iTransformer TỐI ƯU: {best_itrans}", flush=True)

    print("\n>>> [3/3] DÒ SIÊU THAM SỐ CHO S-MAMBA (14 KÊNH, EPOCHS=5, BATCH=256):", flush=True)
    sm_lookback_rows, sm_lr_rows, sm_loss_rows, sm_arch_rows = [], [], [], []

    for L_v in (12, 24, 48, 72):
        Xtr, ytr, Xva, yva, Fn = get_seq_f2(L_v)
        m = SMamba(Fn, L_v, 1, d_model=32, n_layers=2, d_state=16, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=3e-3, loss_name="SmoothL1", epochs=5)
        sm_lookback_rows.append({"lookback": L_v, **r})
        print(f"  [S-Mamba Lookback] L={L_v:2d}h -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_sm_L = min(sm_lookback_rows, key=lambda r: r["mae"])["lookback"]

    Xtr, ytr, Xva, yva, Fn = get_seq_f2(best_sm_L)
    for lr_v in (5e-4, 1e-3, 3e-3, 5e-3, 1e-2):
        m = SMamba(Fn, best_sm_L, 1, d_model=32, n_layers=2, d_state=16, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=lr_v, loss_name="SmoothL1", epochs=5)
        sm_lr_rows.append({"learning_rate": lr_v, **r})
        print(f"  [S-Mamba LR @ L={best_sm_L}h] lr={lr_v:<6} -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_sm_lr = min(sm_lr_rows, key=lambda r: r["mae"])["learning_rate"]

    for ls_v in ("MSE", "MAE", "Huber", "SmoothL1"):
        m = SMamba(Fn, best_sm_L, 1, d_model=32, n_layers=2, d_state=16, dropout=0.1)
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=best_sm_lr, loss_name=ls_v, epochs=5)
        sm_loss_rows.append({"loss_function": ls_v, **r})
        print(f"  [S-Mamba Loss @ L={best_sm_L}h, lr={best_sm_lr}] {ls_v:<8} -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f}", flush=True)
    best_sm_loss = min(sm_loss_rows, key=lambda r: r["mae"])["loss_function"]

    for dm, nl, ds in ((32, 2, 16), (64, 2, 16), (32, 3, 16)):
        m = SMamba(Fn, best_sm_L, 1, d_model=dm, n_layers=nl, d_state=ds, dropout=0.1)
        n_p = sum(p.numel() for p in m.parameters())
        r = train_and_eval_seq(m, Xtr, ytr, Xva, yva, lr=best_sm_lr, loss_name=best_sm_loss, epochs=5)
        sm_arch_rows.append({"d_model": dm, "n_layers": nl, "d_state": ds, "params": n_p, **r})
        print(f"  [S-Mamba Arch] d={dm}, layers={nl}, state={ds} ({n_p:,}p) -> Val MAE={r['mae']:6.2f} MW | RMSE={r['rmse']:7.2f} | {r['time_s']:4.1f}s", flush=True)
    best_sm_arch = min(sm_arch_rows, key=lambda r: r["mae"])

    best_smamba = {
        "lookback": int(best_sm_L),
        "learning_rate": float(best_sm_lr),
        "loss_function": str(best_sm_loss),
        "d_model": int(best_sm_arch["d_model"]),
        "n_layers": int(best_sm_arch["n_layers"]),
        "d_state": int(best_sm_arch["d_state"]),
        "epochs": 5,
        "dropout": 0.1,
        "val_mae": round(best_sm_arch["mae"], 2),
    }
    print(f">>> CHỐT S-MAMBA TỐI ƯU: {best_smamba}", flush=True)

    results_summary = {
        "feature_selection_3fold": fs_report,
        "best_hyperparams": {
            "XGBoost": {
                "max_depth": int(best_xgb["max_depth"]),
                "learning_rate": float(best_xgb["learning_rate"]),
                "min_child_weight": int(best_xgb["min_child_weight"]),
                "subsample": 0.8,
                "colsample_bytree": 0.8,
                "n_estimators": 1000,
                "early_stopping_rounds": 30,
                "val_mae": round(best_xgb["mae"], 2),
            },
            "iTransformer": best_itrans,
            "S_Mamba": best_smamba,
        },
        "xgboost_search": xgb_grid_rows,
        "itransformer_search": {
            "lookback": it_lookback_rows,
            "learning_rate": it_lr_rows,
            "loss_function": it_loss_rows,
            "architecture": it_arch_rows,
        },
        "smamba_search": {
            "lookback": sm_lookback_rows,
            "learning_rate": sm_lr_rows,
            "loss_function": sm_loss_rows,
            "architecture": sm_arch_rows,
        },
    }

    json_path = os.path.join(OUT_DIR, "hyperparameter_tuning_results.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(results_summary, f, ensure_ascii=False, indent=2)
    print(f"\n>>> Đã lưu kết quả dò siêu tham số: {json_path}", flush=True)

    plt.figure(figsize=(10, 5))
    lrs = [r["learning_rate"] for r in sm_lr_rows]
    plt.plot(lrs, [r["mae"] for r in sm_lr_rows], "o-", color="#27ae60", lw=2.3, ms=8, label=f"S-Mamba (L={best_sm_L}h)")
    plt.plot(lrs, [r["mae"] for r in it_lr_rows], "s--", color="#2980b9", lw=2.1, ms=8, label=f"iTransformer (L={best_it_L}h)")
    plt.xscale("log")
    plt.title("KHẢO SÁT TỐC ĐỘ HỌC (LEARNING RATE) TRÊN FOLD 2 — S-MAMBA vs iTRANSFORMER", fontsize=11.5, fontweight="bold", pad=10)
    plt.xlabel("Learning Rate (Log Scale)", fontsize=11)
    plt.ylabel("Validation MAE (MW)", fontsize=11)
    plt.grid(True, which="both", ls=":", alpha=0.6)
    plt.legend(frameon=True, facecolor="white")
    plt.tight_layout()
    p1 = os.path.join(OUT_DIR, "tuning_learning_rate_curve.png")
    plt.savefig(p1, dpi=220); plt.close()

    plt.figure(figsize=(9.5, 5))
    x = np.arange(4); w = 0.35
    lnames = [r["loss_function"] for r in sm_loss_rows]
    b1 = plt.bar(x - w/2, [r["mae"] for r in it_loss_rows], w, color="#2980b9", alpha=0.88, edgecolor="black", label="iTransformer")
    b2 = plt.bar(x + w/2, [r["mae"] for r in sm_loss_rows], w, color="#27ae60", alpha=0.88, edgecolor="black", label="S-Mamba")
    for b in list(b1) + list(b2):
        h = b.get_height()
        plt.text(b.get_x() + b.get_width()/2, h + 5, f"{h:.1f}", ha="center", va="bottom", fontsize=9, fontweight="bold")
    plt.xticks(x, lnames, fontsize=10.5)
    plt.ylim(0, max([r["mae"] for r in it_loss_rows + sm_loss_rows]) * 1.18)
    plt.title("SO SÁNH CÁC HÀM TỔN THẤT TRÊN FOLD 2 — iTRANSFORMER vs S-MAMBA", fontsize=11.5, fontweight="bold", pad=10)
    plt.ylabel("Validation MAE (MW)", fontsize=11)
    plt.grid(axis="y", ls=":", alpha=0.6)
    plt.legend(frameon=True)
    plt.tight_layout()
    p2 = os.path.join(OUT_DIR, "tuning_loss_function_comparison.png")
    plt.savefig(p2, dpi=220); plt.close()

    plt.figure(figsize=(9.5, 5))
    ls_x = [12, 24, 48, 72]
    plt.plot(ls_x, [r["mae"] for r in it_lookback_rows], "s--", color="#2980b9", lw=2.2, ms=8, label="iTransformer Val MAE (MW)")
    plt.plot(ls_x, [r["mae"] for r in sm_lookback_rows], "o-", color="#27ae60", lw=2.4, ms=8, label="S-Mamba Val MAE (MW)")
    plt.xticks(ls_x, ["L=12h\n(Nửa ngày)", "L=24h\n(1 ngày)", "L=48h\n(2 ngày)", "L=72h\n(3 ngày)"])
    plt.title("KHẢO SÁT ĐỘ DÀI CỬA SỔ LOOKBACK (L) TRÊN FOLD 2 — iTRANSFORMER vs S-MAMBA", fontsize=11.5, fontweight="bold", pad=10)
    plt.xlabel("Độ dài cửa sổ quan sát L (Giờ)", fontsize=11)
    plt.ylabel("Validation MAE (MW)", fontsize=11)
    plt.grid(True, ls=":", alpha=0.6)
    plt.legend(frameon=True)
    plt.tight_layout()
    p3 = os.path.join(OUT_DIR, "tuning_lookback_window_ablation.png")
    plt.savefig(p3, dpi=220); plt.close()

    best_mcw = best_xgb["min_child_weight"]
    df_xgb_hm = pd.DataFrame([r for r in xgb_grid_rows if r["min_child_weight"] == best_mcw])
    piv = df_xgb_hm.pivot(index="max_depth", columns="learning_rate", values="mae")
    plt.figure(figsize=(9, 5))
    im = plt.imshow(piv.values, cmap="YlGn_r", aspect="auto")
    plt.colorbar(im, label="Validation MAE (MW)")
    plt.xticks(range(len(piv.columns)), [str(x) for x in piv.columns])
    plt.yticks(range(len(piv.index)), [f"Depth {d}" for d in piv.index])
    plt.xlabel("Learning Rate", fontsize=11)
    plt.ylabel("Tree Max Depth", fontsize=11)
    for i in range(len(piv.index)):
        for j in range(len(piv.columns)):
            val = piv.values[i, j]
            plt.text(j, i, f"{val:,.1f}\nMW", ha="center", va="center",
                     color="black" if val > np.median(piv.values) else "white", fontweight="bold", fontsize=9.5)
    plt.title(f"MA TRẬN DÒ TÌM SIÊU THAM SỐ XGBOOST SẠCH (mcw={best_mcw}, FOLD 2 VAL MAE)", fontsize=11.5, fontweight="bold", pad=10)
    plt.tight_layout()
    p4 = os.path.join(OUT_DIR, "tuning_xgboost_grid_heatmap.png")
    plt.savefig(p4, dpi=220); plt.close()

    print(">>> ĐÃ XUẤT 4 BIỂU ĐỒ TUNING MỚI SANG data_exports/ml_results & ARTIFACT DIR!", flush=True)
    print("=" * 88, flush=True)
    print("HOÀN TẤT KIỂM CHỨNG CHỌN BIẾN & DÒ SIÊU THAM SỐ SẠCH!", flush=True)
    print("=" * 88, flush=True)


if __name__ == "__main__":
    main()
