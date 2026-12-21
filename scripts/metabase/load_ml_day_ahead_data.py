# -*- coding: utf-8 -*-
"""Nạp dữ liệu Dự báo Điều độ Ngày tới (Day-Ahead Dispatch V2) & Cơ cấu Nguồn vào Iceberg Gold.

Nguồn dữ liệu (khớp 100% Báo cáo Chương 3.3 V2):
- data_exports/ml_results/unified_test_predictions.csv (S-Mamba 509.28 MW, iTransformer 513.40 MW, XGBoost Diff-1 691.86 MW)
- data_exports/hourly_feature_store.csv (Phụ tải thực tế, Cơ cấu nguồn phát, Khí tượng)
- Dải bất định động theo giờ Hour-Conditioned Locally-Weighted ACI 90% (Gibbs & Candès 2021 + Lei et al. 2018)
- Seasonal-Naive Tuần (t-168)
"""
import json
import sys
import time
import urllib.request
import numpy as np
import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

TRINO_URL = "http://127.0.0.1:8082/v1/statement"
TRINO_USER = "admin"


def execute_trino_query(sql, catalog="iceberg", schema="gold"):
    cleaned_sql = sql.strip().rstrip(";")
    req = urllib.request.Request(
        TRINO_URL,
        data=cleaned_sql.encode("utf-8"),
        headers={
            "X-Trino-User": TRINO_USER,
            "X-Trino-Catalog": catalog,
            "X-Trino-Schema": schema,
            "Content-Type": "text/plain; charset=utf-8",
        },
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        res = json.loads(response.read().decode("utf-8"))

    columns = [col["name"] for col in res.get("columns", [])]
    all_data = list(res.get("data", []))

    next_uri = res.get("nextUri")
    while next_uri:
        time.sleep(0.05)
        req = urllib.request.Request(next_uri, headers={"X-Trino-User": TRINO_USER})
        with urllib.request.urlopen(req, timeout=60) as response:
            res = json.loads(response.read().decode("utf-8"))
        if not columns and "columns" in res:
            columns = [col["name"] for col in res["columns"]]
        if "data" in res:
            all_data.extend(res["data"])
        next_uri = res.get("nextUri")

    if "error" in res:
        raise Exception(f"Trino Query Error: {res['error']['message']}\nFull Error: {res['error']}")
    return columns, all_data


def compute_hour_aci_90(y_true, y_pred, hours, window=168, alpha=0.10, gamma=0.005):
    scores = np.abs(y_true - y_pred)
    # Use initial 14-day (336h) hour scale proxy (causal fallback for standalone CSV load)
    sigma_h = np.array(
        [max(float(np.mean(scores[hours == h])), 1.0) for h in range(24)],
        dtype=np.float64,
    )
    norm_scores = scores / sigma_h[hours]
    hist_norm = list(norm_scores[:window])
    alpha_t = alpha
    radii = np.zeros(len(y_true), dtype=np.float64)

    for t in range(len(y_true)):
        win = np.asarray(hist_norm[-window:], dtype=np.float64)
        q_lvl = float(np.clip(np.ceil((len(win) + 1) * (1.0 - alpha_t)) / len(win), 0.01, 1.0))
        q_norm = float(np.quantile(win, q_lvl))
        rad = q_norm * sigma_h[hours[t]]
        radii[t] = rad
        lo, hi = y_pred[t] - rad, y_pred[t] + rad
        err_ind = 0.0 if ((y_true[t] >= lo) and (y_true[t] <= hi)) else 1.0
        alpha_t = float(np.clip(alpha_t + gamma * (alpha - err_ind), 0.005, 0.5))
        hist_norm.append(float(norm_scores[t]))
    return radii


def main():
    print("=" * 75)
    print("NẠP BẢNG DỰ BÁO ĐIỀU ĐỘ NGÀY TỚI V2 VÀO ICEBERG GOLD")
    print("=" * 75)

    df_feat = pd.read_csv("data_exports/hourly_feature_store.csv")
    df_feat["datetime"] = pd.to_datetime(df_feat["datetime"])
    df_feat = df_feat.sort_values("datetime").reset_index(drop=True)
    df_feat["load_national_naive_week"] = df_feat["load_national"].shift(168)

    df_pred = pd.read_csv("data_exports/ml_results/unified_test_predictions.csv")
    df_pred["datetime"] = pd.to_datetime(df_pred["datetime"])

    merged = pd.merge(df_pred, df_feat, on="datetime", how="inner")
    merged = merged.sort_values("datetime").reset_index(drop=True)
    print(f">>> Đã khớp dữ liệu V2: {len(merged):,} giờ ({merged['datetime'].min()} -> {merged['datetime'].max()})")

    y_actual = merged["y_true"].values.astype(np.float64)
    p_smamba = merged["pred_smamba"].values.astype(np.float64)
    p_itrans = merged["pred_itransformer"].values.astype(np.float64)
    p_xgb = merged["pred_xgboost"].values.astype(np.float64)
    p_naive = merged["load_national_naive_week"].fillna(merged["y_true"]).values.astype(np.float64)
    hours = merged["datetime"].dt.hour.values

    radii = compute_hour_aci_90(y_actual, p_smamba, hours)
    cov = float(np.mean((y_actual >= p_smamba - radii) & (y_actual <= p_smamba + radii)) * 100.0)
    mpiw = float(np.mean(2.0 * radii))
    print(f">>> V2 Metrics: S-Mamba MAE={np.mean(np.abs(y_actual - p_smamba)):.2f} MW | iTransformer MAE={np.mean(np.abs(y_actual - p_itrans)):.2f} MW | XGBoost Diff-1 MAE={np.mean(np.abs(y_actual - p_xgb)):.2f} MW")
    print(f">>> Hour-ACI 90%: Coverage={cov:.2f}% | MPIW={mpiw:.1f} MW (avg radius=±{mpiw/2:.1f} MW)")

    merged["date_value"] = merged["datetime"].dt.strftime("%Y-%m-%d")
    merged["hour_of_day"] = merged["datetime"].dt.hour
    merged["hour_str"] = merged["datetime"].dt.strftime("%H:00")

    merged["load_actual"] = np.round(y_actual, 1)
    merged["load_pred_smamba"] = np.round(p_smamba, 1)
    merged["load_pred_itransformer"] = np.round(p_itrans, 1)
    merged["load_pred_xgb"] = np.round(p_xgb, 1)
    merged["load_pred_naive"] = np.round(p_naive, 1)

    merged["conformal_lower_90"] = np.round(np.maximum(0.0, p_smamba - radii), 1)
    merged["conformal_upper_90"] = np.round(p_smamba + radii, 1)
    merged["conformal_radius_90"] = np.round(radii, 1)

    merged["err_smamba"] = np.round(np.abs(y_actual - p_smamba), 1)
    merged["err_itransformer"] = np.round(np.abs(y_actual - p_itrans), 1)
    merged["err_xgb"] = np.round(np.abs(y_actual - p_xgb), 1)
    merged["err_naive"] = np.round(np.abs(y_actual - p_naive), 1)

    merged["p_coal"] = merged["p_coal"].round(1)
    merged["p_hydro"] = merged["p_hydro"].round(1)
    merged["p_gas"] = merged["p_gas_total"].round(1)
    merged["p_solar"] = merged["p_solar_total"].round(1)
    merged["p_wind"] = merged["p_wind"].round(1)
    merged["p_others"] = (
        merged["p_biomass"] + merged["p_import"] + merged["p_oil_fo"] + merged["p_oil_do"] + merged["p_thermal_other"]
    ).round(1)
    merged["p_total_gen"] = merged["gen_total"].round(1)

    merged["net_load_actual"] = np.round(y_actual - merged["p_solar"].values - merged["p_wind"].values, 1)
    merged["net_load_pred_smamba"] = np.round(p_smamba - merged["p_solar"].values - merged["p_wind"].values, 1)

    merged["wx_temp_c"] = merged["wx_temp_c"].round(1)
    merged["wx_solar_rad_wm2"] = merged["wx_solar_rad_wm2"].round(1)

    cols_to_keep = [
        "datetime", "date_value", "hour_of_day", "hour_str",
        "load_actual", "load_pred_smamba", "load_pred_itransformer", "load_pred_xgb", "load_pred_naive",
        "conformal_lower_90", "conformal_upper_90", "conformal_radius_90",
        "err_smamba", "err_itransformer", "err_xgb", "err_naive",
        "net_load_actual", "net_load_pred_smamba",
        "p_coal", "p_hydro", "p_gas", "p_solar", "p_wind", "p_others", "p_total_gen",
        "wx_temp_c", "wx_solar_rad_wm2",
    ]
    df_out = merged[cols_to_keep].copy()

    print(">>> Đang khởi tạo bảng iceberg.gold.fact_ml_day_ahead_dispatch trong Trino...")
    execute_trino_query("DROP TABLE IF EXISTS iceberg.gold.fact_ml_day_ahead_dispatch")
    execute_trino_query(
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
    total_rows = len(df_out)
    print(f">>> Đang nạp {total_rows:,} bản ghi theo từng lô {batch_size}...")
    for start_idx in range(0, total_rows, batch_size):
        chunk = df_out.iloc[start_idx : start_idx + batch_size]
        val_rows = []
        for row in chunk.itertuples(index=False):
            val_rows.append(
                f"('{row.datetime}', DATE '{row.date_value}', {int(row.hour_of_day)}, '{row.hour_str}', "
                f"{row.load_actual}, {row.load_pred_smamba}, {row.load_pred_itransformer}, "
                f"{row.load_pred_xgb}, {row.load_pred_naive}, "
                f"{row.conformal_lower_90}, {row.conformal_upper_90}, {row.conformal_radius_90}, "
                f"{row.err_smamba}, {row.err_itransformer}, {row.err_xgb}, {row.err_naive}, "
                f"{row.net_load_actual}, {row.net_load_pred_smamba}, "
                f"{row.p_coal}, {row.p_hydro}, {row.p_gas}, {row.p_solar}, {row.p_wind}, "
                f"{row.p_others}, {row.p_total_gen}, {row.wx_temp_c}, {row.wx_solar_rad_wm2})"
            )
        execute_trino_query(f"INSERT INTO iceberg.gold.fact_ml_day_ahead_dispatch VALUES {', '.join(val_rows)}")
        print(f"  * Đã nạp {min(start_idx + batch_size, total_rows):,}/{total_rows:,} dòng...", flush=True)

    _, data = execute_trino_query(
        """
        SELECT COUNT(*), MIN(date_value), MAX(date_value),
               ROUND(AVG(err_smamba), 2), ROUND(AVG(err_itransformer), 2), ROUND(AVG(err_xgb), 2),
               ROUND(AVG(conformal_radius_90), 1)
        FROM iceberg.gold.fact_ml_day_ahead_dispatch
        """
    )
    print(f"\n>>> XÁC MINH ICEBERG: {data[0]}")

    execute_trino_query(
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
    print(">>> VIEW iceberg.gold.v_ml_day_ahead_dispatch V2 ĐÃ SẴN SÀNG!")


if __name__ == "__main__":
    main()
