import os
import sys

os.environ["ML_TORCH_THREADS"] = "4"
os.environ["OMP_NUM_THREADS"] = "4"
os.environ["MKL_NUM_THREADS"] = "4"
os.environ["TRINO_HOST"] = "127.0.0.1"
os.environ["TRINO_PORT"] = "8082"
os.environ["MINIO_ENDPOINT"] = "http://127.0.0.1:9000"
os.environ["WATERMARK_DB_HOST"] = "127.0.0.1"
os.environ["WATERMARK_DB_PORT"] = "5433"

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mlops_pipeline as mp


def main():
    mp._ensure_ml_tables()
    s3 = mp._s3_client()
    bucket = mp._s3_bucket()
    try:
        s3.head_object(Bucket=bucket, Key="ml_features/latest.parquet")
        df = mp._load_feature_df("ml_features/latest.parquet")
        common_max_key = int(df["date_key"].max())
        feature_meta = {
            "run_id": "bootstrap_v2_host",
            "common_max_date_key": common_max_key,
            "min_date": df["datetime"].min().strftime("%Y-%m-%d"),
            "max_date": df["datetime"].max().strftime("%Y-%m-%d"),
            "total_hours": int(len(df)),
            "s3_key": "ml_features/latest.parquet",
            "latest_s3_key": "ml_features/latest.parquet",
        }
        print(f"[Bootstrap] Reusing existing MinIO Feature Store: {feature_meta}", flush=True)
    except Exception:
        feature_meta = mp.build_sync_feature_store(run_id="bootstrap_v2_host")

    candidate_meta = mp.train_challenger_bundle(
        feature_meta, run_id="bootstrap_v2_host", seed=42, train_mode="scratch"
    )
    gate_res = mp.evaluate_champion_vs_challenger(
        feature_meta, candidate_meta, run_id="bootstrap_v2_host"
    )
    print(f"[Bootstrap] DONE: {gate_res}", flush=True)


if __name__ == "__main__":
    main()
