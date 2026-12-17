"""Raw NSMO BCSX generation mix reports (one Bronze row per report request)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from queue import Queue
import random
import ssl
import time

import certifi
import requests
from requests.adapters import HTTPAdapter

from bronze.bronze_utils import BRONZE_NAMESPACE, VN_TZ, build_bronze_record, write_raw_bronze
from bronze.control import get_watermark
from bronze.http_client import parse_retry_after
from utils.audit import record_task_metrics
from utils.logging import create_logger
from utils.spark import create_spark_session

logger = create_logger(__name__)
DATASET = "nsmo_power"
TABLE = f"{BRONZE_NAMESPACE}.nsmo_power"
URL = "https://www.nsmo.vn/api/services/app/Dashboard/GetTongHopCongSuatBcsxTheoLoaiHinh"
INTERMEDIATE_URL = "http://crt.sectigo.com/SectigoPublicServerAuthenticationCADVR36.crt"
INTERMEDIATE_SHA256 = "8c54c334b66ba4e426772af4a3f9136c19a1aec729fdb28c535c07a5a4ef22e0"
EXPECTED_SOURCES = frozenset({
    "Thủy điện", "Nhiệt điện than", "Tuabin khí (DO)", "Tuabin khí (GAS)",
    "Nhiệt điện dầu DO", "Nhiệt điện dầu FO", "Sinh khối", "Gió",
    "Mặt trời farm", "ĐMTMN (ĐC)", "Mua TQ", "Nhiệt điện khác",
})
FETCH_WORKERS = 8
WRITE_BATCH_DAYS = 128


def validate_report_payload(raw: str) -> tuple[list[str], str | None]:
    """Validate NSMO API response envelope at Bronze layer and return observed source names."""
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError) as exc:
        return [], f"INVALID_JSON:{exc}"
    if not isinstance(payload, dict):
        return [], "API_ENVELOPE_INVALID"
    if payload.get("success") is False:
        return [], "API_ENVELOPE_ERROR"
    result = payload.get("result")
    if not isinstance(result, dict):
        return [], "API_RESULT_INVALID"
    if result.get("status") is not True:
        return [], "API_STATUS_INVALID"
    data = result.get("data")
    if not isinstance(data, list) or not data:
        return [], "REPORT_DATA_INVALID"

    sources = [
        item["tenDuLieu"]
        for item in data
        if isinstance(item, dict) and isinstance(item.get("tenDuLieu"), str) and item["tenDuLieu"].strip()
    ]
    return sources, None


def _create_generation_mix_session() -> requests.Session:
    """Verify NSMO TLS with its pinned, otherwise omitted intermediate CA."""
    response = requests.get(INTERMEDIATE_URL, timeout=(5, 15))
    response.raise_for_status()
    intermediate = response.content
    if hashlib.sha256(intermediate).hexdigest() != INTERMEDIATE_SHA256:
        raise RuntimeError("NSMO intermediate CA fingerprint changed")
    context = ssl.create_default_context(cafile=certifi.where())
    context.load_verify_locations(cadata=ssl.DER_cert_to_PEM_cert(intermediate))

    class NsmoVerifiedAdapter(HTTPAdapter):
        def init_poolmanager(self, *args, **kwargs):
            return super().init_poolmanager(*args, ssl_context=context, **kwargs)

    session = requests.Session()
    session.mount("https://www.nsmo.vn/", NsmoVerifiedAdapter())
    return session


def _response_details(response):
    """Bound diagnostic output without logging the full report or headers."""
    details = {"http_status": response.status_code}
    try:
        payload = json.loads(response.text)
    except (TypeError, ValueError):
        details["body_format"] = "non-JSON"
    else:
        if isinstance(payload, dict):
            details["success"] = payload.get("success")
            result = payload.get("result")
            details["result_type"] = type(result).__name__
            if isinstance(result, dict):
                details["status"] = result.get("status")
                details["message"] = result.get("message")
            error = payload.get("error")
            if isinstance(error, dict):
                details["error_message"] = error.get("message")
    return json.dumps(details, ensure_ascii=True, default=str)[:1000]


def _fetch_report(session: requests.Session, report_date: date) -> requests.Response:
    """At most three attempts, including API failures in HTTP 200 responses."""
    for attempt in range(3):
        try:
            response = session.get(URL, params={"ngay": report_date.isoformat()}, timeout=(10, 30))
            if response.status_code == 429 or response.status_code >= 500:
                logger.warning("NSMO report %s attempt %d/3: %s", report_date, attempt + 1, _response_details(response))
                if attempt == 2:
                    response.raise_for_status()
                parsed_wait = parse_retry_after(response.headers.get("Retry-After"), strict=True)
                wait = min(2 ** attempt, 8) if parsed_wait is None else parsed_wait
                if not math.isfinite(wait) or wait < 0 or wait > 30:
                    raise RuntimeError(f"RETRY_AFTER_OUTSIDE_BUDGET:{wait}")
                time.sleep(wait + random.uniform(0, 0.25))
                continue

            response.raise_for_status()
            _, issue = validate_report_payload(response.text)
            if issue:
                logger.warning(
                    "NSMO report %s attempt %d/3: %s; %s",
                    report_date, attempt + 1, issue, _response_details(response),
                )
                if issue in {"API_STATUS_INVALID", "API_ENVELOPE_ERROR"} and attempt < 2:
                    time.sleep(min(2 ** attempt, 8) + random.uniform(0, 0.25))
                    continue
            return response
        except (requests.Timeout, requests.ConnectionError) as exc:
            logger.warning("NSMO report %s attempt %d/3: %s", report_date, attempt + 1, exc)
            if attempt == 2:
                raise
            time.sleep(min(2 ** attempt, 8) + random.uniform(0, 0.25))
    raise RuntimeError("HTTP_RETRY_EXHAUSTED")


def _run_ingestion(metrics, run_mode="incremental", start_date=None, end_date=None):
    if run_mode not in {"incremental", "backfill"}:
        raise ValueError("Unsupported run mode")

    checkpoint = get_watermark(DATASET)
    today = datetime.now(VN_TZ).date()
    if run_mode == "backfill":
        if not start_date or not end_date:
            raise ValueError("Backfill requires both dates")
        first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
    else:
        initial = date.fromisoformat(os.environ.get("NSMO_MIX_START_DATE", "2023-05-28"))
        first = checkpoint + timedelta(days=1) if checkpoint else initial
        last = date.fromisoformat(end_date) if end_date else today - timedelta(days=1)

    if first > last:
        if run_mode == "incremental":
            logger.info("NO_DATA: no report date due")
            return "NO_DATA", first, last
        raise ValueError("start_date must be less than or equal to end_date.")

    batch_id = metrics["run_id"]
    now = datetime.now(timezone.utc)
    ingest_date = now.astimezone(VN_TZ).date().isoformat()
    failures = []
    spark = None

    try:
        with ExitStack() as stack:
            sessions = Queue()
            for _ in range(FETCH_WORKERS):
                sessions.put(stack.enter_context(_create_generation_mix_session()))

            def _fetch_day(report_day):
                session = sessions.get()
                try:
                    response = _fetch_report(session, report_day)
                    sources, issue = validate_report_payload(response.text)
                    return report_day, response, sources, issue, None
                except (requests.RequestException, RuntimeError) as exc:
                    return report_day, None, None, None, str(exc)
                finally:
                    sessions.put(session)

            day_count = (last - first).days + 1
            with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as executor:
                for offset in range(0, day_count, WRITE_BATCH_DAYS):
                    days = (first + timedelta(days=i) for i in range(offset, min(offset + WRITE_BATCH_DAYS, day_count)))
                    records = []
                    latest_written_date = None
                    for current, response, sources, issue, error in executor.map(_fetch_day, days):
                        if error is not None:
                            failures.append(f"{current}:{error}")
                            continue
                        metrics["records_read"] += 1
                        if issue:
                            failures.append(f"{current}:{issue}:{_response_details(response)}")
                            continue
                        records.append(
                            build_bronze_record(
                                batch_id=batch_id,
                                index=metrics["records_written"] + len(records) + 1,
                                source_name="nsmo",
                                source_url=response.url,
                                source_data_date=current.isoformat(),
                                ingestion_timestamp=now,
                                ingest_date=ingest_date,
                                raw=response.text,
                            )
                        )
                        latest_written_date = current
                        new_sources = sorted(set(sources) - EXPECTED_SOURCES)
                        if new_sources:
                            logger.warning("NEW_SOURCE: Report %s has new sources: %s", current, new_sources)

                    if records:
                        watermark_date = max(checkpoint, latest_written_date) if checkpoint else latest_written_date
                        if spark is None:
                            spark = create_spark_session("ingest_nsmo_power")
                        write_raw_bronze(
                            spark, records, TABLE, ingest_date, watermark_date,
                            namespace=BRONZE_NAMESPACE, dataset_name=DATASET, update_watermark_after_write=True,
                        )
                        checkpoint = watermark_date
                        metrics["records_written"] += len(records)
                        logger.info(
                            "Wrote %d NSMO Power reports through %s (%d total)",
                            len(records), watermark_date, metrics["records_written"],
                        )
    finally:
        if spark is not None:
            spark.stop()

    if failures:
        raise RuntimeError("Generation mix ingestion incomplete: " + "; ".join(failures))
    logger.info("Fetched %d generation mix reports; Bronze watermark updated after write", metrics["records_written"])
    return "SUCCESS", first, last


def main(run_mode="incremental", start_date=None, end_date=None):
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    metrics = {"run_id": batch_id, "records_read": 0, "records_written": 0}
    state, first, last = _run_ingestion(metrics, run_mode, start_date, end_date)
    record_task_metrics(
        dataset_name=DATASET,
        records_read=metrics["records_read"],
        records_written=metrics["records_written"],
        records_rejected=0,
        mode=run_mode,
        start_date=first,
        end_date=last,
        status="NO_DATA" if state == "NO_DATA" else None,
    )


if __name__ == "__main__":
    main()
