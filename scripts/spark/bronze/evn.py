"""Bronze ingestion for EVN daily power system operation news articles."""

from __future__ import annotations

from datetime import date, datetime
import re
import time
from urllib.parse import urljoin

from lxml import html
import requests

from bronze.bronze_utils import (
    BRONZE_NAMESPACE,
    CrawlResult,
    RunContext,
    build_bronze_record,
    run_bronze_ingestion,
)
from bronze.http_client import (
    DEFAULT_BROWSER_HEADERS,
    create_legacy_tls_session,
    validate_payload_common,
)
from utils.logging import create_logger

logger = create_logger(__name__)

BASE_URL = "https://www.evn.com.vn"
FIRST_URL = f"{BASE_URL}/vi-VN/news-l/Thong-tin-tom-tat-van-hanh-HTD-Quoc-gia-60-2015"
TARGET_PREFIX = "/d/vi-VN/news/Thong-tin-chung-ve-van-hanh-he-thong-dien-Quoc-gia-ngay-"
NAMESPACE = BRONZE_NAMESPACE
TABLE_NAME = f"{BRONZE_NAMESPACE}.evn"
HEADERS = DEFAULT_BROWSER_HEADERS

DATE_RE = re.compile(r"ngay-(\d+)")
CONTENT_DATE_RE = re.compile(r"ngày\s+(\d{1,2})[/-](\d{1,2})[/-](\d{4})")


def _parse_date(day: str, month: str, year: str) -> date | None:
    """Parse day, month, and year strings into a date object."""
    try:
        return date(int(year), int(month), int(day))
    except ValueError:
        return None


def _extract_source_data_date_from_url(url: str) -> date | None:
    """Extract source data date from an EVN article URL."""
    match = DATE_RE.search(url)
    if not match or len(match.group(1)) <= 4:
        return None

    value = match.group(1)
    year = value[-4:]
    day_month = value[:-4]

    if len(day_month) == 4:
        return _parse_date(day_month[:2], day_month[2:], year)
    if len(day_month) == 3:
        return _parse_date(day_month[:2], day_month[2:], year) or _parse_date(day_month[:1], day_month[1:], year)
    if len(day_month) == 2:
        return _parse_date(day_month[:1], day_month[1:], year)
    return None


def _extract_source_data_date_from_content(tree) -> date | None:
    """Extract source data date from article title/heading HTML."""
    title_text = tree.xpath("string(//h1)") or tree.xpath("string(//title)")
    match = CONTENT_DATE_RE.search(title_text)
    if not match:
        return None
    return _parse_date(*match.groups())


def _extract_source_data_date(url: str, tree) -> date | None:
    """Extract source data date from either URL or HTML content."""
    return _extract_source_data_date_from_url(url) or _extract_source_data_date_from_content(tree)


def _validate_evn_payload(text: str) -> tuple[bool, str | None]:
    """Validate EVN article HTML payload for empty response, maintenance, or captcha."""
    return validate_payload_common(text)


def _crawl_listing_pages(
    session: requests.Session,
    watermark: date | None,
    run_mode: str,
    start_date: date | None = None,
    end_date: date | None = None,
) -> set[str]:
    """Crawl listing pages to collect article links within the requested window."""
    links: set[str] = set()
    page = 1

    while True:
        response = session.get(FIRST_URL, params={"page": page}, headers=HEADERS, timeout=20)
        response.raise_for_status()

        tree = html.fromstring(response.content)
        page_links: set[str] = set()
        page_article_count = 0
        reached_boundary = False

        for a_tag in tree.xpath('//div[@id="ContentPlaceHolder1_ctl00_row2_container_col1"]//a[@href]'):
            url = a_tag.get("href")
            if not url:
                continue

            full_url = urljoin(BASE_URL, url)
            if not full_url.startswith(BASE_URL + TARGET_PREFIX):
                continue

            source_data_date = _extract_source_data_date_from_url(full_url)
            if source_data_date is None:
                continue

            page_article_count += 1
            if run_mode == "incremental":
                if watermark is not None and source_data_date <= watermark:
                    logger.info("Reached watermark at page %d: %s <= %s", page, source_data_date, watermark)
                    reached_boundary = True
                    break
                page_links.add(full_url)
            else:
                if source_data_date < start_date:
                    logger.info("Reached backfill start date at page %d: %s < %s", page, source_data_date, start_date)
                    reached_boundary = True
                    break
                if source_data_date <= end_date:
                    page_links.add(full_url)

        links.update(page_links)

        if reached_boundary:
            logger.info("Reached boundary (%s). Stop pagination.", run_mode)
            break
        if run_mode == "backfill" and page_article_count > 0 and not page_links:
            page += 1
            time.sleep(0.5)
            continue
        if page_article_count == 0:
            if page == 1:
                raise RuntimeError(
                    "No article links found on the first page. The EVN HTML structure or XPath may have changed."
                )
            logger.info("No article links found. Stop pagination.")
            break
        if not page_links:
            logger.info("No matching links. Stop pagination.")
            break

        page += 1
        time.sleep(0.5)

    return links


def _crawl_articles(
    session: requests.Session,
    links: set[str],
    ingestion_timestamp: datetime,
    ingest_date: str,
    batch_id: str,
    watermark: date | None,
    run_mode: str,
    start_date: date | None = None,
    end_date: date | None = None,
) -> tuple[list[dict], list[tuple[str, str]]]:
    """Fetch and validate individual EVN article pages."""
    records: list[dict] = []
    failed_items: list[tuple[str, str]] = []

    for index, link in enumerate(sorted(links), start=1):
        try:
            response = session.get(link, headers=HEADERS, timeout=20)
            response.raise_for_status()

            is_valid, error_reason = _validate_evn_payload(response.text)
            if not is_valid:
                logger.warning("Invalid payload for %s: %s", link, error_reason)
                failed_items.append((link, error_reason))
                continue

            source_data_date = _extract_source_data_date(link, html.fromstring(response.content))
            if source_data_date is None:
                logger.warning("Could not extract source_data_date: %s", link)
                continue

            if run_mode == "incremental":
                if watermark is not None and source_data_date <= watermark:
                    continue
            elif not (start_date <= source_data_date <= end_date):
                continue

            records.append(
                build_bronze_record(
                    batch_id=batch_id,
                    index=index,
                    source_name="evn",
                    source_url=link,
                    source_data_date=source_data_date.isoformat(),
                    ingestion_timestamp=ingestion_timestamp,
                    ingest_date=ingest_date,
                    raw=response.text,
                )
            )
            time.sleep(0.1)
        except requests.RequestException as error:
            logger.error("Failed: %s - %s", link, error)
            failed_items.append((link, f"REQUEST_ERROR: {error}"))

    return records, failed_items


def main(
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
) -> None:
    """Execute the main EVN crawling and ingestion process."""

    def _crawl(ctx: RunContext) -> CrawlResult:
        with create_legacy_tls_session(BASE_URL) as session:
            links = _crawl_listing_pages(
                session=session,
                watermark=ctx.watermark,
                run_mode=ctx.run_mode,
                start_date=ctx.start_date,
                end_date=ctx.end_date,
            )
            logger.info("Total unique links: %d", len(links))
            records, failed_items = _crawl_articles(
                session=session,
                links=links,
                ingestion_timestamp=ctx.ingestion_timestamp,
                ingest_date=ctx.ingest_date,
                batch_id=ctx.batch_id,
                watermark=ctx.watermark,
                run_mode=ctx.run_mode,
                start_date=ctx.start_date,
                end_date=ctx.end_date,
            )
        return CrawlResult(records=records, failed_items=failed_items, treat_empty_as_failure=bool(links))

    run_bronze_ingestion(
        app_name="ingest_evn",
        dataset_name="evn",
        table_name=TABLE_NAME,
        crawl_fn=_crawl,
        run_mode=run_mode,
        start_date=start_date,
        end_date=end_date,
        compute_incremental_range=False,
        fail_on_empty=True,
    )


if __name__ == "__main__":
    main()
