"""Kéo đơn "Đối tác liên kết" từ TikTok Affiliate Center về BigQuery.

Biến môi trường
  GOOGLE_SERVICE_ACCOUNT_JSON  bắt buộc (như cũ)
  TIKTOK_COOKIE_RHYSMAN        bắt buộc (như cũ)
  TIKTOK_ORDER_URL             tùy chọn: URL đầy đủ copy từ F12 của request .../seller/orders/list
  TIKTOK_USER_AGENT            tùy chọn: user-agent của trình duyệt đã lấy cookie
  BACKFILL_FROM, BACKFILL_TO   tùy chọn: YYYY-MM-DD (giờ VN, tính cả hai đầu)
  DRY_RUN=1                    chỉ kéo và in tổng hợp, không đụng BigQuery
"""
import json
import os
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import urlsplit

import pandas as pd
import requests
from google.cloud import bigquery
from google.oauth2 import service_account

# Log tiếng Việt không làm job chết khi console Windows không phải UTF-8
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

PROJECT_ID = "rhysman-data-warehouse-488306"
DATASET_ID = "rhysman"
TABLE_ID = "fact_creator_doitac_tiktok"
TABLE_REF = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

API_PATH = "/api/oec/pay/statement/order/seller/orders/list"
DEFAULT_URL = (
    f"https://affiliate.tiktok.com{API_PATH}"
    "?user_language=vi-VN&aid=4331&app_name=i18n_ecom_alliance"
    "&device_platform=web&timezone_name=Asia%2FSaigon"
    "&shop_region=VN&oec_seller_id=7494545630022240481"
)
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36"
)

PARTNER_ORDERS = 2      # campaign_type: 1 = nhà sáng tạo, 2 = đối tác liên kết
PAGE_SIZE = 100         # 200 bị API từ chối
CHUNK_DAYS = 7          # API từ chối khoảng ngày quá dài
LOOKBACK_DAYS = 31
MAX_RETRY = 3
RETRY_WAIT = 5

TZ_VN = timezone(timedelta(hours=7))

SCHEMA = [
    bigquery.SchemaField("main_order_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("sponsor_id", "INTEGER"),
    bigquery.SchemaField("sponsor_name", "STRING"),
    bigquery.SchemaField("create_time", "DATETIME", mode="REQUIRED"),  # UTC, như dữ liệu cũ
    bigquery.SchemaField("sponsor_service_ratio", "NUMERIC"),
    bigquery.SchemaField("estimated_sponsor_cos_fee", "NUMERIC"),
    bigquery.SchemaField("actual_sponsor_cos_fee", "NUMERIC"),
    bigquery.SchemaField("shop_ads_commission_ratio", "NUMERIC"),
    bigquery.SchemaField("estimated_shop_ads_commission", "NUMERIC"),
    bigquery.SchemaField("actual_shop_ads_commission", "NUMERIC"),
]
COLUMNS = [f.name for f in SCHEMA]


# ---------------------------------------------------------------- TikTok API
def build_session():
    url = os.getenv("TIKTOK_ORDER_URL", "").strip() or DEFAULT_URL
    if urlsplit(url).path != API_PATH:
        raise RuntimeError(f"TIKTOK_ORDER_URL sai endpoint, phải là {API_PATH}")

    session = requests.Session()
    session.headers.update({
        "accept": "application/json, text/plain, */*",
        "content-type": "application/json",
        "origin": "https://affiliate.tiktok.com",
        "referer": "https://affiliate.tiktok.com/product/order?shop_region=VN",
        "user-agent": os.getenv("TIKTOK_USER_AGENT", "").strip() or DEFAULT_USER_AGENT,
        "cookie": os.environ["TIKTOK_COOKIE_RHYSMAN"].strip(),
    })
    return session, url


def fetch_page(session, url, start_ms, end_ms, cursor=None):
    """Trả về phần `data` của một trang; lỗi quá MAX_RETRY lần thì dừng job."""
    payload = {
        "query_size": PAGE_SIZE,
        "page_size": PAGE_SIZE,
        "affiliate_seller_search_condition": {
            "cod_type": 0,
            "campaign_type": PARTNER_ORDERS,
            "op_assist_order_type": 2,
            "order_create_time": {"start_time": start_ms, "end_time": end_ms},
        },
    }
    if cursor:
        payload["cursor"] = cursor

    for attempt in range(1, MAX_RETRY + 1):
        try:
            r = session.post(url, json=payload, timeout=30)
            r.raise_for_status()
            body = r.json()
            data = body.get("data")
            if body.get("code") != 0 or not isinstance(data, dict) or "total_count" not in data:
                raise RuntimeError(
                    f"code={body.get('code')}, message={body.get('message')!r}, keys={list(body)}"
                )
            return data
        except (requests.RequestException, ValueError, RuntimeError) as e:
            # Không in URL vì có thể chứa msToken/chữ ký
            detail = str(e) if isinstance(e, RuntimeError) else type(e).__name__
            status = getattr(getattr(e, "response", None), "status_code", None)
            print(f"  API lỗi {attempt}/{MAX_RETRY}: {detail} (HTTP {status or 'n/a'})")
            if attempt == MAX_RETRY:
                raise RuntimeError(
                    f"TikTok API lỗi sau {MAX_RETRY} lần: {detail}. "
                    "Kiểm tra cookie, TIKTOK_ORDER_URL và user-agent."
                ) from None
            time.sleep(RETRY_WAIT)


def fetch_window(session, url, start_ms, end_ms):
    """Kéo hết các trang của một khoảng và đối chiếu với total_count."""
    for attempt in range(1, MAX_RETRY + 1):
        items, cursor, seen = [], None, set()
        while True:
            data = fetch_page(session, url, start_ms, end_ms, cursor)
            items.extend(data.get("sku_order_list") or [])
            if not data.get("has_more"):
                break
            cursor = data.get("next_cursor")
            if not cursor or cursor in seen:
                raise RuntimeError("Phân trang lỗi: cursor trống hoặc bị lặp")
            seen.add(cursor)
            time.sleep(0.3)

        total = int(data["total_count"])
        if len(items) == total:
            return items
        print(f"  Kéo được {len(items)}/{total} dòng, thử lại {attempt}/{MAX_RETRY}")
        time.sleep(RETRY_WAIT)
    raise RuntimeError("Số dòng kéo về không khớp total_count, dừng để tránh nạp thiếu")


# ------------------------------------------------------------------ Chuyển đổi
def parse_ratio(value):
    """'15%' -> 15 (dữ liệu cũ lưu 15, không phải 0.15)."""
    if value in (None, ""):
        return None
    return Decimal(str(value).replace("%", "").strip())


def parse_money(value):
    """{'amount': '29700', 'currency': 'VND', ...} -> 29700."""
    if not value or value.get("amount") in (None, ""):
        return None
    if value.get("currency") not in (None, "VND"):
        raise ValueError(f"Tiền tệ lạ: {value.get('currency')}")
    return Decimal(str(value["amount"]))


def parse_item(item):
    """Trả về (khóa chống trùng, dòng dữ liệu)."""
    base = item["sku_order_base_info_for_affiliate_seller"]
    fee = item.get("sku_order_commission_info_for_affiliate_seller") or {}
    order = base["sku_order_info"]
    partner = base.get("partner_info") or {}

    order_id = int(order["main_order_id"])
    partner_id = int(partner["partner_id"]) if partner.get("partner_id") else None
    create_time = datetime.fromtimestamp(0, timezone.utc) + timedelta(
        milliseconds=int(order["create_time"])
    )

    row = (
        order_id,
        partner_id,
        partner.get("partner_name"),
        create_time.replace(tzinfo=None),
        parse_ratio(fee.get("partner_standard_cos_ratio")),
        parse_money(fee.get("est_partner_standard_commission")),
        parse_money(fee.get("actual_partner_standard_commission")),
        parse_ratio(fee.get("shop_ads_cos_ratio")),
        parse_money(fee.get("est_shop_ads_commission")),
        parse_money(fee.get("actual_shop_ads_commission")),
    )
    return (order_id, order.get("sku_id"), partner_id), row


# -------------------------------------------------------------------- BigQuery
def build_bq_client():
    key = json.loads(os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"])
    credentials = service_account.Credentials.from_service_account_info(key)
    return bigquery.Client(credentials=credentials, project=PROJECT_ID)


def replace_window(client, df, start_utc, end_utc):
    """Nạp vào bảng tạm, rồi xóa + chèn trong một transaction.

    Lỗi ở bất kỳ bước nào thì dữ liệu cũ vẫn còn nguyên.
    """
    staging = f"{PROJECT_ID}.{DATASET_ID}._stg_{TABLE_ID}_{uuid.uuid4().hex[:12]}"
    table = bigquery.Table(staging, schema=SCHEMA)
    table.expires = datetime.now(timezone.utc) + timedelta(hours=6)
    client.create_table(table)
    try:
        client.load_table_from_dataframe(
            df,
            staging,
            job_config=bigquery.LoadJobConfig(schema=SCHEMA, write_disposition="WRITE_TRUNCATE"),
        ).result()

        cols = ", ".join(COLUMNS)
        client.query(
            f"""
            BEGIN TRANSACTION;
            DELETE FROM `{TABLE_REF}`
            WHERE create_time >= @start_utc AND create_time < @end_utc;
            INSERT INTO `{TABLE_REF}` ({cols}) SELECT {cols} FROM `{staging}`;
            COMMIT TRANSACTION;
            """,
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("start_utc", "DATETIME", start_utc),
                bigquery.ScalarQueryParameter("end_utc", "DATETIME", end_utc),
            ]),
        ).result()
    finally:
        client.delete_table(staging, not_found_ok=True)


# ------------------------------------------------------------------------ Main
def get_date_range():
    today = datetime.now(TZ_VN).date()
    raw_from = os.getenv("BACKFILL_FROM", "").strip()
    raw_to = os.getenv("BACKFILL_TO", "").strip()
    if raw_to and not raw_from:
        raise ValueError("Có BACKFILL_TO thì phải có BACKFILL_FROM")
    first = date.fromisoformat(raw_from) if raw_from else today - timedelta(days=LOOKBACK_DAYS)
    last = date.fromisoformat(raw_to) if raw_to else today
    if first > last:
        raise ValueError(f"Khoảng ngày sai: {first} > {last}")
    return first, last


def vn_midnight(d):
    return datetime(d.year, d.month, d.day, tzinfo=TZ_VN)


def to_ms(dt):
    return int(dt.timestamp()) * 1000


def run():
    first, last = get_date_range()
    print(f"Khoảng ngày (giờ VN): {first} -> {last}")

    session, url = build_session()
    rows = {}
    day = first
    while day <= last:
        chunk_end = min(day + timedelta(days=CHUNK_DAYS - 1), last)
        items = fetch_window(
            session, url,
            to_ms(vn_midnight(day)),
            to_ms(vn_midnight(chunk_end + timedelta(days=1))) - 1,
        )
        for item in items:
            key, row = parse_item(item)
            rows[key] = row
        print(f"{day} -> {chunk_end}: {len(items)} dòng")
        day = chunk_end + timedelta(days=1)

    if not rows:
        raise RuntimeError(
            f"API trả về 0 đơn cho {first} -> {last}. Dừng, không xóa dữ liệu cũ. "
            "Có thể TikTok lại đổi API."
        )

    df = pd.DataFrame(list(rows.values()), columns=COLUMNS)
    df["sponsor_id"] = df["sponsor_id"].astype("Int64")
    print(f"TỔNG: {len(df)} dòng, {df['main_order_id'].nunique()} đơn")
    for col in ("estimated_sponsor_cos_fee", "actual_sponsor_cos_fee",
                "estimated_shop_ads_commission", "actual_shop_ads_commission"):
        values = df[col].dropna()
        print(f"  {col}: {len(values)} dòng, tổng {sum(values, Decimal(0)):,}")

    if os.getenv("DRY_RUN", "").strip().lower() in ("1", "true", "yes"):
        print("DRY_RUN: không ghi BigQuery")
        return

    start_utc = vn_midnight(first).astimezone(timezone.utc).replace(tzinfo=None)
    end_utc = vn_midnight(last + timedelta(days=1)).astimezone(timezone.utc).replace(tzinfo=None)
    replace_window(build_bq_client(), df, start_utc, end_utc)
    print(f"✅ Đã thay {len(df)} dòng trong BigQuery")


if __name__ == "__main__":
    run()
