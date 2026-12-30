import os
import time
import logging
import httpx
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)

CAMPAIGN_TYPES = {
    "TEXT_CAMPAIGN": "Поиск / РСЯ",
    "UNIFIED_CAMPAIGN": "Единая перформанс",
    "DYNAMIC_TEXT_CAMPAIGN": "Динамическая",
    "SMART_CAMPAIGN": "Смарт-баннеры",
    "MOBILE_APP_CAMPAIGN": "Мобильная",
    "CPM_BANNER_CAMPAIGN": "Медийная",
}

def get_direct_token():
    return os.getenv("YANDEX_DIRECT_TOKEN") or os.getenv("YANDEX_OAUTH_TOKEN") or ""

def fetch_direct_campaigns():
    token = get_direct_token()
    if not token:
        logger.warning("Нет токена Яндекс.Директа")
        return []

    url = "https://api.direct.yandex.com/json/v5/campaigns"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept-Language": "ru",
        "Content-Type": "application/json",
    }
    payload = {
        "method": "get",
        "params": {
            "SelectionCriteria": {},
            "FieldNames": ["Id", "Name", "Type", "Status", "State", "DailyBudget", "StartDate"],
            "TextCampaignFieldNames": ["BiddingStrategy"],
            "UnifiedCampaignFieldNames": ["BiddingStrategy"],
            "DynamicTextCampaignFieldNames": ["BiddingStrategy"],
            "SmartCampaignFieldNames": ["BiddingStrategy"],
        }
    }

    try:
        with httpx.Client(timeout=30) as client:
            response = client.post(url, headers=headers, json=payload)
        if response.status_code != 200:
            logger.error(f"Директ campaigns HTTP {response.status_code}: {response.text[:300]}")
            return []
        data = response.json()
        if "error" in data:
            logger.error(f"Директ campaigns API error: {data['error']}")
            return []
        campaigns = (data.get("result") or {}).get("Campaigns") or []
        res = []
        for c in campaigns:
            if not c.get("Id"):
                continue
            budget_raw = (c.get("DailyBudget") or {}).get("Amount") or 0
            daily_rub = int(round(float(budget_raw) / 1_000_000)) if budget_raw else 0
            if not daily_rub:
                sub = c.get("TextCampaign") or c.get("UnifiedCampaign") or c.get("DynamicTextCampaign") or c.get("SmartCampaign") or {}
                bs = sub.get("BiddingStrategy") or {}
                s_bs = bs.get("Search") or {}
                if not s_bs or s_bs.get("BiddingStrategyType") == "SERVING_OFF":
                    s_bs = bs.get("Network") or s_bs
                for bk in ("WbMaximumClicks", "AverageCpa", "PayForConversion", "AverageCpc", "AverageCpaMultipleGoals", "WbMaximumConversionRate"):
                    if isinstance(s_bs.get(bk), dict) and s_bs[bk].get("WeeklySpendLimit"):
                        daily_rub = int(round((float(s_bs[bk]["WeeklySpendLimit"]) / 1_000_000) / 7.0))
                        break
            ctype = c.get("Type") or ""
            res.append({
                "campaign_id": str(c.get("Id")),
                "name": c.get("Name") or f"Кампания #{c.get('Id')}",
                "campaign_type": CAMPAIGN_TYPES.get(ctype, ctype),
                "daily_budget": daily_rub,
                "start_date": c.get("StartDate") or "",
                "state": c.get("State") or "",
                "status": c.get("Status") or "",
            })
        return res
    except Exception as e:
        logger.error(f"Ошибка при получении списка кампаний Директа: {e}")
        return []

def _request_direct_report(token: str, date_from: str, date_to: str, fields: list):
    url = "https://api.direct.yandex.com/json/v5/reports"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept-Language": "ru",
        "Content-Type": "application/json",
        "returnMoneyInMicros": "false",
        "skipReportHeader": "true",
        "skipReportSummary": "true",
    }
    payload = {
        "params": {
            "SelectionCriteria": {"DateFrom": date_from, "DateTo": date_to},
            "FieldNames": fields,
            "ReportName": f"MA_{date_from}_{date_to}_{len(fields)}_{int(time.time())}",
            "ReportType": "CAMPAIGN_PERFORMANCE_REPORT",
            "DateRangeType": "CUSTOM_DATE",
            "Format": "TSV",
            "IncludeVAT": "YES",
            "IncludeDiscount": "NO"
        }
    }
    for attempt in range(15):
        try:
            with httpx.Client(timeout=90) as client:
                response = client.post(url, headers=headers, json=payload)
            if response.status_code in (201, 202):
                wait_sec = int(response.headers.get("retryIn") or 5)
                time.sleep(min(max(wait_sec, 3), 15))
                continue
            if response.status_code != 200:
                logger.error(f"Ошибка Директ Reports HTTP {response.status_code}: {response.text[:400]}")
                return None
            return response.text
        except Exception as e:
            logger.error(f"Ошибка запроса отчёта Директа (попытка {attempt + 1}): {e}")
            time.sleep(3)
    return None

def _safe_float(val):
    if not val or val == "--":
        return 0.0
    try:
        return float(str(val).replace(",", "."))
    except ValueError:
        return 0.0

def _parse_tsv_report(text_resp: str):
    if not text_resp:
        return []
    lines = [l.strip() for l in text_resp.strip().splitlines() if l.strip()]
    if len(lines) < 2:
        return []
    headers_row = lines[0].split("\t")
    result = []
    for line in lines[1:]:
        if line.startswith("Total rows"):
            continue
        row = line.split("\t")
        if len(row) != len(headers_row):
            continue
        data = dict(zip(headers_row, row))
        if not data.get("Date") or not data.get("CampaignId") or data.get("Date") == "--":
            continue
        result.append({
            "date": data["Date"],
            "campaign_id": str(data["CampaignId"]),
            "campaign_name": data.get("CampaignName") or "Без названия",
            "cost": int(round(_safe_float(data.get("Cost")))),
            "clicks": int(_safe_float(data.get("Clicks"))),
            "impressions": int(_safe_float(data.get("Impressions"))),
            "conversions": int(_safe_float(data.get("Conversions"))),
            "bounce_rate": round(_safe_float(data.get("BounceRate")), 2),
        })
    return result

def fetch_direct_stats(days: int = 90, date_from_override: str = None):
    token = get_direct_token()
    if not token:
        logger.warning("Нет токена Яндекс.Директа")
        return []

    end_dt = datetime.now()
    if date_from_override:
        try:
            start_dt = datetime.strptime(date_from_override, "%Y-%m-%d")
        except Exception:
            start_dt = end_dt - timedelta(days=365)
    elif days is not None:
        start_dt = end_dt - timedelta(days=days)
    else:
        start_dt = datetime(2025, 1, 1)

    if start_dt > end_dt:
        start_dt = end_dt - timedelta(days=30)

    full_fields = ["Date", "CampaignId", "CampaignName", "Impressions", "Clicks", "Cost", "Conversions", "BounceRate"]
    core_fields = ["Date", "CampaignId", "CampaignName", "Impressions", "Clicks", "Cost"]

    result = []
    cur = start_dt
    while cur <= end_dt:
        chunk_end = min(cur + timedelta(days=179), end_dt)
        d_from = cur.strftime("%Y-%m-%d")
        d_to = chunk_end.strftime("%Y-%m-%d")
        text_resp = _request_direct_report(token, d_from, d_to, full_fields)
        if text_resp is None:
            text_resp = _request_direct_report(token, d_from, d_to, core_fields)
        result.extend(_parse_tsv_report(text_resp))
        cur = chunk_end + timedelta(days=1)

    return result
