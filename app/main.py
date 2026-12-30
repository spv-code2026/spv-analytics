from fastapi.responses import JSONResponse
import os
import json
import time
import csv
import re
import secrets
import base64
import httpx
import asyncio
import io
import logging
import calendar
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, Request, Response, Depends, HTTPException, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.templating import Jinja2Templates
from dotenv import load_dotenv
from sqlalchemy.exc import IntegrityError

from app.database import MangoCall
from app.calltracking import (
    enrich_entry_rows_with_calls,
    enrich_landing_rows_with_calls,
    extract_utm_from_text_blob,
    verify_mango_signature,
    ingest_mango_webhook,
    sync_mango_vpbx_calls,
    reconcile_mango_calls_cross_system,
    aggregate_calltracking_period,
)
from app.database import (
    SessionLocal, Event, init_db, DirectStat, DirectCampaign, WebhookQueue, SiteTouch,
    AiFeedback, get_db_storage_stats, compress_and_optimize_db, save_compressed_snapshot, load_compressed_snapshot,
)
from app.local_ai import train_local_ai, get_ml_bundle, get_ml_public_status, CAMPAIGN_ALIAS_MAP, score_entities_with_ai, build_global_analytics_insights
from app.campaign_advisor import analyze_campaign_deep, build_forecast_horizons, apply_direct_optimization, get_all_applied_counts, analyze_account_budgets, apply_account_budgets
from app.direct_api import fetch_direct_stats, fetch_direct_campaigns
from app.self_check import run_system_self_check, get_latest_self_check, recover_missing_lead_tiers_sync, recover_single_lead_tiers_async, is_lead_qualified_events, _is_work_stage, _has_sent_good_goal
from app.ai_brain import run_autonomous_brain_cycle, get_ai_brain_state, get_ai_brain_history
from app.roi_guard import run_roi_guard, get_roi_guard_state, get_roi_guard_config, save_roi_guard_config
from app.system_scanner import (
    run_full_system_scan,
    get_latest_system_health,
    get_system_health_history,
    touch_worker_heartbeat,
)
from app.metrika_cdp import (
    push_single_entity_to_cdp,
    sync_bitrix_history_to_metrika_cdp,
    upload_attributed_calls_to_metrika,
    inspect_direct_priority_goals,
    enable_direct_priority_goals,
)
from app.page_studio import scan_landing_page, launch_new_campaign_from_studio, apply_studio_plan_to_existing, get_studio_history
from app.section_docs import SECTIONS_REGISTRY, SECTIONS_BY_SLUG, get_section_live_snapshot, verify_all_blocks_consistency, run_cross_section_discrepancy_audit
from app.docx_report import build_executive_docx_report
from app.pdf_report import build_executive_pdf_report
from app.site_auditor import (
    run_full_site_audit,
    get_site_audit_dashboard_data,
    get_site_audit_config,
    save_site_audit_config,
    get_crawl_progress,
    should_run_scheduled_crawl,
    apply_direct_site_fix,
    rollback_direct_site_fix,
)
import threading

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

load_dotenv()
init_db()

app = FastAPI(title="SPV Analytics", docs_url="/api/docs", redoc_url="/api/redoc")
app.add_middleware(GZipMiddleware, minimum_size=1000)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://example-clinic.ru",
        "https://www.example-clinic.ru",
        "http://example-clinic.ru",
        "http://www.example-clinic.ru",
        "http://localhost:8080",
    ],
    allow_methods=["POST", "OPTIONS"],
    allow_headers=["Content-Type"],
)
templates = Jinja2Templates(directory="app/templates")

def format_money(val):
    try:
        v = int(round(float(val or 0)))
        return f"{v:,}".replace(",", " ")
    except Exception:
        return "0"

templates.env.filters["money"] = format_money

security = HTTPBasic()

def _decode_basic_text(val: str) -> str:
    s = str(val or "")
    try:
        return s.encode("latin-1").decode("utf-8")
    except Exception:
        return s

def _norm_login_key(val: str) -> str:
    s = _decode_basic_text(val).strip()
    trans = str.maketrans("АВСЕНКМОРТХавсенкмортх", "ABCEHKMOPTXabcehkmoptx")
    return s.translate(trans).lower()

def _parse_viewer_accounts() -> list[tuple[str, str]]:
    raw = (os.getenv("DASHBOARD_VIEWERS") or "").strip()
    out = []
    for item in raw.split(","):
        item = item.strip()
        if ":" not in item:
            continue
        u, p = item.split(":", 1)
        u, p = u.strip(), p.strip()
        if u and p:
            out.append((u, p))
    return out

def _safe_eq(a: str, b: str) -> bool:
    return secrets.compare_digest(str(a or "").encode("utf-8"), str(b or "").encode("utf-8"))

def verify_dashboard_access(request: Request):
    auth = (request.headers.get("Authorization") or "").strip()
    if not auth.lower().startswith("basic "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверный логин или пароль",
            headers={"WWW-Authenticate": 'Basic realm="SPV Analytics"'},
        )
    try:
        raw_bytes = base64.b64decode(auth.split(None, 1)[1].strip(), validate=True)
        try:
            decoded = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            decoded = raw_bytes.decode("latin-1")
        got_u, got_p = decoded.split(":", 1)
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверный логин или пароль",
            headers={"WWW-Authenticate": 'Basic realm="SPV Analytics"'},
        )
    username = os.getenv("DASHBOARD_USERNAME", "admin")
    password = os.getenv("DASHBOARD_PASSWORD", "change_me")
    if _safe_eq(got_u, username) and _safe_eq(got_p, password):
        return {"username": username, "role": "admin"}

    got_u_key = _norm_login_key(got_u)
    for vu, vp in _parse_viewer_accounts():
        vu_key = _norm_login_key(vu)
        if _safe_eq(got_u_key, vu_key) and _safe_eq(got_p, vp):
            return {"username": vu, "role": "viewer"}

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Неверный логин или пароль",
        headers={"WWW-Authenticate": "Basic"},
    )

def require_admin(user = Depends(verify_dashboard_access)):
    if user is True or (isinstance(user, dict) and user.get("role") == "admin"):
        return user
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Нет права доступа (у вас режим просмотра)",
    )

BITRIX_WEBHOOK = (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").rstrip("/") + "/"
_MISSING_B24_COMPANY_IDS: dict[str, float] = {}
_MISSING_B24_TTL = 6 * 3600


def _b24_company_is_missing(cpid: str) -> bool:
    key = str(cpid or "").strip()
    if not key or key == "0":
        return True
    ts = _MISSING_B24_COMPANY_IDS.get(key)
    if ts is None:
        return False
    if (time.time() - ts) > _MISSING_B24_TTL:
        _MISSING_B24_COMPANY_IDS.pop(key, None)
        return False
    return True


def _b24_company_mark_missing(cpid: str) -> None:
    key = str(cpid or "").strip()
    if not key or key == "0":
        return
    if len(_MISSING_B24_COMPANY_IDS) > 5000:
        _MISSING_B24_COMPANY_IDS.clear()
    _MISSING_B24_COMPANY_IDS[key] = time.time()


CLIENT_ID_FIELD = os.getenv("BITRIX24_CLIENT_ID_FIELD")
BAD_STATUS = os.getenv("BITRIX24_BAD_STATUS_ID") or "JUNK"
GOOD_STATUS = os.getenv("BITRIX24_GOOD_STATUS_ID") or "CONVERTED"
TARGET_STATUS = os.getenv("BITRIX24_TARGET_STATUS_ID") or "UC_TARGET"
TRADER_STATUS = os.getenv("BITRIX24_TRADER_STATUS_ID") or "UC_TRADER"
IN_PROCESS_STATUS = "IN_PROCESS"
YCLID_FIELD = os.getenv("BITRIX24_YCLID_FIELD", "UF_CRM_1794400452")

YANDEX_TOKEN = os.getenv("YANDEX_OAUTH_TOKEN")
METRIKA_COUNTER_ID = os.getenv("METRIKA_COUNTER_ID")
METRIKA_BAD_GOAL_ID = os.getenv("METRIKA_GOAL_ID") or "crm_lead_bad"
METRIKA_GOOD_GOAL_ID = os.getenv("METRIKA_GOOD_GOAL_ID") or "crm_lead_good"
METRIKA_TRADE_GOAL_ID = os.getenv("METRIKA_TRADE_GOAL_ID") or "crm_lead_trade"
METRIKA_INPROGRESS_GOAL_ID = os.getenv("METRIKA_INPROGRESS_GOAL_ID") or "crm_lead_inprogress"
METRIKA_NEW_GOAL_ID = os.getenv("METRIKA_NEW_GOAL_ID") or "crm_lead_new"
METRIKA_PROCESSED_GOAL_ID = os.getenv("METRIKA_PROCESSED_GOAL_ID") or "crm_lead_progress"

DEFAULT_DEAL_MAPPING = {
    "NEW": "crm_deal_new", "PREPARATION": "crm_deal_kp",
    "PREPAYMENT_INVOIC": "crm_deal_\u0441ontr", "PREPAYMENT_INVOICE": "crm_deal_\u0441ontr",
    "EXECUTING": "\u0434\u0435\u043b\u043a\u0430 \u0438\u0441\u043f\u043e\u043b\u043d\u0435\u043d\u0438\u0435",
    "FINAL_INVOICE": "crm_deal_paid",
    "WON": "crm_deal_sucess", "LOSE": "crm_deal_fail"
}

DEAL_STAGE_MAPPING = {
    "NEW": os.getenv("METRIKA_DEAL_1_GOAL_ID") or DEFAULT_DEAL_MAPPING["NEW"],
    "PREPARATION": os.getenv("METRIKA_DEAL_2_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPARATION"],
    "PREPAYMENT_INVOIC": os.getenv("METRIKA_DEAL_3_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPAYMENT_INVOIC"],
    "PREPAYMENT_INVOICE": os.getenv("METRIKA_DEAL_3_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPAYMENT_INVOICE"],
    "EXECUTING": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "FINAL_INVOICE": os.getenv("METRIKA_DEAL_5_GOAL_ID") or DEFAULT_DEAL_MAPPING["FINAL_INVOICE"],
    "WON": os.getenv("METRIKA_DEAL_6_GOAL_ID") or DEFAULT_DEAL_MAPPING["WON"],
    "LOSE": os.getenv("METRIKA_DEAL_LOSE_GOAL_ID") or DEFAULT_DEAL_MAPPING["LOSE"],
    "UC_5BEB87": os.getenv("METRIKA_DEAL_2_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPARATION"],
    "UC_VDYT40": os.getenv("METRIKA_DEAL_3_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPAYMENT_INVOICE"],
    "UC_HYVONJ": os.getenv("METRIKA_DEAL_3_GOAL_ID") or DEFAULT_DEAL_MAPPING["PREPAYMENT_INVOICE"],
    "UC_9TO4PM": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "UC_6LF1IQ": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "UC_DJ733Q": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "UC_VU3925": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "UC_HMFFWU": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
    "UC_ARY8H1": os.getenv("METRIKA_DEAL_4_GOAL_ID") or DEFAULT_DEAL_MAPPING["EXECUTING"],
}

DEAL_NAMES = {
    "NEW": "Сделка обращение", "PREPARATION": "Сделка КП",
    "PREPAYMENT_INVOIC": "Сделка аукционы/контракты", "PREPAYMENT_INVOICE": "Сделка аукционы/контракты",
    "EXECUTING": "Сделка исполнение", "FINAL_INVOICE": "Сделка оплаты",
    "WON": "Сделка успешна", "LOSE": "Сделка провалена", "APOLOGY": "Сделка отказ",
    "UC_5BEB87": "Сделка КП",
    "UC_VDYT40": "Сделка участие",
    "UC_HYVONJ": "Сделка торги",
    "UC_9TO4PM": "Сделка результаты",
    "UC_6LF1IQ": "Сделка подписание",
    "UC_DJ733Q": "Сделка исполнение",
    "UC_VU3925": "Сделка публикация ЧИ",
    "UC_HMFFWU": "Сделка соглашение",
    "UC_ARY8H1": "Сделка реализация",
}

_TEST_TITLE_RE = re.compile(
    r"(?:^|[\s_\-.,:/«\x22'(\[])(?:тест(?:ирован\w*|ов\w*)?|test(?:ing|_live)?)(?:$|[\s_\-.,:/»\x22')\]])",
    re.I,
)

def _is_test_title(title: str) -> bool:
    s = (title or "").strip()
    return bool(s and _TEST_TITLE_RE.search(s))

STATUS_NAMES = {
    "NEW": "Не обработан",
    "UC_TARGET": "Целевой (1 ур.)",
    "UC_TRADER": "Торгующий (2 ур.)",
    "IN_PROCESS": "В работе",
    "PROCESSED": "Обработан",
    "JUNK": "Некачественный",
    "CONVERTED": "Качественный (Сделка)"
}

SOURCE_NAMES = {
    "CALL": "Звонок", "EMAIL": "Почта", "WEB": "Сайт",
    "UC_GJBASN": "Форма CRM", "OTHER": "Другое", "": "Без источника"
}

STATE_LABELS = {
    "ON": ("Активна", "success"),
    "SUSPENDED": ("Пауза", "wait"),
    "ENDED": ("Завершена", "wait"),
    "OFF": ("Выкл", "wait"),
    "ARCHIVED": ("Архив", "bad"),
}

NO_AD_BUCKET = "Без рекламной кампании"
SEO_BUCKET = "SEO (Поиск)"
WP_PULL_URL = os.getenv("MA_WP_PULL_URL", "https://example-clinic.ru/wp-admin/admin-ajax.php")
WP_TOUCH_SECRET = os.getenv("MA_WP_TOUCH_SECRET", "")
_METRIKA_ENTRY_CACHE = {}

TRANSLIT_MAP = {
    'а':'a','б':'b','в':'v','г':'g','д':'d','е':'e','ё':'e','ж':'zh','з':'z','и':'i','й':'y',
    'к':'k','л':'l','м':'m','н':'n','о':'o','п':'p','р':'r','с':'s','т':'t','у':'u','ф':'f',
    'х':'h','ц':'ts','ч':'ch','ш':'sh','щ':'sch','ъ':'','ы':'y','ь':'','э':'e','ю':'yu','я':'ya'
}

SEO_SOURCES = {"seo", "yandex_organic", "google_organic", "organic"}
SEO_ENGINES = {"yandex", "google", "mail.ru", "rambler", "bing", "duckduckgo", "yahoo"}

def is_seo_utm(utm: dict) -> bool:
    if not utm:
        return False
    src = (utm.get("utm_source") or "").strip().lower()
    med = (utm.get("utm_medium") or "").strip().lower()
    camp = (utm.get("utm_campaign") or "").strip().lower()
    if med in ("organic", "seo") or src in SEO_SOURCES:
        return True
    if src in SEO_ENGINES and med in ("", "organic", "seo") and camp in ("", "seo", "seo_organic", "organic"):
        return True
    return False

def _to_utc_naive(dt_str: str) -> datetime:
    if not dt_str:
        return datetime.utcnow()
    s = str(dt_str).strip()
    if re.match(r"^\d{2}\.\d{2}\.\d{4}", s):
        try:
            dt = datetime.strptime(s[:19], "%d.%m.%Y %H:%M:%S")
            return dt - timedelta(hours=3)
        except Exception:
            pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            return dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt - timedelta(hours=3)
    except Exception:
        return datetime.utcnow()

def pull_wp_site_touches_sync(db) -> int:
    if not WP_PULL_URL or not WP_TOUCH_SECRET:
        return 0
    try:
        last_row = db.query(SiteTouch).filter(SiteTouch.wp_touch_id.isnot(None)).order_by(SiteTouch.wp_touch_id.desc()).first()
        after_id = int(last_row.wp_touch_id) if last_row and last_row.wp_touch_id else 0
        with httpx.Client(timeout=15) as hc:
            r = hc.get(WP_PULL_URL, params={"action": "ma_touches", "secret": WP_TOUCH_SECRET, "after_id": after_id})
        if r.status_code != 200:
            return 0
        data = r.json()
        items = data.get("items") or []
        added = 0
        for it in items:
            wid = int(it.get("id") or 0)
            if not wid:
                continue
            if db.query(SiteTouch).filter(SiteTouch.wp_touch_id == wid).first():
                continue
            ts_str = (it.get("created_at") or "").strip()
            try:
                created_dt = datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                created_dt = datetime.utcnow()
            db.add(SiteTouch(
                wp_touch_id=wid,
                touch_type=str(it.get("touch_type") or "")[:40],
                channel=str(it.get("channel") or "")[:40],
                client_id=str(it.get("client_id") or "")[:100],
                yclid=str(it.get("yclid") or "")[:140],
                utm_source=str(it.get("utm_source") or "")[:250],
                utm_medium=str(it.get("utm_medium") or "")[:250],
                utm_campaign=str(it.get("utm_campaign") or "")[:250],
                utm_content=str(it.get("utm_content") or "")[:990],
                utm_term=str(it.get("utm_term") or "")[:250],
                page_url=str(it.get("page_url") or "")[:990],
                referrer=str(it.get("referrer") or "")[:490],
                created_at=created_dt,
            ))
            added += 1
        if added:
            db.commit()
            logger.info(f"Загружено касаний с example-clinic.ru: {added}")
        return added
    except Exception as e:
        logger.warning(f"Ошибка pull_wp_site_touches_sync: {e}")
        return 0

def match_site_touch_for_lead(db, lead_id: str, src: str, created_iso: str = "", title: str = "", comments: str = ""):
    src_up = (src or "").strip().upper()
    if src_up == "EMAIL":
        types = ["email_copy", "email_click"]
    elif src_up == "CALL":
        types = ["phone_click", "callback_open"]
    elif src_up == "WEB":
        types = ["form_submit"]
    else:
        return None

    ref_utc = _to_utc_naive(created_iso)
    w_start = ref_utc - timedelta(minutes=180)
    w_end = ref_utc + timedelta(minutes=5)

    candidates = db.query(SiteTouch).filter(
        SiteTouch.matched_lead_id.is_(None),
        SiteTouch.touch_type.in_(types),
        SiteTouch.created_at >= w_start,
        SiteTouch.created_at <= w_end,
    ).order_by(SiteTouch.created_at.desc()).limit(30).all()

    _stop = {
        "сайт", "сайта", "заявка", "лид", "телефон", "почта", "email", "запрос",
        "цена", "купить", "звонок", "входящий", "обратный", "консультация",
        "оборудование", "медицинское", "аппарат", "прибор", "узнать", "стоимость",
    }
    raw_txt = f"{title or ''} {comments or ''}".lower()
    prod_toks = [w for w in re.findall(r"[a-zа-яё0-9\-]{4,}", raw_txt) if w not in _stop]

    scored = []
    for t in candidates:
        has_attr = any([t.utm_campaign, t.utm_source, t.yclid, t.client_id])
        if not has_attr:
            continue
        diff_sec = abs((ref_utc - t.created_at).total_seconds())
        score = (2 if diff_sec <= 2700 else 0) + (1 if t.utm_campaign else 0)
        if prod_toks:
            t_blob = f"{t.page_url or ''} {t.utm_term or ''} {t.utm_content or ''}".lower()
            for tok in prod_toks[:8]:
                if tok in t_blob:
                    score += 5
        scored.append((score, -diff_sec, t))

    if not scored:
        return None
    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    t = scored[0][2]
    t.matched_lead_id = str(lead_id)
    return {
        "client_id": t.client_id or "",
        "yclid": t.yclid or "",
        "utm_source": t.utm_source or "",
        "utm_medium": t.utm_medium or "",
        "utm_campaign": t.utm_campaign or "",
        "utm_content": t.utm_content or "",
        "utm_term": t.utm_term or "",
        "touch_type": t.touch_type or "",
    }

def norm_camp(s: str) -> str:
    s = (s or "").strip().lower()
    out = "".join(TRANSLIT_MAP.get(ch, ch) for ch in s)
    return re.sub(r'[^a-z0-9]+', '', out)

def classify_entry_channel(source_id: str, source_desc: str = "", title: str = "", comments: str = "") -> str:
    src = (source_id or "").strip().upper()
    desc = (source_desc or "")
    text_blob = f"{title or ''} {comments or ''}".lower()
    if src == "EMAIL":
        return "Почта (sales@example-clinic.ru)"
    if src == "CALL":
        if any(x in desc.lower() for x in ("8006002472", "6002472", "600-2472", "600-24-72", "mango", "коллтрекинг")):
            return "Звонок (8-800)"
        if "4952602472" in desc:
            return "Звонок (+7-495)"
        return "Звонок"
    if src in ("WEB", "UC_GJBASN"):
        if "консультац" in text_blob or "узнать цену" in text_blob:
            return "Форма: Консультация"
        if "кп" in text_blob or "коммерческ" in text_blob or "предложен" in text_blob:
            return "Форма: Запрос КП"
        return "Форма сайта (прочее)" if src == "WEB" else "Форма CRM"
    return SOURCE_NAMES.get(src, src or "Без источника")

def tier_from_status(code_or_ru: str) -> str:
    s = (code_or_ru or "").split(":")[-1]
    if s in ("UC_TARGET", "Целевой (1 ур.)"):
        return "1 ур. Целевой"
    if s in ("UC_TRADER", "Торгующий (2 ур.)"):
        return "2 ур. Торгующий"
    return ""

def extract_cid_from_utm(utm: dict) -> str:
    camp = (utm.get("utm_campaign") or "").strip()
    if camp.isdigit():
        return camp
    m_camp = re.search(r'(?:^|[_|-])(\d{7,12})(?:$|[_|-])', camp)
    if m_camp:
        return m_camp.group(1)
    content = utm.get("utm_content") or ""
    m_cont = re.search(r'(?:cid[:|_]|Кампания:\s*)(\d{6,12})', content)
    if m_cont:
        return m_cont.group(1)
    return ""

def match_direct_campaign(utm: dict, by_id: dict, by_name_lower: dict, by_norm: dict):
    utm_camp = (utm.get("utm_campaign") or "").strip()
    cid_guess = extract_cid_from_utm(utm)
    if cid_guess and cid_guess in by_id:
        return by_id[cid_guess]
    if utm_camp:
        low = utm_camp.lower()
        if low in CAMPAIGN_ALIAS_MAP and CAMPAIGN_ALIAS_MAP[low] in by_id:
            return CAMPAIGN_ALIAS_MAP[low]
        if low in by_name_lower:
            return by_name_lower[low]
        nc = norm_camp(utm_camp)
        if nc in CAMPAIGN_ALIAS_MAP and CAMPAIGN_ALIAS_MAP[nc] in by_id:
            return CAMPAIGN_ALIAS_MAP[nc]
        if nc and nc in by_norm:
            return by_norm[nc]
        if nc and len(nc) >= 5:
            sub_hits = list({cid for nk, cid in by_norm.items() if nc in nk or nk in nc})
            if len(sub_hits) == 1:
                return sub_hits[0]
    return None

def build_campaign_lookups(direct_campaigns):
    by_id, by_name_lower, by_norm = {}, {}, {}
    for dc in direct_campaigns:
        cid = str(dc.campaign_id)
        by_id[cid] = cid
        if dc.name:
            by_name_lower[dc.name.strip().lower()] = cid
            n = norm_camp(dc.name)
            if n:
                by_norm[n] = cid
    return by_id, by_name_lower, by_norm

def translate_status(status_val, is_deal=False):
    if not status_val:
        return status_val
    if status_val == "Новый":
        return "Не обработан"
    if re.search('[а-яА-Я]', status_val):
        return status_val
    code = status_val.split(':')[-1]
    if is_deal:
        if code in DEAL_NAMES:
            return DEAL_NAMES[code]
        return f"Сделка ({code})"
    if code in STATUS_NAMES:
        return STATUS_NAMES[code]
    if code in DEAL_NAMES:
        return DEAL_NAMES[code]
    return status_val

def clean_utm_content(content):
    if not content:
        return ""
    ag_match = re.search(r'ag_([a-z0-9_]+)', content)
    cid_match = re.search(r'cid[:|_](\d+)', content)
    aid_match = re.search(r'aid[:|_](\d+)', content)
    ag = ag_match.group(1) if ag_match else None
    cid = cid_match.group(1) if cid_match else None
    aid = aid_match.group(1) if aid_match else None
    parts = []
    if ag:
        parts.append(f"Группа: {ag}")
    if cid:
        parts.append(f"Камп: {cid}")
    if aid:
        parts.append(f"Объявл: {aid}")
    return ", ".join(parts) if parts else content

def parse_dt_safe(s: str):
    try:
        return datetime.strptime(s, "%d.%m.%Y %H:%M:%S")
    except Exception:
        return datetime.min

def _resolve_group_period_time(g: dict, crm_meta: dict) -> str:
    """Детерминированная дата сущности для фильтрации по периодам:
    - Выигранная сделка -> CLOSEDATE (факт выручки)
    - Активная/проваленная сделка -> DATE_CREATE сделки
    - Лид без сделки -> DATE_CREATE лида (не дата массового обновления DATE_MODIFY)."""
    meta = crm_meta or {}
    did = str(g.get("deal_id") or "").strip()
    if did:
        dm = (meta.get("deals") or {}).get(did) or {}
        if g.get("status") == "Сделка успешна":
            iso = dm.get("cd") or dm.get("dm") or dm.get("dc") or ""
            if iso:
                return bitrix_date_to_ru(iso)
            for ev in reversed(g.get("history") or []):
                if ev.get("entity_type") == "Сделка" and ev.get("status") == "Сделка успешна" and ev.get("time"):
                    return ev["time"]
        else:
            iso = dm.get("dc") or dm.get("dm") or ""
            if iso:
                return bitrix_date_to_ru(iso)
            for ev in (g.get("history") or []):
                if ev.get("entity_type") == "Сделка" and ev.get("time"):
                    return ev["time"]
    lid = str(g.get("lead_id") or g.get("root_id") or g.get("entity_id") or "").strip()
    if lid:
        lm = (meta.get("leads") or {}).get(lid) or {}
        if lm.get("dc"):
            return bitrix_date_to_ru(lm["dc"])
        for ev in (g.get("history") or []):
            if ev.get("entity_type") == "Лид" and ev.get("time"):
                return ev["time"]
    return g.get("time") or ""


def bitrix_date_to_ru(iso_str: str) -> str:
    if not iso_str:
        return datetime.now().strftime("%d.%m.%Y %H:%M:%S")
    try:
        return datetime.fromisoformat(iso_str).strftime("%d.%m.%Y %H:%M:%S")
    except Exception:
        return datetime.now().strftime("%d.%m.%Y %H:%M:%S")

async def send_to_metrika(client_id: str, entity_id: str, target_goal: str, entity_type: str, yclid: str = ""):
    token = os.getenv("YANDEX_OAUTH_TOKEN") or YANDEX_TOKEN
    if not METRIKA_COUNTER_ID or not token or not target_goal:
        return "Нет цели", "wait"
    cid_clean = re.sub(r"\D+", "", str(client_id or "").strip())
    yc_clean = re.sub(r"\D+", "", str(yclid or "").strip())
    if len(cid_clean) < 6 and len(yc_clean) < 6:
        return "Не отправлен", "wait"
    purchase_id = f"{entity_type}_{entity_id}_{target_goal}"
    url = f"https://api-metrika.yandex.net/management/v1/counter/{METRIKA_COUNTER_ID}/offline_conversions/upload"
    headers = {"Authorization": f"OAuth {token}"}
    current_timestamp = int(time.time())
    if len(cid_clean) >= 6:
        csv_content = f"ClientId,Target,DateTime,PurchaseId\n{cid_clean},{target_goal},{current_timestamp},{purchase_id}"
    else:
        csv_content = f"Yclid,Target,DateTime,PurchaseId\n{yc_clean},{target_goal},{current_timestamp},{purchase_id}"
    files = {'file': ('data.csv', io.BytesIO(csv_content.encode('utf-8')), 'text/csv')}
    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(url, headers=headers, files=files, timeout=15)
            if response.status_code != 200:
                logger.error(f"Метрика HTTP {response.status_code}: {response.text[:300]}")
                return f"Ошибка API ({response.status_code})", "bad"
            try:
                data = response.json()
            except Exception:
                data = {}
            problems = []
            for err in (data.get("errors") or []):
                problems.append(str(err.get("message") or err))
            uploading = data.get("uploading")
            if isinstance(uploading, dict):
                up_status = str(uploading.get("status", "UPLOADED")).upper()
                if up_status not in ("UPLOADED", "PROCESSED", "OK", "LINKED"):
                    problems.append(f"status={up_status}")
            if problems:
                msg = "; ".join(problems)[:250]
                logger.error(f"Метрика отклонила конверсию: {msg}")
                return f"Ошибка Метрики: {msg}", "bad"
            return "Успешно (UPLOADED)", "success"
        except Exception as e:
            logger.error(f"Ошибка отправки в Метрику: {e}")
            return "Ошибка сети", "bad"

async def fetch_search_query_from_metrika(client_id: str):
    token = os.getenv("YANDEX_OAUTH_TOKEN") or YANDEX_TOKEN
    if not token or not METRIKA_COUNTER_ID or not client_id:
        return None
    date_to = datetime.now().strftime("%Y-%m-%d")
    date_from = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")
    url = "https://api-metrika.yandex.net/stat/v1/data"
    params = {
        "ids": METRIKA_COUNTER_ID, "metrics": "ym:s:visits",
        "dimensions": "ym:s:searchPhrase,ym:s:UTMTerm", "filters": f"ym:s:clientID=='{client_id}'",
        "date1": date_from, "date2": date_to, "limit": 3
    }
    headers = {"Authorization": f"OAuth {token}"}
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(url, headers=headers, params=params, timeout=15)
            if response.status_code == 200:
                data = response.json()
                for row in (data.get("data") or []):
                    dims = row.get("dimensions") or []
                    sp = (dims[0].get("name") or "").strip() if len(dims) > 0 else ""
                    ut = (dims[1].get("name") or "").strip() if len(dims) > 1 else ""
                    if sp:
                        return sp
                    if ut and ut != "---autotargeting" and "{keyword}" not in ut and "xnj nen ytn" not in ut:
                        return ut
            r2 = await client.get(url, headers=headers, params={**params, "dimensions": "ym:s:directSearchPhrase"}, timeout=15)
            if r2.status_code == 200:
                for row in (r2.json().get("data") or []):
                    dsp = ((row.get("dimensions") or [{}])[0].get("name") or "").strip()
                    if dsp:
                        return dsp
        except Exception as e:
            logger.error(f"Ошибка при запросе к Метрике: {e}")
    return None

async def fetch_metrika_entry_stats(date1: str, date2: str):
    token = os.getenv("YANDEX_OAUTH_TOKEN") or YANDEX_TOKEN
    if not token or not METRIKA_COUNTER_ID:
        return []
    key = (date1 or "2025-01-01", date2 or "today")
    now_ts = time.time()
    cached = _METRIKA_ENTRY_CACHE.get(key)
    if cached and (now_ts - cached[0] < 90):
        return cached[1]

    metrics = ",".join([
        "ym:s:visits",
        "ym:s:goal667321601reaches",
        "ym:s:goal461325016reaches",
        "ym:s:goal461147763reaches",
        "ym:s:goal667426772reaches",
        "ym:s:goal667427249reaches",
        "ym:s:goal666033741reaches",
        "ym:s:goal702909735reaches",
        "ym:s:goal666033941reaches",
    ])
    buckets = {
        "direct": {"key": "direct", "source": "Яндекс.Директ (Реклама)", "visits": 0, "email_copy": 0, "email_click": 0, "email_total": 0, "phone_click": 0, "form_kp": 0, "form_consult": 0, "tier1": 0, "tier2": 0, "bad": 0, "actions_total": 0},
        "seo": {"key": "seo", "source": "SEO (Поисковые системы)", "visits": 0, "email_copy": 0, "email_click": 0, "email_total": 0, "phone_click": 0, "form_kp": 0, "form_consult": 0, "tier1": 0, "tier2": 0, "bad": 0, "actions_total": 0},
        "direct_visit": {"key": "direct_visit", "source": "Прямые заходы", "visits": 0, "email_copy": 0, "email_click": 0, "email_total": 0, "phone_click": 0, "form_kp": 0, "form_consult": 0, "tier1": 0, "tier2": 0, "bad": 0, "actions_total": 0},
        "other": {"key": "other", "source": "Ссылки, соцсети и прочие", "visits": 0, "email_copy": 0, "email_click": 0, "email_total": 0, "phone_click": 0, "form_kp": 0, "form_consult": 0, "tier1": 0, "tier2": 0, "bad": 0, "actions_total": 0},
    }
    try:
        async with httpx.AsyncClient(timeout=12) as client:
            r = await client.get(
                "https://api-metrika.yandex.net/stat/v1/data",
                headers={"Authorization": f"OAuth {token}"},
                params={
                    "ids": METRIKA_COUNTER_ID,
                    "dimensions": "ym:s:lastsignTrafficSource",
                    "metrics": metrics,
                    "date1": key[0],
                    "date2": key[1],
                    "limit": 25,
                }
            )
        if r.status_code == 200:
            for item in (r.json().get("data") or []):
                raw_src = item["dimensions"][0]["name"]
                if raw_src == "Internal traffic":
                    continue
                m = [int(round(float(x or 0))) for x in (item.get("metrics") or [0]*9)]
                bkey = "direct" if raw_src == "Ad traffic" else ("seo" if raw_src == "Search engine traffic" else ("direct_visit" if raw_src == "Direct traffic" else "other"))
                b = buckets[bkey]
                b["visits"] += m[0]
                b["email_copy"] += m[1]
                b["email_click"] += m[2]
                b["email_total"] += m[1] + m[2]
                b["phone_click"] += m[3]
                b["form_kp"] += m[4]
                b["form_consult"] += m[5]
                b["tier1"] += m[6]
                b["tier2"] += m[7]
                b["bad"] += m[8]
                b["actions_total"] += m[1] + m[2] + m[3] + m[4] + m[5]
            rows = []
            for bk in ["direct", "seo", "direct_visit", "other"]:
                row = buckets[bk]
                if row["visits"] == 0 and row["actions_total"] == 0:
                    continue
                row["conv_pct"] = round(row["actions_total"] / row["visits"] * 100, 1) if row["visits"] > 0 else 0.0
                rows.append(row)
            _METRIKA_ENTRY_CACHE[key] = (now_ts, rows)
            try:
                rows = enrich_entry_rows_with_calls(METRIKA_COUNTER_ID, token, date1 or '2025-01-01', date2 or 'today', rows)
            except Exception:
                pass
            return rows
    except Exception as e:
        logger.error(f"Ошибка статистики Метрики по точкам входа: {e}")
    return []


_METRIKA_LANDING_CACHE = {}

async def fetch_metrika_landing_stats(date1: str, date2: str):
    token = os.getenv("YANDEX_OAUTH_TOKEN") or YANDEX_TOKEN
    if not token or not METRIKA_COUNTER_ID:
        return [], []
    key = (date1 or "2025-01-01", date2 or "today")
    now_ts = time.time()
    cached = _METRIKA_LANDING_CACHE.get(key)
    if cached and (now_ts - cached[0] < 180):
        return cached[1]
    metrics = ",".join([
        "ym:s:visits",
        "ym:s:bounceRate",
        "ym:s:pageDepth",
        "ym:s:avgVisitDurationSeconds",
        "ym:s:goal667321601reaches",
        "ym:s:goal461325016reaches",
        "ym:s:goal461147763reaches",
        "ym:s:goal667426772reaches",
        "ym:s:goal667427249reaches",
        "ym:s:goal666033741reaches",
    ])
    rows = []
    try:
        async with httpx.AsyncClient(timeout=12) as client:
            r = await client.get(
                "https://api-metrika.yandex.net/stat/v1/data",
                headers={"Authorization": f"OAuth {token}"},
                params={
                    "ids": METRIKA_COUNTER_ID,
                    "dimensions": "ym:s:startURLPath",
                    "metrics": metrics,
                    "sort": "-ym:s:visits",
                    "date1": key[0],
                    "date2": key[1],
                    "limit": 40,
                }
            )
        if r.status_code == 200:
            for item in (r.json().get("data") or []):
                path = (item["dimensions"][0].get("name") or "/").strip() or "/"
                m = item.get("metrics") or [0] * 10
                visits = int(round(float(m[0] or 0)))
                if visits <= 0:
                    continue
                bounce = round(float(m[1] or 0), 1)
                depth = round(float(m[2] or 0), 1)
                avg_sec = int(round(float(m[3] or 0)))
                em = int(round(float(m[4] or 0))) + int(round(float(m[5] or 0)))
                ph = int(round(float(m[6] or 0)))
                f_kp = int(round(float(m[7] or 0)))
                f_cs = int(round(float(m[8] or 0)))
                t1 = int(round(float(m[9] or 0)))
                act = em + ph + f_kp + f_cs
                conv = round(act / visits * 100, 1) if visits > 0 else 0.0
                if act >= 5 and conv >= 4.0:
                    verd, vcls = "Топ-страница", "success"
                elif visits >= 80 and act == 0:
                    verd, vcls = "Трафик без заявок", "bad"
                elif bounce >= 55.0 and visits >= 40:
                    verd, vcls = "Высокие отказы", "wait"
                else:
                    verd, vcls = "Рабочая", "info"
                rows.append({
                    "path": path, "visits": visits, "bounce_rate": bounce,
                    "page_depth": depth, "avg_sec": avg_sec,
                    "email_total": em, "phone_click": ph, "form_kp": f_kp,
                    "form_consult": f_cs, "actions_total": act, "conv_pct": conv,
                    "tier1": t1, "verdict": verd, "verdict_class": vcls,
                })
    except Exception as e:
        logger.warning(f"Ошибка Метрики по посадочным страницам: {e}")

    alerts = []
    if rows:
        best_pg = sorted([x for x in rows if x["visits"] >= 20 and x["actions_total"] > 0], key=lambda x: (-x["conv_pct"], -x["actions_total"]))
        if best_pg:
            b = best_pg[0]
            alerts.append(f"🏆 Лидер конверсии на сайте: {b['path']} — {b['actions_total']} обращ. из {b['visits']} визитов (CR {b['conv_pct']}%, отказы {b['bounce_rate']}%).")
        leak_pg = [x for x in rows if x["visits"] >= 60 and x["actions_total"] == 0]
        if leak_pg:
            lp = leak_pg[0]
            alerts.append(f"⚠️ Потеря трафика: {lp['path']} собрала {lp['visits']} визитов при 0 заявок (отказы {lp['bounce_rate']}%) — проверьте оффер и форму КП на странице.")
    res = (rows, alerts)
    _METRIKA_LANDING_CACHE[key] = (now_ts, res)
    return res


def refresh_crm_meta_sync(db=None, client=None):
    """Сохраняет метаданные менеджеров (ASSIGNED_BY_ID) и дат создания/закрытия сделок в сжатом виде."""
    if not BITRIX_WEBHOOK or BITRIX_WEBHOOK == "/":
        return False
    own_db = db is None
    if own_db:
        db = SessionLocal()
    try:
        own_client = client is None
        if own_client:
            client = httpx.Client(timeout=30)
        try:
            users_map = {}
            start_u = 0
            while True:
                ru = client.post(f"{BITRIX_WEBHOOK}user.get.json", json={"start": start_u}, timeout=20)
                if ru.status_code != 200:
                    break
                du = ru.json()
                for u in (du.get("result") or []):
                    uid = str(u.get("ID") or "")
                    nm = f"{u.get('NAME') or ''} {u.get('LAST_NAME') or ''}".strip() or f"Менеджер #{uid}"
                    if uid:
                        users_map[uid] = nm
                if "next" in du:
                    start_u = du["next"]
                else:
                    break

            deals_raw = _bitrix_list_all(
                client, "crm.deal.list",
                ["ID", "TITLE", "STAGE_ID", "OPPORTUNITY", "ASSIGNED_BY_ID", "DATE_CREATE", "DATE_MODIFY", "CLOSEDATE", "LEAD_ID"],
                None, "DATE_MODIFY"
            )
            leads_raw = _bitrix_list_all(
                client, "crm.lead.list",
                ["ID", "STATUS_ID", "ASSIGNED_BY_ID", "DATE_CREATE", "DATE_MODIFY"],
                None, "DATE_MODIFY"
            )
            deals_meta = {}
            for d in deals_raw:
                did = str(d.get("ID") or "")
                if not did:
                    continue
                deals_meta[did] = {
                    "u": str(d.get("ASSIGNED_BY_ID") or ""),
                    "dc": (d.get("DATE_CREATE") or "")[:19],
                    "dm": (d.get("DATE_MODIFY") or "")[:19],
                    "cd": (d.get("CLOSEDATE") or "")[:19],
                    "lid": str(d.get("LEAD_ID") or ""),
                    "tl": str(d.get("TITLE") or "")[:90],
                    "st": str(d.get("STAGE_ID") or ""),
                }
            leads_meta = {}
            for l in leads_raw:
                lid = str(l.get("ID") or "")
                if not lid:
                    continue
                leads_meta[lid] = {
                    "u": str(l.get("ASSIGNED_BY_ID") or ""),
                    "dc": (l.get("DATE_CREATE") or "")[:19],
                    "dm": (l.get("DATE_MODIFY") or "")[:19],
                }
            save_compressed_snapshot(db, "crm_meta", "global", "latest", {
                "users": users_map,
                "deals": deals_meta,
                "leads": leads_meta,
                "updated_at": datetime.now().strftime("%d.%m.%Y %H:%M"),
            })
            return True
        finally:
            if own_client:
                client.close()
    except Exception as e:
        logger.warning(f"CRM meta refresh skip: {e}")
        return False
    finally:
        if own_db:
            db.close()


def _parse_iso_naive(s: str):
    if not s:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(s[:19], fmt)
        except Exception:
            pass
    return None


def build_sales_analytics(entities: list, crm_meta: dict) -> dict:
    users = (crm_meta or {}).get("users") or {}
    deals_m = (crm_meta or {}).get("deals") or {}
    leads_m = (crm_meta or {}).get("leads") or {}
    now = datetime.now()

    mgr = {}
    def _mgr(uid: str):
        uid = uid or "0"
        if uid not in mgr:
            mgr[uid] = {
                "uid": uid,
                "name": users.get(uid) or ("Не назначен" if uid == "0" else f"ID {uid}"),
                "leads": 0, "tier1": 0, "junk": 0,
                "deals": 0, "won_deals": 0, "lost_deals": 0, "active_deals": 0,
                "revenue": 0, "in_progress": 0, "cycle_days": [], "stalled_count": 0,
            }
        return mgr[uid]

    won_cycles, lost_cycles = [], []
    stalled_deals = []
    seen_deals = set()

    for e in entities:
        lid = str(e.get("lead_id") or "")
        did = str(e.get("deal_id") or "")
        st_l = (e.get("status") or "").lower()
        tier_l = (e.get("lead_tier") or "").lower()
        amt = int(e.get("amount") or 0)

        dm = deals_m.get(did) or {}
        lm = leads_m.get(lid) or {}
        uid = dm.get("u") or lm.get("u") or "0"
        m = _mgr(uid)

        if lid:
            m["leads"] += 1
            if "1 ур" in tier_l:
                m["tier1"] += 1
            elif ("некачеств" in st_l or "брак" in st_l) and "2 ур" not in tier_l:
                m["junk"] += 1

        if did and did not in seen_deals and amt > 0:
            seen_deals.add(did)
            m["deals"] += 1
            dc_dt = _parse_iso_naive(dm.get("dc")) or parse_dt_safe(e.get("time"))
            dm_dt = _parse_iso_naive(dm.get("dm")) or parse_dt_safe(e.get("time"))
            cd_dt = _parse_iso_naive(dm.get("cd")) or dm_dt

            if "успешн" in st_l:
                m["won_deals"] += 1
                m["revenue"] += amt
                if dc_dt and cd_dt and cd_dt >= dc_dt:
                    d_cyc = max(round((cd_dt - dc_dt).total_seconds() / 86400.0, 1), 0.1)
                    m["cycle_days"].append(d_cyc)
                    won_cycles.append(d_cyc)
            elif "провален" in st_l or "отказ" in st_l:
                m["lost_deals"] += 1
                if dc_dt and dm_dt and dm_dt >= dc_dt:
                    lost_cycles.append(max(round((dm_dt - dc_dt).total_seconds() / 86400.0, 1), 0.1))
            else:
                m["active_deals"] += 1
                m["in_progress"] += amt
                if dm_dt:
                    idle_days = int((now - dm_dt).total_seconds() // 86400)
                    if idle_days >= 14:
                        m["stalled_count"] += 1
                        stalled_deals.append({
                            "deal_id": did,
                            "title": e.get("title") or f"Сделка #{did}",
                            "manager": m["name"],
                            "status": e.get("status") or "-",
                            "amount": amt,
                            "idle_days": idle_days,
                            "campaign": e.get("direct_campaign") or "-",
                        })

    managers_rows = []
    for _, m in mgr.items():
        if m["leads"] == 0 and m["deals"] == 0:
            continue
        closed = m["won_deals"] + m["lost_deals"]
        managers_rows.append({
            "name": m["name"],
            "leads": m["leads"],
            "tier1": m["tier1"],
            "junk": m["junk"],
            "junk_pct": round(m["junk"] / m["leads"] * 100, 1) if m["leads"] > 0 else 0.0,
            "deals": m["deals"],
            "won_deals": m["won_deals"],
            "active_deals": m["active_deals"],
            "revenue": m["revenue"],
            "in_progress": m["in_progress"],
            "avg_check": round(m["revenue"] / m["won_deals"]) if m["won_deals"] > 0 else 0,
            "cr_pct": round(m["deals"] / m["leads"] * 100, 1) if m["leads"] > 0 else 0.0,
            "win_rate": round(m["won_deals"] / closed * 100, 1) if closed > 0 else 0.0,
            "avg_cycle_days": round(sum(m["cycle_days"]) / len(m["cycle_days"]), 1) if m["cycle_days"] else None,
            "stalled_count": m["stalled_count"],
        })
    managers_rows.sort(key=lambda x: (-x["revenue"], -x["in_progress"], -x["deals"], -x["leads"]))
    stalled_deals.sort(key=lambda x: (-x["amount"], -x["idle_days"]))

    won_sorted = sorted(won_cycles)
    med_won = round(won_sorted[len(won_sorted) // 2], 1) if won_sorted else 0.0
    avg_won = round(sum(won_cycles) / len(won_cycles), 1) if won_cycles else 0.0
    avg_lost = round(sum(lost_cycles) / len(lost_cycles), 1) if lost_cycles else 0.0

    alerts = []
    if managers_rows and any(r["revenue"] > 0 for r in managers_rows):
        top_m = managers_rows[0]
        alerts.append(f"🏆 Лидер продаж: {top_m['name']} — {top_m['revenue']:,} ₽ ({top_m['won_deals']} выигр. сделок, Win Rate {top_m['win_rate']}%).".replace(",", " "))
    if stalled_deals:
        st_sum = sum(x["amount"] for x in stalled_deals)
        alerts.append(f"⏳ Зависло без движения >14 дней: {len(stalled_deals)} сделок на сумму {st_sum:,} ₽ — нужен дожим менеджеров.".replace(",", " "))
    if won_cycles:
        alerts.append(f"⏱ Средний цикл выигранной сделки: {avg_won} дн (медиана {med_won} дн) — учитывайте это при оценке ROMI свежих кампаний Директа.")

    return {
        "has_meta": bool(deals_m or leads_m),
        "updated_at": (crm_meta or {}).get("updated_at") or "не загружено",
        "managers": managers_rows,
        "stalled_deals": stalled_deals[:30],
        "stalled_total_count": len(stalled_deals),
        "stalled_total_amount": sum(x["amount"] for x in stalled_deals),
        "avg_won_cycle_days": avg_won,
        "median_won_cycle_days": med_won,
        "avg_lost_cycle_days": avg_lost,
        "alerts": alerts,
    }

def run_direct_sync_sync(days: str = "all"):
    db = SessionLocal()
    try:
        campaigns = fetch_direct_campaigns()
        earliest_start = None
        for c in campaigns:
            sd = c.get("start_date") or ""
            if sd and (earliest_start is None or sd < earliest_start):
                earliest_start = sd
            existing_c = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == c["campaign_id"]).first()
            if existing_c:
                existing_c.name = c["name"]
                existing_c.campaign_type = c["campaign_type"]
                existing_c.daily_budget = c["daily_budget"]
                existing_c.start_date = c["start_date"]
                existing_c.state = c["state"]
                existing_c.status = c["status"]
            else:
                db.add(DirectCampaign(**c))
        db.commit()

        days_str = str(days or "all")
        if days_str.isdigit():
            stats = fetch_direct_stats(days=int(days_str))
        else:
            stats = fetch_direct_stats(days=None, date_from_override=earliest_start or "2025-01-01")

        for item in stats:
            existing = db.query(DirectStat).filter(
                DirectStat.date == item["date"],
                DirectStat.campaign_id == item["campaign_id"]
            ).first()
            if existing:
                existing.campaign_name = item["campaign_name"]
                existing.impressions = item["impressions"]
                existing.clicks = item["clicks"]
                existing.cost = item["cost"]
                existing.conversions = item["conversions"]
                existing.bounce_rate = item["bounce_rate"]
            else:
                db.add(DirectStat(**item))

            if not db.query(DirectCampaign).filter(DirectCampaign.campaign_id == item["campaign_id"]).first():
                db.add(DirectCampaign(campaign_id=item["campaign_id"], name=item["campaign_name"], state="ON", status="ACCEPTED"))
        db.commit()
        logger.info(f"Синхронизация Директа завершена ({days_str}): кампаний={len(campaigns)}, строк статистики={len(stats)}")
        try:
            from app.ai_ops_bus import log_ai_operation
            log_ai_operation(db, source="sync", category="sync", action="sync_direct", status="ok", summary=f"Синхр. Директа ({days_str}): кампаний={len(campaigns)}, строк={len(stats)}")
        except Exception:
            pass
    except Exception as e:
        logger.error(f"Ошибка синхронизации Директа: {e}")
    finally:
        db.close()

def _bitrix_list_all(client: httpx.Client, method: str, select_fields: list, cutoff_iso: str = None, date_field: str = "DATE_MODIFY"):
    items = []
    start = 0
    while True:
        body = {"select": select_fields, "start": start}
        if cutoff_iso:
            body["filter"] = {f">{date_field}": cutoff_iso}
        r = client.post(f"{BITRIX_WEBHOOK}{method}.json", json=body, timeout=30)
        if r.status_code != 200:
            logger.error(f"Bitrix {method} HTTP {r.status_code}: {r.text[:250]}")
            break
        data = r.json()
        if "error" in data:
            logger.error(f"Bitrix {method} error: {data['error']}")
            break
        batch = data.get("result") or []
        items.extend(batch)
        if "next" in data:
            start = data["next"]
            time.sleep(0.35)
        else:
            break
    return items

def _norm_b24_phones(items) -> list:
    out = []
    for x in (items or []):
        d = "".join(ch for ch in str((x or {}).get("VALUE") or "") if ch.isdigit())
        if len(d) >= 10:
            out.append(d[-10:])
    return out


def _norm_b24_emails(items) -> list:
    out = []
    for x in (items or []):
        v = str((x or {}).get("VALUE") or "").strip().lower()
        if "@" in v:
            out.append(v)
    return out


def _b24_dt_naive(val: str):
    s = str(val or "").strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is not None:
            from datetime import timezone as _tz
            dt = dt.astimezone(_tz.utc).replace(tzinfo=None)
        return dt
    except Exception:
        return None


def _is_valid_lead_for_deal(lead_obj: dict, deal_obj: dict, explicit_used_leads: set = None, max_days: int = 45) -> bool:
    if not isinstance(lead_obj, dict):
        return False
    lid = str(lead_obj.get("ID") or "").strip()
    if not lid or lid == "0":
        return False
    if explicit_used_leads and lid in explicit_used_leads:
        return False
    d_dt = _b24_dt_naive(deal_obj.get("DATE_CREATE"))
    l_dt = _b24_dt_naive(lead_obj.get("DATE_CREATE"))
    if d_dt is not None and l_dt is not None:
        diff = (d_dt - l_dt).total_seconds()
        if diff < -3600 or diff > max_days * 86400:
            return False
    return True


def _resolve_deal_parent_lead_sync(
    client,
    d: dict,
    ct_cache: dict,
    cp_cache: dict,
    phone_lead_idx: dict,
    email_lead_idx: dict,
    leads_map: dict = None,
    lead_by_ct: dict = None,
    lead_by_cp: dict = None,
    explicit_used_leads: set = None,
) -> str:
    lid = str(d.get("LEAD_ID") or "").strip()
    if lid and lid != "0":
        return lid

    ctid = str(d.get("CONTACT_ID") or "").strip()
    cpid = str(d.get("COMPANY_ID") or "").strip()

    def _get_lead_obj(cand_id: str):
        cid_s = str(cand_id or "").strip()
        if not cid_s or cid_s == "0":
            return None
        if leads_map is not None:
            if cid_s in leads_map:
                return leads_map[cid_s]
        try:
            r_l = client.get(f"{BITRIX_WEBHOOK}crm.lead.get.json", params={"id": cid_s}, timeout=10)
            res = (r_l.json().get("result") or {}) if r_l.status_code == 200 else {}
            if leads_map is not None:
                leads_map[cid_s] = res
            return res
        except Exception:
            return None

    def _pick_from_list(cands):
        for item in (cands or []):
            l_obj = item if isinstance(item, dict) else _get_lead_obj(item)
            if l_obj and _is_valid_lead_for_deal(l_obj, d, explicit_used_leads):
                return str(l_obj["ID"])
        return ""

    if ctid and ctid != "0":
        if ctid not in ct_cache:
            try:
                r = client.get(f"{BITRIX_WEBHOOK}crm.contact.get.json", params={"id": ctid}, timeout=10)
                ct_cache[ctid] = (r.json().get("result") or {}) if r.status_code == 200 else {}
            except Exception:
                ct_cache[ctid] = {}
        ct = ct_cache[ctid]
        if ct.get("LEAD_ID") and str(ct["LEAD_ID"]) != "0":
            picked = _pick_from_list([str(ct["LEAD_ID"])])
            if picked:
                return picked
        if lead_by_ct is not None:
            picked = _pick_from_list(lead_by_ct.get(ctid))
            if picked:
                return picked
        else:
            try:
                r2 = client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"CONTACT_ID": ctid}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
                picked = _pick_from_list((r2.json().get("result") or []) if r2.status_code == 200 else [])
                if picked:
                    return picked
            except Exception:
                pass
        for ph in _norm_b24_phones(ct.get("PHONE")):
            picked = _pick_from_list(phone_lead_idx.get(ph))
            if picked:
                return picked
        for em in _norm_b24_emails(ct.get("EMAIL")):
            picked = _pick_from_list(email_lead_idx.get(em))
            if picked:
                return picked

    if cpid and cpid != "0":
        if cpid not in cp_cache:
            if _b24_company_is_missing(cpid):
                cp_cache[cpid] = {}
            else:
                try:
                    r = client.get(f"{BITRIX_WEBHOOK}crm.company.get.json", params={"id": cpid}, timeout=10)
                    if r.status_code == 200:
                        cp_cache[cpid] = r.json().get("result") or {}
                    else:
                        if r.status_code in (400, 404):
                            _b24_company_mark_missing(cpid)
                        cp_cache[cpid] = {}
                except Exception:
                    cp_cache[cpid] = {}
        cp = cp_cache[cpid]
        if cp.get("LEAD_ID") and str(cp["LEAD_ID"]) != "0":
            picked = _pick_from_list([str(cp["LEAD_ID"])])
            if picked:
                return picked
        if lead_by_cp is not None:
            picked = _pick_from_list(lead_by_cp.get(cpid))
            if picked:
                return picked
        else:
            try:
                r2 = client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"COMPANY_ID": cpid}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
                picked = _pick_from_list((r2.json().get("result") or []) if r2.status_code == 200 else [])
                if picked:
                    return picked
            except Exception:
                pass
        for ph in _norm_b24_phones(cp.get("PHONE")):
            picked = _pick_from_list(phone_lead_idx.get(ph))
            if picked:
                return picked
        for em in _norm_b24_emails(cp.get("EMAIL")):
            picked = _pick_from_list(email_lead_idx.get(em))
            if picked:
                return picked
    return ""


def _auto_heal_b24_deal_links_sync(client, d: dict, parent_lead_id: str, lead_info: dict, ct_cache: dict, cp_cache: dict):
    if not parent_lead_id or not d.get("ID"):
        return
    d_dt = _b24_dt_naive(d.get("DATE_MODIFY") or d.get("DATE_CREATE"))
    if d_dt is None or (datetime.utcnow() - d_dt).total_seconds() > 14 * 86400:
        return
    did = str(d["ID"])
    if str(d.get("LEAD_ID") or "").strip() in ("", "0"):
        try:
            r = client.post(f"{BITRIX_WEBHOOK}crm.deal.update.json", json={"id": did, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
            if r.status_code == 200 and r.json().get("result"):
                d["LEAD_ID"] = parent_lead_id
        except Exception:
            pass
    ctid = str(d.get("CONTACT_ID") or "").strip()
    if ctid == "0":
        ctid = ""
    cpid = str(d.get("COMPANY_ID") or "").strip()
    if cpid == "0":
        cpid = ""
    if isinstance(lead_info, dict) and lead_info.get("ID"):
        l_upd = {}
        if ctid and str(lead_info.get("CONTACT_ID") or "").strip() in ("", "0"):
            l_upd["CONTACT_ID"] = ctid
        if cpid and str(lead_info.get("COMPANY_ID") or "").strip() in ("", "0"):
            l_upd["COMPANY_ID"] = cpid
        if l_upd:
            try:
                r = client.post(f"{BITRIX_WEBHOOK}crm.lead.update.json", json={"id": parent_lead_id, "fields": l_upd}, timeout=10)
                if r.status_code == 200 and r.json().get("result"):
                    lead_info.update(l_upd)
            except Exception:
                pass
    if ctid and ctid in ct_cache and isinstance(ct_cache[ctid], dict) and ct_cache[ctid].get("ID"):
        if str(ct_cache[ctid].get("LEAD_ID") or "").strip() in ("", "0"):
            try:
                r = client.post(f"{BITRIX_WEBHOOK}crm.contact.update.json", json={"id": ctid, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
                if r.status_code == 200 and r.json().get("result"):
                    ct_cache[ctid]["LEAD_ID"] = parent_lead_id
            except Exception:
                pass
    if cpid and cpid in cp_cache and isinstance(cp_cache[cpid], dict) and cp_cache[cpid].get("ID"):
        if str(cp_cache[cpid].get("LEAD_ID") or "").strip() in ("", "0"):
            try:
                r = client.post(f"{BITRIX_WEBHOOK}crm.company.update.json", json={"id": cpid, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
                if r.status_code == 200 and r.json().get("result"):
                    cp_cache[cpid]["LEAD_ID"] = parent_lead_id
            except Exception:
                pass


async def _resolve_deal_parent_lead_async(client, d: dict) -> str:
    lid = str(d.get("LEAD_ID") or "").strip()
    if lid and lid != "0":
        return lid
    ctid = str(d.get("CONTACT_ID") or "").strip()
    cpid = str(d.get("COMPANY_ID") or "").strip()

    async def _is_cand_valid(cand_id: str, l_obj: dict = None) -> bool:
        cid_s = str(cand_id or "").strip()
        if not cid_s or cid_s == "0":
            return False
        if not l_obj:
            try:
                rl = await client.get(f"{BITRIX_WEBHOOK}crm.lead.get.json", params={"id": cid_s}, timeout=10)
                l_obj = (rl.json().get("result") or {}) if rl.status_code == 200 else {}
            except Exception:
                return False
        if not _is_valid_lead_for_deal(l_obj, d):
            return False
        try:
            rd = await client.post(f"{BITRIX_WEBHOOK}crm.deal.list.json", json={"filter": {"LEAD_ID": cid_s}, "select": ["ID"]}, timeout=10)
            used = [x for x in ((rd.json().get("result") or []) if rd.status_code == 200 else []) if str(x.get("ID")) != str(d.get("ID"))]
            if used:
                return False
        except Exception:
            pass
        return True

    async def _find_by_contacts_or_email(phones, emails):
        for ph in phones[:2]:
            for cand_ph in (ph, "7" + ph, "8" + ph, "+7" + ph):
                try:
                    rr = await client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"PHONE": cand_ph}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
                    for item in ((rr.json().get("result") or []) if rr.status_code == 200 else []):
                        if await _is_cand_valid(str(item.get("ID") or ""), item):
                            return str(item["ID"])
                except Exception:
                    pass
        for em in emails[:2]:
            try:
                rr = await client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"EMAIL": em}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
                for item in ((rr.json().get("result") or []) if rr.status_code == 200 else []):
                    if await _is_cand_valid(str(item.get("ID") or ""), item):
                        return str(item["ID"])
            except Exception:
                pass
        return ""

    if ctid and ctid != "0":
        try:
            r = await client.get(f"{BITRIX_WEBHOOK}crm.contact.get.json", params={"id": ctid}, timeout=10)
            ct = (r.json().get("result") or {}) if r.status_code == 200 else {}
            if ct.get("LEAD_ID") and str(ct["LEAD_ID"]) != "0":
                if await _is_cand_valid(str(ct["LEAD_ID"])):
                    return str(ct["LEAD_ID"])
            r2 = await client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"CONTACT_ID": ctid}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
            for item in ((r2.json().get("result") or []) if r2.status_code == 200 else []):
                if await _is_cand_valid(str(item.get("ID") or ""), item):
                    return str(item["ID"])
            fnd = await _find_by_contacts_or_email(_norm_b24_phones(ct.get("PHONE")), _norm_b24_emails(ct.get("EMAIL")))
            if fnd:
                return fnd
        except Exception:
            pass

    if cpid and cpid != "0" and not _b24_company_is_missing(cpid):
        try:
            r = await client.get(f"{BITRIX_WEBHOOK}crm.company.get.json", params={"id": cpid}, timeout=10)
            if r.status_code in (400, 404):
                _b24_company_mark_missing(cpid)
            cp = (r.json().get("result") or {}) if r.status_code == 200 else {}
            if cp.get("LEAD_ID") and str(cp["LEAD_ID"]) != "0":
                if await _is_cand_valid(str(cp["LEAD_ID"])):
                    return str(cp["LEAD_ID"])
            r2 = await client.post(f"{BITRIX_WEBHOOK}crm.lead.list.json", json={"filter": {"COMPANY_ID": cpid}, "order": {"ID": "DESC"}, "select": ["ID", "DATE_CREATE"]}, timeout=10)
            for item in ((r2.json().get("result") or []) if r2.status_code == 200 else []):
                if await _is_cand_valid(str(item.get("ID") or ""), item):
                    return str(item["ID"])
            fnd = await _find_by_contacts_or_email(_norm_b24_phones(cp.get("PHONE")), _norm_b24_emails(cp.get("EMAIL")))
            if fnd:
                return fnd
        except Exception:
            pass
    return ""


async def _auto_heal_b24_deal_links_async(client, d: dict, parent_lead_id: str, lead_info: dict):
    if not parent_lead_id or not d.get("ID"):
        return
    d_dt = _b24_dt_naive(d.get("DATE_MODIFY") or d.get("DATE_CREATE"))
    if d_dt is None or (datetime.utcnow() - d_dt).total_seconds() > 14 * 86400:
        return
    did = str(d["ID"])
    if str(d.get("LEAD_ID") or "").strip() in ("", "0"):
        try:
            r = await client.post(f"{BITRIX_WEBHOOK}crm.deal.update.json", json={"id": did, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
            if r.status_code == 200 and r.json().get("result"):
                d["LEAD_ID"] = parent_lead_id
        except Exception:
            pass
    ctid = str(d.get("CONTACT_ID") or "").strip()
    if ctid == "0":
        ctid = ""
    cpid = str(d.get("COMPANY_ID") or "").strip()
    if cpid == "0":
        cpid = ""
    if isinstance(lead_info, dict) and lead_info.get("ID"):
        l_upd = {}
        if ctid and str(lead_info.get("CONTACT_ID") or "").strip() in ("", "0"):
            l_upd["CONTACT_ID"] = ctid
        if cpid and str(lead_info.get("COMPANY_ID") or "").strip() in ("", "0"):
            l_upd["COMPANY_ID"] = cpid
        if l_upd:
            try:
                await client.post(f"{BITRIX_WEBHOOK}crm.lead.update.json", json={"id": parent_lead_id, "fields": l_upd}, timeout=10)
            except Exception:
                pass
    if ctid:
        try:
            rc = await client.get(f"{BITRIX_WEBHOOK}crm.contact.get.json", params={"id": ctid}, timeout=10)
            ct = (rc.json().get("result") or {}) if rc.status_code == 200 else {}
            if ct.get("ID") and str(ct.get("LEAD_ID") or "").strip() in ("", "0"):
                await client.post(f"{BITRIX_WEBHOOK}crm.contact.update.json", json={"id": ctid, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
        except Exception:
            pass
    if cpid and str(cpid) != "0" and not _b24_company_is_missing(cpid):
        try:
            rcp = await client.get(f"{BITRIX_WEBHOOK}crm.company.get.json", params={"id": cpid}, timeout=10)
            if rcp.status_code in (400, 404):
                _b24_company_mark_missing(cpid)
            cp = (rcp.json().get("result") or {}) if rcp.status_code == 200 else {}
            if cp.get("ID") and str(cp.get("LEAD_ID") or "").strip() in ("", "0"):
                await client.post(f"{BITRIX_WEBHOOK}crm.company.update.json", json={"id": cpid, "fields": {"LEAD_ID": parent_lead_id}}, timeout=10)
        except Exception:
            pass

def sync_bitrix_history_sync(days: str = "all"):
    if not BITRIX_WEBHOOK or BITRIX_WEBHOOK == "/":
        return {"leads_added": 0, "deals_added": 0}

    db = SessionLocal()
    pull_wp_site_touches_sync(db)
    db.commit()
    leads_added = 0
    deals_added = 0
    try:
        days_str = str(days or "all")
        cutoff_iso = (datetime.now() - timedelta(days=int(days_str))).strftime("%Y-%m-%dT00:00:00") if days_str.isdigit() else None

        lead_fields = [
            "ID", "TITLE", "STATUS_ID", "SOURCE_ID", "SOURCE_DESCRIPTION", "COMMENTS", "DATE_CREATE", "DATE_MODIFY",
            "PHONE", "EMAIL", "CONTACT_ID", "COMPANY_ID",
            "UTM_SOURCE", "UTM_MEDIUM", "UTM_CAMPAIGN", "UTM_CONTENT", "UTM_TERM"
        ]
        if CLIENT_ID_FIELD:
            lead_fields.append(CLIENT_ID_FIELD)
        if YCLID_FIELD:
            lead_fields.append(YCLID_FIELD)

        deal_fields = [
            "ID", "TITLE", "STAGE_ID", "OPPORTUNITY", "LEAD_ID", "CONTACT_ID", "COMPANY_ID", "SOURCE_ID", "SOURCE_DESCRIPTION", "COMMENTS", "DATE_CREATE", "DATE_MODIFY",
            "UTM_SOURCE", "UTM_MEDIUM", "UTM_CAMPAIGN", "UTM_CONTENT", "UTM_TERM"
        ]
        if CLIENT_ID_FIELD:
            deal_fields.append(CLIENT_ID_FIELD)
        if YCLID_FIELD:
            deal_fields.append(YCLID_FIELD)

        with httpx.Client(timeout=30) as client:
            leads = _bitrix_list_all(client, "crm.lead.list", lead_fields, cutoff_iso, "DATE_MODIFY")
            leads_map = {str(l["ID"]): l for l in leads if l.get("ID")}

            for l in leads:
                lid = str(l.get("ID"))
                raw_title = (l.get("TITLE") or "").strip()
                if _is_test_title(raw_title):
                    continue
                utm = {
                    "utm_source": (l.get("UTM_SOURCE") or "")[:250],
                    "utm_medium": (l.get("UTM_MEDIUM") or "")[:250],
                    "utm_campaign": (l.get("UTM_CAMPAIGN") or "")[:250],
                    "utm_content": clean_utm_content(l.get("UTM_CONTENT") or "")[:990],
                    "utm_term": (l.get("UTM_TERM") or "")[:250],
                }
                if not utm["utm_campaign"] and not utm["utm_source"]:
                    _blob_utm = extract_utm_from_text_blob((l.get("SOURCE_DESCRIPTION") or "") + " " + (l.get("COMMENTS") or ""))
                    for _uk in ("utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term"):
                        if _blob_utm.get(_uk):
                            utm[_uk] = _blob_utm[_uk]
                    if _blob_utm.get("yclid") and not (YCLID_FIELD and l.get(YCLID_FIELD)):
                        l["_blob_yclid"] = _blob_utm["yclid"]
                code = (l.get("STATUS_ID") or "").split(":")[-1]
                status_ru = translate_status(l.get("STATUS_ID"))
                cid = l.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else ""
                yclid = (l.get(YCLID_FIELD) if YCLID_FIELD else "") or l.get("_blob_yclid", "")
                src = l.get("SOURCE_ID") or ""
                entry_ch = classify_entry_channel(src, l.get("SOURCE_DESCRIPTION") or "", raw_title, l.get("COMMENTS") or "")
                tier = tier_from_status(code)

                exists = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == lid, Event.status == status_ru).first()
                if exists:
                    exists.title = raw_title[:490]
                    exists.source_id = src[:90]
                    exists.entry_channel = entry_ch[:115]
                    if tier:
                        exists.lead_tier = tier
                    exists.status_class = "bad" if code == BAD_STATUS else ("success" if code == GOOD_STATUS else exists.status_class)
                    exists.time = bitrix_date_to_ru(l.get("DATE_CREATE") or l.get("DATE_MODIFY"))
                    if cid and (not exists.client_id or exists.client_id == "Нет"):
                        exists.client_id = cid
                    if yclid and not exists.yclid:
                        exists.yclid = yclid
                    need_touch_fill = (not exists.utm_campaign and not exists.utm_source) or (not exists.client_id or exists.client_id == "Нет") or (not exists.yclid)
                    if need_touch_fill and src.upper() in ("EMAIL", "CALL", "WEB"):
                        if (datetime.utcnow() - _to_utc_naive(l.get("DATE_CREATE") or "")).total_seconds() < 172800:
                            mt = match_site_touch_for_lead(db, lid, src, l.get("DATE_CREATE") or "", l.get("TITLE") or "", l.get("COMMENTS") or "")
                            if mt:
                                b24_upd = {}
                                if not exists.utm_source and mt["utm_source"]:
                                    exists.utm_source = mt["utm_source"][:250]
                                    b24_upd["UTM_SOURCE"] = exists.utm_source
                                if not exists.utm_medium and mt["utm_medium"]:
                                    exists.utm_medium = mt["utm_medium"][:250]
                                    b24_upd["UTM_MEDIUM"] = exists.utm_medium
                                if not exists.utm_campaign and mt["utm_campaign"]:
                                    exists.utm_campaign = mt["utm_campaign"][:250]
                                    b24_upd["UTM_CAMPAIGN"] = exists.utm_campaign
                                if not exists.utm_content and mt["utm_content"]:
                                    exists.utm_content = mt["utm_content"][:990]
                                    b24_upd["UTM_CONTENT"] = exists.utm_content
                                if (not exists.utm_term or exists.utm_term == "---autotargeting") and mt["utm_term"]:
                                    exists.utm_term = mt["utm_term"][:250]
                                    b24_upd["UTM_TERM"] = exists.utm_term
                                if (not exists.client_id or exists.client_id == "Нет") and mt["client_id"]:
                                    exists.client_id = mt["client_id"]
                                    if CLIENT_ID_FIELD:
                                        b24_upd[CLIENT_ID_FIELD] = exists.client_id
                                if not exists.yclid and mt["yclid"]:
                                    exists.yclid = mt["yclid"]
                                    if YCLID_FIELD:
                                        b24_upd[YCLID_FIELD] = exists.yclid
                                if not exists.attr_method:
                                    exists.attr_method = "touch_match"
                                if b24_upd:
                                    try:
                                        client.post(f"{BITRIX_WEBHOOK}crm.lead.update.json", json={"id": lid, "fields": b24_upd}, timeout=10)
                                    except Exception:
                                        pass
                    if utm["utm_campaign"] and not exists.utm_campaign:
                        exists.utm_source = utm["utm_source"]
                        exists.utm_medium = utm["utm_medium"]
                        exists.utm_campaign = utm["utm_campaign"]
                        exists.utm_content = utm["utm_content"]
                        exists.utm_term = utm["utm_term"]
                    continue

                attr_method = "utm" if utm["utm_campaign"] else ("seo" if is_seo_utm(utm) else "")
                if (not utm["utm_campaign"] or not cid or not yclid) and src.upper() in ("EMAIL", "CALL", "WEB"):
                    mt = match_site_touch_for_lead(db, lid, src, l.get("DATE_CREATE") or "", l.get("TITLE") or "", l.get("COMMENTS") or "")
                    if mt:
                        if not utm["utm_source"] and mt["utm_source"]:
                            utm["utm_source"] = mt["utm_source"][:250]
                        if not utm["utm_medium"] and mt["utm_medium"]:
                            utm["utm_medium"] = mt["utm_medium"][:250]
                        if not utm["utm_campaign"] and mt["utm_campaign"]:
                            utm["utm_campaign"] = mt["utm_campaign"][:250]
                        if not utm["utm_content"] and mt["utm_content"]:
                            utm["utm_content"] = mt["utm_content"][:990]
                        if (not utm["utm_term"] or utm["utm_term"] == "---autotargeting") and mt["utm_term"]:
                            utm["utm_term"] = mt["utm_term"][:250]
                        if not cid and mt["client_id"]:
                            cid = mt["client_id"]
                        if not yclid and mt["yclid"]:
                            yclid = mt["yclid"]
                        if not attr_method:
                            attr_method = "touch_match"

                st_cls = "bad" if code == BAD_STATUS else ("success" if code == GOOD_STATUS else "wait")
                db.add(Event(
                    time=bitrix_date_to_ru(l.get("DATE_CREATE") or l.get("DATE_MODIFY")),
                    entity_type="Лид", entity_id=lid, lead_id=lid,
                    title=raw_title[:490], source_id=src[:90],
                    entry_channel=entry_ch[:115], lead_tier=tier,
                    status=status_ru, status_class=st_cls,
                    client_id=cid if cid else "Нет",
                    metrika_status="Импорт (CRM)" if cid else "Не отправлен",
                    metrika_class="wait", yclid=yclid or "", attr_method=attr_method, **utm
                ))
                leads_added += 1

            db.commit()

            ct_cache, cp_cache, phone_lead_idx, email_lead_idx = {}, {}, {}, {}
            lead_by_ct, lead_by_cp = {}, {}
            leads_sorted = sorted(leads, key=lambda x: int(x.get("ID") or 0), reverse=True)
            for _l in leads_sorted:
                _lid_s = str(_l.get("ID") or "")
                if not _lid_s:
                    continue
                _lct = str(_l.get("CONTACT_ID") or "").strip()
                if _lct and _lct != "0":
                    lead_by_ct.setdefault(_lct, []).append(_l)
                _lcp = str(_l.get("COMPANY_ID") or "").strip()
                if _lcp and _lcp != "0":
                    lead_by_cp.setdefault(_lcp, []).append(_l)
                for _ph in _norm_b24_phones(_l.get("PHONE")):
                    phone_lead_idx.setdefault(_ph, []).append(_l)
                for _em in _norm_b24_emails(_l.get("EMAIL")):
                    email_lead_idx.setdefault(_em, []).append(_l)
            deals = _bitrix_list_all(client, "crm.deal.list", deal_fields, cutoff_iso, "DATE_MODIFY")
            deal_ids_crm = {str(d.get("ID")) for d in deals if d.get("ID")}
            lead_ids_crm = set(leads_map.keys())
            explicit_used_leads = {
                str(x.get("LEAD_ID")).strip()
                for x in deals
                if x.get("LEAD_ID") and str(x.get("LEAD_ID")).strip() not in ("", "0")
            }

            for d in deals:
                did = str(d.get("ID"))
                raw_title = (d.get("TITLE") or "").strip()
                if _is_test_title(raw_title):
                    continue
                amount = int(round(float(d.get("OPPORTUNITY") or 0)))

                parent_lead_id = _resolve_deal_parent_lead_sync(
                    client, d, ct_cache, cp_cache, phone_lead_idx, email_lead_idx,
                    leads_map=leads_map if not cutoff_iso else None,
                    lead_by_ct=lead_by_ct if not cutoff_iso else None,
                    lead_by_cp=lead_by_cp if not cutoff_iso else None,
                    explicit_used_leads=explicit_used_leads,
                ) or None

                lead_info = None
                if parent_lead_id:
                    explicit_used_leads.add(parent_lead_id)
                    lead_info = leads_map.get(parent_lead_id)
                    if lead_info is None:
                        r_lead = client.get(f"{BITRIX_WEBHOOK}crm.lead.get.json", params={"id": parent_lead_id}, timeout=15)
                        time.sleep(0.25)
                        if r_lead.status_code == 200:
                            lead_info = r_lead.json().get("result") or {}
                            leads_map[parent_lead_id] = lead_info
                            if lead_info:
                                lead_ids_crm.add(parent_lead_id)
                        else:
                            leads_map[parent_lead_id] = {}
                    if lead_info == {}:
                        lead_info = None
                    if not cutoff_iso:
                        _auto_heal_b24_deal_links_sync(client, d, parent_lead_id, lead_info, ct_cache, cp_cache)

                    if lead_info and _is_test_title(lead_info.get("TITLE") or ""):
                        lead_info = None

                    if lead_info:
                        l_status_ru = translate_status(lead_info.get("STATUS_ID"))
                        l_src = lead_info.get("SOURCE_ID") or ""
                        l_ch = classify_entry_channel(l_src, lead_info.get("SOURCE_DESCRIPTION") or "", lead_info.get("TITLE") or "", lead_info.get("COMMENTS") or "")
                        if not db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == parent_lead_id, Event.status == l_status_ru).first():
                            l_cid = lead_info.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else ""
                            l_yclid = lead_info.get(YCLID_FIELD) if YCLID_FIELD else ""
                            l_utm = {
                                "utm_source": (lead_info.get("UTM_SOURCE") or "")[:250],
                                "utm_medium": (lead_info.get("UTM_MEDIUM") or "")[:250],
                                "utm_campaign": (lead_info.get("UTM_CAMPAIGN") or "")[:250],
                                "utm_content": clean_utm_content(lead_info.get("UTM_CONTENT") or "")[:990],
                                "utm_term": (lead_info.get("UTM_TERM") or "")[:250],
                            }
                            db.add(Event(
                                time=bitrix_date_to_ru(lead_info.get("DATE_CREATE")),
                                entity_type="Лид", entity_id=parent_lead_id, lead_id=parent_lead_id,
                                title=(lead_info.get("TITLE") or "")[:490],
                                source_id=l_src[:90], entry_channel=l_ch[:115],
                                lead_tier=tier_from_status(lead_info.get("STATUS_ID")),
                                status=l_status_ru, status_class="wait",
                                client_id=l_cid if l_cid else "Нет",
                                metrika_status="Импорт (CRM)" if l_cid else "Не отправлен",
                                metrika_class="wait", yclid=l_yclid or "", **l_utm
                            ))
                            leads_added += 1

                src_obj = lead_info or {}
                utm = {
                    "utm_source": (d.get("UTM_SOURCE") or src_obj.get("UTM_SOURCE") or "")[:250],
                    "utm_medium": (d.get("UTM_MEDIUM") or src_obj.get("UTM_MEDIUM") or "")[:250],
                    "utm_campaign": (d.get("UTM_CAMPAIGN") or src_obj.get("UTM_CAMPAIGN") or "")[:250],
                    "utm_content": clean_utm_content(d.get("UTM_CONTENT") or src_obj.get("UTM_CONTENT") or "")[:990],
                    "utm_term": (d.get("UTM_TERM") or src_obj.get("UTM_TERM") or "")[:250],
                }
                cid = (d.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else "") or (src_obj.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else "")
                yclid = (d.get(YCLID_FIELD) if YCLID_FIELD else "") or (src_obj.get(YCLID_FIELD) if YCLID_FIELD else "")
                if parent_lead_id and (not cid or not yclid or not utm["utm_campaign"]):
                    _pl_ev = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == str(parent_lead_id)).order_by(Event.id.desc()).first()
                    if _pl_ev:
                        if not cid and _pl_ev.client_id and _pl_ev.client_id != "Нет":
                            cid = _pl_ev.client_id
                        if not yclid and _pl_ev.yclid:
                            yclid = _pl_ev.yclid
                        if not utm["utm_campaign"] and _pl_ev.utm_campaign:
                            utm["utm_source"] = _pl_ev.utm_source or utm["utm_source"]
                            utm["utm_medium"] = _pl_ev.utm_medium or utm["utm_medium"]
                            utm["utm_campaign"] = _pl_ev.utm_campaign or utm["utm_campaign"]
                            utm["utm_content"] = _pl_ev.utm_content or utm["utm_content"]
                            utm["utm_term"] = _pl_ev.utm_term or utm["utm_term"]
                src = d.get("SOURCE_ID") or src_obj.get("SOURCE_ID") or ""
                entry_ch = classify_entry_channel(
                    src,
                    d.get("SOURCE_DESCRIPTION") or src_obj.get("SOURCE_DESCRIPTION") or "",
                    raw_title or src_obj.get("TITLE") or "",
                    d.get("COMMENTS") or src_obj.get("COMMENTS") or ""
                )

                stage_code = (d.get("STAGE_ID") or "").split(":")[-1]
                deal_status_ru = translate_status(d.get("STAGE_ID"), is_deal=True)
                st_cls = "success" if stage_code == "WON" else ("bad" if stage_code in ("LOSE", "APOLOGY") else "wait")

                exists = db.query(Event).filter(Event.entity_type == "Сделка", Event.entity_id == did, Event.status == deal_status_ru).first()
                if parent_lead_id:
                    db.query(Event).filter(Event.entity_type == "Сделка", Event.entity_id == did, (Event.lead_id == None) | (Event.lead_id == "") | (Event.lead_id == "0")).update({"lead_id": parent_lead_id}, synchronize_session=False)
                _deal_ref_iso = (d.get("CLOSEDATE") or d.get("DATE_MODIFY") or d.get("DATE_CREATE")) if stage_code == "WON" else (d.get("DATE_CREATE") or d.get("DATE_MODIFY"))
                _deal_ref_time = bitrix_date_to_ru(_deal_ref_iso)
                if exists:
                    exists.amount = amount
                    exists.status_class = st_cls
                    exists.title = raw_title[:490]
                    exists.source_id = src[:90]
                    exists.entry_channel = entry_ch[:115]
                    exists.time = _deal_ref_time
                    if parent_lead_id and (not exists.lead_id or exists.lead_id in ("0", "")):
                        exists.lead_id = parent_lead_id
                    if yclid and not exists.yclid:
                        exists.yclid = yclid
                    if cid and (not exists.client_id or exists.client_id == "Нет"):
                        exists.client_id = cid
                    if utm["utm_campaign"] and not exists.utm_campaign:
                        exists.utm_source = utm["utm_source"]
                        exists.utm_medium = utm["utm_medium"]
                        exists.utm_campaign = utm["utm_campaign"]
                        exists.utm_content = utm["utm_content"]
                        exists.utm_term = utm["utm_term"]
                    continue

                db.add(Event(
                    time=_deal_ref_time,
                    entity_type="Сделка", entity_id=did, lead_id=parent_lead_id,
                    title=raw_title[:490], source_id=src[:90], entry_channel=entry_ch[:115],
                    status=deal_status_ru, status_class=st_cls, amount=amount,
                    client_id=cid if cid else "Нет",
                    metrika_status="Импорт (CRM)" if cid else "Не отправлен (нет ID)",
                    metrika_class="wait", yclid=yclid or "", **utm
                ))
                deals_added += 1

            # При полной синхронизации очищаем записи, удалённые в Битрикс24
            if not cutoff_iso and len(lead_ids_crm) > 100 and len(deal_ids_crm) > 50:
                db.query(Event).filter(Event.entity_type == "Сделка", ~Event.entity_id.in_(deal_ids_crm)).delete(synchronize_session=False)
                db.query(Event).filter(Event.entity_type == "Лид", ~Event.entity_id.in_(lead_ids_crm)).delete(synchronize_session=False)

            db.commit()
            try:
                cand_lids = [str(l.get("ID")) for l in leads if l.get("ID") and (l.get("STATUS_ID") or "").split(":")[-1] != "NEW"]
                recover_missing_lead_tiers_sync(db, lead_ids=cand_lids, client=client, send_missed_metrika=True, days_metrika_limit=20, auto_heal=True)
            except Exception as _rse:
                logger.warning(f"recover_missing_lead_tiers skip: {_rse}")
        refresh_crm_meta_sync(db=db)
        try:
            run_system_self_check(db, auto_heal=True)
        except Exception as _sce:
            logger.warning(f"self_check after sync skip: {_sce}")
        logger.info(f"Импорт из Битрикс24 завершён ({days_str}): лидов={leads_added}, сделок (сумма > 0)={deals_added}")
        try:
            from app.ai_ops_bus import log_ai_operation
            log_ai_operation(db, source="sync", category="sync", action="sync_bitrix", status="ok", summary=f"Импорт Bitrix24 ({days_str}): лидов={leads_added}, сделок={deals_added}")
        except Exception:
            pass
        return {"leads_added": leads_added, "deals_added": deals_added}
    except Exception as e:
        db.rollback()
        logger.error(f"Ошибка импорта из Битрикс24: {e}")
        return {"leads_added": leads_added, "deals_added": deals_added}
    finally:
        db.close()

@app.get("/auth/switch")
async def auth_switch():
    return Response(status_code=401, content="Выберите пользователя", headers={"WWW-Authenticate": 'Basic realm="SPV Analytics"'})


def _shift_years_safe(dt: datetime, years: int) -> datetime:
    try:
        return dt.replace(year=dt.year + years)
    except ValueError:
        return dt.replace(year=dt.year + years, day=28)


def _shift_months_safe(dt: datetime, months: int) -> datetime:
    m = dt.month - 1 + months
    y = dt.year + m // 12
    m = m % 12 + 1
    d = min(dt.day, calendar.monthrange(y, m)[1])
    return dt.replace(year=y, month=m, day=d)


def _calc_cmp_delta(cur_v, prev_v, inv: bool = False, min_abs: float = 0.1):
    if prev_v is None or prev_v == 0 or cur_v is None:
        return None
    pct = round((float(cur_v) - float(prev_v)) / abs(float(prev_v)) * 100, 1)
    if abs(pct) < min_abs:
        return None
    good = (pct < 0) if inv else (pct > 0)
    return {"pct": pct, "sign": "+" if pct > 0 else "", "good": good}


def _fill_daily_series_calendar(raw_series: list, s_from: str, s_to: str) -> list:
    by_d = {str(r.get("date") or "")[:10]: r for r in (raw_series or []) if r.get("date")}
    try:
        d1 = datetime.strptime(s_from, "%Y-%m-%d").date()
        d2 = datetime.strptime(s_to, "%Y-%m-%d").date()
    except Exception:
        return list(raw_series or [])
    if d1 > d2 or (d2 - d1).days > 400:
        return list(raw_series or [])
    out = []
    cur = d1
    while cur <= d2:
        iso = cur.strftime("%Y-%m-%d")
        r = by_d.get(iso) or {}
        out.append({
            "date": iso,
            "cost": int(r.get("cost", 0) or 0),
            "leads": int(r.get("leads", 0) or 0),
            "deals": int(r.get("deals", 0) or 0),
            "revenue": int(r.get("revenue", 0) or 0),
        })
        cur += timedelta(days=1)
    return out


def _format_period_scope_label(days: str, date_from: str, date_to: str) -> str:
    df = (date_from or "").strip()
    dt = (date_to or "").strip()
    if df or dt:
        def _ru(s):
            try:
                return datetime.strptime(s[:10], "%Y-%m-%d").strftime("%d.%m.%Y")
            except Exception:
                return s
        if df and dt:
            return f"{_ru(df)} — {_ru(dt)}"
        if df:
            return f"с {_ru(df)}"
        return f"по {_ru(dt)}"
    d = str(days or "all").strip()
    if d == "all":
        return "Всё время"
    if d == "1":
        return "За сегодня"
    if d.isdigit():
        return f"Последние {d} дн."
    return f"Период: {d}"


def _resolve_dashboard_periods(days: str, date_from: str, date_to: str, cmp: str, cmp_from: str, cmp_to: str, cmp_preset: str):
    now_dt = datetime.now()
    today_end = now_dt.replace(hour=23, minute=59, second=59, microsecond=0)
    date_from = (date_from or "").strip()
    date_to = (date_to or "").strip()
    cmp_from = (cmp_from or "").strip()
    cmp_to = (cmp_to or "").strip()
    cmp_preset = (cmp_preset or "").strip().lower()
    compare_active = (str(cmp or "").strip().lower() in ("1", "true", "on") or bool(cmp_from and cmp_to) or bool(cmp_preset))

    df_dt, dt_dt = None, None
    df_iso, dt_iso = None, None
    if date_from:
        try:
            df_dt = datetime.strptime(date_from, "%Y-%m-%d").replace(hour=0, minute=0, second=0, microsecond=0)
            df_iso = date_from
        except ValueError:
            date_from = ""
    if date_to:
        try:
            dt_dt = datetime.strptime(date_to, "%Y-%m-%d").replace(hour=23, minute=59, second=59, microsecond=0)
            dt_iso = date_to
        except ValueError:
            date_to = ""
    if df_dt and not dt_dt:
        dt_dt = today_end
        dt_iso = dt_dt.strftime("%Y-%m-%d")
        date_to = dt_iso
    elif dt_dt and not df_dt:
        df_dt = (dt_dt - timedelta(days=29)).replace(hour=0, minute=0, second=0, microsecond=0)
        df_iso = df_dt.strftime("%Y-%m-%d")
        date_from = df_iso
    elif df_dt and dt_dt and df_dt > dt_dt:
        df_dt, dt_dt = dt_dt.replace(hour=0, minute=0, second=0, microsecond=0), df_dt.replace(hour=23, minute=59, second=59, microsecond=0)
        df_iso, dt_iso = df_dt.strftime("%Y-%m-%d"), dt_dt.strftime("%Y-%m-%d")
        date_from, date_to = df_iso, dt_iso

    if not df_dt and not dt_dt:
        days_int = int(days) if str(days).isdigit() else None
        if days_int:
            dt_dt = today_end
            df_dt = (today_end - timedelta(days=max(days_int - 1, 0))).replace(hour=0, minute=0, second=0, microsecond=0)
            df_iso, dt_iso = df_dt.strftime("%Y-%m-%d"), dt_dt.strftime("%Y-%m-%d")
        elif compare_active:
            # Если на режиме "Всё время" включили сравнение без дат — А по умолчанию 30 дней
            dt_dt = today_end
            df_dt = (today_end - timedelta(days=29)).replace(hour=0, minute=0, second=0, microsecond=0)
            df_iso, dt_iso = df_dt.strftime("%Y-%m-%d"), dt_dt.strftime("%Y-%m-%d")
            date_from, date_to = df_iso, dt_iso
            days = "custom"

    cmp_df_dt, cmp_dt_dt = None, None
    cmp_df_iso, cmp_dt_iso = "", ""
    if compare_active and df_dt and dt_dt:
        if cmp_from and cmp_to:
            try:
                cmp_df_dt = datetime.strptime(cmp_from, "%Y-%m-%d").replace(hour=0, minute=0, second=0, microsecond=0)
                cmp_dt_dt = datetime.strptime(cmp_to, "%Y-%m-%d").replace(hour=23, minute=59, second=59, microsecond=0)
                if cmp_df_dt > cmp_dt_dt:
                    cmp_df_dt, cmp_dt_dt = cmp_dt_dt.replace(hour=0, minute=0, second=0, microsecond=0), cmp_df_dt.replace(hour=23, minute=59, second=59, microsecond=0)
                cmp_df_iso = cmp_df_dt.strftime("%Y-%m-%d")
                cmp_dt_iso = cmp_dt_dt.strftime("%Y-%m-%d")
                if not cmp_preset:
                    cmp_preset = "custom"
            except ValueError:
                cmp_df_dt = None
                cmp_dt_dt = None

        if not cmp_df_dt or not cmp_dt_dt:
            span_days = max((dt_dt.date() - df_dt.date()).days + 1, 1)
            if cmp_preset == "yoy":
                cmp_df_dt = _shift_years_safe(df_dt, -1)
                cmp_dt_dt = _shift_years_safe(dt_dt, -1)
            elif cmp_preset == "prev_week":
                cmp_df_dt = df_dt - timedelta(days=7)
                cmp_dt_dt = dt_dt - timedelta(days=7)
            elif cmp_preset == "prev_month":
                cmp_df_dt = _shift_months_safe(df_dt, -1)
                cmp_dt_dt = _shift_months_safe(dt_dt, -1)
            else:
                if not cmp_preset:
                    cmp_preset = "prev"
                cmp_dt_dt = (df_dt - timedelta(days=1)).replace(hour=23, minute=59, second=59, microsecond=0)
                cmp_df_dt = (cmp_dt_dt - timedelta(days=span_days - 1)).replace(hour=0, minute=0, second=0, microsecond=0)
            cmp_df_iso = cmp_df_dt.strftime("%Y-%m-%d")
            cmp_dt_iso = cmp_dt_dt.strftime("%Y-%m-%d")

    return {
        "days": days, "date_from": date_from, "date_to": date_to,
        "df_dt": df_dt, "dt_dt": dt_dt, "df_iso": df_iso, "dt_iso": dt_iso,
        "compare_active": bool(compare_active and cmp_df_dt and cmp_dt_dt),
        "cmp_from": cmp_df_iso, "cmp_to": cmp_dt_iso, "cmp_preset": cmp_preset,
        "cmp_df_dt": cmp_df_dt, "cmp_dt_dt": cmp_dt_dt,
    }


def _aggregate_period_metrics(df_dt, dt_dt, df_iso, dt_iso, all_entities_unfiltered, direct_campaigns, all_direct_stats, by_id, by_name_lower, by_norm, show_archived: bool, crm_meta: dict):
    entities = []
    for raw_e in all_entities_unfiltered:
        e_dt = parse_dt_safe(raw_e["time"])
        if df_dt and e_dt < df_dt:
            continue
        if dt_dt and e_dt > dt_dt:
            continue
        e_copy = dict(raw_e)
        e_copy["history"] = sorted(list(raw_e.get("history") or []), key=lambda x: (0 if x["entity_type"] == "Лид" else 1, parse_dt_safe(x["time"])))
        entities.append(e_copy)
    entities.sort(key=lambda x: parse_dt_safe(x["time"]), reverse=True)

    campaign_analytics = {}
    for dc in direct_campaigns:
        cid = str(dc.campaign_id)
        st_label, st_cls = STATE_LABELS.get(dc.state, (dc.state or "-", "wait"))
        campaign_analytics[cid] = {
            "campaign_id": cid, "name": dc.name, "campaign_type": dc.campaign_type or "",
            "daily_budget": int(dc.daily_budget or 0), "start_date": dc.start_date or "",
            "state": dc.state, "state_label": st_label, "state_class": st_cls,
            "impressions": 0, "clicks": 0, "cost": 0, "direct_conversions": 0,
            "_bounce_weighted": 0.0, "leads": 0, "tier1": 0, "tier2": 0, "deals": 0, "won_deals": 0, "in_progress": 0, "revenue": 0, "profit": 0,
        }

    filtered_stats_rows = [
        s for s in all_direct_stats
        if (not df_iso or (s.date or "") >= df_iso) and (not dt_iso or (s.date or "") <= dt_iso)
    ]
    for stat in filtered_stats_rows:
        cid = str(stat.campaign_id)
        if cid not in campaign_analytics:
            continue
        clicks = int(stat.clicks or 0)
        campaign_analytics[cid]["cost"] += int(stat.cost or 0)
        campaign_analytics[cid]["clicks"] += clicks
        campaign_analytics[cid]["impressions"] += int(stat.impressions or 0)
        campaign_analytics[cid]["direct_conversions"] += int(stat.conversions or 0)
        campaign_analytics[cid]["_bounce_weighted"] += float(stat.bounce_rate or 0.0) * clicks

    no_ad = {
        "name": NO_AD_BUCKET, "leads": 0, "tier1": 0, "tier2": 0, "deals": 0,
        "won_deals": 0, "cost": 0, "revenue": 0, "in_progress": 0, "sources": {},
    }
    seo_summary = {
        "name": SEO_BUCKET, "leads": 0, "tier1": 0, "tier2": 0, "deals": 0,
        "won_deals": 0, "cost": 0, "revenue": 0, "in_progress": 0, "sources": {},
    }
    entry_crm = {
        "direct": {"email": 0, "call_800": 0, "call_495": 0, "call_other": 0, "form_kp": 0, "form_consult": 0, "form_other": 0, "tier1": 0, "tier2": 0, "deals": 0, "revenue": 0},
        "noad": {"email": 0, "call_800": 0, "call_495": 0, "call_other": 0, "form_kp": 0, "form_consult": 0, "form_other": 0, "tier1": 0, "tier2": 0, "deals": 0, "revenue": 0},
    }
    ep_defs = [
        ("email", "Почта sales@example-clinic.ru", "Почта (sales@example-clinic.ru)"),
        ("call_800", "Звонок +7 (900) 000-00-00", "Звонок (8-800)"),
        ("call_495", "Звонок +7 (900) 000-00-00", "Звонок (+7-495)"),
        ("call_other", "Звонки (прочие / без номера)", "Звонок"),
        ("form_kp", "Форма «Запрос КП»", "Форма: Запрос КП"),
        ("form_consult", "Форма «Консультация»", "Форма: Консультация"),
        ("form_other", "Формы сайта (прочие)", "Форма сайта (прочее)"),
        ("crm_other", "CRM / Партнёры / Без источника", ""),
    ]
    ep_map = {
        k: {
            "key": k, "label": lbl, "filter_val": fval,
            "leads_direct": 0, "leads_noad": 0, "leads_total": 0,
            "tier1": 0, "tier2": 0, "deals": 0, "revenue": 0,
        }
        for k, lbl, fval in ep_defs
    }

    seen_deal_ids = set()
    for entity in entities:
        matched_cid = match_direct_campaign(entity.get("utm") or {}, by_id, by_name_lower, by_norm)
        did = str(entity.get("deal_id") or "")
        is_new_deal = bool(did and did not in seen_deal_ids)
        if did:
            seen_deal_ids.add(did)
        has_deal = bool(is_new_deal)
        is_won = has_deal and entity.get("status") == "Сделка успешна"
        is_active_deal = has_deal and entity.get("status") not in ("Сделка успешна", "Сделка провалена", "Сделка отказ")
        amt = int(entity.get("amount") or 0) if has_deal else 0

        tier = entity.get("lead_tier") or ""
        is_t1 = (tier == "1 ур. Целевой")
        is_t2 = (tier == "2 ур. Торгующий")
        ec = entity.get("entry_channel") or ""

        if matched_cid and matched_cid in campaign_analytics:
            entity["direct_campaign"] = campaign_analytics[matched_cid]["name"]
            bucket = entry_crm["direct"]
            if entity.get("lead_id"):
                campaign_analytics[matched_cid]["leads"] += 1
                if is_t1:
                    campaign_analytics[matched_cid]["tier1"] += 1
                elif is_t2:
                    campaign_analytics[matched_cid]["tier2"] += 1
            if has_deal:
                campaign_analytics[matched_cid]["deals"] += 1
                if is_won:
                    campaign_analytics[matched_cid]["won_deals"] += 1
                    campaign_analytics[matched_cid]["revenue"] += amt
                elif is_active_deal:
                    campaign_analytics[matched_cid]["in_progress"] += amt
        elif is_seo_utm(entity.get("utm") or {}):
            entity["direct_campaign"] = SEO_BUCKET
            bucket = entry_crm["noad"]
            if entity.get("lead_id"):
                seo_summary["leads"] += 1
                if is_t1:
                    seo_summary["tier1"] += 1
                elif is_t2:
                    seo_summary["tier2"] += 1
            if has_deal:
                seo_summary["deals"] += 1
                if is_won:
                    seo_summary["won_deals"] += 1
                    seo_summary["revenue"] += amt
                elif is_active_deal:
                    seo_summary["in_progress"] += amt
            src_lbl = entity.get("source_label") or "Без источника"
            seo_summary["sources"][src_lbl] = seo_summary["sources"].get(src_lbl, 0) + 1
        else:
            entity["direct_campaign"] = NO_AD_BUCKET
            bucket = entry_crm["noad"]
            if entity.get("lead_id"):
                no_ad["leads"] += 1
                if is_t1:
                    no_ad["tier1"] += 1
                elif is_t2:
                    no_ad["tier2"] += 1
            if has_deal:
                no_ad["deals"] += 1
                if is_won:
                    no_ad["won_deals"] += 1
                    no_ad["revenue"] += amt
                elif is_active_deal:
                    no_ad["in_progress"] += amt
            src_lbl = entity.get("source_label") or "Без источника"
            no_ad["sources"][src_lbl] = no_ad["sources"].get(src_lbl, 0) + 1

        if "Почта" in ec:
            ep_key = "email"
        elif "8-800" in ec:
            ep_key = "call_800"
        elif "495" in ec:
            ep_key = "call_495"
        elif "Звонок" in ec:
            ep_key = "call_other"
        elif "Запрос КП" in ec:
            ep_key = "form_kp"
        elif "Консультация" in ec:
            ep_key = "form_consult"
        elif "Форма сайта" in ec or ec == "Сайт":
            ep_key = "form_other"
        else:
            ep_key = "crm_other"

        ep_row = ep_map[ep_key]
        is_dir_entity = bool(matched_cid and matched_cid in campaign_analytics)
        if entity.get("lead_id"):
            if ep_key in ("email", "call_800", "call_495", "call_other", "form_kp", "form_consult", "form_other"):
                bucket[ep_key] += 1
            if is_dir_entity:
                ep_row["leads_direct"] += 1
            else:
                ep_row["leads_noad"] += 1
            ep_row["leads_total"] += 1
            if is_t1:
                bucket["tier1"] += 1
                ep_row["tier1"] += 1
            elif is_t2:
                bucket["tier2"] += 1
                ep_row["tier2"] += 1
        if has_deal:
            bucket["deals"] += 1
            ep_row["deals"] += 1
            if is_won:
                bucket["revenue"] += amt
                ep_row["revenue"] += amt

    filtered_campaigns = {}
    dir_impr = dir_clicks = dir_cost = dir_conv = dir_leads = dir_t1 = dir_t2 = dir_deals = dir_rev = dir_inp = 0
    for cid, data in campaign_analytics.items():
        dir_impr += data["impressions"]
        dir_clicks += data["clicks"]
        dir_cost += data["cost"]
        dir_conv += data["direct_conversions"]
        dir_leads += data["leads"]
        dir_t1 += data["tier1"]
        dir_t2 += data["tier2"]
        dir_deals += data["deals"]
        dir_rev += data["revenue"]
        dir_inp += data["in_progress"]

        has_activity = (data["cost"] > 0 or data["clicks"] > 0 or data["impressions"] > 0 or data["leads"] > 0 or data["deals"] > 0)
        data["ctr"] = round(data["clicks"] / data["impressions"] * 100, 2) if data["impressions"] > 0 else 0.0
        data["cpc"] = round(data["cost"] / data["clicks"], 1) if data["clicks"] > 0 else 0.0
        data["bounce_rate"] = round(data["_bounce_weighted"] / data["clicks"], 1) if data["clicks"] > 0 else 0.0
        del data["_bounce_weighted"]

        data["cpl"] = int(data["cost"] / data["leads"]) if data["leads"] > 0 else 0
        data["cr"] = round(data["deals"] / data["leads"] * 100, 1) if data["leads"] > 0 else 0.0
        data["profit"] = data["revenue"] - data["cost"]
        data["romi"] = round((data["revenue"] - data["cost"]) / data["cost"] * 100, 1) if data["cost"] > 0 else None
        if data["cost"] > 0 and data["leads"] == 0:
            data["status"] = "bad"
        elif data["romi"] is not None and data["romi"] > 0:
            data["status"] = "success"
        elif data["cpl"] > 0:
            data["status"] = "wait"
        else:
            data["status"] = "success"
        if data["state"] == "ARCHIVED" and not has_activity and not show_archived:
            continue
        filtered_campaigns[data["name"]] = data

    sorted_campaigns = dict(
        sorted(
            filtered_campaigns.items(),
            key=lambda kv: (kv[1]["cost"], kv[1]["leads"], kv[1]["revenue"], 1 if kv[1]["state"] == "ON" else 0, kv[1]["clicks"]),
            reverse=True
        )
    )

    no_ad["cr"] = round(no_ad["deals"] / no_ad["leads"] * 100, 1) if no_ad["leads"] > 0 else 0.0
    no_ad["profit"] = no_ad["revenue"]
    no_ad["top_sources"] = sorted(no_ad["sources"].items(), key=lambda x: x[1], reverse=True)[:5]

    seo_summary["cr"] = round(seo_summary["deals"] / seo_summary["leads"] * 100, 1) if seo_summary["leads"] > 0 else 0.0
    seo_summary["profit"] = seo_summary["revenue"]
    seo_summary["top_sources"] = sorted(seo_summary["sources"].items(), key=lambda x: x[1], reverse=True)[:5]

    direct_summary = {
        "impressions": dir_impr, "clicks": dir_clicks,
        "ctr": round(dir_clicks / dir_impr * 100, 2) if dir_impr > 0 else 0.0,
        "cpc": round(dir_cost / dir_clicks, 1) if dir_clicks > 0 else 0.0,
        "direct_conversions": dir_conv, "cost": dir_cost, "leads": dir_leads,
        "tier1": dir_t1, "tier2": dir_t2,
        "cpl": int(dir_cost / dir_leads) if dir_leads > 0 else 0,
        "deals": dir_deals,
        "cr": round(dir_deals / dir_leads * 100, 1) if dir_leads > 0 else 0.0,
        "revenue": dir_rev, "in_progress": dir_inp, "profit": dir_rev - dir_cost,
        "romi": round((dir_rev - dir_cost) / dir_cost * 100, 1) if dir_cost > 0 else 0.0,
    }

    total_leads = sum(1 for e in entities if e.get("lead_id"))
    total_deals = len({str(e.get("deal_id")) for e in entities if e.get("deal_id")})
    total_cost = dir_cost
    total_revenue = dir_rev + seo_summary["revenue"] + no_ad["revenue"]
    total_profit = total_revenue - total_cost
    kpi = {
        "leads": total_leads, "deals": total_deals,
        "tier1": dir_t1 + seo_summary["tier1"] + no_ad["tier1"], "tier2": dir_t2 + seo_summary["tier2"] + no_ad["tier2"],
        "cr": round(total_deals / total_leads * 100, 1) if total_leads > 0 else 0.0,
        "cost": total_cost,
        "cpl": int(total_cost / total_leads) if total_leads > 0 else 0,
        "revenue": total_revenue, "in_progress": dir_inp + seo_summary["in_progress"] + no_ad["in_progress"],
        "profit": total_profit,
        "romi": round((total_revenue - total_cost) / total_cost * 100, 1) if total_cost > 0 else 0.0
    }

    lead_stats, deal_stats = {}, {}
    for entity in entities:
        st = entity["status"]
        if entity.get("last_type") == "Сделка":
            deal_stats[st] = deal_stats.get(st, 0) + 1
        else:
            lead_stats[st] = lead_stats.get(st, 0) + 1

    entry_points_rows = []
    for k, _, _ in ep_defs:
        r = ep_map[k]
        r["cr"] = round(r["deals"] / r["leads_total"] * 100, 1) if r["leads_total"] > 0 else 0.0
        entry_points_rows.append(r)

    entry_points_total = {
        "leads_direct": sum(r["leads_direct"] for r in entry_points_rows),
        "leads_noad": sum(r["leads_noad"] for r in entry_points_rows),
        "leads_total": sum(r["leads_total"] for r in entry_points_rows),
        "tier1": sum(r["tier1"] for r in entry_points_rows),
        "tier2": sum(r["tier2"] for r in entry_points_rows),
        "deals": sum(r["deals"] for r in entry_points_rows),
        "revenue": sum(r["revenue"] for r in entry_points_rows),
        "metrika_actions": 0,
    }
    entry_points_total["cr"] = round(entry_points_total["deals"] / entry_points_total["leads_total"] * 100, 1) if entry_points_total["leads_total"] > 0 else 0.0
    sales_analytics = build_sales_analytics(entities, crm_meta or {})

    return {
        "entities": entities,
        "campaign_analytics": campaign_analytics,
        "sorted_campaigns": sorted_campaigns,
        "filtered_stats_rows": filtered_stats_rows,
        "no_ad": no_ad,
        "seo_summary": seo_summary,
        "entry_crm": entry_crm,
        "ep_map": ep_map,
        "entry_points_rows": entry_points_rows,
        "entry_points_total": entry_points_total,
        "direct_summary": direct_summary,
        "kpi": kpi,
        "lead_stats": lead_stats,
        "deal_stats": deal_stats,
        "sales_analytics": sales_analytics,
    }


def _enrich_metrika_for_agg(agg: dict, metrika_entry_stats: list):
    m_by_k = {m["key"]: m for m in (metrika_entry_stats or [])}
    m_tot = {
        "visits": sum(m["visits"] for m in metrika_entry_stats),
        "email_copy": sum(m["email_copy"] for m in metrika_entry_stats),
        "email_click": sum(m["email_click"] for m in metrika_entry_stats),
        "email_total": sum(m["email_total"] for m in metrika_entry_stats),
        "phone_click": sum(m["phone_click"] for m in metrika_entry_stats),
        "form_kp": sum(m["form_kp"] for m in metrika_entry_stats),
        "form_consult": sum(m["form_consult"] for m in metrika_entry_stats),
        "actions_total": sum(m["actions_total"] for m in metrika_entry_stats),
        "tier1": sum(m["tier1"] for m in metrika_entry_stats),
        "tier2": sum(m["tier2"] for m in metrika_entry_stats),
        "bad": sum(m["bad"] for m in metrika_entry_stats),
    }
    m_tot["conv_pct"] = round(m_tot["actions_total"] / m_tot["visits"] * 100, 1) if m_tot["visits"] > 0 else 0.0

    def _m_split(field):
        d = m_by_k.get("direct", {}).get(field, 0)
        s = m_by_k.get("seo", {}).get(field, 0)
        p = m_by_k.get("direct_visit", {}).get(field, 0)
        return f"Директ: {d} • SEO: {s} • Прямые: {p}"

    ep_map = agg["ep_map"]
    ep_map["email"]["metrika_total"] = m_tot["email_total"]
    ep_map["email"]["metrika_sub"] = f"Копир.: {m_tot['email_copy']} • Клик: {m_tot['email_click']}"
    ep_map["email"]["metrika_split"] = _m_split("email_total")

    ep_map["form_kp"]["metrika_total"] = m_tot["form_kp"]
    ep_map["form_kp"]["metrika_sub"] = "Цель sendFormCommercial"
    ep_map["form_kp"]["metrika_split"] = _m_split("form_kp")

    ep_map["form_consult"]["metrika_total"] = m_tot["form_consult"]
    ep_map["form_consult"]["metrika_sub"] = "Цель sendFormCall"
    ep_map["form_consult"]["metrika_split"] = _m_split("form_consult")

    agg["entry_points_total"]["metrika_actions"] = m_tot["actions_total"]
    metrika_phone_info = {"total": m_tot["phone_click"], "split": _m_split("phone_click")}
    return m_by_k, m_tot, metrika_phone_info


def _build_period_compare_ai_summary(db, cur_agg: dict, cmp_agg: dict, cur_insights: dict, cmp_insights: dict, cur_m_tot: dict, cmp_m_tot: dict, a_from_iso: str, a_to_iso: str, b_from_iso: str, b_to_iso: str, ml_status: dict):
    k_a, k_b = cur_agg["kpi"], cmp_agg["kpi"]
    ds_a, ds_b = cur_agg["direct_summary"], cmp_agg["direct_summary"]
    ca_map = cur_agg["campaign_analytics"]
    cb_map = cmp_agg["campaign_analytics"]

    # Собираем все применённые оптимизации ИИ/пользователя по кампаниям в окне от начала Б до конца А
    win_lo = min(b_from_iso or a_from_iso, a_from_iso)
    win_hi = max(b_to_iso or a_to_iso, a_to_iso)
    applied_effects = []
    total_applied_actions = 0
    try:
        snaps = db.query(CompressedSnapshot).filter(CompressedSnapshot.kind == "camp_applied_recs").all()
        for sn in snaps:
            if not sn.data_zlib:
                continue
            try:
                amap = json.loads(zlib.decompress(sn.data_zlib).decode("utf-8"))
            except Exception:
                continue
            if not isinstance(amap, dict):
                continue
            cid = str(sn.entity_id)
            acts_in_win = []
            for rk, ent in amap.items():
                if not isinstance(ent, dict):
                    continue
                ais = str(ent.get("applied_iso") or "")[:10]
                if ais and win_lo <= ais <= win_hi:
                    acts_in_win.append({
                        "rec_key": rk,
                        "tag": ent.get("tag") or "Оптимизация",
                        "summary": ent.get("summary") or ent.get("title") or rk,
                        "applied_at": ent.get("applied_at") or ais,
                        "applied_iso": ais,
                    })
            if not acts_in_win:
                continue
            acts_in_win.sort(key=lambda x: x["applied_iso"], reverse=True)
            total_applied_actions += len(acts_in_win)
            ca_c = ca_map.get(cid) or {}
            cb_c = cb_map.get(cid) or {}
            a_cpl = ca_c.get("cpl", 0) or 0
            b_cpl = cb_c.get("cpl", 0) or 0
            a_lds = ca_c.get("leads", 0) or 0
            b_lds = cb_c.get("leads", 0) or 0
            a_rev = ca_c.get("revenue", 0) or 0
            b_rev = cb_c.get("revenue", 0) or 0
            a_cost = ca_c.get("cost", 0) or 0
            b_cost = cb_c.get("cost", 0) or 0
            if (a_rev > b_rev) or (a_lds > b_lds and (a_cpl == 0 or b_cpl == 0 or a_cpl <= b_cpl * 1.05)) or (b_cost > 0 and a_cost < b_cost * 0.8 and a_lds >= b_lds):
                verd, vcls = "Улучшило", "success"
            elif (a_lds < b_lds and a_cost >= b_cost) or (b_cpl > 0 and a_cpl > b_cpl * 1.25):
                verd, vcls = "Ухудшение / наблюдение", "bad"
            else:
                verd, vcls = "В работе / ровно", "wait"
            applied_effects.append({
                "cid": cid,
                "name": ca_c.get("name") or cb_c.get("name") or f"Кампания #{cid}",
                "count": len(acts_in_win),
                "last_date": acts_in_win[0]["applied_at"],
                "tags": ", ".join(sorted({a["tag"] for a in acts_in_win})[:3]),
                "summary": acts_in_win[0]["summary"][:120],
                "b_cost": b_cost, "a_cost": a_cost,
                "b_leads": b_lds, "a_leads": a_lds,
                "b_cpl": b_cpl, "a_cpl": a_cpl,
                "b_rev": b_rev, "a_rev": a_rev,
                "verdict": verd, "verdict_class": vcls,
            })
        applied_effects.sort(key=lambda x: (-x["count"], -x["a_rev"], -x["a_leads"]))
    except Exception as e:
        logger.debug(f"applied_effects compare err: {e}")

    notes = []
    rev_d = _calc_cmp_delta(k_a["revenue"], k_b["revenue"])
    lds_d = _calc_cmp_delta(k_a["leads"], k_b["leads"])
    cost_d = _calc_cmp_delta(ds_a["cost"], ds_b["cost"], inv=True)
    cpl_d = _calc_cmp_delta(ds_a["cpl"], ds_b["cpl"], inv=True)
    notes.append({
        "tag": "Экономика",
        "severity": "growth" if (k_a["revenue"] >= k_b["revenue"] and k_a["leads"] >= k_b["leads"]) else ("critical" if k_a["revenue"] < k_b["revenue"] * 0.8 else "warning"),
        "title": f"Выручка: {k_b['revenue']:,} → {k_a['revenue']:,} ₽ ({rev_d['sign']}{rev_d['pct']}%)" if rev_d else f"Выручка: {k_b['revenue']:,} → {k_a['revenue']:,} ₽",
        "text": f"Лиды CRM: {k_b['leads']} → {k_a['leads']}{(' (' + lds_d['sign'] + str(lds_d['pct']) + '%)') if lds_d else ''}. Расход Директ: {ds_b['cost']:,} → {ds_a['cost']:,} ₽{(' (' + cost_d['sign'] + str(cost_d['pct']) + '%)') if cost_d else ''}. CPL Директа: {ds_b['cpl']:,} → {ds_a['cpl']:,} ₽{(' (' + cpl_d['sign'] + str(cpl_d['pct']) + '%)') if cpl_d else ''}.",
    })

    va, vb = int(cur_m_tot.get("visits", 0)), int(cmp_m_tot.get("visits", 0))
    aa, ab = int(cur_m_tot.get("actions_total", 0)), int(cmp_m_tot.get("actions_total", 0))
    ca_pct, cb_pct = cur_m_tot.get("conv_pct", 0.0), cmp_m_tot.get("conv_pct", 0.0)
    notes.append({
        "tag": "Сайт / Метрика",
        "severity": "growth" if ca_pct >= cb_pct and aa >= ab else "info",
        "title": f"Визиты: {vb:,} → {va:,} • Конверсия сайта: {cb_pct}% → {ca_pct}%",
        "text": f"Обращений на сайте (почта/телефон/формы): {ab:,} → {aa:,}. Лидов без меток в CRM: {cmp_agg['no_ad']['leads']} → {cur_agg['no_ad']['leads']}.",
    })

    sa_a, sa_b = cur_agg["sales_analytics"], cmp_agg["sales_analytics"]
    notes.append({
        "tag": "Отдел продаж",
        "severity": "growth" if sa_a["avg_won_cycle_days"] <= sa_b["avg_won_cycle_days"] else "warning",
        "title": f"Сделок (>0 ₽): {k_b['deals']} → {k_a['deals']} • CR: {k_b['cr']}% → {k_a['cr']}%",
        "text": f"В работе (Pipeline): {k_b['in_progress']:,} → {k_a['in_progress']:,} ₽. Ср. цикл закрытия сделки: {sa_b['avg_won_cycle_days']} → {sa_a['avg_won_cycle_days']} дн.",
    })

    os_m = (ml_status or {}).get("outcomes_summary") or {}
    if applied_effects:
        opt_b_lds = sum(x["b_leads"] for x in applied_effects)
        opt_a_lds = sum(x["a_leads"] for x in applied_effects)
        opt_b_cost = sum(x["b_cost"] for x in applied_effects)
        opt_a_cost = sum(x["a_cost"] for x in applied_effects)
        notes.append({
            "tag": f"ИИ и Применения ({len(applied_effects)} РК)",
            "severity": "growth" if opt_a_lds >= opt_b_lds else "info",
            "title": f"Применено {total_applied_actions} оптимизаций ИИ в окне {win_lo}..{win_hi}",
            "text": f"По оптимизированным кампаниям: лиды {opt_b_lds} → {opt_a_lds}, расход {opt_b_cost:,} → {opt_a_cost:,} ₽. Накоплено в ML-памяти ДО→ПОСЛЕ: +{os_m.get('improved_total', 0)} / -{os_m.get('worsened_total', 0)}.",
        })
    else:
        notes.append({
            "tag": "ИИ и Память",
            "severity": "info",
            "title": f"Память ML-ИИ: +{os_m.get('improved_total', 0)} улучшений / -{os_m.get('worsened_total', 0)} ухудшений",
            "text": f"В интервале {win_lo}..{win_hi} зафиксированных применений кнопок ИИ не найдено. Точность модели: {(ml_status or {}).get('clf_accuracy', 0)}%.",
        })

    for n in notes:
        n["title"] = n["title"].replace(",", " ")
        n["text"] = n["text"].replace(",", " ")

    return {
        "notes": notes,
        "applied_effects": applied_effects[:12],
        "total_applied_actions": total_applied_actions,
        "window_lo": win_lo,
        "window_hi": win_hi,
    }

@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request, days: str = "all", date_from: str = "", date_to: str = "", cmp: str = "", cmp_from: str = "", cmp_to: str = "", cmp_preset: str = "", show_archived: bool = False, user = Depends(verify_dashboard_access)):
    db = SessionLocal()
    try:
        pinfo = _resolve_dashboard_periods(days, date_from, date_to, cmp, cmp_from, cmp_to, cmp_preset)
        days = pinfo["days"]
        date_from = pinfo["date_from"]
        date_to = pinfo["date_to"]
        df_dt, dt_dt = pinfo["df_dt"], pinfo["dt_dt"]
        df_iso, dt_iso = pinfo["df_iso"], pinfo["dt_iso"]
        compare_active = pinfo["compare_active"]
        cmp_from, cmp_to, cmp_preset = pinfo["cmp_from"], pinfo["cmp_to"], pinfo["cmp_preset"]
        cmp_df_dt, cmp_dt_dt = pinfo["cmp_df_dt"], pinfo["cmp_dt_dt"]

        db_events = db.query(Event).order_by(Event.id.desc()).limit(25000).all()
        events = [{
            "time": row.time, "entity_type": row.entity_type, "entity_id": row.entity_id,
            "lead_id": row.lead_id, "title": row.title or "", "source_id": row.source_id or "",
            "entry_channel": row.entry_channel or classify_entry_channel(row.source_id or "", "", row.title or "", ""),
            "lead_tier": row.lead_tier or tier_from_status(row.status),
            "status": translate_status(row.status), "status_class": row.status_class,
            "client_id": row.client_id, "metrika_status": row.metrika_status, "metrika_class": row.metrika_class,
            "utm": {
                "utm_source": row.utm_source, "utm_medium": row.utm_medium,
                "utm_campaign": row.utm_campaign, "utm_content": row.utm_content, "utm_term": row.utm_term
            },
            "yclid": row.yclid, "amount": int(row.amount or 0)
        } for row in reversed(db_events)]

        deal_to_lead = {e["entity_id"]: e["lead_id"] for e in events if e["entity_type"] == "Сделка" and e.get("lead_id")}
        grouped_events = {}
        for i, event in enumerate(events):
            if event["entity_type"] == "Лид":
                group_key = f"lead:{event['entity_id']}"
                root_id = event["entity_id"]
            elif deal_to_lead.get(event["entity_id"]):
                lid = deal_to_lead[event["entity_id"]]
                group_key = f"lead:{lid}"
                root_id = lid
            else:
                group_key = f"deal:{event['entity_id']}"
                root_id = event["entity_id"]

            if group_key not in grouped_events:
                grouped_events[group_key] = {
                    "root_id": root_id,
                    "lead_id": event.get("lead_id") if event["entity_type"] == "Лид" else (root_id if group_key.startswith("lead:") else None),
                    "deal_id": event["entity_id"] if event["entity_type"] == "Сделка" else None,
                    "title": event.get("title") or "",
                    "source_label": SOURCE_NAMES.get(event.get("source_id") or "", event.get("source_id") or "Без источника"),
                    "entry_channel": event.get("entry_channel") or "Без источника",
                    "lead_tier": event.get("lead_tier") or "",
                    "client_id": event["client_id"], "status": event["status"], "status_class": event["status_class"],
                    "metrika_status": event["metrika_status"], "metrika_class": event["metrika_class"],
                    "time": event["time"], "utm": event.get("utm", {}), "yclid": event.get("yclid", ""),
                    "last_index": i, "last_type": event["entity_type"],
                    "amount": int(event.get("amount") or 0), "direct_campaign": "", "history": []
                }
            else:
                if event["entity_type"] == "Сделка":
                    grouped_events[group_key]["deal_id"] = event["entity_id"]

            _keep_deal_state = bool(grouped_events[group_key].get("deal_id")) and event["entity_type"] == "Лид"
            if not _keep_deal_state:
                grouped_events[group_key].update({
                    "status": event["status"], "status_class": event["status_class"],
                    "metrika_status": event["metrika_status"], "metrika_class": event["metrika_class"],
                    "time": event["time"], "last_index": i, "last_type": event["entity_type"]
                })
                if event.get("title"):
                    grouped_events[group_key]["title"] = event["title"]
            if event.get("source_id"):
                grouped_events[group_key]["source_label"] = SOURCE_NAMES.get(event["source_id"], event["source_id"])
            if event.get("entry_channel"):
                grouped_events[group_key]["entry_channel"] = event["entry_channel"]
            if event.get("lead_tier"):
                grouped_events[group_key]["lead_tier"] = event["lead_tier"]
            if event["client_id"] and event["client_id"] != "Нет":
                grouped_events[group_key]["client_id"] = event["client_id"]
            if event.get("utm") and any(event["utm"].values()):
                grouped_events[group_key]["utm"] = event["utm"]
            if event.get("yclid"):
                grouped_events[group_key]["yclid"] = event["yclid"]
            if event.get("amount"):
                grouped_events[group_key]["amount"] = int(event["amount"] or 0)
            if event["entity_type"] == "Лид" or (event["entity_type"] == "Сделка" and event.get("lead_id")):
                grouped_events[group_key]["lead_id"] = event.get("lead_id") or event["entity_id"]
            grouped_events[group_key]["history"].append(event)

        crm_meta = load_compressed_snapshot(db, "crm_meta", "global", "latest", as_json=True) or {}
        for _g in grouped_events.values():
            _is_q, _raw_t = is_lead_qualified_events(_g["history"], has_deal=bool(_g.get("deal_id")))
            _g["lead_tier_raw"] = _raw_t
            _g["lead_tier"] = _raw_t if _is_q else ""
            _g["time"] = _resolve_group_period_time(_g, crm_meta)
            if _is_q and _g.get("status") in ("В работе", "Целевой (1 ур.)", "Торгующий (2 ур.)", "Качественный (Сделка)"):
                _g["status_class"] = "success"
            elif not _g.get("deal_id") and _g.get("status") in ("Целевой (1 ур.)", "Торгующий (2 ур.)"):
                _g["status_class"] = "wait"

        all_entities_unfiltered = list(grouped_events.values())
        direct_campaigns = db.query(DirectCampaign).all()
        by_id, by_name_lower, by_norm = build_campaign_lookups(direct_campaigns)
        all_direct_stats = db.query(DirectStat).all()

        cur_agg = _aggregate_period_metrics(
            df_dt, dt_dt, df_iso, dt_iso,
            all_entities_unfiltered, direct_campaigns, all_direct_stats,
            by_id, by_name_lower, by_norm, show_archived, crm_meta,
        )
        entities = cur_agg["entities"]
        campaign_analytics = cur_agg["campaign_analytics"]
        sorted_campaigns = cur_agg["sorted_campaigns"]
        filtered_stats_rows = cur_agg["filtered_stats_rows"]
        no_ad = cur_agg["no_ad"]
        seo_summary = cur_agg["seo_summary"]
        entry_crm = cur_agg["entry_crm"]
        ep_map = cur_agg["ep_map"]
        entry_points_rows = cur_agg["entry_points_rows"]
        entry_points_total = cur_agg["entry_points_total"]
        direct_summary = cur_agg["direct_summary"]
        kpi = cur_agg["kpi"]
        lead_stats = cur_agg["lead_stats"]
        deal_stats = cur_agg["deal_stats"]
        sales_analytics = cur_agg["sales_analytics"]

        m_portal = re.match(r"(https?://[^/]+)", BITRIX_WEBHOOK)
        bitrix_portal = m_portal.group(1) if m_portal else ""

        if compare_active:
            cmp_agg = _aggregate_period_metrics(
                cmp_df_dt, cmp_dt_dt, cmp_from, cmp_to,
                all_entities_unfiltered, direct_campaigns, all_direct_stats,
                by_id, by_name_lower, by_norm, show_archived, crm_meta,
            )
            (
                metrika_entry_stats,
                (landing_pages_rows, landing_alerts),
                cmp_metrika_entry_stats,
                (cmp_landing_rows, _cmp_l_alerts),
            ) = await asyncio.gather(
                fetch_metrika_entry_stats(df_iso or "2025-01-01", dt_iso or "today"),
                fetch_metrika_landing_stats(df_iso or "2025-01-01", dt_iso or "today"),
                fetch_metrika_entry_stats(cmp_from, cmp_to),
                fetch_metrika_landing_stats(cmp_from, cmp_to),
            )
        else:
            cmp_agg = None
            cmp_metrika_entry_stats = []
            cmp_landing_rows = []
            metrika_entry_stats, (landing_pages_rows, landing_alerts) = await asyncio.gather(
                fetch_metrika_entry_stats(df_iso or "2025-01-01", dt_iso or "today"),
                fetch_metrika_landing_stats(df_iso or "2025-01-01", dt_iso or "today"),
            )

        m_by_k, m_tot, metrika_phone_info = _enrich_metrika_for_agg(cur_agg, metrika_entry_stats)

        won_amounts = [int(e.get("amount") or 0) for e in entities if e.get("status") == "Сделка успешна" and int(e.get("amount") or 0) > 0]
        acct_avg_check = round(sum(won_amounts) / len(won_amounts)) if won_amounts else 250000
        acct_cr = direct_summary["cr"] if direct_summary["leads"] > 0 else kpi["cr"]

        obs_days = 30
        if df_dt and dt_dt:
            obs_days = max((dt_dt.date() - df_dt.date()).days + 1, 1)
        elif df_dt:
            obs_days = max((datetime.now().date() - df_dt.date()).days + 1, 1)
        elif days == "all":
            dates_ds = [s.date for s in all_direct_stats if s.date]
            if dates_ds:
                try:
                    obs_days = max((datetime.strptime(max(dates_ds), "%Y-%m-%d") - datetime.strptime(min(dates_ds), "%Y-%m-%d")).days + 1, 1)
                except Exception:
                    obs_days = 90

        ml_bundle = None
        try:
            ml_bundle = get_ml_bundle(db)
        except Exception as _mle:
            logger.warning(f"ML bundle load/train skip: {_mle}")
        ml_status = get_ml_public_status(ml_bundle)
        db_storage = get_db_storage_stats(db)

        dir_eff_leads = direct_summary["leads"] if direct_summary["leads"] > 0 else round(direct_summary["direct_conversions"] * 0.65, 1)
        portfolio_forecast = build_forecast_horizons(
            "0",
            {
                "days_observed": obs_days,
                "cost": direct_summary["cost"],
                "impressions": direct_summary["impressions"],
                "clicks": direct_summary["clicks"],
                "cpc": direct_summary["cpc"],
                "ctr": direct_summary["ctr"],
                "bounce": 35.0,
                "direct_conv": direct_summary["direct_conversions"],
                "leads": direct_summary["leads"],
                "eff_leads": dir_eff_leads,
                "deals": direct_summary["deals"],
                "won_or_deals": direct_summary["deals"],
                "revenue": direct_summary["revenue"],
            },
            {"waste_share": 0.42, "cpc_improve": 0.25, "cvr_improve": 0.22, "ctr_improve": 0.15},
            acct_avg_check,
            acct_cr,
            ml_bundle=ml_bundle,
        )

        score_entities_with_ai(entities, ml_bundle)
        _ct_loc = locals()
        _ct_agg = _ct_loc.get('agg_a') if isinstance(_ct_loc.get('agg_a'), dict) else {}
        _ct_df = _ct_loc.get('p_a_from_dt') or _ct_loc.get('df_dt') or _ct_agg.get('df_dt')
        _ct_dt = _ct_loc.get('p_a_to_dt') or _ct_loc.get('dt_dt') or _ct_agg.get('dt_dt')
        _ct_mes = _ct_loc.get('metrika_entry_stats') if isinstance(_ct_loc.get('metrika_entry_stats'), list) else _ct_agg.get('metrika_entry_stats', [])
        calltracking_summary = aggregate_calltracking_period(db, _ct_df, _ct_dt, _ct_mes)
        roi_guard_state = get_roi_guard_state(db)
        period_scope_label = _format_period_scope_label(days, date_from, date_to)
        global_insights = build_global_analytics_insights(
            entities=entities,
            direct_summary=direct_summary,
            seo_summary=seo_summary,
            no_ad=no_ad,
            kpi=kpi,
            campaign_analytics=campaign_analytics,
            metrika_entry_stats=metrika_entry_stats,
            metrika_site_total=m_tot,
            entry_points_rows=entry_points_rows,
            ml_bundle=ml_bundle,
            direct_stats_rows=filtered_stats_rows,
            calltracking_summary=calltracking_summary,
            roi_guard=roi_guard_state,
            period_label=period_scope_label,
        )

        # Сравнение Период А vs Период Б по всем блокам + дельты KPI
        kpi_deltas = None
        cmp_data = None
        cmp_camp_by_id = {}
        cmp_metrika_by_key = {}
        cmp_ep_by_key = {}
        cmp_lp_by_path = {}
        cmp_mgr_by_name = {}
        cmp_daily_series = []
        period_compare_ai = None
        period_a_iso_from = df_iso or ""
        period_a_iso_to = dt_iso or ""
        period_a_days = obs_days
        period_b_days = 0

        if compare_active and cmp_agg:
            cmp_m_by_k, cmp_m_tot, _cmp_phone = _enrich_metrika_for_agg(cmp_agg, cmp_metrika_entry_stats)
            cmp_insights = build_global_analytics_insights(
                entities=cmp_agg["entities"],
                direct_summary=cmp_agg["direct_summary"],
                seo_summary=cmp_agg["seo_summary"],
                no_ad=cmp_agg["no_ad"],
                kpi=cmp_agg["kpi"],
                campaign_analytics=cmp_agg["campaign_analytics"],
                metrika_entry_stats=cmp_metrika_entry_stats,
                metrika_site_total=cmp_m_tot,
                entry_points_rows=cmp_agg["entry_points_rows"],
                ml_bundle=ml_bundle,
                direct_stats_rows=cmp_agg["filtered_stats_rows"],
            )
            ck = cmp_agg["kpi"]
            kpi_deltas = {
                "leads": _calc_cmp_delta(kpi["leads"], ck["leads"]),
                "deals": _calc_cmp_delta(kpi["deals"], ck["deals"]),
                "cr": _calc_cmp_delta(kpi["cr"], ck["cr"]),
                "cost": _calc_cmp_delta(kpi["cost"], ck["cost"], inv=True),
                "revenue": _calc_cmp_delta(kpi["revenue"], ck["revenue"]),
                "profit": _calc_cmp_delta(kpi["profit"], ck["profit"]),
                "romi": _calc_cmp_delta(kpi["romi"], ck["romi"]),
                "label": f"{cmp_df_dt.strftime('%d.%m.%Y')}–{cmp_dt_dt.strftime('%d.%m.%Y')}",
            }
            cmp_camp_by_id = cmp_agg["campaign_analytics"]
            cmp_metrika_by_key = cmp_m_by_k
            cmp_ep_by_key = {r["key"]: r for r in cmp_agg["entry_points_rows"]}
            cmp_lp_by_path = {r["path"]: r for r in cmp_landing_rows}
            cmp_mgr_by_name = {m["name"]: m for m in (cmp_agg["sales_analytics"].get("managers") or [])}
            period_b_days = max((cmp_dt_dt.date() - cmp_df_dt.date()).days + 1, 1)

            if df_iso and dt_iso:
                global_insights["daily_series"] = _fill_daily_series_calendar(global_insights.get("daily_series"), df_iso, dt_iso)
            cmp_daily_series = _fill_daily_series_calendar(cmp_insights.get("daily_series"), cmp_from, cmp_to)

            period_compare_ai = _build_period_compare_ai_summary(
                db, cur_agg, cmp_agg, global_insights, cmp_insights, m_tot, cmp_m_tot,
                df_iso, dt_iso, cmp_from, cmp_to, ml_status,
            )
            cmp_data = {
                "kpi": ck,
                "direct_summary": cmp_agg["direct_summary"],
                "seo_summary": cmp_agg["seo_summary"],
                "no_ad": cmp_agg["no_ad"],
                "channel_insights": cmp_insights.get("channel_insights") or {},
                "metrika_site_total": cmp_m_tot,
                "entry_points_total": cmp_agg["entry_points_total"],
                "sales_analytics": cmp_agg["sales_analytics"],
                "sorted_campaigns": cmp_agg["sorted_campaigns"],
            }
        elif df_dt:
            cur_end_dt = dt_dt or datetime.now()
            span_days_d = max((cur_end_dt.date() - df_dt.date()).days + 1, 1)
            prev_to_dt = (df_dt - timedelta(days=1)).replace(hour=23, minute=59, second=59, microsecond=0)
            prev_from_dt = (prev_to_dt - timedelta(days=span_days_d - 1)).replace(hour=0, minute=0, second=0, microsecond=0)
            p_df_iso = prev_from_dt.strftime("%Y-%m-%d")
            p_dt_iso = prev_to_dt.strftime("%Y-%m-%d")

            p_ents = [e for e in all_entities_unfiltered if prev_from_dt <= parse_dt_safe(e["time"]) <= prev_to_dt]
            p_leads = sum(1 for e in p_ents if e.get("lead_id"))
            p_deals_set = {str(e.get("deal_id")) for e in p_ents if e.get("deal_id") and int(e.get("amount") or 0) > 0}
            p_deals = len(p_deals_set)
            p_rev = 0
            seen_pd = set()
            for e in p_ents:
                did = str(e.get("deal_id") or "")
                if did and did not in seen_pd:
                    seen_pd.add(did)
                    if e.get("status") == "Сделка успешна" and int(e.get("amount") or 0) > 0:
                        p_rev += int(e.get("amount") or 0)
            p_cost = sum(int(s.cost or 0) for s in all_direct_stats if p_df_iso <= (s.date or "") <= p_dt_iso)
            p_profit = p_rev - p_cost
            p_cr = round(p_deals / p_leads * 100, 1) if p_leads > 0 else 0.0
            p_romi = round((p_rev - p_cost) / p_cost * 100, 1) if p_cost > 0 else 0.0
            kpi_deltas = {
                "leads": _calc_cmp_delta(kpi["leads"], p_leads, min_abs=0.5),
                "deals": _calc_cmp_delta(kpi["deals"], p_deals, min_abs=0.5),
                "cr": _calc_cmp_delta(kpi["cr"], p_cr, min_abs=0.5),
                "cost": _calc_cmp_delta(kpi["cost"], p_cost, inv=True, min_abs=0.5),
                "revenue": _calc_cmp_delta(kpi["revenue"], p_rev, min_abs=0.5),
                "profit": _calc_cmp_delta(kpi["profit"], p_profit, min_abs=0.5),
                "romi": _calc_cmp_delta(kpi["romi"], p_romi, min_abs=0.5),
                "label": f"{prev_from_dt.strftime('%d.%m')}–{prev_to_dt.strftime('%d.%m')}",
            }

        cross_v = verify_all_blocks_consistency({
            "kpi": kpi,
            "direct_summary": direct_summary,
            "seo_summary": seo_summary,
            "no_ad": no_ad,
            "campaign_analytics": sorted_campaigns,
            "entry_points_rows": entry_points_rows,
            "entry_points_total": entry_points_total,
            "lead_stats": lead_stats,
            "deal_stats": deal_stats,
            "sales_analytics": sales_analytics,
            "calltracking_summary": calltracking_summary,
            "global_insights": global_insights,
            "entities": entities,
        })

        return templates.TemplateResponse(
            request=request,
            name="index.html",
            context={
                "cross_v": cross_v,
                "ml_status": ml_status,
                "self_check": get_latest_self_check(db),
                "system_health": get_latest_system_health(db),
                "roi_guard": roi_guard_state,
                "period_scope_label": period_scope_label,
                "db_storage": db_storage,
                "portfolio_forecast": portfolio_forecast,
                "kpi_deltas": kpi_deltas,
                "global_insights": global_insights,
                "calltracking_summary": calltracking_summary,
                "landing_pages_rows": landing_pages_rows,
                "landing_alerts": landing_alerts,
                "sales_analytics": sales_analytics,
                "applied_counts": get_all_applied_counts(db),
                "acct_avg_check": acct_avg_check,
                "acct_cr": acct_cr,
                "entities": entities,
                "campaign_analytics": sorted_campaigns,
                "direct_summary": direct_summary,
                "seo_summary": seo_summary,
                "no_ad": no_ad,
                "entry_crm": entry_crm,
                "metrika_entry_stats": metrika_entry_stats,
                "metrika_site_total": m_tot,
                "metrika_phone_info": metrika_phone_info,
                "entry_points_rows": entry_points_rows,
                "entry_points_total": entry_points_total,
                "lead_labels": list(lead_stats.keys()),
                "lead_data": list(lead_stats.values()),
                "deal_labels": list(deal_stats.keys()),
                "deal_data": list(deal_stats.values()),
                "total_events": len(events),
                "kpi": kpi,
                "bitrix_portal": bitrix_portal,
                "days": days,
                "date_from": date_from,
                "date_to": date_to,
                "compare_active": compare_active,
                "cmp_from": cmp_from,
                "cmp_to": cmp_to,
                "cmp_preset": cmp_preset,
                "period_a_iso_from": period_a_iso_from,
                "period_a_iso_to": period_a_iso_to,
                "period_a_days": period_a_days,
                "period_b_days": period_b_days,
                "cmp_data": cmp_data,
                "cmp_camp_by_id": cmp_camp_by_id,
                "cmp_metrika_by_key": cmp_metrika_by_key,
                "cmp_ep_by_key": cmp_ep_by_key,
                "cmp_lp_by_path": cmp_lp_by_path,
                "cmp_mgr_by_name": cmp_mgr_by_name,
                "cmp_daily_series": cmp_daily_series,
                "period_compare_ai": period_compare_ai,
                "show_archived": show_archived,
                "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
                "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
            }
        )
    finally:
        db.close()

def _run_self_check_and_health_sync(trigger: str = "manual") -> dict:
    db = SessionLocal()
    try:
        res = run_system_self_check(db, True, 90, trigger)
        sh = run_full_system_scan(db, include_live_probes=False, triggered_by=f"{trigger}_self_check")
        if isinstance(res, dict):
            res = dict(res)
            res["system_health"] = sh
        return res
    finally:
        db.close()


@app.get("/api/self_check")
async def api_get_self_check(run: bool = False, user = Depends(verify_dashboard_access)):
    if run and isinstance(user, dict) and user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Нет права доступа (у вас режим просмотра)")
    if run:
        res = await asyncio.to_thread(_run_self_check_and_health_sync, "manual")
        return JSONResponse(res)
    db = SessionLocal()
    try:
        return JSONResponse(get_latest_self_check(db))
    finally:
        db.close()

@app.post("/api/self_check/run", dependencies=[Depends(require_admin)])
async def api_run_self_check():
    res = await asyncio.to_thread(_run_self_check_and_health_sync, "manual")
    return JSONResponse(res)

@app.get("/api/campaign/{cid}/audit", dependencies=[Depends(verify_dashboard_access)])
async def api_campaign_audit(cid: str, days: str = "30", date_from: str = "", date_to: str = "", compare_days: str = "", cmp_from: str = "", cmp_to: str = "", refresh: bool = False):
    db = SessionLocal()
    try:
        cmp_mode = (compare_days or "").strip().lower()
        df_s = (date_from or "").strip()
        dt_s = (date_to or "").strip()
        if cmp_mode in ("7", "30", "90", "365"):
            d_cnt = int(cmp_mode)
            dt_now = datetime.now()
            dt_s = dt_now.strftime("%Y-%m-%d")
            df_s = (dt_now - timedelta(days=max(d_cnt - 1, 1))).strftime("%Y-%m-%d")
        elif not df_s or not dt_s:
            d_cnt = int(days) if (days or "").isdigit() else 90
            d_cnt = min(max(d_cnt, 7), 365)
            dt_now = datetime.now()
            dt_s = dt_now.strftime("%Y-%m-%d")
            df_s = (dt_now - timedelta(days=max(d_cnt - 1, 1))).strftime("%Y-%m-%d")
            cmp_mode = str(d_cnt)
        elif cmp_from.strip() and cmp_to.strip():
            cmp_mode = "ab"
        else:
            cmp_mode = "custom"

        # Быстро считаем CRM и статы конкретно этой кампании за период
        dc = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(cid)).first()
        stats = db.query(DirectStat).filter(
            DirectStat.campaign_id == str(cid),
            DirectStat.date >= df_s,
            DirectStat.date <= dt_s,
        ).all()
        cost = sum(int(s.cost or 0) for s in stats)
        clicks = sum(int(s.clicks or 0) for s in stats)
        impr = sum(int(s.impressions or 0) for s in stats)
        dconv = sum(int(s.conversions or 0) for s in stats)

        all_camps = db.query(DirectCampaign).all()
        by_id, by_name_lower, by_norm = build_campaign_lookups(all_camps)
        df_dt = datetime.strptime(df_s, "%Y-%m-%d")
        dt_dt = datetime.strptime(dt_s, "%Y-%m-%d").replace(hour=23, minute=59, second=59)

        seen_leads, seen_t1, seen_t2, seen_deals = set(), set(), set(), set()
        won_rev = 0
        all_won = []
        for ev in db.query(Event).all():
            ev_dt = parse_dt_safe(ev.time)
            if ev_dt < df_dt or ev_dt > dt_dt:
                continue
            if ev.status == "Сделка успешна" and int(ev.amount or 0) > 0:
                all_won.append(int(ev.amount or 0))
            m_cid = match_direct_campaign({
                "utm_campaign": ev.utm_campaign, "utm_content": ev.utm_content
            }, by_id, by_name_lower, by_norm)
            if m_cid != str(cid):
                continue
            if ev.lead_id:
                _lid_k = str(ev.lead_id)
                seen_leads.add(_lid_k)
                _lt_evs = locals().setdefault("_camp_lead_evs", {}).setdefault(_lid_k, [])
                _lt_evs.append(ev)
            if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0:
                did = str(ev.entity_id)
                if did not in seen_deals:
                    seen_deals.add(did)
                    if translate_status(ev.status, is_deal=True) == "Сделка успешна":
                        won_rev += int(ev.amount or 0)

        for _lid_k, _lt_evs in locals().get("_camp_lead_evs", {}).items():
            _is_q_c, _q_t_c = is_lead_qualified_events(_lt_evs, has_deal=any(str(getattr(x, "entity_id", "")) in seen_deals or getattr(x, "lead_id", "") == _lid_k and getattr(x, "entity_type", "") == "Сделка" for x in _lt_evs))
            if _is_q_c:
                if _q_t_c == "1 ур. Целевой":
                    seen_t1.add(_lid_k)
                elif _q_t_c == "2 ур. Торгующий":
                    seen_t2.add(_lid_k)

        leads_cnt = len(seen_leads)
        deals_cnt = len(seen_deals)
        status = "bad" if (cost > 0 and leads_cnt == 0) else ("success" if won_rev > cost else "wait")
        crm_row = {
            "name": dc.name if dc else f"Кампания #{cid}",
            "cost": cost, "clicks": clicks, "impressions": impr, "direct_conversions": dconv,
            "leads": leads_cnt, "tier1": len(seen_t1), "tier2": len(seen_t2),
            "deals": deals_cnt, "revenue": won_rev, "status": status,
        }
        acct_avg = round(sum(all_won) / len(all_won)) if all_won else 250000
        res = await asyncio.to_thread(analyze_campaign_deep, db, str(cid), df_s, dt_s, crm_row, acct_avg, 15.0, refresh, cmp_mode, cmp_from.strip() if cmp_mode in ('ab', 'custom') else '', cmp_to.strip() if cmp_mode in ('ab', 'custom') else '')
        return JSONResponse(res)
    finally:
        db.close()

@app.post("/api/campaign/{cid}/apply", dependencies=[Depends(require_admin)])
async def api_campaign_apply(cid: str, request: Request):
    db = SessionLocal()
    try:
        body = await request.json()
        action = str(body.get("action") or "")
        payload = dict(body.get("payload") or {})
        if body.get("rec_key") and not payload.get("rec_key"):
            payload["rec_key"] = body.get("rec_key")
        if body.get("rec_title") and not payload.get("rec_title"):
            payload["rec_title"] = body.get("rec_title")
        res = await asyncio.to_thread(apply_direct_optimization, db, str(cid), action, payload)
        return JSONResponse(res)
    finally:
        db.close()


@app.get("/api/budgets/plan", dependencies=[Depends(verify_dashboard_access)])
async def api_budgets_plan(days: int = 30, target_weekly: int = 0, refresh: bool = False):
    db = SessionLocal()
    try:
        tw = target_weekly if target_weekly and target_weekly >= 1000 else None
        res = await asyncio.to_thread(analyze_account_budgets, db, days, tw, refresh)
        return JSONResponse(res)
    finally:
        db.close()


@app.post("/api/budgets/apply", dependencies=[Depends(require_admin)])
async def api_budgets_apply(request: Request):
    db = SessionLocal()
    try:
        body = await request.json()
        items = body.get("items") or []
        res = await asyncio.to_thread(apply_account_budgets, db, items)
        return JSONResponse(res)
    finally:
        db.close()


@app.get("/api/studio/history", dependencies=[Depends(verify_dashboard_access)])
async def api_studio_history():
    db = SessionLocal()
    try:
        return JSONResponse({"items": get_studio_history(db)})
    finally:
        db.close()


@app.post("/api/studio/scan", dependencies=[Depends(verify_dashboard_access)])
async def api_studio_scan(request: Request):
    db = SessionLocal()
    try:
        body = await request.json()
        url = str(body.get("url") or "").strip()
        target_cid = str(body.get("target_cid") or "").strip()
        res = await asyncio.to_thread(scan_landing_page, db, url, target_cid)
        return JSONResponse(res)
    finally:
        db.close()


@app.post("/api/studio/launch", dependencies=[Depends(require_admin)])
async def api_studio_launch(request: Request):
    db = SessionLocal()
    try:
        body = await request.json()
        res = await asyncio.to_thread(launch_new_campaign_from_studio, db, body)
        return JSONResponse(res)
    finally:
        db.close()


@app.post("/api/studio/apply_existing", dependencies=[Depends(require_admin)])
async def api_studio_apply_existing(request: Request):
    db = SessionLocal()
    try:
        body = await request.json()
        res = await asyncio.to_thread(apply_studio_plan_to_existing, db, body)
        return JSONResponse(res)
    finally:
        db.close()


@app.post("/api/crm/sync_meta", dependencies=[Depends(require_admin)])
async def api_crm_sync_meta():
    ok = await asyncio.to_thread(refresh_crm_meta_sync)
    return JSONResponse({"ok": bool(ok)})


@app.post("/api/campaign/{cid}/feedback", dependencies=[Depends(require_admin)])
async def api_campaign_feedback(cid: str, request: Request):
    body = await request.json()
    rec_tag = str(body.get("rec_tag") or "")[:60]
    rec_key = str(body.get("rec_key") or "")[:120]
    vote = 1 if int(body.get("vote") or 1) >= 0 else -1
    db = SessionLocal()
    try:
        db.add(AiFeedback(campaign_id=str(cid), rec_tag=rec_tag, rec_key=rec_key, vote=vote))
        db.commit()
        status = await asyncio.to_thread(train_local_ai, db)
        return JSONResponse({"ok": True, "ml_status": status})
    finally:
        db.close()

@app.post("/api/ai/train", dependencies=[Depends(require_admin)])
async def api_ai_train():
    db = SessionLocal()
    try:
        status = await asyncio.to_thread(train_local_ai, db)
        return JSONResponse({"ok": True, "ml_status": status})
    finally:
        db.close()

@app.post("/api/db/compress", dependencies=[Depends(require_admin)])
async def api_db_compress():
    db = SessionLocal()
    try:
        res = await asyncio.to_thread(compress_and_optimize_db, db, True)
        return JSONResponse({"ok": True, **res})
    finally:
        db.close()

def _refresh_webmaster_snapshot_sync(db):
    try:
        from app.site_auditor import _fetch_webmaster_intel
        wm = _fetch_webmaster_intel()
        if isinstance(wm, dict) and wm.get("ok"):
            save_compressed_snapshot(db, "webmaster_live", "global", "latest", wm)
            save_compressed_snapshot(db, "webmaster_intel", "global", "latest", wm)
            sa_snap = load_compressed_snapshot(db, "site_audit_full", "global", "latest", as_json=True)
            if isinstance(sa_snap, dict) and sa_snap.get("ok"):
                sa_snap["webmaster"] = {
                    "ok": wm.get("ok", False),
                    "error": wm.get("error", ""),
                    "host_id": wm.get("host_id", ""),
                    "sqi": wm.get("sqi", 0),
                    "searchable_pages": wm.get("searchable_pages", 0),
                    "excluded_pages": wm.get("excluded_pages", 0),
                    "problems_summary": wm.get("problems_summary") or {},
                    "diagnostics": wm.get("diagnostics") or [],
                }
                if isinstance(sa_snap.get("summary"), dict):
                    sa_snap["summary"]["webmaster_sqi"] = wm.get("sqi", 0)
                    sa_snap["summary"]["webmaster_indexed"] = wm.get("searchable_pages", 0)
                    sa_snap["summary"]["webmaster_excluded"] = wm.get("excluded_pages", 0)
                save_compressed_snapshot(db, "site_audit_full", "global", "latest", sa_snap)
        return wm
    except Exception as _wme:
        logger.warning(f"webmaster refresh err: {_wme}")
        return {"ok": False, "error": str(_wme)}


@app.get("/sync_direct", dependencies=[Depends(require_admin)])
async def sync_direct(days: str = "all"):
    await asyncio.to_thread(run_direct_sync_sync, days)
    await asyncio.to_thread(sync_bitrix_history_sync, days)
    def _post_manual_sync():
        _mdb = SessionLocal()
        try:
            try:
                refresh_crm_meta_sync(_mdb)
            except Exception:
                pass
            try:
                sync_mango_vpbx_calls(_mdb, days=14)
            except Exception:
                pass
            try:
                sync_bitrix_history_to_metrika_cdp(_mdb, days=30, update_events=True)
            except Exception:
                pass
            _refresh_webmaster_snapshot_sync(_mdb)
            try:
                from app.local_ai import invalidate_rich_cache, train_local_ai
                invalidate_rich_cache()
                train_local_ai(_mdb)
            except Exception:
                pass
            try:
                run_system_self_check(_mdb, auto_heal=True)
            except Exception:
                pass
            try:
                run_autonomous_brain_cycle(_mdb, trigger="manual", include_live=True)
            except Exception:
                pass
            compress_and_optimize_db(_mdb)
        finally:
            _mdb.close()
    await asyncio.to_thread(_post_manual_sync)
    return RedirectResponse(url=f"/?days={days}", status_code=303)

@app.get("/update_queries", dependencies=[Depends(require_admin)])
async def update_queries():
    db = SessionLocal()
    try:
        events_to_update = db.query(Event).filter(
            Event.client_id != "", Event.client_id != "Нет",
            (Event.utm_term == "") | (Event.utm_term.like("%xnj nen ytn%")) | (Event.utm_term == "---autotargeting")
        ).all()
        if events_to_update:
            checked_cache = load_compressed_snapshot(db, "metrika_query_checked_cids", "global", "latest") or {}
            if not isinstance(checked_cache, dict):
                checked_cache = {}
            now_ts = int(time.time())
            for event in events_to_update:
                camp_low = (event.utm_campaign or "").strip().lower()
                med_low = (event.utm_medium or "").strip().lower()
                is_paid = bool(camp_low.isdigit() or med_low in ("cpc", "ppc") or (camp_low and camp_low not in ("seo_organic", "organic", "direct", "test_live", "none", "-")))
                if not is_paid:
                    continue
                last_chk = float(checked_cache.get(str(event.client_id), 0) or 0)
                if now_ts - last_chk < 86400:
                    continue
                query = await fetch_search_query_from_metrika(event.client_id)
                if query:
                    event.utm_term = query
                else:
                    checked_cache[str(event.client_id)] = now_ts
            save_compressed_snapshot(db, "metrika_query_checked_cids", "global", "latest", checked_cache)
            db.commit()
        await asyncio.to_thread(_refresh_webmaster_snapshot_sync, db)
    finally:
        db.close()
    return RedirectResponse(url="/", status_code=303)

@app.get("/export_csv", dependencies=[Depends(verify_dashboard_access)])
async def export_csv():
    db = SessionLocal()
    try:
        db_events = db.query(Event).order_by(Event.id.asc()).all()
        output = io.StringIO()
        writer = csv.writer(output, delimiter=';')
        headers = ["Дата и время", "Тип", "ID в CRM", "Название", "Точка входа", "Уровень лида", "Статус", "Сумма", "ID Клиента", "YCLID", "Статус отправки", "Источник", "Канал", "Кампания", "Объявление", "Запрос"]
        writer.writerow(headers)
        for row in db_events:
            c_id = f'="{row.client_id}"' if row.client_id and row.client_id != "Нет" else ""
            y_id = f'="{row.yclid}"' if row.yclid else ""
            writer.writerow([row.time, row.entity_type, row.entity_id, row.title or "", row.entry_channel or "", row.lead_tier or "", translate_status(row.status), row.amount or 0, c_id, y_id, row.metrika_status, row.utm_source, row.utm_medium, row.utm_campaign, clean_utm_content(row.utm_content), row.utm_term])
        output.seek(0)
        return Response(content='\ufeff' + output.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=spv_analytics_report.csv"})
    finally:
        db.close()


@app.get("/export_xlsx", dependencies=[Depends(verify_dashboard_access)])
async def export_xlsx():
    from app.xlsx_export import build_ma_analytics_xlsx
    def _gen():
        db = SessionLocal()
        try:
            return build_ma_analytics_xlsx(db, translate_status, clean_utm_content)
        finally:
            db.close()
    xlsx_bytes = await asyncio.to_thread(_gen)
    return Response(
        content=xlsx_bytes,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": "attachment; filename=spv_analytics_report.xlsx"},
    )

@app.post("/api/mango/webhook")
async def mango_webhook_endpoint(request: Request):
    vpbx_key = (os.getenv("MANGO_VPBX_API_KEY") or "").strip()
    vpbx_salt = (os.getenv("MANGO_VPBX_API_SALT") or "").strip()
    form = dict(await request.form())
    json_str = str(form.get("json") or "")
    sign = str(form.get("sign") or "")
    if not json_str:
        raw = await request.body()
        json_str = raw.decode("utf-8", errors="ignore")
    if not verify_mango_signature(vpbx_key, vpbx_salt, json_str, sign):
        return JSONResponse({"ok": False, "error": "invalid_signature"}, status_code=403)
    try:
        payload = json.loads(json_str) if json_str else {}
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid_json"}, status_code=400)
    db = SessionLocal()
    try:
        return ingest_mango_webhook(db, payload)
    finally:
        db.close()

@app.get("/api/mango/ct-webhook")
async def mango_calltracking_get_webhook(request: Request):
    secret = (os.getenv("MANGO_CT_SECRET") or "").strip()
    if secret and str(request.query_params.get("secret") or "") != secret:
        return JSONResponse({"ok": False, "error": "forbidden"}, status_code=403)
    qp = dict(request.query_params)
    db = SessionLocal()
    try:
        return ingest_mango_webhook(db, qp)
    finally:
        db.close()


@app.post("/api/mango/sync-now", dependencies=[Depends(require_admin)])
async def api_mango_sync_now(days: int = 14):
    db = SessionLocal()
    try:
        from app.bitrix_crm_sync import sync_mango_90d_phone_index
        res_idx = await asyncio.to_thread(sync_mango_90d_phone_index, db, max(7, min(days, 90)))
        res_vpbx = await asyncio.to_thread(sync_mango_vpbx_calls, db, max(7, min(days, 30)))
        res_rec = await asyncio.to_thread(reconcile_mango_calls_cross_system, db, max(days, 30))
        return {"ok": True, "phone_index": res_idx, "vpbx": res_vpbx, "reconcile": res_rec}
    finally:
        db.close()


@app.get("/sync_mango")
async def sync_mango_route(request: Request, days: int = 14):
    if "require_admin" in globals():
        require_admin(request)
    db = SessionLocal()
    try:
        from app.bitrix_crm_sync import sync_mango_90d_phone_index
        sync_mango_90d_phone_index(db, days_back=max(7, min(days, 90)))
        return sync_mango_vpbx_calls(db, days=days)
    finally:
        db.close()


@app.post("/api/mango/transcribe", dependencies=[Depends(require_admin)])
async def api_mango_transcribe(limit: int = 20, min_talk_sec: int = 10):
    db = SessionLocal()
    try:
        from app.call_transcriber import transcribe_recent_mango_calls
        return await asyncio.to_thread(transcribe_recent_mango_calls, db, min(max(limit, 1), 100), min_talk_sec, 90)
    finally:
        db.close()


@app.post("/api/metrika/cdp-sync", dependencies=[Depends(require_admin)])
async def api_metrika_cdp_sync(days: int = 30):
    db = SessionLocal()
    try:
        res = await asyncio.to_thread(sync_bitrix_history_to_metrika_cdp, db, min(max(days, 1), 90), True)
        return JSONResponse(res)
    finally:
        db.close()


@app.get("/api/metrika/cdp-status", dependencies=[Depends(verify_dashboard_access)])
async def api_metrika_cdp_status():
    db = SessionLocal()
    try:
        snap = load_compressed_snapshot(db, "metrika_cdp_sync_status", "global", "last") or {}
        direct_pg = await asyncio.to_thread(inspect_direct_priority_goals)
        return JSONResponse({"ok": True, "cdp": snap, "direct": direct_pg})
    finally:
        db.close()


@app.post("/api/direct/priority-goals", dependencies=[Depends(require_admin)])
async def api_direct_priority_goals():
    res = await asyncio.to_thread(enable_direct_priority_goals, True)
    return JSONResponse(res)

@app.post("/api/site_touch")
async def collect_site_touch(request: Request):
    try:
        raw = await request.body()
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except Exception:
        return {"ok": False, "error": "invalid_json"}

    touch_type = str(data.get("touch_type") or "").strip()[:40]
    if touch_type not in ("email_copy", "email_click", "phone_click", "callback_open", "form_submit"):
        return {"ok": False, "error": "unknown_type"}

    cid = str(data.get("client_id") or "").strip()[:100]
    utm_src = str(data.get("utm_source") or "").strip()[:250]
    utm_med = str(data.get("utm_medium") or "").strip()[:250]
    utm_camp = str(data.get("utm_campaign") or "").strip()[:250]
    utm_cont = str(data.get("utm_content") or "").strip()[:990]
    utm_term = str(data.get("utm_term") or "").strip()[:250]
    yclid = str(data.get("yclid") or "").strip()[:140]
    channel = str(data.get("channel") or "").strip()[:40]
    page_url = str(data.get("page_url") or "").strip()[:990]
    referrer = str(data.get("referrer") or "").strip()[:490]

    db = SessionLocal()
    try:
        if cid:
            dup = db.query(SiteTouch).filter(
                SiteTouch.client_id == cid,
                SiteTouch.touch_type == touch_type,
                SiteTouch.created_at >= datetime.utcnow() - timedelta(seconds=60),
            ).first()
            if dup:
                return {"ok": True, "dedup": True}
        db.add(SiteTouch(
            touch_type=touch_type, channel=channel, client_id=cid, yclid=yclid,
            utm_source=utm_src, utm_medium=utm_med, utm_campaign=utm_camp,
            utm_content=utm_cont, utm_term=utm_term, page_url=page_url, referrer=referrer
        ))
        db.commit()
    finally:
        db.close()
    return {"ok": True}

@app.post("/webhook")
@app.post("/webhook/{secret}")
async def handle_webhook(request: Request, secret: str = ""):
    content_type = request.headers.get('content-type', '')
    payload = await request.json() if 'application/json' in content_type else dict(await request.form())
    event_type = payload.get("event")
    entity_id = (payload.get("data[FIELDS][ID]")
                 or (payload.get("data") or {}).get("FIELDS", {}).get("ID"))
    if event_type and entity_id:
        db = SessionLocal()
        try:
            dup_q = db.query(WebhookQueue).filter(
                WebhookQueue.event_type == event_type,
                WebhookQueue.entity_id == str(entity_id),
                WebhookQueue.status == "pending",
            ).first()
            if not dup_q:
                db.add(WebhookQueue(
                    event_type=event_type,
                    entity_id=str(entity_id),
                    payload=json.dumps(payload, ensure_ascii=False, default=str)
                ))
                db.commit()
        finally:
            db.close()
        logger.info(f"Webhook queued: {event_type} {entity_id}")
    return {"status": "ok"}

async def process_bitrix_event(event_type: str, entity_id: str):
    parent_lead_id = None
    db = SessionLocal()
    try:
        async with httpx.AsyncClient() as client:
            if event_type in ["ONCRMLEADUPDATE", "ONCRMLEADADD"]:
                await asyncio.sleep(1)
                url = f"{BITRIX_WEBHOOK}crm.lead.get.json"
                response = await client.get(url, params={"id": entity_id}, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
                if response.status_code != 200:
                    logger.error(f"Битрикс {response.status_code} {url}: {response.text[:300]}")
                    response.raise_for_status()
                if "result" in response.json():
                    lead = response.json()["result"]
                    raw_title = (lead.get("TITLE") or "").strip()
                    if _is_test_title(raw_title):
                        return
                    current_status = (lead.get("STATUS_ID") or "").split(":")[-1]
                    client_id = lead.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else ""
                    utm_data = {
                        "utm_source": (lead.get("UTM_SOURCE") or "")[:250],
                        "utm_medium": (lead.get("UTM_MEDIUM") or "")[:250],
                        "utm_campaign": (lead.get("UTM_CAMPAIGN") or "")[:250],
                        "utm_content": clean_utm_content(lead.get("UTM_CONTENT") or "")[:990],
                        "utm_term": (lead.get("UTM_TERM") or "")[:250]
                    }
                    yclid = (lead.get(YCLID_FIELD) if YCLID_FIELD else "") or ""
                    src = (lead.get("SOURCE_ID") or "")[:90]
                    entry_ch = classify_entry_channel(src, lead.get("SOURCE_DESCRIPTION") or "", raw_title, lead.get("COMMENTS") or "")
                    status_ru = translate_status(current_status)
                    try:
                        from app.bitrix_enricher import enrich_single_lead
                        from app.local_ai import invalidate_rich_cache
                        _prof = await asyncio.to_thread(enrich_single_lead, db, str(entity_id), lead, True)
                        invalidate_rich_cache()
                        from app.bitrix_crm_sync import sync_single_lead_to_bitrix
                        await asyncio.to_thread(sync_single_lead_to_bitrix, db, str(entity_id), lead, _prof)
                    except Exception:
                        pass

                    attr_method = "utm" if utm_data["utm_campaign"] else ("seo" if is_seo_utm(utm_data) else "")
                    if (not utm_data["utm_campaign"] or not client_id or not yclid) and src.upper() in ("EMAIL", "CALL", "WEB"):
                        pull_wp_site_touches_sync(db)
                        mt = match_site_touch_for_lead(db, entity_id, src, lead.get("DATE_CREATE") or "", lead.get("TITLE") or "", lead.get("COMMENTS") or "")
                        if mt:
                            if not attr_method:
                                attr_method = "touch_match"
                            b24_upd = {}
                            if not utm_data["utm_source"] and mt["utm_source"]:
                                utm_data["utm_source"] = mt["utm_source"][:250]
                                b24_upd["UTM_SOURCE"] = utm_data["utm_source"]
                            if not utm_data["utm_medium"] and mt["utm_medium"]:
                                utm_data["utm_medium"] = mt["utm_medium"][:250]
                                b24_upd["UTM_MEDIUM"] = utm_data["utm_medium"]
                            if not utm_data["utm_campaign"] and mt["utm_campaign"]:
                                utm_data["utm_campaign"] = mt["utm_campaign"][:250]
                                b24_upd["UTM_CAMPAIGN"] = utm_data["utm_campaign"]
                            if not utm_data["utm_content"] and mt["utm_content"]:
                                utm_data["utm_content"] = mt["utm_content"][:990]
                                b24_upd["UTM_CONTENT"] = utm_data["utm_content"]
                            if (not utm_data["utm_term"] or utm_data["utm_term"] == "---autotargeting") and mt["utm_term"]:
                                utm_data["utm_term"] = mt["utm_term"][:250]
                                b24_upd["UTM_TERM"] = utm_data["utm_term"]
                            if not client_id and mt["client_id"]:
                                client_id = mt["client_id"]
                                if CLIENT_ID_FIELD:
                                    b24_upd[CLIENT_ID_FIELD] = client_id
                            if not yclid and mt["yclid"]:
                                yclid = mt["yclid"]
                                if YCLID_FIELD:
                                    b24_upd[YCLID_FIELD] = yclid
                            if b24_upd:
                                try:
                                    await client.post(
                                        f"{BITRIX_WEBHOOK}crm.lead.update.json",
                                        json={"id": entity_id, "fields": b24_upd},
                                        timeout=10
                                    )
                                except Exception as ex_u:
                                    logger.warning(f"Не удалось дозаполнить UTM в Б24 #{entity_id}: {ex_u}")

                    prev_events = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == entity_id).order_by(Event.id.asc()).all()
                    if current_status != "NEW" and not any((ev.lead_tier or tier_from_status(ev.status)) for ev in prev_events):
                        await recover_single_lead_tiers_async(db, client, entity_id, lead_ctx={
                            "title": raw_title, "source_id": src, "entry_channel": entry_ch,
                            "client_id": client_id, "yclid": yclid, "attr_method": attr_method, "utm": utm_data,
                        })
                        prev_events = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == entity_id).order_by(Event.id.asc()).all()
                    _last = prev_events[-1] if prev_events else None
                    _needs_cdp_backfill = bool(_last and "не отправлен" in (_last.metrika_status or "").lower())
                    if _last and _last.status == status_ru and (_last.metrika_class or "") != "bad" and not _needs_cdp_backfill:
                        return

                    # Всегда подтягиваем Контакт (телефон/email) и пушим лид в Metrika CDP (даже без ClientID)
                    contact_info = {}
                    _lct = str(lead.get("CONTACT_ID") or "").strip()
                    if _lct and _lct != "0":
                        try:
                            _cr = await client.get(f"{BITRIX_WEBHOOK}crm.contact.get.json", params={"id": _lct}, timeout=10)
                            if _cr.status_code == 200:
                                contact_info = (_cr.json() or {}).get("result") or {}
                        except Exception:
                            pass
                    cdp_res = await asyncio.to_thread(
                        push_single_entity_to_cdp,
                        lead, "lead", None, contact_info, client_id or "", yclid or "", None, None
                    )

                    # Новое правило: Качественный лид = (1 или 2 уровень) И переведён в «В работе» (IN_PROCESS / CONVERTED)
                    sent_good = _has_sent_good_goal(prev_events)
                    lead_tier = tier_from_status(current_status)
                    if not lead_tier:
                        for ev in reversed(prev_events):
                            t_p = ev.lead_tier or tier_from_status(ev.status)
                            if t_p:
                                lead_tier = t_p
                                break
                    has_tier = lead_tier in ("1 ур. Целевой", "2 ур. Торгующий")
                    has_in_work_before = any(_is_work_stage(ev.status) for ev in prev_events)

                    if not client_id:
                        is_q_nc = has_tier and (has_in_work_before or current_status in (IN_PROCESS_STATUS, GOOD_STATUS))
                        status_class = "success" if is_q_nc else ("bad" if current_status == BAD_STATUS else "wait")
                        _yc_goal = None
                        if yclid and len(re.sub(r"\D+", "", str(yclid))) >= 6:
                            if is_q_nc or (current_status == GOOD_STATUS and has_tier):
                                _yc_goal = METRIKA_GOOD_GOAL_ID
                            elif current_status == IN_PROCESS_STATUS:
                                _yc_goal = METRIKA_INPROGRESS_GOAL_ID
                            elif current_status == BAD_STATUS:
                                _yc_goal = METRIKA_BAD_GOAL_ID
                            elif current_status == "NEW":
                                _yc_goal = METRIKA_NEW_GOAL_ID
                            elif current_status == "PROCESSED":
                                _yc_goal = METRIKA_PROCESSED_GOAL_ID
                        if _yc_goal:
                            metrika_status, metrika_class = await send_to_metrika("", entity_id, _yc_goal, "lead", yclid=yclid)
                        elif cdp_res.get("ok"):
                            metrika_status = f"CDP ({cdp_res.get('via') or 'CRM'})"
                            metrika_class = "success"
                        else:
                            metrika_status, metrika_class = "Не отправлен", "wait" 
                    elif current_status in (TARGET_STATUS, TRADER_STATUS):
                        if has_in_work_before:
                            status_class = "success"
                            if sent_good:
                                metrika_status, metrika_class = "Успешно (Качественный лид)", "success"
                            else:
                                metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_GOOD_GOAL_ID, "lead")
                                if metrika_class == "success":
                                    metrika_status = "Успешно (Качественный лид)"
                        else:
                            status_class = "wait"
                            metrika_status, metrika_class = "Ожидает перевода «В работе»", "wait"
                    elif current_status == IN_PROCESS_STATUS:
                        metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_INPROGRESS_GOAL_ID, "lead")
                        if has_tier:
                            status_class = "success"
                            if sent_good:
                                metrika_status, metrika_class = "Успешно (Качественный лид)", "success"
                            else:
                                mg_st, mg_cls = await send_to_metrika(client_id, entity_id, METRIKA_GOOD_GOAL_ID, "lead")
                                if mg_cls == "success":
                                    metrika_status, metrika_class = "Успешно (Качественный лид)", "success"
                                else:
                                    metrika_status, metrika_class = mg_st, mg_cls
                        else:
                            status_class = "wait"
                    elif current_status == GOOD_STATUS:
                        if has_tier:
                            status_class = "success"
                            if sent_good:
                                metrika_status, metrika_class = "Успешно (Качественный лид)", "success"
                            else:
                                metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_GOOD_GOAL_ID, "lead")
                                if metrika_class == "success":
                                    metrika_status = "Успешно (Качественный лид)"
                        else:
                            status_class = "wait"
                            metrika_status, metrika_class = "Без 1/2 уровня", "wait"
                    elif current_status == BAD_STATUS:
                        status_class = "bad"
                        metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_BAD_GOAL_ID, "lead")
                    elif current_status == "NEW":
                        status_class = "wait"
                        metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_NEW_GOAL_ID, "lead")
                    elif current_status == "PROCESSED":
                        status_class = "wait"
                        metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, METRIKA_PROCESSED_GOAL_ID, "lead")
                    else:
                        metrika_status, metrika_class, status_class = "В процессе", "wait", "wait"

                    last = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == entity_id, Event.status == status_ru).first()
                    if last:
                        if not last.lead_id or last.lead_id in ("0", ""):
                            last.lead_id = entity_id
                        if utm_data["utm_campaign"] and not last.utm_campaign:
                            last.utm_source = utm_data["utm_source"]
                            last.utm_medium = utm_data["utm_medium"]
                            last.utm_campaign = utm_data["utm_campaign"]
                            last.utm_content = utm_data["utm_content"]
                            last.utm_term = utm_data["utm_term"]
                        last.metrika_status = metrika_status
                        last.metrika_class = metrika_class
                        last.title = raw_title[:490]
                        last.source_id = src
                        last.entry_channel = entry_ch[:115]
                        if attr_method:
                            last.attr_method = attr_method
                        if client_id and (not last.client_id or last.client_id == "Нет"):
                            last.client_id = client_id
                        if utm_data["utm_campaign"] and not last.utm_campaign:
                            last.utm_source = utm_data["utm_source"]
                            last.utm_medium = utm_data["utm_medium"]
                            last.utm_campaign = utm_data["utm_campaign"]
                            last.utm_content = utm_data["utm_content"]
                            last.utm_term = utm_data["utm_term"]
                        if lead_tier:
                            last.lead_tier = lead_tier
                        _lead_ev_time = bitrix_date_to_ru(lead.get("DATE_CREATE")) if lead.get("DATE_CREATE") else ((prev_events[0].time if prev_events else "") or datetime.now().strftime("%d.%m.%Y %H:%M:%S"))
                        last.time = _lead_ev_time
                        db.commit()
                    else:
                        _lead_ev_time = bitrix_date_to_ru(lead.get("DATE_CREATE")) if lead.get("DATE_CREATE") else ((prev_events[0].time if prev_events else "") or datetime.now().strftime("%d.%m.%Y %H:%M:%S"))
                        try:
                            db.add(Event(
                                time=_lead_ev_time,
                                entity_type="Лид", entity_id=entity_id, lead_id=entity_id,
                                title=raw_title[:490], source_id=src,
                                entry_channel=entry_ch[:115], lead_tier=lead_tier,
                                status=status_ru, status_class=status_class,
                                client_id=client_id if client_id else "Нет",
                                metrika_status=metrika_status, metrika_class=metrika_class,
                                yclid=yclid, attr_method=attr_method, **utm_data
                            ))
                            db.commit()
                        except IntegrityError:
                            db.rollback()
            elif event_type in ["ONCRMDEALADD", "ONCRMDEALUPDATE"]:
                await asyncio.sleep(1)
                url = f"{BITRIX_WEBHOOK}crm.deal.get.json"
                response = await client.get(url, params={"id": entity_id}, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
                if response.status_code != 200:
                    logger.error(f"Битрикс {response.status_code} {url}: {response.text[:300]}")
                    response.raise_for_status()
                if "result" in response.json():
                    deal = response.json()["result"]
                    raw_title = (deal.get("TITLE") or "").strip()
                    if _is_test_title(raw_title):
                        return
                    deal_amount = int(round(float(deal.get("OPPORTUNITY") or 0)))
                    current_stage = deal.get("STAGE_ID")
                    parent_lead_id = (await _resolve_deal_parent_lead_async(client, deal)) or None
                    lead_info = {}
                    if parent_lead_id:
                        lead_resp = await client.get(f"{BITRIX_WEBHOOK}crm.lead.get.json", params={"id": parent_lead_id}, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
                        if lead_resp.status_code == 200:
                            lead_info = lead_resp.json().get("result") or {}
                        await _auto_heal_b24_deal_links_async(client, deal, parent_lead_id, lead_info)
                    client_id = (deal.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else "") or (lead_info.get(CLIENT_ID_FIELD) if CLIENT_ID_FIELD else "")
                    utm_data = {
                        "utm_source": (deal.get("UTM_SOURCE") or lead_info.get("UTM_SOURCE") or "")[:250],
                        "utm_medium": (deal.get("UTM_MEDIUM") or lead_info.get("UTM_MEDIUM") or "")[:250],
                        "utm_campaign": (deal.get("UTM_CAMPAIGN") or lead_info.get("UTM_CAMPAIGN") or "")[:250],
                        "utm_content": clean_utm_content(deal.get("UTM_CONTENT") or lead_info.get("UTM_CONTENT") or "")[:990],
                        "utm_term": (deal.get("UTM_TERM") or lead_info.get("UTM_TERM") or "")[:250]
                    }
                    yclid = (deal.get(YCLID_FIELD) if YCLID_FIELD else "") or (lead_info.get(YCLID_FIELD) if YCLID_FIELD else "") or ""
                    if parent_lead_id and (not client_id or not yclid or not utm_data["utm_campaign"]):
                        _pl_ev = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == str(parent_lead_id)).order_by(Event.id.desc()).first()
                        if _pl_ev:
                            if not client_id and _pl_ev.client_id and _pl_ev.client_id != "Нет":
                                client_id = _pl_ev.client_id
                            if not yclid and _pl_ev.yclid:
                                yclid = _pl_ev.yclid
                            if not utm_data["utm_campaign"] and _pl_ev.utm_campaign:
                                utm_data["utm_source"] = _pl_ev.utm_source or utm_data["utm_source"]
                                utm_data["utm_medium"] = _pl_ev.utm_medium or utm_data["utm_medium"]
                                utm_data["utm_campaign"] = _pl_ev.utm_campaign or utm_data["utm_campaign"]
                                utm_data["utm_content"] = _pl_ev.utm_content or utm_data["utm_content"]
                                utm_data["utm_term"] = _pl_ev.utm_term or utm_data["utm_term"]
                    src = (deal.get("SOURCE_ID") or lead_info.get("SOURCE_ID") or "")[:90]
                    entry_ch = classify_entry_channel(
                        src,
                        deal.get("SOURCE_DESCRIPTION") or lead_info.get("SOURCE_DESCRIPTION") or "",
                        raw_title or lead_info.get("TITLE") or "",
                        deal.get("COMMENTS") or lead_info.get("COMMENTS") or ""
                    )
                    stage_code = current_stage.split(':')[-1] if current_stage else None
                    status_ru = translate_status(current_stage, is_deal=True)
                    if parent_lead_id:
                        db.query(Event).filter(Event.entity_type == "Сделка", Event.entity_id == entity_id, (Event.lead_id == None) | (Event.lead_id == "") | (Event.lead_id == "0")).update({"lead_id": parent_lead_id}, synchronize_session=False)
                        db.commit()
                    _last = db.query(Event).filter(Event.entity_type == "Сделка", Event.entity_id == entity_id).order_by(Event.id.desc()).first()
                    _d_needs_cdp = bool(_last and ("не отправлен" in (_last.metrika_status or "").lower() or (_last.metrika_status or "") == "Импорт (CRM)"))
                    if _last and _last.status == status_ru and int(_last.amount or 0) == deal_amount and (_last.metrika_class or "") != "bad" and not _d_needs_cdp:
                        if utm_data["utm_campaign"] and not _last.utm_campaign:
                            _last.utm_source = utm_data["utm_source"]
                            _last.utm_medium = utm_data["utm_medium"]
                            _last.utm_campaign = utm_data["utm_campaign"]
                            _last.utm_content = utm_data["utm_content"]
                            _last.utm_term = utm_data["utm_term"]
                            db.commit()
                        return
                    deal_contact_info = {}
                    _dct = str(deal.get("CONTACT_ID") or lead_info.get("CONTACT_ID") or "").strip()
                    if _dct and _dct != "0":
                        try:
                            _cr = await client.get(f"{BITRIX_WEBHOOK}crm.contact.get.json", params={"id": _dct}, timeout=10)
                            if _cr.status_code == 200:
                                deal_contact_info = (_cr.json() or {}).get("result") or {}
                        except Exception:
                            pass
                    cdp_deal_res = await asyncio.to_thread(
                        push_single_entity_to_cdp,
                        deal, "deal", lead_info, deal_contact_info, client_id or "", yclid or "", None, None
                    )
                    target_goal = DEAL_STAGE_MAPPING.get(stage_code)
                    status_class = "success" if stage_code == "WON" else ("bad" if stage_code in ("LOSE", "APOLOGY") else "wait")
                    if not client_id:
                        if yclid and len(re.sub(r"\D+", "", str(yclid))) >= 6 and target_goal:
                            metrika_status, metrika_class = await send_to_metrika("", entity_id, target_goal, "deal", yclid=yclid)
                        elif cdp_deal_res.get("ok"):
                            metrika_status = f"CDP ({cdp_deal_res.get('via') or 'CRM'})"
                            metrika_class = "success"
                        else:
                            metrika_status, metrika_class = "Не отправлен (нет ID)", "wait"
                    elif target_goal:
                        metrika_status, metrika_class = await send_to_metrika(client_id, entity_id, target_goal, "deal", yclid=yclid)
                    else:
                        metrika_status, metrika_class = "Нет цели", "wait"
                    _deal_ev_iso = (deal.get("CLOSEDATE") or deal.get("DATE_MODIFY") or deal.get("DATE_CREATE")) if stage_code == "WON" else (deal.get("DATE_CREATE") or deal.get("DATE_MODIFY"))
                    _deal_ev_time = bitrix_date_to_ru(_deal_ev_iso) if _deal_ev_iso else datetime.now().strftime("%d.%m.%Y %H:%M:%S")
                    last = db.query(Event).filter(Event.entity_type == "Сделка", Event.entity_id == entity_id, Event.status == status_ru).first()
                    if last:
                        last.metrika_status = metrika_status
                        last.metrika_class = metrika_class
                        last.amount = deal_amount
                        last.title = raw_title[:490]
                        last.source_id = src
                        last.entry_channel = entry_ch[:115]
                        last.time = _deal_ev_time
                        db.commit()
                    else:
                        try:
                            db.add(Event(
                                time=_deal_ev_time,
                                entity_type="Сделка", entity_id=entity_id, lead_id=parent_lead_id,
                                title=raw_title[:490], source_id=src, entry_channel=entry_ch[:115],
                                status=status_ru, status_class=status_class, amount=deal_amount,
                                client_id=client_id if client_id else "Нет",
                                metrika_status=metrika_status, metrika_class=metrika_class,
                                yclid=yclid, **utm_data
                            ))
                            db.commit()
                        except IntegrityError:
                            db.rollback()
            elif event_type in ["ONCRMACTIVITYADD", "ONCRMACTIVITYUPDATE"]:
                act_resp = await client.get(f"{BITRIX_WEBHOOK}crm.activity.get.json", params={"id": entity_id}, timeout=12)
                if act_resp.status_code == 200:
                    act = (act_resp.json() or {}).get("result") or {}
                    owner_type = str(act.get("OWNER_TYPE_ID") or "")
                    owner_id = str(act.get("OWNER_ID") or "").strip()
                    if owner_type == "1" and owner_id:
                        from app.bitrix_enricher import enrich_single_lead
                        from app.local_ai import invalidate_rich_cache
                        from app.bitrix_crm_sync import sync_single_lead_to_bitrix, sync_mango_90d_phone_index
                        if str(act.get("PROVIDER_ID") or "") == "VOXIMPLANT_CALL" or str(act.get("TYPE_ID") or "") == "2":
                            await asyncio.to_thread(sync_mango_90d_phone_index, db, 2)
                        _prof = await asyncio.to_thread(enrich_single_lead, db, owner_id, None, True)
                        invalidate_rich_cache()
                        await asyncio.to_thread(sync_single_lead_to_bitrix, db, owner_id, None, _prof)
                        if str(act.get("PROVIDER_ID") or "") == "VOXIMPLANT_CALL" or str(act.get("TYPE_ID") or "") == "2":
                            await asyncio.to_thread(upload_attributed_calls_to_metrika, db, 7)
                        try:
                            _lr = await client.get(f"{BITRIX_WEBHOOK}crm.lead.get.json", params={"id": owner_id}, timeout=10)
                            if _lr.status_code == 200 and _lr.json().get("result"):
                                await asyncio.to_thread(push_single_entity_to_cdp, _lr.json()["result"], "lead")
                        except Exception:
                            pass
    finally:
        db.close()

@app.post("/retry_metrika/{entity_type}/{entity_id}", dependencies=[Depends(require_admin)])
async def retry_metrika(entity_type: str, entity_id: str):
    ev_type = "ONCRMDEALUPDATE" if entity_type == "deal" else "ONCRMLEADUPDATE"
    db = SessionLocal()
    try:
        db.add(WebhookQueue(event_type=ev_type, entity_id=str(entity_id), payload="{}"))
        db.commit()
    finally:
        db.close()
    return {"status": "queued"}

@app.middleware("http")
async def _guard(request: Request, call_next):
    if request.url.path.startswith("/webhook"):
        path_secret = request.url.path[len("/webhook"):].strip("/")
        expected = os.getenv("WEBHOOK_SECRET", "")
        got = request.headers.get("X-Webhook-Secret", "") or path_secret
        if not expected or not secrets.compare_digest(got, expected):
            return Response(status_code=403)
    if request.url.path.startswith("/test"):
        return Response(status_code=404)
    return await call_next(request)

async def queue_worker():
    while True:
        db = SessionLocal()
        try:
            tasks = db.query(WebhookQueue).filter(
                WebhookQueue.status == "pending",
                WebhookQueue.attempts < 5
            ).order_by(WebhookQueue.id).limit(20).all()
            for t in tasks:
                t.status = "processing"
                t.attempts += 1
                db.commit()
                try:
                    await process_bitrix_event(t.event_type, t.entity_id)
                    t.status = "done"
                except Exception as e:
                    t.last_error = str(e)[:500]
                    t.status = "pending" if t.attempts < 5 else "failed"
                    logger.error(f"Queue error {t.id}: {e}")
                db.commit()
        except Exception as e:
            logger.error(f"queue_worker: {e}")
        finally:
            db.close()
        await asyncio.sleep(5)

async def reset_stuck():
    db = SessionLocal()
    try:
        stuck = db.query(WebhookQueue).filter(WebhookQueue.status == "processing").all()
        for t in stuck:
            t.status = "pending"
        db.commit()
    finally:
        db.close()

def _pull_touches_only_sync():
    db = SessionLocal()
    try:
        return pull_wp_site_touches_sync(db)
    finally:
        db.close()

async def reconcile():
    await asyncio.sleep(5)
    while True:
        db = SessionLocal()
        try:
            await asyncio.to_thread(_pull_touches_only_sync)
            cutoff_msk = (datetime.utcnow() + timedelta(hours=3) - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S+03:00")
            async with httpx.AsyncClient() as client:
                for method, event_type, entity_label, select_fields in [
                    ("crm.lead.list", "ONCRMLEADUPDATE", "Лид", ["ID", "STATUS_ID", "TITLE"]),
                    ("crm.deal.list", "ONCRMDEALUPDATE", "Сделка", ["ID", "STAGE_ID", "OPPORTUNITY", "TITLE", "LEAD_ID"]),
                ]:
                    url = f"{BITRIX_WEBHOOK}{method}.json"
                    start = 0
                    while start < 500:
                        params = {
                            "filter[>DATE_MODIFY]": cutoff_msk,
                            "order[DATE_MODIFY]": "DESC",
                            "select[]": select_fields,
                            "start": start,
                        }
                        try:
                            r = await client.get(url, params=params, timeout=15)
                        except Exception:
                            break
                        if r.status_code != 200:
                            break
                        data = r.json()
                        items = data.get("result") or []
                        for item in items:
                            eid = str(item.get("ID") or "")
                            if not eid:
                                continue
                            raw_title = (item.get("TITLE") or "")
                            if _is_test_title(raw_title):
                                continue
                            _item_amt = 0
                            if entity_label == "Сделка":
                                try:
                                    _item_amt = int(round(float(item.get("OPPORTUNITY") or 0)))
                                except Exception:
                                    _item_amt = 0
                                status_ru = translate_status(item.get("STAGE_ID"), is_deal=True)
                            else:
                                status_ru = translate_status(item.get("STATUS_ID"))

                            ev = db.query(Event).filter(
                                Event.entity_type == entity_label,
                                Event.entity_id == eid,
                                Event.status == status_ru,
                            ).first()
                            _item_lid = str(item.get("LEAD_ID") or "").strip()
                            _missing_link = (entity_label == "Сделка" and _item_lid and _item_lid != "0" and ev and not ev.lead_id)
                            _amt_changed = (entity_label == "Сделка" and ev is not None and int(ev.amount or 0) != _item_amt)
                            if ev and (ev.metrika_class or "") != "bad" and not _missing_link and not _amt_changed:
                                continue

                            q_exists = db.query(WebhookQueue).filter(
                                WebhookQueue.event_type == event_type,
                                WebhookQueue.entity_id == eid,
                                WebhookQueue.status.in_(["pending", "processing"]),
                            ).first()
                            if not q_exists:
                                db.add(WebhookQueue(event_type=event_type, entity_id=eid, payload="{}"))
                        db.commit()
                        if "next" in data:
                            start = data["next"]
                        else:
                            break
            try:
                db.close()
            except Exception:
                pass
            def _reconcile_health_tick():
                _sdb = SessionLocal()
                try:
                    touch_worker_heartbeat("reconcile", _sdb)
                    run_autonomous_brain_cycle(_sdb, trigger="reconcile", include_live=True)
                except Exception as _rse:
                    logger.warning(f"reconcile system_health err: {_rse}")
                finally:
                    _sdb.close()
            await asyncio.to_thread(_reconcile_health_tick)
        except Exception as e:
            logger.error(f"reconcile: {e}")
        finally:
            db.close()
        await asyncio.sleep(300)

async def auto_sync_direct():
    await asyncio.sleep(3)
    while True:
        try:
            await asyncio.to_thread(run_direct_sync_sync, "90")
            try:
                await asyncio.to_thread(sync_bitrix_history_sync, "all")
            except Exception as _bx_bg:
                logger.warning(f"auto sync_bitrix_history_sync err: {_bx_bg}")
            def _post_sync_maintenance():
                _db = SessionLocal()
                try:
                    try:
                        refresh_crm_meta_sync(_db)
                    except Exception:
                        pass
                    try:
                        sync_mango_vpbx_calls(_db, days=14)
                    except Exception:
                        pass
                    _refresh_webmaster_snapshot_sync(_db)
                    train_local_ai(_db)
                    touch_worker_heartbeat("auto_sync_direct", _db)
                    try:
                        run_system_self_check(_db, auto_heal=True, trigger="auto_sync")
                    except Exception as _sc_bg:
                        logger.warning(f"auto self_check err: {_sc_bg}")
                    try:
                        run_autonomous_brain_cycle(_db, trigger="auto_sync", include_live=True)
                    except Exception as _sh_bg:
                        logger.warning(f"auto system_health err: {_sh_bg}")
                    try:
                        sync_bitrix_history_to_metrika_cdp(_db, days=30, update_events=True)
                    except Exception as _cdp_bg:
                        logger.warning(f"auto metrika_cdp sync err: {_cdp_bg}")
                    compress_and_optimize_db(_db)
                finally:
                    _db.close()
            await asyncio.to_thread(_post_sync_maintenance)
            try:
                from app.campaign_advisor import prewarm_top_campaigns_audit
                await asyncio.to_thread(prewarm_top_campaigns_audit, 10)
            except Exception as _pe:
                logger.debug(f"prewarm skip: {_pe}")
        except Exception as e:
            logger.error(f"auto_sync_direct: {e}")
        await asyncio.sleep(1800)



@app.get("/api/ai/ops-feed", dependencies=[Depends(verify_dashboard_access)])
async def api_ai_ops_feed(limit: int = 80, live: bool = False):
    from app.ai_ops_bus import get_ai_ops_feed
    db = SessionLocal()
    try:
        return JSONResponse(await asyncio.to_thread(get_ai_ops_feed, db, limit, live))
    finally:
        db.close()


@app.post("/api/ai/ui-signal", dependencies=[Depends(verify_dashboard_access)])
async def api_ai_ui_signal(request: Request):
    from app.ai_ops_bus import log_ai_operation
    body = {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    kind = str(body.get("kind") or "ui_gap")[:40]
    gaps = [str(x)[:80] for x in (body.get("gaps") or [])[:15] if str(x).strip()]
    path = str(body.get("path") or "/")[:120]
    db = SessionLocal()
    try:
        if gaps:
            log_ai_operation(
                db,
                source="ui_watchdog",
                action="ui_gap_autofill",
                status="ok",
                summary=f"UI-наблюдатель обнаружил {len(gaps)} полей без ? на {path} и автоматически подставил пояснения: {', '.join(gaps[:5])}",
                details={"kind": kind, "path": path, "gaps": gaps},
                category="ui_audit",
                ai_lesson="Автозаполнение ?-подсказок и фиксация пробела для SPV-AI",
                ml_signal={"kind": kind, "gaps": len(gaps)},
            )
        return JSONResponse({"ok": True, "recorded": len(gaps)})
    finally:
        db.close()


@app.get("/api/architect/plan", dependencies=[Depends(verify_dashboard_access)])
async def api_architect_plan(refresh: bool = False, weekly: int = 32000):
    from app.direct_architect import build_restructure_plan, load_compressed_snapshot
    db = SessionLocal()
    try:
        if not refresh:
            cached = load_compressed_snapshot(db, "architect_plan", "global", "latest", as_json=True)
            if isinstance(cached, dict) and cached.get("ok") and int(cached.get("total_weekly_budget_rub") or 0) == int(weekly or 32000):
                return JSONResponse(cached)
        return JSONResponse(await asyncio.to_thread(build_restructure_plan, db, weekly, True))
    finally:
        db.close()


@app.post("/api/architect/rebalance", dependencies=[Depends(require_admin)])
async def api_architect_rebalance(request: Request):
    from app.direct_architect import rebalance_master_portfolio
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    tw = int(body.get("weekly") or 32000)
    db = SessionLocal()
    try:
        return JSONResponse(await asyncio.to_thread(rebalance_master_portfolio, db, tw, "ui"))
    finally:
        db.close()


@app.post("/api/architect/apply", dependencies=[Depends(require_admin)])
async def api_architect_apply(request: Request):
    from app.direct_architect import execute_restructure
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    archive_old = bool(body.get("archive_old", False))
    tw = int(body.get("weekly") or 32000)
    db = SessionLocal()
    try:
        return JSONResponse(await asyncio.to_thread(execute_restructure, db, True, archive_old, tw, "ui"))
    finally:
        db.close()


def build_crm_hygiene_report(db) -> dict:
    m_portal = re.match(r"(https?://[^/]+)", BITRIX_WEBHOOK or "")
    portal = m_portal.group(1) if m_portal else "https://corp.medal.group"
    crm_meta = load_compressed_snapshot(db, "crm_meta", "global", "latest", as_json=True) or {}
    users_map = crm_meta.get("users") or {}
    leads_meta = crm_meta.get("leads") or {}
    deals_meta = crm_meta.get("deals") or {}

    now_msk = datetime.utcnow() + timedelta(hours=3)
    cut_30 = now_msk - timedelta(days=30)
    cut_45 = now_msk - timedelta(days=45)
    tier_cutoff = datetime(2026, 12, 7, 0, 0, 0)

    seen_lids = set()
    unprocessed_3h = []
    tiered_not_work = []

    for ev in db.query(Event).filter(Event.entity_type == "Лид").order_by(Event.id.desc()).limit(2500).all():
        lid = str(ev.entity_id or "").strip()
        if not lid or lid in seen_lids:
            continue
        seen_lids.add(lid)
        dt_ev = None
        try:
            dt_ev = datetime.strptime(str(ev.time or "")[:19], "%d.%m.%Y %H:%M:%S")
        except Exception:
            continue
        if dt_ev < cut_30:
            continue

        lm = leads_meta.get(lid) or {}
        uid = str(lm.get("u") or "")
        mgr_name = users_map.get(uid) or (f"ID #{uid}" if uid else "Не назначен")
        st_l = (ev.status or "").strip()
        st_low = st_l.lower()
        tier_l = (ev.lead_tier or "").strip()
        age_h = round((now_msk - dt_ev).total_seconds() / 3600.0, 1)

        item_base = {
            "id": lid,
            "kind": "Лид",
            "title": (ev.title or f"Лид #{lid}")[:90],
            "created_at": str(ev.time or "")[:16],
            "age_h": age_h,
            "manager": mgr_name,
            "status": st_l or "-",
            "tier": tier_l or "-",
            "channel": ev.entry_channel or ev.source_id or "-",
            "url": f"{portal}/crm/lead/details/{lid}/",
        }
        if "не обработан" in st_low and age_h >= 3.0:
            unprocessed_3h.append(item_base)
        if dt_ev >= tier_cutoff and tier_l and not any(w in tier_l.lower() for w in ("нецелев", "брак", "спам", "тест")) and not _is_work_stage(st_l) and not any(w in st_low for w in ("некачеств", "брак", "спам")):
            tiered_not_work.append(item_base)

    deals_no_lead = []
    for did, dm in deals_meta.items():
        if "lid" not in dm or (dm.get("lid") or "").strip():
            continue
        dc_s = (dm.get("dc") or "")[:19].replace("T", " ")
        try:
            dt_d = datetime.strptime(dc_s, "%Y-%m-%d %H:%M:%S")
        except Exception:
            continue
        if dt_d < cut_45:
            continue
        uid = str(dm.get("u") or "")
        mgr_name = users_map.get(uid) or (f"ID #{uid}" if uid else "Не назначен")
        deals_no_lead.append({
            "id": str(did),
            "kind": "Сделка без лида",
            "title": (dm.get("tl") or f"Сделка #{did}")[:90],
            "created_at": dt_d.strftime("%d.%m.%Y %H:%M"),
            "age_h": round((now_msk - dt_d).total_seconds() / 3600.0, 1),
            "manager": mgr_name,
            "status": dm.get("st") or "-",
            "tier": "-",
            "channel": "Сделка (нет LEAD_ID)",
            "url": f"{portal}/crm/deal/details/{did}/",
            "_ts": dt_d.timestamp(),
        })

    deals_no_lead.sort(key=lambda x: -x.pop("_ts", 0))
    return {
        "updated_at": crm_meta.get("updated_at") or "-",
        "portal_url": portal,
        "unprocessed_3h_count": len(unprocessed_3h),
        "tiered_not_work_count": len(tiered_not_work),
        "deals_no_lead_count": len(deals_no_lead),
        "unprocessed_3h": unprocessed_3h[:30],
        "tiered_not_work": tiered_not_work[:30],
        "deals_no_lead": deals_no_lead[:30],
    }


def _validate_rsya_image_bytes(raw: bytes) -> tuple:
    import struct
    if not raw or len(raw) < 128:
        raise ValueError("Файл изображения пустой или повреждён.")
    if len(raw) > 10 * 1024 * 1024:
        raise ValueError("Размер файла превышает 10 МБ (лимит Директа).")
    w = h = 0
    mime = ""
    if raw[:8] == b"\x89PNG\r\n\x1a\n" and len(raw) >= 24:
        w, h = struct.unpack(">II", raw[16:24])
        mime = "image/png"
    elif raw[:2] == b"\xff\xd8":
        mime = "image/jpeg"
        pos = 2
        n = len(raw)
        while pos + 9 < n:
            if raw[pos] != 0xFF:
                pos += 1
                continue
            while pos < n and raw[pos] == 0xFF:
                pos += 1
            if pos >= n:
                break
            marker = raw[pos]
            pos += 1
            if marker in (0xD8, 0xD9, 0x01) or (0xD0 <= marker <= 0xD7):
                continue
            if pos + 2 > n:
                break
            seg_len = struct.unpack(">H", raw[pos:pos + 2])[0]
            if seg_len < 2 or pos + seg_len > n:
                break
            if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                if pos + 7 <= n:
                    h, w = struct.unpack(">HH", raw[pos + 3:pos + 7])
                    break
            pos += seg_len
    else:
        raise ValueError("Поддерживаются только JPG и PNG изображения.")
    if w < 450 or h < 450 or w > 5000 or h > 5000:
        raise ValueError(f"Неподходящее разрешение {w}x{h} (для РСЯ нужно от 450x450 до 5000x5000 px).")
    return mime, w, h


@app.get("/api/crm/hygiene", dependencies=[Depends(verify_dashboard_access)])
async def api_crm_hygiene(refresh: bool = False):
    def _work():
        db = SessionLocal()
        try:
            if refresh:
                refresh_crm_meta_sync(db)
            return build_crm_hygiene_report(db)
        finally:
            db.close()
    return await asyncio.to_thread(_work)


@app.get("/api/direct/rsya-assets", dependencies=[Depends(verify_dashboard_access)])
async def api_direct_rsya_assets():
    def _work():
        from app.direct_api import get_direct_token
        from app.campaign_advisor import _direct_post
        tok = get_direct_token()
        if not tok:
            return {"ok": False, "error": "Не настроен YANDEX_OAUTH_TOKEN"}
        rc = _direct_post(tok, "campaigns", "get", {
            "SelectionCriteria": {"States": ["ON", "SUSPENDED"]},
            "FieldNames": ["Id", "Name", "State"],
            "TextCampaignFieldNames": ["BiddingStrategy"],
        })
        camps = ((rc.get("result") or {}).get("Campaigns") or [])
        rsya_camps = {}
        for c in camps:
            nm = (c.get("Name") or "")
            bs = ((c.get("TextCampaign") or {}).get("BiddingStrategy") or {})
            is_rsya = ("рся" in nm.lower()) or (((bs.get("Search") or {}).get("BiddingStrategyType")) == "SERVING_OFF")
            if is_rsya:
                rsya_camps[int(c["Id"])] = {"id": int(c["Id"]), "name": nm, "state": c.get("State")}
        ads_out = []
        if rsya_camps:
            ra = _direct_post(tok, "ads", "get", {
                "SelectionCriteria": {"CampaignIds": list(rsya_camps.keys())[:10]},
                "FieldNames": ["Id", "CampaignId", "State", "Status"],
                "TextAdFieldNames": ["Title", "Href", "AdImageHash"],
                "Page": {"Limit": 100},
            })
            for a in ((ra.get("result") or {}).get("Ads") or []):
                ta = a.get("TextAd") or {}
                cid_i = int(a.get("CampaignId") or 0)
                ads_out.append({
                    "id": int(a["Id"]),
                    "campaign_id": cid_i,
                    "campaign_name": (rsya_camps.get(cid_i) or {}).get("name") or str(cid_i),
                    "state": a.get("State") or "",
                    "status": a.get("Status") or "",
                    "title": ta.get("Title") or "",
                    "href": ta.get("Href") or "",
                    "ad_image_hash": ta.get("AdImageHash") or "",
                })
        ri = _direct_post(tok, "adimages", "get", {
            "FieldNames": ["AdImageHash", "OriginalUrl", "Type", "Subtype", "Associated", "Name"],
            "Page": {"Limit": 100},
        })
        imgs_out = []
        for im in ((ri.get("result") or {}).get("AdImages") or []):
            if im.get("Type") != "REGULAR":
                continue
            imgs_out.append({
                "hash": im.get("AdImageHash") or "",
                "name": im.get("Name") or im.get("AdImageHash") or "",
                "associated": im.get("Associated") or "NO",
                "subtype": im.get("Subtype") or "",
                "url": im.get("OriginalUrl") or "",
            })
        return {"ok": True, "campaigns": list(rsya_camps.values()), "ads": ads_out, "images": imgs_out}
    return await asyncio.to_thread(_work)


@app.post("/api/direct/adimage/upload", dependencies=[Depends(require_admin)])
async def api_direct_adimage_upload(request: Request):
    import base64
    try:
        body = await request.json()
    except Exception:
        body = {}
    name = str(body.get("name") or f"ma_rsya_{int(time.time())}").strip()[:255]
    img_b64 = str(body.get("image_base64") or "").strip()
    img_url = str(body.get("image_url") or "").strip()
    bind_ad_id = body.get("bind_ad_id")

    def _work():
        from app.direct_api import get_direct_token
        from app.campaign_advisor import _direct_post
        from app.ai_ops_bus import log_ai_operation
        tok = get_direct_token()
        if not tok:
            return JSONResponse({"ok": False, "error": "Нет токена Директа"}, status_code=400)
        raw = b""
        if img_b64:
            b64_clean = img_b64.split(",", 1)[1] if "," in img_b64 else img_b64
            try:
                raw = base64.b64decode(b64_clean, validate=True)
            except Exception:
                return JSONResponse({"ok": False, "error": "Некорректный base64 изображения"}, status_code=400)
        elif img_url.startswith(("http://", "https://")):
            try:
                with httpx.Client(timeout=15.0) as cl:
                    r_dl = cl.get(img_url, follow_redirects=True)
                    if r_dl.status_code != 200:
                        return JSONResponse({"ok": False, "error": f"Не удалось скачать URL: HTTP {r_dl.status_code}"}, status_code=400)
                    raw = r_dl.content
            except Exception as ex:
                return JSONResponse({"ok": False, "error": f"Ошибка скачивания URL: {ex}"}, status_code=400)
        else:
            return JSONResponse({"ok": False, "error": "Передайте файл (image_base64) или image_url"}, status_code=400)

        try:
            mime, w, h = _validate_rsya_image_bytes(raw)
        except ValueError as ve:
            return JSONResponse({"ok": False, "error": str(ve)}, status_code=400)

        res = _direct_post(tok, "adimages", "add", {
            "AdImages": [{
                "ImageData": base64.b64encode(raw).decode("ascii"),
                "Type": "REGULAR",
                "Name": name,
            }]
        })
        add_res = ((res.get("result") or {}).get("AddResults") or [])
        if res.get("error") or not add_res or add_res[0].get("Errors") or not add_res[0].get("AdImageHash"):
            err_msg = str(res.get("error") or (add_res[0].get("Errors") if add_res else "Ошибка adimages.add"))
            return JSONResponse({"ok": False, "error": err_msg}, status_code=400)

        new_hash = add_res[0]["AdImageHash"]
        bound_ok = False
        if bind_ad_id:
            try:
                aid_i = int(bind_ad_id)
                ru = _direct_post(tok, "ads", "update", {"Ads": [{"Id": aid_i, "TextAd": {"AdImageHash": new_hash}}]})
                ur = ((ru.get("result") or {}).get("UpdateResults") or [])
                bound_ok = not ru.get("error") and bool(ur) and not ur[0].get("Errors")
                if bound_ok:
                    _direct_post(tok, "ads", "moderate", {"SelectionCriteria": {"Ids": [aid_i]}})
            except Exception:
                pass

        db = SessionLocal()
        try:
            log_ai_operation(
                db,
                source="ui_rsya",
                category="direct_rsya",
                action="upload_adimage",
                status="ok",
                summary=f"Загружено изображение РСЯ «{name}» ({w}x{h}, {mime}), hash={new_hash}",
                details={"hash": new_hash, "width": w, "height": h, "mime": mime, "bound_ad_id": bind_ad_id, "bound_ok": bound_ok},
            )
        finally:
            db.close()
        return {"ok": True, "ad_image_hash": new_hash, "width": w, "height": h, "mime": mime, "bound_ok": bound_ok}
    return await asyncio.to_thread(_work)


@app.post("/api/direct/ad/{ad_id}/set-image", dependencies=[Depends(require_admin)])
async def api_direct_ad_set_image(ad_id: int, request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    img_hash = str(body.get("ad_image_hash") or "").strip()
    if not img_hash:
        return JSONResponse({"ok": False, "error": "Укажите ad_image_hash"}, status_code=400)

    def _work():
        from app.direct_api import get_direct_token
        from app.campaign_advisor import _direct_post
        from app.ai_ops_bus import log_ai_operation
        tok = get_direct_token()
        if not tok:
            return JSONResponse({"ok": False, "error": "Нет токена Директа"}, status_code=400)
        ru = _direct_post(tok, "ads", "update", {"Ads": [{"Id": int(ad_id), "TextAd": {"AdImageHash": img_hash}}]})
        ur = ((ru.get("result") or {}).get("UpdateResults") or [])
        if ru.get("error") or not ur or ur[0].get("Errors"):
            err_msg = str(ru.get("error") or (ur[0].get("Errors") if ur else "Ошибка ads.update"))
            return JSONResponse({"ok": False, "error": err_msg}, status_code=400)

        moderated = False
        ra = _direct_post(tok, "ads", "get", {"SelectionCriteria": {"Ids": [int(ad_id)]}, "FieldNames": ["Id", "Status"]})
        ads_g = ((ra.get("result") or {}).get("Ads") or [])
        if ads_g and (ads_g[0].get("Status") or "").upper() == "DRAFT":
            _direct_post(tok, "ads", "moderate", {"SelectionCriteria": {"Ids": [int(ad_id)]}})
            moderated = True

        db = SessionLocal()
        try:
            log_ai_operation(
                db,
                source="ui_rsya",
                category="direct_rsya",
                action="set_ad_image",
                status="ok",
                summary=f"Привязано изображение {img_hash} к объявлению РСЯ #{ad_id}",
                details={"ad_id": int(ad_id), "ad_image_hash": img_hash, "moderated": moderated},
            )
        finally:
            db.close()
        return {"ok": True, "ad_id": int(ad_id), "ad_image_hash": img_hash, "moderated": moderated}
    return await asyncio.to_thread(_work)


@app.get("/api/system-health", dependencies=[Depends(verify_dashboard_access)])
async def api_get_system_health(refresh: bool = False, history: bool = False):
    def _work():
        db = SessionLocal()
        try:
            data = (
                run_full_system_scan(db, include_live_probes=True, triggered_by="ui")
                if refresh
                else get_latest_system_health(db)
            )
            data = dict(data)
            if history:
                data["history"] = get_system_health_history(db)
            try:
                data["roi_guard"] = get_roi_guard_state(db)
            except Exception:
                pass
            return data
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.get("/api/ai/brain", dependencies=[Depends(verify_dashboard_access)])
async def api_get_ai_brain():
    def _work():
        db = SessionLocal()
        try:
            b = dict(get_ai_brain_state(db))
            b["history"] = get_ai_brain_history(db)
            return b
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/ai/brain/run", dependencies=[Depends(require_admin)])
async def api_run_ai_brain():
    def _work():
        db = SessionLocal()
        try:
            b = run_autonomous_brain_cycle(db, trigger="manual", include_live=True, force_self_check=True)
            h = get_latest_system_health(db)
            return {
                "ok": True,
                "brain": b,
                "brain_history": get_ai_brain_history(db),
                "health": h,
                "health_history": get_system_health_history(db),
            }
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.get("/docs/sync")
@app.get("/sync-docs")
async def docs_sync_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load_sync_stats():
        from sqlalchemy import func
        db = SessionLocal()
        try:
            direct_campaigns = db.query(func.count(DirectCampaign.id)).scalar() or 0
            direct_active = db.query(func.count(DirectCampaign.id)).filter(DirectCampaign.state == "ON").scalar() or 0
            direct_stat_rows = db.query(func.count(DirectStat.id)).scalar() or 0
            direct_min_date = db.query(func.min(DirectStat.date)).scalar() or ""
            direct_max_date = db.query(func.max(DirectStat.date)).scalar() or ""
            lead_events = db.query(func.count(Event.id)).filter(Event.entity_type == "Лид").scalar() or 0
            deal_events = db.query(func.count(Event.id)).filter(Event.entity_type == "Сделка").scalar() or 0
            site_touches = db.query(func.count(SiteTouch.id)).scalar() or 0
            mango_calls = db.query(func.count(MangoCall.id)).scalar() or 0

            recent_ops = []
            try:
                from app.ai_ops_bus import AiOpsLog
                ops = (
                    db.query(AiOpsLog)
                    .filter(AiOpsLog.action.in_(["sync_direct", "sync_bitrix"]))
                    .order_by(AiOpsLog.id.desc())
                    .limit(8)
                    .all()
                )
                for o in ops:
                    t_str = o.created_at.strftime("%d.%m %H:%M") if getattr(o, "created_at", None) else "—"
                    recent_ops.append({
                        "time": t_str,
                        "action": getattr(o, "action", "") or "sync",
                        "status": getattr(o, "status", "ok") or "ok",
                        "summary": getattr(o, "summary", "") or "",
                    })
            except Exception:
                pass

            return {
                "direct_campaigns": int(direct_campaigns),
                "direct_active": int(direct_active),
                "direct_stat_rows": int(direct_stat_rows),
                "direct_min_date": str(direct_min_date),
                "direct_max_date": str(direct_max_date),
                "total_events": int(lead_events + deal_events),
                "lead_events": int(lead_events),
                "deal_events": int(deal_events),
                "site_touches": int(site_touches),
                "mango_calls": int(mango_calls),
                "recent_sync_ops": recent_ops,
                "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            }
        finally:
            db.close()

    stats = await asyncio.to_thread(_load_sync_stats)
    return templates.TemplateResponse(
        request=request,
        name="sync_docs.html",
        context={
            "stats": stats,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/docs/queries")
@app.get("/queries-docs")
async def docs_queries_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load_queries_stats():
        from sqlalchemy import func
        db = SessionLocal()
        try:
            total_events = db.query(func.count(Event.id)).scalar() or 0
            with_cid_q = db.query(Event).filter(Event.client_id != "", Event.client_id != "Нет")
            with_client_id = with_cid_q.count()
            no_client_id = max(int(total_events) - int(with_client_id), 0)

            empty_term_count = with_cid_q.filter(Event.utm_term == "").count()
            auto_term_count = with_cid_q.filter(Event.utm_term == "---autotargeting").count()
            garbage_term_count = with_cid_q.filter(Event.utm_term.like("%xnj nen ytn%")).count()
            need_update_count = with_cid_q.filter(
                (Event.utm_term == "") | (Event.utm_term.like("%xnj nen ytn%")) | (Event.utm_term == "---autotargeting")
            ).count()

            with_query = db.query(func.count(Event.id)).filter(
                Event.utm_term != "",
                Event.utm_term != "---autotargeting",
                ~Event.utm_term.like("%xnj nen ytn%"),
            ).scalar() or 0

            sample_rows = (
                db.query(Event)
                .filter(
                    Event.utm_term != "",
                    Event.utm_term != "---autotargeting",
                    ~Event.utm_term.like("%xnj nen ytn%"),
                )
                .order_by(Event.id.desc())
                .limit(8)
                .all()
            )
            sample_queries = [
                {
                    "entity_type": r.entity_type,
                    "entity_id": r.entity_id,
                    "utm_term": r.utm_term,
                    "utm_campaign": r.utm_campaign,
                    "time": r.time,
                }
                for r in sample_rows
            ]

            return {
                "total_events": int(total_events),
                "with_client_id": int(with_client_id),
                "no_client_id": int(no_client_id),
                "with_query": int(with_query),
                "need_update_count": int(need_update_count),
                "empty_term_count": int(empty_term_count),
                "auto_term_count": int(auto_term_count),
                "garbage_term_count": int(garbage_term_count),
                "sample_queries": sample_queries,
                "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            }
        finally:
            db.close()

    stats = await asyncio.to_thread(_load_queries_stats)
    return templates.TemplateResponse(
        request=request,
        name="queries_docs.html",
        context={
            "stats": stats,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/docs/export")
@app.get("/export-docs")
async def docs_export_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load_export_stats():
        from sqlalchemy import func
        db = SessionLocal()
        try:
            total_events = db.query(func.count(Event.id)).scalar() or 0
            lead_events = db.query(func.count(Event.id)).filter(Event.entity_type == "Лид").scalar() or 0
            deal_events = db.query(func.count(Event.id)).filter(Event.entity_type == "Сделка").scalar() or 0
            with_client_id = db.query(func.count(Event.id)).filter(Event.client_id != "", Event.client_id != "Нет").scalar() or 0
            with_yclid = db.query(func.count(Event.id)).filter(Event.yclid != "").scalar() or 0
            won_rows = db.query(Event).filter(Event.entity_type == "Сделка", Event.status.like("%успеш%")).all()
            won_events = len(won_rows)
            won_sum = sum(int(x.amount or 0) for x in won_rows)
            return {
                "total_events": int(total_events),
                "lead_events": int(lead_events),
                "deal_events": int(deal_events),
                "with_client_id": int(with_client_id),
                "with_yclid": int(with_yclid),
                "won_events": int(won_events),
                "won_sum": int(won_sum),
                "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            }
        finally:
            db.close()

    stats = await asyncio.to_thread(_load_export_stats)
    return templates.TemplateResponse(
        request=request,
        name="export_docs.html",
        context={
            "stats": stats,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/docs/events")
@app.get("/events-docs")
async def docs_events_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load_stats():
        from collections import Counter
        from sqlalchemy import func
        db = SessionLocal()
        try:
            rows = db.query(Event).order_by(Event.id.desc()).limit(25000).all()
            total_events = len(rows)
            lead_events = 0
            deal_events = 0
            uniq_leads = set()
            uniq_deals = set()
            metrika_sent = 0
            metrika_wait = 0
            metrika_bad = 0
            st_cnt = Counter()
            ch_cnt = Counter()
            for r in rows:
                et = r.entity_type or "Лид"
                if et == "Лид":
                    lead_events += 1
                    if r.entity_id:
                        uniq_leads.add(str(r.entity_id))
                else:
                    deal_events += 1
                    if r.entity_id:
                        uniq_deals.add(str(r.entity_id))
                if r.lead_id:
                    uniq_leads.add(str(r.lead_id))
                mc = (r.metrika_class or "").lower()
                if mc == "success":
                    metrika_sent += 1
                elif mc == "bad":
                    metrika_bad += 1
                else:
                    metrika_wait += 1
                st_label = translate_status(r.status, is_deal=(et == "Сделка")) if r.status else "—"
                st_cnt[(et, st_label)] += 1
                ch_label = r.entry_channel or SOURCE_NAMES.get(r.source_id or "", r.source_id or "Без источника") or "Без источника"
                ch_cnt[ch_label] += 1

            by_status = [
                {
                    "entity_type": et,
                    "status": st,
                    "cnt": c,
                    "pct": round(c / total_events * 100, 1) if total_events else 0.0,
                }
                for (et, st), c in st_cnt.most_common(14)
            ]
            by_channel = [
                {
                    "channel": ch,
                    "cnt": c,
                    "pct": round(c / total_events * 100, 1) if total_events else 0.0,
                }
                for ch, c in ch_cnt.most_common(10)
            ]

            wq_rows = db.query(WebhookQueue.event_type, WebhookQueue.status, func.count(WebhookQueue.id)).group_by(
                WebhookQueue.event_type, WebhookQueue.status
            ).all()
            wq_map = {}
            wq_done = wq_pending = wq_failed = 0
            for ev_t, w_st, cnt in wq_rows:
                rec = wq_map.setdefault(str(ev_t or "OTHER"), {"event_type": str(ev_t or "OTHER"), "done": 0, "pending": 0, "failed": 0})
                if w_st == "done":
                    rec["done"] += int(cnt)
                    wq_done += int(cnt)
                elif w_st == "failed":
                    rec["failed"] += int(cnt)
                    wq_failed += int(cnt)
                else:
                    rec["pending"] += int(cnt)
                    wq_pending += int(cnt)
            wq_by_event = sorted(wq_map.values(), key=lambda x: (x["done"] + x["pending"] + x["failed"]), reverse=True)

            rich_snap = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True) or {}
            mango_snap = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True) or {}
            tr_snap = load_compressed_snapshot(db, "mango_call_transcripts", "global", "latest", as_json=True) or {}
            mango_calls = sum(len(v or []) for v in mango_snap.values()) if isinstance(mango_snap, dict) else 0

            first_time = rows[-1].time if rows else ""
            last_time = rows[0].time if rows else ""
            return {
                "total_events": total_events,
                "lead_events": lead_events,
                "deal_events": deal_events,
                "unique_leads": len(uniq_leads),
                "unique_deals": len(uniq_deals),
                "avg_per_lead": round(total_events / len(uniq_leads), 2) if uniq_leads else 0.0,
                "metrika_sent": metrika_sent,
                "metrika_wait": metrika_wait,
                "metrika_bad": metrika_bad,
                "rich_profiles": len(rich_snap) if isinstance(rich_snap, dict) else 0,
                "mango_phones": mango_calls,
                "transcripts": len(tr_snap) if isinstance(tr_snap, dict) else 0,
                "wq_done": wq_done,
                "wq_pending": wq_pending,
                "wq_failed": wq_failed,
                "by_status": by_status,
                "by_channel": by_channel,
                "wq_by_event": wq_by_event,
                "first_time": first_time,
                "last_time": last_time,
                "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            }
        finally:
            db.close()

    stats = await asyncio.to_thread(_load_stats)
    return templates.TemplateResponse(
        request=request,
        name="events_docs.html",
        context={
            "stats": stats,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/api/ai/roi-guard", dependencies=[Depends(verify_dashboard_access)])
async def api_get_roi_guard():
    def _work():
        db = SessionLocal()
        try:
            st = dict(get_roi_guard_state(db))
            st["config"] = get_roi_guard_config(db)
            return st
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/ai/roi-guard/run", dependencies=[Depends(require_admin)])
async def api_run_roi_guard(auto_apply: bool = True):
    def _work():
        db = SessionLocal()
        try:
            st = run_roi_guard(db, trigger="manual", auto_apply=auto_apply, include_live_direct=True)
            return {
                "ok": True,
                "roi_guard": get_roi_guard_state(db),
                "config": get_roi_guard_config(db),
                "actions_now": st.get("actions_taken") or [],
            }
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/ai/roi-guard/config", dependencies=[Depends(require_admin)])
async def api_config_roi_guard(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    def _work():
        db = SessionLocal()
        try:
            cfg = save_roi_guard_config(db, body)
            return {"ok": True, "config": cfg}
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.get("/docs/roi-guard")
@app.get("/roi-guard-docs")
async def docs_roi_guard_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load():
        db = SessionLocal()
        try:
            return get_roi_guard_state(db), get_roi_guard_config(db)
        finally:
            db.close()
    roi_guard, roi_config = await asyncio.to_thread(_load)
    return templates.TemplateResponse(
        request=request,
        name="roi_guard_docs.html",
        context={
            "roi_guard": roi_guard,
            "roi_config": roi_config,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/docs/system-health")
@app.get("/system-health")
async def docs_system_health_page(request: Request, user = Depends(verify_dashboard_access)):
    def _load():
        db = SessionLocal()
        try:
            return (
                get_latest_system_health(db),
                get_system_health_history(db),
                get_ai_brain_state(db),
                get_ai_brain_history(db),
                get_roi_guard_state(db),
                get_roi_guard_config(db),
                build_crm_hygiene_report(db),
            )
        finally:
            db.close()
    health, hist, brain, bhist, roi_guard, roi_config, crm_hygiene = await asyncio.to_thread(_load)
    return templates.TemplateResponse(
        request=request,
        name="system_health.html",
        context={
            "health": health,
            "history": hist,
            "brain": brain,
            "brain_history": bhist,
            "roi_guard": roi_guard,
            "roi_config": roi_config,
            "crm_hygiene": crm_hygiene,
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )



async def _compute_period_context_for_report(
    db,
    days: str = "all",
    date_from: str = "",
    date_to: str = "",
    show_archived: bool = False,
) -> dict:
    pinfo = _resolve_dashboard_periods(days, date_from, date_to, "", "", "", "")
    eff_days = pinfo["days"]
    eff_df = pinfo["date_from"]
    eff_dt = pinfo["date_to"]
    df_dt, dt_dt = pinfo["df_dt"], pinfo["dt_dt"]
    df_iso, dt_iso = pinfo["df_iso"], pinfo["dt_iso"]

    db_events = db.query(Event).order_by(Event.id.desc()).limit(25000).all()
    events = [{
        "time": row.time, "entity_type": row.entity_type, "entity_id": row.entity_id,
        "lead_id": row.lead_id, "title": row.title or "", "source_id": row.source_id or "",
        "entry_channel": row.entry_channel or classify_entry_channel(row.source_id or "", "", row.title or "", ""),
        "lead_tier": row.lead_tier or tier_from_status(row.status),
        "status": translate_status(row.status), "status_class": row.status_class,
        "client_id": row.client_id, "metrika_status": row.metrika_status, "metrika_class": row.metrika_class,
        "utm": {
            "utm_source": row.utm_source, "utm_medium": row.utm_medium,
            "utm_campaign": row.utm_campaign, "utm_content": row.utm_content, "utm_term": row.utm_term,
        },
        "yclid": row.yclid, "amount": int(row.amount or 0),
    } for row in reversed(db_events)]

    deal_to_lead = {e["entity_id"]: e["lead_id"] for e in events if e["entity_type"] == "Сделка" and e.get("lead_id")}
    grouped_events = {}
    for i, event in enumerate(events):
        if event["entity_type"] == "Лид":
            group_key = f"lead:{event['entity_id']}"
            root_id = event["entity_id"]
        elif event["entity_type"] == "Сделка":
            linked_lead = event.get("lead_id") or deal_to_lead.get(event["entity_id"])
            group_key = f"lead:{linked_lead}" if linked_lead else f"deal:{event['entity_id']}"
            root_id = linked_lead or event["entity_id"]
        else:
            group_key = f"other:{event['entity_id']}"
            root_id = event["entity_id"]

        if group_key not in grouped_events:
            grouped_events[group_key] = {
                "entity_id": root_id,
                "deal_id": event["entity_id"] if event["entity_type"] == "Сделка" else None,
                "lead_id": event.get("lead_id") or (event["entity_id"] if event["entity_type"] == "Лид" else None),
                "entity_type": event["entity_type"],
                "title": event.get("title") or "",
                "source_label": SOURCE_NAMES.get(event.get("source_id", ""), event.get("source_id", "")),
                "entry_channel": event.get("entry_channel") or "CRM / Заявка",
                "lead_tier": event.get("lead_tier") or "",
                "status": event["status"],
                "status_class": event["status_class"],
                "client_id": event["client_id"],
                "metrika_status": event["metrika_status"],
                "metrika_class": event["metrika_class"],
                "utm": event["utm"],
                "yclid": event["yclid"],
                "amount": int(event.get("amount") or 0),
                "time": event["time"],
                "last_index": i,
                "history": [event],
            }
        else:
            if event["entity_type"] == "Сделка":
                grouped_events[group_key]["deal_id"] = event["entity_id"]
            _keep_deal_state_r = bool(grouped_events[group_key].get("deal_id")) and event["entity_type"] == "Лид"
            if i >= grouped_events[group_key]["last_index"] and not _keep_deal_state_r:
                grouped_events[group_key].update({
                    "entity_type": event["entity_type"], "status": event["status"],
                    "status_class": event["status_class"], "metrika_status": event["metrika_status"],
                    "metrika_class": event["metrika_class"], "time": event["time"], "last_index": i,
                })
                if event.get("title"):
                    grouped_events[group_key]["title"] = event["title"]
            if event.get("source_id"):
                grouped_events[group_key]["source_label"] = SOURCE_NAMES.get(event["source_id"], event["source_id"])
            if event.get("entry_channel"):
                grouped_events[group_key]["entry_channel"] = event["entry_channel"]
            if event.get("lead_tier"):
                grouped_events[group_key]["lead_tier"] = event["lead_tier"]
            if event["client_id"] and event["client_id"] != "Нет":
                grouped_events[group_key]["client_id"] = event["client_id"]
            if event.get("utm") and any(event["utm"].values()):
                grouped_events[group_key]["utm"] = event["utm"]
            if event.get("yclid"):
                grouped_events[group_key]["yclid"] = event["yclid"]
            if event.get("amount"):
                grouped_events[group_key]["amount"] = int(event["amount"] or 0)
            if event["entity_type"] == "Лид" or (event["entity_type"] == "Сделка" and event.get("lead_id")):
                grouped_events[group_key]["lead_id"] = event.get("lead_id") or event["entity_id"]
            grouped_events[group_key]["history"].append(event)

    crm_meta = load_compressed_snapshot(db, "crm_meta", "global", "latest", as_json=True) or {}
    for _g in grouped_events.values():
        _is_q, _raw_t = is_lead_qualified_events(_g["history"], has_deal=bool(_g.get("deal_id") and int(_g.get("amount") or 0) > 0))
        _g["lead_tier"] = _raw_t if _is_q else ""
        _g["time"] = _resolve_group_period_time(_g, crm_meta)

    all_entities_unfiltered = list(grouped_events.values())
    direct_campaigns = db.query(DirectCampaign).all()
    by_id, by_name_lower, by_norm = build_campaign_lookups(direct_campaigns)
    all_direct_stats = db.query(DirectStat).all()

    cur_agg = _aggregate_period_metrics(
        df_dt, dt_dt, df_iso, dt_iso,
        all_entities_unfiltered, direct_campaigns, all_direct_stats,
        by_id, by_name_lower, by_norm, show_archived, crm_meta,
    )

    try:
        metrika_entry_stats = await fetch_metrika_entry_stats(df_iso or "2025-01-01", dt_iso or "today")
    except Exception:
        metrika_entry_stats = []
    _m_by_k, m_tot, _mpi = _enrich_metrika_for_agg(cur_agg, metrika_entry_stats)

    ml_bundle = None
    try:
        ml_bundle = get_ml_bundle(db)
    except Exception:
        pass
    ml_status = get_ml_public_status(ml_bundle)
    calltracking_summary = aggregate_calltracking_period(db, df_dt, dt_dt, metrika_entry_stats)
    roi_guard_rep = get_roi_guard_state(db)
    period_rep_lbl = _format_period_scope_label(eff_days, eff_df, eff_dt)
    global_insights = build_global_analytics_insights(
        entities=cur_agg["entities"],
        direct_summary=cur_agg["direct_summary"],
        seo_summary=cur_agg["seo_summary"],
        no_ad=cur_agg["no_ad"],
        kpi=cur_agg["kpi"],
        campaign_analytics=cur_agg["campaign_analytics"],
        metrika_entry_stats=metrika_entry_stats,
        metrika_site_total=m_tot,
        entry_points_rows=cur_agg["entry_points_rows"],
        ml_bundle=ml_bundle,
        direct_stats_rows=cur_agg["filtered_stats_rows"],
        calltracking_summary=calltracking_summary,
        roi_guard=roi_guard_rep,
        period_label=period_rep_lbl,
    )

    if eff_df or eff_dt:
        period_label = f"С {eff_df or '...'} по {eff_dt or 'сегодня'}"
        period_tag = f"{eff_df or 'start'}_{eff_dt or 'today'}"
    else:
        lbl_map = {
            "7": "Последние 7 дней",
            "30": "Последние 30 дней",
            "90": "Последние 90 дней",
            "365": "Последние 365 дней",
            "all": "За всё время",
        }
        period_label = lbl_map.get(eff_days, f"Период: {eff_days}")
        if pinfo.get("period_a_iso_from") and pinfo.get("period_a_iso_to") and eff_days != "all":
            period_label += f" ({pinfo['period_a_iso_from']} — {pinfo['period_a_iso_to']})"
        period_tag = eff_days or "all"

    ctx_out = {
        "period_label": period_label,
        "period_tag": period_tag,
        "days_arg": ("custom" if (eff_df or eff_dt) else (eff_days or "all")),
        "date_from": eff_df,
        "date_to": eff_dt,
        "df_dt": df_dt,
        "dt_dt": dt_dt,
        "kpi": cur_agg["kpi"],
        "direct_summary": cur_agg["direct_summary"],
        "seo_summary": cur_agg["seo_summary"],
        "no_ad": cur_agg["no_ad"],
        "campaign_analytics": cur_agg["sorted_campaigns"],
        "entry_points_rows": cur_agg["entry_points_rows"],
        "entry_points_total": cur_agg["entry_points_total"],
        "lead_stats": cur_agg["lead_stats"],
        "deal_stats": cur_agg["deal_stats"],
        "sales_analytics": cur_agg["sales_analytics"],
        "calltracking_summary": calltracking_summary,
        "global_insights": global_insights,
        "ml_status": ml_status,
        "entities": cur_agg["entities"],
    }
    ctx_out["cross_v"] = verify_all_blocks_consistency(ctx_out)
    return ctx_out


@app.get("/docs")


def _load_release_info() -> dict:
    import json as _json
    from pathlib import Path as _Path
    base = _Path(__file__).resolve().parent
    rel_file = base / "releases.json"
    releases = []
    if rel_file.is_file():
        try:
            releases = _json.loads(rel_file.read_text(encoding="utf-8"))
        except Exception:
            releases = []
    current_version = "0.01"
    for vp in (base.parent / "VERSION", base / "VERSION"):
        if vp.is_file():
            val = vp.read_text(encoding="utf-8").strip()
            if val:
                current_version = val
                break
    else:
        if releases:
            current_version = str(releases[0].get("version") or "0.01")
    deploy_status = {}
    for sp in (base.parent / "logs" / "release_status.txt", _Path("/code/logs/release_status.txt")):
        if sp.is_file():
            try:
                for line in sp.read_text(encoding="utf-8", errors="ignore").splitlines():
                    if "=" in line:
                        k, v = line.split("=", 1)
                        deploy_status[k.strip()] = v.strip()
                break
            except Exception:
                pass
    total_changes = sum(len(r.get("changes") or []) for r in releases)
    return {
        "current_version": current_version,
        "releases": releases,
        "deploy_status": deploy_status,
        "total_changes": total_changes,
    }


@app.get("/api/version", dependencies=[Depends(verify_dashboard_access)])
async def api_version_info():
    info = _load_release_info()
    return {
        "product": "spv-analytics",
        "version": info["current_version"],
        "releases_count": len(info["releases"]),
        "deploy_status": info["deploy_status"],
    }


@app.get("/docs/releases")
@app.get("/releases")
async def docs_releases_page(request: Request, user = Depends(verify_dashboard_access)):
    ctx = _load_release_info()
    return templates.TemplateResponse(request=request, name="releases.html", context=ctx)

@app.get("/docs/")
async def docs_system_overview_page(request: Request, days: str = "all", user = Depends(verify_dashboard_access)):
    db = SessionLocal()
    try:
        snap = await asyncio.to_thread(get_section_live_snapshot, db, "")
        ctx_r = await _compute_period_context_for_report(db, days=days or "all")
    finally:
        db.close()
    return templates.TemplateResponse(
        request=request,
        name="section_docs.html",
        context={
            "sections": SECTIONS_REGISTRY,
            "current_sec": None,
            "snap": snap,
            "discrepancies": snap.get("discrepancies", []),
            "cross_v": ctx_r.get("cross_v") or {},
            "days": days or "all",
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/docs/report")
@app.get("/docs/section/{slug}")
async def docs_single_section_page(request: Request, slug: str = "report", days: str = "all", user = Depends(verify_dashboard_access)):
    sec = SECTIONS_BY_SLUG.get(slug)
    if not sec:
        raise HTTPException(status_code=404, detail="Раздел документации не найден")
    db = SessionLocal()
    try:
        snap = await asyncio.to_thread(get_section_live_snapshot, db, slug)
        ctx_r = await _compute_period_context_for_report(db, days=days or "all")
    finally:
        db.close()
    return templates.TemplateResponse(
        request=request,
        name="section_docs.html",
        context={
            "sections": SECTIONS_REGISTRY,
            "current_sec": sec,
            "snap": snap,
            "discrepancies": snap.get("discrepancies", []),
            "cross_v": ctx_r.get("cross_v") or {},
            "days": days or "all",
            "user_role": user.get("role", "admin") if isinstance(user, dict) else "admin",
            "user_name": user.get("username", "admin") if isinstance(user, dict) else "admin",
        },
    )


@app.get("/export_pdf", dependencies=[Depends(verify_dashboard_access)])
async def export_pdf_report(days: str = "all", date_from: str = "", date_to: str = "", show_archived: bool = False):
    db = SessionLocal()
    try:
        ctx = await _compute_period_context_for_report(db, days=days, date_from=date_from, date_to=date_to, show_archived=show_archived)
        pdf_bytes = await asyncio.to_thread(build_executive_pdf_report, db, ctx)
    finally:
        db.close()
    safe_tag = re.sub(r"[^a-zA-Z0-9_-]", "_", str(ctx.get("period_tag") or "all"))
    fname = f"SPV_Analytics_Report_{safe_tag}_{datetime.now().strftime('%Y%m%d')}.pdf"
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.get("/report", response_class=HTMLResponse)
async def executive_report_page(request: Request, days: str = "all", date_from: str = "", date_to: str = "", show_archived: bool = False, user = Depends(verify_dashboard_access)):
    db = SessionLocal()
    try:
        ctx = await _compute_period_context_for_report(db, days=days, date_from=date_from, date_to=date_to, show_archived=show_archived)
        sc = get_latest_self_check(db) or {}
        sh = get_latest_system_health(db) or {}
        rg = get_roi_guard_state(db) or {}
        disc = await asyncio.to_thread(run_cross_section_discrepancy_audit, db, True)
        raw_journal = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True) or []
        cdp_snap = load_compressed_snapshot(db, "metrika_cdp_sync_status", "global", "last", as_json=True) or {}
    finally:
        db.close()

    kpi = ctx["kpi"]
    ds = ctx["direct_summary"]
    seo = ctx["seo_summary"]
    no_ad = ctx["no_ad"]
    entities = ctx["entities"]
    ct = ctx.get("calltracking_summary") or {}
    c8 = ct.get("calls_800") or {}
    ml = ctx.get("ml_status") or {}
    cross_v = ctx.get("cross_v") or {}
    df_dt, dt_dt = ctx.get("df_dt"), ctx.get("dt_dt")

    ops_rows = []
    if isinstance(raw_journal, list):
        for op in reversed(raw_journal):
            if not isinstance(op, dict):
                continue
            ts_s = str(op.get("ts") or "")
            in_p = True
            if (df_dt or dt_dt) and ts_s:
                try:
                    op_dt = datetime.strptime(ts_s[:19], "%Y-%m-%d %H:%M:%S")
                    if df_dt and op_dt < df_dt:
                        in_p = False
                    if dt_dt and op_dt > dt_dt:
                        in_p = False
                except Exception:
                    pass
            if in_p:
                ops_rows.append(op)
                if len(ops_rows) >= 24:
                    break

    total_leads = int(kpi.get("leads") or 0)
    tier1_cnt = sum(1 for e in entities if "1 ур" in str(e.get("lead_tier") or ""))
    tier2_cnt = sum(1 for e in entities if "2 ур" in str(e.get("lead_tier") or ""))
    junk_cnt = sum(1 for e in entities if "некачеств" in str(e.get("status") or "").lower())
    junk_pct = round(junk_cnt / total_leads * 100, 1) if total_leads else 0.0

    d_romi = float(ds.get("romi") or 0)
    cr_pct = float(kpi.get("cr") or 0)
    disc_score = int(disc.get("consistency_score") or 100)
    sh_score = int(sh.get("health_score") or 100)
    wasted_30 = int(rg.get("wasted_cost_30d") or 0)
    d_cost = int(ds.get("cost") or 0)
    waste_share = round(wasted_30 / d_cost * 100, 1) if d_cost > 0 else 0.0

    biz_score = 70
    if d_romi >= 100:
        biz_score += 15
    elif d_romi > 0:
        biz_score += 8
    elif d_cost > 0:
        biz_score -= 10
    if cr_pct >= 10:
        biz_score += 8
    elif cr_pct < 5 and total_leads >= 10:
        biz_score -= 8
    if waste_share > 35:
        biz_score -= 12
    elif waste_share > 20:
        biz_score -= 6
    if int(c8.get("unreturned_count") or 0) >= 10:
        biz_score -= 7
    biz_score = max(35, min(98, biz_score))
    overall_score = round((biz_score * 0.55) + (disc_score * 0.25) + (sh_score * 0.20))

    if overall_score >= 82:
        verdict_title = "КАЧЕСТВЕННО — Высокая эффективность и согласованность систем"
        verdict_color = "var(--success)"
    elif overall_score >= 65:
        verdict_title = "ХОРОШО С ЗОНАМИ РОСТА — Стабильная работа, есть резерв оптимизации"
        verdict_color = "var(--warn)"
    else:
        verdict_title = "ТРЕБУЕТ ВМЕШАТЕЛЬСТВА — Критические потери или расхождения"
        verdict_color = "var(--danger)"

    verdict_summary = (
        f"За период «{ctx['period_label']}» получено {total_leads} лидов, {kpi.get('deals', 0)} сделок (CR {cr_pct}%), "
        f"выручка {int(kpi.get('revenue') or 0):,} ₽ при расходе Директа {d_cost:,} ₽. "
        f"Перекрёстная сверка блоков: {cross_v.get('checks_passed', 0)}/{cross_v.get('checks_total', 0)} без расхождений."
    ).replace(",", " ")

    pros_list = []
    if int(kpi.get("revenue") or 0) > 0:
        pros_list.append(("Выручка и Pipeline:", f"Закрыто {int(kpi.get('revenue') or 0):,} ₽, в активной работе {int(kpi.get('in_progress') or 0):,} ₽.".replace(",", " ")))
    if d_romi > 0:
        pros_list.append(("Окупаемый Директ:", f"Прямой трафик принес {int(ds.get('revenue') or 0):,} ₽ (ROMI {ds.get('romi', 0)}%).".replace(",", " ")))
    pros_list.append(("Телефония 8-800 без подмены:", f"В аналитике {c8.get('total_vpbx', 0)} звонков ВАТС, расшифровано Whisper {c8.get('transcripts_total', 0)} разговоров."))
    pros_list.append(("Синхронизация CDP и Директ:", f"Выгружено {cdp_snap.get('contacts_uploaded', 0)} контактов и {cdp_snap.get('orders_uploaded', 0)} заказов, PriorityGoals работают."))
    if ml.get("ready"):
        pros_list.append(("Модель SPV-AI обучена:", f"{ml.get('samples_leads', 0)} примеров (OOF {ml.get('oof_accuracy', 0)}%, temporal {ml.get('temporal_acc', 0)}%)."))

    cons_list = []
    if wasted_30 > 0:
        cons_list.append(("Слив 30д (ROI Guard):", f"{wasted_30:,} ₽ расхода на кампаниях без лидов.".replace(",", " ")))
    if junk_pct >= 35:
        cons_list.append(("Высокий % брака CRM:", f"{junk_cnt} из {total_leads} лидов ({junk_pct}%) закрыты как некачественные."))
    if int(c8.get("unreturned_count") or 0) > 0:
        cons_list.append(("Неперезвоненные звонки 8-800:", f"{c8.get('unreturned_count', 0)} пропущенных клиентов ожидают регламента перезвона."))
    if int(no_ad.get("leads") or 0) > int(ds.get("leads") or 0):
        cons_list.append(("Доля лидов без UTM:", f"{no_ad.get('leads', 0)} из {total_leads} обращений (звонки/почта) компенсируются через Метрику и SiteTouch."))
    if not cons_list:
        cons_list.append(("Существенных рисков не найдено:", "Все основные показатели в целевом диапазоне."))

    daily = (ctx.get("global_insights") or {}).get("daily_series") or []
    daily_sl = daily[-30:] if len(daily) > 30 else daily
    camps_top = sorted(
        (ctx.get("campaign_analytics") or {}).items(),
        key=lambda kv: (int(kv[1].get("cost") or 0), int(kv[1].get("revenue") or 0)),
        reverse=True,
    )[:8]
    mgrs_top = (ctx.get("sales_analytics") or {}).get("managers", [])[:8]

    chart_payload = {
        "daily_labels": [str(d.get("date") or "")[5:10] for d in daily_sl],
        "daily_cost": [int(d.get("cost") or 0) for d in daily_sl],
        "daily_rev": [int(d.get("revenue") or 0) for d in daily_sl],
        "daily_leads": [int(d.get("leads") or 0) for d in daily_sl],
        "channel_leads": [int(ds.get("leads") or 0), int(seo.get("leads") or 0), int(no_ad.get("leads") or 0)],
        "camp_labels": [str((cv.get("name") or k))[:20] for k, cv in camps_top],
        "camp_cost": [int(cv.get("cost") or 0) for _, cv in camps_top],
        "camp_rev": [int(cv.get("revenue") or 0) for _, cv in camps_top],
        "mgr_labels": [str(m.get("name") or "Не назначен")[:18] for m in mgrs_top],
        "mgr_leads": [int(m.get("leads") or 0) for m in mgrs_top],
        "mgr_deals": [int(m.get("deals") or 0) for m in mgrs_top],
    }

    return templates.TemplateResponse(
        request=request,
        name="report_executive.html",
        context={
            "period_label": ctx["period_label"],
            "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M"),
            "days_arg": ctx["days_arg"],
            "date_from": ctx["date_from"],
            "date_to": ctx["date_to"],
            "kpi": kpi,
            "direct_summary": ds,
            "ct": ct,
            "c8": c8,
            "tier1_cnt": tier1_cnt,
            "tier2_cnt": tier2_cnt,
            "junk_cnt": junk_cnt,
            "overall_score": overall_score,
            "verdict_title": verdict_title,
            "verdict_color": verdict_color,
            "verdict_summary": verdict_summary,
            "cross_v": cross_v,
            "disc": disc,
            "sc": sc,
            "ops_rows": ops_rows,
            "pros_list": pros_list,
            "cons_list": cons_list,
            "chart_payload": chart_payload,
        },
    )


@app.get("/export_docx", dependencies=[Depends(verify_dashboard_access)])
async def export_docx_report(days: str = "all", date_from: str = "", date_to: str = "", show_archived: bool = False):
    db = SessionLocal()
    try:
        ctx = await _compute_period_context_for_report(db, days=days, date_from=date_from, date_to=date_to, show_archived=show_archived)
        docx_bytes = await asyncio.to_thread(build_executive_docx_report, db, ctx)
    finally:
        db.close()
    safe_tag = re.sub(r"[^a-zA-Z0-9_-]", "_", str(ctx.get("period_tag") or "all"))
    fname = f"SPV_Analytics_Report_{safe_tag}_{datetime.now().strftime('%Y%m%d')}.docx"
    return Response(
        content=docx_bytes,
        media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.get("/api/site-audit", dependencies=[Depends(verify_dashboard_access)])
async def api_get_site_audit():
    def _work():
        db = SessionLocal()
        try:
            return get_site_audit_dashboard_data(db)
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.get("/api/site-audit/status", dependencies=[Depends(verify_dashboard_access)])
async def api_site_audit_status():
    return JSONResponse({"ok": True, "progress": get_crawl_progress()})


@app.post("/api/site-audit/run", dependencies=[Depends(require_admin)])
async def api_run_site_audit(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    prog = get_crawl_progress()
    if prog.get("running"):
        return JSONResponse({"ok": False, "error": "Краулинг уже выполняется", "progress": prog})

    max_p = body.get("max_pages")
    run_ap = body.get("run_autopilot", True)

    def _bg():
        _db = SessionLocal()
        try:
            run_full_site_audit(
                _db,
                trigger="manual",
                max_pages_override=int(max_p) if max_p else None,
                run_autopilot=bool(run_ap),
            )
        finally:
            _db.close()

    th = threading.Thread(target=_bg, daemon=True, name="site_auditor_crawl")
    th.start()
    return JSONResponse({"ok": True, "started": True, "progress": get_crawl_progress()})


@app.post("/api/site-audit/config", dependencies=[Depends(require_admin)])
async def api_config_site_audit(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    def _work():
        db = SessionLocal()
        try:
            cfg = save_site_audit_config(db, body)
            return {"ok": True, "config": cfg}
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/site-audit/apply-direct", dependencies=[Depends(require_admin)])
async def api_apply_direct_site_fix(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    def _work():
        db = SessionLocal()
        try:
            return apply_direct_site_fix(db, body)
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/site-audit/rollback", dependencies=[Depends(require_admin)])
async def api_rollback_direct_site_fix(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        pass
    rb_id = str(body.get("rollback_id") or "").strip()
    def _work():
        db = SessionLocal()
        try:
            return rollback_direct_site_fix(db, rb_id)
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


@app.post("/api/site-audit/brain-control", dependencies=[Depends(require_admin)])
async def api_site_audit_brain_control():
    def _work():
        db = SessionLocal()
        try:
            brain = run_autonomous_brain_cycle(db, trigger="site_audit_master", include_live=True, force_self_check=True)
            health = get_latest_system_health(db)
            return {"ok": True, "brain": brain, "system_health": health}
        finally:
            db.close()
    return JSONResponse(await asyncio.to_thread(_work))


async def site_crawler_scheduler():
    await asyncio.sleep(25)
    while True:
        try:
            def _check():
                _db = SessionLocal()
                try:
                    touch_worker_heartbeat("site_crawler", _db)
                    return should_run_scheduled_crawl(_db)
                finally:
                    _db.close()
            due, slot_key = await asyncio.to_thread(_check)
            if due:
                def _run():
                    _db = SessionLocal()
                    try:
                        return run_full_site_audit(_db, trigger="scheduled", slot_key=slot_key, run_autopilot=True)
                    finally:
                        _db.close()
                await asyncio.to_thread(_run)
        except Exception as e:
            logger.error(f"site_crawler_scheduler: {e}")
        await asyncio.sleep(60)


async def hourly_self_check_worker():
    await asyncio.sleep(75)
    while True:
        try:
            def _run_hourly_check():
                _db = SessionLocal()
                try:
                    sc = run_system_self_check(_db, auto_heal=True, days_window=90, trigger="hourly")
                    touch_worker_heartbeat("hourly_self_check", _db)
                    sh = run_full_system_scan(_db, include_live_probes=True, triggered_by="hourly_self_check")
                    return sc, sh
                finally:
                    _db.close()

            _sc, _sh = await asyncio.to_thread(_run_hourly_check)
            _acts = (_sc or {}).get("action_items") or []
            _healed = (_sc or {}).get("healed_actions") or []
            if _acts or _healed:
                logger.info(
                    f"hourly_self_check: status={(_sc or {}).get('overall_status')} "
                    f"score={(_sc or {}).get('overall_score')} healed={len(_healed)} "
                    f"action_items={len(_acts)} health={(_sh or {}).get('light')}"
                )
        except Exception as e:
            logger.error(f"hourly_self_check_worker: {e}")
        await asyncio.sleep(3600)


@app.on_event("startup")
async def _startup_tasks():
    await reset_stuck()
    asyncio.create_task(queue_worker())
    asyncio.create_task(reconcile())
    asyncio.create_task(auto_sync_direct())
    asyncio.create_task(hourly_self_check_worker())
    asyncio.create_task(site_crawler_scheduler())
