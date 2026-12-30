import os
import re
import time
import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
import httpx
from sqlalchemy import text

from app.database import (
    Event, DirectCampaign, DirectStat, WebhookQueue, SiteTouch, MangoCall,
    CompressedSnapshot, save_compressed_snapshot, load_compressed_snapshot,
)
from app.local_ai import get_ml_bundle, get_ml_public_status
from app.self_check import get_latest_self_check
from app.ai_ops_bus import run_ai_system_diagnostics

logger = logging.getLogger(__name__)

_PROCESS_STARTED_AT = time.time()
_WORKER_HEARTBEATS = {}
_LAST_LIVE_SCAN_TS = 0.0
_SCAN_SNAPSHOT_KIND = "system_health_scan"
_HISTORY_SNAPSHOT_KIND = "system_health_history"


def _now_ru() -> str:
    return (datetime.utcnow() + timedelta(hours=3)).strftime("%d.%m.%Y %H:%M:%S")


def touch_worker_heartbeat(worker_name: str, db=None, extra: dict = None):
    now_ts = time.time()
    rec = {
        "worker": worker_name,
        "ts": now_ts,
        "at": _now_ru(),
        "extra": extra or {},
    }
    _WORKER_HEARTBEATS[worker_name] = rec
    if db is not None:
        try:
            cur = load_compressed_snapshot(db, "worker_heartbeat", "global", "latest", as_json=True)
            if not isinstance(cur, dict):
                cur = {}
            cur[worker_name] = rec
            save_compressed_snapshot(db, "worker_heartbeat", "global", "latest", cur)
        except Exception:
            pass


def _probe_direct_live() -> dict:
    t0 = time.time()
    try:
        from app.direct_api import get_direct_token
        tok = get_direct_token()
    except Exception as ex:
        return {"ok": False, "light": "red", "latency_ms": 0, "error": f"Ошибка модуля токена: {ex}"}
    if not tok:
        return {"ok": False, "light": "red", "latency_ms": 0, "error": "Не задан OAuth-токен Яндекс.Директа"}

    hdr = {"Authorization": f"Bearer {tok}", "Accept-Language": "ru"}
    try:
        with httpx.Client(timeout=6.0) as cl:
            rc = cl.post(
                "https://api.direct.yandex.com/json/v5/campaigns",
                headers=hdr,
                json={
                    "method": "get",
                    "params": {
                        "SelectionCriteria": {"States": ["ON", "SUSPENDED"]},
                        "FieldNames": ["Id", "Name", "State", "Status", "StatusClarification", "DailyBudget"],
                        "TextCampaignFieldNames": ["BiddingStrategy", "CounterIds"],
                    },
                },
            )
            if rc.status_code != 200:
                return {"ok": False, "light": "red", "latency_ms": int((time.time() - t0) * 1000), "error": f"Direct API HTTP {rc.status_code}"}
            dc = rc.json()
            if "error" in dc:
                err = dc["error"]
                return {"ok": False, "light": "red", "latency_ms": int((time.time() - t0) * 1000), "error": f"Direct API {err.get('error_code')}: {err.get('error_string')}"}

            camps = (dc.get("result") or {}).get("Campaigns") or []
            on_camps = [c for c in camps if c.get("State") == "ON"]
            on_ids = [int(c["Id"]) for c in on_camps]

            ads = []
            if on_ids:
                ra = cl.post(
                    "https://api.direct.yandex.com/json/v5/ads",
                    headers=hdr,
                    json={
                        "method": "get",
                        "params": {
                            "SelectionCriteria": {"CampaignIds": on_ids[:10]},
                            "FieldNames": ["Id", "CampaignId", "State", "Status"],
                            "TextAdFieldNames": ["Href", "SitelinkSetId", "BusinessId", "AdImageHash"],
                            "Page": {"Limit": 200},
                        },
                    },
                )
                if ra.status_code == 200:
                    ads = ((ra.json().get("result") or {}).get("Ads")) or []

            weekly_sum = 0
            cpa_risks = 0
            for c in on_camps:
                bs = ((c.get("TextCampaign") or {}).get("BiddingStrategy")) or {}
                s_bs = bs.get("Search") or {}
                if not s_bs or s_bs.get("BiddingStrategyType") == "SERVING_OFF":
                    s_bs = bs.get("Network") or s_bs
                wl = 0
                for bk in ("WbMaximumClicks", "AverageCpa", "PayForConversion", "AverageCpc", "AverageCpaMultipleGoals"):
                    if isinstance(s_bs.get(bk), dict):
                        wl = round((s_bs[bk].get("WeeklySpendLimit") or 0) / 1_000_000)
                        cpa_v = round((s_bs[bk].get("AverageCpa") or 0) / 1_000_000)
                        if wl and cpa_v and cpa_v > wl * 0.45:
                            cpa_risks += 1
                        break
                if not wl and c.get("DailyBudget"):
                    wl = round((c["DailyBudget"].get("Amount") or 0) / 1_000_000) * 7
                weekly_sum += wl

            rejected_ads = sum(1 for a in ads if (a.get("Status") or "").upper() in ("REJECTED", "DISAPPROVED"))
            moderation_ads = sum(1 for a in ads if (a.get("Status") or "").upper() == "MODERATION")
            target_cid = int(os.getenv("METRIKA_COUNTER_ID") or 103802181)
            wrong_counters = 0
            rsya_cids = set()
            retarg_cids = []
            for c in on_camps:
                tc = c.get("TextCampaign") or {}
                ctrs = [int(x) for x in ((tc.get("CounterIds") or {}).get("Items") or [])]
                if ctrs != [target_cid]:
                    wrong_counters += 1
                bs = tc.get("BiddingStrategy") or {}
                if "рся" in (c.get("Name") or "").lower() or ((bs.get("Search") or {}).get("BiddingStrategyType") == "SERVING_OFF"):
                    rsya_cids.add(int(c["Id"]))
                    if "ретарг" in (c.get("Name") or "").lower():
                        retarg_cids.append(int(c["Id"]))

            bad_utm_ads = 0
            pipe_utm_ads = 0
            no_sl_ads = 0
            rsya_no_img = 0
            sl_ids = set()
            probe_urls = {}
            for a in ads:
                if (a.get("State") or "") != "ON":
                    continue
                ta = a.get("TextAd") or {}
                href = ta.get("Href") or ""
                if "|" in href:
                    pipe_utm_ads += 1
                if "utm_campaign={campaign_id}" not in href or "elama" in href.lower() or "|" in href:
                    bad_utm_ads += 1
                if not ta.get("SitelinkSetId"):
                    no_sl_ads += 1
                else:
                    sl_ids.add(int(ta["SitelinkSetId"]))
                if int(a.get("CampaignId") or 0) in rsya_cids and not ta.get("AdImageHash"):
                    rsya_no_img += 1
                if href.startswith("http") and len(probe_urls) < 6:
                    probe_urls[href.split("?")[0]] = (int(a.get("CampaignId") or target_cid), href)

            bad_sitelinks = 0
            if sl_ids:
                rsl = cl.post(
                    "https://api.direct.yandex.com/json/v5/sitelinks",
                    headers=hdr,
                    json={"method": "get", "params": {"SelectionCriteria": {"Ids": sorted(sl_ids)[:50]}, "FieldNames": ["Id", "Sitelinks"]}},
                )
                if rsl.status_code == 200:
                    for ss in ((rsl.json().get("result") or {}).get("SitelinksSets") or []):
                        for sl in (ss.get("Sitelinks") or []):
                            sh = sl.get("Href") or ""
                            if "|" in sh or "elama" in sh.lower() or "utm_campaign={campaign_id}" not in sh:
                                bad_sitelinks += 1

            rsya_no_retarg = 0
            if retarg_cids:
                rat = cl.post(
                    "https://api.direct.yandex.com/json/v5/audiencetargets",
                    headers=hdr,
                    json={"method": "get", "params": {"SelectionCriteria": {"CampaignIds": retarg_cids}, "FieldNames": ["Id", "CampaignId", "State"]}},
                )
                if rat.status_code == 200:
                    at_items = [x for x in (((rat.json().get("result") or {}).get("AudienceTargets")) or []) if x.get("State") == "ON"]
                    at_by_c = {int(x.get("CampaignId") or 0) for x in at_items}
                    rsya_no_retarg = sum(1 for rcid in retarg_cids if rcid not in at_by_c)

            rarely_served_groups = 0
            draft_groups = 0
            rarely_served_names = []
            if on_ids:
                rag = cl.post(
                    "https://api.direct.yandex.com/json/v5/adgroups",
                    headers=hdr,
                    json={
                        "method": "get",
                        "params": {
                            "SelectionCriteria": {"CampaignIds": on_ids[:10]},
                            "FieldNames": ["Id", "CampaignId", "Name", "Status", "ServingStatus"],
                            "Page": {"Limit": 200},
                        },
                    },
                )
                if rag.status_code == 200:
                    for ag in ((rag.json().get("result") or {}).get("AdGroups") or []):
                        st_ag = (ag.get("Status") or "").upper()
                        ss_ag = (ag.get("ServingStatus") or "").upper()
                        if st_ag == "DRAFT":
                            draft_groups += 1
                        elif ss_ag == "RARELY_SERVED" and st_ag != "ARCHIVED":
                            rarely_served_groups += 1
                            if len(rarely_served_names) < 4:
                                rarely_served_names.append(ag.get("Name") or str(ag.get("Id")))

            blocked_urls = []
            no_metrika_urls = []
            utm_stripped_urls = []
            no_form_urls = []
            for _base, (_pcid, _raw_u) in probe_urls.items():
                tu = (_raw_u.replace("{campaign_id}", str(_pcid))
                            .replace("{gbid}", "111").replace("{adgroup_id}", "111").replace("{ad_id}", "222")
                            .replace("{phrase_id}", "333").replace("{source_type}", "search").replace("{source}", "none")
                            .replace("{device_type}", "desktop").replace("{position_type}", "premium")
                            .replace("{position}", "1").replace("{region_id}", "213").replace("{match_type}", "exact")
                            .replace("{keyword}", "test"))
                try:
                    ru_http = cl.get(tu, follow_redirects=True, timeout=5.0)
                    html_txt = ru_http.text or ""
                    html_low = html_txt.lower()
                    is_waf_stub = len(html_txt) < 2000 or any(w in html_low for w in ("доступ запрещ", "403 forbidden", "attention required", "cloudflare", "request blocked"))
                    if ru_http.status_code >= 400 or is_waf_stub:
                        blocked_urls.append(f"HTTP {ru_http.status_code} ({_base[:45]})")
                    else:
                        if "utm_campaign=" not in str(ru_http.url):
                            utm_stripped_urls.append(_base[:45])
                        if str(target_cid) not in html_txt:
                            no_metrika_urls.append(_base[:45])
                        if not any(m in html_low for m in ("<form", "wpcf7", "запросить кп", "получить кп", "оставить заявку", "консультац", "callback")):
                            no_form_urls.append(_base[:45])
                except Exception:
                    pass

            return {
                "ok": True,
                "latency_ms": int((time.time() - t0) * 1000),
                "on_count": len(on_camps),
                "total_count": len(camps),
                "weekly_sum": weekly_sum,
                "ads_count": len(ads),
                "rejected_ads": rejected_ads,
                "moderation_ads": moderation_ads,
                "bad_utm_ads": bad_utm_ads,
                "pipe_utm_ads": pipe_utm_ads,
                "bad_sitelinks": bad_sitelinks,
                "wrong_counters": wrong_counters,
                "rsya_no_img": rsya_no_img,
                "rsya_no_retarg": rsya_no_retarg,
                "rarely_served_groups": rarely_served_groups,
                "rarely_served_names": rarely_served_names,
                "draft_groups": draft_groups,
                "blocked_urls": blocked_urls,
                "no_metrika_urls": no_metrika_urls,
                "utm_stripped_urls": utm_stripped_urls,
                "no_form_urls": no_form_urls,
                "no_sl_ads": no_sl_ads,
                "cpa_risks": cpa_risks,
            }
    except Exception as ex:
        return {"ok": False, "light": "red", "latency_ms": int((time.time() - t0) * 1000), "error": f"Сетевой сбой Директа: {type(ex).__name__}"}


def _probe_bitrix_live() -> dict:
    t0 = time.time()
    wh = (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").strip().rstrip("/")
    if not wh:
        return {"ok": False, "latency_ms": 0, "error": "Не задан BITRIX24_INCOMING_WEBHOOK"}
    try:
        with httpx.Client(timeout=6.0) as cl:
            r = cl.post(f"{wh}/crm.lead.list.json", json={"select": ["ID", "DATE_CREATE"], "order": {"ID": "DESC"}, "start": 0})
            if r.status_code != 200:
                return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Bitrix24 HTTP {r.status_code}"}
            data = r.json()
            if "error" in data:
                return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Bitrix24 error: {data.get('error_description') or data.get('error')}"}

            cutoff_7d = (datetime.utcnow() + timedelta(hours=3) - timedelta(days=7)).strftime("%Y-%m-%dT00:00:00+03:00")
            rd = cl.post(
                f"{wh}/crm.deal.list.json",
                json={"filter": {">DATE_CREATE": cutoff_7d}, "select": ["ID", "TITLE", "LEAD_ID", "CONTACT_ID", "COMPANY_ID"]},
            )
            recent_deals = (rd.json().get("result") or []) if rd.status_code == 200 else []
            recent_no_lead = [d for d in recent_deals if str(d.get("LEAD_ID") or "").strip() in ("", "0") and (str(d.get("CONTACT_ID") or "") not in ("", "0") or str(d.get("COMPANY_ID") or "") not in ("", "0"))]

            return {
                "ok": True,
                "latency_ms": int((time.time() - t0) * 1000),
                "total_leads_crm": data.get("total"),
                "recent_deals_7d": len(recent_deals),
                "recent_deals_no_lead": len(recent_no_lead),
            }
    except Exception as ex:
        return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Сетевой сбой Bitrix24: {type(ex).__name__}"}


def _probe_metrika_live() -> dict:
    t0 = time.time()
    token = os.getenv("YANDEX_OAUTH_TOKEN") or ""
    counter_id = os.getenv("METRIKA_COUNTER_ID") or ""
    if not token or not counter_id:
        return {"ok": False, "latency_ms": 0, "error": "Не заданы YANDEX_OAUTH_TOKEN или METRIKA_COUNTER_ID"}
    try:
        with httpx.Client(timeout=6.0) as cl:
            r = cl.get(
                f"https://api-metrika.yandex.net/management/v1/counter/{counter_id}",
                headers={"Authorization": f"OAuth {token}"},
            )
            if r.status_code != 200:
                return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Метрика API HTTP {r.status_code}"}
            cnt = (r.json() or {}).get("counter") or {}
            return {
                "ok": True,
                "latency_ms": int((time.time() - t0) * 1000),
                "counter_id": str(counter_id),
                "status": cnt.get("status") or "Active",
                "code_status": cnt.get("code_status") or "",
            }
    except Exception as ex:
        return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Сетевой сбой Метрики: {type(ex).__name__}"}


def _probe_wp_live() -> dict:
    t0 = time.time()
    wp_url = os.getenv("MA_WP_PULL_URL", "https://example-clinic.ru/wp-admin/admin-ajax.php")
    wp_secret = os.getenv("MA_WP_TOUCH_SECRET", "")
    try:
        with httpx.Client(timeout=6.0) as cl:
            r = cl.get(wp_url, params={"action": "ma_touches", "secret": wp_secret, "after_id": 999999999})
            if r.status_code != 200:
                return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"WP ma_touches HTTP {r.status_code}"}
            data = r.json()
            if isinstance(data, dict) and data.get("error"):
                return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"WP ошибка: {data.get('error')}"}
            return {"ok": True, "latency_ms": int((time.time() - t0) * 1000)}
    except Exception as ex:
        return {"ok": False, "latency_ms": int((time.time() - t0) * 1000), "error": f"Сайт не отвечает: {type(ex).__name__}"}


def _parse_ev_dt(s: str):
    if not s:
        return None
    for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(str(s)[:19], fmt)
        except Exception:
            pass
    return None


def _build_ai_correlation(contours: list, metrics: dict) -> dict:
    reds = [c for c in contours if c["light"] == "red"]
    yellows = [c for c in contours if c["light"] == "yellow"]
    defects = []
    for c in contours:
        for d in c.get("defects") or []:
            defects.append({
                "contour_id": c["id"],
                "contour_name": c["name"],
                "severity": d.get("severity", "warn"),
                "title": d.get("title", ""),
                "fix": d.get("fix", ""),
            })
    defects.sort(key=lambda x: 0 if x["severity"] == "crit" else 1)

    c_map = {c["id"]: c for c in contours}
    correlations = []
    if c_map.get("yandex_metrika", {}).get("light") == "red" and c_map.get("yandex_direct", {}).get("light") != "red":
        correlations.append("Потеря связи с Яндекс.Метрикой приведёт к остановке отправки офлайн-конверсий и деградации автостратегий CPA в Директе.")
    if c_map.get("site_touches", {}).get("light") == "red":
        correlations.append("Сбой перехватчика тачей сайта example-clinic.ru вызывает появление «слепых» лидов в Bitrix24 без UTM-меток и ClientID.")
    if c_map.get("bitrix24", {}).get("light") == "red" and c_map.get("workers", {}).get("light") != "red":
        correlations.append("Разрыв API Bitrix24 блокирует обновление стадий лидов и сделок — данные в дашборде перестают обновляться в реальном времени.")
    if metrics.get("ai_accuracy", 100) < 75 and metrics.get("bad_utm_30d", 0) > 0:
        correlations.append("Неэталонные UTM или нераскрытые макросы снижают качество обучающей выборки локальной ML-модели.")

    if reds:
        light = "red"
        label = "Сбой системы"
        headline = f"Критический сбой в {len(reds)} из {len(contours)} контуров ({', '.join(c['name'] for c in reds[:2])})."
        summary = "AI-сканер обнаружил потерю связи или критическую остановку ключевых интеграций. Пока сбой не устранён, данные аналитики или отправка конверсий могут быть неполными."
    elif yellows:
        light = "yellow"
        label = "Есть замечания"
        def _pl(n, forms):
            n = abs(int(n))
            return forms[0] if (n % 10 == 1 and n % 100 != 11) else (forms[1] if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else forms[2])
        headline = f"Все основные API на связи, но AI-сканер выявил {len(defects)} {_pl(len(defects), ('замечание', 'замечания', 'замечаний'))} в {len(yellows)} {_pl(len(yellows), ('узле', 'узлах', 'узлах'))}."
        summary = "Система работает в штатном режиме, но зафиксированы некритичные отклонения (ошибки отдельных целей, точность ИИ или дрейф параметров). Рекомендуется проверить список замечаний ниже."
    else:
        light = "green"
        label = "Система активна"
        headline = "Все 8 контуров системы прошли полную проверку без единого недочёта."
        summary = "БД MySQL, Bitrix24 CRM, Яндекс.Директ (6 мастер-кампаний), Яндекс.Метрика, перехват тачей сайта, фоновые воркеры и локальный ИИ работают синхронно и без ошибок."

    return {
        "light": light,
        "label": label,
        "ai_headline": headline,
        "ai_summary": summary,
        "correlations": correlations,
        "defects": defects,
    }


def run_full_system_scan(db, include_live_probes: bool = True, triggered_by: str = "auto") -> dict:
    global _LAST_LIVE_SCAN_TS
    t0 = time.time()
    now_utc = datetime.utcnow()
    now_msk = now_utc + timedelta(hours=3)
    uptime_sec = time.time() - _PROCESS_STARTED_AT

    # 1. Fast DB probe & metrics extraction
    db_t0 = time.time()
    db_ok = True
    db_err = ""
    counts = {}
    stuck_q = 0
    failed_q_24h = 0
    pending_q = 0
    bad_metrika_20d = 0
    broken_utm_30d = 0
    blind_leads_30d = 0
    recent_leads_30d = 0
    latest_ev_str = "-"
    last_direct_date = "-"
    active_dc_count = 0
    weekly_db_budget = 0
    last_touch_dt = None
    touches_7d = 0
    touches_24h = 0
    direct_clicks_48h = 0
    mango_count = 0
    last_mango_dt = None
    self_check_snap = None
    touches_24h = 0
    direct_clicks_48h = 0
    ml_status = {}
    ai_diag = {}
    wb_snap = {}

    try:
        db.execute(text("SELECT 1"))
        db_ms = int((time.time() - db_t0) * 1000)

        counts["events"] = db.query(Event).count()
        counts["direct_campaigns"] = db.query(DirectCampaign).count()
        counts["direct_stats"] = db.query(DirectStat).count()
        counts["site_touches"] = db.query(SiteTouch).count()
        counts["mango_calls"] = db.query(MangoCall).count()
        mango_count = counts["mango_calls"]

        pending_q = db.query(WebhookQueue).filter(WebhookQueue.status == "pending").count()
        stuck_q = db.query(WebhookQueue).filter(
            WebhookQueue.status == "processing",
            WebhookQueue.created_at < now_utc - timedelta(minutes=10),
        ).count()
        failed_q_24h = db.query(WebhookQueue).filter(
            WebhookQueue.status == "failed",
            WebhookQueue.created_at >= now_utc - timedelta(hours=24),
        ).count()

        cutoff_20 = now_msk - timedelta(days=20)
        cutoff_30 = now_msk - timedelta(days=30)
        seen_lids = set()
        for ev in db.query(Event).order_by(Event.id.desc()).limit(1200).all():
            dt = _parse_ev_dt(ev.time)
            if dt and latest_ev_str == "-":
                latest_ev_str = str(ev.time)
            if ev.metrika_class == "bad" and dt and dt >= cutoff_20:
                bad_metrika_20d += 1
            if ev.entity_type == "Лид" and ev.entity_id not in seen_lids and dt and dt >= cutoff_30:
                seen_lids.add(ev.entity_id)
                recent_leads_30d += 1
                if not ev.utm_campaign and not ev.utm_source:
                    blind_leads_30d += 1
                for v in (ev.utm_campaign, ev.utm_content, ev.utm_term):
                    if v and ("{" in v or "%7b" in v.lower()):
                        broken_utm_30d += 1
                        break

        dcs = db.query(DirectCampaign).all()
        active_dcs = [c for c in dcs if (c.state or "").upper() == "ON"]
        active_dc_count = len(active_dcs)
        weekly_db_budget = sum(int(c.daily_budget or 0) * 7 for c in active_dcs)
        last_stat = db.query(DirectStat).order_by(DirectStat.date.desc()).first()
        if last_stat:
            last_direct_date = str(last_stat.date or "-")

        last_touch = db.query(SiteTouch).order_by(SiteTouch.id.desc()).first()
        if last_touch:
            last_touch_dt = last_touch.created_at
        touches_7d = db.query(SiteTouch).filter(SiteTouch.created_at >= now_utc - timedelta(days=7)).count()
        touches_24h = db.query(SiteTouch).filter(SiteTouch.created_at >= now_utc - timedelta(hours=24)).count()
        d2_str = (now_msk - timedelta(days=1)).strftime("%Y-%m-%d")
        direct_clicks_48h = sum(int(s.clicks or 0) for s in db.query(DirectStat).filter(DirectStat.date >= d2_str).all())

        last_mango = db.query(MangoCall).order_by(MangoCall.call_time.desc()).first()
        if last_mango:
            last_mango_dt = last_mango.call_time

        self_check_snap = get_latest_self_check(db)
        ml_status = get_ml_public_status(get_ml_bundle(db))
        ai_diag = run_ai_system_diagnostics(db, include_live_direct=False)
        wb_snap = load_compressed_snapshot(db, "worker_heartbeat", "global", "latest", as_json=True) or {}
    except Exception as ex:
        db_ok = False
        db_ms = int((time.time() - db_t0) * 1000)
        db_err = f"{type(ex).__name__}: {ex}"

    # 2. Parallel live API probes (stateless, no DB session passed)
    live = {}
    if include_live_probes:
        with ThreadPoolExecutor(max_workers=4) as pool:
            f_dir = pool.submit(_probe_direct_live)
            f_b24 = pool.submit(_probe_bitrix_live)
            f_met = pool.submit(_probe_metrika_live)
            f_wp = pool.submit(_probe_wp_live)
            live["direct"] = f_dir.result()
            live["bitrix"] = f_b24.result()
            live["metrika"] = f_met.result()
            live["wp"] = f_wp.result()
        _LAST_LIVE_SCAN_TS = time.time()

    contours = []

    # C1: Database
    c1_def = []
    if not db_ok:
        c1_light, c1_score = "red", 0
        c1_sum = f"Ошибка БД MySQL: {db_err[:120]}"
        c1_def.append({"severity": "crit", "title": "Нет связи с базой данных MySQL", "fix": "Проверьте контейнер ma_db (`docker compose ps` и логи `docker compose logs db`)."})
    elif db_ms >= 350:
        c1_light, c1_score = "yellow", 78
        c1_sum = f"Замедленный отклик БД ({db_ms} мс) • Событий: {counts.get('events', 0)}"
        c1_def.append({"severity": "warn", "title": f"Повышенная задержка MySQL ({db_ms} мс)", "fix": "Проверьте нагрузку диска или блокировки таблиц."})
    else:
        c1_light, c1_score = "green", 100
        c1_sum = f"MySQL активна ({db_ms} мс) • Событий: {counts.get('events', 0)}, тачей: {counts.get('site_touches', 0)}"
    contours.append({"id": "database", "name": "База данных MySQL", "light": c1_light, "score": c1_score, "latency_ms": db_ms, "summary": c1_sum, "details": [f"Таблицы: events={counts.get('events',0)}, direct_stats={counts.get('direct_stats',0)}, touches={counts.get('site_touches',0)}"], "defects": c1_def})

    # C2: Yandex.Direct
    ld = live.get("direct")
    c2_def, c2_det = [], []
    if ld is not None:
        d_ms = ld.get("latency_ms", 0)
        if not ld.get("ok"):
            c2_light, c2_score = "red", 10
            c2_sum = ld.get("error") or "Нет связи с Яндекс.Директ API"
            c2_def.append({"severity": "crit", "title": c2_sum, "fix": "Проверьте OAuth-токен Директа в .env и доступность api.direct.yandex.com."})
        else:
            on_c = ld.get("on_count", 0)
            rej = ld.get("rejected_ads", 0)
            mod = ld.get("moderation_ads", 0)
            wsum = ld.get("weekly_sum", 0)
            bad_u = ld.get("bad_utm_ads", 0)
            no_sl = ld.get("no_sl_ads", 0)
            cpa_r = ld.get("cpa_risks", 0)
            rg_pre = load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True) or {}
            rgs_pre = rg_pre.get("summary") or {}
            roi_capped = (
                wsum <= 36500
                and on_c in (5, 6)
                and bool(rgs_pre.get("enabled", True))
                and (int(rgs_pre.get("leads_30d") or 0) == 0 or int(rgs_pre.get("wasted_cost_30d") or 0) > 0)
            )
            budget_err = (wsum > 36500) or (abs(wsum - 35000) > 1500 and not roi_capped)
            c2_det.append(f"Кампаний ON: {on_c} • Объявлений: {ld.get('ads_count', 0)} • Недельный лимит: {wsum:,} ₽/нед".replace(",", " "))
            if roi_capped and wsum < 33500:
                c2_det.append(f"Лимит снижен ROI Guard ({wsum:,} / 35 000 ₽ макс) до накопления лидов CRM".replace(",", " "))
            pipe_u = ld.get("pipe_utm_ads", 0)
            bad_sl_c = ld.get("bad_sitelinks", 0)
            w_cnt = ld.get("wrong_counters", 0)
            r_noimg = ld.get("rsya_no_img", 0)
            r_noret = ld.get("rsya_no_retarg", 0)
            blk_u = ld.get("blocked_urls") or []
            nom_u = ld.get("no_metrika_urls") or []
            strip_u = ld.get("utm_stripped_urls") or []
            noform_u = ld.get("no_form_urls") or []
            rare_g = ld.get("rarely_served_groups", 0)
            rare_names = ld.get("rarely_served_names") or []
            draft_g = ld.get("draft_groups", 0)
            if on_c == 0:
                c2_light, c2_score = "red", 20
                c2_sum = "В Яндекс.Директе 0 активных кампаний (State=ON)"
                c2_def.append({"severity": "crit", "title": "Все рекламные кампании остановлены", "fix": "Включите 6 мастер-кампаний в Директе или проверьте баланс аккаунта."})
            elif blk_u or pipe_u > 0:
                c2_light, c2_score = "red", 15
                c2_sum = f"КРИТИЧНО: Ссылки объявлений отдают 403/заглушку ({len(blk_u)}) или содержат '|' ({pipe_u})"
                c2_def.append({"severity": "crit", "title": f"Блокировка переходов с рекламы: ошибок/заглушек={len(blk_u)}, '|' в URL={pipe_u}", "fix": f"Срочно замените '|' на '-' в Href объявлений/быстрых ссылок и проверьте URL: {', '.join(blk_u[:3])}"})
            elif rej > 0 or mod > 0 or bad_u > 0 or no_sl > 0 or budget_err or cpa_r > 0 or on_c > 8 or bad_sl_c > 0 or w_cnt > 0 or r_noimg > 0 or r_noret > 0 or nom_u or strip_u or noform_u or rare_g > 0 or draft_g > 0:
                c2_light = "yellow"
                c2_score = 78
                if rej:
                    c2_def.append({"severity": "warn", "title": f"Отклонено модерацией объявлений: {rej}", "fix": "Проверьте причины отклонения в Директ Про и поправьте тексты/документы."})
                if mod:
                    c2_def.append({"severity": "warn", "title": f"На модерации объявлений: {mod}", "fix": "Ожидайте завершения модерации Яндекса."})
                if bad_u or no_sl or bad_sl_c:
                    c2_def.append({"severity": "warn", "title": f"Проблемы UTM/ссылок: объявл.={bad_u}, быстр.ссылки={bad_sl_c}, без БС={no_sl}", "fix": "Проверьте ссылки объявлений и быстрых ссылок (без '|', с utm_campaign={campaign_id})."})
                if w_cnt:
                    c2_def.append({"severity": "warn", "title": f"В {w_cnt} кампаниях некорректный счётчик Метрики (нужен только основной)", "fix": "Оставьте на кампаниях только основной счётчик Метрики."})
                if r_noimg or r_noret:
                    c2_def.append({"severity": "warn", "title": f"Проблемы РСЯ: без картинок={r_noimg}, ретарг. без аудитории={r_noret}", "fix": "Прикрепите изображения REGULAR и сегмент ретаргетинга в РСЯ."})
                if nom_u:
                    c2_def.append({"severity": "warn", "title": f"На {len(nom_u)} посадочных URL не найден счётчик Метрики", "fix": f"Проверьте код счётчика на страницах: {', '.join(nom_u[:3])}"})
                if strip_u:
                    c2_def.append({"severity": "warn", "title": f"На {len(strip_u)} URL при редиректе теряется utm_campaign", "fix": f"Проверьте правила редиректов для: {', '.join(strip_u[:3])}"})
                if noform_u:
                    c2_def.append({"severity": "warn", "title": f"На {len(noform_u)} посадочных URL не найдены HTML-формы КП/обратной связи", "fix": f"Проверьте верстку и наличие форм захвата на: {', '.join(noform_u[:3])}"})
                if rare_g or draft_g:
                    c2_def.append({"severity": "warn", "title": f"Проблемные группы Директа: RARELY_SERVED={rare_g}, DRAFT={draft_g}", "fix": f"Проверьте группы ({', '.join(rare_names[:3]) or 'см. Директ'}) — пересоберите фразы или удалите черновики."})
                if budget_err:
                    c2_def.append({"severity": "warn", "title": f"Недельный бюджет ({wsum} ₽) отклонился от цели 35 000 ₽", "fix": "Перебалансируйте бюджеты мастер-кампаний ровно на 35 000 ₽/нед."})
                if cpa_r:
                    c2_def.append({"severity": "warn", "title": f"В {cpa_r} кампаниях целевой CPA высок относительно бюджета", "fix": "Снизьте целевой CPA или скорректируйте стратегию."})
                c2_sum = f"API OK ({d_ms} мс) • Активно {on_c} камп., бюджет {wsum:,} ₽/нед, заметок: {len(c2_def)}".replace(",", " ")
            else:
                c2_light, c2_score = "green", 100
                c2_sum = f"API OK ({d_ms} мс) • {on_c} мастер-кампаний, {ld.get('ads_count', 0)} объявл. ACCEPTED, лимит {wsum:,} ₽/нед".replace(",", " ")
    else:
        d_ms = 0
        f_cnt = len(ai_diag.get("findings") or [])
        c2_light = "green" if (active_dc_count > 0 and f_cnt == 0) else ("red" if active_dc_count == 0 else "yellow")
        c2_score = ai_diag.get("health_score", 90)
        c2_sum = f"БД: активных кампаний {active_dc_count}, стат. до {last_direct_date}"
    contours.append({"id": "yandex_direct", "name": "Яндекс.Директ API", "light": c2_light, "score": c2_score, "latency_ms": d_ms, "summary": c2_sum, "details": c2_det, "defects": c2_def})

    # C3: Bitrix24 CRM (+ контроль дисциплины менеджеров из БД и crm_meta)
    from app.self_check import _is_work_stage as _sc_is_work_stage
    unproc_3h_cnt = 0
    tiered_not_work_cnt = 0
    deals_no_lead_45d_cnt = 0
    try:
        _seen_h_lids = set()
        _tier_cut = datetime(2026, 12, 7, 0, 0, 0)
        for _ev in db.query(Event).filter(Event.entity_type == "Лид").order_by(Event.id.desc()).limit(2500).all():
            _eid = str(_ev.entity_id or "")
            if not _eid or _eid in _seen_h_lids:
                continue
            _seen_h_lids.add(_eid)
            _dt_h = _parse_ev_dt(_ev.time)
            if not _dt_h or _dt_h < cutoff_30:
                continue
            _st_l = (_ev.status or "").strip()
            _st_low = _st_l.lower()
            _tier_l = (_ev.lead_tier or "").strip()
            if "не обработан" in _st_low and (now_msk - _dt_h).total_seconds() >= 10800:
                unproc_3h_cnt += 1
            if _dt_h >= _tier_cut and _tier_l and not any(w in _tier_l.lower() for w in ("нецелев", "брак", "спам", "тест")) and not _sc_is_work_stage(_st_l) and not any(w in _st_low for w in ("некачеств", "брак", "спам")):
                tiered_not_work_cnt += 1
        _cm_snap = load_compressed_snapshot(db, "crm_meta", "global", "latest", as_json=True) or {}
        _cut_45 = now_msk - timedelta(days=45)
        for _did, _dm in ((_cm_snap.get("deals") or {}).items()):
            if "lid" in _dm and not (_dm.get("lid") or "").strip():
                _dc_s = (_dm.get("dc") or "")[:19].replace("T", " ")
                try:
                    if _dc_s and datetime.strptime(_dc_s, "%Y-%m-%d %H:%M:%S") >= _cut_45:
                        deals_no_lead_45d_cnt += 1
                except Exception:
                    pass
    except Exception:
        pass

    lb = live.get("bitrix")
    c3_def, c3_det = [], []
    if lb is not None:
        b_ms = lb.get("latency_ms", 0)
        if not lb.get("ok"):
            c3_light, c3_score = "red", 10
            c3_sum = lb.get("error") or "Нет связи с Bitrix24"
            c3_def.append({"severity": "crit", "title": c3_sum, "fix": "Проверьте BITRIX24_INCOMING_WEBHOOK в .env и доступность corp.medal.group."})
        else:
            no_l = lb.get("recent_deals_no_lead", 0)
            c3_det.append(f"Лидов в CRM: {lb.get('total_leads_crm', '-')} • Сделок за 7д: {lb.get('recent_deals_7d', 0)} • Последнее событие в БД: {latest_ev_str}")
            c3_det.append(f"Дисциплина CRM: необработанных >3ч={unproc_3h_cnt}, с тиром не в работе (с 07.12)={tiered_not_work_cnt}, сделок без LEAD_ID (45д)={deals_no_lead_45d_cnt}")
            if no_l > 0:
                c3_def.append({"severity": "warn", "title": f"Найдено {no_l} недавних сделок без LEAD_ID в Bitrix24", "fix": "Напомните менеджерам создавать сделки из лида («Завершить обработку лида → Сделка»)."})
            if unproc_3h_cnt > 0 or tiered_not_work_cnt > 0 or deals_no_lead_45d_cnt > 0:
                c3_def.append({"severity": "warn", "title": f"Дисциплина CRM: лидов >3ч без обработки={unproc_3h_cnt}, с тиром не в работе={tiered_not_work_cnt}, сделок без лида (45д)={deals_no_lead_45d_cnt}", "fix": "Откройте блок «CRM Гигиена (Bitrix24)» ниже и передайте список менеджерам."})
            if c3_def:
                c3_light, c3_score = "yellow", 84
                c3_sum = f"API OK ({b_ms} мс) • Замечаний CRM: {len(c3_def)} (лиды >3ч: {unproc_3h_cnt}, сделки без лида: {max(no_l, deals_no_lead_45d_cnt)})"
            else:
                c3_light, c3_score = "green", 100
                c3_sum = f"API OK ({b_ms} мс) • Лидов в CRM: {lb.get('total_leads_crm', '-')}, связи 7д чистые"
    else:
        b_ms = 0
        c3_det.append(f"Дисциплина CRM: необработанных >3ч={unproc_3h_cnt}, с тиром не в работе (с 07.12)={tiered_not_work_cnt}, сделок без LEAD_ID (45д)={deals_no_lead_45d_cnt}")
        if unproc_3h_cnt > 0 or tiered_not_work_cnt > 0:
            c3_light, c3_score = "yellow", 88
            c3_def.append({"severity": "warn", "title": f"Задержанные лиды в CRM: >3ч={unproc_3h_cnt}, с тиром не в работе={tiered_not_work_cnt}", "fix": "Проверьте список менеджеров в блоке «CRM Гигиена (Bitrix24)»."})
        else:
            c3_light, c3_score = "green", 95
        c3_sum = f"Последнее событие CRM в БД: {latest_ev_str}"
    contours.append({"id": "bitrix24", "name": "Bitrix24 CRM", "light": c3_light, "score": c3_score, "latency_ms": b_ms, "summary": c3_sum, "details": c3_det, "defects": c3_def})

    # C4: Yandex.Metrika
    lm = live.get("metrika")
    c4_def, c4_det = [], []
    if lm is not None:
        m_ms = lm.get("latency_ms", 0)
        if not lm.get("ok"):
            c4_light, c4_score = "red", 10
            c4_sum = lm.get("error") or "Нет связи с Яндекс.Метрикой"
            c4_def.append({"severity": "crit", "title": c4_sum, "fix": "Проверьте YANDEX_OAUTH_TOKEN и METRIKA_COUNTER_ID в .env."})
        elif bad_metrika_20d > 0:
            c4_light, c4_score = "yellow", max(65, 100 - bad_metrika_20d * 5)
            c4_sum = f"Счётчик #{lm.get('counter_id')} OK ({m_ms} мс) • Ошибок отправки целей (<20д): {bad_metrika_20d}"
            c4_def.append({"severity": "warn", "title": f"Есть {bad_metrika_20d} ошибок отправки офлайн-конверсий за 20 дней", "fix": "Запустите Самопроверку (self_check) для повторной отправки или проверьте формат ClientID."})
        else:
            c4_light, c4_score = "green", 100
            c4_sum = f"Счётчик #{lm.get('counter_id')} активен ({m_ms} мс) • Ошибок отправки (<20д): 0"
        _cs = lm.get('code_status') or lm.get('status') or '-'
        if _cs == 'CS_ERR_UNKNOWN':
            _cs = 'не перепроверялся (визиты поступают)'
        c4_det.append(f"Статус кода счётчика: {_cs} • Ошибок за 20д: {bad_metrika_20d}")
    else:
        m_ms = 0
        c4_light = "yellow" if bad_metrika_20d > 0 else "green"
        c4_score = max(65, 100 - bad_metrika_20d * 5)
        c4_sum = f"Ошибок отправки в Метрику (<20д): {bad_metrika_20d}"
    contours.append({"id": "yandex_metrika", "name": "Яндекс.Метрика и Цели", "light": c4_light, "score": c4_score, "latency_ms": m_ms, "summary": c4_sum, "details": c4_det, "defects": c4_def})

    # C5: WordPress Site Touches & UTM Quality
    lw = live.get("wp")
    c5_def, c5_det = [], []
    w_ms = (lw or {}).get("latency_ms", 0)
    blind_pct = round(blind_leads_30d / recent_leads_30d * 100, 1) if recent_leads_30d else 0.0
    c5_det.append(f"Тачей с сайта за 7д: {touches_7d} • Лидов 30д: {recent_leads_30d} (без UTM: {blind_pct}%) • Битых макросов: {broken_utm_30d}")
    if lw is not None and not lw.get("ok"):
        c5_light, c5_score = "red", 15
        c5_sum = lw.get("error") or "Сайт ma_touches не отвечает"
        c5_def.append({"severity": "crit", "title": c5_sum, "fix": "Проверьте плагин/функцию ma_touches на example-clinic.ru и MA_WP_TOUCH_SECRET."})
    elif direct_clicks_48h >= 20 and touches_24h == 0:
        c5_light, c5_score = "yellow", 68
        c5_sum = f"Сайт OK ({w_ms} мс) • В Директе {direct_clicks_48h} кликов/48ч, но SiteTouch за 24ч = 0"
        c5_def.append({"severity": "warn", "title": f"Нет свежих SiteTouch за 24ч при {direct_clicks_48h} кликах в Директе/48ч", "fix": "Проверьте, доходят ли рекламные клики до сайта (HTTP 200) и работает ли сборщик тачей."})
    elif broken_utm_30d > 0:
        c5_light, c5_score = "yellow", 78
        c5_sum = f"Сайт OK ({w_ms} мс) • В CRM за 30д найдены нераскрытые макросы {{...}}: {broken_utm_30d}"
        c5_def.append({"severity": "warn", "title": f"Обнаружено {broken_utm_30d} лидов с нераскрытыми макросами в UTM", "fix": "Проверьте активные ссылки объявлений и быстрых ссылок в Директе."})
    else:
        c5_light, c5_score = "green", 100
        c5_sum = f"Сайт OK ({w_ms} мс) • Тачей за 7д: {touches_7d}, битых макросов: 0"
    contours.append({"id": "site_touches", "name": "Сайт и Перехват UTM", "light": c5_light, "score": c5_score, "latency_ms": w_ms, "summary": c5_sum, "details": c5_det, "defects": c5_def})

    # C6: Workers & WebhookQueue
    c6_def, c6_det = [], []
    hb_rec = _WORKER_HEARTBEATS.get("reconcile") or wb_snap.get("reconcile") or {}
    hb_sync = _WORKER_HEARTBEATS.get("auto_sync_direct") or wb_snap.get("auto_sync_direct") or {}
    hb_hourly = _WORKER_HEARTBEATS.get("hourly_self_check") or wb_snap.get("hourly_self_check") or {}
    rec_age = (time.time() - float(hb_rec.get("ts") or 0)) if hb_rec.get("ts") else None
    sync_age = (time.time() - float(hb_sync.get("ts") or 0)) if hb_sync.get("ts") else None
    hourly_age = (time.time() - float(hb_hourly.get("ts") or 0)) if hb_hourly.get("ts") else None
    c6_det.append(f"Очередь вебхуков: pending={pending_q}, stuck={stuck_q}, failed_24h={failed_q_24h}")
    c6_det.append(f"Heartbeat reconcile: {hb_rec.get('at', 'ожидание')} • auto_sync_direct: {hb_sync.get('at', 'ожидание')} • hourly_self_check: {hb_hourly.get('at', 'ожидание')}")

    if stuck_q > 5 or failed_q_24h > 10 or (uptime_sec > 300 and rec_age is not None and rec_age > 900):
        c6_light, c6_score = "red", 25
        c6_sum = f"Проблема фоновой обработки: stuck={stuck_q}, failed_24h={failed_q_24h}"
        c6_def.append({"severity": "crit", "title": "Затор в WebhookQueue или остановка reconcile", "fix": "Перезапустите сервис `docker compose restart web` и проверьте логи вебхуков."})
    elif stuck_q > 0 or failed_q_24h > 0 or (uptime_sec > 3600 and sync_age is not None and sync_age > 7200) or (uptime_sec > 4200 and hourly_age is not None and hourly_age > 4500):
        c6_light, c6_score = "yellow", 80
        c6_sum = f"Воркеры активны • В очереди: stuck={stuck_q}, failed_24h={failed_q_24h}"
        c6_def.append({"severity": "warn", "title": f"Есть ошибки/подвисания в WebhookQueue (stuck={stuck_q}, failed={failed_q_24h})", "fix": "Запустите Самопроверку для сброса подвисших задач и проверьте last_error в БД."})
    else:
        c6_light, c6_score = "green", 100
        c6_sum = f"Воркеры активны • Очередь чистая (pending={pending_q}, failed_24h=0)"
    contours.append({"id": "workers", "name": "Фоновые воркеры и Очередь", "light": c6_light, "score": c6_score, "latency_ms": 0, "summary": c6_sum, "details": c6_det, "defects": c6_def})

    # C7: Телефония 8-800 и ВАТС Mango (без подмены номера на сайте)
    c7_def, c7_det = [], []
    has_mango_key = bool((os.getenv("MANGO_VPBX_API_KEY") or os.getenv("MANGO_API_KEY") or "").strip())
    last_m_str = (last_mango_dt + timedelta(hours=3)).strftime("%d.%m.%Y %H:%M") if last_mango_dt else "-"
    c7_det.append(f"Звонков в БД: {mango_count} • Последний звонок (МСК): {last_m_str} • Ключи ВАТС: {'OK' if has_mango_key else 'нет'}")
    if not has_mango_key:
        c7_light, c7_score = "yellow", 75
        c7_sum = "Ключи ВАТС Mango (MANGO_VPBX_API_KEY/SALT) не настроены"
        c7_def.append({"severity": "warn", "title": c7_sum, "fix": "Добавьте MANGO_VPBX_API_KEY и MANGO_VPBX_API_SALT в .env"})
    elif mango_count > 0 and last_mango_dt and (now_utc - last_mango_dt).days > 7:
        c7_light, c7_score = "yellow", 82
        c7_sum = f"Звонков в БД: {mango_count}, но свежих нет >7 дней (посл. {last_m_str})"
        c7_def.append({"severity": "warn", "title": "Нет свежих звонков Mango >7 дней", "fix": "Нажмите «Обновить ВАТС 8-800» или проверьте вебхук Mango Office."})
    else:
        c7_light, c7_score = "green", 100
        c7_sum = f"ВАТС 8-800 активна • Звонков в БД: {mango_count} (посл. {last_m_str})"
    contours.append({"id": "calltracking", "name": "Телефония 8-800 и ВАТС Mango", "light": c7_light, "score": c7_score, "latency_ms": 0, "summary": c7_sum, "details": c7_det, "defects": c7_def})

    # C8: Local AI & Self-Check
    c8_def, c8_det = [], []
    ml_ready = bool(ml_status.get("ready"))
    ml_acc = float(ml_status.get("clf_accuracy") or 0.0)
    ml_gap = float(ml_status.get("overfit_gap") or 0.0)
    ml_champ = ml_status.get("champion") or "SPV-AI"
    rg_snap = load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True) or {}
    rgs = rg_snap.get("summary") or {}
    rg_waste = int(rgs.get("wasted_cost_30d") or 0)
    rg_crit = int(rgs.get("critical_count") or 0)
    ml_temp = float(ml_status.get("temporal_acc") or 0.0)
    sc = self_check_snap or {}
    sc_score = int(sc.get("overall_score") or 100)
    sc_at = sc.get("checked_at") or "-"
    sc_status = str(sc.get("overall_status") or "ok")
    sc_checks = sc.get("checks") or []
    sc_actions = list(sc.get("action_items") or [])
    if not sc_actions and sc_checks:
        for _chk in sc_checks:
            if _chk.get("status") in ("warn", "crit"):
                sc_actions.append({
                    "id": _chk.get("id", ""),
                    "title": _chk.get("title", ""),
                    "severity": "crit" if _chk.get("status") == "crit" else "warn",
                    "summary": _chk.get("summary", ""),
                    "fix": _chk.get("fix") or "Откройте панель «Самопроверка ИИ» и нажмите «Запустить самопроверку и авто-лечение».",
                })
    sc_healed = sc.get("healed_actions") or []
    err_ops = int(ai_diag.get("recent_errors") or 0)
    c8_det.append(
        f"Чемпион {ml_champ}: OOF={ml_acc}%, Future20%={ml_temp}%, Gap={ml_gap}% • Самопроверка ({sc_at}): {sc_score}/100"
        f" • Замечаний: {len(sc_actions)} • Авто-исправлений: {len(sc_healed)} • ROI Guard слив 30д: {rg_waste:,} ₽ (крит.: {rg_crit}) • Ошибок: {err_ops}".replace(",", " ")
    )
    if sc_healed:
        c8_det.append("Авто-исправлено: " + "; ".join(str(x) for x in sc_healed[:3]))

    sc_has_crit = (sc_status == "crit") or any(a.get("severity") == "crit" for a in sc_actions) or any(c.get("status") == "crit" for c in sc_checks)
    sc_has_warn = bool(sc_actions) or sc_status == "warn" or sc_score < 88

    if not ml_ready:
        c8_light, c8_score = "yellow", 72
        c8_sum = "Локальная ML-модель ещё не обучена"
        c8_def.append({"severity": "warn", "title": "ML-модель не инициализирована", "fix": "Нажмите «Запустить цикл AI-мозга» для обучения турнира моделей."})
    elif sc_has_crit:
        c8_light, c8_score = "red", min(55, sc_score)
        c8_sum = f"Критическое расхождение самопроверки ({sc_score}/100, замечаний: {len(sc_actions)}) • {ml_champ} OOF {ml_acc}%"
    elif ml_acc < 70 or ml_gap > 15.0 or err_ops > 0 or sc_score < 78 or sc_has_warn:
        c8_light, c8_score = "yellow", min(84, sc_score)
        c8_sum = f"{ml_champ}: OOF {ml_acc}% (gap {ml_gap}%) • Самопроверка: {sc_score}/100 • Замечаний: {len(sc_actions)} • Ошибок: {err_ops}"
    else:
        c8_light, c8_score = "green", 100
        c8_sum = f"{ml_champ} (OOF {ml_acc}%, gap {ml_gap}%) • Самопроверка ({sc_at}): {sc_score}/100"

    if ml_ready and ml_acc < 70:
        c8_def.append({"severity": "warn", "title": f"Пониженная честная OOF-точность ML ({ml_acc}%)", "fix": "Запустите цикл AI-мозга или проверьте качество разметки CRM."})
    if ml_ready and ml_gap > 15.0:
        c8_def.append({"severity": "warn", "title": f"Риск переобучения модели (Overfit Gap {ml_gap}% > 15%)", "fix": "Запустите турнир моделей в Мозге ИИ для выбора более устойчивого регуляризованного чемпиона."})
    if err_ops > 0:
        c8_def.append({"severity": "warn", "title": f"В AI-журнале зафиксированы ошибки ({err_ops})", "fix": "Откройте AI-журнал и проверьте последние операции."})
    _seen_sc_titles = set()
    for _ait in sc_actions:
        _at = f"{_ait.get('title', 'Самопроверка')}: {_ait.get('summary', '')}".strip(": ")
        if _at in _seen_sc_titles:
            continue
        _seen_sc_titles.add(_at)
        c8_def.append({
            "severity": "crit" if _ait.get("severity") == "crit" else "warn",
            "title": _at,
            "fix": _ait.get("fix") or "Запустите «Обновить Директ и CRM» и перепроверьте самопроверку.",
        })
    contours.append({"id": "ai_engine", "name": "ML-модель SPV-AI и Самопроверка", "light": c8_light, "score": c8_score, "latency_ms": 0, "summary": c8_sum, "details": c8_det, "defects": c8_def})

    # Synthesis
    ai_res = _build_ai_correlation(contours, {"ai_accuracy": ml_acc, "bad_utm_30d": broken_utm_30d})
    health_score = round(sum(c["score"] for c in contours) / len(contours)) if contours else 100
    if ai_res["light"] == "red":
        health_score = min(health_score, 62)
    elif ai_res["light"] == "yellow":
        health_score = min(health_score, 89)

    result = {
        "ok": True,
        "light": ai_res["light"],
        "label": ai_res["label"],
        "health_score": health_score,
        "ai_headline": ai_res["ai_headline"],
        "ai_summary": ai_res["ai_summary"],
        "correlations": ai_res["correlations"],
        "defects": ai_res["defects"],
        "contours": contours,
        "counts": {
            "green": sum(1 for c in contours if c["light"] == "green"),
            "yellow": sum(1 for c in contours if c["light"] == "yellow"),
            "red": sum(1 for c in contours if c["light"] == "red"),
            "total": len(contours),
        },
        "checked_at": _now_ru(),
        "duration_ms": int((time.time() - t0) * 1000),
        "triggered_by": triggered_by,
        "live_probed": include_live_probes,
    }

    try:
        save_compressed_snapshot(db, _SCAN_SNAPSHOT_KIND, "global", "latest", result)
        hist = load_compressed_snapshot(db, _HISTORY_SNAPSHOT_KIND, "global", "latest", as_json=True)
        if not isinstance(hist, list):
            hist = []
        hist_item = {
            "at": result["checked_at"],
            "light": result["light"],
            "label": result["label"],
            "score": result["health_score"],
            "green": result["counts"]["green"],
            "yellow": result["counts"]["yellow"],
            "red": result["counts"]["red"],
            "duration_ms": result["duration_ms"],
            "triggered_by": triggered_by,
            "top_issue": (result["defects"][0]["title"] if result["defects"] else "Без недочётов"),
        }
        if not hist or hist[0].get("at") != hist_item["at"]:
            hist.insert(0, hist_item)
            save_compressed_snapshot(db, _HISTORY_SNAPSHOT_KIND, "global", "latest", hist[:30])
    except Exception as ex:
        try:
            db.rollback()
        except Exception:
            pass
        logger.warning(f"save system_health snapshot err: {ex}")

    return result


def get_latest_system_health(db) -> dict:
    snap = load_compressed_snapshot(db, _SCAN_SNAPSHOT_KIND, "global", "latest", as_json=True)
    if isinstance(snap, dict) and snap.get("contours"):
        return snap
    return run_full_system_scan(db, include_live_probes=False, triggered_by="init")


def get_system_health_history(db) -> list:
    hist = load_compressed_snapshot(db, _HISTORY_SNAPSHOT_KIND, "global", "latest", as_json=True)
    return hist if isinstance(hist, list) else []
