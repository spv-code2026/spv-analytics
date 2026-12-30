import os
import json
import time
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Optional

from app.database import SessionLocal, CompressedSnapshot, DirectCampaign, DirectStat, Event, AiFeedback, save_compressed_snapshot, load_compressed_snapshot

_LOCAL = threading.local()
MAX_JOURNAL_ITEMS = 600


def _now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _get_batch_state():
    st = getattr(_LOCAL, "batch", None)
    return st if isinstance(st, dict) else None


@contextmanager
def ai_ops_batch(db=None, source: str = "terminal", defer_retrain: bool = True):
    prev = _get_batch_state()
    state = {
        "source": source,
        "defer_retrain": defer_retrain,
        "signals": [],
        "ops_count": 0,
    }
    _LOCAL.batch = state
    try:
        yield state
    finally:
        _LOCAL.batch = prev
        if state["signals"]:
            own_db = db is None
            sess = db or SessionLocal()
            try:
                from app.local_ai import record_ai_learning_outcomes
                camp_n = f"Batch ({state['source']})"
                record_ai_learning_outcomes(sess, "global", camp_n, state["signals"][-200:], auto_retrain=True)
            except Exception:
                pass
            finally:
                if own_db:
                    sess.close()


def _trim_obj(val, depth: int = 0):
    if depth >= 3:
        return str(val)[:160]
    if isinstance(val, dict):
        out = {}
        for k, v in list(val.items())[:18]:
            if str(k).lower() in ("token", "authorization", "password", "secret"):
                continue
            out[str(k)[:48]] = _trim_obj(v, depth + 1)
        return out
    if isinstance(val, list):
        return [_trim_obj(x, depth + 1) for x in val[:10]]
    if isinstance(val, str):
        return val[:240]
    return val


def log_ai_operation(
    db=None,
    *,
    source: str = "",
    category: str = "general",
    action: str = "",
    status: str = "ok",
    campaign_id: str = "",
    campaign_name: str = "",
    summary: str = "",
    details: Optional[dict] = None,
    auto_fixed: Optional[list] = None,
    ai_lesson: str = "",
    ml_signal: Optional[dict] = None,
    defer_retrain: Optional[bool] = None,
) -> dict:
    batch = _get_batch_state()
    eff_source = source or (batch["source"] if batch else "system")
    eff_defer = defer_retrain if defer_retrain is not None else (bool(batch["defer_retrain"]) if batch else False)
    if batch is not None:
        batch["ops_count"] += 1

    entry = {
        "id": f"{int(time.time() * 1000)}_{threading.get_ident() % 10000}",
        "ts": _now_str(),
        "source": str(eff_source)[:24],
        "category": str(category)[:32],
        "action": str(action)[:64],
        "status": str(status)[:16],
        "cid": str(campaign_id or "")[:32],
        "camp_name": str(campaign_name or "")[:100],
        "summary": str(summary or "")[:320],
        "auto_fixed_cnt": len(auto_fixed or []),
        "auto_fixed_sample": (auto_fixed or [])[:4],
        "ai_lesson": str(ai_lesson or "")[:240],
        "details": _trim_obj(details or {}),
    }

    own_db = db is None
    sess = None
    try:
        sess = db or SessionLocal()
        cur = load_compressed_snapshot(sess, "ai_ops_journal", "global", "latest", as_json=True)
        if not isinstance(cur, list):
            cur = []
        cur.append(entry)
        if len(cur) > MAX_JOURNAL_ITEMS:
            cur = cur[-MAX_JOURNAL_ITEMS:]
        save_compressed_snapshot(sess, "ai_ops_journal", "global", "latest", cur)

        if isinstance(ml_signal, dict) and ml_signal.get("key") and ml_signal.get("text"):
            if batch is not None and eff_defer:
                batch["signals"].append(ml_signal)
            else:
                from app.local_ai import record_ai_learning_outcomes
                record_ai_learning_outcomes(
                    sess,
                    str(campaign_id or "global"),
                    str(campaign_name or action),
                    [ml_signal],
                    auto_retrain=(not eff_defer),
                )
    except Exception:
        pass
    finally:
        if own_db and sess is not None:
            try:
                sess.close()
            except Exception:
                pass
    return entry


def hook_direct_write_op(service: str, method: str, params: dict, resp: dict, auto_fixed: Optional[list] = None):
    m_low = str(method or "").lower()
    err_obj = resp.get("error") if isinstance(resp, dict) else None
    is_write = m_low not in ("get", "checkdictionaries", "checkchanges", "checkcampaigns", "getsummarystat")
    if (not is_write) and (not err_obj):
        return

    res_obj = (resp.get("result") or {}) if isinstance(resp, dict) else {}
    inner_errs = []
    ok_ids = []
    for k, v in res_obj.items():
        if isinstance(v, list):
            for it in v:
                if isinstance(it, dict):
                    if it.get("Errors"):
                        e0 = it["Errors"][0]
                        inner_errs.append(e0.get("Details") or e0.get("Message") or str(e0))
                    elif it.get("Id"):
                        ok_ids.append(str(it["Id"]))

    cid = ""
    if isinstance(params, dict):
        if params.get("CampaignIds"):
            cid = str(params["CampaignIds"][0])
        elif isinstance(params.get("SelectionCriteria"), dict) and params["SelectionCriteria"].get("Ids"):
            cid = str(params["SelectionCriteria"]["Ids"][0])
        elif isinstance(params.get("Campaigns"), list) and params["Campaigns"]:
            cid = str((params["Campaigns"][0] or {}).get("Id") or "")
        elif isinstance(params.get("AdGroups"), list) and params["AdGroups"]:
            cid = str((params["AdGroups"][0] or {}).get("CampaignId") or "")
        elif isinstance(params.get("BidModifiers"), list) and params["BidModifiers"]:
            cid = str((params["BidModifiers"][0] or {}).get("CampaignId") or "")

    status = "error" if err_obj else ("warn" if inner_errs else "ok")
    if err_obj:
        summ = f"API error {service}.{method}: {err_obj.get('error_detail') or err_obj.get('error_string')}"
        lesson = f"Ошибка API Директа в {service}.{method}: требуется корректировка параметров"
    elif inner_errs:
        summ = f"{service}.{method}: ok={len(ok_ids)}, err={len(inner_errs)} ({inner_errs[0][:120]})"
        lesson = f"Частичный отказ Директа в {service}.{method}: {inner_errs[0][:100]}"
    else:
        fx_note = f", авто-исправлено={len(auto_fixed)}" if auto_fixed else ""
        summ = f"{service}.{method}: успешно обработано {len(ok_ids) or 1} эл.{fx_note}"
        lesson = "Авто-санитайзер исправил синтаксис перед отправкой" if auto_fixed else ""

    sig = None
    if auto_fixed or inner_errs:
        sig = {
            "key": f"direct_op:{service}:{method}:{int(time.time())}",
            "kind": "direct_op",
            "text": f"{service} {method} {summ}"[:180],
            "label": 0 if (err_obj or inner_errs) else 1,
            "weight": 0.9,
            "reason": (lesson or summ)[:160],
        }

    log_ai_operation(
        None,
        category="direct_write",
        action=f"{service}.{method}",
        status=status,
        campaign_id=cid,
        summary=summ,
        details={"ok_ids": ok_ids[:8], "errors": inner_errs[:4]},
        auto_fixed=auto_fixed,
        ai_lesson=lesson,
        ml_signal=sig,
        defer_retrain=True,
    )


def run_ai_system_diagnostics(db, include_live_direct: bool = False) -> dict:
    findings = []
    score = 100

    # 1. Кампании и бюджет 32 000 руб/нед
    all_dc = db.query(DirectCampaign).all()
    active_dc = [c for c in all_dc if (c.state or "").upper() == "ON"]
    sum_weekly_db = sum(int(c.daily_budget or 0) * 7 for c in active_dc)

    live_camps = []
    live_ads_sample = []
    live_bms = []
    live_sitelinks = []
    shared_acct = False
    if include_live_direct:
        try:
            from app.direct_api import get_direct_token
            from app.campaign_advisor import _direct_post_raw
            tok = get_direct_token()
            if tok:
                cl = (_direct_post_raw(tok, "clients", "get", {"FieldNames": ["Settings"]}) or {}).get("result") or {}
                for s in (((cl.get("Clients") or [{}])[0]).get("Settings") or []):
                    if s.get("Option") == "SHARED_ACCOUNT_ENABLED" and s.get("Value") == "YES":
                        shared_acct = True
                live_camps = ((_direct_post_raw(tok, "campaigns", "get", {
                    "SelectionCriteria": {"States": ["ON", "SUSPENDED"]},
                    "FieldNames": ["Id", "Name", "State", "Status", "StatusClarification", "DailyBudget", "NegativeKeywords"],
                    "TextCampaignFieldNames": ["BiddingStrategy", "CounterIds"],
                }) or {}).get("result") or {}).get("Campaigns") or []
                on_ids = [c["Id"] for c in live_camps if c.get("State") == "ON"]
                if on_ids:
                    live_ads_sample = ((_direct_post_raw(tok, "ads", "get", {
                        "SelectionCriteria": {"CampaignIds": on_ids[:10]},
                        "FieldNames": ["Id", "CampaignId", "State"],
                        "TextAdFieldNames": ["Href", "SitelinkSetId", "BusinessId", "AdImageHash"],
                        "Page": {"Limit": 100},
                    }) or {}).get("result") or {}).get("Ads") or []
                    live_bms = ((_direct_post_raw(tok, "bidmodifiers", "get", {
                        "SelectionCriteria": {"CampaignIds": on_ids[:10], "Levels": ["CAMPAIGN", "AD_GROUP"]},
                        "FieldNames": ["Id", "CampaignId", "Type"],
                    }) or {}).get("result") or {}).get("BidModifiers") or []
                active_sl_ids = sorted({int((ad.get("TextAd") or {}).get("SitelinkSetId")) for ad in live_ads_sample if (ad.get("TextAd") or {}).get("SitelinkSetId")})
                if active_sl_ids:
                    live_sitelinks = ((_direct_post_raw(tok, "sitelinks", "get", {
                        "SelectionCriteria": {"Ids": active_sl_ids[:100]},
                        "FieldNames": ["Id", "Sitelinks"],
                    }) or {}).get("result") or {}).get("SitelinksSets") or []
        except Exception:
            pass

    active_live = [c for c in live_camps if c.get("State") == "ON"] if live_camps else active_dc
    active_cnt = len(active_live)
    weekly_sum_live = 0
    cpa_gt_lim = 0
    if live_camps:
        for c in active_live:
            sub = c.get("TextCampaign") or {}
            bs = sub.get("BiddingStrategy") or {}
            s_bs = bs.get("Search") or {}
            if not s_bs or s_bs.get("BiddingStrategyType") == "SERVING_OFF":
                s_bs = bs.get("Network") or s_bs
            wl = 0
            for bk in ("WbMaximumClicks", "AverageCpa", "PayForConversion", "AverageCpc", "AverageCpaMultipleGoals"):
                if isinstance(s_bs.get(bk), dict):
                    wl = round((s_bs[bk].get("WeeklySpendLimit") or 0) / 1_000_000)
                    cpa_v = round((s_bs[bk].get("AverageCpa") or 0) / 1_000_000)
                    if wl and cpa_v and cpa_v > wl * 0.45:
                        cpa_gt_lim += 1
                    break
            if not wl and c.get("DailyBudget"):
                wl = round((c["DailyBudget"].get("Amount") or 0) / 1_000_000) * 7
            weekly_sum_live += wl
    else:
        weekly_sum_live = sum_weekly_db

    if active_cnt > 8:
        score -= 18
        findings.append({
            "id": "fragmented_camps",
            "severity": "high",
            "title": f"Распыление бюджета на {active_cnt} активных кампаний",
            "detail": f"Суммарные недельные лимиты ~{weekly_sum_live:,} ₽/нед при целевом бюджете 35 000 ₽/нед. Автостратегии не добирают 10 конв/нед.".replace(",", " "),
            "action_label": "Собрать Dry-Run 6 мастер-кампаний",
            "action_js": "loadArchitectPlan(true)",
        })
    elif active_cnt in (5, 6) and (weekly_sum_live > 36500 or (abs(weekly_sum_live - 35000) > 1500 and not (
        ((load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True) or {}).get("summary") or {}).get("enabled", True)
        and (
            int(((load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True) or {}).get("summary") or {}).get("leads_30d") or 0) == 0
            or int(((load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True) or {}).get("summary") or {}).get("wasted_cost_30d") or 0) > 0
        )
    ))):
        score -= 10
        findings.append({
            "id": "budget_drift_32k",
            "severity": "med",
            "title": f"Лимит мастер-кампаний ({weekly_sum_live:,} ₽/нед) отличается от 35 000 ₽/нед".replace(",", " "),
            "detail": "ИИ может мгновенно перебалансировать лимиты между 6 кампаниями ровно в 35 000 ₽/нед.",
            "action_label": "Выровнять ровно в 35 000 ₽/нед",
            "action_js": "rebalanceArchitect32k(this)",
        })

    if cpa_gt_lim > 0:
        score -= 8
        findings.append({
            "id": "cpa_choke",
            "severity": "med",
            "title": f"В {cpa_gt_lim} кампаниях целевой CPA слишком высок относительно недельного бюджета",
            "detail": "Высокий CPA при узком бюджете тормозит обучение Яндекса.",
            "action_label": "Проверить план 6 кампаний",
            "action_js": "loadArchitectPlan(true)",
        })

    # 2. Качество UTM-меток
    d90 = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")
    recent_evs = db.query(Event).order_by(Event.id.desc()).limit(600).all()
    tot_evs = len(recent_evs)
    direct_utm_evs = [e for e in recent_evs if "yandex" in (e.utm_source or "").lower() or (e.utm_campaign or "").strip().isdigit()]
    bad_utm_evs = [e for e in direct_utm_evs if ("elama" in (e.utm_source or "").lower()) or ("{adgroup_id}" in (e.utm_content or "")) or (e.utm_campaign and not str(e.utm_campaign).strip().isdigit())]

    bad_ad_utms = 0
    bad_sl_utms = 0
    missing_sl_ads = 0
    rsya_cids_b = {int(c["Id"]) for c in live_camps if c.get("State") == "ON" and "рся" in (c.get("Name") or "").lower()}
    rsya_no_img_b = 0
    pipe_urls_b = 0
    probe_u_b = {}
    for ad in live_ads_sample:
        ta = ad.get("TextAd") or {}
        href = ta.get("Href") or ""
        if "|" in href:
            pipe_urls_b += 1
        if ("elama" in href.lower()) or ("{adgroup_id}" in href) or ("utm_campaign={campaign_id}" not in href) or ("|" in href):
            bad_ad_utms += 1
        if not ta.get("SitelinkSetId"):
            missing_sl_ads += 1
        if int(ad.get("CampaignId") or 0) in rsya_cids_b and not ta.get("AdImageHash"):
            rsya_no_img_b += 1
        if href.startswith("http") and len(probe_u_b) < 6:
            probe_u_b[href.split("?")[0]] = (int(ad.get("CampaignId") or 0), href)
    for sl_set in live_sitelinks:
        for sl in (sl_set.get("Sitelinks") or []):
            sh = sl.get("Href") or ""
            if "|" in sh:
                pipe_urls_b += 1
            if "utm_source=" not in sh or "utm_campaign={campaign_id}" not in sh or "|" in sh or "Стериализ" in (sl.get("Title") or ""):
                bad_sl_utms += 1
    if include_live_direct and probe_u_b:
        try:
            import httpx as _hx
            bad_http_b = []
            with _hx.Client(timeout=4.0) as _hc:
                for _bu, (_bcid, _ru) in probe_u_b.items():
                    _tu = (_ru.replace("{campaign_id}", str(_bcid or 100000004))
                              .replace("{gbid}", "1").replace("{adgroup_id}", "1").replace("{ad_id}", "1")
                              .replace("{phrase_id}", "1").replace("{source_type}", "search").replace("{source}", "none")
                              .replace("{device_type}", "desktop").replace("{position_type}", "premium")
                              .replace("{position}", "1").replace("{region_id}", "213").replace("{match_type}", "exact")
                              .replace("{keyword}", "test"))
                    _hr = _hc.get(_tu, follow_redirects=True)
                    if _hr.status_code >= 400:
                        bad_http_b.append(f"HTTP {_hr.status_code}")
            if bad_http_b or pipe_urls_b > 0:
                score -= 25
                findings.append({
                    "id": "landing_http_blocked",
                    "severity": "high",
                    "title": f"Блокировка посадочных URL (HTTP 403/ошибки: {len(bad_http_b)}, символ '|': {pipe_urls_b})",
                    "detail": "Защита сайта отклоняет переходы с '|'. Срочно замените '|' на '-' в объявлениях и быстрых ссылках.",
                    "action_label": "Проверить здоровье",
                    "action_js": "loadSystemHealth()",
                })
        except Exception:
            pass
    if include_live_direct and rsya_no_img_b > 0:
        score -= 12
        findings.append({
            "id": "rsya_missing_images",
            "severity": "high",
            "title": f"В активной РСЯ {rsya_no_img_b} объявлений без изображений (AdImageHash)",
            "detail": "Объявления РСЯ без картинок почти не получают показов в сетях.",
            "action_label": "Открыть Директ",
            "action_js": "loadArchitectPlan(true)",
        })

    if bad_ad_utms > 0 or bad_sl_utms > 0 or missing_sl_ads > 0:
        score -= 14
        findings.append({
            "id": "utm_quality",
            "severity": "high",
            "title": "Обнаружены неэталонные UTM-метки / опечатки в ссылках",
            "detail": f"В CRM: {len(bad_utm_evs)} лидов со старыми/сломанными UTM; в живых объявлениях: {bad_ad_utms} с кривыми макросами/eLama, в быстрых ссылках: {bad_sl_utms} без сквозных UTM.",
            "action_label": "Перевести на эталонные UTM",
            "action_js": "loadArchitectPlan(true)",
        })

    # 3. Защита от брака (BidModifiers)
    if include_live_direct and active_live:
        has_bad_retarg_excl = any(bm.get("Type") == "RETARGETING_ADJUSTMENT" for bm in live_bms)
        if not has_bad_retarg_excl:
            score -= 10
            findings.append({
                "id": "missing_bidmods",
                "severity": "med",
                "title": "Не подключены корректировки -100% на «CRM: Некачественный лид» (43506760) и возраст <18",
                "detail": "Показы продолжают идти по аудитории спам/некачественных лидов CRM и нецелевым сегментам.",
                "action_label": "Проверить мастер-структуру",
                "action_js": "loadArchitectPlan(true)",
            })

    # 4. Анализ журнала операций ИИ (игнорируем временные сетевые сбои, если после них уже был успешный ok-цикл)
    journal = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True) or []
    recent_ops = journal[-40:] if isinstance(journal, list) else []
    last_ok_idx = -1
    for _idx, _o in enumerate(recent_ops):
        if _o.get("status") == "ok" and _o.get("source") in ("roi_guard", "ai_brain", "advisor", "architect"):
            last_ok_idx = _idx
    err_ops = []
    for _idx, _o in enumerate(recent_ops):
        if _o.get("status") != "error":
            continue
        _sum_l = str(_o.get("summary") or "").lower()
        _is_transient_net = ("name resolution" in _sum_l) or ("timed out" in _sum_l) or ("ошибка соединения" in _sum_l)
        if _is_transient_net and last_ok_idx > _idx:
            continue
        err_ops.append(_o)
    warn_ops = [o for o in recent_ops if o.get("status") == "warn"]
    if err_ops:
        score -= min(15, len(err_ops) * 4)
        last_e = err_ops[-1]
        findings.append({
            "id": "recent_op_errors",
            "severity": "high",
            "title": f"В последних операциях зафиксированы ошибки API ({len(err_ops)})",
            "detail": f"Последняя: [{last_e.get('action')}] {last_e.get('summary')}",
            "action_label": "Обновить журнал и дообучить ИИ",
            "action_js": "retrainLocalAI(this)",
        })

    # 5. Токсичные цели CPA и контроль возврата инвестиций (ROI Guard)
    if live_camps:
        toxic_goal_cids = []
        for c in active_live:
            sub = c.get("TextCampaign") or c.get("UnifiedCampaign") or {}
            bs = sub.get("BiddingStrategy") or {}
            for br in ("Search", "Network"):
                b_obj = bs.get(br) or {}
                for pk in ("AverageCpa", "PayForConversion"):
                    if isinstance(b_obj.get(pk), dict) and int(b_obj[pk].get("GoalId") or 0) == 715955567:
                        toxic_goal_cids.append(f"#{c['Id']}")
        if toxic_goal_cids:
            score -= 16
            findings.append({
                "id": "toxic_goal_715955567",
                "severity": "high",
                "title": f"Токсичная микро-цель 715955567 (combo_leads) в {', '.join(sorted(set(toxic_goal_cids)))}",
                "detail": "Яндекс обучается на пустых событиях и сливает бюджет без лидов.",
                "action_label": "Запустить ROI Guard",
                "action_js": "runRoiGuardNow(this)",
            })

    rg_snap = load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True)
    if isinstance(rg_snap, dict) and isinstance(rg_snap.get("summary"), dict):
        rgs = rg_snap["summary"]
        crit_c = int(rgs.get("critical_count") or 0)
        bleed_c = int(rgs.get("bleeding_count") or 0)
        wasted_r = int(rgs.get("wasted_cost_30d") or 0)
        if crit_c > 0 or (bleed_c > 0 and (not rgs.get("enabled", True) or wasted_r >= 1500)):
            score -= min(18, crit_c * 7 + bleed_c * 4)
            findings.append({
                "id": "roi_guard_bleed",
                "severity": "high" if crit_c > 0 else "med",
                "title": f"Расход без лидов/выручки: {wasted_r:,} ₽ за 30д (критичных: {crit_c}, сливающих: {bleed_c})".replace(",", " "),
                "detail": "ROI Guard фиксирует кампании с нулевой отдачей в CRM и применяет защитные меры.",
                "action_label": "Проверить ROI и меры",
                "action_js": "runRoiGuardNow(this)",
            })

    # Токсичные кампании по 90d БД
    d90_rows = db.query(DirectStat).filter(DirectStat.date >= d90).all()
    cost90_by_c = {}
    for r in d90_rows:
        cost90_by_c[str(r.campaign_id)] = cost90_by_c.get(str(r.campaign_id), 0) + int(r.cost or 0)
    top_cost = sorted(cost90_by_c.items(), key=lambda x: -x[1])[:3]

    # 6. Контроль покрытия ?-подсказок по всей системе и свежести обучения SPV-AI
    ui_missing_th = []
    try:
        import os as _os, re as _re
        _tpl_path = _os.path.join(_os.path.dirname(__file__), "templates", "index.html")
        if _os.path.exists(_tpl_path):
            with open(_tpl_path, encoding="utf-8") as _tf:
                _html = _tf.read()
            for _m in _re.finditer(r"<th\b[^>]*>(.*?)</th>", _html, _re.S):
                _body = _m.group(0)
                if "?" not in _body and "tip" not in _body.lower():
                    _ui_lbl = _re.sub(r"<[^>]+>", " ", _m.group(1)).strip()
                    if _ui_lbl:
                        ui_missing_th.append(_ui_lbl[:60])
        if ui_missing_th:
            score -= min(10, len(ui_missing_th) * 2)
            findings.append({
                "id": "ui_help_gaps",
                "severity": "med",
                "title": f"Найдены заголовки без ?-пояснения: {len(ui_missing_th)} шт.",
                "detail": f"Нет подсказок: {', '.join(ui_missing_th[:6])}. UI-наблюдатель подаёт сигнал ИИ и подставляет пояснения автоматически.",
                "action_label": "Сигнал ИИ и дообучить",
                "action_js": "retrainLocalAI(this)",
            })
    except Exception:
        pass

    ai_gaps = []
    try:
        import zlib as _zlib, json as _json
        from app.database import CompressedSnapshot
        from app.local_ai import get_ml_bundle
        _bun = get_ml_bundle(db) or {}
        _n_samp = int(_bun.get("samples_leads") or 0)
        if _n_samp < 50:
            ai_gaps.append("мало примеров в выборке ИИ")
        for _cid_chk in [str(c["Id"]) for c in (active_live or [])[:6]]:
            _row_c = (
                db.query(CompressedSnapshot)
                .filter(CompressedSnapshot.kind == "camp_audit_full", CompressedSnapshot.entity_id == _cid_chk)
                .order_by(CompressedSnapshot.updated_at.desc())
                .first()
            )
            _snap_c = None
            if _row_c and _row_c.data_zlib:
                try:
                    _snap_c = _json.loads(_zlib.decompress(_row_c.data_zlib).decode("utf-8"))
                except Exception:
                    _snap_c = None
            if not isinstance(_snap_c, dict) or "keywords_catalog" not in _snap_c or not _snap_c.get("direct_sync_check"):
                ai_gaps.append(f"неполный срез #{_cid_chk}")
        if ai_gaps:
            score -= min(8, len(ai_gaps) * 2)
            findings.append({
                "id": "ai_data_completeness",
                "severity": "med",
                "title": f"Сигнал ИИ: обнаружены неполные срезы или устаревшая модель ({len(ai_gaps)})",
                "detail": f"Пробелы: {', '.join(ai_gaps[:5])}. Нажмите кнопку, чтобы дособрать данные и обучить SPV-AI всему последнему.",
                "action_label": "Дособрать и обучить ИИ",
                "action_js": "retrainLocalAI(this)",
            })
    except Exception:
        pass

    score = max(15, min(100, score))
    return {
        "ok": True,
        "health_score": score,
        "active_campaigns": active_cnt,
        "active_weekly_budget_sum": weekly_sum_live,
        "target_weekly_budget": 35000,
        "shared_account_enabled": shared_acct,
        "utm_bad_ads": bad_ad_utms,
        "utm_bad_sitelinks": bad_sl_utms,
        "utm_bad_crm_events": len(bad_utm_evs),
        "recent_errors": len(err_ops),
        "recent_warns": len(warn_ops),
        "total_journal_ops": len(journal) if isinstance(journal, list) else 0,
        "top_spend_90d": top_cost,
        "ui_missing_th_count": len(ui_missing_th),
        "ai_gaps_count": len(ai_gaps),
        "findings": findings,
        "checked_at": _now_str(),
    }


def get_ai_ops_feed(db, limit: int = 80, include_live_direct: bool = False) -> dict:
    journal = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True) or []
    if not isinstance(journal, list):
        journal = []
    ops = list(reversed(journal[-max(10, min(int(limit or 80), 300)):]))
    diag = run_ai_system_diagnostics(db, include_live_direct=include_live_direct)
    try:
        from app.local_ai import get_ml_public_status, get_ml_bundle
        ml_st = get_ml_public_status(get_ml_bundle(db))
    except Exception:
        ml_st = {}
    return {
        "ok": True,
        "ops": ops,
        "diagnostics": diag,
        "ml_status": ml_st,
    }
