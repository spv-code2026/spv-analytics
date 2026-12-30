import re as _re
import os
import time
import logging
from datetime import datetime, timedelta

from app.database import (
    Event,
    DirectCampaign,
    DirectStat,
    AiFeedback,
    load_compressed_snapshot,
    save_compressed_snapshot,
)
from app.direct_api import get_direct_token
from app.ai_ops_bus import log_ai_operation
from app.self_check import _is_work_stage, is_lead_qualified_events

logger = logging.getLogger(__name__)

ROI_GUARD_DEFAULT_CONFIG = {
    "enabled": True,
    "early_bleed_rub": 300,
    "zero_leads_trim_rub": 1500,
    "zero_leads_pause_rub": 4000,
    "zero_leads_pause_30d_rub": 6000,
    "no_qual_30d_trim_rub": 10000,
    "no_revenue_90d_pause_rub": 25000,
    "cooldown_hours": 12,
    "safe_goal_ids": [666033741, 702909735, 665429902, 666315548, 666315547],
    "toxic_goal_ids": [715955567],
}

_CORE_B2B_SAFE_WORDS = {
    "ремонт", "сервис", "обслуживание", "запчасти", "диагностика",
    "монтаж", "пусконаладка", "лицензия",
    "оборудование", "медоборудование", "медтехника", "техника",
    "аппарат", "аппараты", "прибор", "приборы", "узи", "рентген",
    "кт", "мрт", "эндоскоп", "стерилизатор", "лаборатория",
    "купить", "цена", "стоимость", "коммерческое", "тендер",
    "DemoMed", "DemoMed", "клиника", "клиники", "больница", "договор",
    "инжектор", "sinopower", "salient", "mrxperion", "drgem", "ring",
    "ангиограф", "маммограф", "кольпоскоп", "денситометр", "томограф",
    "флюорограф", "наркозно", "ивл", "спирометр", "спирограф",
    "авторефрактометр", "офтальмология", "реанимация", "трубка", "трубки",
    "вгд", "пневмотонометр", "гипоксикатор", "oxyterra", "окситерра", "холтер", "патанатомия", "стейнер", "микротом",
    "окпд", "кушетка", "213н", "электрон", "huvitz", "comen", "mindray", "edan", "samsung", "fujifilm", "siemens", "DemoBeds", "gastat",
}
_BRAND_STEMS = ("DemoMed", "DemoMed", "demomed", "example-clinic", "demomed")
_AUTO_TOXIC_WORDS = {
    "медтехно", "медтехторг", "алтаймедтехника", "медимком", "элфор",
    "магнитер", "физиотон", "селдокс", "selfdocs", "омрон", "omron",
    "микролайф", "microlife", "армед", "armed", "висман", "viessmann",
    "медисервис", "каталик", "мерилдиан", "айпи", "свой", "днс", "dns",
    "омега", "титан", "орбита", "логика", "миг", "пром", "ава",
    "бормашина", "ссср", "биомагнитные", "регенераторы", "пылесос", "пылесосов",
    "беговых", "дорожек", "клининг", "клиненг", "микротоков", "отоскоп",
    "горячая", "линия", "рукоятка", "реестр", "фармацевтической",
    "глюкометр", "инсулиновый", "инсулиновая", "катетер", "фолея",
    "режимов", "сколько", "анализ", "2026", "отзывы", "инструкция",
    "скачать", "реферат", "домашний", "домашнего", "бытовой", "авито",
    "вакансии", "график", "проезд", "онлайн", "адс", "праймбиомед",
    "поверка", "поверить", "калибровка", "калибровать", "манжета", "манжеты", "манжетка",
    "стетофонендоскоп", "фонендоскоп", "стетоскоп", "рециркулятор", "небулайзер",
    "лежачих", "аршин", "bwell", "rossmax", "microlife", "omron",
}
_TOXIC_KW_MARKERS = ("отзывы", "инсулинов", "глюкометр", "катетер", " мтл это", "электроинструмент", "праймбиомед", "ooo медэкс", "ооо медэкс", "ксилол гистолог", "парафиновая среда", "хромогенные среды", "лезвие микротома", "пикро маллори", "мед техника по")
_PREVENTIVE_TOXIC_WORDS = {
    "омрон", "omron", "микролайф", "microlife", "армед", "armed", "висман", "viessmann",
    "бош", "bosch", "ингалятор", "небулайзер", "глюкометр",
    "катетер", "фолея", "беговых", "дорожек", "пылесос", "пылесосов",
    "авито", "отзывы", "инструкция", "скачать", "реферат", "вакансии",
    "клининг", "клиненг", "домашний", "домашнего", "домашняя", "бытовой", "бытовая",
    "лежачих", "инвалидная", "уход", "детский", "поликлиника",
    "анализы", "прием", "приём", "запись", "врач", "спортивная", "школа", "школьный",
    "горячая", "линия", "камаз", "шасси",
    "галитоз", "элфор", "магнитер", "физиотон", "селдокс", "selfdocs",
    "медтехно", "медтехторг", "алтаймедтехника", "медимком", "праймбиомед",
    "windows", "microsoft", "remontka", "medods", "медпортал", "энциклопедия",
    "термобумага", "распечатка", "пилинг", "кокотов",
    "kitfort", "rapiscan", "милта", "пульсометр",
    "кыргызстан", "амити", "нижневартовск", "хосписа",
    "easytouch", "пила", "пилы", "vortmax",
    "стильмед", "донорское", "цветоимпульсной", "levenhuk",
    "поверка", "поверить", "калибровка", "калибровать", "манжета", "манжеты", "манжетка",
    "стетофонендоскоп", "фонендоскоп", "стетоскоп", "рециркулятор", "аршин", "bwell",
    "rossmax", "полуавтомат", "мастерская",
}


def get_roi_guard_config(db) -> dict:
    raw = load_compressed_snapshot(db, "roi_guard_config", "global", "latest", as_json=True)
    cfg = dict(ROI_GUARD_DEFAULT_CONFIG)
    if isinstance(raw, dict):
        for k, v in raw.items():
            if k in cfg and v is not None:
                cfg[k] = v
    return cfg


def save_roi_guard_config(db, updates: dict) -> dict:
    cfg = get_roi_guard_config(db)
    if isinstance(updates, dict):
        if "enabled" in updates:
            cfg["enabled"] = bool(updates["enabled"])
        for num_k in (
            "early_bleed_rub",
            "zero_leads_trim_rub",
            "zero_leads_pause_rub",
            "zero_leads_pause_30d_rub",
            "no_qual_30d_trim_rub",
            "no_revenue_90d_pause_rub",
            "cooldown_hours",
        ):
            if num_k in updates and updates[num_k] is not None:
                try:
                    cfg[num_k] = max(1, int(updates[num_k]))
                except Exception:
                    pass
    save_compressed_snapshot(db, "roi_guard_config", "global", "latest", cfg)
    return cfg


def _get_actions_log(db) -> list:
    arr = load_compressed_snapshot(db, "roi_guard_actions", "global", "latest", as_json=True)
    return arr if isinstance(arr, list) else []


def _append_actions_log(db, new_actions: list):
    if not new_actions:
        return
    arr = _get_actions_log(db)
    combined = list(new_actions) + arr
    save_compressed_snapshot(db, "roi_guard_actions", "global", "latest", combined[:80])


def _is_won_status(status_val: str, is_deal: bool, translate_fn) -> bool:
    s = str(status_val or "").upper()
    code = s.split(":")[-1]
    if code in ("WON", "WIN", "CONVERTED_WON"):
        return True
    try:
        ru = str(translate_fn(status_val, is_deal=is_deal) or "").lower()
        if any(w in ru for w in ("успеш", "выигр", "оплач", "реализ", "сделка закрыта")):
            return True
    except Exception:
        pass
    return False


def _choose_safe_bid_ceiling(cname: str) -> int:
    low = (cname or "").lower()
    if "рся" in low:
        return 32
    if "бренд" in low:
        return 70
    if "сервис" in low or "запчаст" in low:
        return 65
    if "локомотив" in low:
        return 90
    if "тяж" in low or "тендер" in low:
        return 110
    return 85


def _extract_bs_info(live_camp: dict) -> dict:
    csub = None
    for k in ("TextCampaign", "UnifiedCampaign", "DynamicTextCampaign", "SmartCampaign"):
        if isinstance(live_camp.get(k), dict):
            csub = live_camp[k]
            break
    bs = (csub or {}).get("BiddingStrategy") or {}
    s_bs = bs.get("Search") or {}
    n_bs = bs.get("Network") or {}
    s_type = s_bs.get("BiddingStrategyType") or ""
    n_type = n_bs.get("BiddingStrategyType") or ""
    branch = "Network" if (s_type in ("", "SERVING_OFF") and n_type not in ("", "SERVING_OFF")) else "Search"
    active_bs = n_bs if branch == "Network" else s_bs
    st_type = active_bs.get("BiddingStrategyType") or s_type or n_type or ""

    weekly_rub = 0
    goal_id = None
    cpa_rub = 0
    bid_ceil_rub = 0
    for pk in ("AverageCpa", "PayForConversion", "WbMaximumClicks", "AverageCpc", "AverageCpaMultipleGoals"):
        obj = active_bs.get(pk)
        if isinstance(obj, dict):
            if obj.get("WeeklySpendLimit"):
                weekly_rub = round(int(obj["WeeklySpendLimit"]) / 1_000_000)
            if obj.get("GoalId"):
                goal_id = int(obj["GoalId"])
            if obj.get("AverageCpa"):
                cpa_rub = round(int(obj["AverageCpa"]) / 1_000_000)
            if obj.get("BidCeiling"):
                bid_ceil_rub = round(int(obj["BidCeiling"]) / 1_000_000)
            break
    if not weekly_rub and live_camp.get("DailyBudget"):
        amt = int((live_camp["DailyBudget"] or {}).get("Amount") or 0)
        if amt:
            weekly_rub = round(amt / 1_000_000) * 7
    return {
        "branch": branch,
        "strategy_type": st_type,
        "weekly_rub": weekly_rub,
        "goal_id": goal_id,
        "cpa_rub": cpa_rub,
        "bid_ceiling_rub": bid_ceil_rub,
        "is_search_active": s_type not in ("", "SERVING_OFF"),
    }


def _collect_campaign_roi_rows(db, cfg: dict, live_map: dict = None) -> tuple:
    from app.main import (
        build_campaign_lookups,
        match_direct_campaign,
        parse_dt_safe,
        translate_status,
        tier_from_status,
    )
    from app.local_ai import get_ml_bundle, get_ml_public_status, predict_lead_records_with_ai

    now = datetime.now()
    d7 = (now - timedelta(days=7)).strftime("%Y-%m-%d")
    d14 = (now - timedelta(days=14)).strftime("%Y-%m-%d")
    d30 = (now - timedelta(days=30)).strftime("%Y-%m-%d")
    d90 = (now - timedelta(days=90)).strftime("%Y-%m-%d")

    all_camps = db.query(DirectCampaign).all()
    by_id, by_name_lower, by_norm = build_campaign_lookups(all_camps)
    dc_by_id = {str(c.campaign_id): c for c in all_camps}

    stat_rows = db.query(DirectStat).filter(DirectStat.date >= d90).all()
    stats_map = {}

    def _ensure(cid_s: str, name_s: str = ""):
        if cid_s not in stats_map:
            stats_map[cid_s] = {
                "cid": cid_s,
                "name": name_s or (dc_by_id[cid_s].name if cid_s in dc_by_id else f"Кампания #{cid_s}"),
                "cost_7d": 0, "clicks_7d": 0, "conv_7d": 0,
                "cost_14d": 0, "clicks_14d": 0, "conv_14d": 0,
                "cost_30d": 0, "clicks_30d": 0, "conv_30d": 0, "bounce_w30": 0.0,
                "cost_90d": 0, "clicks_90d": 0, "conv_90d": 0,
            }
        return stats_map[cid_s]

    for c in all_camps:
        _ensure(str(c.campaign_id), c.name or "")
    for cid_s, lc in (live_map or {}).items():
        _ensure(str(cid_s), lc.get("Name") or "")

    for r in stat_rows:
        cid_s = str(r.campaign_id)
        st = _ensure(cid_s, r.campaign_name or "")
        d = str(r.date or "")
        cost = int(r.cost or 0)
        clicks = int(r.clicks or 0)
        conv = int(r.conversions or 0)
        br = float(r.bounce_rate or 0.0)
        st["cost_90d"] += cost
        st["clicks_90d"] += clicks
        st["conv_90d"] += conv
        if d >= d30:
            st["cost_30d"] += cost
            st["clicks_30d"] += clicks
            st["conv_30d"] += conv
            st["bounce_w30"] += br * max(clicks, 1)
        if d >= d14:
            st["cost_14d"] += cost
            st["clicks_14d"] += clicks
            st["conv_14d"] += conv
        if d >= d7:
            st["cost_7d"] += cost
            st["clicks_7d"] += clicks
            st["conv_7d"] += conv

    cutoff_90 = now - timedelta(days=90)
    cutoff_30 = now - timedelta(days=30)
    cutoff_14 = now - timedelta(days=14)

    evs = db.query(Event).order_by(Event.id.desc()).limit(6000).all()
    lead_cid_map = {}
    matched_events = []
    for ev in evs:
        dt = parse_dt_safe(ev.time)
        if not dt or dt < cutoff_90:
            continue
        cid_m = match_direct_campaign(
            {
                "utm_campaign": ev.utm_campaign or "",
                "utm_content": ev.utm_content or "",
                "utm_source": ev.utm_source or "",
                "utm_medium": ev.utm_medium or "",
            },
            by_id, by_name_lower, by_norm,
        )
        if ev.entity_type == "Лид" and cid_m and ev.entity_id:
            lead_cid_map.setdefault(str(ev.entity_id), str(cid_m))
        matched_events.append((ev, dt, str(cid_m) if cid_m else ""))

    crm_by_cid = {}
    lead_samples_by_cid = {}

    def _ensure_crm(cid_s: str):
        if cid_s not in crm_by_cid:
            crm_by_cid[cid_s] = {
                "lead_ids_14d": set(),
                "lead_ids_30d": set(),
                "qual_ids_30d": set(),
                "lead_ids_90d": set(),
                "qual_ids_90d": set(),
                "deal_rev_90d": {},
                "deal_pipe_90d": {},
                "deal_won_ids": set(),
            }
        return crm_by_cid[cid_s]

    for ev, dt, cid_m in matched_events:
        if not cid_m and ev.lead_id:
            cid_m = lead_cid_map.get(str(ev.lead_id), "")
        if not cid_m:
            continue
        cm = _ensure_crm(cid_m)
        etype = ev.entity_type or ""
        eid = str(ev.entity_id or "")
        key_ent = f"{etype}:{eid}"
        tier = (ev.lead_tier or "") or tier_from_status(ev.status or "")
        is_deal = etype == "Сделка"
        won = _is_won_status(ev.status or "", is_deal, translate_status)
        lid_key = str(ev.lead_id or eid or "")
        if lid_key:
            lev_map = cm.setdefault("_lead_evs_map", {})
            lhd_set = cm.setdefault("_lead_deal_set", set())
            ld_map = cm.setdefault("_lead_dt_map", {})
            lev_map.setdefault(lid_key, []).append(ev)
            if is_deal and int(ev.amount or 0) > 0:
                lhd_set.add(lid_key)
            if lid_key not in ld_map or dt > ld_map[lid_key]:
                ld_map[lid_key] = dt

        if etype == "Лид" or (is_deal and not ev.lead_id):
            cm["lead_ids_90d"].add(key_ent)
            if dt >= cutoff_30:
                cm["lead_ids_30d"].add(key_ent)
            if dt >= cutoff_14:
                cm["lead_ids_14d"].add(key_ent)
            lst = lead_samples_by_cid.setdefault(cid_m, {})
            if eid and eid not in lst and len(lst) < 25:
                lst[eid] = {
                    "entity_id": eid,
                    "title": ev.title or "",
                    "utm_campaign": ev.utm_campaign or "",
                    "utm_content": ev.utm_content or "",
                    "utm_term": ev.utm_term or "",
                    "utm_source": ev.utm_source or "",
                    "utm_medium": ev.utm_medium or "",
                    "entry_channel": ev.entry_channel or "",
                    "source_id": ev.source_id or "",
                    "status": ev.status or "",
                }

        if is_deal or won:
            amt = int(ev.amount or 0)
            if won:
                prev_a = cm["deal_rev_90d"].get(eid, 0)
                if amt > prev_a:
                    cm["deal_rev_90d"][eid] = amt
                cm["deal_won_ids"].add(eid)
                cm["deal_pipe_90d"].pop(eid, None)
            elif amt > 0 and eid not in cm["deal_won_ids"]:
                prev_p = cm["deal_pipe_90d"].get(eid, 0)
                if amt > prev_p:
                    cm["deal_pipe_90d"][eid] = amt

    # Интеграция со SPV-AI: предконверсионная оценка лидов по кампаниям
    ml_bundle = None
    spv_champ = "SPV-AI"
    try:
        ml_bundle = get_ml_bundle(db)
        spv_st = get_ml_public_status(ml_bundle)
        spv_champ = spv_st.get("champion") or "SPV-AI"
    except Exception:
        pass

    spv_avg_by_cid = {}
    if ml_bundle and lead_samples_by_cid:
        for cid_s, recs_map in lead_samples_by_cid.items():
            try:
                preds = predict_lead_records_with_ai(db, ml_bundle, list(recs_map.values()))
                probs = [float(p.get("prob") or 0.0) for p in preds if isinstance(p, dict) and p.get("prob") is not None]
                if probs:
                    spv_avg_by_cid[cid_s] = round(sum(probs) / len(probs) * 100.0, 1)
            except Exception:
                pass

    toxic_goals = set(int(x) for x in (cfg.get("toxic_goal_ids") or [715955567]))
    rows = []
    tot_cost_30 = 0
    tot_cost_90 = 0
    tot_leads_30 = 0
    tot_qual_30 = 0
    tot_rev_90 = 0
    tot_pipe_90 = 0
    wasted_30 = 0
    crit_cnt = 0
    bleed_cnt = 0
    waste_breakdown = []

    for cid_s, st in stats_map.items():
        dc = dc_by_id.get(cid_s)
        lc = (live_map or {}).get(cid_s)
        state = (lc.get("State") if lc else (dc.state if dc else "")) or ""
        status_txt = (lc.get("Status") if lc else (dc.status if dc else "")) or ""
        if state.upper() != "ON" and st["cost_90d"] < 300:
            continue

        cm = crm_by_cid.get(cid_s) or {}
        for _lk_rg, _evs_rg in (cm.get("_lead_evs_map") or {}).items():
            _is_q_rg, _ = is_lead_qualified_events(_evs_rg, has_deal=(_lk_rg in (cm.get("_lead_deal_set") or ())))
            if _is_q_rg:
                cm["qual_ids_90d"].add(f"Лид:{_lk_rg}")
                if (cm.get("_lead_dt_map") or {}).get(_lk_rg, cutoff_90) >= cutoff_30:
                    cm["qual_ids_30d"].add(f"Лид:{_lk_rg}")
        leads_14 = len(cm.get("lead_ids_14d") or ())
        leads_30 = len(cm.get("lead_ids_30d") or ())
        qual_30 = len(cm.get("qual_ids_30d") or ())
        leads_90 = len(cm.get("lead_ids_90d") or ())
        qual_90 = len(cm.get("qual_ids_90d") or ())
        rev_90 = sum((cm.get("deal_rev_90d") or {}).values())
        pipe_90 = sum((cm.get("deal_pipe_90d") or {}).values())
        deals_won = len(cm.get("deal_won_ids") or ())
        spv_prob = spv_avg_by_cid.get(cid_s)

        c14 = st["cost_14d"]
        c30 = st["cost_30d"]
        c90 = st["cost_90d"]
        br30 = round(st["bounce_w30"] / max(st["clicks_30d"], 1), 1) if st["clicks_30d"] else 0.0
        romi_90 = round((rev_90 - c90) / c90 * 100, 1) if c90 > 0 else None

        bs_info = _extract_bs_info(lc) if lc else {
            "branch": "",
            "strategy_type": "",
            "weekly_rub": int(dc.daily_budget or 0) * 7 if dc else 0,
            "goal_id": None,
            "cpa_rub": 0,
            "bid_ceiling_rub": 0,
            "is_search_active": ("поиск" in (st["name"] or "").lower()),
        }
        has_toxic_goal = (bs_info.get("goal_id") in toxic_goals) and bs_info.get("strategy_type") in ("AVERAGE_CPA", "PAY_FOR_CONVERSION", "AVERAGE_CPA_MULTIPLE_GOALS")

        _nl = (st["name"] or "").lower()
        _is_heavy_b2b = any(k in _nl for k in ("тяж", "тендер", "кт", "мрт", "рентген", "локомотив"))
        _p14_lim = max(int(cfg["zero_leads_pause_rub"]), 7500) if (_is_heavy_b2b and br30 < 52.0) else int(cfg["zero_leads_pause_rub"])
        _p30_lim = max(int(cfg["zero_leads_pause_30d_rub"]), 14000) if (_is_heavy_b2b and br30 < 52.0) else int(cfg["zero_leads_pause_30d_rub"])
        _is_rebuilt_master = (cid_s in ("100000001", "100000002", "100000003", "100000004", "100000005", "100000006") and c30 < 8500)
        is_protected_b2b = (rev_90 > 0) or (qual_30 > 0) or (pipe_90 >= 100000 and leads_30 > 0) or (_is_heavy_b2b and br30 < 55.0) or _is_rebuilt_master
        needs_pause = (
            (state.upper() == "ON")
            and not is_protected_b2b
            and (
                (c14 >= _p14_lim and leads_14 == 0)
                or (c30 >= _p30_lim and leads_30 == 0)
                or (c90 >= cfg["no_revenue_90d_pause_rub"] and leads_30 == 0)
            )
        )
        needs_trim = (
            (state.upper() == "ON")
            and not is_protected_b2b
            and not needs_pause
            and (
                (c14 >= cfg["zero_leads_trim_rub"] and leads_14 == 0)
                or (c30 >= cfg["no_qual_30d_trim_rub"] and qual_30 == 0)
            )
        )
        is_early_bleed = (state.upper() == "ON") and (c14 >= cfg["early_bleed_rub"]) and (leads_14 == 0) and (rev_90 == 0)

        if rev_90 > c90 and c90 > 0:
            roi_status = "profitable"
            roi_label = "Прибыльная"
        elif is_protected_b2b:
            roi_status = "working_b2b"
            roi_label = "B2B-поток (под защитой)"
        elif has_toxic_goal or needs_pause:
            roi_status = "critical"
            roi_label = "Токсичная цель" if has_toxic_goal else "Критичный слив без дохода"
        elif needs_trim or is_early_bleed:
            roi_status = "bleeding"
            roi_label = "Расход без лидов"
        elif c30 == 0 and state.upper() == "ON":
            roi_status = "scheduled"
            roi_label = "Ожидает показов"
        else:
            roi_status = "watch"
            roi_label = "Наблюдение"

        reason_txt = ""
        if state.upper() == "ON" and leads_30 == 0 and rev_90 == 0 and c30 > 0:
            stage_hint = (
                "достигнут порог паузы"
                if needs_pause
                else ("достигнут порог урезания бюджета" if needs_trim else ("активна ранняя чистка ключей/минус-слов/АТ" if is_early_bleed else f"разогрев < {cfg['early_bleed_rub']} ₽ (под наблюдением)"))
            )
            reason_txt = f"Расход {c30:,}".replace(",", " ") + f" ₽ за 30д, 0 лидов CRM и 0 ₽ выручки — {stage_hint}"
        elif has_toxic_goal:
            reason_txt = f"Активна токсичная цель {bs_info.get('goal_id')} — подлежит немедленному снятию"
        elif is_protected_b2b:
            reason_txt = f"B2B-защита: выручка {rev_90:,} ₽, pipeline {pipe_90:,} ₽, качеств. лидов {qual_30}".replace(",", " ")

        if state.upper() == "ON":
            tot_cost_30 += c30
            tot_cost_90 += c90
            tot_leads_30 += leads_30
            tot_qual_30 += qual_30
            tot_rev_90 += rev_90
            tot_pipe_90 += pipe_90
            if leads_30 == 0 and rev_90 == 0 and c30 > 0:
                wasted_30 += c30
                waste_breakdown.append({
                    "cid": cid_s,
                    "name": st["name"],
                    "cost_14d": c14,
                    "cost_30d": c30,
                    "leads_30d": leads_30,
                    "roi_status": roi_status,
                    "reason": reason_txt,
                })
            if roi_status == "critical":
                crit_cnt += 1
            elif roi_status == "bleeding":
                bleed_cnt += 1

        rows.append({
            "cid": cid_s,
            "name": st["name"],
            "state": state.upper(),
            "status_txt": status_txt,
            "cost_7d": st["cost_7d"],
            "cost_14d": c14,
            "cost_30d": c30,
            "cost_90d": c90,
            "clicks_30d": st["clicks_30d"],
            "bounce_30d": br30,
            "leads_14d": leads_14,
            "leads_30d": leads_30,
            "qual_30d": qual_30,
            "leads_90d": leads_90,
            "qual_90d": qual_90,
            "revenue_90d": rev_90,
            "pipeline_90d": pipe_90,
            "deals_won_90d": deals_won,
            "romi_90d_pct": romi_90,
            "spv_ai_prob": spv_prob,
            "strategy_type": bs_info["strategy_type"],
            "goal_id": bs_info["goal_id"],
            "weekly_rub": bs_info["weekly_rub"],
            "bid_ceiling_rub": bs_info["bid_ceiling_rub"],
            "is_search_active": bs_info["is_search_active"],
            "has_toxic_goal": has_toxic_goal,
            "is_protected_b2b": is_protected_b2b,
            "needs_pause": needs_pause,
            "needs_trim": needs_trim,
            "is_early_bleed": is_early_bleed,
            "roi_status": roi_status,
            "roi_label": roi_label,
            "reason_txt": reason_txt,
        })

    rows.sort(key=lambda x: (0 if x["state"] == "ON" else 1, -x["cost_30d"], -x["cost_90d"]))
    waste_breakdown.sort(key=lambda x: -x["cost_30d"])
    tot_romi = round((tot_rev_90 - tot_cost_90) / tot_cost_90 * 100, 1) if tot_cost_90 > 0 else 0.0
    summary = {
        "enabled": bool(cfg.get("enabled", True)),
        "spv_ai_champion": spv_champ,
        "active_count": sum(1 for r in rows if r["state"] == "ON"),
        "cost_30d": tot_cost_30,
        "cost_90d": tot_cost_90,
        "leads_30d": tot_leads_30,
        "qual_30d": tot_qual_30,
        "revenue_90d": tot_rev_90,
        "pipeline_90d": tot_pipe_90,
        "romi_90d_pct": tot_romi,
        "wasted_cost_30d": wasted_30,
        "waste_breakdown": waste_breakdown,
        "critical_count": crit_cnt,
        "bleeding_count": bleed_cnt,
        "protected_count": sum(1 for r in rows if r["state"] == "ON" and r["is_protected_b2b"]),
        "toxic_goal_count": sum(1 for r in rows if r["state"] == "ON" and r["has_toxic_goal"]),
        "status_light": "red" if (crit_cnt > 0 or (bleed_cnt > 0 and wasted_30 >= cfg["zero_leads_pause_rub"] * 2)) else ("yellow" if (bleed_cnt > 0 or wasted_30 >= cfg["early_bleed_rub"]) else "green"),
    }
    return rows, summary


def run_roi_guard(db, trigger: str = "bg", auto_apply: bool = True, include_live_direct: bool = True) -> dict:
    from app.campaign_advisor import (
        apply_direct_optimization,
        _direct_post,
        _fetch_report,
        _extract_negative_candidates,
    )
    _GENERIC_1W = {
        "сервис", "ремонт", "обслуживание", "запчасти", "купить", "цена", "москва", "то",
        "медицинский", "медицинское", "техника", "медтехника", "оборудование", "медоборудование",
        "аппарат", "прибор", "диагностика", "клиника", "больница", "установка",
        "маммограф", "дефибриллятор", "инфузаматы", "урофлоуметр", "гастрофиброскоп",
        "гистерофиброскоп", "mindray", "яровит", "cd15", "vanb", "цами", "арц", "виллин",
        "easyprep", "пермед", "эрбаскан", "i-stat", "mediconet", "hysteromat",
        "spirograph", "энтеротест", "automic-i600", "узи-электрон", "есаот",
    }
    t0 = time.time()
    cfg = get_roi_guard_config(db)
    do_apply = bool(auto_apply and cfg.get("enabled", True))
    now = datetime.now()
    now_str = now.strftime("%d.%m.%Y %H:%M:%S")

    cooldowns = load_compressed_snapshot(db, "roi_guard_cooldowns", "global", "latest", as_json=True)
    if not isinstance(cooldowns, dict):
        cooldowns = {}
    cool_td = timedelta(hours=int(cfg.get("cooldown_hours", 12)))

    def _in_cooldown(cid_s: str, rule: str) -> bool:
        ts_s = cooldowns.get(f"{cid_s}:{rule}")
        if not ts_s:
            return False
        try:
            dt_prev = datetime.strptime(ts_s[:19], "%Y-%m-%d %H:%M:%S")
            return (now - dt_prev) < cool_td
        except Exception:
            return False

    def _in_cooldown_hours(cid_s: str, rule: str, hours: int) -> bool:
        ts_s = cooldowns.get(f"{cid_s}:{rule}")
        if not ts_s:
            return False
        try:
            dt_prev = datetime.strptime(ts_s[:19], "%Y-%m-%d %H:%M:%S")
            return (now - dt_prev) < timedelta(hours=hours)
        except Exception:
            return False

    def _mark_cooldown(cid_s: str, rule: str):
        cooldowns[f"{cid_s}:{rule}"] = now.strftime("%Y-%m-%d %H:%M:%S")

    token = get_direct_token() if include_live_direct else None
    live_map = {}
    kws_by_cid = {}
    bms_by_cid = {}

    if token:
        try:
            rc = _direct_post(token, "campaigns", "get", {
                "SelectionCriteria": {"States": ["ON", "SUSPENDED"]},
                "FieldNames": ["Id", "Name", "Type", "State", "Status", "DailyBudget", "NegativeKeywords"],
                "TextCampaignFieldNames": ["BiddingStrategy", "CounterIds"],
                "UnifiedCampaignFieldNames": ["BiddingStrategy"],
            })
            for lc in ((rc.get("result") or {}).get("Campaigns") or []):
                live_map[str(lc["Id"])] = lc
            on_ids = [int(lc["Id"]) for lc in live_map.values() if lc.get("State") == "ON"]
            if on_ids:
                _kw_off = 0
                for _pg in range(15):
                    rk = _direct_post(token, "keywords", "get", {
                        "SelectionCriteria": {"CampaignIds": on_ids[:10], "States": ["ON"]},
                        "FieldNames": ["Id", "CampaignId", "Keyword", "State", "AutotargetingCategories"],
                        "Page": {"Limit": 1000, "Offset": _kw_off},
                    })
                    _rres = rk.get("result") or {}
                    for kw in (_rres.get("Keywords") or []):
                        kws_by_cid.setdefault(str(kw.get("CampaignId")), []).append(kw)
                    _lim_by = _rres.get("LimitedBy")
                    if not _lim_by:
                        break
                    _kw_off = int(_lim_by)
                rb = _direct_post(token, "bidmodifiers", "get", {
                    "SelectionCriteria": {
                        "CampaignIds": on_ids[:10],
                        "Levels": ["CAMPAIGN"],
                        "Types": ["MOBILE_ADJUSTMENT", "TABLET_ADJUSTMENT", "SMART_TV_ADJUSTMENT", "RETARGETING_ADJUSTMENT"],
                    },
                    "FieldNames": ["Id", "CampaignId", "Type"],
                })
                for bm in ((rb.get("result") or {}).get("BidModifiers") or []):
                    bms_by_cid.setdefault(str(bm.get("CampaignId")), []).append(bm)
        except Exception as ex:
            logger.warning(f"roi_guard live fetch err: {ex}", exc_info=True)

    rows, summary = _collect_campaign_roi_rows(db, cfg, live_map=live_map)
    actions_taken = []
    open_alerts = []

    def _verify_direct_readback(kind: str, **kw) -> tuple:
        if not token:
            return True, ""
        try:
            if kind == "keywords_suspend":
                ids = [int(x) for x in (kw.get("ids") or []) if str(x).isdigit()][:1000]
                if not ids:
                    return True, ""
                rv = _direct_post(token, "keywords", "get", {"SelectionCriteria": {"Ids": ids}, "FieldNames": ["Id", "State"]})
                still_on = [int(k["Id"]) for k in ((rv.get("result") or {}).get("Keywords") or []) if (k.get("State") or "").upper() == "ON"]
                if still_on:
                    return False, f"В Директе остались ON: {len(still_on)} фраз"
                return True, f"✓ Самопроверка Директа: {len(ids)} фраз SUSPENDED"
            if kind == "keywords_autotarget":
                ids = [int(x) for x in (kw.get("ids") or []) if str(x).isdigit()][:100]
                if not ids:
                    return True, ""
                rv = _direct_post(token, "keywords", "get", {"SelectionCriteria": {"Ids": ids}, "FieldNames": ["Id", "AutotargetingCategories"]})
                bad = 0
                for k in ((rv.get("result") or {}).get("Keywords") or []):
                    cats = k.get("AutotargetingCategories") or {}
                    items = cats.get("Items") or [] if isinstance(cats, dict) else []
                    ex_ok = any(i.get("Category") == "EXACT" and i.get("Value") == "YES" for i in items)
                    other_on = any(i.get("Category") != "EXACT" and i.get("Value") == "YES" for i in items)
                    if not ex_ok or other_on:
                        bad += 1
                if bad:
                    return False, f"В Директе {bad} групп не сузились до EXACT"
                return True, f"✓ Самопроверка Директа: EXACT=YES ({len(ids)} групп)"
            if kind == "counters":
                cid_i = int(kw["cid"])
                tgt = int(kw["target"])
                rv = _direct_post(token, "campaigns", "get", {"SelectionCriteria": {"Ids": [cid_i]}, "FieldNames": ["Id"], "TextCampaignFieldNames": ["CounterIds"]})
                c_v = ((rv.get("result") or {}).get("Campaigns") or [{}])[0]
                ctrs = [int(x) for x in (((c_v.get("TextCampaign") or {}).get("CounterIds") or {}).get("Items") or [])]
                if ctrs != [tgt]:
                    return False, f"Счётчики в Директе: {ctrs} != [{tgt}]"
                return True, f"✓ Самопроверка Директа: счётчик [{tgt}]"
            if kind == "ads_href":
                ids = [int(x) for x in (kw.get("ids") or []) if str(x).isdigit()][:100]
                rv = _direct_post(token, "ads", "get", {"SelectionCriteria": {"Ids": ids}, "FieldNames": ["Id"], "TextAdFieldNames": ["Href"]})
                bad = [int(a["Id"]) for a in ((rv.get("result") or {}).get("Ads") or []) if "|" in ((a.get("TextAd") or {}).get("Href") or "")]
                if bad:
                    return False, f"Символ '|' остался в объявлениях {bad[:5]}"
                return True, f"✓ Самопроверка Директа: {len(ids)} URL чистые"
            if kind == "ads_sl":
                exp = dict(kw.get("expected") or {})
                if not exp:
                    return True, ""
                rv = _direct_post(token, "ads", "get", {"SelectionCriteria": {"Ids": list(exp.keys())[:100]}, "FieldNames": ["Id"], "TextAdFieldNames": ["SitelinkSetId"]})
                bad = [int(a["Id"]) for a in ((rv.get("result") or {}).get("Ads") or []) if int((a.get("TextAd") or {}).get("SitelinkSetId") or 0) != int(exp[int(a["Id"])])]
                if bad:
                    return False, f"Быстрые ссылки не обновились на {bad[:5]}"
                return True, f"✓ Самопроверка Директа: {len(exp)} объявл. обновлены"
            if kind == "ads_image":
                ids = [int(x) for x in (kw.get("ids") or []) if str(x).isdigit()][:50]
                h_exp = str(kw.get("hash") or "")
                rv = _direct_post(token, "ads", "get", {"SelectionCriteria": {"Ids": ids}, "FieldNames": ["Id"], "TextAdFieldNames": ["AdImageHash"]})
                bad = [int(a["Id"]) for a in ((rv.get("result") or {}).get("Ads") or []) if ((a.get("TextAd") or {}).get("AdImageHash") or "") != h_exp]
                if bad:
                    return False, f"Картинка не привязалась на {bad[:5]}"
                return True, f"✓ Самопроверка Директа: картинка {h_exp} на {len(ids)} объявл."
        except Exception as vex:
            return False, f"Ошибка самопроверки: {vex}"
        return True, ""

    def _record_action(cid_s: str, cname: str, rule: str, title: str, detail: str, ok_flag: bool):
        item = {
            "at": now_str,
            "cid": cid_s,
            "campaign": cname,
            "rule": rule,
            "title": title,
            "detail": detail,
            "ok": ok_flag,
        }
        actions_taken.append(item)
        if ok_flag:
            _mark_cooldown(cid_s, rule)
            try:
                db.add(AiFeedback(campaign_id=str(cid_s), rec_tag="ROI Guard (SPV-AI)", rec_key=f"roi_guard:{rule}:{now.strftime('%Y%m%d')}", vote=1))
                db.commit()
            except Exception:
                db.rollback()

    d14_str = (now - timedelta(days=14)).strftime("%Y-%m-%d")
    today_str = now.strftime("%Y-%m-%d")

    for r in rows:
        if r["state"] != "ON":
            continue
        cid_s = r["cid"]
        cname = r["name"]
        kws = kws_by_cid.get(cid_s, [])
        bms = bms_by_cid.get(cid_s, [])

        # МЕРА 1: Срочное снятие токсичной микро-цели 715955567 (combo_leads)
        if r["has_toxic_goal"]:
            if do_apply and token:
                if r["leads_30d"] >= 10 or r["revenue_90d"] > 0:
                    res = apply_direct_optimization(db, cid_s, "switch_strategy_cpa", {
                        "goal_id": 665429902,
                        "target_cpa_rub": max(900, min(int(r.get("cpa_rub") or 2200), 3500)),
                        "weekly_budget_rub": max(1500, int(r["weekly_rub"] or 4500)),
                        "rec_key": "roi_toxic_goal",
                        "rec_title": "ROI Guard: уход от токсичной цели 715955567",
                        "_source": "roi_guard",
                    })
                    msg = res.get("message") or res.get("error") or ""
                    _record_action(cid_s, cname, "toxic_goal", f"Заменена токсичная цель 715955567 на CRM-цель 665429902 в «{cname}»", msg, bool(res.get("ok")))
                else:
                    safe_cap = _choose_safe_bid_ceiling(cname)
                    safe_weekly = min(int(r["weekly_rub"] or 5000), 5000) if (r["leads_30d"] == 0 and r["revenue_90d"] == 0) else int(r["weekly_rub"] or 5000)
                    safe_weekly = max(1500, safe_weekly)
                    res = apply_direct_optimization(db, cid_s, "switch_strategy_max_clicks", {
                        "bid_ceiling_rub": safe_cap,
                        "weekly_budget_rub": safe_weekly,
                        "rec_key": "roi_toxic_goal",
                        "rec_title": "ROI Guard: срочный перевод с токсичной цели 715955567 на Максимум кликов с потолком CPC",
                        "_source": "roi_guard",
                    })
                    msg = res.get("message") or res.get("error") or ""
                    _record_action(cid_s, cname, "toxic_goal", f"Снята токсичная цель 715955567 → Макс. кликов (потолок {safe_cap} ₽, {safe_weekly} ₽/нед) в «{cname}»", msg, bool(res.get("ok")))
            else:
                open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Стратегия на токсичной цели 715955567 (combo_leads)", "action": "Переключите на «Максимум кликов» с потолком CPC или на CRM-цель 666033741."})

        # МЕРА 2: Принудительная остановка мусорной ключевой фразы 'autotargeting'
        literal_at_ids = [int(k["Id"]) for k in kws if (k.get("Keyword") or "").strip().lower() == "autotargeting"]
        if literal_at_ids:
            if do_apply and token:
                sp = _direct_post(token, "keywords", "suspend", {"SelectionCriteria": {"Ids": literal_at_ids[:1000]}})
                ok_sp = not sp.get("error") and not any(x.get("Errors") for x in ((sp.get("result") or {}).get("SuspendResults") or []))
                vla_ok, vla_msg = _verify_direct_readback("keywords_suspend", ids=literal_at_ids[:1000]) if ok_sp else (False, "Ошибка suspend")
                _record_action(cid_s, cname, "literal_autotarget", f"Остановлена мусорная фраза 'autotargeting' ({len(literal_at_ids)} шт) в «{cname}»", f"IDs: {literal_at_ids[:5]} • {vla_msg}", ok_sp and vla_ok)
            else:
                open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Активна ручная фраза 'autotargeting'", "action": "Остановите буквальный ключ 'autotargeting'."})

        # МЕРА 3: Сужение поискового ---autotargeting строго до EXACT (EXACT=NO и suspend в API Директа запрещены 8305/5005)
        if r["is_search_active"]:
            broad_at_ids = []
            for k in kws:
                if (k.get("Keyword") or "").strip().lower() == "---autotargeting":
                    cats = k.get("AutotargetingCategories") or {}
                    items = cats.get("Items") or [] if isinstance(cats, dict) else (cats if isinstance(cats, list) else [])
                    bad_on = any(it.get("Category") != "EXACT" and it.get("Value") == "YES" for it in items)
                    exact_on = any(it.get("Category") == "EXACT" and it.get("Value") == "YES" for it in items)
                    if bad_on or not exact_on:
                        broad_at_ids.append(int(k["Id"]))
            if broad_at_ids:
                if do_apply and token:
                    upd_items = [{
                        "Id": kid,
                        "AutotargetingCategories": [
                            {"Category": "EXACT", "Value": "YES"},
                            {"Category": "ALTERNATIVE", "Value": "NO"},
                            {"Category": "COMPETITOR", "Value": "NO"},
                            {"Category": "BROADER", "Value": "NO"},
                            {"Category": "ACCESSORY", "Value": "NO"},
                        ],
                    } for kid in broad_at_ids[:100]]
                    ru = _direct_post(token, "keywords", "update", {"Keywords": upd_items})
                    ok_ru = not ru.get("error") and not any(x.get("Errors") for x in ((ru.get("result") or {}).get("UpdateResults") or []))
                    vat_ok, vat_msg = _verify_direct_readback("keywords_autotarget", ids=broad_at_ids[:100]) if ok_ru else (False, "Ошибка update")
                    _record_action(cid_s, cname, "narrow_at", f"Автотаргетинг Поиска сужен строго до Целевых (EXACT) в «{cname}»", f"Отключены альтернативные/широкие/сопутствующие/конкуренты ({len(broad_at_ids)} групп). {vat_msg}", ok_ru and vat_ok)
                else:
                    open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Широкий автотаргетинг Поиска при 0 лидах", "action": "Оставьте только категорию EXACT=YES."})

        # МЕРА 4: Бренд-контроль + остановка рискованных/сливных ключей (учёт низкого CPC и -- отказов) + мгновенные авто-минус-слова
        is_brand_camp = "бренд" in cname.lower()
        if is_brand_camp and r["leads_30d"] == 0 and r["revenue_90d"] == 0 and do_apply and token and not _in_cooldown(cid_s, "brand_guard"):
            non_brand_ids = [
                int(k["Id"]) for k in kws
                if not (k.get("Keyword") or "").strip().lower().startswith("---")
                and not any(bs in (k.get("Keyword") or "").lower() for bs in _BRAND_STEMS)
            ]
            has_real_brand = any(any(bs in (k.get("Keyword") or "").lower() for bs in _BRAND_STEMS) for k in kws)
            if non_brand_ids and has_real_brand:
                sp_b = _direct_post(token, "keywords", "suspend", {"SelectionCriteria": {"Ids": non_brand_ids[:1000]}})
                ok_b = not sp_b.get("error") and not any(x.get("Errors") for x in ((sp_b.get("result") or {}).get("SuspendResults") or []))
                vb_ok, vb_msg = _verify_direct_readback("keywords_suspend", ids=non_brand_ids[:1000]) if ok_b else (False, "Ошибка suspend")
                _record_action(cid_s, cname, "brand_guard", f"Бренд-щит: остановлено {len(non_brand_ids)} небрендовых ключей в «{cname}»", f"В брендовой кампании оставлены только ключи DemoMed. {vb_msg}", ok_b and vb_ok)

        need_kw_clean = (r["is_search_active"] and (r["is_early_bleed"] or (r["cost_30d"] >= 250 and r["leads_30d"] == 0 and r["revenue_90d"] == 0)))
        if need_kw_clean and do_apply and token and not _in_cooldown(cid_s, "kw_and_neg"):
            try:
                kw_rep = _fetch_report(
                    token, f"roi_kw_{cid_s}", "CRITERIA_PERFORMANCE_REPORT",
                    ["CriterionId", "Criterion", "Cost", "Clicks", "BounceRate"],
                    d14_str, today_str,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [cid_s]}],
                )
                kw_active_ids = {int(k["Id"]): (k.get("Keyword") or "") for k in kws if (k.get("Keyword") or "").strip().lower() != "---autotargeting"}
                bad_kw_ids, bad_kw_names = [], []
                perf_by_id = {}
                for row in kw_rep:
                    kid_s = str(row.get("Id") or row.get("CriterionId") or "").strip()
                    if kid_s.isdigit():
                        perf_by_id[int(kid_s)] = row
                for kid_i, kw_txt in kw_active_ids.items():
                    row = perf_by_id.get(kid_i) or {}
                    cost_v = float(str(row.get("Cost") or "0").replace(",", ".") or 0)
                    clicks_v = int(float(row.get("Clicks") or 0))
                    conv_v = 0
                    br_s = str(row.get("BounceRate") or "0").replace("%", "").replace(",", ".").strip()
                    br_v = float(br_s) if br_s and br_s != "--" else 0.0
                    low_kw = kw_txt.strip().lower().strip('"![]+-')
                    toks = [t for t in _re.findall(r"[a-zа-яё0-9\-]+", low_kw) if t]
                    is_generic = (low_kw in _GENERIC_1W) or (len(toks) == 1 and not any(bs in low_kw for bs in _BRAND_STEMS) and len(toks[0]) <= 6)
                    is_toxic = any(tm in low_kw for tm in _TOXIC_KW_MARKERS)
                    if is_toxic or (is_generic and (cost_v >= 20 or clicks_v >= 1)) or (cost_v >= 120 and clicks_v >= 2 and br_v >= 70.0) or (cost_v >= 150 and clicks_v >= 3 and conv_v == 0):
                        bad_kw_ids.append(kid_i)
                        bad_kw_names.append(f"{kw_txt} ({int(cost_v)} ₽)")
                if bad_kw_ids:
                    sp2 = _direct_post(token, "keywords", "suspend", {"SelectionCriteria": {"Ids": bad_kw_ids[:200]}})
                    ok_sp2 = not sp2.get("error") and not any(x.get("Errors") for x in ((sp2.get("result") or {}).get("SuspendResults") or []))
                    vk2_ok, vk2_msg = _verify_direct_readback("keywords_suspend", ids=bad_kw_ids[:200]) if ok_sp2 else (False, "Ошибка suspend")
                    _record_action(cid_s, cname, "kw_and_neg", f"Остановлены сливные/широкие ключи ({len(bad_kw_ids)} шт) в «{cname}»", f"{', '.join(bad_kw_names[:5])} • {vk2_msg}", ok_sp2 and vk2_ok)
            except Exception as ex:
                logger.debug(f"roi_guard kw_rep err {cid_s}: {ex}")

            try:
                d30_str = (now - timedelta(days=30)).strftime("%Y-%m-%d")
                sq_rep = _fetch_report(
                    token, f"roi_sq_{cid_s}", "SEARCH_QUERY_PERFORMANCE_REPORT",
                    ["Query", "Cost", "Clicks", "BounceRate"],
                    d30_str, today_str,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [cid_s]}],
                )
                lc_obj = live_map.get(cid_s) or {}
                neg_raw_list = ((lc_obj.get("NegativeKeywords") or {}).get("Items") or [])
                if not neg_raw_list:
                    for ck in ("TextCampaign", "UnifiedCampaign"):
                        if isinstance(lc_obj.get(ck), dict):
                            neg_raw_list = ((lc_obj[ck].get("NegativeKeywords") or {}).get("Items") or [])
                            if neg_raw_list:
                                break
                exist_negs = {str(w).lstrip('-!"[] ').lower() for w in neg_raw_list}
                _core_safe = set(_CORE_B2B_SAFE_WORDS)
                for _k in kws:
                    _kwl = (_k.get("Keyword") or "").lower()
                    if not any(bs in _kwl for bs in _BRAND_STEMS) and ("официальный сайт" in _kwl or "анализ" in _kwl):
                        continue
                    for _w in _re.findall(r"[a-zа-яё0-9]{3,}", _kwl):
                        if _w not in _AUTO_TOXIC_WORDS:
                            _core_safe.add(_w)
                waste_qs = []
                instant_negs = []
                for row in sq_rep:
                    q = str(row.get("Query") or "").strip()
                    cost_v = float(str(row.get("Cost") or "0").replace(",", ".") or 0)
                    clicks_v = int(float(row.get("Clicks") or 0))
                    if not q or cost_v < 1.0:
                        continue
                    q_low = q.lower()
                    q_toks = _re.findall(r"[a-zа-яё0-9\-]+", q_low)
                    has_toxic_tok = any(t in _AUTO_TOXIC_WORDS for t in q_toks)
                    if has_toxic_tok or cost_v >= 15.0:
                        waste_qs.append({"query": q, "cost": cost_v, "clicks": clicks_v, "zero_lead_bleed": True})
                    for t in q_toks:
                        if t in _AUTO_TOXIC_WORDS and t not in _core_safe and t not in exist_negs and t not in instant_negs:
                            instant_negs.append(t)
                waste_qs.sort(key=lambda x: -x["cost"])
                try:
                    neg_raw = _extract_negative_candidates(waste_qs[:40], cname, list(exist_negs), ml_bad_words=list(_AUTO_TOXIC_WORDS))
                except TypeError:
                    neg_raw = _extract_negative_candidates(waste_qs[:40])
                neg_cands = []
                for w in instant_negs + (neg_raw or []):
                    wl = str(w).lstrip("-!").strip().lower()
                    if wl and wl not in _core_safe and wl not in exist_negs and wl not in neg_cands:
                        neg_cands.append(wl)
                neg_cands = neg_cands[:15]
                if neg_cands:
                    res_n = apply_direct_optimization(db, cid_s, "add_negatives", {
                        "keywords": neg_cands,
                        "rec_key": "roi_auto_negatives",
                        "rec_title": "ROI Guard: авто-минус-слова (конкуренты, бытовые, инфо, низкий CPC)",
                        "_source": "roi_guard",
                    })
                    _record_action(cid_s, cname, "kw_and_neg", f"Добавлено {len(neg_cands)} минус-слов (низкий CPC/конкуренты) в «{cname}»", ", ".join(neg_cands[:8]), bool(res_n.get("ok")))
            except Exception as ex:
                logger.debug(f"roi_guard sq_rep err {cid_s}: {ex}")

        # МЕРА 4b: Превентивная ежедневная чистка поисковых запросов (для ВСЕХ активных Поисковых РК)
        if r["is_search_active"] and do_apply and token and not _in_cooldown_hours(cid_s, "preventive_sq", 24):
            try:
                d3_str = (now - timedelta(days=3)).strftime("%Y-%m-%d")
                sq3 = _fetch_report(
                    token, f"roi_sq3_{cid_s}", "SEARCH_QUERY_PERFORMANCE_REPORT",
                    ["Query", "Cost", "Clicks", "BounceRate"],
                    d3_str, today_str,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [cid_s]}],
                )
                lc_obj_p = live_map.get(cid_s) or {}
                neg_raw_p = ((lc_obj_p.get("NegativeKeywords") or {}).get("Items") or [])
                if not neg_raw_p:
                    for ck in ("TextCampaign", "UnifiedCampaign"):
                        if isinstance(lc_obj_p.get(ck), dict):
                            neg_raw_p = ((lc_obj_p[ck].get("NegativeKeywords") or {}).get("Items") or [])
                            if neg_raw_p:
                                break
                exist_negs_p = {str(w).lstrip('-!"[] ').lower() for w in neg_raw_p}
                safe_p = set(_CORE_B2B_SAFE_WORDS)
                for _k in kws:
                    _kwl = (_k.get("Keyword") or "").lower()
                    for _w in _re.findall(r"[a-zа-яё0-9]{3,}", _kwl):
                        if _w not in _PREVENTIVE_TOXIC_WORDS:
                            safe_p.add(_w)
                tok_cost = {}
                for row in (sq3 or []):
                    q = str(row.get("Query") or "").strip().lower()
                    cost_v = float(str(row.get("Cost") or "0").replace(",", ".") or 0)
                    clicks_v = int(float(row.get("Clicks") or 0))
                    if not q or (cost_v < 1.0 and clicks_v < 1):
                        continue
                    for tok in _re.findall(r"[a-zа-яё0-9\-]+", q):
                        if tok in _PREVENTIVE_TOXIC_WORDS and tok not in safe_p and tok not in exist_negs_p:
                            tok_cost[tok] = max(tok_cost.get(tok, 0.0), cost_v)
                prev_cands = [t for t, _ in sorted(tok_cost.items(), key=lambda x: -x[1])][:15]
                if prev_cands:
                    res_p4 = apply_direct_optimization(db, cid_s, "add_negatives", {
                        "keywords": prev_cands,
                        "rec_key": "roi_preventive_sq",
                        "rec_title": "ROI Guard: ежедневная превентивная чистка поисковых запросов",
                        "_source": "roi_guard",
                    })
                    _record_action(
                        cid_s, cname, "preventive_sq",
                        f"Превентивно добавлено {len(prev_cands)} минус-слов за 3д в «{cname}»",
                        ", ".join(prev_cands[:10]),
                        bool(res_p4.get("ok")),
                    )
                else:
                    _mark_cooldown(cid_s, "preventive_sq")
            except Exception as ex:
                logger.debug(f"roi_guard preventive_sq err {cid_s}: {ex}")

        # МЕРА 4c: Безусловная пре-кликовая ревизия ВСЕХ активных ON-ключей (даже если в РК уже есть лиды)
        if r["is_search_active"] and token and not _in_cooldown(cid_s, "active_kw_audit"):
            _PRE_JUNK_SUBSTRS = (
                "windows", "microsoft", "remontka", "medods", "медпортал", "энциклопедия",
                "программное обеспечение", "вакансии", "работа ", " работа",
                "инженер по ", "техник по ", "обучение обслуживанию", "кокотов",
                "пилинг", "термобумага", "распечатка", "глаз для автореф",
                "лежачих", "лежачий", "инвалидов", " для ухода ", "хосписа", "паллиатив",
                "какое оборудование", "страна производитель",
                "товарный знак", "протокол фаст", "виды датчиков",
                "тестер дыхания", "био нова", "сипап",
                "образовательных учреждениях", "животное", "ветеринарн",
                "окраска по ", "среда мюллера", "агар", "agar", "парафин гистолог", "гистологическая проводка",
                "расходные материалы", "easytouch", "ооо вест медикал",
                "детский автореф", "ребенок", "узи с ai", "узи с ии аппарат",
            )
            _PRE_BROAD_EXACT = {
                "медицинское оборудование купить", "купить медоборудование",
                "продажа медицинского оборудования", "торговля мед оборудованием",
                "оборудование для клиники", "оборудование для частной клиники",
                "профессиональное медицинское оборудование", "медтехника сервис",
                "приборы для офтальмологии", "где купить рентген", "где купить узи",
                "частная больница техника", "частная больница аппараты", "частная больница оборудование",
                "поверка медицинского оборудования", "калибровка медоборудования",
                "центр по ремонту медтехники", "услуги по ремонту медицинского оборудования",
                "оказание услуг по ремонту медицинского оборудования", "услуги ремонта медицинского оборудования",
                "закупки медицинского оборудования", "тендеры медицинское оборудование",
                "закупки оборудования для лпу", "поставка оборудования в клиники",
                "ge медицинское оборудование", "медицинское оборудование general electric",
                "дженерал электрик медицинское оборудование",
            }
            audit_bad_ids, audit_bad_names = [], []
            for _ak in kws:
                _ak_txt = (_ak.get("Keyword") or "").strip()
                _ak_low = _ak_txt.lower()
                if not _ak_txt or _ak_low.startswith("---"):
                    continue
                _ak_toks = set(_re.findall(r"[a-zа-яё0-9\-]+", _ak_low))
                _has_our_brand = any(bs in _ak_low for bs in _BRAND_STEMS)
                _is_j = (
                    (_ak_low in _PRE_BROAD_EXACT)
                    or any(tm in _ak_low for tm in _TOXIC_KW_MARKERS)
                    or any(js in _ak_low for js in _PRE_JUNK_SUBSTRS)
                    or any(t in _PREVENTIVE_TOXIC_WORDS for t in _ak_toks)
                    or ("официальный сайт" in _ak_low and not _has_our_brand)
                )
                if is_brand_camp and not _has_our_brand:
                    _is_j = True
                if _is_j:
                    audit_bad_ids.append(int(_ak["Id"]))
                    audit_bad_names.append(_ak_txt)
            if audit_bad_ids:
                if do_apply:
                    _sp_a = _direct_post(token, "keywords", "suspend", {"SelectionCriteria": {"Ids": audit_bad_ids[:200]}})
                    _ok_a = not _sp_a.get("error") and not any(x.get("Errors") for x in ((_sp_a.get("result") or {}).get("SuspendResults") or []))
                    _va_ok, _va_msg = _verify_direct_readback("keywords_suspend", ids=audit_bad_ids[:200]) if _ok_a else (False, "Ошибка suspend")
                    _record_action(
                        cid_s, cname, "active_kw_audit",
                        f"Пре-кликовая чистка активных ключей ({len(audit_bad_ids)} шт) в «{cname}»",
                        f"{', '.join(audit_bad_names[:6])} • {_va_msg}",
                        _ok_a and _va_ok,
                    )
                    if not _va_ok:
                        open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Расхождение самопроверки после остановки ключей", "action": _va_msg})
                else:
                    open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Найдено {len(audit_bad_ids)} нецелевых ON-ключей", "action": f"Остановите: {', '.join(audit_bad_names[:5])}"})
            else:
                _mark_cooldown(cid_s, "active_kw_audit")

        # МЕРА 5: Устройства
        bm_types = {bm.get("Type") for bm in bms}
        if do_apply and token and ("TABLET_ADJUSTMENT" not in bm_types or "SMART_TV_ADJUSTMENT" not in bm_types) and not _in_cooldown(cid_s, "devices_cut"):
            dev_payload = {
                "tablet_pct": -100,
                "tv_pct": -100,
                "rec_key": "roi_devices_cut",
                "rec_title": "ROI Guard: отключение планшетов и Smart TV (-100%)",
                "_source": "roi_guard",
            }
            if r["is_early_bleed"] and r["bounce_30d"] >= 65.0 and "MOBILE_ADJUSTMENT" not in bm_types:
                dev_payload["mobile_pct"] = -50
            res_d = apply_direct_optimization(db, cid_s, "set_device_modifiers", dev_payload)
            if res_d.get("ok"):
                _record_action(cid_s, cname, "devices_cut", f"Ограничены убыточные устройства в «{cname}»", res_d.get("message") or "", True)

        # МЕРА 6: Срочное урезание бюджета или экстренная пауза при расходе без отдачи
        if r["needs_pause"]:
            if do_apply and token and not _in_cooldown(cid_s, "emergency_pause"):
                res_p = apply_direct_optimization(db, cid_s, "pause_campaign", {
                    "rec_key": "roi_emergency_pause",
                    "rec_title": f"ROI Guard: экстренная пауза — {r['cost_14d']} ₽ (14д) / {r['cost_30d']} ₽ (30д), 0 лидов, 0 ₽ выручки",
                    "_source": "roi_guard",
                })
                _record_action(cid_s, cname, "emergency_pause", f"ЭКСТРЕННАЯ ПАУЗА «{cname}»: расход без лидов и выручки", res_p.get("message") or res_p.get("error") or "", bool(res_p.get("ok")))
            else:
                open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Расход {r['cost_30d']:,} ₽/30д при 0 лидах и 0 ₽ выручки".replace(",", " "), "action": "Рекомендуется экстренная пауза кампании до пересборки семантики."})
        elif r["needs_trim"]:
            cur_w = int(r["weekly_rub"] or 4000)
            target_w = max(1500, int(round(cur_w * 0.5 / 100.0) * 100))
            if cur_w > target_w + 200 and do_apply and token and not _in_cooldown(cid_s, "budget_trim"):
                res_b = apply_direct_optimization(db, cid_s, "update_campaign_budget", {
                    "weekly_budget_rub": target_w,
                    "prev_weekly_rub": cur_w,
                    "choice_mode": "custom",
                    "rec_key": "roi_budget_trim",
                    "rec_title": f"ROI Guard: урезан бюджет {cur_w} → {target_w} ₽/нед при 0 лидах/выручке",
                    "_source": "roi_guard",
                })
                _record_action(cid_s, cname, "budget_trim", f"Урезан бюджет «{cname}»: {cur_w} → {target_w} ₽/нед (нет отдачи)", res_b.get("message") or res_b.get("error") or "", bool(res_b.get("ok")))
            elif cur_w > target_w + 200:
                open_alerts.append({"priority": "high", "cid": cid_s, "title": f"[{cname}] Нет возврата при расходе {r['cost_14d']} ₽/14д", "action": f"Снизить недельный бюджет до {target_w} ₽/нед."})

        # МЕРА 7: Автоматическая блокировка мусорных площадок в РСЯ (exclude_sites)
        if ("рся" in cname.lower() or not r["is_search_active"]) and do_apply and token and not _in_cooldown(cid_s, "rsya_sites_clean"):
            try:
                _d30_rs = (now - timedelta(days=30)).strftime("%Y-%m-%d")
                _pl_rep = _fetch_report(
                    token, f"roi_pl_{cid_s}", "CUSTOM_REPORT",
                    ["Placement", "Cost", "Clicks", "Conversions"],
                    _d30_rs, today_str,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [cid_s]}],
                )
                _junk_pats = ("dsp.yandex", "dzen", "gismeteo", "vkontakte", "ok.android", "ok.ru", "rambler", "mailapp", "browser", "launcher", "weather", "avito", "whatsapp", "game", "dating")
                _bad_sites = []
                for _pr in (_pl_rep or []):
                    _pl = str(_pr.get("Placement") or "").strip().lower()
                    _pcost = float(str(_pr.get("Cost") or "0").replace(",", ".") or 0)
                    _pclk = int(float(_pr.get("Clicks") or 0))
                    _pconv = int(float(_pr.get("Conversions") or 0))
                    _pl = _re.sub(r"^https?://", "", _pl).split("/")[0].split(":")[0].strip(".")
                    _pl = _pl[4:] if _pl.startswith("www.") else _pl
                    if not _pl or not _re.match(r"^[a-z0-9][a-z0-9.-]*\.[a-z0-9]{2,63}$", _pl) or _pl in ("ya.ru", "yandex.ru", "yandex.net", "ya.cc") or _pl.endswith(".yandex.ru") or _pl.startswith("com."):
                        continue
                    if _pconv == 0 and (_pcost >= 45 or (_pclk >= 2 and any(jp in _pl for jp in _junk_pats))):
                        _bad_sites.append(_pl)
                _bad_sites = list(dict.fromkeys(_bad_sites))[:40]
                if _bad_sites:
                    _r_ex = apply_direct_optimization(db, cid_s, "exclude_sites", {
                        "sites": _bad_sites,
                        "rec_key": "roi_clean_rsy",
                        "rec_title": "ROI Guard: автоисключение пустых площадок РСЯ",
                        "_source": "roi_guard",
                    })
                    _mark_cooldown(cid_s, "rsya_sites_clean")
                    if _r_ex.get("ok"):
                        _record_action(cid_s, cname, "rsya_sites_clean", f"Исключено {len(_bad_sites)} пустых площадок РСЯ в «{cname}»", ", ".join(_bad_sites[:8]), True)
                else:
                    _mark_cooldown(cid_s, "rsya_sites_clean")
            except Exception as ex:
                logger.debug(f"roi_guard rsya_sites_clean err {cid_s}: {ex}")

    if token and live_map:
        try:
            on_cids_rg = [int(k) for k, v in live_map.items() if v.get("State") == "ON"]
            target_mc = int(os.getenv("METRIKA_COUNTER_ID") or 103802181)
            for _cid_s, _lc in live_map.items():
                if _lc.get("State") != "ON":
                    continue
                _tc_obj = _lc.get("TextCampaign")
                if not isinstance(_tc_obj, dict):
                    continue
                _ctrs = [int(x) for x in ((_tc_obj.get("CounterIds") or {}).get("Items") or [])]
                if _ctrs != [target_mc]:
                    _fixed_c = False
                    if do_apply and not _in_cooldown(_cid_s, "fix_counters"):
                        _rcu = _direct_post(token, "campaigns", "update", {
                            "Campaigns": [{"Id": int(_cid_s), "TextCampaign": {"CounterIds": {"Items": [target_mc]}}}]
                        })
                        _ok_cu = not _rcu.get("error") and not any(x.get("Errors") for x in ((_rcu.get("result") or {}).get("UpdateResults") or []))
                        _vc_ok, _vc_msg = _verify_direct_readback("counters", cid=_cid_s, target=target_mc) if _ok_cu else (False, "Ошибка update")
                        _record_action(_cid_s, _lc.get("Name") or _cid_s, "fix_counters", f"Счётчик Метрики исправлен на {target_mc} в «{_lc.get('Name')}»", f"Было: {_ctrs} • {_vc_msg}", _ok_cu and _vc_ok)
                        _fixed_c = _ok_cu and _vc_ok
                    if not _fixed_c:
                        open_alerts.append({"priority": "med", "cid": _cid_s, "title": f"[{_lc.get('Name')}] Некорректный счётчик Метрики: {_ctrs}", "action": f"Оставьте только основной счётчик {target_mc}."})

            if on_cids_rg:
                _ra = _direct_post(token, "ads", "get", {
                    "SelectionCriteria": {"CampaignIds": on_cids_rg[:10], "States": ["ON"]},
                    "FieldNames": ["Id", "CampaignId", "Status"],
                    "TextAdFieldNames": ["Href", "SitelinkSetId", "AdImageHash"],
                    "Page": {"Limit": 200},
                })
                _ads_list = (_ra.get("result") or {}).get("Ads") or []
                _pipe_c = set()
                _pipe_ads_upd = []
                _noimg_c = set()
                _noimg_ads = []
                _sl_ids = set()
                _ads_by_sl = {}
                _rsya_cset = {int(k) for k, v in live_map.items() if v.get("State") == "ON" and "рся" in (v.get("Name") or "").lower()}
                _urls_rg = {}
                for _ad in _ads_list:
                    _aid = int(_ad.get("Id") or 0)
                    _ta = _ad.get("TextAd") or {}
                    _h = _ta.get("Href") or ""
                    _acid = int(_ad.get("CampaignId") or 0)
                    if "|" in _h and _aid:
                        _pipe_c.add(str(_acid))
                        _pipe_ads_upd.append({"Id": _aid, "TextAd": {"Href": _h.replace("|", "-")}})
                    if _ta.get("SitelinkSetId"):
                        _sid = int(_ta["SitelinkSetId"])
                        _sl_ids.add(_sid)
                        _ads_by_sl.setdefault(_sid, []).append(_aid)
                    if _acid in _rsya_cset and not _ta.get("AdImageHash") and _aid:
                        _noimg_c.add(str(_acid))
                        _noimg_ads.append((_aid, _acid))
                    if _h.startswith("http") and len(_urls_rg) < 6:
                        _urls_rg[_h.split("?")[0]] = (_acid, _h)

                if _pipe_ads_upd:
                    _pipe_fixed = False
                    _pipe_key = ",".join(sorted(_pipe_c))
                    if do_apply and not _in_cooldown(_pipe_key, "fix_pipe_urls"):
                        _rpu = _direct_post(token, "ads", "update", {"Ads": _pipe_ads_upd[:100]})
                        _ok_pu = not _rpu.get("error") and not any(x.get("Errors") for x in ((_rpu.get("result") or {}).get("UpdateResults") or []))
                        _vp_ok, _vp_msg = _verify_direct_readback("ads_href", ids=[x["Id"] for x in _pipe_ads_upd[:100]]) if _ok_pu else (False, "Ошибка update")
                        _record_action(_pipe_key, "Мастер-кампании", "fix_pipe_urls", f"Автоматически заменён '|' на '-' в {len(_pipe_ads_upd)} объявлениях", f"Кампании: {_pipe_key} • {_vp_msg}", _ok_pu and _vp_ok)
                        _pipe_fixed = _ok_pu and _vp_ok
                    if not _pipe_fixed:
                        open_alerts.append({"priority": "high", "cid": _pipe_key, "title": "В активных объявлениях найден символ '|' в UTM (риск HTTP 403 WAF)", "action": "Замените '|' на '-' в объявлениях и быстрых ссылках."})

                if _sl_ids:
                    _rsl = _direct_post(token, "sitelinks", "get", {"SelectionCriteria": {"Ids": sorted(_sl_ids)[:50]}, "FieldNames": ["Id", "Sitelinks"]})
                    _bad_sl_sets = []
                    for _ss in ((_rsl.get("result") or {}).get("SitelinksSets") or []):
                        if any("|" in (sl.get("Href") or "") for sl in (_ss.get("Sitelinks") or [])):
                            _bad_sl_sets.append(_ss)
                    if _bad_sl_sets:
                        _sl_fixed = False
                        if do_apply and not _in_cooldown("global", "fix_pipe_sl"):
                            _sl_rebuilt = 0
                            _old_sl_del = []
                            _ads_sl_upd = []
                            for _ss in _bad_sl_sets[:20]:
                                _old_sid = int(_ss["Id"])
                                _new_sls = []
                                for sl in (_ss.get("Sitelinks") or []):
                                    _item_sl = {"Title": sl.get("Title") or "", "Href": (sl.get("Href") or "").replace("|", "-")}
                                    if sl.get("Description"):
                                        _item_sl["Description"] = sl["Description"]
                                    _new_sls.append(_item_sl)
                                _add_sl = _direct_post(token, "sitelinks", "add", {"SitelinksSets": [{"Sitelinks": _new_sls}]})
                                _add_res = ((_add_sl.get("result") or {}).get("AddResults") or [])
                                if _add_res and _add_res[0].get("Id"):
                                    _new_sid = int(_add_res[0]["Id"])
                                    for _aid in _ads_by_sl.get(_old_sid, []):
                                        _ads_sl_upd.append({"Id": _aid, "TextAd": {"SitelinkSetId": _new_sid}})
                                    _old_sl_del.append(_old_sid)
                                    _sl_rebuilt += 1
                            if _ads_sl_upd:
                                _direct_post(token, "ads", "update", {"Ads": _ads_sl_upd[:100]})
                            if _old_sl_del:
                                _direct_post(token, "sitelinks", "delete", {"SelectionCriteria": {"Ids": _old_sl_del[:50]}})
                            _exp_sl = {x["Id"]: x["TextAd"]["SitelinkSetId"] for x in _ads_sl_upd}
                            _vsl_ok, _vsl_msg = _verify_direct_readback("ads_sl", expected=_exp_sl) if _sl_rebuilt > 0 else (False, "Не пересобрано")
                            _sl_fixed = (_sl_rebuilt > 0) and _vsl_ok
                            _record_action("global", "Быстрые ссылки", "fix_pipe_sl", f"Пересобрано { _sl_rebuilt } наборов быстрых ссылок (убран '|')", f"Обновлено объявлений: {len(_ads_sl_upd)} • {_vsl_msg}", _sl_fixed)
                        if not _sl_fixed:
                            open_alerts.append({"priority": "high", "cid": "global", "title": f"В {len(_bad_sl_sets)} наборах быстрых ссылок найден '|' в URL", "action": "Пересоберите быстрые ссылки без символа '|'."})

                if _noimg_ads:
                    _img_fixed = False
                    _img_key = ",".join(sorted(_noimg_c))
                    if do_apply and not _in_cooldown(_img_key, "fix_rsya_images"):
                        _rimg = _direct_post(token, "adimages", "get", {"FieldNames": ["AdImageHash", "Type", "Associated", "Name"], "Page": {"Limit": 100}})
                        _imgs = [x for x in ((_rimg.get("result") or {}).get("AdImages") or []) if x.get("Type") == "REGULAR"]
                        _assoc_imgs = [x for x in _imgs if x.get("Associated") == "YES" and x.get("AdImageHash")]
                        _pick = (_assoc_imgs or [x for x in _imgs if x.get("AdImageHash")])
                        if _pick:
                            _def_hash = _pick[0]["AdImageHash"]
                            _ru_img = _direct_post(token, "ads", "update", {"Ads": [{"Id": aid, "TextAd": {"AdImageHash": _def_hash}} for aid, _ in _noimg_ads[:50]]})
                            _ok_img = not _ru_img.get("error") and not any(x.get("Errors") for x in ((_ru_img.get("result") or {}).get("UpdateResults") or []))
                            _vi_ok, _vi_msg = _verify_direct_readback("ads_image", ids=[aid for aid, _ in _noimg_ads[:50]], hash=_def_hash) if _ok_img else (False, "Ошибка update")
                            _record_action(_img_key, "РСЯ", "fix_rsya_images", f"Автоматически прикреплено изображение РСЯ к {len(_noimg_ads)} объявлениям", f"Hash: {_def_hash} • {_vi_msg}", _ok_img and _vi_ok)
                            _img_fixed = _ok_img and _vi_ok
                    if not _img_fixed:
                        open_alerts.append({"priority": "high", "cid": _img_key, "title": "Объявления РСЯ без изображений (AdImageHash=None)", "action": "Загрузите и прикрепите изображение REGULAR в разделе «Картинки РСЯ»."})

                _rag = _direct_post(token, "adgroups", "get", {"SelectionCriteria": {"CampaignIds": on_cids_rg[:10]}, "FieldNames": ["Id", "CampaignId", "Name", "Status", "ServingStatus"], "Page": {"Limit": 200}})
                _rarely_g, _draft_g = [], []
                for _ag in ((_rag.get("result") or {}).get("AdGroups") or []):
                    _st = (_ag.get("Status") or "").upper()
                    _ss_ag = (_ag.get("ServingStatus") or "").upper()
                    _cname_g = (live_map.get(str(_ag.get("CampaignId"))) or {}).get("Name") or str(_ag.get("CampaignId"))
                    if _st == "DRAFT":
                        _draft_g.append(f"{_cname_g}: {_ag.get('Name')}")
                    elif _ss_ag == "RARELY_SERVED" and _st != "ARCHIVED":
                        _rarely_g.append(f"{_cname_g}: {_ag.get('Name')}")
                if _rarely_g:
                    open_alerts.append({"priority": "med", "cid": "global", "title": f"Группы со статусом RARELY_SERVED («Мало показов»): {len(_rarely_g)}", "action": f"Объедините или пересоберите фразы: {', '.join(_rarely_g[:4])}"})
                if _draft_g:
                    open_alerts.append({"priority": "med", "cid": "global", "title": f"Заброшенные группы в статусе DRAFT: {len(_draft_g)}", "action": f"Отправьте на модерацию или удалите черновики: {', '.join(_draft_g[:4])}"})

                if _urls_rg:
                    import httpx as _hx_rg
                    with _hx_rg.Client(timeout=4.0) as _hc_rg:
                        for _bu, (_acid, _ru) in _urls_rg.items():
                            _tu = (_ru.replace("{campaign_id}", str(_acid)).replace("{gbid}", "1").replace("{adgroup_id}", "1").replace("{ad_id}", "1").replace("{phrase_id}", "1").replace("{source_type}", "search").replace("{source}", "none").replace("{device_type}", "desktop").replace("{position_type}", "premium").replace("{position}", "1").replace("{region_id}", "213").replace("{match_type}", "exact").replace("{keyword}", "test"))
                            _r_url = _hc_rg.get(_tu, follow_redirects=True)
                            _txt_rg = (_r_url.text or "").lower()
                            _waf_hit = _r_url.status_code >= 400 or len(_r_url.text or "") < 2000 or any(w in _txt_rg for w in ("доступ запрещ", "403 forbidden", "attention required", "cloudflare"))
                            if _waf_hit:
                                open_alerts.append({"priority": "high", "cid": str(_acid), "title": f"Посадочный URL отдаёт ошибку/заглушку (HTTP {_r_url.status_code}): {_bu[:50]}", "action": "Срочно проверьте доступность страницы, WAF и UTM-метки."})
                                break
                            if "utm_campaign=" not in str(_r_url.url):
                                open_alerts.append({"priority": "high", "cid": str(_acid), "title": f"Редирект обрезает utm_campaign на {_bu[:50]}", "action": "Проверьте правила редиректов Nginx/WordPress на example-clinic.ru."})
                                break
        except Exception as ex:
            logger.debug(f"roi_guard asset/http check err: {ex}")

    if actions_taken and token:
        try:
            rc2 = _direct_post(token, "campaigns", "get", {
                "SelectionCriteria": {"States": ["ON", "SUSPENDED"]},
                "FieldNames": ["Id", "Name", "Type", "State", "Status", "DailyBudget", "NegativeKeywords"],
                "TextCampaignFieldNames": ["BiddingStrategy", "CounterIds"],
                "UnifiedCampaignFieldNames": ["BiddingStrategy"],
            })
            live_map = {str(lc["Id"]): lc for lc in ((rc2.get("result") or {}).get("Campaigns") or [])}
            rows, summary = _collect_campaign_roi_rows(db, cfg, live_map=live_map)
        except Exception:
            pass

    state = {
        "ok": True,
        "updated_at": now_str,
        "trigger": trigger,
        "duration_ms": int((time.time() - t0) * 1000),
        "auto_apply": do_apply,
        "summary": summary,
        "campaigns": rows[:30],
        "actions_taken": actions_taken,
        "open_alerts": open_alerts[:12],
    }

    if actions_taken:
        try:
            from app.database import CompressedSnapshot
            from app.campaign_advisor import _AUDIT_CACHE
            _changed_cids = {str(a.get("cid")) for a in actions_taken if a.get("cid")}
            for _ck in list(_AUDIT_CACHE.keys()):
                if any(_ck.startswith(f"{_cc}:") for _cc in _changed_cids):
                    _AUDIT_CACHE.pop(_ck, None)
            if _changed_cids:
                db.query(CompressedSnapshot).filter(
                    CompressedSnapshot.kind == "camp_audit_full",
                    CompressedSnapshot.entity_id.in_(list(_changed_cids)),
                ).delete(synchronize_session=False)
                db.commit()
        except Exception:
            db.rollback()

    try:
        save_compressed_snapshot(db, "roi_guard_state", "global", "latest", state)
        save_compressed_snapshot(db, "roi_guard_cooldowns", "global", "latest", cooldowns)
        _append_actions_log(db, actions_taken)
    except Exception as ex:
        logger.warning(f"roi_guard save err: {ex}")

    if actions_taken or trigger == "manual":
        try:
            ok_cnt = sum(1 for a in actions_taken if a.get("ok"))
            log_ai_operation(
                db,
                source="roi_guard",
                category="roi_guard",
                action="roi_guard_cycle",
                status="ok" if summary["status_light"] == "green" else "warn",
                summary=f"ROI Guard ({trigger}, {summary.get('spv_ai_champion', 'SPV-AI')}): расход 30д {summary['cost_30d']} ₽ → лиды {summary['leads_30d']}, выручка 90д {summary['revenue_90d']} ₽, применено мер: {ok_cnt}",
                details={"actions": [a["title"] for a in actions_taken[:5]]},
                auto_fixed=actions_taken[0]["title"] if actions_taken else None,
                ai_lesson=f"Сливающие: {summary['bleeding_count']}, критичные: {summary['critical_count']}",
                ml_signal={"key": f"roi_guard:{int(time.time())}", "kind": "roi_guard", "text": f"cost30={summary['cost_30d']} leads={summary['leads_30d']} waste={summary['wasted_cost_30d']}", "label": 1 if ok_cnt > 0 or summary["wasted_cost_30d"] == 0 else 0, "weight": 1.15, "reason": "ROI Guard + SPV-AI цикл"},
                defer_retrain=True,
            )
        except Exception:
            pass

    return state


def get_roi_guard_state(db) -> dict:
    snap = load_compressed_snapshot(db, "roi_guard_state", "global", "latest", as_json=True)
    if isinstance(snap, dict) and snap.get("ok"):
        out = dict(snap)
        out["recent_actions"] = _get_actions_log(db)[:30]
        return out
    return run_roi_guard(db, trigger="init", auto_apply=False, include_live_direct=False)
