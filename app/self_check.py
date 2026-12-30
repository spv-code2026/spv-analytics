import os
import re
import time
import logging
from datetime import datetime, timedelta
import httpx

from app.database import (
    Event, DirectStat, DirectCampaign, WebhookQueue, SiteTouch,
    CompressedSnapshot, save_compressed_snapshot, load_compressed_snapshot,
)
from app.local_ai import train_local_ai, get_ml_bundle, get_ml_public_status, predict_lead_records_with_ai, _clean_text, CAMPAIGN_ALIAS_MAP

logger = logging.getLogger(__name__)



import re as _re_mod

_TEST_TITLE_RE = _re_mod.compile(
    r"(?:^|[\s_\-.,:/«\x22'(\[])(?:тест(?:ирован\w*|ов\w*)?|test(?:ing|_live)?)(?:$|[\s_\-.,:/»\x22')\]])",
    _re_mod.IGNORECASE,
)


def _is_test_crm_title(title: str) -> bool:
    s = (title or "").strip()
    if not s:
        return False
    return bool(_TEST_TITLE_RE.search(s))

def _env_bitrix_webhook() -> str:
    return (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").rstrip("/") + "/"


def _bitrix_to_ru(iso_str: str) -> str:
    if not iso_str:
        return datetime.now().strftime("%d.%m.%Y %H:%M:%S")
    try:
        return datetime.fromisoformat(str(iso_str)).strftime("%d.%m.%Y %H:%M:%S")
    except Exception:
        return datetime.now().strftime("%d.%m.%Y %H:%M:%S")


def _parse_dt(s: str):
    if not s:
        return None
    for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(str(s)[:19], fmt)
        except Exception:
            pass
    try:
        return datetime.fromisoformat(str(s)[:19])
    except Exception:
        return None


def _is_valid_client_id(cid: str) -> bool:
    s = str(cid or "").strip()
    return bool(s and s != "Нет" and re.fullmatch(r"\d{8,24}", s))


def _tier_from_stage(status_id: str) -> str:
    s = str(status_id or "").split(":")[-1]
    t_target = os.getenv("BITRIX24_TARGET_STATUS_ID") or "UC_TARGET"
    t_trader = os.getenv("BITRIX24_TRADER_STATUS_ID") or "UC_TRADER"
    if s in (t_target, "UC_TARGET", "Целевой (1 ур.)"):
        return "1 ур. Целевой"
    if s in (t_trader, "UC_TRADER", "Торгующий (2 ур.)"):
        return "2 ур. Торгующий"
    return ""


QUAL_V2_START_DT = datetime(2026, 12, 7, 0, 0, 0)


def _is_work_stage(status_val: str) -> bool:
    s = str(status_val or "").split(":")[-1].strip().lower()
    return s in ("in_process", "в работе", "converted", "качественный (сделка)")


def _is_tier_or_conv_stage(status_val: str) -> bool:
    s = str(status_val or "").split(":")[-1].strip().lower()
    t_target = (os.getenv("BITRIX24_TARGET_STATUS_ID") or "UC_TARGET").lower()
    t_trader = (os.getenv("BITRIX24_TRADER_STATUS_ID") or "UC_TRADER").lower()
    t_good = (os.getenv("BITRIX24_GOOD_STATUS_ID") or "CONVERTED").lower()
    return s in (
        t_target, "uc_target", "целевой (1 ур.)",
        t_trader, "uc_trader", "торгующий (2 ур.)",
        t_good, "converted", "качественный (сделка)",
    )


def is_lead_qualified_events(evs, has_deal: bool = False) -> tuple:
    """До 07.12.2026 сохраняем прежнюю логику (достаточно 1 или 2 ур.);
    начиная с 07.12.2026 лид считается качественным ТОЛЬКО если получил 1 или 2 ур. И переведён в «В работе» (или в сделку)."""
    tier = ""
    in_work = bool(has_deal)
    max_dt = None
    pre_v2_qualified = False
    for ev in (evs or []):
        if isinstance(ev, dict):
            st = ev.get("status") or ""
            lt = ev.get("lead_tier") or ""
            et = ev.get("entity_type") or ""
            amt = int(ev.get("amount") or 0)
            t_str = ev.get("time") or ""
        else:
            st = getattr(ev, "status", "") or ""
            lt = getattr(ev, "lead_tier", "") or ""
            et = getattr(ev, "entity_type", "") or ""
            amt = int(getattr(ev, "amount", 0) or 0)
            t_str = getattr(ev, "time", "") or ""
        ev_dt = _parse_dt(t_str)
        if ev_dt and (max_dt is None or ev_dt > max_dt):
            max_dt = ev_dt
        t = lt or _tier_from_stage(st)
        if not tier and t in ("1 ур. Целевой", "2 ур. Торгующий"):
            tier = t
        if _is_work_stage(st) or (et == "Сделка" and amt > 0):
            in_work = True
        if ev_dt and ev_dt < QUAL_V2_START_DT and (_is_tier_or_conv_stage(st) or (et == "Сделка" and amt > 0)):
            pre_v2_qualified = True
    is_pre_v2 = pre_v2_qualified or (max_dt is not None and max_dt < QUAL_V2_START_DT)
    if is_pre_v2:
        return bool(tier), tier
    return bool(tier and in_work), tier


def _has_sent_good_goal(evs) -> bool:
    good_goal = os.getenv("METRIKA_GOOD_GOAL_ID") or "crm_lead_good"
    for ev in (evs or []):
        ms = str(getattr(ev, "metrika_status", "") or "")
        mc = str(getattr(ev, "metrika_class", "") or "")
        st = str(getattr(ev, "status", "") or "")
        if mc == "success" and (
            "качественный лид" in ms.lower()
            or good_goal in ms
            or (st in ("Целевой (1 ур.)", "Качественный (Сделка)") and "импорт" not in ms.lower() and "ожидает" not in ms.lower() and "cdp" not in ms.lower())
        ):
            return True
    return False


def _status_meta_for_tier(tier: str):
    if tier == "1 ур. Целевой":
        return "Целевой (1 ур.)", "wait", ""
    if tier == "2 ур. Торгующий":
        return "Торгующий (2 ур.)", "wait", ""
    return "", "wait", ""


def _send_to_metrika_sync(client_id: str, entity_id: str, target_goal: str, entity_type: str = "lead", http_client=None, yclid: str = ""):
    token = os.getenv("YANDEX_OAUTH_TOKEN")
    counter_id = os.getenv("METRIKA_COUNTER_ID")
    if not counter_id or not token or not target_goal:
        return "Нет цели", "wait"
    has_cid = _is_valid_client_id(client_id)
    has_yclid = _is_valid_client_id(yclid)
    if not has_cid and not has_yclid:
        return "Не отправлен", "wait"
    purchase_id = f"{entity_type}_{entity_id}_{target_goal}"
    url = f"https://api-metrika.yandex.net/management/v1/counter/{counter_id}/offline_conversions/upload"
    headers = {"Authorization": f"OAuth {token}"}
    if has_cid:
        csv_content = f"ClientId,Target,DateTime,PurchaseId\n{client_id},{target_goal},{int(time.time())},{purchase_id}"
    else:
        csv_content = f"Yclid,Target,DateTime,PurchaseId\n{str(yclid).strip()},{target_goal},{int(time.time())},{purchase_id}"
    files = {"file": ("data.csv", csv_content.encode("utf-8"), "text/csv")}
    try:
        if http_client is not None:
            resp = http_client.post(url, headers=headers, files=files, timeout=15)
        else:
            with httpx.Client(timeout=15) as cl:
                resp = cl.post(url, headers=headers, files=files)
        if resp.status_code != 200:
            return f"Ошибка API ({resp.status_code})", "bad"
        data = {}
        try:
            data = resp.json()
        except Exception:
            data = {}
        problems = [str(err.get("message") or err) for err in (data.get("errors") or [])]
        uploading = data.get("uploading")
        if isinstance(uploading, dict):
            up_st = str(uploading.get("status", "UPLOADED")).upper()
            if up_st not in ("UPLOADED", "PROCESSED", "OK", "LINKED"):
                problems.append(f"status={up_st}")
        if problems:
            return f"Ошибка Метрики: {'; '.join(problems)[:230]}", "bad"
        return "Успешно (UPLOADED)", "success"
    except Exception as ex:
        logger.warning(f"Metrika sync upload err {entity_id}: {ex}")
        return "Ошибка сети", "bad"


def fetch_stage_history_batch_sync(lead_ids: list, http_client=None) -> dict:
    """Возвращает {lead_id: [items...]} из Bitrix24 crm.stagehistory.list (entityTypeId=1)."""
    wh = _env_bitrix_webhook()
    out = {}
    if not wh or wh == "/" or not lead_ids:
        return out
    clean_ids = []
    seen = set()
    for lid in lead_ids:
        s = str(lid or "").strip()
        if s.isdigit() and s not in seen:
            seen.add(s)
            clean_ids.append(s)
    if not clean_ids:
        return out

    own_client = http_client is None
    cl = httpx.Client(timeout=20) if own_client else http_client
    try:
        url = f"{wh}crm.stagehistory.list.json"
        for i in range(0, len(clean_ids), 35):
            chunk = clean_ids[i:i + 35]
            start = 0
            chunk_ok = True
            while True:
                payload = {
                    "entityTypeId": 1,
                    "filter": {"OWNER_ID": chunk if len(chunk) > 1 else chunk[0]},
                    "order": {"ID": "ASC"},
                    "select": ["ID", "OWNER_ID", "CREATED_TIME", "STATUS_ID"],
                    "start": start,
                }
                try:
                    r = cl.post(url, json=payload, timeout=15)
                except Exception:
                    chunk_ok = False
                    break
                if r.status_code != 200:
                    chunk_ok = False
                    break
                data = r.json()
                res = data.get("result") or {}
                items = res.get("items") if isinstance(res, dict) else (res if isinstance(res, list) else [])
                for it in (items or []):
                    oid = str(it.get("OWNER_ID") or "")
                    if oid:
                        out.setdefault(oid, []).append(it)
                if "next" in data and data["next"]:
                    start = data["next"]
                    time.sleep(0.15)
                else:
                    break
            if not chunk_ok and len(chunk) > 1:
                for oid in chunk:
                    try:
                        r1 = cl.post(url, json={"entityTypeId": 1, "filter": {"OWNER_ID": oid}, "order": {"ID": "ASC"}}, timeout=12)
                        if r1.status_code == 200:
                            items1 = (r1.json().get("result") or {}).get("items") or []
                            for it in items1:
                                out.setdefault(oid, []).append(it)
                    except Exception:
                        pass
                    time.sleep(0.12)
            time.sleep(0.15)
    finally:
        if own_client:
            cl.close()
    return out


async def recover_single_lead_tiers_async(db, client, entity_id: str, lead_ctx: dict = None) -> dict:
    """Асинхронно догружает crm.stagehistory.list для 1 лида прямо в вебхуке,
    чтобы быстрые смены стадий (например 1 ур. -> В работе за 5 сек) не терялись."""
    wh = _env_bitrix_webhook()
    res_info = {"restored_event": False, "tier": "", "metrika_sent": False}
    if not wh or wh == "/" or not str(entity_id).isdigit():
        return res_info
    try:
        r = await client.post(
            f"{wh}crm.stagehistory.list.json",
            json={"entityTypeId": 1, "filter": {"OWNER_ID": str(entity_id)}, "order": {"ID": "ASC"}},
            timeout=12,
        )
        if r.status_code != 200:
            return res_info
        items = ((r.json().get("result") or {}).get("items") or [])
    except Exception:
        return res_info

    tier_hits = []
    for it in items:
        t = _tier_from_stage(it.get("STATUS_ID") or "")
        if t:
            tier_hits.append((t, it.get("CREATED_TIME") or ""))
    if not tier_hits:
        return res_info

    chosen_tier, chosen_time = tier_hits[0]
    res_info["tier"] = chosen_tier
    status_ru, st_cls, _ = _status_meta_for_tier(chosen_tier)
    in_work_hist = any(_is_work_stage(it.get("STATUS_ID") or "") for it in items)

    siblings = db.query(Event).filter(Event.entity_type == "Лид", Event.entity_id == str(entity_id)).order_by(Event.id.asc()).all()
    in_work_hist = in_work_hist or any(_is_work_stage(ev.status) for ev in siblings)
    if in_work_hist:
        st_cls = "success"
    sent_good = _has_sent_good_goal(siblings)

    # Пропагируем tier во все уже существующие события этого лида (и привязанных сделок)
    dirty = False
    for ev in siblings:
        if not ev.lead_tier:
            ev.lead_tier = chosen_tier
            dirty = True
    for dev in db.query(Event).filter(Event.entity_type == "Сделка", Event.lead_id == str(entity_id)).all():
        if not dev.lead_tier:
            dev.lead_tier = chosen_tier
            dirty = True

    tier_ev = next((ev for ev in siblings if ev.status == status_ru), None)
    ctx = lead_ctx or {}
    base_ev = siblings[-1] if siblings else None
    cid = str(ctx.get("client_id") or (base_ev.client_id if base_ev else "") or "").strip()
    utm = ctx.get("utm") or ({
        "utm_source": base_ev.utm_source, "utm_medium": base_ev.utm_medium,
        "utm_campaign": base_ev.utm_campaign, "utm_content": base_ev.utm_content, "utm_term": base_ev.utm_term,
    } if base_ev else {"utm_source": "", "utm_medium": "", "utm_campaign": "", "utm_content": "", "utm_term": ""})

    good_goal = os.getenv("METRIKA_GOOD_GOAL_ID") or "crm_lead_good"
    if not tier_ev:
        m_st, m_cls = ("Успешно (Качественный лид)", "success") if sent_good else ("Ожидает перевода «В работе»" if not in_work_hist else "Не отправлен", "wait")
        if in_work_hist and _is_valid_client_id(cid) and not sent_good:
            m_st, m_cls = await asyncio_metrika_upload_async(cid, str(entity_id), good_goal)
            if m_cls == "success":
                m_st = "Успешно (Качественный лид)"
                res_info["metrika_sent"] = True

        db.add(Event(
            time=_bitrix_to_ru(chosen_time),
            entity_type="Лид", entity_id=str(entity_id), lead_id=str(entity_id),
            title=str(ctx.get("title") or (base_ev.title if base_ev else "") or "")[:490],
            source_id=str(ctx.get("source_id") or (base_ev.source_id if base_ev else "") or "")[:90],
            entry_channel=str(ctx.get("entry_channel") or (base_ev.entry_channel if base_ev else "") or "")[:115],
            lead_tier=chosen_tier,
            status=status_ru, status_class=st_cls,
            client_id=cid if cid else "Нет",
            metrika_status=m_st, metrika_class=m_cls,
            yclid=str(ctx.get("yclid") or (base_ev.yclid if base_ev else "") or ""),
            attr_method=str(ctx.get("attr_method") or (base_ev.attr_method if base_ev else "") or "stagehistory"),
            **utm,
        ))
        res_info["restored_event"] = True
        dirty = True
    elif in_work_hist and not sent_good and _is_valid_client_id(cid):
        m_st, m_cls = await asyncio_metrika_upload_async(cid, str(entity_id), good_goal)
        if m_cls == "success":
            m_st = "Успешно (Качественный лид)"
            res_info["metrika_sent"] = True
        work_ev = next((ev for ev in siblings if _is_work_stage(ev.status)), None) or tier_ev
        work_ev.metrika_status = m_st
        work_ev.metrika_class = m_cls
        if m_cls == "success":
            work_ev.status_class = "success"
        dirty = True

    if dirty:
        try:
            db.commit()
        except Exception:
            db.rollback()
    return res_info


async def asyncio_metrika_upload_async(client_id: str, entity_id: str, target_goal: str):
    token = os.getenv("YANDEX_OAUTH_TOKEN")
    counter_id = os.getenv("METRIKA_COUNTER_ID")
    if not counter_id or not token or not target_goal or not _is_valid_client_id(client_id):
        return "Не отправлен", "wait"
    purchase_id = f"lead_{entity_id}_{target_goal}"
    url = f"https://api-metrika.yandex.net/management/v1/counter/{counter_id}/offline_conversions/upload"
    headers = {"Authorization": f"OAuth {token}"}
    csv_content = f"ClientId,Target,DateTime,PurchaseId\n{client_id},{target_goal},{int(time.time())},{purchase_id}"
    files = {"file": ("data.csv", csv_content.encode("utf-8"), "text/csv")}
    async with httpx.AsyncClient(timeout=15) as cl:
        try:
            r = await cl.post(url, headers=headers, files=files)
            if r.status_code != 200:
                return f"Ошибка API ({r.status_code})", "bad"
            data = {}
            try:
                data = r.json()
            except Exception:
                pass
            problems = [str(err.get("message") or err) for err in (data.get("errors") or [])]
            if problems:
                return f"Ошибка Метрики: {'; '.join(problems)[:230]}", "bad"
            return "Успешно (UPLOADED)", "success"
        except Exception:
            return "Ошибка сети", "bad"


def recover_missing_lead_tiers_sync(db, lead_ids: list = None, client=None, send_missed_metrika: bool = True, days_metrika_limit: int = 20, auto_heal: bool = True) -> dict:
    """Синхронно сверяет лиды без lead_tier с Bitrix24 crm.stagehistory.list,
    восстанавливает пропущенные события Целевой (1 ур.) / Торгующий (2 ур.) и досылает цели в Метрику."""
    summary = {
        "checked_leads": 0,
        "missing_found": 0,
        "restored_leads": [],
        "propagated_rows": 0,
        "metrika_resent": [],
        "issues": [],
    }

    all_lead_evs = db.query(Event).filter(Event.entity_type == "Лид").order_by(Event.id.asc()).all()
    by_lid = {}
    for ev in all_lead_evs:
        lid = str(ev.entity_id or "").strip()
        if lid:
            by_lid.setdefault(lid, []).append(ev)

    # Шаг 1: Если на одном из событий лида уже есть lead_tier (или статус Целевой/Торгующий), но у других его нет — пропагируем
    for lid, evs in by_lid.items():
        known_tier = ""
        for ev in evs:
            t = ev.lead_tier or _tier_from_stage(ev.status)
            if t:
                known_tier = t
                break
        if known_tier:
            for ev in evs:
                if not ev.lead_tier:
                    if auto_heal:
                        ev.lead_tier = known_tier
                        summary["propagated_rows"] += 1
            if auto_heal:
                for dev in db.query(Event).filter(Event.entity_type == "Сделка", Event.lead_id == lid).all():
                    if not dev.lead_tier:
                        dev.lead_tier = known_tier
                        summary["propagated_rows"] += 1

    # Шаг 2: Определяем кандидатов для проверки в Bitrix24 crm.stagehistory.list
    if lead_ids is None:
        cutoff_dt = datetime.now() - timedelta(days=90)
        candidates = []
        for lid, evs in sorted(by_lid.items(), key=lambda kv: max(e.id for e in kv[1]), reverse=True):
            has_tier = any(bool(e.lead_tier or _tier_from_stage(e.status)) for e in evs)
            if has_tier:
                continue
            statuses = {(e.status or "").strip() for e in evs}
            if statuses == {"Не обработан"}:
                continue
            latest_dt = max((_parse_dt(e.time) or datetime.min) for e in evs)
            if latest_dt >= cutoff_dt or (lid.isdigit() and int(lid) >= 1800):
                candidates.append(lid)
            if len(candidates) >= 220:
                break
    else:
        candidates = []
        for lid in lead_ids:
            s = str(lid or "").strip()
            evs = by_lid.get(s) or []
            if s and not any(bool(e.lead_tier or _tier_from_stage(e.status)) for e in evs):
                candidates.append(s)

    summary["checked_leads"] = len(candidates)
    if not candidates:
        if auto_heal and summary["propagated_rows"] > 0:
            db.commit()
        return summary

    hist_map = fetch_stage_history_batch_sync(candidates, http_client=client)
    now_dt = datetime.now()

    for lid in candidates:
        items = hist_map.get(str(lid)) or []
        tier_hits = []
        for it in items:
            t = _tier_from_stage(it.get("STATUS_ID") or "")
            if t:
                tier_hits.append((t, it.get("CREATED_TIME") or ""))
        if not tier_hits:
            continue

        chosen_tier, chosen_time = tier_hits[0]
        status_ru, st_cls, _ = _status_meta_for_tier(chosen_tier)
        evs = by_lid.get(str(lid)) or []
        in_work_hist = any(_is_work_stage(it.get("STATUS_ID") or "") for it in items) or any(_is_work_stage(e.status) for e in evs)
        if in_work_hist:
            st_cls = "success"
        summary["missing_found"] += 1
        base = evs[-1] if evs else None
        summary["issues"].append(f"Лид #{lid} ({(base.title if base else '')[:40]}): в Б24 был {chosen_tier}, в БД утерян")

        if not auto_heal:
            continue

        for ev in evs:
            ev.lead_tier = chosen_tier
            if _is_work_stage(ev.status):
                ev.status_class = "success"
            summary["propagated_rows"] += 1
        for dev in db.query(Event).filter(Event.entity_type == "Сделка", Event.lead_id == str(lid)).all():
            if not dev.lead_tier:
                dev.lead_tier = chosen_tier
                summary["propagated_rows"] += 1

        sent_any_tier = _has_sent_good_goal(evs)
        cid = ""
        yclid = ""
        utm = {"utm_source": "", "utm_medium": "", "utm_campaign": "", "utm_content": "", "utm_term": ""}
        for ev in reversed(evs):
            if not _is_valid_client_id(cid) and _is_valid_client_id(ev.client_id):
                cid = str(ev.client_id).strip()
            if not yclid and ev.yclid:
                yclid = ev.yclid
            if not utm["utm_campaign"] and (ev.utm_campaign or ev.utm_source):
                utm = {
                    "utm_source": ev.utm_source or "", "utm_medium": ev.utm_medium or "",
                    "utm_campaign": ev.utm_campaign or "", "utm_content": ev.utm_content or "", "utm_term": ev.utm_term or "",
                }

        ev_dt = _parse_dt(_bitrix_to_ru(chosen_time)) or now_dt
        within_metrika_win = (now_dt - ev_dt).days <= days_metrika_limit
        tier_ev = next((ev for ev in evs if ev.status == status_ru), None)
        good_goal = os.getenv("METRIKA_GOOD_GOAL_ID") or "crm_lead_good"
        trade_goal = os.getenv("METRIKA_TRADE_GOAL_ID") or "crm_lead_trade"
        is_v2_dt = (ev_dt >= QUAL_V2_START_DT)

        if is_v2_dt:
            m_st, m_cls = ("Успешно (Качественный лид)", "success") if sent_any_tier else ("Ожидает перевода «В работе»" if not in_work_hist else "Импорт (StageHistory)", "wait")
            if in_work_hist and send_missed_metrika and not sent_any_tier and _is_valid_client_id(cid) and within_metrika_win and good_goal:
                m_st, m_cls = _send_to_metrika_sync(cid, str(lid), good_goal, "lead", http_client=client)
                if m_cls == "success":
                    m_st = "Успешно (Качественный лид)"
                    summary["metrika_resent"].append(f"#{lid} -> Качественный ({chosen_tier} + В работе)")
        else:
            st_cls = "success" if chosen_tier == "1 ур. Целевой" else "wait"
            leg_goal = good_goal if chosen_tier == "1 ур. Целевой" else trade_goal
            leg_sent = any(e.metrika_class == "success" and (e.status == status_ru or "качественный" in (e.metrika_status or "").lower()) for e in evs)
            m_st, m_cls = ("Успешно (Уровень передан)", "success") if leg_sent else ("Импорт (StageHistory)", "wait")
            if send_missed_metrika and not leg_sent and _is_valid_client_id(cid) and within_metrika_win and leg_goal:
                m_st, m_cls = _send_to_metrika_sync(cid, str(lid), leg_goal, "lead", http_client=client)
                if m_cls == "success":
                    summary["metrika_resent"].append(f"#{lid} -> {chosen_tier}")

        if not tier_ev:
            db.add(Event(
                time=_bitrix_to_ru(chosen_time),
                entity_type="Лид", entity_id=str(lid), lead_id=str(lid),
                title=(base.title if base else "")[:490],
                source_id=(base.source_id if base else "")[:90],
                entry_channel=(base.entry_channel if base else "")[:115],
                lead_tier=chosen_tier,
                status=status_ru, status_class=st_cls,
                client_id=cid if cid else (base.client_id if base else "Нет"),
                metrika_status=m_st, metrika_class=m_cls,
                yclid=yclid, attr_method=(base.attr_method if base else "stagehistory"),
                **utm,
            ))
        elif m_cls == "success":
            tier_ev.metrika_status = m_st
            tier_ev.metrika_class = m_cls

        summary["restored_leads"].append(str(lid))

    if auto_heal:
        try:
            db.commit()
        except Exception as e:
            db.rollback()
            logger.warning(f"recover_missing_lead_tiers_sync commit err: {e}")

    return summary


def get_latest_self_check(db) -> dict:
    try:
        snap = load_compressed_snapshot(db, "self_check_latest", "global", "latest", as_json=True)
        if isinstance(snap, dict) and snap.get("checks"):
            snap.setdefault("trigger", "manual")
            snap.setdefault("action_items", [])
            snap.setdefault("healed_actions", [])
            h_s = snap.setdefault("healed_summary", {})
            if isinstance(h_s, dict):
                h_s.setdefault("parity_fixed", 0)
            return snap
    except Exception:
        pass
    return {
        "checked_at": "ещё не запускалась",
        "trigger": "manual",
        "overall_score": 0,
        "overall_status": "warn",
        "passed_checks": 0,
        "total_checks": 8,
        "healed_summary": {"tiers_restored": 0, "metrika_resent": 0, "ai_retrained": False, "cache_cleared": 0, "stuck_reset": 0, "parity_fixed": 0},
        "checks": [],
        "action_items": [],
        "healed_actions": [],
        "ai_mismatches": [],
    }


def _run_system_self_check_core(db, auto_heal: bool = True, days_window: int = 90, trigger: str = "manual") -> dict:
    """Единый механизм системной самопроверки и авто-лечения:
    1) Bitrix24 stagehistory <-> БД (утерянные уровни 1/2 ур.)
    2) CRM <-> Яндекс.Метрика (доотправка пропущенных целей)
    3) UTM / YCLID / макросы / слепые зоны
    4) ИИ-Модель <-> Факт CRM (точность, расхождения, самообучение, защита от самоотравления)
    5) Яндекс.Директ <-> Стратегии / Бюджеты / 9 контуров
    6) Свежесть данных, WebhookQueue и сброс устаревшего кэша"""
    t0 = time.time()
    now_dt = datetime.now()
    cutoff_90 = now_dt - timedelta(days=days_window)
    cutoff_30 = now_dt - timedelta(days=30)
    cutoff_20 = now_dt - timedelta(days=20)
    checks = []
    healed = {
        "tiers_restored": 0,
        "events_propagated": 0,
        "metrika_resent": 0,
        "utm_matched": 0,
        "ai_retrained": False,
        "cache_cleared": 0,
        "stuck_reset": 0,
        "parity_fixed": 0,
    }
    healed_actions = []

    with httpx.Client(timeout=20) as http_cl:
        # --- 1. Bitrix24 <-> БД ---
        rec = recover_missing_lead_tiers_sync(
            db, lead_ids=None, client=http_cl, send_missed_metrika=auto_heal, days_metrika_limit=20, auto_heal=auto_heal
        )
        healed["tiers_restored"] = len(rec["restored_leads"])
        healed["events_propagated"] = int(rec["propagated_rows"])
        healed["metrika_resent"] += len(rec["metrika_resent"])

        c1_issues = rec["missing_found"]
        c1_rem = max(c1_issues - len(rec["restored_leads"]), 0)
        if rec["restored_leads"]:
            healed_actions.append(f"Восстановлены стадии/уровни Б24 для {len(rec['restored_leads'])} лидов")
        c1_score = 100 if c1_rem == 0 else max(40, 100 - c1_rem * 12)
        c1_details = list(rec["issues"][:8])
        if rec["restored_leads"]:
            c1_details.insert(0, f"Авто-восстановлены уровни CRM для лидов: #{', #'.join(rec['restored_leads'][:12])}")
        checks.append({
            "id": "crm_stages",
            "title": "1. Битрикс24 ↔ БД (Стадии и уровни)",
            "status": "ok" if c1_rem == 0 else ("crit" if c1_rem > 5 else "warn"),
            "score": c1_score,
            "summary": (
                f"Проверено {rec['checked_leads']} недавних лидов: расхождений нет"
                if c1_issues == 0 else
                f"Найдено {c1_issues} потерянных уровней → восстановлено {len(rec['restored_leads'])} (осталось: {c1_rem}, пропагация: {rec['propagated_rows']})"
            ),
            "issues_count": c1_rem,
            "healed_count": len(rec["restored_leads"]),
            "fix": (
                "" if c1_rem == 0 else
                "Проверьте права вебхука Bitrix24 (crm.stagehistory.list) и нажмите «Авто-проверка»; проблемные лиды проверьте вручную в CRM."
            ),
            "details": c1_details,
        })

        # --- 2. CRM <-> Яндекс.Метрика ---
        all_evs = db.query(Event).order_by(Event.id.asc()).all()
        by_lid_evs = {}
        for ev in all_evs:
            if ev.entity_type == "Лид":
                by_lid_evs.setdefault(str(ev.entity_id), []).append(ev)

        missed_metrika_targets = []
        bad_metrika_evs = []
        for lid, evs in by_lid_evs.items():
            latest_dt = max((_parse_dt(e.time) or datetime.min) for e in evs)
            if latest_dt < cutoff_30:
                continue
            is_qual, tier = is_lead_qualified_events(evs)
            cid = ""
            for e in evs:
                if not _is_valid_client_id(cid) and _is_valid_client_id(e.client_id):
                    cid = str(e.client_id).strip()
            # До 07.12.2026 не доотправляем задним числом crm_lead_good для 2 ур. без этапа «В работе»
            if latest_dt < QUAL_V2_START_DT and tier == "2 ур. Торгующий" and not any(_is_work_stage(e.status) for e in evs):
                continue
            has_good_success = _has_sent_good_goal(evs)
            if is_qual and cid and not has_good_success:
                missed_metrika_targets.append((lid, tier, cid, latest_dt, evs))
            for e in evs:
                if e.metrika_class == "bad" and latest_dt >= cutoff_20:
                    bad_metrika_evs.append((lid, e))

        healed_m2 = 0
        m2_details = []
        good_goal_id = os.getenv("METRIKA_GOOD_GOAL_ID") or "crm_lead_good"
        for lid, tier, cid, ldt, evs in missed_metrika_targets[:25]:
            if auto_heal and ldt >= cutoff_20 and good_goal_id:
                m_st, m_cls = _send_to_metrika_sync(cid, lid, good_goal_id, "lead", http_client=http_cl)
                target_ev = next((x for x in evs if _is_work_stage(x.status)), None) or evs[-1]
                if target_ev:
                    target_ev.metrika_status = "Успешно (Качественный лид)" if m_cls == "success" else m_st
                    target_ev.metrika_class = m_cls
                    if m_cls == "success":
                        target_ev.status_class = "success"
                if m_cls == "success":
                    healed_m2 += 1
                    healed["metrika_resent"] += 1
                    m2_details.append(f"Доотправлена цель «Качественный лид» ({tier} + В работе) для лида #{lid}")
                else:
                    m2_details.append(f"Лид #{lid} ({tier} + В работе): {m_st}")
            else:
                m2_details.append(f"Лид #{lid} ({tier} + В работе): не зафиксирован success цели Качественный лид")

        if auto_heal and healed_m2 > 0:
            try:
                db.commit()
            except Exception:
                db.rollback()

        if healed_m2 > 0:
            healed_actions.append(f"Доотправлена цель «Качественный лид» в Яндекс.Метрику для {healed_m2} лидов")
        rem_m2 = max(len(missed_metrika_targets) - healed_m2, 0) + len(bad_metrika_evs)
        c2_score = max(45, 100 - rem_m2 * 6)
        c2_status = "ok" if rem_m2 == 0 else ("warn" if rem_m2 <= 4 else "crit")
        checks.append({
            "id": "metrika_sync",
            "title": "2. CRM ↔ Яндекс.Метрика (Цели)",
            "status": c2_status,
            "score": c2_score,
            "summary": f"Без цели Качественный (1/2 ур.+В работе): {len(missed_metrika_targets)} (доотправлено {healed_m2}) • Ошибок API Метрики (<20д): {len(bad_metrika_evs)}",
            "issues_count": rem_m2,
            "healed_count": healed_m2,
            "fix": (
                "" if rem_m2 == 0 else
                "Проверьте YANDEX_OAUTH_TOKEN и METRIKA_COUNTER_ID в .env, а также наличие валидного ClientID (8-24 цифры) у качественных лидов в CRM."
            ),
            "details": m2_details[:8],
        })

    # --- 3. UTM, YCLID и макросы ---
    recent_leads = 0
    blind_leads = 0
    broken_macro_lids = []
    unmatched_camps = set()
    dc_rows = db.query(DirectCampaign).all()
    known_camp_ids = {str(c.campaign_id) for c in dc_rows}
    known_camp_names = {(c.name or "").strip().lower() for c in dc_rows if c.name}

    for lid, evs in by_lid_evs.items():
        latest_dt = max((_parse_dt(e.time) or datetime.min) for e in evs)
        if latest_dt < cutoff_30:
            continue
        recent_leads += 1
        utm_c = next((e.utm_campaign for e in reversed(evs) if e.utm_campaign), "")
        utm_s = next((e.utm_source for e in reversed(evs) if e.utm_source), "")
        utm_t = next((e.utm_term for e in reversed(evs) if e.utm_term), "")
        utm_ct = next((e.utm_content for e in reversed(evs) if e.utm_content), "")
        if not utm_c and not utm_s:
            blind_leads += 1
        for val in (utm_c, utm_t, utm_ct):
            if val and ("{" in val or "%7b" in val.lower()):
                broken_macro_lids.append(f"#{lid}")
                break
        uc_low = str(utm_c or "").strip().lower()
        if uc_low and uc_low not in known_camp_names and str(utm_c).strip() not in known_camp_ids and uc_low not in CAMPAIGN_ALIAS_MAP:
            if ("seo" not in uc_low and "organic" not in uc_low and not re.search(r"(?:^|[_|-])\d{7,12}(?:$|[_|-])", utm_c)):
                unmatched_camps.add(utm_c[:40])

    blind_pct = round(blind_leads / recent_leads * 100, 1) if recent_leads else 0.0
    c3_issues = len(broken_macro_lids) + (1 if blind_pct > 85 else 0)
    c3_score = max(50, 100 - len(broken_macro_lids) * 8 - (15 if blind_pct > 85 else 0))
    c3_details = []
    if broken_macro_lids:
        c3_details.append(f"Нераскрытые макросы {{...}} в UTM лидов: {', '.join(broken_macro_lids[:8])}")
    if unmatched_camps:
        c3_details.append(f"UTM-кампании без прямого совпадения: {', '.join(list(unmatched_camps)[:5])}")
    c3_fix = ""
    if broken_macro_lids:
        c3_fix = "Исправьте нераскрытые макросы {...} в ссылках объявлений и быстрых ссылок Яндекс.Директа (вкладка «Директ» → «Исправить UTM»)."
    elif blind_pct > 85:
        c3_fix = "Высокая доля лидов без UTM (>85%): проверьте перехватчик тачей ma_touches на example-clinic.ru и передачу ClientID/UTM в формы Bitrix24 и Mango."
    checks.append({
        "id": "utm_attribution",
        "title": "3. Атрибуция UTM и макросы",
        "status": "ok" if c3_issues == 0 else ("crit" if len(broken_macro_lids) >= 5 else "warn"),
        "score": c3_score,
        "summary": f"Лидов за 30д: {recent_leads} • Без UTM-меток: {blind_leads} ({blind_pct}%) • Битых макросов: {len(broken_macro_lids)}",
        "issues_count": c3_issues,
        "healed_count": 0,
        "fix": c3_fix,
        "details": c3_details,
    })

    # --- 4. ИИ-Модель <-> Факт CRM ---
    bundle = get_ml_bundle(db)
    pipe = (bundle or {}).get("clf_pipeline")
    acc_before = float((bundle or {}).get("clf_accuracy") or 0.0)
    ai_mismatches = []
    pos_total = pos_ok = neg_total = neg_ok = 0

    lpipe = (bundle or {}).get("lead_pipeline")
    if lpipe or pipe:
        eval_items = []
        for lid, evs in by_lid_evs.items():
            latest_dt = max((_parse_dt(e.time) or datetime.min) for e in evs)
            if latest_dt < cutoff_90:
                continue
            tier = ""
            st_list = []
            lead_texts = []
            utm_c = ""
            title = ""
            ch = ""
            has_utm = False
            yclid = ""
            cid_m = ""
            dt0 = None
            has_lead_row = False
            for e in evs:
                if e.lead_tier and not tier:
                    tier = e.lead_tier
                if e.status:
                    st_list.append(e.status)
                if e.entity_type == "Лид":
                    has_lead_row = True
                    if not title and e.title:
                        title = e.title
                    lead_texts.append(" ".join(x for x in (e.title, e.utm_term, e.utm_campaign, e.entry_channel, e.utm_source, e.utm_medium) if x))
                if not ch and e.entry_channel:
                    ch = e.entry_channel
                if not utm_c and e.utm_campaign:
                    utm_c = e.utm_campaign
                if e.utm_campaign or e.utm_term:
                    has_utm = True
                if not yclid and e.yclid:
                    yclid = e.yclid
                if not cid_m and e.client_id:
                    cid_m = e.client_id
                if not dt0:
                    dt0 = _parse_dt(e.time)
            if not has_lead_row:
                continue
            deal_won = db.query(Event).filter(Event.entity_type == "Сделка", Event.lead_id == lid, Event.amount > 0).first()
            st_join = " ".join(st_list).lower()
            is_qual_ev, _ = is_lead_qualified_events(evs, has_deal=(deal_won is not None))
            is_pos = bool(is_qual_ev or deal_won is not None)
            is_neg = (not is_pos) and ("некачеств" in st_join or "брак" in st_join or "провалена" in st_join or "отказ" in st_join)
            if not (is_pos or is_neg):
                continue
            raw_t = " ".join(lead_texts).strip()
            if len(_clean_text(raw_t)) < 3:
                continue
            eval_items.append((lid, 1 if is_pos else 0, {
                "lid": lid, "text": raw_t, "channel": ch, "has_utm": has_utm,
                "yclid": yclid, "client_id": cid_m, "dt": dt0,
            }, title or "-", tier or (st_list[-1] if st_list else "-"), utm_c or "-"))

        if eval_items:
            preds = predict_lead_records_with_ai(db, bundle, [x[2] for x in eval_items])
            for (lid, y_true, _, title, crm_fact, camp_n), pr in zip(eval_items, preds):
                rpct = int(round(pr["prob"] * 100))
                th_pct = int(round(pr["threshold"] * 100))
                if y_true == 1:
                    pos_total += 1
                    if pr["pred"] == 1:
                        pos_ok += 1
                    elif rpct < max(25, th_pct - 6):
                        ai_mismatches.append({"lead_id": lid, "title": title[:48], "crm_fact": crm_fact, "ai_raw": rpct, "kind": "under", "campaign": camp_n[:35]})
                else:
                    neg_total += 1
                    if pr["pred"] == 0:
                        neg_ok += 1
                    elif rpct >= min(80, th_pct + 18):
                        ai_mismatches.append({"lead_id": lid, "title": title[:48], "crm_fact": crm_fact, "ai_raw": rpct, "kind": "over", "campaign": camp_n[:35]})

    ai_mismatches.sort(key=lambda x: abs(x["ai_raw"] - (85 if x["kind"] == "under" else 15)), reverse=True)
    recall_pos = round(pos_ok / pos_total * 100, 1) if pos_total else 100.0
    spec_neg = round(neg_ok / neg_total * 100, 1) if neg_total else 100.0
    live_bal_acc = round((recall_pos + spec_neg) / 2, 1)

    trained_old = True
    try:
        tr_at = (bundle or {}).get("trained_at") or ""
        tr_dt = _parse_dt(tr_at) if tr_at else None
        if tr_dt and (now_dt - tr_dt).total_seconds() < 6 * 3600:
            trained_old = False
    except Exception:
        trained_old = True

    need_retrain = auto_heal and (
        not pipe
        or healed["tiers_restored"] > 0
        or healed["events_propagated"] > 0
        or trained_old
        or live_bal_acc < 78.0
        or len(ai_mismatches) >= 3
    )
    _sc_age_h = 99.0
    if bundle and bundle.get("trained_at"):
        _dt_tr = _parse_dt(bundle.get("trained_at"))
        if _dt_tr:
            _sc_age_h = (datetime.now() - _dt_tr).total_seconds() / 3600.0
    if need_retrain and (not bundle or not bundle.get("lead_pipeline") or _sc_age_h >= 2.0):
        try:
            train_local_ai(db)
            healed["ai_retrained"] = True
            bundle = get_ml_bundle(db)
        except Exception as re_ex:
            logger.warning(f"Self-check AI retrain err: {re_ex}")

    ml_st = get_ml_public_status(bundle)
    # Проверка самоотравления стоп-словами (кампании не должны блокировать собственные целевые слова)
    outcomes = load_compressed_snapshot(db, "ai_learning_outcomes", "global", "latest", as_json=True) or {}
    camp_tokens = set()
    for c in dc_rows:
        for w in re.findall(r"[a-zа-яё0-9]+", (c.name or "").lower()):
            if len(w) >= 3:
                camp_tokens.add(w)

    c4_score = int(max(45, min(100, round(ml_st.get("clf_accuracy") or live_bal_acc))))
    c4_details = [
        f"Recall по целевым (1/2 ур., Сделка): {pos_ok}/{pos_total} ({recall_pos}%) • Точность по браку: {neg_ok}/{neg_total} ({spec_neg}%)",
        f"Память исходов ДО/ПОСЛЕ: {len(outcomes) if isinstance(outcomes, dict) else 0} записей • CV точность модели: {ml_st.get('clf_accuracy', 0)}%",
    ]
    for mm in ai_mismatches[:5]:
        c4_details.append(f"Расхождение #{mm['lead_id']} «{mm['title']}»: NLP {mm['ai_raw']}% vs CRM «{mm['crm_fact']}»")

    if healed["ai_retrained"]:
        healed_actions.append("Локальная ИИ-модель переобучена на актуальных сделках и лидах CRM")
    c4_ok = bool(live_bal_acc >= 72 and ml_st.get("ready"))
    checks.append({
        "id": "ai_calibration",
        "title": "4. ИИ-Модель ↔ Факт CRM (Самообучение)",
        "status": "ok" if c4_ok else "warn",
        "score": c4_score,
        "summary": (
            f"Живая точность ИИ: {live_bal_acc}% (CV: {ml_st.get('clf_accuracy', 0)}%) • "
            f"Расхождений: {len(ai_mismatches)}" + (" • ИИ переобучен ✓" if healed["ai_retrained"] else "")
        ),
        "issues_count": 0 if c4_ok else max(1, len(ai_mismatches)),
        "healed_count": 1 if healed["ai_retrained"] else 0,
        "fix": (
            "" if c4_ok else
            "Нажмите «Дообучить ИИ» (или «Запустить AI-мозг») и проверьте разметку статусов качества/брака в CRM за последние 30 дней."
        ),
        "details": c4_details,
    })

    # --- 5. Яндекс.Директ: Стратегии и Бюджеты ---
    active_dcs = [c for c in dc_rows if (c.state or "").upper() == "ON"]
    aud_risks = []
    controls_cov = []
    latest_audit_dk = {}
    for srow in db.query(CompressedSnapshot.entity_id, CompressedSnapshot.date_key).filter(CompressedSnapshot.kind == "camp_audit_full").order_by(CompressedSnapshot.updated_at.desc()).all():
        ek = str(srow[0] or "")
        if ek and ek not in latest_audit_dk:
            latest_audit_dk[ek] = str(srow[1] or "")

    audited_cnt = 0
    for c in active_dcs:
        cid_s = str(c.campaign_id)
        dk = latest_audit_dk.get(cid_s)
        aud = load_compressed_snapshot(db, "camp_audit_full", cid_s, dk, as_json=True) if dk else None
        if not isinstance(aud, dict):
            continue
        audited_cnt += 1
        act_ctrl = aud.get("active_controls") or {}
        if act_ctrl.get("total"):
            cov_v = act_ctrl.get("score_pct")
            if cov_v is None:
                cov_v = act_ctrl.get("pct")
            if cov_v is None and act_ctrl.get("done") is not None:
                cov_v = round(float(act_ctrl.get("done") or 0) / max(float(act_ctrl["total"]), 1.0) * 100.0, 1)
            controls_cov.append(float(cov_v or 0))
        st_inf = aud.get("strategy_info") or {}
        if st_inf.get("cpa_gt_budget") or st_inf.get("budget_risk"):
            aud_risks.append(f"#{c.campaign_id} ({c.name[:28]}): CPA {st_inf.get('avg_cpa')}₽ > бюджета {st_inf.get('weekly_budget')}₽")
    avg_ctrl = round(sum(controls_cov) / len(controls_cov), 1) if controls_cov else 0.0
    c5_score = 100 if not aud_risks else max(55, 100 - len(aud_risks) * 15)
    checks.append({
        "id": "direct_audit",
        "title": "5. Яндекс.Директ (Стратегии и 9 контуров)",
        "status": "ok" if not aud_risks else "warn",
        "score": c5_score,
        "summary": f"Активных кампаний: {len(active_dcs)} (с аудитом: {audited_cnt}) • Охват 9 контуров: {avg_ctrl}% • Конфликтов CPA/Бюджет: {len(aud_risks)}",
        "issues_count": len(aud_risks),
        "healed_count": 0,
        "fix": (
            "" if not aud_risks else
            "Откройте проблемные кампании во вкладке «Директ» и снизьте целевой CPA либо увеличьте недельный бюджет (CPA должен быть ≤ недельного бюджета)."
        ),
        "details": aud_risks[:6],
    })

    # --- 6. Свежесть данных, WebhookQueue и Кэш ---
    stuck_jobs = db.query(WebhookQueue).filter(
        WebhookQueue.status == "processing",
        WebhookQueue.created_at < datetime.utcnow() - timedelta(minutes=10),
    ).all()
    if auto_heal and stuck_jobs:
        for sj in stuck_jobs:
            sj.status = "pending"
            healed["stuck_reset"] += 1
        db.commit()

    if auto_heal and (healed["tiers_restored"] > 0 or healed["events_propagated"] > 0 or healed["ai_retrained"]):
        try:
            del_cnt = db.query(CompressedSnapshot).filter(CompressedSnapshot.kind == "camp_audit_full").delete(synchronize_session=False)
            healed["cache_cleared"] = int(del_cnt or 0)
            db.commit()
        except Exception:
            db.rollback()

    latest_ev_str = "-"
    best_ev_dt = datetime.min
    for ev in db.query(Event.time).order_by(Event.id.desc()).limit(600).all():
        dt = _parse_dt(ev[0])
        if dt and dt > best_ev_dt:
            best_ev_dt = dt
            latest_ev_str = str(ev[0])
    last_stat_row = db.query(DirectStat).order_by(DirectStat.date.desc()).first()
    if healed["stuck_reset"] > 0:
        healed_actions.append(f"Сброшено зависших задач WebhookQueue: {healed['stuck_reset']}")
    if healed["cache_cleared"] > 0:
        healed_actions.append(f"Сброшено {healed['cache_cleared']} устаревших кэшей кампаний")
    failed_q = db.query(WebhookQueue).filter(WebhookQueue.status == "failed").count()
    rem_stuck = max(len(stuck_jobs) - healed["stuck_reset"], 0)
    c6_issues = rem_stuck + (1 if failed_q > 20 else 0)
    c6_score = max(65, 100 - c6_issues * 12)
    c6_details = ([f"Сброшено {healed['cache_cleared']} кэшей кампаний после восстановления CRM/ИИ"] if healed["cache_cleared"] else [])
    if failed_q > 20:
        c6_details.append(f"Накопилось задач со статусом failed в WebhookQueue: {failed_q}")
    checks.append({
        "id": "system_health",
        "title": "6. БД, Webhook-очередь и Кэш",
        "status": "ok" if c6_issues == 0 else "warn",
        "score": c6_score,
        "summary": (
            f"Последний лид/событие: {latest_ev_str} • Стат. Директа до: {last_stat_row.date if last_stat_row else '-'} • "
            f"Зависших задач: {len(stuck_jobs)} (сброшено {healed['stuck_reset']})"
        ),
        "issues_count": c6_issues,
        "healed_count": healed["stuck_reset"] + healed["cache_cleared"],
        "fix": (
            "" if c6_issues == 0 else
            "Проверьте ошибки WebhookQueue (status='failed') в БД и логи контейнера `docker compose logs web --tail 100`."
        ),
        "details": c6_details,
    })

    # --- 7. Сверка полноты базы MySQL <-> Bitrix24 (лиды и сделки) ---
    try:
        _wh_par = _env_bitrix_webhook()
        if _wh_par:
            def _fetch_ids_b24(_cl, _method):
                _ids = set()
                _st = 0
                while True:
                    _r = _cl.post(f"{_wh_par}/{_method}.json", json={"select": ["ID", "TITLE"], "order": {"ID": "ASC"}, "start": _st})
                    if _r.status_code != 200:
                        return None
                    _j = _r.json() or {}
                    _res = _j.get("result") or []
                    for _it in _res:
                        _eid = str(_it.get("ID") or "").strip()
                        _ttl = str(_it.get("TITLE") or "").strip()
                        if _eid and not _is_test_crm_title(_ttl):
                            _ids.add(_eid)
                    if "next" in _j and _res:
                        _st = _j["next"]
                    else:
                        break
                return _ids

            with httpx.Client(timeout=20.0) as _pcl:
                _b24_lids = _fetch_ids_b24(_pcl, "crm.lead.list")
                _b24_dids = _fetch_ids_b24(_pcl, "crm.deal.list")
                if _b24_lids is not None and _b24_dids is not None:
                    _db_lids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Лид").distinct().all() if r[0]}
                    _db_dids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Сделка").distinct().all() if r[0]}
                    _miss_l = sorted(_b24_lids - _db_lids)
                    _miss_d = sorted(_b24_dids - _db_dids)
                    _extra_l = sorted(_db_lids - _b24_lids) if len(_b24_lids) >= 50 else []
                    _extra_d = sorted(_db_dids - _b24_dids) if len(_b24_dids) >= 20 else []
                    _parity_healed = 0
                    _extra_cleaned = 0
                    if (_miss_l or _miss_d) and auto_heal:
                        try:
                            from app.main import sync_bitrix_history_sync
                            _sr = sync_bitrix_history_sync("all") or {}
                            _parity_healed = int(_sr.get("leads_added") or 0) + int(_sr.get("deals_added") or 0)
                            if _parity_healed > 0:
                                healed["parity_fixed"] += _parity_healed
                                healed_actions.append(f"Догружены недостающие карточки из Bitrix24: {_parity_healed} шт.")
                            db.expire_all()
                            _db_lids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Лид").distinct().all() if r[0]}
                            _db_dids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Сделка").distinct().all() if r[0]}
                            _miss_l = sorted(_b24_lids - _db_lids)
                            _miss_d = sorted(_b24_dids - _db_dids)
                            _extra_l = sorted(_db_lids - _b24_lids) if len(_b24_lids) >= 50 else []
                            _extra_d = sorted(_db_dids - _b24_dids) if len(_b24_dids) >= 20 else []
                        except Exception as _phe:
                            logger.warning(f"crm_parity auto_heal sync err: {_phe}")
                    if (_extra_l or _extra_d) and auto_heal and (len(_extra_l) + len(_extra_d)) <= 40:
                        try:
                            for _et, _gm, _eids in [("Лид", "crm.lead.get", _extra_l), ("Сделка", "crm.deal.get", _extra_d)]:
                                for _eid in _eids:
                                    _rg = _pcl.post(f"{_wh_par}/{_gm}.json", json={"id": _eid})
                                    _rm = False
                                    if _rg.status_code == 400:
                                        _rm = True
                                    elif _rg.status_code == 200:
                                        _jg = _rg.json() or {}
                                        if _jg.get("error"):
                                            _rm = True
                                        elif isinstance(_jg.get("result"), dict) and _is_test_crm_title(str(_jg["result"].get("TITLE") or "")):
                                            _rm = True
                                    if _rm:
                                        db.query(Event).filter(Event.entity_type == _et, Event.entity_id == str(_eid)).delete(synchronize_session=False)
                                        _extra_cleaned += 1
                            if _extra_cleaned > 0:
                                db.commit()
                                healed["parity_fixed"] += _extra_cleaned
                                healed_actions.append(f"Удалены из БД удалённые/тестовые карточки Bitrix24: {_extra_cleaned} шт.")
                                _db_lids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Лид").distinct().all() if r[0]}
                                _db_dids = {str(r[0]) for r in db.query(Event.entity_id).filter(Event.entity_type == "Сделка").distinct().all() if r[0]}
                                _extra_l = sorted(_db_lids - _b24_lids) if len(_b24_lids) >= 50 else []
                                _extra_d = sorted(_db_dids - _b24_dids) if len(_b24_dids) >= 20 else []
                        except Exception as _ehx:
                            db.rollback()
                            logger.warning(f"crm_parity extra cleanup err: {_ehx}")
                    _miss_cnt = len(_miss_l) + len(_miss_d) + len(_extra_l) + len(_extra_d)
                    _cp_score = 100 if _miss_cnt == 0 else max(35, 100 - min(_miss_cnt, 65))
                    _cp_det = []
                    if _miss_l:
                        _cp_det.append(f"Нет в БД лидов: {_miss_l[:8]}")
                    if _miss_d:
                        _cp_det.append(f"Нет в БД сделок: {_miss_d[:8]}")
                    if _extra_l:
                        _cp_det.append(f"Лишние в БД лиды (нет в Б24): {_extra_l[:8]}")
                    if _extra_d:
                        _cp_det.append(f"Лишние в БД сделки (нет в Б24): {_extra_d[:8]}")
                    checks.append({
                        "id": "crm_parity",
                        "title": "7. Паритет Битрикс24 <-> БД (лиды и сделки)",
                        "status": "ok" if _miss_cnt == 0 else ("crit" if _miss_cnt > 10 else "warn"),
                        "score": _cp_score,
                        "summary": (
                            f"Лиды Б24={len(_b24_lids)}/БД={len(_db_lids)} (нет: {len(_miss_l)}, лишн: {len(_extra_l)}) • "
                            f"Сделки Б24={len(_b24_dids)}/БД={len(_db_dids)} (нет: {len(_miss_d)}, лишн: {len(_extra_d)})"
                            + (f" • исправлено: {_parity_healed + _extra_cleaned}" if (_parity_healed + _extra_cleaned) else "")
                        ),
                        "issues_count": _miss_cnt,
                        "healed_count": _parity_healed + _extra_cleaned,
                        "fix": (
                            "" if _miss_cnt == 0 else
                            "Нажмите «Обновить Директ и CRM» за всё время (/?days=all) и проверьте права вебхука BITRIX24_INCOMING_WEBHOOK (crm.lead.list, crm.deal.list)."
                        ),
                        "details": _cp_det,
                    })
                else:
                    checks.append({
                        "id": "crm_parity",
                        "title": "7. Паритет Битрикс24 <-> БД (лиды и сделки)",
                        "status": "crit",
                        "score": 35,
                        "summary": "Нет ответа от API Битрикс24 при сверке паритета лидов и сделок",
                        "issues_count": 1,
                        "healed_count": 0,
                        "fix": "Проверьте доступность портала Битрикс24 и права вебхука BITRIX24_INCOMING_WEBHOOK.",
                        "details": [],
                    })
        else:
            checks.append({
                "id": "crm_parity",
                "title": "7. Паритет Битрикс24 <-> БД (лиды и сделки)",
                "status": "warn",
                "score": 60,
                "summary": "Не задан BITRIX24_INCOMING_WEBHOOK — сверка паритета невозможна",
                "issues_count": 1,
                "healed_count": 0,
                "fix": "Добавьте BITRIX24_INCOMING_WEBHOOK в .env и перезапустите контейнер web.",
                "details": [],
            })
    except Exception as _cp_ex:
        logger.warning(f"crm_parity check err: {_cp_ex}")
        checks.append({
            "id": "crm_parity",
            "title": "7. Паритет Битрикс24 <-> БД (лиды и сделки)",
            "status": "crit",
            "score": 40,
            "summary": f"Ошибка сверки с Битрикс24: {str(_cp_ex)[:120]}",
            "issues_count": 1,
            "healed_count": 0,
            "fix": "Проверьте соединение с Bitrix24 и логи контейнера web.",
            "details": [str(_cp_ex)[:160]],
        })

    def _finalize_sc_result(_checks):
        _passed = sum(1 for c in _checks if c.get("status") == "ok")
        _score = round(sum(c.get("score", 100) for c in _checks) / len(_checks)) if _checks else 100
        _actions = []
        for c in _checks:
            if c.get("status") != "ok" or (int(c.get("issues_count") or 0) > 0 and c.get("fix")):
                _actions.append({
                    "id": c.get("id", ""),
                    "title": c.get("title", ""),
                    "severity": "crit" if c.get("status") == "crit" else "warn",
                    "summary": c.get("summary", ""),
                    "fix": c.get("fix") or "Запустите «Обновить Директ и CRM» и перепроверьте раздел диагностики.",
                })
        _has_crit = any(c.get("status") == "crit" for c in _checks) or _score < 65
        _has_warn = bool(_actions) or any(c.get("status") == "warn" for c in _checks) or _score < 88
        _status = "crit" if _has_crit else ("warn" if _has_warn else "ok")
        return _passed, _score, _status, _actions

    passed, overall_score, overall_status, action_items = _finalize_sc_result(checks)

    result = {
        "checked_at": now_dt.strftime("%d.%m.%Y %H:%M:%S"),
        "trigger": trigger,
        "duration_sec": round(time.time() - t0, 2),
        "overall_score": overall_score,
        "overall_status": overall_status,
        "passed_checks": passed,
        "total_checks": len(checks),
        "healed_summary": healed,
        "healed_actions": healed_actions,
        "action_items": action_items,
        "checks": checks,
        "ai_mismatches": ai_mismatches[:12],
    }
    return result


def run_system_self_check(db, auto_heal: bool = True, days_window: int = 90, trigger: str = "manual") -> dict:
    res = _run_system_self_check_core(db, auto_heal=auto_heal, days_window=days_window, trigger=trigger)
    try:
        from app.ai_ops_bus import run_ai_system_diagnostics, log_ai_operation
        diag = run_ai_system_diagnostics(db, include_live_direct=False)
        if isinstance(res, dict) and isinstance(res.get("checks"), list):
            all_findings = diag.get("findings") or []
            real_findings = [f for f in all_findings if f.get("id") not in ("ui_missing_tips", "ui_help_gaps")]
            f_cnt = len(real_findings)
            res["checks"].append({
                "id": "ai_portfolio_utm",
                "title": "8. Архитектура 6 кампаний (35 000 ₽) и эталонные UTM",
                "status": "ok" if f_cnt == 0 else "warn",
                "score": 100 if f_cnt == 0 else diag.get("health_score", 80),
                "summary": f"Активно кампаний: {diag.get('active_campaigns')}, бюджет: {diag.get('active_weekly_budget_sum')} / 35 000 ₽/нед, замечаний ИИ: {f_cnt}",
                "issues_count": f_cnt,
                "healed_count": 0,
                "fix": (
                    "" if f_cnt == 0 else
                    "; ".join((f.get("detail") or f.get("action_label") or f.get("title") or "") for f in real_findings[:3])
                ),
                "details": [f"{f.get('title')}: {f.get('detail')}" for f in real_findings[:5]],
            })
            chks = res["checks"]
            passed = sum(1 for c in chks if c.get("status") == "ok")
            overall_score = round(sum(c.get("score", 100) for c in chks) / len(chks)) if chks else 100
            action_items = []
            for c in chks:
                if c.get("status") != "ok" or (int(c.get("issues_count") or 0) > 0 and c.get("fix")):
                    action_items.append({
                        "id": c.get("id", ""),
                        "title": c.get("title", ""),
                        "severity": "crit" if c.get("status") == "crit" else "warn",
                        "summary": c.get("summary", ""),
                        "fix": c.get("fix") or "Запустите «Обновить Директ и CRM» и перепроверьте раздел диагностики.",
                    })
            has_crit = any(c.get("status") == "crit" for c in chks) or overall_score < 65
            has_warn = bool(action_items) or any(c.get("status") == "warn" for c in chks) or overall_score < 88
            res["passed_checks"] = passed
            res["total_checks"] = len(chks)
            res["overall_score"] = overall_score
            res["overall_status"] = "crit" if has_crit else ("warn" if has_warn else "ok")
            res["action_items"] = action_items
        try:
            save_compressed_snapshot(db, "self_check_latest", "global", "latest", res)
            if trigger == "hourly":
                save_compressed_snapshot(db, "hourly_self_check_latest", "global", "latest", res)
        except Exception as se:
            logger.warning(f"save self_check_latest err: {se}")
        log_ai_operation(
            db,
            source="system" if trigger in ("hourly", "auto_sync") else "ui",
            category="diagnostic",
            action=f"system_self_check.{trigger}",
            status="ok" if not (res.get("action_items") or []) else "warn",
            summary=(
                f"Самопроверка ({trigger}): {res.get('overall_score')}/100, "
                f"исправлено={len(res.get('healed_actions') or [])}, замечаний={len(res.get('action_items') or [])}"
            ),
            auto_fixed=", ".join((res.get("healed_actions") or [])[:4]) or None,
        )
    except Exception:
        try:
            save_compressed_snapshot(db, "self_check_latest", "global", "latest", res)
        except Exception:
            pass
    return res
