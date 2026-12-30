import os
import re
import io
import time
import json
import hashlib
import logging
from datetime import datetime, timedelta
from typing import Optional
import httpx

from app.database import (
    Event, MangoCall, SiteTouch,
    save_compressed_snapshot, load_compressed_snapshot,
)

logger = logging.getLogger(__name__)

# Маппинг статусов Bitrix24 -> реальные ID статусов CDP счётчика #103802181
B24_LEAD_TO_CDP = {
    "NEW": "new",
    "IN_PROCESS": "in_process",
    "PROCESSED": "processed",
    "UC_TARGET": "uc_target",
    "UC_TRADER": "uc_trader",
    "CONVERTED": "converted",
    "JUNK": "junk",
}

B24_DEAL_TO_CDP = {
    "NEW": "new",
    "C11:NEW": "c11new",
    "PREPARATION": "preparation",
    "C11:PREPARATION": "c11preparation",
    "PREPAYMENT_INVOIC": "prepayment_invoice",
    "PREPAYMENT_INVOICE": "prepayment_invoice",
    "EXECUTING": "executing",
    "FINAL_INVOICE": "final_invoice",
    "C9:FINAL_INVOICE": "c9final_invoice",
    "WON": "won",
    "C9:WON": "c9won",
    "LOSE": "lose",
    "APOLOGY": "lose",
}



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

def _b24_webhook() -> str:
    return (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").strip().rstrip("/") + "/"


def _yandex_token() -> str:
    return (os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()


def _counter_id() -> str:
    return (os.getenv("METRIKA_COUNTER_ID") or "").strip()


def b24_status_to_cdp(status_id: str, is_deal: bool = False) -> str:
    raw = str(status_id or "").strip().upper()
    short = raw.split(":")[-1]
    if is_deal:
        if raw in B24_DEAL_TO_CDP:
            return B24_DEAL_TO_CDP[raw]
        return B24_DEAL_TO_CDP.get(short, "in_process")
    return B24_LEAD_TO_CDP.get(short, "in_process")


def _extract_ts_from_idx(meta) -> int:
    if isinstance(meta, dict):
        return int(meta.get("ts") or 0)
    if isinstance(meta, (list, tuple)) and meta:
        vals = []
        for it in meta:
            if isinstance(it, dict):
                vals.append(int(it.get("ts") or 0))
            elif isinstance(it, (int, float)):
                vals.append(int(it))
        return max(vals) if vals else 0
    if isinstance(meta, (int, float)):
        return int(meta)
    return 0


def _extract_all_ts_from_idx(meta) -> list:
    if isinstance(meta, dict):
        return [int(meta.get("ts") or 0)]
    if isinstance(meta, (list, tuple)):
        out = []
        for it in meta:
            if isinstance(it, dict):
                out.append(int(it.get("ts") or 0))
            elif isinstance(it, (int, float)):
                out.append(int(it))
        return out
    if isinstance(meta, (int, float)):
        return [int(meta)]
    return []


def norm_phone_ru(raw: str) -> str:
    d = re.sub(r"\D+", "", str(raw or ""))
    if not d:
        return ""
    if len(d) == 10:
        d = "7" + d
    elif len(d) == 11 and d.startswith("8"):
        d = "7" + d[1:]
    if len(d) < 10 or len(d) > 15:
        return ""
    return d


def extract_b24_phones(raw_field) -> list:
    out = []
    if isinstance(raw_field, list):
        for item in raw_field:
            v = item.get("VALUE") if isinstance(item, dict) else str(item or "")
            p = norm_phone_ru(v)
            if p and p not in out:
                out.append(p)
    elif isinstance(raw_field, str) and raw_field.strip():
        p = norm_phone_ru(raw_field)
        if p:
            out.append(p)
    return out


def extract_b24_emails(raw_field) -> list:
    out = []
    if isinstance(raw_field, list):
        for item in raw_field:
            v = (item.get("VALUE") if isinstance(item, dict) else str(item or "")).strip().lower()
            if "@" in v and "." in v.split("@")[-1] and v not in out:
                out.append(v)
    elif isinstance(raw_field, str):
        v = raw_field.strip().lower()
        if "@" in v and "." in v.split("@")[-1]:
            out.append(v)
    return out


def _fmt_cdp_dt(val) -> str:
    """Форматирует дату в YYYY-MM-DD HH:MM:SS (MSK) для Yandex Metrika CDP."""
    if not val:
        return (datetime.utcnow() + timedelta(hours=3)).strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    s = str(val).strip()
    try:
        # Bitrix ISO: 2026-12-09T09:50:02+03:00
        if "T" in s:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                dt = dt.astimezone(tz=None) if False else (dt.replace(tzinfo=None) + timedelta(hours=3 - int((dt.utcoffset().total_seconds()) // 3600)))
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        if re.match(r"^\d{2}\.\d{2}\.\d{4}", s):
            dt = datetime.strptime(s[:19], "%d.%m.%Y %H:%M:%S")
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        if re.match(r"^\d{4}-\d{2}-\d{2}", s):
            return s[:19].replace("T", " ")
    except Exception:
        pass
    return (datetime.utcnow() + timedelta(hours=3)).strftime("%Y-%m-%d %H:%M:%S")


def _valid_num_id(val: str) -> Optional[int]:
    s = re.sub(r"\D+", "", str(val or "").strip())
    if len(s) >= 6:
        try:
            return int(s)
        except Exception:
            return None
    return None


def _phone_from_title_or_text(text: str) -> str:
    m = re.search(r"(?:\+?\s*[78][\s\-\(\)]*(?:\d[\s\-\(\)]*){9,10})", str(text or ""))
    return norm_phone_ru(m.group(0)) if m else ""


def _build_contact_uniq_id(contact_id: str, phones: list, emails: list, client_ids: list, fallback_key: str) -> str:
    cid_s = str(contact_id or "").strip()
    if cid_s and cid_s != "0":
        return f"b24_c_{cid_s}"
    if phones:
        return f"b24_p_{phones[0]}"
    if emails:
        h = hashlib.md5(emails[0].encode("utf-8")).hexdigest()[:12]
        return f"b24_e_{h}"
    if client_ids:
        return f"b24_ym_{client_ids[0]}"
    return fallback_key


def _fetch_b24_contacts_map(client: httpx.Client, contact_ids: list) -> dict:
    hook = _b24_webhook()
    out = {}
    uniq_ids = [str(x).strip() for x in contact_ids if x and str(x).strip() not in ("", "0")]
    uniq_ids = list(dict.fromkeys(uniq_ids))
    if not hook or len(hook) < 12 or not uniq_ids:
        return out
    for i in range(0, len(uniq_ids), 50):
        chunk = uniq_ids[i:i + 50]
        try:
            r = client.post(
                f"{hook}crm.contact.list.json",
                json={"filter": {"ID": chunk}, "select": ["ID", "NAME", "LAST_NAME", "PHONE", "EMAIL"]},
                timeout=20,
            )
            if r.status_code == 200:
                for c in (r.json().get("result") or []):
                    out[str(c.get("ID"))] = c
        except Exception as e:
            logger.debug(f"cdp contact.list skip: {e}")
    return out


def _post_cdp_batches(client: httpx.Client, contacts: list, orders: list) -> dict:
    token = _yandex_token()
    cid = _counter_id()
    res = {
        "ok": False,
        "contacts_total": len(contacts),
        "orders_total": len(orders),
        "contacts_uploaded": 0,
        "orders_uploaded": 0,
        "uploadings": [],
        "errors": [],
    }
    if not token or not cid:
        res["errors"].append("Нет YANDEX_OAUTH_TOKEN или METRIKA_COUNTER_ID")
        return res

    headers = {"Authorization": f"OAuth {token}", "Content-Type": "application/json"}
    base = f"https://api-metrika.yandex.net/cdp/api/v1/counter/{cid}/data"

    # Дедупликация контактов по uniq_id с объединением телефонов/почт/client_ids
    merged_contacts = {}
    for c in contacts:
        uid = c.get("uniq_id")
        if not uid:
            continue
        if uid not in merged_contacts:
            merged_contacts[uid] = dict(c)
        else:
            prev = merged_contacts[uid]
            for k in ("phones", "emails", "client_ids"):
                vals = list(prev.get(k) or [])
                for v in (c.get(k) or []):
                    if v not in vals:
                        vals.append(v)
                if vals:
                    prev[k] = vals
            if c.get("update_date_time", "") > prev.get("update_date_time", ""):
                prev["update_date_time"] = c["update_date_time"]
            if (c.get("name") or "") and len(str(c.get("name"))) > len(str(prev.get("name") or "")):
                prev["name"] = c["name"]

    c_list = list(merged_contacts.values())
    for i in range(0, len(c_list), 500):
        chunk = c_list[i:i + 500]
        try:
            r = client.post(f"{base}/contacts", params={"merge_mode": "SAVE"}, headers=headers, json={"contacts": chunk}, timeout=30)
            if r.status_code == 200:
                j = r.json()
                up = j.get("uploading") if isinstance(j.get("uploading"), dict) else {}
                up_id = j.get("uploading_id") or up.get("id")
                up_st = j.get("uploading_status") or up.get("status") or "OK"
                res["contacts_uploaded"] += len(chunk)
                res["uploadings"].append({"type": "contacts", "id": up_id, "status": up_st, "rows": len(chunk)})
            else:
                res["errors"].append(f"CDP contacts HTTP {r.status_code}: {r.text[:250]}")
        except Exception as e:
            res["errors"].append(f"CDP contacts err: {e}")

    # Дедупликация заказов по id
    merged_orders = {}
    for o in orders:
        oid = o.get("id")
        if oid:
            merged_orders[oid] = o
    o_list = list(merged_orders.values())
    for i in range(0, len(o_list), 500):
        chunk = o_list[i:i + 500]
        try:
            r = client.post(f"{base}/orders", params={"merge_mode": "SAVE"}, headers=headers, json={"orders": chunk}, timeout=30)
            if r.status_code == 200:
                j = r.json()
                up = j.get("uploading") if isinstance(j.get("uploading"), dict) else {}
                up_id = j.get("uploading_id") or up.get("id")
                up_st = j.get("uploading_status") or up.get("status") or "OK"
                res["orders_uploaded"] += len(chunk)
                res["uploadings"].append({"type": "orders", "id": up_id, "status": up_st, "rows": len(chunk)})
            else:
                res["errors"].append(f"CDP orders HTTP {r.status_code}: {r.text[:250]}")
        except Exception as e:
            res["errors"].append(f"CDP orders err: {e}")

    res["ok"] = (len(res["errors"]) == 0) or (res["contacts_uploaded"] > 0 or res["orders_uploaded"] > 0)
    return res


def push_single_entity_to_cdp(
    entity: dict,
    entity_type: str = "lead",
    parent_lead_info: dict = None,
    contact_info: dict = None,
    extra_client_id: str = "",
    extra_yclid: str = "",
    extra_phones: list = None,
    http_client: httpx.Client = None,
) -> dict:
    """Мгновенная отправка одного лида или сделки в Metrika CDP (по телефону, email, ClientId, yclid)."""
    if not entity:
        return {"ok": False, "reason": "empty_entity"}
    eid = str(entity.get("ID") or "").strip()
    if not eid:
        return {"ok": False, "reason": "no_id"}

    is_deal = (entity_type == "deal")
    p_info = parent_lead_info or {}
    c_info = contact_info or {}

    cid_field = os.getenv("BITRIX24_CLIENT_ID_FIELD") or ""
    yclid_field = os.getenv("BITRIX24_YCLID_FIELD", "UF_CRM_1794400452")

    phones = []
    for src_obj in (entity, p_info, c_info):
        for p in extract_b24_phones(src_obj.get("PHONE")):
            if p not in phones:
                phones.append(p)
    for ep in (extra_phones or []):
        p = norm_phone_ru(ep)
        if p and p not in phones:
            phones.append(p)
    if not phones:
        p_t = _phone_from_title_or_text(entity.get("TITLE") or p_info.get("TITLE") or "")
        if p_t:
            phones.append(p_t)

    emails = []
    for src_obj in (entity, p_info, c_info):
        for em in extract_b24_emails(src_obj.get("EMAIL")):
            if em not in emails:
                emails.append(em)

    client_ids = []
    for raw_cid in (
        entity.get(cid_field) if cid_field else "",
        p_info.get(cid_field) if cid_field else "",
        extra_client_id,
    ):
        nc = _valid_num_id(raw_cid)
        if nc and nc not in client_ids:
            client_ids.append(nc)

    raw_yclid = (
        (entity.get(yclid_field) if yclid_field else "")
        or (p_info.get(yclid_field) if yclid_field else "")
        or extra_yclid
        or ""
    )
    num_yclid = _valid_num_id(raw_yclid)

    # Без хотя бы одного идентификатора (телефон / email / ClientId / yclid) CDP контакт не сможет сматчиться с визитом
    if not (phones or emails or client_ids or num_yclid):
        return {"ok": False, "reason": "no_identifiers", "via": ""}

    b24_contact_id = str(entity.get("CONTACT_ID") or p_info.get("CONTACT_ID") or c_info.get("ID") or "").strip()
    uniq_id = _build_contact_uniq_id(
        b24_contact_id, phones, emails, client_ids,
        fallback_key=f"b24_{'d' if is_deal else 'l'}_{eid}",
    )

    c_name = (
        " ".join(x for x in [c_info.get("NAME") or "", c_info.get("LAST_NAME") or ""] if x).strip()
        or str(entity.get("TITLE") or p_info.get("TITLE") or f"Клиент #{eid}").strip()[:120]
    )
    c_dt = _fmt_cdp_dt(p_info.get("DATE_CREATE") or entity.get("DATE_CREATE"))
    u_dt = _fmt_cdp_dt(entity.get("DATE_MODIFY") or entity.get("DATE_CREATE"))

    c_obj = {
        "uniq_id": uniq_id,
        "name": c_name,
        "create_date_time": c_dt,
        "update_date_time": u_dt,
    }
    if phones:
        c_obj["phones"] = phones
    if emails:
        c_obj["emails"] = emails
    if client_ids:
        c_obj["client_ids"] = client_ids

    status_raw = entity.get("STAGE_ID") if is_deal else entity.get("STATUS_ID")
    cdp_status = b24_status_to_cdp(status_raw, is_deal=is_deal)
    revenue = int(round(float(entity.get("OPPORTUNITY") or 0))) if is_deal else 0

    o_obj = {
        "id": f"{'deal' if is_deal else 'lead'}_{eid}",
        "client_uniq_id": uniq_id,
        "client_type": "CONTACT",
        "create_date_time": _fmt_cdp_dt(entity.get("DATE_CREATE")),
        "update_date_time": u_dt,
        "order_status": cdp_status,
        "revenue": max(revenue, 0),
        "currency": "RUB",
    }
    if cdp_status in ("won", "c9won", "lose", "junk"):
        o_obj["finish_date_time"] = _fmt_cdp_dt(entity.get("CLOSEDATE") or entity.get("DATE_MODIFY") or u_dt)
    if num_yclid:
        o_obj["yclid"] = num_yclid

    own_client = http_client is None
    cl = http_client or httpx.Client(timeout=20)
    try:
        r = _post_cdp_batches(cl, [c_obj], [o_obj])
    finally:
        if own_client:
            cl.close()

    via_parts = []
    if phones:
        via_parts.append("тел.")
    if emails:
        via_parts.append("email")
    if client_ids:
        via_parts.append("ClientID")
    if num_yclid:
        via_parts.append("yclid")
    r["via"] = "+".join(via_parts)
    r["cdp_status"] = cdp_status
    return r


def upload_attributed_calls_to_metrika(db, days: int = 20) -> dict:
    """Выгружает в Метрику /offline_conversions/upload_calls звонки ВАТС 8-800, связанные с SiteTouch/CRM (ClientId/Yclid)."""
    token = _yandex_token()
    cid = _counter_id()
    if not token or not cid:
        return {"ok": False, "sent": 0, "reason": "no_metrika_creds"}

    cutoff = datetime.utcnow() - timedelta(days=min(max(days, 1), 21))
    calls = (
        db.query(MangoCall)
        .filter(MangoCall.call_time >= cutoff)
        .order_by(MangoCall.call_time.desc())
        .all()
    )
    idx_snap = load_compressed_snapshot(db, "mango_phone_index", "global", "latest") or {}
    unmasked_by_l4 = {}
    for p10, meta in (idx_snap or {}).items():
        if len(str(p10)) == 10 and str(p10).isdigit():
            for uts in (_extract_all_ts_from_idx(meta) or [0]):
                unmasked_by_l4.setdefault(str(p10)[-4:], []).append(("7" + str(p10), uts))

    uploaded_tags = load_compressed_snapshot(db, "mango_calls_uploaded_tags", "global", "latest") or {}
    if not isinstance(uploaded_tags, dict):
        uploaded_tags = {}
    now_ts = int(time.time())
    uploaded_tags = {k: v for k, v in uploaded_tags.items() if isinstance(v, (int, float)) and (now_ts - v) < 2592000}

    rows_cid, rows_yclid, pending_tags = [], [], []
    already_uploaded = 0
    for m in calls:
        ym = _valid_num_id(m.ym_client_id)
        yc = _valid_num_id(m.yclid)
        if not (ym or yc):
            continue
        tag = f"mango_{getattr(m, 'call_id', None) or m.id}"
        if tag in uploaded_tags:
            already_uploaded += 1
            continue
        ph = norm_phone_ru(m.caller_phone)
        call_utc_ts = int(m.call_time.timestamp()) if m.call_time else now_ts
        if not ph:
            raw_d = re.sub(r"\D+", "", str(m.caller_phone or ""))
            if len(raw_d) >= 4:
                cands = unmasked_by_l4.get(raw_d[-4:], [])
                best_ph, best_dt = "", 999999
                for full_ph, uts in cands:
                    dt_diff = abs(uts - call_utc_ts)
                    if dt_diff < best_dt and dt_diff <= 14400:
                        best_dt = dt_diff
                        best_ph = full_ph
                if not best_ph and len(cands) == 1:
                    best_ph = cands[0][0]
                ph = best_ph
        ts = int(m.call_time.timestamp()) if m.call_time else now_ts
        talk_sec = int(m.talk_sec or 0)
        missed_flag = 1 if m.is_missed else 0
        ph_col = f"+{ph}" if ph else ""
        if ym:
            rows_cid.append(f"{ym},{ts},{ph_col},{talk_sec},{missed_flag},{tag}")
            pending_tags.append(tag)
        elif yc:
            rows_yclid.append(f"{yc},{ts},{ph_col},{talk_sec},{missed_flag},{tag}")
            pending_tags.append(tag)

    sent_total = 0
    errors = []
    headers = {"Authorization": f"OAuth {token}"}
    url = f"https://api-metrika.yandex.net/management/v1/counter/{cid}/offline_conversions/upload_calls"
    with httpx.Client(timeout=25) as cl:
        for id_col, rows in (("ClientId", rows_cid), ("Yclid", rows_yclid)):
            if not rows:
                continue
            csv_body = f"{id_col},DateTime,PhoneNumber,TalkDuration,CallMissed,Tag\n" + "\n".join(rows)
            try:
                r = cl.post(url, headers=headers, files={"file": ("calls.csv", io.BytesIO(csv_body.encode("utf-8")), "text/csv")})
                if r.status_code == 200:
                    j = r.json()
                    if j.get("errors"):
                        errors.append(str(j.get("errors"))[:220])
                    else:
                        sent_total += len(rows)
                else:
                    errors.append(f"upload_calls {id_col} HTTP {r.status_code}: {r.text[:220]}")
            except Exception as e:
                errors.append(str(e))
    if sent_total > 0 and not errors:
        for t in pending_tags:
            uploaded_tags[t] = now_ts
        try:
            save_compressed_snapshot(db, "mango_calls_uploaded_tags", "global", "latest", uploaded_tags)
        except Exception:
            pass

    return {"ok": len(errors) == 0, "sent": sent_total, "already_uploaded": already_uploaded, "by_cid": len(rows_cid), "by_yclid": len(rows_yclid), "errors": errors}


def sync_bitrix_history_to_metrika_cdp(db, days: int = 30, update_events: bool = True) -> dict:
    """Массовая синхронизация всех лидов, сделок и контактов 8-800/почты за N дней в Metrika CDP + upload_calls."""
    hook = _b24_webhook()
    if not hook or len(hook) < 12:
        return {"ok": False, "error": "no_bitrix_webhook"}

    cid_field = os.getenv("BITRIX24_CLIENT_ID_FIELD") or ""
    yclid_field = os.getenv("BITRIX24_YCLID_FIELD", "UF_CRM_1794400452")
    cutoff_msk = (datetime.utcnow() + timedelta(hours=3) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S+03:00")

    lead_select = ["ID", "TITLE", "STATUS_ID", "SOURCE_ID", "DATE_CREATE", "DATE_MODIFY", "CONTACT_ID", "PHONE", "EMAIL"]
    deal_select = ["ID", "TITLE", "STAGE_ID", "OPPORTUNITY", "LEAD_ID", "CONTACT_ID", "DATE_CREATE", "DATE_MODIFY", "CLOSEDATE", "SOURCE_ID"]
    for f in (cid_field, yclid_field):
        if f and f not in lead_select:
            lead_select.append(f)
        if f and f not in deal_select:
            deal_select.append(f)

    leads, deals = [], []
    with httpx.Client(timeout=25) as cl:
        for method, select_f, out_list in (
            ("crm.lead.list", lead_select, leads),
            ("crm.deal.list", deal_select, deals),
        ):
            start = 0
            while start is not None and len(out_list) < 2500:
                r = cl.post(
                    f"{hook}{method}.json",
                    json={
                        "filter": {">DATE_MODIFY": cutoff_msk},
                        "order": {"DATE_MODIFY": "DESC"},
                        "select": select_f,
                        "start": start,
                    },
                )
                if r.status_code != 200:
                    break
                j = r.json()
                out_list.extend(j.get("result") or [])
                start = j.get("next")
                time.sleep(0.15)

        # Собираем CONTACT_ID для сделок/лидов (особенно у сделок без прямой копии телефона/email)
        need_cids = []
        for x in deals + leads:
            ct = str(x.get("CONTACT_ID") or "").strip()
            if ct and ct != "0":
                need_cids.append(ct)
        contacts_map = _fetch_b24_contacts_map(cl, need_cids)

        # Добираем ClientID/Yclid из локальных Event (напр. привязанных по SiteTouch)
        ev_by_key = {}
        ev_rows = db.query(Event).all()
        for ev in ev_rows:
            ev_by_key.setdefault((ev.entity_type, str(ev.entity_id)), []).append(ev)

        leads_by_id = {str(l.get("ID")): l for l in leads if l.get("ID")}
        cdp_contacts = []
        cdp_orders = []
        entity_via = {}  # ("Лид"/"Сделка", eid) -> "телефон", "email", ...
        entity_no_id = set()

        for l in leads:
            lid = str(l.get("ID") or "")
            if not lid or _is_test_crm_title(l.get("TITLE") or ""):
                continue
            ct_info = contacts_map.get(str(l.get("CONTACT_ID") or "").strip()) or {}
            phones = extract_b24_phones(l.get("PHONE")) or extract_b24_phones(ct_info.get("PHONE"))
            if not phones:
                pt = _phone_from_title_or_text(l.get("TITLE") or "")
                if pt:
                    phones = [pt]
            emails = extract_b24_emails(l.get("EMAIL")) or extract_b24_emails(ct_info.get("EMAIL"))

            evs = ev_by_key.get(("Лид", lid), [])
            client_ids = []
            for raw_c in [l.get(cid_field) if cid_field else ""] + [e.client_id for e in evs]:
                nc = _valid_num_id(raw_c)
                if nc and nc not in client_ids:
                    client_ids.append(nc)
            num_yclid = _valid_num_id(l.get(yclid_field) if yclid_field else "")
            if not num_yclid:
                for e in evs:
                    num_yclid = _valid_num_id(e.yclid)
                    if num_yclid:
                        break

            if not (phones or emails or client_ids or num_yclid):
                entity_no_id.add(("Лид", lid))
                continue

            uniq_id = _build_contact_uniq_id(l.get("CONTACT_ID"), phones, emails, client_ids, f"b24_l_{lid}")
            c_name = " ".join(x for x in [ct_info.get("NAME") or "", ct_info.get("LAST_NAME") or ""] if x).strip() or (l.get("TITLE") or f"Лид #{lid}")[:120]
            c_obj = {
                "uniq_id": uniq_id,
                "name": c_name,
                "create_date_time": _fmt_cdp_dt(l.get("DATE_CREATE")),
                "update_date_time": _fmt_cdp_dt(l.get("DATE_MODIFY") or l.get("DATE_CREATE")),
            }
            if phones:
                c_obj["phones"] = phones
            if emails:
                c_obj["emails"] = emails
            if client_ids:
                c_obj["client_ids"] = client_ids
            cdp_contacts.append(c_obj)

            cdp_st = b24_status_to_cdp(l.get("STATUS_ID"), is_deal=False)
            o_obj = {
                "id": f"lead_{lid}",
                "client_uniq_id": uniq_id,
                "client_type": "CONTACT",
                "create_date_time": _fmt_cdp_dt(l.get("DATE_CREATE")),
                "update_date_time": _fmt_cdp_dt(l.get("DATE_MODIFY") or l.get("DATE_CREATE")),
                "order_status": cdp_st,
                "revenue": 0,
                "currency": "RUB",
            }
            if cdp_st == "junk":
                o_obj["finish_date_time"] = _fmt_cdp_dt(l.get("DATE_MODIFY") or l.get("DATE_CREATE"))
            if num_yclid:
                o_obj["yclid"] = num_yclid
            cdp_orders.append(o_obj)

            via = []
            if phones:
                via.append("тел.")
            if emails:
                via.append("email")
            if client_ids:
                via.append("ClientID")
            if num_yclid:
                via.append("yclid")
            entity_via[("Лид", lid)] = "+".join(via)

        for d in deals:
            did = str(d.get("ID") or "")
            if not did or _is_test_crm_title(d.get("TITLE") or ""):
                continue
            amount = int(round(float(d.get("OPPORTUNITY") or 0)))
            p_lead = leads_by_id.get(str(d.get("LEAD_ID") or "").strip()) or {}
            ct_info = contacts_map.get(str(d.get("CONTACT_ID") or p_lead.get("CONTACT_ID") or "").strip()) or {}

            phones = []
            for src_obj in (d, p_lead, ct_info):
                for p in extract_b24_phones(src_obj.get("PHONE")):
                    if p not in phones:
                        phones.append(p)
            emails = []
            for src_obj in (d, p_lead, ct_info):
                for em in extract_b24_emails(src_obj.get("EMAIL")):
                    if em not in emails:
                        emails.append(em)

            evs = ev_by_key.get(("Сделка", did), [])
            client_ids = []
            for raw_c in [d.get(cid_field) if cid_field else "", p_lead.get(cid_field) if cid_field else ""] + [e.client_id for e in evs]:
                nc = _valid_num_id(raw_c)
                if nc and nc not in client_ids:
                    client_ids.append(nc)
            num_yclid = _valid_num_id((d.get(yclid_field) if yclid_field else "") or (p_lead.get(yclid_field) if yclid_field else ""))
            if not num_yclid:
                for e in evs:
                    num_yclid = _valid_num_id(e.yclid)
                    if num_yclid:
                        break

            if not (phones or emails or client_ids or num_yclid):
                entity_no_id.add(("Сделка", did))
                continue

            uniq_id = _build_contact_uniq_id(d.get("CONTACT_ID") or p_lead.get("CONTACT_ID"), phones, emails, client_ids, f"b24_d_{did}")
            c_name = " ".join(x for x in [ct_info.get("NAME") or "", ct_info.get("LAST_NAME") or ""] if x).strip() or (d.get("TITLE") or f"Сделка #{did}")[:120]
            c_obj = {
                "uniq_id": uniq_id,
                "name": c_name,
                "create_date_time": _fmt_cdp_dt(p_lead.get("DATE_CREATE") or d.get("DATE_CREATE")),
                "update_date_time": _fmt_cdp_dt(d.get("DATE_MODIFY") or d.get("DATE_CREATE")),
            }
            if phones:
                c_obj["phones"] = phones
            if emails:
                c_obj["emails"] = emails
            if client_ids:
                c_obj["client_ids"] = client_ids
            cdp_contacts.append(c_obj)

            cdp_st = b24_status_to_cdp(d.get("STAGE_ID"), is_deal=True)
            o_obj = {
                "id": f"deal_{did}",
                "client_uniq_id": uniq_id,
                "client_type": "CONTACT",
                "create_date_time": _fmt_cdp_dt(d.get("DATE_CREATE")),
                "update_date_time": _fmt_cdp_dt(d.get("DATE_MODIFY") or d.get("DATE_CREATE")),
                "order_status": cdp_st,
                "revenue": amount,
                "currency": "RUB",
            }
            if cdp_st in ("won", "c9won", "lose"):
                o_obj["finish_date_time"] = _fmt_cdp_dt(d.get("CLOSEDATE") or d.get("DATE_MODIFY") or d.get("DATE_CREATE"))
            if num_yclid:
                o_obj["yclid"] = num_yclid
            cdp_orders.append(o_obj)

            via = []
            if phones:
                via.append("тел.")
            if emails:
                via.append("email")
            if client_ids:
                via.append("ClientID")
            if num_yclid:
                via.append("yclid")
            entity_via[("Сделка", did)] = "+".join(via)

        # Дополнительно: все звонившие на 8-800 из unmasked mango_phone_index + MangoCall (включая пропущенные без лида)
        vpbx_cutoff_ts = int((datetime.utcnow() - timedelta(days=days)).timestamp())
        idx_snap = load_compressed_snapshot(db, "mango_phone_index", "global", "latest") or {}
        vpbx_added = 0
        for p10, meta in (idx_snap or {}).items():
            if len(str(p10)) != 10 or not str(p10).isdigit():
                continue
            uts = _extract_ts_from_idx(meta)
            if uts and uts < vpbx_cutoff_ts:
                continue
            ph = "7" + str(p10)
            dt_msk = (datetime.utcfromtimestamp(uts) + timedelta(hours=3)) if uts else (datetime.utcnow() + timedelta(hours=3))
            c_obj = {
                "uniq_id": f"b24_p_{ph}",
                "name": f"Звонок 8-800 +{ph}",
                "create_date_time": _fmt_cdp_dt(dt_msk),
                "update_date_time": _fmt_cdp_dt(dt_msk),
                "phones": [ph],
            }
            cdp_contacts.append(c_obj)
            vpbx_added += 1

        cdp_res = _post_cdp_batches(cl, cdp_contacts, cdp_orders)

    calls_res = upload_attributed_calls_to_metrika(db, days=min(days, 20))

    events_updated = 0
    if update_events:
        if cdp_res.get("ok") and cdp_res.get("orders_uploaded", 0) > 0:
            for (etype, eid), via in entity_via.items():
                for ev in ev_by_key.get((etype, eid), []):
                    ms_low = (ev.metrika_status or "").lower()
                    if ev.metrika_class != "success" and (
                        not ev.metrika_status
                        or "не отправлен" in ms_low
                        or "импорт" in ms_low
                        or "ожидает" in ms_low
                        or "без 1/2" in ms_low
                        or "cdp" in ms_low
                    ):
                        ev.metrika_status = f"CDP ({via})"
                        ev.metrika_class = "success"
                        events_updated += 1
        for etype, eid in entity_no_id:
            for ev in ev_by_key.get((etype, eid), []):
                ms_low = (ev.metrika_status or "").lower()
                if (not ev.client_id or ev.client_id == "Нет") and not ev.yclid and ev.metrika_class != "success":
                    if not ev.metrika_status or "не отправлен" in ms_low or ev.metrika_class == "bad":
                        ev.metrika_status = "Без ID (офлайн CRM)"
                        ev.metrika_class = "wait"
                        events_updated += 1
        if events_updated > 0:
            try:
                db.commit()
            except Exception:
                db.rollback()

    summary = {
        "ok": cdp_res.get("ok", False),
        "updated_at": (datetime.utcnow() + timedelta(hours=3)).strftime("%d.%m.%Y %H:%M"),
        "days": days,
        "leads_found": len(leads),
        "deals_found": len(deals),
        "vpbx_contacts": vpbx_added,
        "contacts_uploaded": cdp_res.get("contacts_uploaded", 0),
        "orders_uploaded": cdp_res.get("orders_uploaded", 0),
        "events_updated": events_updated,
        "calls_upload": calls_res,
        "uploadings": cdp_res.get("uploadings", []),
        "errors": cdp_res.get("errors", []),
    }
    try:
        save_compressed_snapshot(db, "metrika_cdp_sync_status", "global", "last", summary)
    except Exception:
        pass
    return summary



# Рекомендуемые ключевые цели Метрики для обучения алгоритмов Яндекс.Директа (в микроединицах RUB * 1_000_000)
RECOMMENDED_DIRECT_PRIORITY_GOALS = [
    {"GoalId": 666315548, "Value": 50000000000},  # CRM: Заказ оплачен (50 000 ₽)
    {"GoalId": 666033741, "Value": 5000000000},   # Качественный лид (5 000 ₽)
    {"GoalId": 666315547, "Value": 2500000000},   # CRM: Заказ создан (2 500 ₽)
    {"GoalId": 715865935, "Value": 2500000000},   # Целевой звонок (2 500 ₽)
    {"GoalId": 669436676, "Value": 1500000000},   # Все заявки (1 500 ₽)
]


def inspect_direct_priority_goals() -> dict:
    token = (os.getenv("YANDEX_DIRECT_TOKEN") or os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()
    if not token:
        return {"ok": False, "error": "Нет YANDEX_DIRECT_TOKEN"}
    headers = {"Authorization": f"Bearer {token}", "Accept-Language": "ru"}
    try:
        with httpx.Client(timeout=20) as cl:
            r = cl.post(
                "https://api.direct.yandex.com/json/v5/campaigns",
                headers=headers,
                json={
                    "method": "get",
                    "params": {
                        "SelectionCriteria": {"States": ["ON"]},
                        "FieldNames": ["Id", "Name", "Status"],
                        "TextCampaignFieldNames": ["BiddingStrategy", "CounterIds", "PriorityGoals"],
                    },
                },
            )
        if r.status_code != 200:
            return {"ok": False, "error": f"Direct HTTP {r.status_code}"}
        camps = (r.json().get("result") or {}).get("Campaigns") or []
        without_pg = []
        details = []
        for c in camps:
            tc = c.get("TextCampaign") or {}
            pg = (tc.get("PriorityGoals") or {}).get("Items") if isinstance(tc.get("PriorityGoals"), dict) else None
            strat_s = ((tc.get("BiddingStrategy") or {}).get("Search") or {}).get("BiddingStrategyType") or ""
            strat_n = ((tc.get("BiddingStrategy") or {}).get("Network") or {}).get("BiddingStrategyType") or ""
            if not pg:
                without_pg.append(c.get("Id"))
            details.append({
                "id": c.get("Id"),
                "name": c.get("Name"),
                "counters": (tc.get("CounterIds") or {}).get("Items") or [],
                "priority_goals": pg or [],
                "search_strategy": strat_s,
                "network_strategy": strat_n,
            })
        return {
            "ok": True,
            "total_active": len(camps),
            "without_priority_goals": len(without_pg),
            "campaign_ids_missing_goals": without_pg,
            "campaigns": details,
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}


def enable_direct_priority_goals(apply: bool = True) -> dict:
    """Проставляет PriorityGoals (Ключевые цели Метрики) на активных кампаниях Директа без изменения бюджетов и типа стратегии."""
    info = inspect_direct_priority_goals()
    if not info.get("ok") or not apply:
        return info
    token = (os.getenv("YANDEX_DIRECT_TOKEN") or os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()
    headers = {"Authorization": f"Bearer {token}", "Accept-Language": "ru"}
    cid_str = _counter_id()
    counter_num = int(cid_str) if cid_str.isdigit() else 103802181
    updates = []
    for c in info.get("campaigns") or []:
        c_counters = list(c.get("counters") or [])
        if counter_num not in c_counters:
            c_counters.append(counter_num)
        updates.append({
            "Id": c["id"],
            "TextCampaign": {
                "CounterIds": {"Items": c_counters},
                "PriorityGoals": {
                    "Items": [{**g, "Operation": "SET"} for g in RECOMMENDED_DIRECT_PRIORITY_GOALS]
                },
            },
        })
    if not updates:
        return {"ok": True, "updated": 0, "message": "Нет активных кампаний"}
    try:
        with httpx.Client(timeout=25) as cl:
            r = cl.post(
                "https://api.direct.yandex.com/json/v5/campaigns",
                headers=headers,
                json={"method": "update", "params": {"Campaigns": updates}},
            )
        if r.status_code != 200:
            return {"ok": False, "error": f"Direct HTTP {r.status_code}: {r.text[:250]}"}
        j = r.json()
        if j.get("error"):
            return {"ok": False, "error": str(j.get("error"))[:300]}
        res_items = (j.get("result") or {}).get("UpdateResults") or []
        errs = [x.get("Errors") for x in res_items if x.get("Errors")]
        return {
            "ok": len(errs) == 0,
            "updated": len([x for x in res_items if not x.get("Errors")]),
            "errors": errs[:5],
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}

