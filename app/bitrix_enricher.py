import os
import re
import time
import logging
from html import unescape
from datetime import datetime
from urllib.parse import urlencode

import httpx

from app.database import load_compressed_snapshot, save_compressed_snapshot

logger = logging.getLogger("ma_bitrix_enricher")

FREE_MAIL_DOMAINS = {
    "mail.ru", "inbox.ru", "list.ru", "bk.ru", "yandex.ru", "ya.ru",
    "gmail.com", "googlemail.com", "rambler.ru", "outlook.com", "hotmail.com",
    "live.com", "icloud.com", "me.com", "yahoo.com", "proton.me", "protonmail.com",
}

GOV_MED_DOMAIN_RE = re.compile(
    r"(\.gov\.ru$|\.mos\.ru$|mosreg\.ru|zdrav|med|clinic|hosp|boln|rkb|crb|gbuz|ogbuz|fgbu|fbuz|fmba|niikp|rzd|gazprom|transneft|rosatom|stom|pharma|farm)",
    re.I,
)

EXHIB_SPAM_RE = re.compile(
    r"(приглашаем\s+вас\s+посетить|стенд\b|выставк[аеиу]|здравоохранение-20|вебинар|конференци[яию]|семинар|рассылк[аиу]|коммерческое\s+предложение\s+по\s+продвижен|услуги\s+логист|грузоперевоз|резюме|ваканси)",
    re.I,
)

# Слова пост-решений менеджеров в комментариях таймлайна (удаляются, чтобы не было утечки целевой метки)
VERDICT_LEAK_RE = re.compile(
    r"\b(нецелев\w*|целев\w*|некачеств\w*|нерелевант\w*|торгующ\w*|торгущ\w*|брак\w*|спам\w*|в\s+работ[уе]|отказ\w*|дубл[ьяе]\w*|сделк[аиу]|успешн\w*|провален\w*|неликвид\w*)\b",
    re.I,
)

EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+\-]+@([a-zA-Z0-9.\-]+\.[a-zA-Z]{2,})")

LEAD_SELECT_FIELDS = [
    "ID", "TITLE", "NAME", "LAST_NAME", "SECOND_NAME", "POST", "COMPANY_TITLE",
    "COMMENTS", "SOURCE_ID", "SOURCE_DESCRIPTION", "EMAIL", "PHONE", "DATE_CREATE",
]


def _get_wh() -> str:
    return (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").strip().rstrip("/")


def _strip_html(raw: str, max_len: int = 1200) -> str:
    if not raw:
        return ""
    s = str(raw)
    s = re.sub(r"<(style|script)[^>]*>.*?</\1>", " ", s, flags=re.S | re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\[/?[a-zA-Z0-9_=:\-\./\?\s]+\]", " ", s)
    s = re.sub(r"https?://\S+", " ", s)
    s = unescape(s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:max_len]


def _sanitize_timeline_comment(raw: str, max_len: int = 500) -> str:
    txt = _strip_html(raw, max_len=max_len * 2)
    if not txt:
        return ""
    txt = VERDICT_LEAK_RE.sub(" ", txt)
    txt = re.sub(r"\s+", " ", txt).strip()
    return txt[:max_len]


def _extract_domains(lead_obj: dict, extra_texts: list) -> dict:
    domains = []
    seen = set()
    for em in (lead_obj.get("EMAIL") or []):
        val = (em.get("VALUE") or "") if isinstance(em, dict) else str(em or "")
        for m in EMAIL_RE.findall(val.lower()):
            if m not in seen and m != "example-clinic.ru":
                seen.add(m)
                domains.append(m)
    for t in extra_texts:
        for m in EMAIL_RE.findall((t or "").lower()):
            if m not in seen and m != "example-clinic.ru":
                seen.add(m)
                domains.append(m)
    is_free = any(d in FREE_MAIL_DOMAINS for d in domains)
    is_corp = any(d not in FREE_MAIL_DOMAINS for d in domains)
    is_gov_med = any(bool(GOV_MED_DOMAIN_RE.search(d)) for d in domains)
    return {
        "domains": domains[:5],
        "is_free_mail": is_free,
        "is_corp_mail": is_corp,
        "is_gov_med_domain": is_gov_med,
    }


def _build_rich_profile(lid: str, lead_obj: dict, acts: list, cmts: list) -> dict:
    name = " ".join(p for p in [lead_obj.get("NAME") or "", lead_obj.get("LAST_NAME") or ""] if str(p).strip()).strip()
    post = _strip_html(lead_obj.get("POST") or "", max_len=160)
    company = _strip_html(lead_obj.get("COMPANY_TITLE") or "", max_len=180)
    source_desc = _strip_html(lead_obj.get("SOURCE_DESCRIPTION") or "", max_len=240)
    lead_comments = _strip_html(lead_obj.get("COMMENTS") or "", max_len=500)

    email_subjects = []
    email_bodies = []
    call_subjects = []
    extra_addr_texts = []
    email_count = 0
    call_count = 0
    has_call_audio = False
    has_attachments = False

    for a in (acts or []):
        if not isinstance(a, dict):
            continue
        prov = str(a.get("PROVIDER_ID") or "")
        tid = str(a.get("TYPE_ID") or "")
        subj = _strip_html(a.get("SUBJECT") or "", max_len=180)
        desc = _strip_html(a.get("DESCRIPTION") or "", max_len=1000)
        files = a.get("FILES") or []
        if files:
            has_attachments = True
        for comm in (a.get("COMMUNICATIONS") or []):
            if isinstance(comm, dict) and comm.get("VALUE"):
                extra_addr_texts.append(str(comm.get("VALUE")))

        if prov == "CRM_EMAIL" or tid == "4":
            email_count += 1
            if subj and subj not in email_subjects:
                email_subjects.append(subj)
            if desc:
                extra_addr_texts.append(desc)
                if len(" ".join(email_bodies)) < 1400:
                    email_bodies.append(desc)
        elif prov == "VOXIMPLANT_CALL" or tid == "2" or "CALL" in prov:
            call_count += 1
            if files:
                has_call_audio = True
            if subj:
                call_subjects.append(subj)
        elif desc:
            if len(" ".join(email_bodies)) < 1200:
                email_bodies.append(desc[:300])

    cmt_parts = []
    for c in (cmts or []):
        if not isinstance(c, dict):
            continue
        sc = _sanitize_timeline_comment(c.get("COMMENT") or "")
        if sc and len(" ".join(cmt_parts)) < 600:
            cmt_parts.append(sc)

    dom_info = _extract_domains(lead_obj, extra_addr_texts + [lead_comments])
    email_subject = " | ".join(email_subjects)[:260]
    email_body = " ".join(email_bodies)[:1400]
    call_subj_str = " ".join(call_subjects)[:220]
    tl_cmt_str = " ".join(cmt_parts)[:600]

    strict_parts = [
        name, post, company, source_desc, lead_comments,
        email_subject, email_body, " ".join(dom_info["domains"]), call_subj_str,
    ]
    phones_10 = []
    _pseen = set()
    for _ph in (lead_obj.get("PHONE") or []):
        _pv = (_ph.get("VALUE") or "") if isinstance(_ph, dict) else str(_ph or "")
        _pd = re.sub(r"\D+", "", _pv)
        if len(_pd) == 11 and _pd.startswith("8"): _pd = "7" + _pd[1:]
        if len(_pd) >= 10 and _pd[-10:] not in _pseen:
            _pseen.add(_pd[-10:]); phones_10.append(_pd[-10:])
    for _m in re.findall(r"(?:\+?7|8)?[\s\-\(]*(\d{3})[\s\-\)]*(\d{3})[\s\-]*(\d{2})[\s\-]*(\d{2})", str(lead_obj.get("TITLE") or "")):
        _p10 = "".join(_m)
        if len(_p10) == 10 and _p10 not in _pseen:
            _pseen.add(_p10); phones_10.append(_p10)

    strict_text = re.sub(r"\s+", " ", " ".join(p for p in strict_parts if p)).strip()[:2000]
    plus_text = re.sub(r"\s+", " ", f"{strict_text} {tl_cmt_str}").strip()[:2400]
    is_exhib_spam = bool(EXHIB_SPAM_RE.search(f"{email_subject} {email_body} {lead_comments}"))

    return {
        "lid": str(lid),
        "name": name[:120],
        "post": post,
        "company": company,
        "source_id": str(lead_obj.get("SOURCE_ID") or "")[:60],
        "source_desc": source_desc,
        "lead_comments": lead_comments,
        "phones": phones_10[:4],
        "email_domains": dom_info["domains"],
        "is_free_mail": dom_info["is_free_mail"],
        "is_corp_mail": dom_info["is_corp_mail"],
        "is_gov_med_domain": dom_info["is_gov_med_domain"],
        "is_exhib_spam": is_exhib_spam,
        "email_subject": email_subject,
        "email_body": email_body,
        "email_body_len": len(email_body),
        "email_count": email_count,
        "call_subjects": call_subj_str,
        "call_count": call_count,
        "has_call_audio": has_call_audio,
        "has_attachments": has_attachments,
        "timeline_comments": tl_cmt_str,
        "timeline_count": len(cmts or []),
        "rich_text": strict_text,
        "rich_text_plus": plus_text,
        "enriched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def enrich_single_lead(db, lead_id: str, lead_obj: dict = None, save: bool = True) -> dict:
    wh = _get_wh()
    lid = str(lead_id or "").strip()
    if not wh or not lid:
        return {}
    try:
        with httpx.Client(timeout=15) as cl:
            if lead_obj is None:
                rl = cl.get(f"{wh}/crm.lead.get.json", params={"id": lid})
                if rl.status_code != 200:
                    return {}
                lead_obj = (rl.json() or {}).get("result") or {}
                if not lead_obj:
                    return {}
            cmd = {
                "act": "crm.activity.list?" + urlencode({"filter[OWNER_TYPE_ID]": 1, "filter[OWNER_ID]": lid}),
                "cmt": "crm.timeline.comment.list?" + urlencode({"filter[ENTITY_ID]": lid, "filter[ENTITY_TYPE]": "lead"}),
            }
            rb = cl.post(f"{wh}/batch.json", json={"halt": 0, "cmd": cmd})
            res = ((rb.json() or {}).get("result") or {}).get("result") or {}
            prof = _build_rich_profile(lid, lead_obj, res.get("act") or [], res.get("cmt") or [])
    except Exception as e:
        logger.debug(f"enrich_single_lead #{lid} err: {e}")
        return {}

    if save and db is not None and prof:
        try:
            store = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True)
            if not isinstance(store, dict):
                store = {}
            store[lid] = prof
            save_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", store)
        except Exception as e:
            logger.debug(f"enrich_single_lead save err: {e}")
    return prof


def backfill_bitrix_rich_leads(db, max_leads: int = 3000, only_missing: bool = True, refresh_recent: int = 40) -> dict:
    t0 = time.time()
    wh = _get_wh()
    if not wh:
        return {"ok": False, "error": "no_bitrix_webhook"}

    store = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True)
    if not isinstance(store, dict):
        store = {}

    leads = []
    start = 0
    try:
        with httpx.Client(timeout=25) as cl:
            while len(leads) < max_leads:
                r = cl.post(
                    f"{wh}/crm.lead.list.json",
                    json={"order": {"ID": "DESC"}, "select": LEAD_SELECT_FIELDS, "start": start},
                )
                if r.status_code != 200:
                    break
                data = r.json() or {}
                batch = data.get("result") or []
                if not batch:
                    break
                leads.extend(batch)
                nxt = data.get("next")
                if nxt is None:
                    break
                start = int(nxt)
    except Exception as e:
        logger.warning(f"bitrix_enricher list err: {e}")

    targets = []
    for idx, l in enumerate(leads):
        lid = str(l.get("ID") or "").strip()
        if not lid:
            continue
        if (not only_missing) or (lid not in store) or (idx < refresh_recent):
            targets.append(l)

    newly_enriched = 0
    try:
        with httpx.Client(timeout=30) as cl:
            for i in range(0, len(targets), 25):
                chunk = targets[i:i + 25]
                cmd = {}
                for l in chunk:
                    lid = str(l["ID"])
                    cmd[f"a_{lid}"] = "crm.activity.list?" + urlencode({"filter[OWNER_TYPE_ID]": 1, "filter[OWNER_ID]": lid})
                    cmd[f"c_{lid}"] = "crm.timeline.comment.list?" + urlencode({"filter[ENTITY_ID]": lid, "filter[ENTITY_TYPE]": "lead"})
                rb = cl.post(f"{wh}/batch.json", json={"halt": 0, "cmd": cmd})
                res = ((rb.json() or {}).get("result") or {}).get("result") or {}
                for l in chunk:
                    lid = str(l["ID"])
                    store[lid] = _build_rich_profile(lid, l, res.get(f"a_{lid}") or [], res.get(f"c_{lid}") or [])
                    newly_enriched += 1
                if newly_enriched > 0 and newly_enriched % 250 == 0:
                    save_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", store)
    except Exception as e:
        logger.warning(f"bitrix_enricher batch err: {e}")

    if newly_enriched > 0:
        save_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", store)

    vals = list(store.values())
    return {
        "ok": True,
        "total_listed": len(leads),
        "total_stored": len(store),
        "newly_enriched": newly_enriched,
        "with_email_body": sum(1 for v in vals if v.get("email_body_len", 0) > 20),
        "with_company_or_post": sum(1 for v in vals if v.get("company") or v.get("post")),
        "with_lead_comments": sum(1 for v in vals if v.get("lead_comments")),
        "with_timeline_comments": sum(1 for v in vals if v.get("timeline_comments")),
        "with_gov_med_domain": sum(1 for v in vals if v.get("is_gov_med_domain")),
        "with_exhib_spam": sum(1 for v in vals if v.get("is_exhib_spam")),
        "elapsed_sec": round(time.time() - t0, 2),
    }
