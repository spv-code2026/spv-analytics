import os
import re
import csv
import io
import json
import time
import hashlib
import logging
from datetime import datetime, timedelta
from urllib.parse import urlencode

import httpx

from app.database import (
    Event, MangoCall, SiteTouch,
    load_compressed_snapshot, save_compressed_snapshot,
)

logger = logging.getLogger("ma_bitrix_crm_sync")
_RECENT_WRITE_TS = {}

BITRIX_MA_FIELDS = [
    {"field": "MA_EQUIPMENT", "xml_id": "MA_EQUIPMENT", "label": "Оборудование / Интерес (AI)", "type": "string", "sort": 510},
    {"field": "MA_INTENT", "xml_id": "MA_INTENT", "label": "Тип обращения (AI)", "type": "string", "sort": 520},
    {"field": "MA_REGION", "xml_id": "MA_REGION", "label": "Город / Регион (AI)", "type": "string", "sort": 530},
    {"field": "MA_ORG", "xml_id": "MA_ORG", "label": "Организация / Почта (AI)", "type": "string", "sort": 540},
    {"field": "MA_CALL_SEC", "xml_id": "MA_CALL_SEC", "label": "Длительность звонка Mango (сек)", "type": "integer", "sort": 550},
    {"field": "MA_CALL_TEXT", "xml_id": "MA_CALL_TEXT", "label": "Расшифровка звонка (AI)", "type": "string", "sort": 555},
    {"field": "MA_AI_SCORE", "xml_id": "MA_AI_SCORE", "label": "AI Прогноз целевого (%)", "type": "integer", "sort": 560},
    {"field": "MA_AI_VERDICT", "xml_id": "MA_AI_VERDICT", "label": "Вердикт и факторы ИИ", "type": "string", "sort": 570},
]

EQUIPMENT_PATTERNS = [
    ("Маммограф", re.compile(r"(маммограф|mammo|giotto|planmed|senographe|pinkview|амико\s*маммо)", re.I)),
    ("Рентген-трубка / Излучатель", re.compile(r"(рентген\w*\s*трубк|трубк\w*\s*(кт|рентген|cx|сх|toshiba|varex|dunlee|siemens)|схв-500|излучател)", re.I)),
    ("Рентген-аппарат / Флюорограф", re.compile(r"(рентген|drgem|dxr|флюорограф|телеуправля|палатный\s*рентген|c-дуг|с-дуг|ангиограф)", re.I)),
    ("КТ / МРТ томограф", re.compile(r"(\bкт\b|\bмскт\b|\bмрт\b|компьютерн\w*\s+томограф|магнитно-резонанс)", re.I)),
    ("ОКТ / Офтальмология", re.compile(r"(\bокт\b|\boct\b|huvitz|hrk|щелев\w*\s+ламп|авторефрактометр|периметр|тонометр\s+глаз|фундус|офтальмолог)", re.I)),
    ("Инжектор / Болюс", re.compile(r"(инжектор|sinopower|болюс|шприц-инжектор|колб\w*\s+для\s+инжектор)", re.I)),
    ("УЗИ аппарат / Датчик", re.compile(r"(\bузи\b|ультразвук|датчик\w*\s+узи|mindray|sonoscape|logiq|voluson)", re.I)),
    ("Электрофизиология / Кардио", re.compile(r"(ensite|электрофизиолог|дефибриллятор|кардиограф|холтер|монитор\s+пациент)", re.I)),
    ("Эндоскопия / Хирургия", re.compile(r"(эндоскоп|лапароскоп|гастроскоп|колоноскоп|эхвч|коагулятор|наркоз|ивл)", re.I)),
    ("Денситометр / Стерилизация", re.compile(r"(денситометр|автоклав|стерилизатор|мойка\s+эндоскоп)", re.I)),
    ("Расходные материалы", re.compile(r"(жгут|бинт|подсумок|бахил|перчат|гель\s+узи|бумаг\w*\s+экг|кассет)", re.I)),
]

REGION_PATTERNS = [
    ("Москва / МО", re.compile(r"(москв|подмосков|московск\w*\s+обл|mosreg|химки|мытищи|подольск|балашиха|красногорск|одинцово|королев|люберцы)", re.I)),
    ("Санкт-Петербург / ЛО", re.compile(r"(санкт-петербург|петербург|\bспб\b|ленинградск\w*\s+обл|гатчина|выборг)", re.I)),
    ("Екатеринбург / Свердловская", re.compile(r"(екатеринбург|свердловск|нижний\s+тагил)", re.I)),
    ("Новосибирск", re.compile(r"(новосибирск)", re.I)),
    ("Казань / Татарстан", re.compile(r"(казань|татарстан|набережные\s+челны)", re.I)),
    ("Нижний Новгород", re.compile(r"(нижн\w+\s+новгород|нижегородск)", re.I)),
    ("Краснодар / Кубань", re.compile(r"(краснодар|сочи|новороссийск|анапа)", re.I)),
    ("Ростов-на-Дону", re.compile(r"(ростов-на-дону|ростовск)", re.I)),
    ("Самара / Тольятти", re.compile(r"(самар|тольятти)", re.I)),
    ("Челябинск", re.compile(r"(челябинск|магнитогорск)", re.I)),
    ("Уфа / Башкортостан", re.compile(r"(\bуфа\b|уфим|башкортостан|башкир)", re.I)),
    ("Воронеж", re.compile(r"(воронеж)", re.I)),
    ("Пермь", re.compile(r"(пермь|пермск)", re.I)),
    ("Волгоград", re.compile(r"(волгоград)", re.I)),
    ("Красноярск", re.compile(r"(красноярск)", re.I)),
    ("Саратов", re.compile(r"(саратов)", re.I)),
    ("Тюмень", re.compile(r"(тюмень|тюменск)", re.I)),
    ("Кемерово / Кузбасс", re.compile(r"(кемерово|кузбасс|новокузнецк)", re.I)),
    ("Псков", re.compile(r"(псков)", re.I)),
    ("Тамбов", re.compile(r"(тамбов)", re.I)),
    ("Иркутск", re.compile(r"(иркутск)", re.I)),
    ("Омск", re.compile(r"(\bомск)", re.I)),
    ("Ярославль", re.compile(r"(ярославл)", re.I)),
    ("Калининград", re.compile(r"(калининград)", re.I)),
    ("Дальний Восток", re.compile(r"(хабаровск|владивосток|приморск|сахалин|камчат|якутск|магадан|благовещенск)", re.I)),
    ("Крым / Севастополь", re.compile(r"(крым|симферополь|севастополь|ялта)", re.I)),
]

GOV_CLINIC_RE = re.compile(r"(гбуз|огбуз|гауз|кбуз|фгбу|фбуз|фмба|црб|ркб|одб|мкдоу|нии\b|больниц|госпиталь|диспансер|поликлиник|mosreg\.ru|\.gov\.ru|zdrav|ржд-?медицин)", re.I)
PRIV_CLINIC_RE = re.compile(r"(медцентр|медицинский\s+центр|частн\w+\s+клиник|стоматолог|\bооо\b.*(мед|клиник|здоров))", re.I)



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

def _get_wh() -> str:
    return (os.getenv("BITRIX24_INCOMING_WEBHOOK") or "").strip().rstrip("/")


def _phone_last10(v: str) -> str:
    d = re.sub(r"\D+", "", str(v or ""))
    if len(d) == 11 and d.startswith("8"):
        d = "7" + d[1:]
    return d[-10:] if len(d) >= 10 else ""


def _extract_phones_from_lead(lead_obj: dict) -> list:
    out = []
    seen = set()
    for p in (lead_obj.get("PHONE") or []):
        val = (p.get("VALUE") or "") if isinstance(p, dict) else str(p or "")
        p10 = _phone_last10(val)
        if p10 and p10 not in seen:
            seen.add(p10)
            out.append(p10)
    title = str(lead_obj.get("TITLE") or "")
    for m in re.findall(r"(?:\+?7|8)?[\s\-\(]*(\d{3})[\s\-\)]*(\d{3})[\s\-]*(\d{2})[\s\-]*(\d{2})", title):
        p10 = "".join(m)
        if len(p10) == 10 and p10 not in seen:
            seen.add(p10)
            out.append(p10)
    return out


def ensure_bitrix_lead_fields(db=None) -> dict:
    """Идемпотентно создаёт недостающие структурированные поля в карточке Лида Bitrix24."""
    wh = _get_wh()
    if not wh:
        return {}
    if db is not None:
        cached = load_compressed_snapshot(db, "bitrix_ma_field_map", "global", "latest", as_json=True)
        if isinstance(cached, dict) and len(cached) >= len(BITRIX_MA_FIELDS):
            return cached

    mapping = {}
    try:
        with httpx.Client(timeout=20) as cl:
            existing = cl.post(f"{wh}/crm.lead.userfield.list.json", json={}).json().get("result") or []
            by_xml = {}
            by_fn = {}
            for u in existing:
                fn = str(u.get("FIELD_NAME") or "")
                xml = str(u.get("XML_ID") or "")
                if xml:
                    by_xml[xml] = fn
                if fn:
                    by_fn[fn] = fn

            for spec in BITRIX_MA_FIELDS:
                xml = spec["xml_id"]
                expected_fn = f"UF_CRM_{spec['field']}"
                if xml in by_xml:
                    mapping[xml] = by_xml[xml]
                    continue
                if expected_fn in by_fn:
                    mapping[xml] = by_fn[expected_fn]
                    continue

                payload = {
                    "fields": {
                        "FIELD_NAME": spec["field"],
                        "XML_ID": xml,
                        "USER_TYPE_ID": spec["type"],
                        "SORT": spec["sort"],
                        "MULTIPLE": "N",
                        "MANDATORY": "N",
                        "SHOW_FILTER": "E",
                        "SHOW_IN_LIST": "Y",
                        "EDIT_IN_LIST": "Y",
                        "IS_SEARCHABLE": "Y",
                        "EDIT_FORM_LABEL": {"ru": spec["label"], "en": spec["field"]},
                        "LIST_COLUMN_LABEL": {"ru": spec["label"], "en": spec["field"]},
                        "LIST_FILTER_LABEL": {"ru": spec["label"], "en": spec["field"]},
                    }
                }
                r_add = cl.post(f"{wh}/crm.lead.userfield.add.json", json=payload)
                rj = r_add.json() or {}
                if r_add.status_code == 200 and rj.get("result"):
                    mapping[xml] = expected_fn
                    logger.info(f"Created Bitrix24 field {expected_fn} ({spec['label']})")
                else:
                    # Re-check if already exists by name
                    logger.warning(f"userfield.add {spec['field']} resp: {rj}")
                    mapping[xml] = expected_fn
    except Exception as e:
        logger.warning(f"ensure_bitrix_lead_fields err: {e}")

    if db is not None and len(mapping) >= len(BITRIX_MA_FIELDS):
        try:
            save_compressed_snapshot(db, "bitrix_ma_field_map", "global", "latest", mapping)
        except Exception:
            pass
    return mapping


def sync_mango_90d_phone_index(db, days_back: int = 90) -> dict:
    """Выгружает историю звонков Mango VPBX батчами по 30 дней и строит индекс по 10-значному телефону (без раскрытия ПД в логах)."""
    api_key = (os.getenv("MANGO_VPBX_API_KEY") or "").strip()
    api_salt = (os.getenv("MANGO_VPBX_API_SALT") or "").strip()
    if not api_key or not api_salt:
        return {"ok": False, "reason": "no_mango_keys"}

    t0 = time.time()
    phone_idx = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True)
    if not isinstance(phone_idx, dict):
        phone_idx = {}
    out_idx = load_compressed_snapshot(db, "mango_outgoing_index", "global", "latest", as_json=True)
    if not isinstance(out_idx, dict):
        out_idx = {}

    now_ts = int(time.time())
    total_rows = 0
    inbound_matched = 0
    seen_entry_ids = set()
    eid_to_item = {}
    for p10, arr in phone_idx.items():
        for item in (arr or []):
            if item.get("entry_id"):
                seen_entry_ids.add(item["entry_id"])
                eid_to_item[item["entry_id"]] = item

    try:
        with httpx.Client(timeout=25) as cl:
            # 30-day slices back to days_back
            offset = 0
            while offset < days_back:
                end_dt = now_ts - offset * 86400
                start_dt = now_ts - min(days_back, offset + 30) * 86400
                offset += 30
                req_json = json.dumps({
                    "date_from": str(start_dt),
                    "date_to": str(end_dt),
                    "fields": "records,start,finish,answer,from_extension,from_number,to_extension,to_number,disconnect_reason,line_number,entry_id",
                }, separators=(",", ":"))
                sign = hashlib.sha256(f"{api_key}{req_json}{api_salt}".encode("utf-8")).hexdigest()
                r1 = cl.post("https://app.mango-office.ru/vpbx/stats/request", data={"vpbx_api_key": api_key, "sign": sign, "json": req_json})
                if r1.status_code != 200:
                    continue
                key = (r1.json() or {}).get("key")
                if not key:
                    continue
                res_json = json.dumps({"key": key}, separators=(",", ":"))
                res_sign = hashlib.sha256(f"{api_key}{res_json}{api_salt}".encode("utf-8")).hexdigest()
                csv_text = ""
                for _ in range(8):
                    time.sleep(1.1)
                    r2 = cl.post("https://app.mango-office.ru/vpbx/stats/result", data={"vpbx_api_key": api_key, "sign": res_sign, "json": res_json})
                    if r2.status_code == 200 and r2.text.strip():
                        csv_text = r2.text
                        break
                    if r2.status_code == 204:
                        continue
                if not csv_text:
                    continue
                delim = ";" if ";" in csv_text.splitlines()[0] else ","
                for parts in csv.reader(io.StringIO(csv_text), delimiter=delim):
                    parts = [p.strip() for p in parts]
                    if len(parts) < 10 or parts[1].lower() == "start":
                        continue
                    total_rows += 1
                    # Фиксируем исходящие перезвоны менеджеров (from_extension есть, to_extension нет), чтобы знать, перезвонили ли на пропущенный 8-800
                    if parts[4] and not parts[6]:
                        to_p10 = _phone_last10(parts[7] if len(parts) > 7 else "")
                        if to_p10:
                            try:
                                out_st = int(float(parts[1] or 0))
                                if out_st > int(out_idx.get(to_p10) or 0):
                                    out_idx[to_p10] = out_st
                            except Exception:
                                pass
                        continue
                    line_digits = re.sub(r"\D+", "", parts[9] or "")
                    if "5591440" in line_digits:
                        continue
                    p10 = _phone_last10(parts[5])
                    if not p10:
                        continue
                    try:
                        st_t = float(parts[1] or 0)
                        fn_t = float(parts[2] or 0)
                        an_t = float(parts[3] or 0)
                    except Exception:
                        continue
                    talk_s = int(max(0, fn_t - an_t)) if an_t > 0 else 0
                    wait_s = int(max(0, (an_t - st_t) if an_t > 0 else (fn_t - st_t)))
                    rec_raw = re.sub(r"[\[\]\s]+", "", parts[0] or "")
                    rec_parts = [r for r in rec_raw.split(",") if len(r) > 10]
                    rec_id = rec_parts[0] if rec_parts else ""
                    eid = parts[10] if len(parts) > 10 and parts[10] else hashlib.md5(";".join(parts).encode()).hexdigest()
                    inbound_matched += 1
                    if eid in seen_entry_ids:
                        if rec_id and eid in eid_to_item and not eid_to_item[eid].get("recording_id"):
                            eid_to_item[eid]["recording_id"] = rec_id
                        continue
                    seen_entry_ids.add(eid)
                    bucket = phone_idx.setdefault(p10, [])
                    new_item = {
                        "entry_id": eid,
                        "recording_id": rec_id,
                        "ts": int(st_t),
                        "end_ts": int(fn_t or st_t),
                        "talk_sec": talk_s,
                        "wait_sec": wait_s,
                        "is_missed": 1 if talk_s == 0 else 0,
                        "is_target": 1 if talk_s >= 30 else 0,
                        "line": line_digits or "89000000000",
                    }
                    bucket.append(new_item)
                    eid_to_item[eid] = new_item
                    if len(bucket) > 10:
                        bucket.sort(key=lambda x: x["ts"], reverse=True)
                        phone_idx[p10] = bucket[:10]
    except Exception as e:
        logger.warning(f"sync_mango_90d_phone_index err: {e}")

    save_compressed_snapshot(db, "mango_phone_index", "global", "latest", phone_idx)
    save_compressed_snapshot(db, "mango_outgoing_index", "global", "latest", out_idx)
    return {
        "ok": True,
        "unique_phones": len(phone_idx),
        "total_csv_rows": total_rows,
        "inbound_calls": inbound_matched,
        "elapsed_sec": round(time.time() - t0, 2),
    }


def match_mango_for_lead(lead_phones: list, lead_dt: datetime, phone_idx: dict):
    """Ищет точный звонок Mango по 10-значному телефону и окну времени (±12 часов от создания лида)."""
    if not lead_phones or not phone_idx:
        return None
    best = None
    best_diff = 1e12
    lead_ts = (lead_dt - timedelta(hours=3)).timestamp() if lead_dt else None  # lead_dt in MSK, Mango ts in UTC
    for p10 in lead_phones:
        for call in (phone_idx.get(p10) or []):
            if lead_ts is None:
                if not best or call["talk_sec"] > best["talk_sec"]:
                    best = call
                continue
            diff = abs(call["ts"] - lead_ts)
            if diff <= 12 * 3600 and diff < best_diff:
                best_diff = diff
                best = call
        # fallback: any recent call from exact same phone
        if not best and phone_idx.get(p10):
            best = max(phone_idx[p10], key=lambda c: c["ts"])
    return best


def extract_structured_lead_info(title: str, prof: dict = None, mango_call: dict = None, source_id: str = "", call_transcript: str = "") -> dict:
    prof = prof or {}
    full_text = " ".join(p for p in [
        title or "",
        prof.get("company") or "",
        prof.get("post") or "",
        prof.get("name") or "",
        prof.get("email_subject") or "",
        prof.get("email_body") or "",
        prof.get("lead_comments") or "",
        call_transcript or "",
        " ".join(prof.get("email_domains") or []),
    ] if p).strip()

    eq_found = []
    for eq_name, pat in EQUIPMENT_PATTERNS:
        if pat.search(full_text):
            eq_found.append(eq_name)
    equipment = ", ".join(eq_found[:2]) if eq_found else ""

    low = full_text.lower()
    if prof.get("is_exhib_spam") or re.search(r"(стенд\b|выставк|приглашаем\s+вас\s+посетить|рассылк|ваканс|резюме|грузоперевоз|логистик)", low):
        intent = "Спам / Выставка / Рассылка"
    elif re.search(r"(ремонт|неисправ|выдает\s+ошиб|сервис|техобслуж|экспертиз\w*\s+тех|поломк|диагностик)", low):
        intent = "Сервис / Ремонт"
    elif re.search(r"(запчаст|трубк|датчик|колб|принадлежност|расходн|комплектующ)", low):
        intent = "Запчасти / Расходники"
    elif re.search(r"(тендер|аукцион|44-?фз|223-?фз|рзн|регистрацион\w+\s+удостоверен|закупк)", low):
        intent = "Госзакупка / Тендер"
    elif re.search(r"(запрос\s*кп|коммерческ\w+\s+предложен|купить|приобрест|поставк|стоимост|цена|прайс)", low):
        intent = "Запрос КП / Покупка"
    elif source_id == "CALL" or mango_call:
        intent = "Входящий звонок"
    else:
        intent = "Обращение / Консультация"

    region = ""
    for reg_name, rpat in REGION_PATTERNS:
        if rpat.search(full_text):
            region = reg_name
            break
    if not region:
        for ph in (prof.get("phones") or []):
            if ph.startswith(("495", "499", "498")):
                region = "Москва / МО (код тел.)"
                break
            if ph.startswith("812"):
                region = "Санкт-Петербург (код тел.)"
                break

    doms = prof.get("email_domains") or []
    org_parts = []
    if prof.get("company"):
        org_parts.append(prof["company"][:80])
    if prof.get("post"):
        org_parts.append(prof["post"][:60])
    if prof.get("is_gov_med_domain"):
        org_parts.append(f"Гос/Мед ({doms[0]})" if doms else "Гос/Мед домен")
    elif prof.get("is_corp_mail") and doms:
        org_parts.append(f"Корп. ({doms[0]})")
    elif prof.get("is_free_mail") and doms:
        org_parts.append(f"Беспл. ({doms[0]})")
    org_str = " · ".join(org_parts)[:180]

    clinic_type = ""
    if GOV_CLINIC_RE.search(full_text) or prof.get("is_gov_med_domain"):
        clinic_type = "91"  # Гос. клиника
    elif PRIV_CLINIC_RE.search(full_text):
        clinic_type = "92"  # Частная клиника

    return {
        "equipment": equipment[:180],
        "intent": intent[:120],
        "region": region[:100],
        "org": org_str,
        "clinic_type": clinic_type,
        "call_sec": int(mango_call["talk_sec"]) if mango_call else None,
    }


def sync_enriched_leads_to_bitrix(db, limit: int = 120, dry_run: bool = False) -> dict:
    """Дозаполняет в карточках Лидов Bitrix24 недостающие аналитические, Mango и AI-поля (не затирая ручные данные)."""
    t0 = time.time()
    wh = _get_wh()
    if not wh:
        return {"ok": False, "error": "no_webhook"}

    fmap = ensure_bitrix_lead_fields(db)
    rich_map = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True) or {}
    phone_idx = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True) or {}
    from app.call_transcriber import load_transcript_store, match_transcript_for_lead
    tr_store = load_transcript_store(db)

    from app.local_ai import get_ml_bundle, predict_lead_records_with_ai, _parse_ev_dt
    bundle = get_ml_bundle(db)

    select_cols = [
        "ID", "TITLE", "STATUS_ID", "SOURCE_ID", "DATE_CREATE", "PHONE", "EMAIL",
        "UTM_SOURCE", "UTM_MEDIUM", "UTM_CAMPAIGN", "UTM_TERM",
        "UF_CRM_1773742413389", "UF_CRM_YA_CID", "UF_CRM_1794400452",
        "UF_CRM_MGO_CC_CREATE", "UF_CRM_MGO_CC_END", "UF_CRM_MGO_CC_RESULT", "UF_CRM_MGO_CC_ENTRY_POINT",
    ] + list(fmap.values())

    leads = []
    start = 0
    with httpx.Client(timeout=25) as cl:
        while len(leads) < limit:
            r = cl.post(f"{wh}/crm.lead.list.json", json={
                "order": {"ID": "DESC"},
                "select": select_cols,
                "start": start,
            })
            if r.status_code != 200:
                break
            d = r.json() or {}
            b = d.get("result") or []
            if not b:
                break
            leads.extend(b)
            if d.get("next") is None:
                break
            start = int(d["next"])
    leads = leads[:limit]

    # Prepare records for ML scoring
    ml_recs = []
    lead_meta = []
    for l in leads:
        lid = str(l.get("ID") or "")
        prof = rich_map.get(lid) or {}
        phones = _extract_phones_from_lead(l)
        if phones and not prof.get("phones"):
            prof = dict(prof)
            prof["phones"] = phones
        dt = _parse_ev_dt(str(l.get("DATE_CREATE") or "")[:19].replace("T", " "))
        m_call = match_mango_for_lead(phones, dt, phone_idx)
        tr_rec = match_transcript_for_lead(tr_store, phones=phones, lead_dt=dt, m_call=m_call)
        tr_summary = (tr_rec or {}).get("summary") or ""
        tr_text = (tr_rec or {}).get("text") or ""
        info = extract_structured_lead_info(l.get("TITLE") or "", prof=prof, mango_call=m_call, source_id=l.get("SOURCE_ID") or "", call_transcript=tr_text)
        info["call_summary"] = tr_summary
        ml_recs.append({
            "lid": lid,
            "text": f"{l.get('TITLE') or ''} {l.get('UTM_TERM') or ''} {l.get('UTM_CAMPAIGN') or ''}".strip(),
            "channel": l.get("SOURCE_ID") or "",
            "has_utm": bool(l.get("UTM_CAMPAIGN") or l.get("UTM_TERM")),
            "yclid": l.get("UF_CRM_1794400452") or "",
            "client_id": l.get("UF_CRM_YA_CID") or "",
            "dt": dt,
        })
        lead_meta.append((l, prof, m_call, info))

    preds = predict_lead_records_with_ai(db, bundle, ml_recs) if (bundle and ml_recs) else [{"prob": 0.5, "pred": 0, "threshold": 0.41} for _ in ml_recs]

    updates = []
    stats = {"checked": len(leads), "updated": 0, "filled_mango": 0, "filled_clinic": 0, "filled_ai": 0}
    for (l, prof, m_call, info), pr in zip(lead_meta, preds):
        lid = str(l.get("ID") or "")
        if _is_test_crm_title(l.get("TITLE") or ""):
            continue
        upd = {}
        if info["equipment"] and not l.get(fmap.get("MA_EQUIPMENT", "")):
            upd[fmap["MA_EQUIPMENT"]] = info["equipment"]
        cur_intent = str(l.get(fmap.get("MA_INTENT", "")) or "")
        if info["intent"] and (not cur_intent or (cur_intent == "Входящий звонок" and info["intent"] != "Входящий звонок")):
            upd[fmap["MA_INTENT"]] = info["intent"]
        if info["region"] and not l.get(fmap.get("MA_REGION", "")):
            upd[fmap["MA_REGION"]] = info["region"]
        if info["org"] and not l.get(fmap.get("MA_ORG", "")):
            upd[fmap["MA_ORG"]] = info["org"]
        if info["call_sec"] is not None and not l.get(fmap.get("MA_CALL_SEC", "")):
            upd[fmap["MA_CALL_SEC"]] = info["call_sec"]
        if info.get("call_summary") and fmap.get("MA_CALL_TEXT") and not l.get(fmap["MA_CALL_TEXT"]):
            upd[fmap["MA_CALL_TEXT"]] = info["call_summary"]
        if info["clinic_type"] and not l.get("UF_CRM_1773742413389"):
            upd["UF_CRM_1773742413389"] = info["clinic_type"]
            stats["filled_clinic"] += 1

        if m_call and not l.get("UF_CRM_MGO_CC_RESULT"):
            ts_s = datetime.fromtimestamp(m_call["ts"] + 3 * 3600).strftime("%Y-%m-%dT%H:%M:%S+03:00")
            te_s = datetime.fromtimestamp(m_call["end_ts"] + 3 * 3600).strftime("%Y-%m-%dT%H:%M:%S+03:00")
            upd["UF_CRM_MGO_CC_CREATE"] = ts_s
            upd["UF_CRM_MGO_CC_END"] = te_s
            upd["UF_CRM_MGO_CC_ENTRY_POINT"] = m_call["line"]
            upd["UF_CRM_MGO_CC_RESULT"] = (
                f"Целевой разговор ({m_call['talk_sec']}с)" if m_call["is_target"]
                else ("Пропущен (0с)" if m_call["is_missed"] else f"Короткий ({m_call['talk_sec']}с)")
            )
            stats["filled_mango"] += 1

        pct = int(round(pr["prob"] * 100))
        th_pct = int(round(pr["threshold"] * 100))
        lbl = "Целевой" if pct >= max(55, th_pct + 10) else ("Риск брака" if pct < th_pct else "Средний")
        verdict = f"{lbl} ({pct}%) | {info['intent']}"
        if info["equipment"]:
            verdict += f" | {info['equipment']}"
        if info["region"]:
            verdict += f" | {info['region']}"
        verdict = verdict[:240]

        if not l.get(fmap.get("MA_AI_SCORE", "")) and l.get(fmap.get("MA_AI_SCORE", "")) != 0:
            upd[fmap["MA_AI_SCORE"]] = pct
            upd[fmap["MA_AI_VERDICT"]] = verdict
            stats["filled_ai"] += 1

        if upd:
            updates.append((lid, upd))

    if updates and not dry_run:
        with httpx.Client(timeout=30) as cl:
            for i in range(0, len(updates), 25):
                chunk = updates[i:i + 25]
                cmd = {}
                for lid, upd in chunk:
                    params = {"id": lid}
                    for fk, fv in upd.items():
                        params[f"fields[{fk}]"] = fv
                    cmd[f"u_{lid}"] = "crm.lead.update?" + urlencode(params)
                rb = cl.post(f"{wh}/batch.json", json={"halt": 0, "cmd": cmd})
                r_ok = ((rb.json() or {}).get("result") or {}).get("result") or {}
                stats["updated"] += sum(1 for v in r_ok.values() if v)

    stats["pending_updates"] = len(updates)
    stats["elapsed_sec"] = round(time.time() - t0, 2)
    stats["fields_created"] = fmap
    return stats


def sync_single_lead_to_bitrix(db, lead_id: str, lead_obj: dict = None, prof: dict = None) -> dict:
    """Мгновенно дозаполняет 1 лид в Bitrix24 (при вебхуке ONCRMLEADADD/UPDATE)."""
    wh = _get_wh()
    lid = str(lead_id or "").strip()
    if not wh or not lid:
        return {"ok": False}
    try:
        if lead_obj is None:
            with httpx.Client(timeout=12) as cl:
                r = cl.get(f"{wh}/crm.lead.get.json", params={"id": lid})
                if r.status_code != 200:
                    return {"ok": False}
                lead_obj = (r.json() or {}).get("result") or {}
        if not lead_obj or _is_test_crm_title(lead_obj.get("TITLE") or ""):
            return {"ok": False, "skipped": "test_or_empty"}

        fmap = ensure_bitrix_lead_fields(db)
        if prof is None:
            rich_map = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True) or {}
            prof = rich_map.get(lid) or {}
        phone_idx = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True) or {}
        phones = _extract_phones_from_lead(lead_obj)
        if phones and not prof.get("phones"):
            prof = dict(prof)
            prof["phones"] = phones

        from app.local_ai import get_ml_bundle, predict_lead_records_with_ai, _parse_ev_dt
        dt = _parse_ev_dt(str(lead_obj.get("DATE_CREATE") or "")[:19].replace("T", " "))
        m_call = match_mango_for_lead(phones, dt, phone_idx)
        from app.call_transcriber import transcribe_call_for_lead
        tr_rec = transcribe_call_for_lead(db, phones=phones, lead_dt=dt, m_call=m_call, phone_idx=phone_idx)
        tr_summary = (tr_rec or {}).get("summary") or ""
        tr_text = (tr_rec or {}).get("text") or ""
        info = extract_structured_lead_info(lead_obj.get("TITLE") or "", prof=prof, mango_call=m_call, source_id=lead_obj.get("SOURCE_ID") or "", call_transcript=tr_text)
        info["call_summary"] = tr_summary

        bundle = get_ml_bundle(db)
        pr = {"prob": 0.5, "pred": 0, "threshold": 0.41}
        if bundle:
            rec = [{
                "lid": lid,
                "text": f"{lead_obj.get('TITLE') or ''} {lead_obj.get('UTM_TERM') or ''} {lead_obj.get('UTM_CAMPAIGN') or ''}".strip(),
                "channel": lead_obj.get("SOURCE_ID") or "",
                "has_utm": bool(lead_obj.get("UTM_CAMPAIGN") or lead_obj.get("UTM_TERM")),
                "yclid": lead_obj.get("UF_CRM_1794400452") or "",
                "client_id": lead_obj.get("UF_CRM_YA_CID") or "",
                "dt": dt,
            }]
            pr = (predict_lead_records_with_ai(db, bundle, rec) or [pr])[0]

        upd = {}
        if info["equipment"] and not lead_obj.get(fmap.get("MA_EQUIPMENT", "")):
            upd[fmap["MA_EQUIPMENT"]] = info["equipment"]
        if info["intent"]:
            upd[fmap["MA_INTENT"]] = info["intent"]
        if info["region"] and not lead_obj.get(fmap.get("MA_REGION", "")):
            upd[fmap["MA_REGION"]] = info["region"]
        if info["org"] and not lead_obj.get(fmap.get("MA_ORG", "")):
            upd[fmap["MA_ORG"]] = info["org"]
        if info["call_sec"] is not None:
            upd[fmap["MA_CALL_SEC"]] = info["call_sec"]
        if info.get("call_summary") and fmap.get("MA_CALL_TEXT"):
            upd[fmap["MA_CALL_TEXT"]] = info["call_summary"]
        if info["clinic_type"] and not lead_obj.get("UF_CRM_1773742413389"):
            upd["UF_CRM_1773742413389"] = info["clinic_type"]
        if m_call and not lead_obj.get("UF_CRM_MGO_CC_RESULT"):
            upd["UF_CRM_MGO_CC_CREATE"] = datetime.fromtimestamp(m_call["ts"] + 3 * 3600).strftime("%Y-%m-%dT%H:%M:%S+03:00")
            upd["UF_CRM_MGO_CC_END"] = datetime.fromtimestamp(m_call["end_ts"] + 3 * 3600).strftime("%Y-%m-%dT%H:%M:%S+03:00")
            upd["UF_CRM_MGO_CC_ENTRY_POINT"] = m_call["line"]
            upd["UF_CRM_MGO_CC_RESULT"] = f"Целевой ({m_call['talk_sec']}с)" if m_call["is_target"] else ("Пропущен (0с)" if m_call["is_missed"] else f"Короткий ({m_call['talk_sec']}с)")

        now_ts = time.time()
        if (now_ts - float(_RECENT_WRITE_TS.get(lid) or 0.0)) < 60.0 and lead_obj.get(fmap.get("MA_AI_SCORE", "")) not in (None, ""):
            return {"ok": True, "skipped": "cooldown"}

        pct = int(round(pr["prob"] * 100))
        th_pct = int(round(pr["threshold"] * 100))
        lbl = "Целевой" if pct >= max(55, th_pct + 10) else ("Риск брака" if pct < th_pct else "Средний")
        verdict = (f"{lbl} ({pct}%) | {info['intent']}" + (f" | {info['equipment']}" if info["equipment"] else ""))[:240]

        cur_score = lead_obj.get(fmap["MA_AI_SCORE"])
        cur_verd = str(lead_obj.get(fmap["MA_AI_VERDICT"]) or "")
        if str(cur_score) != str(pct) or cur_verd != verdict:
            upd[fmap["MA_AI_SCORE"]] = pct
            upd[fmap["MA_AI_VERDICT"]] = verdict

        # Strict diff check against lead_obj to break webhook update loops completely
        final_upd = {}
        for fk, fv in upd.items():
            if str(lead_obj.get(fk) if lead_obj.get(fk) is not None else "") != str(fv):
                final_upd[fk] = fv
        if not final_upd:
            return {"ok": True, "skipped": "no_diff", "ai_score": pct}

        _RECENT_WRITE_TS[lid] = now_ts
        with httpx.Client(timeout=12) as cl:
            cl.post(f"{wh}/crm.lead.update.json", json={"id": lid, "fields": final_upd})
        return {"ok": True, "updated_fields": list(final_upd.keys()), "ai_score": pct}
    except Exception as e:
        logger.debug(f"sync_single_lead_to_bitrix #{lid} err: {e}")
        return {"ok": False}


def configure_bitrix_lead_card_layout(db=None) -> dict:
    """Добавляет секцию 'AI-аналитика и автосбор (MA)' с полями UF_CRM_MA_* в общую карточку Лида Bitrix24 (scope=C)."""
    wh = _get_wh()
    if not wh:
        return {"ok": False, "error": "no_webhook"}
    fmap = ensure_bitrix_lead_fields(db)
    ma_fields = [
        fmap.get("MA_AI_SCORE", "UF_CRM_MA_AI_SCORE"),
        fmap.get("MA_AI_VERDICT", "UF_CRM_MA_AI_VERDICT"),
        fmap.get("MA_EQUIPMENT", "UF_CRM_MA_EQUIPMENT"),
        fmap.get("MA_INTENT", "UF_CRM_MA_INTENT"),
        fmap.get("MA_REGION", "UF_CRM_MA_REGION"),
        fmap.get("MA_ORG", "UF_CRM_MA_ORG"),
        fmap.get("MA_CALL_SEC", "UF_CRM_MA_CALL_SEC"),
        fmap.get("MA_CALL_TEXT", "UF_CRM_MA_CALL_TEXT"),
        "UF_CRM_1773742413389",
    ]
    try:
        with httpx.Client(timeout=20) as cl:
            rg = cl.post(f"{wh}/crm.lead.details.configuration.get.json", json={"scope": "C"})
            cfg = (rg.json() or {}).get("result") or []
            if not isinstance(cfg, list) or not cfg:
                return {"ok": False, "error": "empty_config"}

            # Collect already visible field names across all sections
            present = set()
            target_sec = None
            for sec in cfg:
                if sec.get("name") == "section_ma_ai":
                    target_sec = sec
                for el in (sec.get("elements") or []):
                    if el.get("name"):
                        present.add(el["name"])

            missing = [fn for fn in ma_fields if fn and fn not in present]
            if not missing and target_sec is not None:
                return {"ok": True, "already_configured": True, "sections": len(cfg)}

            if target_sec is None:
                new_els = [{"name": fn, "optionFlags": "1"} for fn in missing]
                if not new_els:
                    new_els = [{"name": fn, "optionFlags": "1"} for fn in ma_fields if fn]
                sec_obj = {
                    "name": "section_ma_ai",
                    "title": "AI-аналитика и автосбор (MA)",
                    "type": "section",
                    "elements": new_els,
                }
                # Put right after first main section
                cfg.insert(min(1, len(cfg)), sec_obj)
            else:
                for fn in missing:
                    target_sec.setdefault("elements", []).append({"name": fn, "optionFlags": "1"})

            rs = cl.post(f"{wh}/crm.lead.details.configuration.set.json", json={
                "scope": "C",
                "data": cfg,
                "extras": {"force": "Y"},
            })
            rj = rs.json() or {}
            return {"ok": bool(rs.status_code == 200 and rj.get("result")), "added": missing, "resp": rj}
    except Exception as e:
        logger.warning(f"configure_bitrix_lead_card_layout err: {e}")
        return {"ok": False, "error": str(e)}
