import os
import csv
import io
import json
import time
import hmac
import hashlib
import logging
import re
from urllib.parse import urlparse, unquote
from datetime import datetime, timedelta
import httpx
from sqlalchemy import or_
from app.database import MangoCall, SiteTouch, Event, DirectStat, load_compressed_snapshot

logger = logging.getLogger("ma_calltracking")

_GOAL_CACHE = {}
_GOAL_CACHE_TTL = 900

_RU_ABC_REGIONS = {
    "495": "Москва", "499": "Москва", "498": "Московская обл.", "496": "Московская обл.",
    "812": "Санкт-Петербург", "813": "Ленинградская обл.",
    "383": "Новосибирск", "343": "Екатеринбург", "843": "Казань", "831": "Нижний Новгород",
    "863": "Ростов-на-Дону", "861": "Краснодар", "862": "Сочи", "351": "Челябинск",
    "846": "Самара", "848": "Тольятти", "342": "Пермь", "347": "Уфа", "391": "Красноярск",
    "473": "Воронеж", "381": "Омск", "844": "Волгоград", "345": "Тюмень", "845": "Саратов",
    "395": "Иркутск", "382": "Томск", "384": "Кемерово", "385": "Барнаул", "421": "Хабаровск",
    "423": "Владивосток", "401": "Калининград", "485": "Ярославль", "482": "Тверь",
    "487": "Тула", "491": "Рязань", "492": "Владимир", "484": "Калуга", "493": "Иваново",
    "472": "Белгород", "474": "Липецк", "471": "Курск", "486": "Орёл", "483": "Брянск",
    "481": "Смоленск", "475": "Тамбов", "841": "Пенза", "842": "Ульяновск",
    "833": "Киров", "835": "Чебоксары", "836": "Йошкар-Ола", "834": "Саранск",
    "851": "Астрахань", "865": "Ставрополь", "867": "Владикавказ", "872": "Махачкала",
    "352": "Курган", "353": "Оренбург", "341": "Ижевск", "346": "ХМАО (Сургут)",
    "349": "ЯНАО", "815": "Мурманск", "814": "Петрозаводск", "817": "Вологда",
    "818": "Архангельск", "821": "Сыктывкар", "820": "Череповец", "869": "Севастополь",
    "365": "Крым", "879": "КМВ",
}


def _norm_source_key(src_name: str) -> str:
    s = (src_name or "").strip().lower()
    if "реклам" in s or "ad traffic" in s or "директ" in s:
        return "direct"
    if "поиск" in s or "search engine" in s or "seo" in s:
        return "seo"
    if "прям" in s or "direct traffic" in s:
        return "direct_visit"
    if "ссыл" in s or "link traffic" in s or "переход" in s:
        return "referral"
    if "соц" in s or "social" in s:
        return "social"
    return "other"


def _norm_phone_digits(v: str) -> str:
    d = re.sub(r"\D+", "", str(v or ""))
    if len(d) == 11 and d.startswith("8"):
        d = "7" + d[1:]
    return d


def _phone_last10(v: str) -> str:
    d = re.sub(r"\D+", "", str(v or ""))
    if len(d) == 11 and d[0] in ("7", "8"):
        return d[1:]
    if len(d) >= 10:
        return d[-10:]
    return ""


def _mask_phone(v: str) -> str:
    d = _norm_phone_digits(v)
    if len(d) >= 10:
        return f"+7***{d[-4:]}"
    return (v or "")[:32]


def _display_phone(v: str) -> str:
    p10 = _phone_last10(v)
    if len(p10) == 10:
        return f"+7 ({p10[:3]}) {p10[3:6]}-{p10[6:8]}-{p10[8:10]}"
    return str(v or "—")


def _ru_phone_region(v: str) -> str:
    p10 = _phone_last10(v)
    if len(p10) != 10:
        return "Не определён"
    code = p10[:3]
    if code in _RU_ABC_REGIONS:
        return _RU_ABC_REGIONS[code]
    if code.startswith("9"):
        if code in ("903", "905", "906", "909", "960", "961", "962", "963", "964", "965", "966", "967", "968"):
            return "Мобильный РФ (Билайн)"
        if code in ("910", "911", "912", "913", "914", "915", "916", "917", "918", "919", "980", "981", "982", "983", "984", "985", "986", "987", "988", "989"):
            return "Мобильный РФ (МТС)"
        if code in ("920", "921", "922", "923", "924", "925", "926", "927", "928", "929", "930", "931", "932", "933", "934", "936", "937", "938", "939", "999"):
            return "Мобильный РФ (МегаФон)"
        if code in ("900", "901", "902", "904", "908", "950", "951", "952", "953", "958", "977", "991", "992", "993", "994", "995", "996"):
            return "Мобильный РФ (Т2/Yota)"
        return "Мобильный РФ"
    if code.startswith(("3", "4", "8")):
        return f"Регион (код {code})"
    return f"Код {code}"


def _classify_line(line_raw: str) -> str:
    d = _norm_phone_digits(line_raw)
    if "8006002472" in d or "6002472" in d or d == "67913400194584":
        return "+7 (900) 000-00-00"
    if "4952602472" in d or "2602472" in d:
        return "+7-495 (архив пула)"
    if len(d) >= 10:
        return _display_phone(d)
    return d or "+7 (900) 000-00-00"


def _is_line_800(line_raw: str) -> bool:
    d = _norm_phone_digits(line_raw)
    return ("8006002472" in d or "6002472" in d or d == "67913400194584" or not d)


def extract_utm_from_text_blob(text: str) -> dict:
    res = {"utm_source": "", "utm_medium": "", "utm_campaign": "", "utm_content": "", "utm_term": "", "yclid": ""}
    if not text:
        return res
    for k in list(res.keys()):
        m = re.search(rf"(?:[?&\s]|^){k}=([^&\s<>]+)", text, re.I)
        if m:
            try:
                res[k] = unquote(m.group(1)).strip().strip(chr(34) + chr(39))[:250]
            except Exception:
                res[k] = m.group(1).strip().strip(chr(34) + chr(39))[:250]
    return res


def discover_metrika_call_goals(counter_id: str, token: str) -> dict:
    env_ov = {
        "messenger": (os.getenv("METRIKA_MESSENGER_GOAL_ID") or "461618697").strip(),
        "phone_copied": (os.getenv("METRIKA_PHONE_COPIED_GOAL_ID") or "").strip(),
        "calls_all": (os.getenv("METRIKA_MANGO_ALL_GOAL_ID") or "").strip(),
        "calls_target": (os.getenv("METRIKA_MANGO_TARGET_GOAL_ID") or "").strip(),
        "calls_missed": (os.getenv("METRIKA_MANGO_MISSED_GOAL_ID") or "").strip(),
    }
    if not counter_id or not token:
        return env_ov

    now = time.time()
    cached = _GOAL_CACHE.get(counter_id)
    if cached and (now - cached[0]) < _GOAL_CACHE_TTL:
        out = dict(cached[1])
        for k, v in env_ov.items():
            if v:
                out[k] = v
        return out

    found = {"messenger": "461618697", "phone_copied": "", "calls_all": "", "calls_target": "", "calls_missed": ""}
    try:
        with httpx.Client(timeout=12) as cl:
            r = cl.get(
                f"https://api-metrika.yandex.net/management/v1/counter/{counter_id}/goals",
                headers={"Authorization": f"OAuth {token}"},
            )
            if r.status_code == 200:
                goals = r.json().get("goals") or []
                for g in goals:
                    gid = str(g.get("id") or "")
                    name = (g.get("name") or "").lower()
                    conds = " ".join(str((c or {}).get("url") or "") for c in (g.get("conditions") or [])).lower()
                    if gid == "461618697" or "мессенджер" in name:
                        found["messenger"] = gid
                    elif "phonecopied" in conds or "копирование телефона" in name:
                        found["phone_copied"] = gid
                    elif any(w in name for w in ("mango", "манго", "коллтрекинг", "звонок", "звонк", "calltracking")):
                        if any(w in name for w in ("пропущ", "неотвеч", "missed")):
                            if not found["calls_missed"]:
                                found["calls_missed"] = gid
                        elif any(w in name for w in ("целев", "уникал", "качеств", "30", "target")):
                            if not found["calls_target"]:
                                found["calls_target"] = gid
                        else:
                            if not found["calls_all"]:
                                found["calls_all"] = gid
    except Exception as e:
        logger.debug(f"discover_metrika_call_goals err: {e}")

    _GOAL_CACHE[counter_id] = (now, found)
    out = dict(found)
    for k, v in env_ov.items():
        if v:
            out[k] = v
    return out


def _fetch_metrika_goal_by_dim(counter_id: str, token: str, date1: str, date2: str, dimension: str, goal_ids: list) -> dict:
    clean_ids = [str(g).strip() for g in goal_ids if str(g).strip().isdigit()]
    if not counter_id or not token or not clean_ids:
        return {}
    metrics = ",".join([f"ym:s:goal{g}reaches" for g in clean_ids])
    try:
        with httpx.Client(timeout=15) as cl:
            r = cl.get(
                "https://api-metrika.yandex.net/stat/v1/data",
                headers={"Authorization": f"OAuth {token}"},
                params={
                    "ids": counter_id,
                    "dimensions": dimension,
                    "metrics": metrics,
                    "date1": date1 or "2025-01-01",
                    "date2": date2 or "today",
                    "limit": 100,
                },
            )
            if r.status_code != 200:
                return {}
            rows = r.json().get("data") or []
            out = {}
            for row in rows:
                dims = row.get("dimensions") or []
                dim_val = str((dims[0] or {}).get("name") or "").strip() if dims else ""
                mets = row.get("metrics") or []
                out[dim_val] = {clean_ids[i]: int(round(mets[i] or 0)) for i in range(min(len(clean_ids), len(mets)))}
            return out
    except Exception as e:
        logger.debug(f"metrika call goals dim={dimension} err: {e}")
        return {}


def _db_mango_counts_by_key(date1: str, date2: str):
    from app.database import SessionLocal
    db = SessionLocal()
    by_channel = {}
    by_path = {}
    try:
        q = db.query(MangoCall)
        if date1 and date1 != "2025-01-01":
            try:
                q = q.filter(MangoCall.call_time >= datetime.strptime(date1[:10], "%Y-%m-%d") - timedelta(hours=3))
            except Exception:
                pass
        if date2 and date2 != "today":
            try:
                q = q.filter(MangoCall.call_time <= datetime.strptime(date2[:10], "%Y-%m-%d") + timedelta(days=1))
            except Exception:
                pass
        for c in q.all():
            ch = (c.channel or "").lower()
            if not ch:
                if c.yclid or "yandex" in (c.utm_source or "").lower() or "cpc" in (c.utm_medium or "").lower():
                    ch = "direct"
                elif (c.utm_medium or "").lower() == "organic" or (c.utm_campaign or "") == "seo_organic":
                    ch = "seo"
                elif (c.utm_medium or "").lower() == "referral":
                    ch = "referral"
                else:
                    ch = "direct_visit"
            b = by_channel.setdefault(ch, {"total": 0, "target": 0, "missed": 0})
            b["total"] += 1
            if c.is_target:
                b["target"] += 1
            if c.is_missed:
                b["missed"] += 1

            if c.landing_url:
                try:
                    pth = urlparse(c.landing_url).path or "/"
                except Exception:
                    pth = c.landing_url
                pb = by_path.setdefault(pth, {"total": 0, "target": 0, "missed": 0})
                pb["total"] += 1
                if c.is_target:
                    pb["target"] += 1
                if c.is_missed:
                    pb["missed"] += 1
    except Exception as e:
        logger.debug(f"_db_mango_counts_by_key err: {e}")
    finally:
        db.close()
    return by_channel, by_path


def enrich_entry_rows_with_calls(counter_id: str, token: str, date1: str, date2: str, entry_rows: list) -> list:
    if not entry_rows:
        return entry_rows
    goals = discover_metrika_call_goals(counter_id, token)
    gids = [goals.get("messenger"), goals.get("phone_copied"), goals.get("calls_all"), goals.get("calls_target"), goals.get("calls_missed")]
    dim_map = _fetch_metrika_goal_by_dim(counter_id, token, date1, date2, "ym:s:lastsignTrafficSource", gids)

    by_k_goals = {}
    for raw_dim, vals in dim_map.items():
        k = _norm_source_key(raw_dim)
        bk = by_k_goals.setdefault(k, {})
        for gid, cnt in vals.items():
            bk[gid] = bk.get(gid, 0) + cnt

    db_ch, _ = _db_mango_counts_by_key(date1, date2)

    for row in entry_rows:
        rk = row.get("key") or _norm_source_key(row.get("source") or "")
        gv = by_k_goals.get(rk, {})
        msg_cnt = int(gv.get(goals.get("messenger"), 0) or 0)
        pc_cnt = int(gv.get(goals.get("phone_copied"), 0) or 0)
        m_all = int(gv.get(goals.get("calls_all"), 0) or 0)
        m_tgt = int(gv.get(goals.get("calls_target"), 0) or 0)
        m_mis = int(gv.get(goals.get("calls_missed"), 0) or 0)

        dbc = db_ch.get(rk, {"total": 0, "target": 0, "missed": 0})
        calls_total = max(m_all, m_tgt + m_mis, dbc["total"])
        calls_target = max(m_tgt, dbc["target"])
        calls_missed = max(m_mis, dbc["missed"])

        row["messenger_clicks"] = msg_cnt
        row["phone_copied"] = pc_cnt
        row["calls_total"] = calls_total
        row["calls_target"] = calls_target
        row["calls_missed"] = calls_missed

        base_actions = (
            int(row.get("email_total", 0) or 0)
            + int(row.get("phone_click", 0) or 0)
            + int(row.get("form_kp", 0) or 0)
            + int(row.get("form_consult", 0) or 0)
            + msg_cnt
            + calls_total
        )
        row["actions_total"] = max(int(row.get("actions_total", 0) or 0), base_actions)
        vis = int(row.get("visits", 0) or 0)
        row["conv_pct"] = round(row["actions_total"] / vis * 100, 1) if vis > 0 else 0.0
    return entry_rows


def enrich_landing_rows_with_calls(counter_id: str, token: str, date1: str, date2: str, landing_rows: list) -> list:
    if not landing_rows:
        return landing_rows
    goals = discover_metrika_call_goals(counter_id, token)
    gids = [goals.get("messenger"), goals.get("phone_copied"), goals.get("calls_all"), goals.get("calls_target")]
    dim_map = _fetch_metrika_goal_by_dim(counter_id, token, date1, date2, "ym:s:startURLPath", gids)
    _, db_path = _db_mango_counts_by_key(date1, date2)

    for row in landing_rows:
        p = str(row.get("path") or row.get("url") or "").strip()
        gv = dim_map.get(p, {})
        msg_cnt = int(gv.get(goals.get("messenger"), 0) or 0)
        m_all = int(gv.get(goals.get("calls_all"), 0) or 0)
        m_tgt = int(gv.get(goals.get("calls_target"), 0) or 0)
        dbp = db_path.get(p, {"total": 0, "target": 0, "missed": 0})
        calls_total = max(m_all, m_tgt, dbp["total"])

        row["messenger_clicks"] = msg_cnt
        row["calls_total"] = calls_total
        row["calls_target"] = max(m_tgt, dbp["target"])
        base_act = int(row.get("actions", 0) or 0)
        if msg_cnt or calls_total:
            row["actions"] = base_act + msg_cnt + calls_total
            vis = int(row.get("visits", 0) or 0)
            row["conv_pct"] = round(row["actions"] / vis * 100, 1) if vis > 0 else 0.0
    return landing_rows


def verify_mango_signature(vpbx_api_key: str, vpbx_api_salt: str, json_str: str, sign: str) -> bool:
    if not vpbx_api_key or not vpbx_api_salt or not sign:
        return False
    expected = hashlib.sha256(f"{vpbx_api_key}{json_str}{vpbx_api_salt}".encode("utf-8")).hexdigest().lower()
    return hmac.compare_digest(expected, str(sign).strip().lower())


def _parse_ev_dt_msk(s: str):
    for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(str(s or "")[:19], fmt)
        except Exception:
            pass
    return None


def _resolve_call_attribution(db, call_dt_utc: datetime, caller_raw: str = "", ym_cid: str = "", yclid: str = "", utm_src: str = "", utm_med: str = "", utm_camp: str = "", utm_cont: str = "", utm_term: str = "", landing_url: str = ""):
    """Многоуровневая атрибуция звонка 8-800: 1) явные CID/YCLID -> 2) SiteTouch (клик по tel / callback) -> 3) Bitrix24 Event по номеру/времени."""
    attr_source = "explicit" if (utm_camp or yclid) else ""

    # 1. Explicit CID / YCLID lookup in SiteTouch
    if not utm_camp and (ym_cid or yclid):
        try:
            w_from = call_dt_utc - timedelta(minutes=180)
            w_to = call_dt_utc + timedelta(minutes=15)
            tq = db.query(SiteTouch).filter(SiteTouch.created_at >= w_from, SiteTouch.created_at <= w_to)
            if ym_cid and yclid:
                tq = tq.filter(or_(SiteTouch.client_id == ym_cid, SiteTouch.yclid == yclid))
            elif ym_cid:
                tq = tq.filter(SiteTouch.client_id == ym_cid)
            else:
                tq = tq.filter(SiteTouch.yclid == yclid)
            st = tq.order_by(SiteTouch.created_at.desc()).first()
            if st:
                utm_src = utm_src or (st.utm_source or "")[:250]
                utm_med = utm_med or (st.utm_medium or "")[:250]
                utm_camp = utm_camp or (st.utm_campaign or "")[:250]
                utm_cont = utm_cont or (st.utm_content or "")[:990]
                utm_term = utm_term or (st.utm_term or "")[:250]
                yclid = yclid or (st.yclid or "")[:140]
                landing_url = landing_url or (st.page_url or "")[:990]
                attr_source = f"site_touch:{st.touch_type}"
        except Exception:
            pass

    # 2. Time-window correlation with SiteTouch phone_click / callback_open (когда номер 8-800 статический, клик по tel:+79000000000 или .call-btn даёт точную привязку)
    if not utm_camp and not yclid and not utm_src:
        try:
            w_from = call_dt_utc - timedelta(minutes=25)
            w_to = call_dt_utc + timedelta(minutes=3)
            cands = db.query(SiteTouch).filter(
                SiteTouch.touch_type.in_(["phone_click", "callback_open"]),
                SiteTouch.created_at >= w_from,
                SiteTouch.created_at <= w_to,
            ).order_by(SiteTouch.created_at.desc()).limit(15).all()
            best_st = None
            best_sc = -1e9
            for st in cands:
                if not any([st.utm_campaign, st.utm_source, st.yclid, st.client_id]):
                    continue
                diff_s = (call_dt_utc - st.created_at).total_seconds()
                if diff_s < -180 or diff_s > 1500:
                    continue
                sc = -abs(diff_s) / 60.0
                if st.touch_type == "callback_open":
                    sc += 8.0
                if st.yclid or st.utm_campaign:
                    sc += 5.0
                if sc > best_sc:
                    best_sc = sc
                    best_st = st
            if best_st:
                utm_src = (best_st.utm_source or "")[:250]
                utm_med = (best_st.utm_medium or "")[:250]
                utm_camp = (best_st.utm_campaign or "")[:250]
                utm_cont = (best_st.utm_content or "")[:990]
                utm_term = (best_st.utm_term or "")[:250]
                yclid = (best_st.yclid or "")[:140]
                ym_cid = ym_cid or (best_st.client_id or "")[:95]
                landing_url = landing_url or (best_st.page_url or "")[:990]
                attr_source = f"touch_window:{best_st.touch_type}"
        except Exception:
            pass

    # 3. Cross-match against Bitrix24 Event CALL leads (по последним 4 цифрам номера в title и времени МСК)
    if not utm_camp and not yclid and not utm_src:
        try:
            d_all = _norm_phone_digits(caller_raw)
            last4 = d_all[-4:] if len(d_all) >= 4 else ""
            call_msk = call_dt_utc + timedelta(hours=3)
            ev_q = db.query(Event).filter(Event.entity_type == "Лид").order_by(Event.id.desc()).limit(250).all()
            for ev in ev_q:
                if not (ev.utm_campaign or ev.utm_source or ev.yclid):
                    continue
                if "Звонок" not in (ev.entry_channel or "") and (ev.source_id or "").upper() != "CALL":
                    continue
                ev_digits = re.sub(r"\D+", "", ev.title or "")
                ev_dt = _parse_ev_dt_msk(ev.time)
                phone_ok = bool(last4 and last4 in ev_digits)
                time_ok = bool(ev_dt and abs((ev_dt - call_msk).total_seconds()) <= 45 * 60)
                if phone_ok and (time_ok or not ev_dt):
                    utm_src = (ev.utm_source or "")[:250]
                    utm_med = (ev.utm_medium or "")[:250]
                    utm_camp = (ev.utm_campaign or "")[:250]
                    utm_cont = (ev.utm_content or "")[:990]
                    utm_term = (ev.utm_term or "")[:250]
                    yclid = (ev.yclid or "")[:140]
                    if ev.client_id and ev.client_id != "Нет":
                        ym_cid = ym_cid or ev.client_id[:95]
                    attr_source = f"bitrix_lead:#{ev.entity_id}"
                    break
        except Exception:
            pass

    if yclid or "yandex" in utm_src.lower() or utm_med.lower() == "cpc":
        ch = "direct"
    elif utm_med.lower() == "organic" or utm_camp == "seo_organic":
        ch = "seo"
    elif utm_med.lower() == "referral":
        ch = "referral"
    elif utm_camp or utm_src:
        ch = "utm"
    else:
        ch = "direct_visit"

    return {
        "channel": ch,
        "utm_source": utm_src,
        "utm_medium": utm_med,
        "utm_campaign": utm_camp,
        "utm_content": utm_cont,
        "utm_term": utm_term,
        "yclid": yclid,
        "ym_client_id": ym_cid,
        "landing_url": landing_url,
        "attr_source": attr_source,
    }


def ingest_mango_webhook(db, payload: dict) -> dict:
    call_id = str(payload.get("entry_id") or payload.get("call_id") or payload.get("id") or "").strip()
    if not call_id:
        ts_part = str(payload.get("create_time") or payload.get("timestamp") or time.time())
        from_part = str(payload.get("from_number") or (payload.get("from") or {}).get("number") or "unknown")
        call_id = hashlib.md5(f"{ts_part}:{from_part}".encode("utf-8")).hexdigest()

    from_obj = payload.get("from") if isinstance(payload.get("from"), dict) else {}
    to_obj = payload.get("to") if isinstance(payload.get("to"), dict) else {}
    ct_obj = payload.get("calltracking") if isinstance(payload.get("calltracking"), dict) else {}

    caller_raw = payload.get("from_number") or from_obj.get("number") or ct_obj.get("caller") or payload.get("phone") or ""
    line_raw = payload.get("line_number") or to_obj.get("line_number") or ct_obj.get("line_number") or payload.get("line") or "89000000000"

    ts_raw = payload.get("create_time") or payload.get("talk_start_time") or payload.get("timestamp") or 0
    try:
        ts_num = float(ts_raw)
        call_dt = datetime.utcfromtimestamp(ts_num) if ts_num > 1e8 else datetime.utcnow()
    except Exception:
        call_dt = datetime.utcnow()

    talk_sec = int(float(payload.get("talk_duration") or payload.get("talk_sec") or payload.get("duration") or 0))
    wait_sec = int(float(payload.get("wait_duration") or payload.get("wait_sec") or 0))
    if not talk_sec and payload.get("end_time") and payload.get("answer_time"):
        try:
            talk_sec = max(0, int(float(payload["end_time"]) - float(payload["answer_time"])))
        except Exception:
            pass
    is_missed = 1 if (talk_sec == 0 or str(payload.get("call_state") or payload.get("call_status") or "").lower() in ("missed", "abandoned", "noanswer")) else 0
    is_target = 1 if (talk_sec >= 30 and not is_missed) else 0

    attr = _resolve_call_attribution(
        db,
        call_dt_utc=call_dt,
        caller_raw=caller_raw,
        ym_cid=str(payload.get("ym_client_id") or payload.get("client_id") or ct_obj.get("client_id") or ct_obj.get("ym_client_id") or "")[:95],
        yclid=str(payload.get("yclid") or ct_obj.get("yclid") or "")[:140],
        utm_src=str(payload.get("utm_source") or ct_obj.get("utm_source") or "")[:250],
        utm_med=str(payload.get("utm_medium") or ct_obj.get("utm_medium") or "")[:250],
        utm_camp=str(payload.get("utm_campaign") or ct_obj.get("utm_campaign") or "")[:250],
        utm_cont=str(payload.get("utm_content") or ct_obj.get("utm_content") or "")[:990],
        utm_term=str(payload.get("utm_term") or ct_obj.get("utm_term") or "")[:250],
        landing_url=str(payload.get("landing_url") or ct_obj.get("url") or payload.get("url") or "")[:990],
    )
    referrer = str(payload.get("referrer") or ct_obj.get("referrer") or "")[:490]

    row = db.query(MangoCall).filter(MangoCall.call_id == call_id).first()
    created = False
    if not row:
        row = MangoCall(call_id=call_id)
        db.add(row)
        created = True

    row.caller_phone = _mask_phone(caller_raw)
    row.line_number = _norm_phone_digits(line_raw) or "89000000000"
    row.call_time = call_dt
    row.talk_sec = talk_sec
    row.wait_sec = wait_sec
    row.is_missed = is_missed
    row.is_target = is_target
    if created or not row.utm_campaign or attr["utm_campaign"] or attr["yclid"]:
        row.channel = attr["channel"]
        row.utm_source = attr["utm_source"]
        row.utm_medium = attr["utm_medium"]
        row.utm_campaign = attr["utm_campaign"]
        row.utm_content = attr["utm_content"]
        row.utm_term = attr["utm_term"]
        row.yclid = attr["yclid"]
        row.ym_client_id = attr["ym_client_id"]
        row.landing_url = attr["landing_url"]
    row.referrer = referrer or row.referrer or ""
    p_store = dict(payload)
    if attr.get("attr_source"):
        p_store["_attr_source"] = attr["attr_source"]
    row.raw_json = json.dumps(p_store, ensure_ascii=False, default=str)[:4000]
    db.commit()
    return {"ok": True, "created": created, "call_id": call_id, "is_target": is_target, "is_missed": is_missed, "channel": row.channel, "attr_source": attr.get("attr_source", "")}


def reconcile_mango_calls_cross_system(db, lookback_days: int = 30) -> dict:
    """Дообогащает существующие звонки MangoCall из SiteTouch и Bitrix24 Event."""
    cutoff = datetime.utcnow() - timedelta(days=lookback_days)
    rows = db.query(MangoCall).filter(MangoCall.call_time >= cutoff).order_by(MangoCall.call_time.desc()).all()
    updated = 0
    for r in rows:
        if r.utm_campaign or r.yclid:
            continue
        attr = _resolve_call_attribution(
            db,
            call_dt_utc=r.call_time,
            caller_raw=r.caller_phone or "",
            ym_cid=r.ym_client_id or "",
            yclid=r.yclid or "",
        )
        if attr["utm_campaign"] or attr["yclid"] or attr["utm_source"]:
            r.channel = attr["channel"]
            r.utm_source = attr["utm_source"]
            r.utm_medium = attr["utm_medium"]
            r.utm_campaign = attr["utm_campaign"]
            r.utm_content = attr["utm_content"]
            r.utm_term = attr["utm_term"]
            r.yclid = attr["yclid"]
            r.ym_client_id = attr["ym_client_id"]
            r.landing_url = attr["landing_url"]
            try:
                rj = json.loads(r.raw_json) if r.raw_json else {}
            except Exception:
                rj = {}
            if isinstance(rj, dict) and attr.get("attr_source"):
                rj["_attr_source"] = attr["attr_source"]
                r.raw_json = json.dumps(rj, ensure_ascii=False, default=str)[:4000]
            updated += 1
    if updated:
        db.commit()
    return {"ok": True, "checked": len(rows), "updated": updated}


def sync_mango_vpbx_calls(db, days: int = 14) -> dict:
    api_key = (os.getenv("MANGO_VPBX_API_KEY") or "").strip()
    api_salt = (os.getenv("MANGO_VPBX_API_SALT") or "").strip()
    if not api_key or not api_salt:
        return {"ok": False, "reason": "no_keys", "synced": 0}

    date_to = int(time.time())
    date_from = int((datetime.utcnow() - timedelta(days=max(1, min(days, 30)))).timestamp())
    req_json = json.dumps({
        "date_from": str(date_from),
        "date_to": str(date_to),
        "fields": "records,start,finish,answer,from_extension,from_number,to_extension,to_number,disconnect_reason,line_number,entry_id",
    }, separators=(",", ":"))
    sign = hashlib.sha256(f"{api_key}{req_json}{api_salt}".encode("utf-8")).hexdigest()

    try:
        with httpx.Client(timeout=20) as cl:
            r1 = cl.post("https://app.mango-office.ru/vpbx/stats/request", data={"vpbx_api_key": api_key, "sign": sign, "json": req_json})
            if r1.status_code != 200:
                return {"ok": False, "reason": f"http_{r1.status_code}", "synced": 0}
            key = (r1.json() or {}).get("key")
            if not key:
                return {"ok": False, "reason": "no_key_returned", "synced": 0}

            res_json = json.dumps({"key": key}, separators=(",", ":"))
            res_sign = hashlib.sha256(f"{api_key}{res_json}{api_salt}".encode("utf-8")).hexdigest()
            csv_text = ""
            for _ in range(6):
                time.sleep(1.2)
                r2 = cl.post("https://app.mango-office.ru/vpbx/stats/result", data={"vpbx_api_key": api_key, "sign": res_sign, "json": res_json})
                if r2.status_code == 200 and r2.text.strip():
                    csv_text = r2.text
                    break
                if r2.status_code == 204:
                    continue
            if not csv_text:
                return {"ok": True, "synced": 0}

            synced = 0
            first_line = csv_text.splitlines()[0] if csv_text.splitlines() else ";"
            delim = ";" if ";" in first_line else ","
            for parts in csv.reader(io.StringIO(csv_text), delimiter=delim):
                parts = [p.strip() for p in parts]
                if len(parts) < 10 or (len(parts) > 1 and parts[1].lower() == "start"):
                    continue
                if parts[4] and not parts[6]:
                    continue
                line_num = _norm_phone_digits(parts[9])
                if line_num and "5591440" in line_num:
                    continue
                try:
                    st_t = float(parts[1] or 0)
                    fn_t = float(parts[2] or 0)
                    an_t = float(parts[3] or 0)
                except Exception:
                    st_t = fn_t = an_t = 0.0
                talk_s = int(max(0, fn_t - an_t)) if an_t > 0 else 0
                wait_s = int(max(0, (an_t - st_t) if an_t > 0 else (fn_t - st_t)))
                entry_id = parts[10] if len(parts) > 10 and parts[10] else hashlib.md5(";".join(parts).encode("utf-8")).hexdigest()
                res_ing = ingest_mango_webhook(db, {
                    "entry_id": entry_id,
                    "create_time": st_t,
                    "from_number": parts[5],
                    "line_number": parts[9] or "89000000000",
                    "talk_duration": talk_s,
                    "wait_duration": wait_s,
                    "call_state": "missed" if talk_s == 0 else "answered",
                })
                if res_ing.get("created"):
                    synced += 1
            reconcile_mango_calls_cross_system(db, lookback_days=max(days, 14))
            return {"ok": True, "synced": synced}
    except Exception as e:
        logger.warning(f"sync_mango_vpbx_calls err: {e}")
        return {"ok": False, "reason": str(e), "synced": 0}


def aggregate_calltracking_period(db, df_dt, dt_dt, metrika_entry_stats: list) -> dict:
    metrika_calls_all = sum(int(m.get("calls_total", 0) or 0) for m in (metrika_entry_stats or []))
    metrika_calls_target = sum(int(m.get("calls_target", 0) or 0) for m in (metrika_entry_stats or []))
    metrika_calls_missed = sum(int(m.get("calls_missed", 0) or 0) for m in (metrika_entry_stats or []))
    metrika_messengers = sum(int(m.get("messenger_clicks", 0) or 0) for m in (metrika_entry_stats or []))
    metrika_phone_copied = sum(int(m.get("phone_copied", 0) or 0) for m in (metrika_entry_stats or []))
    metrika_phone_clicks = sum(int(m.get("phone_click", 0) or 0) for m in (metrika_entry_stats or []))

    # Границы периода (в базе Event.time хранится в МСК, MangoCall.call_time и ts — в UTC)
    df_utc = (df_dt - timedelta(hours=3)) if df_dt else (datetime.utcnow() - timedelta(days=30))
    dt_utc = (dt_dt - timedelta(hours=3)) if dt_dt else datetime.utcnow() + timedelta(days=1)
    ts_from = int(df_utc.timestamp())
    ts_to = int(dt_utc.timestamp())

    # 1. MangoCall (таблица с атрибуцией)
    mc_rows = []
    try:
        q = db.query(MangoCall).filter(MangoCall.call_time >= df_utc, MangoCall.call_time <= dt_utc)
        mc_rows = q.order_by(MangoCall.call_time.desc()).limit(400).all()
    except Exception as e:
        logger.debug(f"aggregate_calltracking_period mc_rows skip: {e}")

    mc_by_eid = {str(r.call_id): r for r in mc_rows if r.call_id}

    # 2. Полный 90-дневный индекс входящих номеров (mango_phone_index), исходящих перезвонов и транскриптов
    phone_idx = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True) or {}
    out_idx = load_compressed_snapshot(db, "mango_outgoing_index", "global", "latest", as_json=True) or {}
    transcripts = load_compressed_snapshot(db, "mango_call_transcripts", "global", "latest", as_json=True) or {}

    # 3. Bitrix24 Event по звонкам + последняя запись по каждому lead_id
    crm_latest_by_id = {}
    crm_calls_period = []
    crm_by_last4 = {}
    try:
        evs = db.query(Event).order_by(Event.id.desc()).limit(2500).all()
        for ev in evs:
            if ev.entity_type != "Лид":
                continue
            eid_s = str(ev.entity_id or "")
            if eid_s and eid_s not in crm_latest_by_id:
                crm_latest_by_id[eid_s] = ev
        for eid_s, ev in crm_latest_by_id.items():
            ev_dt = _parse_ev_dt_msk(ev.time)
            if "Звонок" in (ev.entry_channel or "") or (ev.source_id or "").upper() == "CALL":
                d_t = re.sub(r"\D+", "", ev.title or "")
                l4 = d_t[-4:] if len(d_t) >= 4 else ""
                p10_ev = d_t[-10:] if len(d_t) >= 10 else ""
                item_ev = (ev, ev_dt)
                if p10_ev:
                    crm_by_last4.setdefault(p10_ev, []).append(item_ev)
                if l4:
                    crm_by_last4.setdefault(l4, []).append(item_ev)
                if not ev_dt or ((not df_dt or ev_dt >= df_dt) and (not dt_dt or ev_dt <= dt_dt)):
                    crm_calls_period.append(ev)
    except Exception as e:
        logger.debug(f"aggregate_calltracking_period crm skip: {e}")

    # 4. SiteTouch в периоде (клики tel:, callback_open)
    st_phone_clicks = 0
    st_callbacks = 0
    st_direct_touches = 0
    try:
        st_rows = db.query(SiteTouch).filter(SiteTouch.created_at >= df_utc, SiteTouch.created_at <= dt_utc).all()
        for st in st_rows:
            if st.touch_type == "phone_click":
                st_phone_clicks += 1
            elif st.touch_type == "callback_open":
                st_callbacks += 1
            if st.touch_type in ("phone_click", "callback_open") and (st.yclid or st.channel == "direct" or st.utm_campaign):
                st_direct_touches += 1
    except Exception:
        pass

    # 5. Direct + Site Audit + Webmaster (только из кэша БД)
    direct_clicks = 0
    direct_cost = 0
    try:
        d1_iso = (df_dt.strftime("%Y-%m-%d") if df_dt else (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d"))
        d2_iso = (dt_dt.strftime("%Y-%m-%d") if dt_dt else datetime.now().strftime("%Y-%m-%d"))
        for ds in db.query(DirectStat).filter(DirectStat.date >= d1_iso, DirectStat.date <= d2_iso).all():
            direct_clicks += int(ds.clicks or 0)
            direct_cost += int(round(ds.cost or 0))
    except Exception:
        pass

    sa_snap = load_compressed_snapshot(db, "site_audit_full", "global", "latest", as_json=True) or {}

    # 6. Собираем унифицированный список звонков за период из mango_phone_index (точнее, с полными 10-значными номерами!) + дополняем из MangoCall
    period_calls = []
    seen_eids = set()
    caller_call_counts = {}
    caller_meta = {}

    if isinstance(phone_idx, dict) and phone_idx:
        for p10, arr in phone_idx.items():
            if not isinstance(arr, list) or not p10.isdigit():
                continue
            for it in arr:
                ts_v = int(it.get("ts") or 0)
                if ts_v < ts_from or ts_v > ts_to:
                    continue
                eid = str(it.get("entry_id") or "")
                if eid:
                    seen_eids.add(eid)
                call_utc = datetime.utcfromtimestamp(ts_v)
                call_msk = call_utc + timedelta(hours=3)
                line_raw = str(it.get("line") or "89000000000")
                mc = mc_by_eid.get(eid)

                # Поиск CRM-лида (сначала по точному 10-значному телефону, затем по последним 4 цифрам)
                matched_ev = None
                c_list = crm_by_last4.get(p10) or crm_by_last4.get(p10[-4:]) or []
                best_ev_diff = 1e12
                for ev_obj, ev_dt in c_list:
                    diff_e = abs((ev_dt - call_msk).total_seconds()) if ev_dt else 86400
                    if diff_e <= 48 * 3600 and diff_e < best_ev_diff:
                        best_ev_diff = diff_e
                        matched_ev = ev_obj

                ch = "direct_visit"
                camp = ""
                term = ""
                landing_url = ""
                attr_m = ""
                if mc and (mc.utm_campaign or mc.yclid or mc.channel != "direct_visit"):
                    ch = mc.channel or "direct_visit"
                    camp = mc.utm_campaign or mc.utm_source or ""
                    term = mc.utm_term or ""
                    landing_url = mc.landing_url or ""
                    try:
                        rj = json.loads(mc.raw_json) if mc.raw_json else {}
                        attr_m = rj.get("_attr_source") or ("webhook" if mc.utm_campaign else "")
                    except Exception:
                        attr_m = ""
                elif matched_ev and (matched_ev.utm_campaign or matched_ev.yclid or matched_ev.utm_source):
                    if matched_ev.yclid or "yandex" in (matched_ev.utm_source or "").lower() or (matched_ev.utm_medium or "").lower() == "cpc":
                        ch = "direct"
                    elif (matched_ev.utm_medium or "").lower() == "organic":
                        ch = "seo"
                    else:
                        ch = "utm"
                    camp = matched_ev.utm_campaign or matched_ev.utm_source or ""
                    term = matched_ev.utm_term or ""
                    attr_m = matched_ev.attr_method or f"crm:#{matched_ev.entity_id}"

                rec_id = str(it.get("recording_id") or "")
                tr_obj = transcripts.get(rec_id) if (rec_id and isinstance(transcripts, dict)) else None
                if not isinstance(tr_obj, dict):
                    tr_obj = transcripts.get(eid) if isinstance(transcripts, dict) else None
                tr_hint = ""
                if isinstance(tr_obj, dict):
                    tr_hint = str(tr_obj.get("summary") or tr_obj.get("equipment") or tr_obj.get("text") or "")[:140]

                out_ts = int(out_idx.get(p10) or 0) if isinstance(out_idx, dict) else 0
                called_back = bool(out_ts and out_ts > ts_v)
                talk_s = int(it.get("talk_sec") or 0)
                wait_s = int(it.get("wait_sec") or 0)
                is_mis = bool(it.get("is_missed")) or talk_s == 0
                is_tgt = bool(it.get("is_target")) or (talk_s >= 30 and not is_mis)

                caller_call_counts[p10] = caller_call_counts.get(p10, 0) + 1
                cm = caller_meta.setdefault(p10, {
                    "p10": p10,
                    "phone_mask": _mask_phone(p10),
                    "phone_disp": _display_phone(p10),
                    "region": _ru_phone_region(p10),
                    "calls": 0, "target": 0, "missed": 0, "talk_total": 0,
                    "last_ts": 0, "last_str": "",
                    "crm_lead_id": "", "crm_status": "", "crm_tier": "", "topic": "",
                })
                cm["calls"] += 1
                if is_tgt:
                    cm["target"] += 1
                if is_mis:
                    cm["missed"] += 1
                cm["talk_total"] += talk_s
                if ts_v >= cm["last_ts"]:
                    cm["last_ts"] = ts_v
                    cm["last_str"] = call_msk.strftime("%d.%m %H:%M")
                if matched_ev:
                    cm["crm_lead_id"] = str(matched_ev.entity_id or "")
                    cm["crm_status"] = str(matched_ev.status or "")
                    cm["crm_tier"] = str(matched_ev.lead_tier or "")
                if tr_hint and not cm["topic"]:
                    cm["topic"] = tr_hint

                period_calls.append({
                    "ts": ts_v,
                    "time": call_msk.strftime("%d.%m %H:%M"),
                    "p10": p10,
                    "phone": _mask_phone(p10),
                    "phone_disp": _display_phone(p10),
                    "region": _ru_phone_region(p10),
                    "line": _classify_line(line_raw),
                    "is_800": _is_line_800(line_raw),
                    "channel": ch,
                    "campaign": camp or "—",
                    "term": term,
                    "attr_method": attr_m or ("Без метки (ручной набор)" if ch == "direct_visit" else ch),
                    "talk_sec": talk_s,
                    "wait_sec": wait_s,
                    "is_target": is_tgt,
                    "is_missed": is_mis,
                    "called_back": called_back,
                    "url": landing_url,
                    "crm_lead_id": str(matched_ev.entity_id) if matched_ev else "",
                    "crm_status": (matched_ev.status or "") if matched_ev else "",
                    "crm_tier": (matched_ev.lead_tier or "") if matched_ev else "",
                    "transcript_hint": tr_hint,
                })

    # Дополняем свежими записями из MangoCall, которых ещё нет в phone_idx
    for r in mc_rows:
        if r.call_id and r.call_id in seen_eids:
            continue
        ts_v = int(r.call_time.timestamp()) if r.call_time else 0
        call_msk = (r.call_time + timedelta(hours=3)) if r.call_time else datetime.now()
        ck = r.channel or "direct_visit"
        period_calls.append({
            "ts": ts_v,
            "time": call_msk.strftime("%d.%m %H:%M"),
            "p10": "",
            "phone": r.caller_phone or "—",
            "phone_disp": r.caller_phone or "—",
            "region": "—",
            "line": _classify_line(r.line_number or ""),
            "is_800": _is_line_800(r.line_number or ""),
            "channel": ck,
            "campaign": r.utm_campaign or r.utm_source or "—",
            "term": r.utm_term or "",
            "attr_method": ck,
            "talk_sec": int(r.talk_sec or 0),
            "wait_sec": int(r.wait_sec or 0),
            "is_target": bool(r.is_target),
            "is_missed": bool(r.is_missed),
            "called_back": False,
            "url": r.landing_url or "",
            "crm_lead_id": "", "crm_status": "", "crm_tier": "", "transcript_hint": "",
        })

    period_calls.sort(key=lambda x: x["ts"], reverse=True)

    db_total = len(period_calls)
    db_target = sum(1 for r in period_calls if r["is_target"])
    db_missed = sum(1 for r in period_calls if r["is_missed"])
    line_800_cnt = sum(1 for r in period_calls if r["is_800"])
    line_495_cnt = sum(1 for r in period_calls if "495" in r["line"])

    total_calls = max(metrika_calls_all, db_total)
    target_calls = max(metrika_calls_target, db_target)
    missed_calls = max(metrika_calls_missed, db_missed)
    talks = [r["talk_sec"] for r in period_calls if r["talk_sec"] > 0]
    waits = [r["wait_sec"] for r in period_calls if r["wait_sec"] > 0]
    avg_talk = round(sum(talks) / len(talks)) if talks else 0
    avg_wait = round(sum(waits) / len(waits)) if waits else 0
    missed_rate = round(db_missed / db_total * 100, 1) if db_total > 0 else 0.0

    by_ch = {}
    for r in period_calls:
        ck = r["channel"] or "direct_visit"
        b = by_ch.setdefault(ck, {"total": 0, "target": 0, "missed": 0})
        b["total"] += 1
        if r["is_target"]:
            b["target"] += 1
        if r["is_missed"]:
            b["missed"] += 1

    # Повторные номера и потерянные пропущенные без перезвона
    unique_callers = len(caller_meta)
    repeat_list = sorted([v for v in caller_meta.values() if v["calls"] >= 2], key=lambda x: (x["calls"], x["last_ts"]), reverse=True)
    repeat_calls_cnt = sum(v["calls"] for v in repeat_list)

    unreturned_missed = []
    seen_unret_p10 = set()
    for r in period_calls:
        if r["is_missed"] and not r["called_back"]:
            key_p = r["p10"] or f"{r['ts']}"
            if key_p in seen_unret_p10:
                continue
            # Проверим, не было ли позже успешного входящего от того же номера
            cm_p = caller_meta.get(r["p10"]) if r["p10"] else None
            if cm_p and cm_p["target"] > 0 and cm_p["last_ts"] > r["ts"]:
                continue
            seen_unret_p10.add(key_p)
            unreturned_missed.append({
                "time": r["time"],
                "phone": r["phone_disp"],
                "region": r["region"],
                "line": r["line"],
                "wait_sec": r["wait_sec"],
                "crm_lead_id": r["crm_lead_id"],
                "crm_status": r["crm_status"],
            })

    # География входящих номеров
    geo_map = {}
    for cm in caller_meta.values():
        reg = cm["region"]
        g = geo_map.setdefault(reg, {"region": reg, "unique": 0, "calls": 0, "target": 0, "missed": 0})
        g["unique"] += 1
        g["calls"] += cm["calls"]
        g["target"] += cm["target"]
        g["missed"] += cm["missed"]
    geo_top = sorted(geo_map.values(), key=lambda x: x["calls"], reverse=True)[:10]

    # CRM качество звонков
    crm_800_cnt = sum(1 for e in crm_calls_period if "8-800" in (e.entry_channel or ""))
    crm_495_cnt = sum(1 for e in crm_calls_period if "495" in (e.entry_channel or ""))
    crm_tier1 = sum(1 for e in crm_calls_period if "1" in (e.lead_tier or ""))
    crm_tier2 = sum(1 for e in crm_calls_period if "2" in (e.lead_tier or ""))
    crm_bad = sum(1 for e in crm_calls_period if "некачеств" in (e.status or "").lower() or "некач" in (e.lead_tier or "").lower())
    crm_with_utm = sum(1 for e in crm_calls_period if e.utm_campaign or e.yclid)

    attributed_calls = sum(1 for r in period_calls if r["channel"] != "direct_visit" or r["crm_lead_id"])
    attr_rate = round(attributed_calls / db_total * 100, 1) if db_total > 0 else 0.0

    # ИИ-наблюдения по всем источникам сразу
    ai_obs = []
    if db_total > 0 and missed_rate >= 20:
        ai_obs.append({
            "sev": "crit",
            "title": f"Высокая доля пропущенных звонков на 8-800: {missed_rate}% ({db_missed} из {db_total})",
            "detail": f"Без обратного перезвона остаются {len(unreturned_missed)} клиентов. Среднее ожидание ответа: {avg_wait} с — настройте переадресацию в Mango при >15с.",
        })
    elif len(unreturned_missed) > 0:
        ai_obs.append({
            "sev": "warn",
            "title": f"Неперезвонённые пропущенные на 8-800: {len(unreturned_missed)} номеров",
            "detail": "Номера уже зафиксированы из ВАТС Mango — передайте их менеджерам или настройте автозадачу в Bitrix24.",
        })
    if db_total > 0:
        ai_obs.append({
            "sev": "info",
            "title": f"Атрибуция статического 8-800: {attributed_calls} из {db_total} звонков ({attr_rate}%) связаны с сайтом/CRM",
            "detail": f"На сайте зафиксировано {max(metrika_phone_clicks, st_phone_clicks)} кликов по tel:+79000000000 + {st_callbacks} открытий обратного звонка. Остальные {max(0, db_total - attributed_calls)} — ручной набор номера с экрана.",
        })
    if crm_calls_period:
        bad_pct = round(crm_bad / len(crm_calls_period) * 100, 1)
        ai_obs.append({
            "sev": "warn" if bad_pct >= 50 else "good",
            "title": f"Bitrix24 по звонкам: {len(crm_calls_period)} лидов (1 ур: {crm_tier1}, 2 ур: {crm_tier2}, некачеств.: {crm_bad} / {bad_pct}%)",
            "detail": "ИИ отслеживает долю целевых B2B-клиник среди позвонивших на 8-800 для корректировки ставок и минус-слов Директа.",
        })
    if sa_snap and isinstance(sa_snap, dict) and sa_snap.get("ok"):
        s_sum = sa_snap.get("summary") or {}
        if s_sum.get("critical_pages", 0) > 0 or s_sum.get("no_metrika_pages", 0) > 0:
            ai_obs.append({
                "sev": "warn",
                "title": f"Связка Сайт+Вебмастер+8-800: на сайте {s_sum.get('critical_pages', 0)} крит. страниц (ИКС {s_sum.get('webmaster_sqi', 0)})",
                "detail": "Усиление карточек кнопкой «КП + кликабельный 8-800» увеличивает долю звонков с точной привязкой YCLID.",
            })

    calls_800 = {
        "total_vpbx": db_total,
        "line_800": line_800_cnt,
        "line_495": line_495_cnt,
        "unique_callers": unique_callers,
        "repeat_callers": len(repeat_list),
        "repeat_calls_cnt": repeat_calls_cnt,
        "answered": db_total - db_missed,
        "target": db_target,
        "missed": db_missed,
        "missed_rate_pct": missed_rate,
        "avg_talk_sec": avg_talk,
        "avg_wait_sec": avg_wait,
        "unreturned_count": len(unreturned_missed),
        "unreturned_list": unreturned_missed[:12],
        "geo_top": geo_top,
        "repeat_top": repeat_list[:10],
        "attributed_calls": attributed_calls,
        "attribution_rate_pct": attr_rate,
        "phone_clicks_site": max(metrika_phone_clicks, st_phone_clicks),
        "callbacks_site": st_callbacks,
        "direct_touches_site": st_direct_touches,
        "direct_clicks": direct_clicks,
        "direct_cost": direct_cost,
        "crm_calls_total": len(crm_calls_period),
        "crm_800": crm_800_cnt,
        "crm_495": crm_495_cnt,
        "crm_tier1": crm_tier1,
        "crm_tier2": crm_tier2,
        "crm_bad": crm_bad,
        "crm_with_utm": crm_with_utm,
        "transcripts_total": len(transcripts) if isinstance(transcripts, dict) else 0,
        "webmaster_sqi": ((sa_snap.get("summary") or {}).get("webmaster_sqi") or 0) if isinstance(sa_snap, dict) else 0,
        "ai_observations": ai_obs,
    }

    return {
        "total_calls": total_calls,
        "target_calls": target_calls,
        "missed_calls": missed_calls,
        "avg_talk_sec": avg_talk,
        "messengers": metrika_messengers,
        "phone_copied": metrika_phone_copied,
        "db_calls": db_total,
        "by_channel": by_ch,
        "recent": period_calls[:30],
        "calls_800": calls_800,
        "has_vpbx_keys": bool((os.getenv("MANGO_VPBX_API_KEY") or "").strip() and (os.getenv("MANGO_VPBX_API_SALT") or "").strip()),
    }


def get_campaign_calltracking_stats(db, campaign_name: str, cid: str, df_dt, dt_dt) -> dict:
    empty = {"total": 0, "target": 0, "missed": 0, "avg_talk_sec": 0}
    try:
        q = db.query(MangoCall)
        if df_dt:
            q = q.filter(MangoCall.call_time >= df_dt - timedelta(hours=3))
        if dt_dt:
            q = q.filter(MangoCall.call_time <= dt_dt - timedelta(hours=3) + timedelta(days=1))
        cname_low = (campaign_name or "").strip().lower()
        cid_s = str(cid or "").strip()
        matched = []
        for r in q.all():
            uc = (r.utm_campaign or "").lower()
            uco = (r.utm_content or "").lower()
            if (cid_s and (cid_s in uc or cid_s in uco)) or (cname_low and cname_low in uc):
                matched.append(r)
        if not matched:
            return empty
        talks = [r.talk_sec for r in matched if r.talk_sec > 0]
        return {
            "total": len(matched),
            "target": sum(1 for r in matched if r.is_target),
            "missed": sum(1 for r in matched if r.is_missed),
            "avg_talk_sec": round(sum(talks) / len(talks)) if talks else 0,
        }
    except Exception:
        return empty
