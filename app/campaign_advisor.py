from app.calltracking import get_campaign_calltracking_stats
import os
import re
import io
import csv
import time
import json
import hashlib
import zlib
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from collections import defaultdict
import httpx

from app.database import save_compressed_snapshot, CompressedSnapshot, DirectStat, Event, AiFeedback
from app.local_ai import (
    get_ml_bundle,
    get_ml_public_status,
    score_queries_with_ai,
    detect_campaign_anomalies,
    predict_ml_daily_conv,
    build_local_ai_brief,
    record_ai_learning_outcomes,
)

logger = logging.getLogger(__name__)

_AUDIT_CACHE = {}
_CACHE_TTL_SEC = 1800
_DB_CACHE_FRESH_SEC = 7200
_DB_CACHE_STALE_SEC = 86400
_BG_REFRESHING = set()
_BG_LOCK = threading.Lock()
_LAST_BG_RETRAIN = 0.0
GOALS_LIST = ["666033741", "702909735", "665429902"]


def _make_audit_db_key(date_from: str, date_to: str, compare_mode: str, cmp_from: str = "", cmp_to: str = "") -> str:
    df_c = re.sub(r"[^0-9]", "", str(date_from or ""))[:8]
    dt_c = re.sub(r"[^0-9]", "", str(date_to or ""))[:8]
    cf_c = re.sub(r"[^0-9]", "", str(cmp_from or ""))[:8]
    ct_c = re.sub(r"[^0-9]", "", str(cmp_to or ""))[:8]
    cm_c = re.sub(r"[^a-zA-Z0-9]", "", str(compare_mode or "custom"))[:10]
    if cf_c and ct_c:
        h = hashlib.md5(f"{df_c}_{dt_c}_{cf_c}_{ct_c}_{cm_c}".encode()).hexdigest()[:10]
        return f"c_{df_c[2:]}_{dt_c[2:]}_{h}"[:32]
    return f"{df_c}_{dt_c}_{cm_c}"[:32]


def _sync_applied_overlay(db, cid: str, res: dict) -> dict:
    """Мгновенно актуализирует применённые рекомендации поверх кэшированного аудита (без запросов к Директу)."""
    if not isinstance(res, dict):
        return res
    _sanitize_cached_audit_dict(res)
    try:
        applied_map = _load_applied_recs(db, str(cid))
        if not applied_map:
            return res
        prev_items = {x.get("rec_key"): x for x in ((res.get("applied_summary") or {}).get("items") or []) if x.get("rec_key")}
        new_items = []
        recs = list(res.get("recommendations") or [])
        rec_by_key = {r.get("rec_key"): r for r in recs if r.get("rec_key")}
        for rk, entry in applied_map.items():
            prev_it = prev_items.get(rk) or {}
            state = prev_it.get("state") or "pending"
            state_lbl = prev_it.get("state_label") or f"⏳ В работе с {entry.get('applied_at') or ''}"
            new_items.append({
                "rec_key": rk,
                "tag": entry.get("tag") or "В работе",
                "summary": entry.get("summary") or "",
                "applied_at": entry.get("applied_at") or "",
                "state": state,
                "state_label": state_lbl,
            })
            target_rk = rk
            if rk not in rec_by_key and rk in ("set_bid_ceiling", "switch_strategy_cpa") and "strategy_status" in rec_by_key:
                target_rk = "strategy_status"
            trk_obj = {
                "rec_key": rk,
                "applied_at": entry.get("applied_at") or "",
                "applied_iso": entry.get("applied_iso") or "",
                "summary": entry.get("summary") or "",
                "state": state,
                "state_label": state_lbl,
                "note": "Изменение применено в Яндекс.Директе и отслеживается системой.",
            }
            if target_rk in rec_by_key:
                if not rec_by_key[target_rk].get("applied"):
                    rec_by_key[target_rk]["applied"] = trk_obj
                rec_by_key[target_rk]["severity"] = "applied"
            else:
                recs.append({
                    "severity": "applied",
                    "tag": entry.get("tag") or "Оптимизация",
                    "rec_key": rk,
                    "title": entry.get("title") or entry.get("summary") or rk,
                    "detail": entry.get("summary") or "Изменение применено в Яндекс.Директе и отслеживается системой.",
                    "impact_rub": 0,
                    "applied": trk_obj,
                })
        recs.sort(key=lambda x: (0 if not x.get("applied") else 1))
        res["recommendations"] = recs
        res["applied_summary"] = {"count": len(new_items), "items": new_items}
    except Exception:
        pass
    return res


def _spawn_bg_ml_retrain():
    global _LAST_BG_RETRAIN
    now_t = time.time()
    with _BG_LOCK:
        if now_t - _LAST_BG_RETRAIN < 300:
            return
        _LAST_BG_RETRAIN = now_t
    def _run():
        try:
            from app.database import SessionLocal
            from app.local_ai import train_local_ai
            bg_db = SessionLocal()
            try:
                train_local_ai(bg_db)
            finally:
                bg_db.close()
        except Exception as e:
            logger.debug(f"bg ml retrain skip: {e}")
    threading.Thread(target=_run, daemon=True).start()


def _spawn_bg_audit_refresh(cid: str, date_from: str, date_to: str, crm_row: dict, acct_avg_check: float, acct_cr: float, compare_mode: str, cmp_from: str = "", cmp_to: str = ""):
    key = f"{cid}:{date_from}:{date_to}:{cmp_from}:{cmp_to}:{compare_mode}"
    with _BG_LOCK:
        if key in _BG_REFRESHING:
            return
        _BG_REFRESHING.add(key)
    def _run():
        try:
            from app.database import SessionLocal
            bg_db = SessionLocal()
            try:
                analyze_campaign_deep(bg_db, cid, date_from, date_to, crm_row, acct_avg_check, acct_cr, force=True, compare_mode=compare_mode, cmp_from=cmp_from, cmp_to=cmp_to)
            finally:
                bg_db.close()
        except Exception as e:
            logger.debug(f"bg audit refresh skip {cid}: {e}")
        finally:
            with _BG_LOCK:
                _BG_REFRESHING.discard(key)
    threading.Thread(target=_run, daemon=True).start()

STOP_TOKEN_CANDIDATES = {
    "адрес", "адреса", "телефон", "телефоны", "отзыв", "отзывы", "рейтинг",
    "инструкция", "скачать", "вакансии", "работа", "бу", "б/у", "авито",
    "ремонт", "запчасти", "своими", "руками", "форум", "википедия", "фото",
    "картинки", "стоматологов", "стоматология", "чебаркуль", "газов", "бесплатно",
    "прокат", "аренда", "ломбард", "сдать",
}


def _direct_token():
    return os.getenv("YANDEX_DIRECT_TOKEN") or os.getenv("YANDEX_OAUTH_TOKEN") or ""


def _fnum(v):
    if v in (None, "", "--"):
        return 0.0
    try:
        return float(str(v).replace(",", "."))
    except Exception:
        return 0.0


def _sum_conv(row: dict) -> float:
    tot = 0.0
    for k, v in row.items():
        if k.startswith("Conversions") and v not in (None, "", "--"):
            tot += _fnum(v)
    return tot


_REPORT_SEM = threading.Semaphore(2)


def _fetch_report(token: str, name: str, rtype: str, fields: list, date_from: str, date_to: str, filt=None, goals=None):
    url = "https://api.direct.yandex.com/json/v5/reports"
    hdr = {
        "Authorization": f"Bearer {token}",
        "Accept-Language": "ru",
        "processingMode": "auto",
        "returnMoneyInMicros": "false",
        "skipReportHeader": "true",
        "skipColumnHeader": "false",
        "skipReportSummary": "true",
    }
    sc = {"DateFrom": date_from, "DateTo": date_to}
    if filt:
        sc["Filter"] = filt
    body = {
        "params": {
            "SelectionCriteria": sc,
            "FieldNames": fields,
            "ReportName": f"adv_{name}_{date_from}_{date_to}_{int(time.time())}",
            "ReportType": rtype,
            "DateRangeType": "CUSTOM_DATE",
            "Format": "TSV",
            "IncludeVAT": "YES",
        }
    }
    if goals:
        body["params"]["Goals"] = goals
        body["params"]["AttributionModels"] = ["LSC"]

    with _REPORT_SEM:
        for attempt in range(15):
            try:
                with httpx.Client(timeout=35) as client:
                    resp = client.post(url, headers=hdr, json=body)
                if resp.status_code == 200:
                    return list(csv.DictReader(io.StringIO(resp.text), delimiter="\t"))
                if resp.status_code in (201, 202):
                    time.sleep(min(max(int(resp.headers.get("retryIn") or 2), 2), 8))
                    continue
                if resp.status_code == 400 and ("9000" in resp.text or "офлайн" in resp.text or '"56"' in resp.text or "не чаще" in resp.text):
                    if attempt in (2, 7, 14):
                        logger.warning(f"Direct report {name} queue/rate limit (try {attempt + 1}): {resp.text[:160]}")
                    time.sleep(min(3.5 + attempt * 1.5, 12.0))
                    continue
                logger.warning(f"Direct report {name} HTTP {resp.status_code}: {resp.text[:250]}")
                return []
            except Exception as e:
                logger.warning(f"Direct report {name} err: {e}")
                time.sleep(2.0)
    return []


def _clean_suggest_list(items: list, is_neg: bool = False) -> list:
    out, seen = [], set()
    for x in (items or []):
        cx = sanitize_direct_negative(x) if is_neg else sanitize_direct_keyword(x, fix_typos=True, preserve_operators=False)
        if not cx:
            continue
        low = cx.lower()
        if low not in seen:
            seen.add(low)
            out.append(cx)
    return out


def _sanitize_cached_audit_dict(res: dict) -> dict:
    if not isinstance(res, dict):
        return res
    mi = res.get("market_intel")
    if isinstance(mi, dict):
        if isinstance(mi.get("suggestions"), list):
            mi["suggestions"] = _clean_suggest_list(mi["suggestions"], False)[:22]
        if isinstance(mi.get("commercial_ideas"), list):
            mi["commercial_ideas"] = _clean_suggest_list(mi["commercial_ideas"], False)[:12]
        if isinstance(mi.get("negative_ideas"), list):
            mi["negative_ideas"] = _clean_suggest_list(mi["negative_ideas"], True)[:10]
        if isinstance(mi.get("competitor_phrases"), list):
            mi["competitor_phrases"] = _clean_suggest_list(mi["competitor_phrases"], False)[:12]
    qs = res.get("queries")
    if isinstance(qs, dict) and isinstance(qs.get("to_add"), list):
        for item in qs["to_add"]:
            if isinstance(item, dict) and item.get("query"):
                item["query"] = sanitize_direct_keyword(item["query"], fix_typos=True, preserve_operators=False) or item["query"]
    lai = res.get("local_ai")
    if isinstance(lai, dict) and isinstance(lai.get("ad_variants"), list):
        for av in lai["ad_variants"]:
            if isinstance(av, dict):
                san = sanitize_direct_ad_fields(title1=av.get("title1") or "", title2=av.get("title2") or "", text=av.get("text") or "")
                for k_field in ("title1", "title2", "text"):
                    if san[k_field]:
                        av[k_field] = san[k_field]
    return res


_GEO_REGION_NAMES = {
    0: "Все регионы", 1: "Москва и область", 2: "Санкт-Петербург", 3: "Центральный ФО",
    4: "Белгород", 5: "Иваново", 6: "Калуга", 7: "Кострома", 8: "Курск", 9: "Липецк",
    10: "Орёл", 11: "Рязань", 12: "Смоленск", 13: "Тамбов", 14: "Тверь", 15: "Тула",
    16: "Ярославль", 17: "Северо-Западный ФО", 18: "Петрозаводск", 19: "Сыктывкар",
    20: "Архангельск", 21: "Вологда", 22: "Калининград", 23: "Мурманск", 24: "Великий Новгород",
    25: "Псков", 26: "Южный ФО", 28: "Махачкала", 30: "Нальчик", 33: "Владикавказ",
    35: "Краснодар", 36: "Ставрополь", 37: "Астрахань", 38: "Волгоград", 39: "Ростов-на-Дону",
    40: "Приволжский ФО", 41: "Йошкар-Ола", 42: "Саранск", 43: "Казань", 44: "Ижевск",
    45: "Чебоксары", 46: "Киров", 47: "Нижний Новгород", 48: "Оренбург", 49: "Пенза",
    50: "Пермь", 51: "Самара", 52: "Уральский ФО", 53: "Курган", 54: "Екатеринбург",
    55: "Тюмень", 56: "Челябинск", 57: "Ханты-Мансийск", 58: "Салехард", 59: "Сибирский ФО",
    62: "Красноярск", 63: "Иркутск", 64: "Кемерово", 65: "Новосибирск", 66: "Омск",
    67: "Томск", 68: "Чита", 73: "Дальневосточный ФО", 74: "Якутск", 75: "Владивосток",
    76: "Хабаровск", 77: "Благовещенск", 149: "Беларусь", 159: "Казахстан", 166: "СНГ",
    172: "Уфа", 191: "Брянск", 192: "Владимир", 193: "Воронеж", 194: "Саратов",
    195: "Ульяновск", 197: "Барнаул", 198: "Улан-Удэ", 213: "Москва", 239: "Сочи",
    240: "Тольятти", 977: "Крым", 10174: "СПб и Ленобласть", 102444: "Северо-Кавказский ФО",
    10995: "Краснодарский край", 11029: "Ростовская обл.", 11116: "Татарстан",
    11119: "Самарская обл.", 11146: "Свердловская обл.", 11162: "Свердловская обл.",
    11225: "Челябинская обл.", 11316: "Новосибирская обл.",
}


def _format_direct_regions(region_ids: list) -> str:
    if not region_ids:
        return "Россия (#225)"
    pos, neg = [], []
    for raw_r in region_ids:
        try:
            rid = int(raw_r)
        except Exception:
            continue
        ar = abs(rid)
        lbl = _GEO_REGION_NAMES.get(ar) or ("Россия" if ar == 225 else f"Регион #{ar}")
        if rid < 0:
            neg.append(f"-{lbl}")
        else:
            pos.append(f"{lbl} (#{ar})" if ar != 225 else "Россия (#225)")
    out = ", ".join(dict.fromkeys(pos)) if pos else "Все"
    if neg:
        out += " (кроме: " + ", ".join(dict.fromkeys(neg[:5])) + (f" +{len(neg)-5}" if len(neg) > 5 else "") + ")"
    return out


_NON_COMP_DOMAINS = (
    "example-clinic.ru", "wildberries.", "ozon.", "dns-shop.", "market.yandex.", "avito.",
    "youtube.", "youtu.be", "rutube.", "auto.ru", "lamoda.", "wikipedia.", "wikidata.",
    "autonews.", "mail.ru", "otvet.", "dzen.ru", "zen.yandex", "habr.", "pikabu.",
    "vk.com", "ok.ru", "t.me", "drive2.", "drom.", "irecommend.", "otzovik.",
    "prodoctorov.", "sberhealth.", "2gis.", "zoon.", "hh.ru", "superjob.", "consultant.",
    "garant.", "studwood.", "cyberleninka.", "dic.academic.", "roblox", "steam",
    "gaming", "kpfu.", "osu.ru", ".edu", ".gov.", "znanija.", "uchi.ru",
    "brelata.", "kfsamara.", "yandex.ru", "ya.ru", "medelement.", "msu.ru", "spbu.ru",
    "brandwiki.", "label-men.", "retailrocket.", "fobosworld.", "microsoft.", "apple.", "google.",
)
_MED_STRICT_RE = re.compile(
    r"(?:\b(?:кт|мрт|узи|лпу|руд)\b|\b(?:медтех|медоборуд|медицин|клиник|больниц|хирург|диагност|рентген|томограф|маммограф|инъектор|инжектор|кольпоскоп|офтальм|автореф|дефибрил|инфуз|стерил|флюорограф|кроват|анализатор|реабилитац|DemoBeds|DemoMed|sinopower|medrad|salient|drgem|mindray|huvitz|aloka|дуг[аиеу]|ангиограф))",
    re.I,
)
_MED_CTX_MARKERS = (
    "мед", "клиник", "больниц", "хирург", "диагност", "рентген", "томограф", "маммограф",
    "инъектор", "инжектор", "узи", "кольпоскоп", "офтальм", "автореф", "дефибрил", "инфуз", "стерил",
    "регистрационн", "руд", "флюорограф", "кроват", "анализатор", "реабилитац", "дуга", "дуги",
    "DemoBeds", "оборудован", "аппарат", "прибор", "медтех", "медоборуд", "кт", "мрт",
    "sinopower", "medrad", "salient", "drgem", "mindray", "huvitz", "electro", "электрон", "амико",
)
_MED_COMP_KEEP_MARKERS = _MED_CTX_MARKERS + (
    "лпу", "здоров", "постав", "дилер", "производител", "каталог", "в наличии",
    "купить", "цена", "стоимость", "med", "zdrav", "lab", "clinic", "medtech",
)
_JUNK_SERP_MARKERS = (
    "топлив", "автомобил", "бензин", "дизел", "форсунк", "двс", "роблокс", "roblox",
    "майнкрафт", "minecraft", "скачать", "реферат", "википед", "авито", "ваканси",
    "университет", "институт образован", "федеральный университет", "филиал огу",
    "кафедра", "факультет", "онлайн-игр", "бесплатная игра", "шашлык", "доставка еды",
    "калькулятор", "клубочков", "формула ", "студент", "дипломн", "решебник",
    "что такое", "простыми словами", "виды брендов", "энциклопедия", "где находится",
    "в моем компьютере", "в вашем компьютере", "для юристов", "ветеринар",
)


def _extract_phrases_from_comp_text(txt: str, seed_toks: list) -> list:
    low = re.sub(r"[^a-zа-яё0-9\s\-]", " ", (txt or "").lower())
    low = re.sub(r"\s+", " ", low).strip()
    if not low or any(jm in low for jm in _JUNK_SERP_MARKERS):
        return []
    stop_w = {"www", "http", "https", "руб", "официальный", "сайт", "интернет", "магазин", "компания", "подробнее", "каталог", "доставка", "россия", "москва", "ооо"}
    chunks = re.split(r"[|•·/,.;:!?()—–]+", (txt or "").lower())
    out = []
    for ch in chunks:
        ch_c = re.sub(r"[^a-zа-яё0-9\s\-]", " ", ch).strip()
        toks = [w for w in ch_c.split() if len(w) >= 2 and w not in stop_w]
        if 2 <= len(toks) <= 6:
            cand = " ".join(toks)
            if (not seed_toks or any(st[:4] in cand for st in seed_toks if len(st) >= 4)) and cand not in out:
                out.append(cand)
    if not out:
        toks = [w for w in low.split() if len(w) >= 3 and w not in stop_w]
        if 2 <= len(toks) <= 6:
            cand = " ".join(toks[:5])
            if not seed_toks or any(st[:4] in cand for st in seed_toks if len(st) >= 4):
                out.append(cand)
    return out


_KNOWN_COMPETITOR_BRANDS = (
    ("medrad", "Medrad / Bayer (США)"),
    ("stellant", "Medrad Stellant (Bayer)"),
    ("ulrich", "Ulrich Medical (Германия)"),
    ("guerbet", "Guerbet (Франция)"),
    ("nemoto", "Nemoto (Япония)"),
    ("bracco", "Bracco Empower"),
    ("topcon", "Topcon (Япония)"),
    ("nidek", "Nidek (Япония)"),
    ("shin-nippon", "Shin-Nippon (Япония)"),
    ("potec", "Potec (Корея)"),
    ("tomey", "Tomey (Япония)"),
    ("mindray", "Mindray (Китай)"),
    ("sonoscape", "SonoScape"),
    ("hitachi", "Hitachi / Fujifilm"),
    ("toshiba", "Toshiba / Canon Medical"),
    ("canon", "Canon Medical"),
    ("siemens", "Siemens Healthineers"),
    ("philips", "Philips Healthcare"),
    ("ge ", "GE HealthCare"),
    ("samsung", "Samsung Medison"),
    ("электрон", "НИПК Электрон"),
    ("амико", "АМИКО"),
    ("гелпик", "С.П. Гелпик"),
    ("медин", "Мединдустрия Сервис"),
    ("армед", "Армед"),
    ("delrus", "Дельрус"),
    ("stormoff", "Штормофф"),
)


def _fetch_suggest_and_serp(query_seed: str):
    q = re.sub(r"\s+", " ", (query_seed or "").strip())
    if not q:
        return {"seed": "", "suggestions": [], "commercial_ideas": [], "negative_ideas": [], "competitors": [], "competitor_queries": [], "serp_note": "Нет базового запроса"}
    q_low = q.lower()
    has_med = bool(_MED_STRICT_RE.search(q_low))
    if "бренд" in q_low or "DemoMed" in q_low:
        q_sug = "поставщик медоборудования"
    elif any(w in q_low for w in ("ремонт", "сервис", "лиценз")) and not has_med:
        q_sug = "ремонт медоборудования москва"
    else:
        q_sug = q if has_med else f"{q} медоборудование"
    suggestions, commercial_ideas, negative_ideas = [], [], []
    competitors, competitor_queries = [], []
    seen_cq_q, seen_brands = set(), set()

    q_variants = [q_sug, f"{q_sug} купить", f"{q_sug} цена", f"{q_sug} аналог", f"{q_sug} поставщик"]
    if "инже" in q_sug.lower():
        q_variants.extend(["инжектор для кт купить", "инъектор контрастный кт цена"])
    elif "мрт" in q_sug.lower() or "ремонт" in q_sug.lower():
        q_variants.extend(["ремонт медоборудования москва", "техническое обслуживание мрт кт"])
    elif "окт" in q_sug.lower() or "huvitz" in q_sug.lower():
        q_variants.extend(["авторефрактометр huvitz купить", "оптический когерентный томограф цена"])
    elif "DemoMed" in q_low or "бренд" in q_low:
        q_variants.extend(["DemoMed оборудование", "медицинское оборудование купить москва кп"])

    def _add_raw_sug(s: str, engine_lbl: str):
        s_clean = re.sub(r"\s+", " ", (s or "").strip())
        if not s_clean or len(s_clean) < 4 or any(jm in s_clean.lower() for jm in _JUNK_SERP_MARKERS):
            return
        low = s_clean.lower()
        for br_k, br_title in _KNOWN_COMPETITOR_BRANDS:
            if br_k in low and br_title not in seen_brands:
                seen_brands.add(br_title)
                competitors.append({
                    "domain": f"Конкурент: {br_title}",
                    "title": f"Упоминается в спросе рядом с «{q_sug}»",
                    "snippet": f"Запрос из живого поиска: «{s_clean}»",
                    "url": "",
                })
        if s_clean not in suggestions:
            suggestions.append(s_clean)
            if any(w in low for w in ("бу", "б/у", "авито", "инструкция", "отзыв", "схема", "скачать", "форум", "ваканси", "своими руками")):
                if s_clean not in negative_ideas:
                    negative_ideas.append(s_clean)
            elif any(w in low for w in ("купить", "цена", "стоимость", "кп", "россия", "москва", "официальн", "характеристик", "в наличии", "поставщик", "тендер", "аналог", "лизинг", "сервис", "ремонт", "то")):
                if s_clean not in commercial_ideas:
                    commercial_ideas.append(s_clean)
                if low not in seen_cq_q:
                    seen_cq_q.add(low)
                    competitor_queries.append({"query": s_clean, "domain": engine_lbl, "source": f"Живой спрос ({engine_lbl})"})
            elif len(s_clean.split()) >= 2 and low not in seen_cq_q:
                seen_cq_q.add(low)
                competitor_queries.append({"query": s_clean, "domain": engine_lbl, "source": f"Живой спрос ({engine_lbl})"})

    try:
        with httpx.Client(timeout=5) as client:
            for part_q in dict.fromkeys(q_variants[:6]):
                try:
                    r = client.get("https://suggest.yandex.ru/suggest-ya.cgi", params={"part": part_q, "v": "4", "uil": "ru"})
                    if r.status_code == 200:
                        data = r.json()
                        raw = data[1] if isinstance(data, list) and len(data) > 1 else []
                        for item in raw[:8]:
                            _add_raw_sug(item[0] if isinstance(item, list) else str(item), "Яндекс")
                except Exception:
                    pass
                try:
                    rg = client.get("https://suggestqueries.google.com/complete/search", params={"client": "firefox", "hl": "ru", "q": part_q})
                    if rg.status_code == 200:
                        dg = rg.json()
                        rawg = dg[1] if isinstance(dg, list) and len(dg) > 1 else []
                        for item in rawg[:6]:
                            _add_raw_sug(str(item), "Google")
                except Exception:
                    pass
    except Exception:
        pass

    serp_note = f"Живой спрос Яндекса и Google ({len(competitor_queries)} запросов)"
    return {
        "seed": q,
        "suggestions": _clean_suggest_list(suggestions, False)[:18],
        "commercial_ideas": _clean_suggest_list(commercial_ideas, False)[:12],
        "negative_ideas": _clean_suggest_list(negative_ideas, True)[:8],
        "competitors": competitors[:8],
        "competitor_queries": competitor_queries[:18],
        "serp_note": serp_note,
    }


SAFE_BUYER_AND_PROD_WORDS = {
    "для", "под", "при", "или", "без", "мед", "цена", "цены", "купить", "стоимость", "аппарат",
    "оборудование", "бинокулярный", "цифровой", "портативный", "напольный", "медицинское", "медицинский",
    "клиника", "клиники", "больница", "россия", "москва", "санкт", "петербург", "новосибирск",
    "екатеринбург", "воронеж", "краснодар", "ростов", "дону", "самара", "казань", "омск",
    "пермь", "уфа", "челябинск", "красноярск", "волгоград", "томск", "ставрополь", "рязань",
    "тюмень", "иркутск", "хабаровск", "владивосток", "сочи", "ульяновск", "ярославль", "нижний", "новгород",
    "район", "область", "край", "город", "товаров", "крупное", "аппаратура",
}

def _extract_negative_candidates(zero_queries: list, camp_name: str, existing_negatives: list, ml_bad_words: list = None, win_queries: list = None, active_words: set = None):
    camp_words = set(re.findall(r"[a-zа-яё0-9]+", (camp_name or "").lower()))
    exist_set = {w.strip("-!\"[] ").lower() for w in existing_negatives}
    ml_bad_set = set(ml_bad_words or [])
    win_words = {t for wq in (win_queries or []) for t in re.findall(r"[a-zа-яё0-9]+", (wq.get("query") or "").lower())}
    act_words = set(active_words or set())
    counts = defaultdict(float)
    for q in zero_queries:
        cost = q.get("cost", 0)
        ai_risk = (100 - q.get("ai_score", 50)) / 50.0
        tokens = re.findall(r"[a-zа-яё0-9\-/]+", (q.get("query") or "").lower())
        for tok in tokens:
            SAFE_ROOT_PREFIXES = (
                "медтехник", "медоборудован", "аппарат", "краснодар", "омск", "пятигорск", "белгород",
                "ростов", "самар", "казан", "новосиб", "екатеринб", "воронеж", "тюмен", "челябин",
                "перм", "волгоград", "саратов", "томск", "иркутск", "сочи", "тул", "твер", "калуг",
                "рязан", "ставропол", "ярослав", "ульян", "нижн", "новгород", "капан",
            )
            if (
                len(tok) < 3
                or tok in camp_words
                or tok in exist_set
                or tok in SAFE_BUYER_AND_PROD_WORDS
                or tok in win_words
                or tok in act_words
                or tok.isdigit()
                or any(tok.startswith(p) for p in SAFE_ROOT_PREFIXES)
            ):
                continue
            if tok in STOP_TOKEN_CANDIDATES or tok in ml_bad_set or (q.get("criterion") == "AUTOTARGETING" and cost >= 400) or (q.get("zero_lead_bleed") and cost >= 10):
                mult = 2.5 if (tok in STOP_TOKEN_CANDIDATES or tok in ml_bad_set) else 1.0
                counts[tok] += cost * mult * max(ai_risk, 0.5)
    ranked = sorted(counts.items(), key=lambda x: -x[1])
    res = [w for w, _ in ranked if w in STOP_TOKEN_CANDIDATES or w in ml_bad_set]
    for w, _ in ranked:
        if w not in res:
            res.append(w)
        if len(res) >= 18:
            break
    return res[:18]


def build_forecast_horizons(cid: str, base: dict, opt: dict, acct_avg_check: float, acct_cr: float, ml_bundle: dict = None):
    days_observed = max(base.get("days_observed", 30), 1)
    daily_cost = base["cost"] / days_observed
    daily_impr = base["impressions"] / days_observed
    daily_clicks = base["clicks"] / days_observed
    emp_daily_conv = base["eff_leads"] / days_observed

    # Смешиваем фактическую скорость лидов и ML-регрессор (GradientBoosting)
    ml_daily = predict_ml_daily_conv(
        ml_bundle, cid, daily_cost, daily_clicks, daily_impr,
        base["ctr"], base["cpc"], base.get("bounce", 35.0)
    )
    if emp_daily_conv > 0 and ml_daily > 0:
        daily_conv = emp_daily_conv * 0.65 + ml_daily * 0.35
    elif emp_daily_conv > 0:
        daily_conv = emp_daily_conv
    else:
        daily_conv = ml_daily * 0.5

    save_ratio = min(max(opt.get("waste_share", 0.0), 0.0), 0.78)
    cpc_improve = opt.get("cpc_improve", 0.0)
    cvr_improve = opt.get("cvr_improve", 0.15)

    opt_daily_cost = daily_cost * (1.0 - save_ratio * 0.65)
    opt_cpc = (base["cpc"] * (1.0 - cpc_improve)) if base["cpc"] > 0 else 0.0
    opt_daily_clicks = (opt_daily_cost / opt_cpc) if opt_cpc > 0 else daily_clicks

    base_cvr = (daily_conv / daily_clicks) if daily_clicks > 0 else 0.0
    if base_cvr == 0 and base["direct_conv"] > 0 and daily_clicks > 0:
        base_cvr = (base["direct_conv"] / days_observed) / daily_clicks * 0.6
    elif base_cvr == 0:
        base_cvr = 0.012
    opt_cvr = min(base_cvr * (1.0 + cvr_improve) * (1.0 + save_ratio * 0.8), 0.18)

    opt_ml_daily = predict_ml_daily_conv(
        ml_bundle, cid, opt_daily_cost, opt_daily_clicks,
        daily_impr * (1.0 + opt.get("ctr_improve", 0.12)),
        base["ctr"] * (1.0 + opt.get("ctr_improve", 0.12)),
        opt_cpc, max(base.get("bounce", 35.0) * 0.78, 12.0),
    )
    opt_daily_leads = max(opt_daily_clicks * opt_cvr, opt_ml_daily * 0.65)
    opt_ctr = base["ctr"] * (1.0 + opt.get("ctr_improve", 0.15))
    opt_daily_impr = (opt_daily_clicks / (opt_ctr / 100.0)) if opt_ctr > 0 else daily_impr

    cr_deal = (base["deals"] / base["leads"]) if base["leads"] > 0 and base["deals"] > 0 else (acct_cr / 100.0 if acct_cr > 0 else 0.15)
    avg_check = (base["revenue"] / base["won_or_deals"]) if base.get("won_or_deals", 0) > 0 and base["revenue"] > 0 else (acct_avg_check if acct_avg_check > 0 else 250000.0)

    horizons = {}
    for h in (7, 30, 90, 365):
        c_cost = round(daily_cost * h)
        c_clicks = round(daily_clicks * h)
        c_impr = round(daily_impr * h)
        c_leads = round(daily_conv * h, 1)
        c_deals = round(c_leads * cr_deal, 1)
        c_rev = round(c_deals * avg_check * 0.35)

        o_cost = round(opt_daily_cost * h)
        o_clicks = round(opt_daily_clicks * h)
        o_impr = round(opt_daily_impr * h)
        o_leads = round(opt_daily_leads * h, 1)
        o_deals = round(o_leads * cr_deal, 1)
        o_rev = round(o_deals * avg_check * 0.40)

        horizons[str(h)] = {
            "days": h,
            "current": {
                "cost": c_cost, "impressions": c_impr, "clicks": c_clicks,
                "cpc": round(base["cpc"], 1), "leads": c_leads,
                "cpl": round(c_cost / c_leads) if c_leads > 0 else 0,
                "deals": c_deals, "revenue": c_rev,
                "romi": round((c_rev - c_cost) / c_cost * 100, 1) if c_cost > 0 else 0.0,
            },
            "optimized": {
                "cost": o_cost, "impressions": o_impr, "clicks": o_clicks,
                "cpc": round(opt_cpc, 1), "leads": o_leads,
                "cpl": round(o_cost / o_leads) if o_leads > 0 else 0,
                "deals": o_deals, "revenue": o_rev,
                "romi": round((o_rev - o_cost) / o_cost * 100, 1) if o_cost > 0 else 0.0,
            },
        }

    return {
        "horizons": horizons,
        "params": {
            "days_observed": days_observed,
            "daily_cost": round(daily_cost, 2),
            "daily_clicks": round(daily_clicks, 2),
            "daily_impr": round(daily_impr, 2),
            "daily_leads": round(daily_conv, 3),
            "base_cpc": round(base["cpc"], 2),
            "base_ctr": round(base["ctr"], 2),
            "opt_daily_cost": round(opt_daily_cost, 2),
            "opt_cpc": round(opt_cpc, 2),
            "opt_daily_clicks": round(opt_daily_clicks, 2),
            "opt_daily_leads": round(opt_daily_leads, 3),
            "opt_ctr": round(opt_ctr, 2),
            "cr_deal": round(cr_deal, 4),
            "avg_check": round(avg_check),
            "ml_used": bool((ml_bundle or {}).get("reg_model") is not None),
            "check_source": "по этой кампании" if (base.get("won_or_deals", 0) > 0 and base["revenue"] > 0) else "по среднему чеку CRM",
        },
    }



def _norm_kw_text(s: str) -> str:
    base = (s or "").split(" -")[0]
    base = re.sub(r'[!"\[\]+]', ' ', base.lower())
    return re.sub(r"\s+", " ", base).strip()


def _clean_direct_keyword(raw: str) -> str:
    return sanitize_direct_keyword(raw, fix_typos=True, preserve_operators=False)



def _fetch_all_keywords_direct(token: str, cid_int: int, states=("ON", "SUSPENDED")) -> list:
    all_kws, offset = [], 0
    for _ in range(15):
        rk = _direct_post(token, "keywords", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "States": list(states)},
            "FieldNames": ["Id", "Keyword", "AdGroupId", "Bid", "State", "Status", "AutotargetingCategories"],
            "Page": {"Limit": 1000, "Offset": offset},
        })
        res = rk.get("result") or {}
        batch = res.get("Keywords") or []
        all_kws.extend(batch)
        lim = res.get("LimitedBy")
        if not lim or not batch:
            break
        offset = int(lim)
    return all_kws


def _fetch_adgroups_direct(token: str, cid_int: int) -> list:
    all_ags, offset = [], 0
    fields = ["Id", "Name", "Status", "ServingStatus", "Type", "RegionIds", "NegativeKeywords"]
    for _ in range(10):
        rg = _direct_post(token, "adgroups", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int]},
            "FieldNames": fields,
            "Page": {"Limit": 1000, "Offset": offset},
        })
        if rg.get("error") and fields != ["Id", "Name", "Status", "Type"]:
            fields = ["Id", "Name", "Status", "Type", "RegionIds"]
            rg = _direct_post(token, "adgroups", "get", {
                "SelectionCriteria": {"CampaignIds": [cid_int]},
                "FieldNames": fields,
                "Page": {"Limit": 1000, "Offset": offset},
            })
        res = rg.get("result") or {}
        batch = res.get("AdGroups") or []
        all_ags.extend(batch)
        lim = res.get("LimitedBy")
        if not lim or not batch:
            break
        offset = int(lim)
    return all_ags


def _fetch_suggest_and_serp_multi(seeds: list) -> dict:
    clean_seeds = []
    seen_s = set()
    for s in seeds:
        q = re.sub(r"\s+", " ", _norm_kw_text(s))
        if q and q not in seen_s and len(q) >= 3:
            seen_s.add(q)
            clean_seeds.append(q)
        if len(clean_seeds) >= 3:
            break
    if not clean_seeds:
        return {"seed": "", "suggestions": [], "commercial_ideas": [], "negative_ideas": [], "competitors": [], "competitor_phrases": [], "serp_note": "Нет базового запроса"}

    def _one_sug(extra_q):
        out = []
        try:
            with httpx.Client(timeout=3.0) as client:
                r = client.get("https://suggest.yandex.ru/suggest-ya.cgi", params={"part": extra_q, "v": "4", "uil": "ru"})
                if r.status_code == 200:
                    data = r.json()
                    raw = data[1] if isinstance(data, list) and len(data) > 1 else []
                    for item in raw[:8]:
                        s = item[0] if isinstance(item, list) else str(item)
                        if s:
                            out.append(s)
        except Exception:
            pass
        return out

    with ThreadPoolExecutor(max_workers=3) as sp:
        f_all = [sp.submit(_fetch_suggest_and_serp, eq) for eq in clean_seeds[:3]]
        all_res = [f.result() for f in f_all]

    primary = dict(all_res[0]) if all_res else {"seed": clean_seeds[0], "suggestions": [], "commercial_ideas": [], "negative_ideas": [], "competitors": [], "competitor_queries": [], "serp_note": ""}
    sugs = list(primary.get("suggestions") or [])
    comm = list(primary.get("commercial_ideas") or [])
    neg_id = list(primary.get("negative_ideas") or [])
    comps = list(primary.get("competitors") or [])
    cq_meta = list(primary.get("competitor_queries") or [])
    seen_doms = {(c.get("domain") or "").lower() for c in comps if c.get("domain")}
    seen_cq0 = {(c.get("query") or "").lower() for c in cq_meta if c.get("query")}
    for extra_r in all_res[1:]:
        for c in (extra_r.get("competitors") or []):
            dm = (c.get("domain") or "").lower()
            if dm and dm not in seen_doms and len(comps) < 10:
                seen_doms.add(dm)
                comps.append(c)
        for cq in (extra_r.get("competitor_queries") or []):
            ql = (cq.get("query") or "").lower()
            if ql and ql not in seen_cq0:
                seen_cq0.add(ql)
                cq_meta.append(cq)
        for s in (extra_r.get("suggestions") or []):
            if any(jm in s.lower() for jm in _JUNK_SERP_MARKERS):
                continue
            if s not in sugs:
                sugs.append(s)
                low = s.lower()
                if any(w in low for w in ("бу", "б/у", "авито", "инструкция", "отзыв", "ремонт", "схема", "скачать", "форум", "ваканси")):
                    if s not in neg_id:
                        neg_id.append(s)
                elif any(w in low for w in ("купить", "цена", "стоимость", "кп", "россия", "москва", "официальн", "характеристик", "в наличии", "поставщик", "тендер")):
                    if s not in comm:
                        comm.append(s)
    primary["competitors"] = comps[:10]
    if len(clean_seeds) > 1:
        primary["seed"] = ", ".join(clean_seeds[:2])

    comp_phrases = [c["query"] for c in cq_meta if c.get("query")]
    seen_cq = {c.lower() for c in comp_phrases}
    seed_main_toks = [w for w in re.findall(r"[a-zа-яё0-9]+", " ".join(clean_seeds).lower()) if len(w) >= 4]
    for c in comps:
        for ph in _extract_phrases_from_comp_text(c.get("title") or "", seed_main_toks) + _extract_phrases_from_comp_text(c.get("snippet") or "", seed_main_toks):
            if ph.lower() not in seen_cq:
                seen_cq.add(ph.lower())
                comp_phrases.append(ph)
                cq_meta.append({"query": ph, "domain": c.get("domain") or "", "source": f"Выдача конкурента ({c.get('domain') or 'Поиск'})"})
    for cm in _clean_suggest_list(comm, False)[:10]:
        if cm.lower() not in seen_cq:
            seen_cq.add(cm.lower())
            cq_meta.append({"query": cm, "domain": "yandex.ru", "source": "Живой спрос Яндекса"})

    primary["suggestions"] = _clean_suggest_list(sugs, False)[:22]
    primary["commercial_ideas"] = _clean_suggest_list(comm, False)[:12]
    primary["negative_ideas"] = _clean_suggest_list(neg_id, True)[:10]
    primary["competitor_phrases"] = _clean_suggest_list(comp_phrases, False)[:12]
    primary["competitor_queries"] = cq_meta[:22]
    return primary


def _extract_crm_camp_and_terms(db, cid: str, camp_name: str, start_iso: str, end_iso: str) -> tuple:
    cid_s = str(cid)
    cname_low = (camp_name or "").strip().lower()
    seen_leads, seen_t12, seen_junk, seen_deals = set(), set(), set(), set()
    won_rev = 0
    by_term = defaultdict(lambda: {"term": "", "leads": 0, "tier12": 0, "junk": 0, "deals": 0, "revenue": 0})
    try:
        from app.self_check import is_lead_qualified_events
        lead_qual_info = defaultdict(lambda: {"evs": [], "has_deal": False, "junk": False, "terms": set()})
        for ev in db.query(Event).all():
            d_iso = _ev_date_iso(ev.time)
            if not d_iso or d_iso < start_iso or d_iso > end_iso:
                continue
            uc = (ev.utm_campaign or "").lower()
            uco = (ev.utm_content or "").lower()
            if not (cid_s in uc or cid_s in uco or (cname_low and uc == cname_low)):
                continue
            st_l = (ev.status or "").lower()
            is_junk = ("некачеств" in st_l or "брак" in st_l or "спам" in st_l)
            term = (ev.utm_term or "").strip()
            tk = _norm_kw_text(term) if (term and not term.startswith("{") and "autotargeting" not in term.lower()) else ""
            if tk and not by_term[tk]["term"]:
                by_term[tk]["term"] = term
            if ev.lead_id:
                lid = str(ev.lead_id)
                seen_leads.add(lid)
                lqi = lead_qual_info[lid]
                lqi["evs"].append(ev)
                if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0:
                    lqi["has_deal"] = True
                if is_junk:
                    lqi["junk"] = True
                if tk:
                    lqi["terms"].add(tk)
            if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0:
                did = str(ev.entity_id)
                if did not in seen_deals:
                    seen_deals.add(did)
                    if "успешн" in st_l:
                        won_rev += int(ev.amount or 0)
                if tk:
                    by_term[tk]["deals"] += 1
                    if "успешн" in st_l:
                        by_term[tk]["revenue"] += int(ev.amount or 0)
        for lid, lqi in lead_qual_info.items():
            is_qual_l, _ = is_lead_qualified_events(lqi["evs"], has_deal=lqi["has_deal"])
            if is_qual_l:
                seen_t12.add(lid)
            elif lqi["junk"]:
                seen_junk.add(lid)
            for tk in lqi["terms"]:
                bt = by_term[tk]
                bt["leads"] += 1
                if is_qual_l:
                    bt["tier12"] += 1
                elif lqi["junk"]:
                    bt["junk"] += 1
    except Exception as e:
        logger.debug(f"_extract_crm_camp_and_terms skip: {e}")

    summary = {
        "leads": len(seen_leads),
        "tier12": len(seen_t12),
        "junk": len(seen_junk),
        "deals": len(seen_deals),
        "revenue": won_rev,
    }
    return summary, by_term


def analyze_campaign_deep(db, cid: str, date_from: str, date_to: str, crm_row: dict, acct_avg_check: float = 250000.0, acct_cr: float = 15.0, force: bool = False, compare_mode: str = 'custom', cmp_from: str = "", cmp_to: str = ""):
    try:
        dt_to = datetime.strptime(date_to, "%Y-%m-%d")
        dt_from = datetime.strptime(date_from, "%Y-%m-%d")
    except Exception:
        dt_to = datetime.now()
        dt_from = dt_to - timedelta(days=30)
    if dt_from > dt_to:
        dt_from, dt_to = dt_to, dt_from
    if (dt_to - dt_from).days > 365:
        dt_from = dt_to - timedelta(days=365)
    df_str, dt_str = dt_from.strftime("%Y-%m-%d"), dt_to.strftime("%Y-%m-%d")
    days_observed = max((dt_to - dt_from).days + 1, 1)

    has_custom_cmp = False
    cmp_from_s, cmp_to_s = (cmp_from or "").strip(), (cmp_to or "").strip()
    if cmp_from_s and cmp_to_s:
        try:
            prev_from_dt = datetime.strptime(cmp_from_s, "%Y-%m-%d")
            prev_to_dt = datetime.strptime(cmp_to_s, "%Y-%m-%d")
            if prev_from_dt > prev_to_dt:
                prev_from_dt, prev_to_dt = prev_to_dt, prev_from_dt
            if (prev_to_dt - prev_from_dt).days > 365:
                prev_from_dt = prev_to_dt - timedelta(days=365)
            has_custom_cmp = True
        except Exception:
            has_custom_cmp = False
    if not has_custom_cmp:
        prev_to_dt = dt_from - timedelta(days=1)
        prev_from_dt = prev_to_dt - timedelta(days=days_observed - 1)
    prev_days_observed = max((prev_to_dt - prev_from_dt).days + 1, 1)
    pdf_str, pdt_str = prev_from_dt.strftime("%Y-%m-%d"), prev_to_dt.strftime("%Y-%m-%d")

    sq_min_iso = (datetime.now() - timedelta(days=179)).strftime("%Y-%m-%d")
    sq_has_cur_window = (dt_str >= sq_min_iso)
    sq_cur_from = max(df_str, sq_min_iso)
    sq_has_prev_window = (pdt_str >= sq_min_iso)
    sq_prev_from = max(pdf_str, sq_min_iso)
    camp_filter = [{"Field": "CampaignId", "Operator": "EQUALS", "Values": [str(cid)]}]

    cache_key = f"{cid}:{df_str}:{dt_str}:{pdf_str}:{pdt_str}:{compare_mode}"
    db_date_key = _make_audit_db_key(df_str, dt_str, compare_mode, pdf_str if has_custom_cmp else "", pdt_str if has_custom_cmp else "")
    now = time.time()

    if not force:
        if cache_key in _AUDIT_CACHE and (now - _AUDIT_CACHE[cache_key]["ts"]) < _CACHE_TTL_SEC:
            return _sync_applied_overlay(db, str(cid), _AUDIT_CACHE[cache_key]["data"])
        try:
            snap_row = db.query(CompressedSnapshot).filter(
                CompressedSnapshot.kind == "camp_audit_full",
                CompressedSnapshot.entity_id == str(cid),
                CompressedSnapshot.date_key == db_date_key,
            ).first()
            if snap_row and snap_row.data_zlib:
                age_sec = (datetime.utcnow() - (snap_row.updated_at or datetime.utcnow())).total_seconds()
                if age_sec < _DB_CACHE_STALE_SEC:
                    cached_res = json.loads(zlib.decompress(snap_row.data_zlib).decode("utf-8"))
                    if isinstance(cached_res, dict) and cached_res.get("campaign_id"):
                        cached_res = _sync_applied_overlay(db, str(cid), cached_res)
                        _AUDIT_CACHE[cache_key] = {"ts": now, "data": cached_res}
                        if age_sec > _DB_CACHE_FRESH_SEC:
                            _spawn_bg_audit_refresh(str(cid), date_from, date_to, crm_row, acct_avg_check, acct_cr, compare_mode, cmp_from=cmp_from, cmp_to=cmp_to)
                        return cached_res
        except Exception as e:
            logger.debug(f"camp_audit_full read skip: {e}")

    token = _direct_token()
    if not token:
        return {"error": "Не задан токен YANDEX_DIRECT_TOKEN"}

    ml_bundle = get_ml_bundle(db)
    h_api = {"Authorization": f"Bearer {token}", "Accept-Language": "ru", "Content-Type": "application/json"}

    def _rest_camp():
        with httpx.Client(timeout=25) as client:
            rc = client.post("https://api.direct.yandex.com/json/v5/campaigns", headers=h_api, json={
                "method": "get",
                "params": {
                    "SelectionCriteria": {"Ids": [int(cid)]},
                    "FieldNames": ["Id", "Name", "Type", "Status", "State", "StatusClarification", "StartDate", "DailyBudget", "Funds", "NegativeKeywords", "ExcludedSites", "BlockedIps"],
                    "TextCampaignFieldNames": ["BiddingStrategy", "Settings", "AttributionModel"],
                    "UnifiedCampaignFieldNames": ["BiddingStrategy", "Settings", "AttributionModel"],
                }
            }).json()
            camps = (rc.get("result") or {}).get("Campaigns") or []
            return camps[0] if camps else {}

    def _rest_bms():
        with httpx.Client(timeout=25) as client:
            rb = client.post("https://api.direct.yandex.com/json/v5/bidmodifiers", headers=h_api, json={
                "method": "get",
                "params": {
                    "SelectionCriteria": {"CampaignIds": [int(cid)], "Levels": ["CAMPAIGN"]},
                    "FieldNames": ["Id", "Type", "Level"],
                    "MobileAdjustmentFieldNames": ["BidModifier"],
                    "TabletAdjustmentFieldNames": ["BidModifier"],
                    "SmartTvAdjustmentFieldNames": ["BidModifier"],
                    "DesktopAdjustmentFieldNames": ["BidModifier"],
                    "DemographicsAdjustmentFieldNames": ["Gender", "Age", "BidModifier"],
                    "RegionalAdjustmentFieldNames": ["RegionId", "BidModifier"],
                }
            }).json()
            return (rb.get("result") or {}).get("BidModifiers") or []

    def _rest_ads():
        with httpx.Client(timeout=25) as client:
            ra = client.post("https://api.direct.yandex.com/json/v5/ads", headers=h_api, json={
                "method": "get",
                "params": {
                    "SelectionCriteria": {"CampaignIds": [int(cid)], "States": ["ON", "SUSPENDED", "OFF"]},
                    "FieldNames": ["Id", "AdGroupId", "State", "Status", "Type", "AdCategories"],
                    "TextAdFieldNames": ["Title", "Title2", "Text", "Href", "SitelinkSetId", "VCardId", "DisplayUrlPath", "AdExtensions", "Mobile"],
                    "DynamicTextAdFieldNames": ["Text", "SitelinkSetId"],
                    "TextImageAdFieldNames": ["Href"],
                    "TextAdBuilderAdFieldNames": ["Href"],
                    "Page": {"Limit": 100},
                }
            }).json()
            if ra.get("error"):
                ra = client.post("https://api.direct.yandex.com/json/v5/ads", headers=h_api, json={
                    "method": "get",
                    "params": {
                        "SelectionCriteria": {"CampaignIds": [int(cid)], "States": ["ON", "SUSPENDED", "OFF"]},
                        "FieldNames": ["Id", "AdGroupId", "State", "Status", "Type"],
                        "TextAdFieldNames": ["Title", "Title2", "Text", "Href", "SitelinkSetId", "VCardId", "DisplayUrlPath", "Mobile"],
                        "Page": {"Limit": 100},
                    }
                }).json()
            return (ra.get("result") or {}).get("Ads") or []

    crit_filt = camp_filter + [{"Field": "CriterionType", "Operator": "EQUALS", "Values": ["KEYWORD"]}]
    with ThreadPoolExecutor(max_workers=5) as rest_pool, ThreadPoolExecutor(max_workers=2) as rep_pool:
        f_camp = rest_pool.submit(_rest_camp)
        f_kws = rest_pool.submit(_fetch_all_keywords_direct, token, int(cid), ("ON", "SUSPENDED"))
        f_ags = rest_pool.submit(_fetch_adgroups_direct, token, int(cid))
        f_bms = rest_pool.submit(_rest_bms)
        f_ads = rest_pool.submit(_rest_ads)

        f_rep_dev = rep_pool.submit(
            _fetch_report, token, f"dev_{cid}", "CAMPAIGN_PERFORMANCE_REPORT",
            ["AdNetworkType", "Device", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            df_str, dt_str, camp_filter, GOALS_LIST,
        )
        f_rep_cmp = rep_pool.submit(
            _fetch_report, token, f"cmp_{cid}", "CAMPAIGN_PERFORMANCE_REPORT",
            ["Date", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            df_str, dt_str, camp_filter, GOALS_LIST,
        )
        f_rep_cmp_prev = rep_pool.submit(
            _fetch_report, token, f"cmp_p_{cid}", "CAMPAIGN_PERFORMANCE_REPORT",
            ["Date", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            pdf_str, pdt_str, camp_filter, GOALS_LIST,
        )
        f_rep_sq = rep_pool.submit(
            _fetch_report, token, f"sq_cur_{cid}", "SEARCH_QUERY_PERFORMANCE_REPORT",
            ["Query", "CriterionType", "Impressions", "Clicks", "Cost", "Conversions"],
            sq_cur_from, dt_str, camp_filter, GOALS_LIST,
        ) if (sq_has_cur_window and sq_cur_from <= dt_str) else None
        f_rep_sq_prev = rep_pool.submit(
            _fetch_report, token, f"sq_prev_{cid}", "SEARCH_QUERY_PERFORMANCE_REPORT",
            ["Query", "CriterionType", "Impressions", "Clicks", "Cost", "Conversions"],
            sq_prev_from, pdt_str, camp_filter, GOALS_LIST,
        ) if (sq_has_prev_window and sq_prev_from <= pdt_str) else None
        f_rep_kw_cur = rep_pool.submit(
            _fetch_report, token, f"kw_cur_{cid}", "CRITERIA_PERFORMANCE_REPORT",
            ["CriterionId", "Criterion", "AdGroupId", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            df_str, dt_str, crit_filt, GOALS_LIST,
        )
        f_rep_kw_prev = rep_pool.submit(
            _fetch_report, token, f"kw_prev_{cid}", "CRITERIA_PERFORMANCE_REPORT",
            ["CriterionId", "Criterion", "AdGroupId", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            pdf_str, pdt_str, crit_filt, GOALS_LIST,
        )
        f_rep_pl = rep_pool.submit(
            _fetch_report, token, f"pl_{cid}", "CUSTOM_REPORT",
            ["Placement", "Impressions", "Clicks", "Cost", "BounceRate", "Conversions"],
            df_str, dt_str, camp_filter + [{"Field": "AdNetworkType", "Operator": "EQUALS", "Values": ["AD_NETWORK"]}], GOALS_LIST,
        )

        camp_info = f_camp.result()
        kws_all = f_kws.result()
        kws = [k for k in kws_all if (k.get("State") or "ON") == "ON"]
        kws_suspended = [k for k in kws_all if k.get("State") == "SUSPENDED"]
        adgroups = f_ags.result()
        bms = f_bms.result()
        ads = f_ads.result()

        _cname_seed = camp_info.get("Name") or crm_row.get("name") or f"Кампания #{cid}"
        def _clean_seed_phrase(raw_s: str) -> str:
            s_out = re.sub(r"\s+", " ", (raw_s or "").strip("!\"[] ")).strip()
            s_out = re.sub(r"\b[cс]\s+дуг([а-я]*)\b", r"с-дуга рентген", s_out, flags=re.I)
            s_out = re.sub(r"\bфункц\.?\s+", "функциональная ", s_out, flags=re.I)
            return re.sub(r"\s+", " ", s_out).strip()
        def _has_med_noun(s_val: str) -> bool:
            return bool(_MED_STRICT_RE.search(s_val or ""))
        _BAD_GROUP_WORDS = ("горяч", "тепл", "холодн", "локомотив", "тяжел", "тяжёл", "бренд", "ретарг", "коммерч", "фильтр", "тендер", "модели", "поиск", "рся")

        _kw_cands, _seen_ks = [], set()
        for k in kws:
            _kr = (k.get("Keyword") or "").split(" -")[0]
            if not _kr or "autotargeting" in _kr.lower():
                continue
            _kc = _clean_seed_phrase(_kr)
            if len(_kc) >= 5 and _has_med_noun(_kc) and _kc.lower() not in _seen_ks:
                _seen_ks.add(_kc.lower())
                _kw_cands.append(_kc)
        _kw_cands.sort(key=lambda s: (0 if 2 <= len(s.split()) <= 3 else (1 if len(s.split()) == 4 else 2), len(s)))
        _grp_cands = []
        for _g in adgroups:
            _gn_raw = re.sub(r"\([^)]*\)", " ", (_g.get("Name") or ""))
            for _part in re.split(r"[/|•,;]+", _gn_raw):
                _gn_c = _clean_seed_phrase(_part)
                if any(bw in _gn_c.lower() for bw in _BAD_GROUP_WORDS):
                    continue
                _gn_toks = [w for w in _gn_c.split() if len(w) >= 2 and w.lower() not in ("b2b", "поиск", "рся", "москва", "россия")]
                if 1 <= len(_gn_toks) <= 4:
                    _g_cand = _clean_seed_phrase(" ".join(_gn_toks[:3]))
                    if len(_g_cand) >= 5 and _has_med_noun(_g_cand) and _g_cand.lower() not in _seen_ks:
                        _seen_ks.add(_g_cand.lower())
                        _grp_cands.append(_g_cand)
        _kw_seeds_tmp = (_kw_cands[:2] + _grp_cands[:2] + _kw_cands[2:4])[:4]
        _cname_clean = _clean_seed_phrase(re.sub(r"[/|•()]+", " ", _cname_seed or ""))
        if _kw_seeds_tmp:
            _market_seeds = _kw_seeds_tmp[:3]
            if len(_market_seeds) < 3 and len(_cname_clean.split()) >= 2 and _has_med_noun(_cname_clean) and _cname_clean.lower() not in _seen_ks:
                _market_seeds.append(_cname_clean)
        else:
            _market_seeds = [_cname_clean]
        f_market = rest_pool.submit(_fetch_suggest_and_serp_multi, _market_seeds)

        rep_dev = f_rep_dev.result()
        rep_cmp = f_rep_cmp.result()
        rep_cmp_prev = f_rep_cmp_prev.result()
        rep_sq = f_rep_sq.result() if f_rep_sq else []
        rep_sq_prev = f_rep_sq_prev.result() if f_rep_sq_prev else []
        rep_kw_cur = f_rep_kw_cur.result()
        rep_kw_prev = f_rep_kw_prev.result()
        rep_pl = f_rep_pl.result()
        market_intel = f_market.result()

    sub = camp_info.get("TextCampaign") or camp_info.get("UnifiedCampaign") or {}
    bs = sub.get("BiddingStrategy") or {}
    search_bs = bs.get("Search") or {}
    net_bs = bs.get("Network") or {}
    _st_s = search_bs.get("BiddingStrategyType") or ""
    _st_n = net_bs.get("BiddingStrategyType") or ""
    strategy_type = (_st_s if _st_s and _st_s != "SERVING_OFF" else (_st_n or _st_s)) or "-"
    net_strategy_type = net_bs.get("BiddingStrategyType") or "-"
    weekly_budget, bid_ceiling, target_cpa, strat_goal_id = 0, None, None, None
    for src_bs in (search_bs, net_bs):
        st_cur = src_bs.get("BiddingStrategyType") or ""
        if st_cur == "WB_MAXIMUM_CLICKS" and not weekly_budget:
            p = src_bs.get("WbMaximumClicks") or {}
            weekly_budget = round((p.get("WeeklySpendLimit") or 0) / 1_000_000)
            bid_ceiling = round((p.get("BidCeiling") or 0) / 1_000_000, 1) if p.get("BidCeiling") else None
        elif st_cur == "AVERAGE_CPA" and not target_cpa:
            p = src_bs.get("AverageCpa") or {}
            weekly_budget = weekly_budget or round((p.get("WeeklySpendLimit") or 0) / 1_000_000)
            bid_ceiling = bid_ceiling or (round((p.get("BidCeiling") or 0) / 1_000_000, 1) if p.get("BidCeiling") else None)
            target_cpa = round((p.get("AverageCpa") or 0) / 1_000_000) if p.get("AverageCpa") else None
            strat_goal_id = p.get("GoalId")
        elif st_cur == "PAY_FOR_CONVERSION" and not target_cpa:
            p = src_bs.get("PayForConversion") or {}
            weekly_budget = weekly_budget or round((p.get("WeeklySpendLimit") or 0) / 1_000_000)
            target_cpa = round((p.get("Cpa") or 0) / 1_000_000) if p.get("Cpa") else None
            strat_goal_id = p.get("GoalId")
        elif st_cur == "AVERAGE_CPC" and not weekly_budget:
            p = src_bs.get("AverageCpc") or {}
            weekly_budget = round((p.get("WeeklySpendLimit") or 0) / 1_000_000)
            bid_ceiling = round((p.get("AverageCpc") or 0) / 1_000_000, 1) if p.get("AverageCpc") else None

    STRAT_RU_MAP = {
        "WB_MAXIMUM_CLICKS": "Максимум кликов",
        "AVERAGE_CPA": "Максимум конверсий (средняя CPA)",
        "PAY_FOR_CONVERSION": "Максимум конверсий (оплата за конверсии)",
        "AVERAGE_CPC": "Оптимизация кликов (средняя цена клика)",
        "HIGHEST_POSITION": "Ручное управление ставками",
        "SERVING_OFF": "Отключено",
        "NETWORK_DEFAULT": "Оптимизация в сетях",
    }
    strategy_ru = STRAT_RU_MAP.get(strategy_type, strategy_type)

    sets = {s["Option"]: s["Value"] for s in (sub.get("Settings") or [])}
    neg_kws = (camp_info.get("NegativeKeywords") or {}).get("Items") or []
    excl_sites = (camp_info.get("ExcludedSites") or {}).get("Items") or []
    blocked_ips = (camp_info.get("BlockedIps") or {}).get("Items") or []

    at_phrases = [k for k in kws if "autotargeting" in (k.get("Keyword") or "").lower()]
    at_max_bid = max(((k.get("Bid") or 0) / 1_000_000 for k in at_phrases), default=0.0)
    at_cats_on = set()
    for k in at_phrases:
        for it in ((k.get("AutotargetingCategories") or {}).get("Items") or []):
            if it.get("Value") == "YES":
                at_cats_on.add(it.get("Category"))

    mod_summary = []
    live_mods = {}
    for bm in bms:
        t = bm.get("Type")
        if t == "MOBILE_ADJUSTMENT":
            v = (bm.get("MobileAdjustment") or {}).get("BidModifier", 100)
            live_mods["MOBILE_ADJUSTMENT"] = v
            mod_summary.append(f"Смартфоны: {v - 100:+d}%")
        elif t == "TABLET_ADJUSTMENT":
            v = (bm.get("TabletAdjustment") or {}).get("BidModifier", 100)
            live_mods["TABLET_ADJUSTMENT"] = v
            mod_summary.append(f"Планшеты: {v - 100:+d}%")
        elif t == "SMART_TV_ADJUSTMENT":
            v = (bm.get("SmartTvAdjustment") or {}).get("BidModifier", 100)
            live_mods["SMART_TV_ADJUSTMENT"] = v
            mod_summary.append(f"Smart TV: {v - 100:+d}%")
        elif t == "DESKTOP_ADJUSTMENT":
            v = (bm.get("DesktopAdjustment") or {}).get("BidModifier", 100)
            live_mods["DESKTOP_ADJUSTMENT"] = v
            mod_summary.append(f"ПК: {v - 100:+d}%")
        elif t == "DEMOGRAPHICS_ADJUSTMENT":
            d = bm.get("DemographicsAdjustment") or {}
            g_map = {"GENDER_MALE": "Муж", "GENDER_FEMALE": "Жен", None: "", "": ""}
            a_map = {"AGE_0_17": "Возраст <18", "AGE_18_24": "18–24", "AGE_25_34": "25–34", "AGE_35_44": "35–44", "AGE_45_54": "45–54", "AGE_55": "Возраст 55+"}
            g_ru = g_map.get(d.get("Gender"), str(d.get("Gender") or ""))
            a_ru = a_map.get(d.get("Age"), str(d.get("Age") or ""))
            lbl_da = " ".join(x for x in (g_ru, a_ru) if x) or "Демография"
            mod_summary.append(f"{lbl_da}: {d.get('BidModifier', 100) - 100:+d}%")
        elif t == "REGIONAL_ADJUSTMENT":
            rg = bm.get("RegionalAdjustment") or {}
            if rg.get("BidModifier", 100) != 100:
                mod_summary.append(f"Регион {rg.get('RegionId')}: {rg.get('BidModifier', 100) - 100:+d}%")

    ad_samples = []
    ads_without_utm = ads_broken_utm = ads_wrong_camp_utm = ads_no_title2 = ads_no_sitelinks = ads_no_price = 0
    for a in ads:
        ta = (
            a.get("TextAd")
            or a.get("TextImageAd")
            or a.get("TextAdBuilderAd")
            or a.get("CpcVideoAd")
            or a.get("DynamicTextAd")
            or {}
        )
        href = ta.get("Href") or ""
        if "utm_campaign=" not in href:
            ads_without_utm += 1
        elif "%7B" in href or "%7D" in href:
            ads_broken_utm += 1
        _t1_s = (ta.get("Title") or "").strip()
        _t2_s = (ta.get("Title2") or "").strip()
        if not _t2_s and len(_t1_s) <= 35 and ". " not in _t1_s and " — " not in _t1_s:
            ads_no_title2 += 1
        if not ta.get("SitelinkSetId"):
            ads_no_sitelinks += 1
        has_price_ext = bool(ta.get("PriceExtension")) or any(
            "PRICE" in str(ex.get("Type") or "").upper() for ex in (ta.get("AdExtensions") or [])
        )
        if not has_price_ext:
            ads_no_price += 1
        m_uc = re.search(r"utm_campaign=([^&]+)", href)
        if m_uc and m_uc.group(1) == "Сервис" and "сервис" not in (camp_info.get("Name") or "").lower():
            ads_wrong_camp_utm += 1
        if len(ad_samples) < 5:
            ad_samples.append({
                "id": a.get("Id"), "adgroup_id": a.get("AdGroupId"),
                "title": ta.get("Title") or "", "title2": ta.get("Title2") or "",
                "text": ta.get("Text") or "", "href": href,
                "sitelink_set_id": ta.get("SitelinkSetId"), "vcard_id": ta.get("VCardId"),
                "has_sitelinks": bool(ta.get("SitelinkSetId")), "has_price": has_price_ext,
            })

    # rep_dev и даты уже получены параллельно выше
    by_network = defaultdict(lambda: {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0})
    by_device = defaultdict(lambda: {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0})
    for row in rep_dev:
        net, dev = row.get("AdNetworkType") or "OTHER", row.get("Device") or "OTHER"
        im, cl, co, br, cv = int(_fnum(row.get("Impressions"))), int(_fnum(row.get("Clicks"))), _fnum(row.get("Cost")), _fnum(row.get("BounceRate")), _sum_conv(row)
        for d in (by_network[net], by_device[dev]):
            d["impr"] += im; d["clicks"] += cl; d["cost"] += co; d["bw"] += br * cl; d["conv"] += cv

    def fmt_slice(mp, labels):
        out, tot_cost = [], sum(v["cost"] for v in mp.values()) or 1.0
        for k, v in sorted(mp.items(), key=lambda x: -x[1]["cost"]):
            cl = v["clicks"]
            out.append({
                "key": k, "label": labels.get(k, k), "impressions": v["impr"], "clicks": cl,
                "cost": round(v["cost"]), "share_pct": round(v["cost"] / tot_cost * 100, 1),
                "cpc": round(v["cost"] / cl, 1) if cl else 0.0,
                "ctr": round(cl / v["impr"] * 100, 2) if v["impr"] else 0.0,
                "bounce": round(v["bw"] / cl, 1) if cl else 0.0, "conversions": round(v["conv"]),
            })
        return out

    networks = fmt_slice(by_network, {"SEARCH": "Поиск", "AD_NETWORK": "РСЯ (Сети)"})
    devices = fmt_slice(by_device, {"DESKTOP": "ПК (Десктоп)", "MOBILE": "Смартфоны", "TABLET": "Планшеты", "SMART_TV": "Smart TV"})

    cname_real = camp_info.get("Name") or crm_row.get("name") or f"Кампания #{cid}"
    def _empty_win():
        return {"dates": set(), "impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0}
    w_prev, w_cur = _empty_win(), _empty_win()
    for rows_src, tgt, s_lo, s_hi in (
        (rep_cmp, w_cur, df_str, dt_str),
        (rep_cmp_prev, w_prev, pdf_str, pdt_str),
    ):
        for row in (rows_src or []):
            d_s = (row.get("Date") or "")[:10]
            if not d_s or d_s < s_lo or d_s > s_hi:
                continue
            tgt["dates"].add(d_s)
            cl = int(_fnum(row.get("Clicks")))
            tgt["impr"] += int(_fnum(row.get("Impressions")))
            tgt["clicks"] += cl
            tgt["cost"] += _fnum(row.get("Cost"))
            tgt["bw"] += _fnum(row.get("BounceRate")) * cl
            tgt["conv"] += _sum_conv(row)

    crm_cur, crm_terms_cur = _extract_crm_camp_and_terms(db, str(cid), cname_real, df_str, dt_str)
    crm_prev, crm_terms_prev = _extract_crm_camp_and_terms(db, str(cid), cname_real, pdf_str, pdt_str)

    def _pack_win(w, crm_d, s_from, s_to, span_d):
        d_cnt = max(len(w["dates"]), 1)
        cl = w["clicks"]
        im = w["impr"]
        co = w["cost"]
        cv = w["conv"]
        lds = int(crm_d.get("leads", 0) or 0)
        return {
            "date_from": s_from, "date_to": s_to, "active_days": len(w["dates"]),
            "span_days": span_d,
            "cost": round(co), "cost_per_day": round(co / d_cnt),
            "impressions": im, "clicks": cl, "clicks_per_day": round(cl / d_cnt, 1),
            "ctr": round(cl / im * 100, 2) if im else 0.0,
            "cpc": round(co / cl, 1) if cl else 0.0,
            "bounce": round(w["bw"] / cl, 1) if cl else 0.0,
            "conversions": round(cv), "conv_per_day": round(cv / d_cnt, 2),
            "cpa": round(co / cv) if cv > 0 else 0,
            "crm_leads": lds, "crm_tier12": int(crm_d.get("tier12", 0) or 0),
            "crm_junk": int(crm_d.get("junk", 0) or 0),
            "cpl": round(co / lds) if lds > 0 else 0,
            "deals": int(crm_d.get("deals", 0) or 0),
            "revenue": int(crm_d.get("revenue", 0) or 0),
        }

    kpi_before = _pack_win(w_prev, crm_prev, pdf_str, pdt_str, prev_days_observed)
    kpi_now = _pack_win(w_cur, crm_cur, df_str, dt_str, days_observed)
    has_before_data = (kpi_before["active_days"] > 0 or kpi_before["crm_leads"] > 0 or kpi_before["cost"] > 0)

    def _pdelta(nv, ov):
        if not has_before_data or ov is None or ov <= 0:
            return None
        return round((nv - ov) / ov * 100, 1)

    cmp_deltas = {
        "cost_per_day_pct": _pdelta(kpi_now["cost_per_day"], kpi_before["cost_per_day"]),
        "clicks_per_day_pct": _pdelta(kpi_now["clicks_per_day"], kpi_before["clicks_per_day"]),
        "ctr_pct": _pdelta(kpi_now["ctr"], kpi_before["ctr"]),
        "cpc_pct": _pdelta(kpi_now["cpc"], kpi_before["cpc"]),
        "bounce_pct": _pdelta(kpi_now["bounce"], kpi_before["bounce"]),
        "conv_per_day_pct": _pdelta(kpi_now["conv_per_day"], kpi_before["conv_per_day"]),
        "cpa_pct": _pdelta(kpi_now["cpa"], kpi_before["cpa"]) if kpi_now["cpa"] > 0 else None,
        "crm_leads_pct": _pdelta(kpi_now["crm_leads"], kpi_before["crm_leads"]),
        "cpl_pct": _pdelta(kpi_now["cpl"], kpi_before["cpl"]) if kpi_now["cpl"] > 0 else None,
        "revenue_pct": _pdelta(kpi_now["revenue"], kpi_before["revenue"]),
    }

    cmp_reasons, good_pts, bad_pts = [], 0, 0
    if not has_before_data:
        cmp_verdict, cmp_verdict_label = "no_before", "ℹ️ Нет данных за предыдущий равный период (кампания моложе окна)"
        cmp_reasons.append(f"В периоде ДО ({pdf_str} — {pdt_str}) показы в Директе ещё не велись или данных нет.")
    else:
        if (cmp_deltas["cpc_pct"] or 0) <= -8:
            good_pts += 1; cmp_reasons.append(f"Ср. CPC снизился на {cmp_deltas['cpc_pct']}% ({kpi_before['cpc']} → {kpi_now['cpc']} ₽)")
        elif (cmp_deltas["cpc_pct"] or 0) >= 12:
            bad_pts += 1; cmp_reasons.append(f"Ср. CPC вырос на +{cmp_deltas['cpc_pct']}% ({kpi_before['cpc']} → {kpi_now['cpc']} ₽)")
        if (cmp_deltas["ctr_pct"] or 0) >= 8:
            good_pts += 1; cmp_reasons.append(f"CTR вырос на +{cmp_deltas['ctr_pct']}% ({kpi_before['ctr']}% → {kpi_now['ctr']}%)")
        elif (cmp_deltas["ctr_pct"] or 0) <= -10:
            bad_pts += 1; cmp_reasons.append(f"CTR просел на {cmp_deltas['ctr_pct']}%")
        if (cmp_deltas["bounce_pct"] or 0) <= -10:
            good_pts += 1; cmp_reasons.append(f"Отказы снизились ({kpi_before['bounce']}% → {kpi_now['bounce']}%)")
        elif (cmp_deltas["bounce_pct"] or 0) >= 15:
            bad_pts += 1; cmp_reasons.append(f"Отказы выросли ({kpi_before['bounce']}% → {kpi_now['bounce']}%)")
        if kpi_now["conversions"] > kpi_before["conversions"]:
            good_pts += 2; cmp_reasons.append(f"Конверсий Директа стало больше: {kpi_before['conversions']} → {kpi_now['conversions']}")
        elif kpi_now["conversions"] < kpi_before["conversions"]:
            bad_pts += 2; cmp_reasons.append(f"Конверсий Директа стало меньше: {kpi_before['conversions']} → {kpi_now['conversions']}")
        if kpi_now["crm_leads"] > kpi_before["crm_leads"]:
            good_pts += 2; cmp_reasons.append(f"Лидов в CRM стало больше: {kpi_before['crm_leads']} → {kpi_now['crm_leads']}")
        elif kpi_now["crm_leads"] < kpi_before["crm_leads"]:
            bad_pts += 2; cmp_reasons.append(f"Лидов в CRM стало меньше: {kpi_before['crm_leads']} → {kpi_now['crm_leads']}")

        _cmp_ctx = "Период А к Периоду Б" if has_custom_cmp else "к прошлому равному периоду"
        if good_pts > bad_pts and good_pts >= 2:
            cmp_verdict, cmp_verdict_label = "improved", f"🟢 Стало лучше ({_cmp_ctx})"
        elif bad_pts > good_pts and bad_pts >= 2:
            cmp_verdict, cmp_verdict_label = "worsened", f"🔴 Стало хуже ({_cmp_ctx})"
        elif good_pts > 0 and bad_pts > 0:
            cmp_verdict, cmp_verdict_label = "mixed", f"🟡 Смешанная динамика ({_cmp_ctx})"
        else:
            cmp_verdict, cmp_verdict_label = "neutral", f"⚪ Стабильно без резких сдвигов ({_cmp_ctx})"

    applied_map_cmp = _load_applied_recs(db, str(cid))
    applied_between = []
    _win_lo = min(pdf_str, df_str)
    _win_hi = max(pdt_str, dt_str)
    for _rk_c, _ent_c in (applied_map_cmp or {}).items():
        _ais = str(_ent_c.get("applied_iso") or "")[:10]
        if _ais and _win_lo <= _ais <= _win_hi:
            applied_between.append({
                "rec_key": _rk_c,
                "tag": _ent_c.get("tag") or "Оптимизация",
                "title": _ent_c.get("title") or _ent_c.get("summary") or _rk_c,
                "summary": _ent_c.get("summary") or "",
                "applied_at": _ent_c.get("applied_at") or _ais,
                "applied_iso": _ais,
                "in_period_a": (df_str <= _ais <= dt_str),
            })
    applied_between.sort(key=lambda x: x.get("applied_iso") or "", reverse=True)

    period_compare = {
        "mode": compare_mode,
        "is_custom_ab": has_custom_cmp,
        "span_days": days_observed,
        "prev_span_days": prev_days_observed,
        "sq_cur_available": sq_has_cur_window,
        "sq_prev_available": sq_has_prev_window,
        "has_before": has_before_data,
        "before": kpi_before,
        "now": kpi_now,
        "deltas": cmp_deltas,
        "verdict": cmp_verdict,
        "verdict_label": cmp_verdict_label,
        "reasons": cmp_reasons[:6],
        "applied_between": applied_between,
    }

    # rep_sq и rep_sq_prev уже получены параллельно выше
    crit_stats = defaultdict(lambda: {"clicks": 0, "cost": 0.0, "conv": 0.0})
    sq_agg = defaultdict(lambda: {"clicks": 0, "impr": 0, "cost": 0.0, "conv": 0.0, "criterion": ""})
    for row in rep_sq:
        ct, q = row.get("CriterionType") or "KEYWORD", (row.get("Query") or "").strip()
        if not q:
            continue
        cl, im, co, cv = int(_fnum(row.get("Clicks"))), int(_fnum(row.get("Impressions"))), _fnum(row.get("Cost")), _sum_conv(row)
        crit_stats[ct]["clicks"] += cl; crit_stats[ct]["cost"] += co; crit_stats[ct]["conv"] += cv
        sq_agg[q]["clicks"] += cl; sq_agg[q]["impr"] += im; sq_agg[q]["cost"] += co; sq_agg[q]["conv"] += cv; sq_agg[q]["criterion"] = ct

    sq_prev_agg = defaultdict(lambda: {"clicks": 0, "impr": 0, "cost": 0.0, "conv": 0.0, "criterion": ""})
    for row in rep_sq_prev:
        ct, q = row.get("CriterionType") or "KEYWORD", (row.get("Query") or "").strip()
        if not q:
            continue
        cl, im, co, cv = int(_fnum(row.get("Clicks"))), int(_fnum(row.get("Impressions"))), _fnum(row.get("Cost")), _sum_conv(row)
        sq_prev_agg[q]["clicks"] += cl; sq_prev_agg[q]["impr"] += im; sq_prev_agg[q]["cost"] += co; sq_prev_agg[q]["conv"] += cv; sq_prev_agg[q]["criterion"] = ct

    # rep_kw_cur и rep_kw_prev уже получены параллельно выше
    def _agg_kw_rep(rows):
        mp = defaultdict(lambda: {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0})
        for r in rows:
            kid = str(r.get("CriterionId") or "").strip()
            if not kid or kid == "--":
                continue
            cl = int(_fnum(r.get("Clicks")))
            mp[kid]["impr"] += int(_fnum(r.get("Impressions")))
            mp[kid]["clicks"] += cl
            mp[kid]["cost"] += _fnum(r.get("Cost"))
            mp[kid]["bw"] += _fnum(r.get("BounceRate")) * cl
            mp[kid]["conv"] += _sum_conv(r)
        return mp
    kw_perf_cur = _agg_kw_rep(rep_kw_cur)
    kw_perf_prev = _agg_kw_rep(rep_kw_prev)

    # Сравнение по каждому поисковому запросу ДО vs СЕЙЧАС
    all_q_names = set(sq_agg.keys()) | set(sq_prev_agg.keys())
    query_compare_raw, zero_queries, win_queries = [], [], []
    for q in all_q_names:
        cur_v = sq_agg.get(q) or {"clicks": 0, "impr": 0, "cost": 0.0, "conv": 0.0, "criterion": "KEYWORD"}
        prv_v = sq_prev_agg.get(q) or {"clicks": 0, "impr": 0, "cost": 0.0, "conv": 0.0, "criterion": cur_v.get("criterion") or "KEYWORD"}
        qn = _norm_kw_text(q)
        crm_c = crm_terms_cur.get(qn) or {"leads": 0, "tier12": 0, "junk": 0, "deals": 0, "revenue": 0}
        crm_p = crm_terms_prev.get(qn) or {"leads": 0, "tier12": 0, "junk": 0, "deals": 0, "revenue": 0}

        c_cl, p_cl = cur_v["clicks"], prv_v["clicks"]
        c_co, p_co = round(cur_v["cost"]), round(prv_v["cost"])
        c_cv, p_cv = round(cur_v["conv"]), round(prv_v["conv"])
        c_cpc = round(cur_v["cost"] / c_cl, 1) if c_cl else 0.0
        p_cpc = round(prv_v["cost"] / p_cl, 1) if p_cl else 0.0

        crm_good_c = max(crm_c["tier12"] + crm_c["deals"], crm_c["leads"] - crm_c["junk"])
        crm_good_p = max(crm_p["tier12"] + crm_p["deals"], crm_p["leads"] - crm_p["junk"])
        if (not sq_has_prev_window and p_cl == 0) or (not sq_has_cur_window):
            if not sq_has_cur_window:
                tr, tr_lbl = "stable", "ℹ️ Запросы >180 дн назад недоступны в API"
            elif c_cv > 0 or crm_good_c > 0:
                tr, tr_lbl = "better", "✅ С заявками (Б >180 дн)"
            elif crm_c["junk"] > 0 and crm_good_c == 0 and c_cv == 0:
                tr, tr_lbl = "worse", "🔴 Некачественные лиды"
            elif c_co >= 300 and c_cv == 0 and crm_c["leads"] == 0:
                tr, tr_lbl = "worse", "⚠️ Без заявок (Б >180 дн)"
            else:
                tr, tr_lbl = "stable", "⚪ Активен"
        elif p_cl == 0 and c_cl > 0:
            if c_cv > 0 or crm_good_c > 0:
                tr, tr_lbl = "new_win", "🆕 Новый + заявки"
            elif crm_c["junk"] > 0 and crm_good_c == 0 and c_cv == 0:
                tr, tr_lbl = "new_waste", "🆕 Некачественные лиды"
            elif c_co >= 200 and c_cv == 0 and crm_c["leads"] == 0:
                tr, tr_lbl = "new_waste", "🆕 Новый сливает"
            else:
                tr, tr_lbl = "new", "🆕 Новый"
        elif (c_cv > p_cv) or (crm_good_c > crm_good_p) or (c_cv > 0 and p_cpc > 0 and c_cpc <= p_cpc * 0.85):
            tr, tr_lbl = "better", "🟢 Стало лучше"
        elif (crm_c["junk"] > 0 and crm_good_c == 0 and c_cv == 0 and c_co >= 150) or (p_cv > 0 and c_cv == 0 and c_co >= 150) or (c_cv == 0 and crm_good_c == 0 and c_co >= p_co + 200) or (p_cpc > 0 and c_cpc >= p_cpc * 1.25 and c_cv <= p_cv and c_co >= 200):
            tr, tr_lbl = "worse", "🔴 Стало хуже"
        else:
            tr, tr_lbl = "stable", "⚪ Ровно"

        c_im, p_im = int(cur_v["impr"]), int(prv_v["impr"])
        c_ctr = round(c_cl / c_im * 100, 2) if c_im else 0.0
        cmp_row = {
            "query": q, "criterion": cur_v.get("criterion") or prv_v.get("criterion") or "KEYWORD",
            "impressions": c_im, "prev_impressions": p_im, "ctr": c_ctr,
            "clicks": c_cl, "prev_clicks": p_cl,
            "cost": c_co, "prev_cost": p_co, "cost_delta": c_co - p_co,
            "cpc": c_cpc, "prev_cpc": p_cpc,
            "conversions": c_cv, "prev_conversions": p_cv, "conv_delta": c_cv - p_cv,
            "crm_leads": crm_c["leads"], "prev_crm_leads": crm_p["leads"],
            "crm_tier12": crm_c["tier12"], "crm_junk": crm_c["junk"],
            "crm_deals": crm_c["deals"], "crm_revenue": crm_c["revenue"],
            "trend": tr, "trend_label": tr_lbl,
        }
        if c_cl > 0 or p_cl > 0:
            query_compare_raw.append(cmp_row)

        if cur_v["clicks"] > 0:
            if c_cv == 0 and crm_c["tier12"] == 0 and cur_v["cost"] >= 50:
                zero_queries.append(dict(cmp_row))
            elif c_cv > 0 or crm_c["leads"] > 0:
                win_queries.append(dict(cmp_row))

    query_compare_raw = score_queries_with_ai(query_compare_raw, ml_bundle, cname_real)
    zero_queries = score_queries_with_ai(zero_queries, ml_bundle, cname_real)
    win_queries = score_queries_with_ai(win_queries, ml_bundle, cname_real)

    _ml_bad_set_z = {t["word"] for t in (ml_bundle or {}).get("top_bad_tokens", [])}
    _camp_safe_words_z = (
        {t for k in kws if "autotargeting" not in (k.get("Keyword") or "").lower() for t in re.findall(r"[a-zа-яё0-9]+", (k.get("Keyword") or "").lower())}
        | set(re.findall(r"[a-zа-яё0-9]+", (cname_real or "").lower()))
        | {t for wq in win_queries for t in re.findall(r"[a-zа-яё0-9]+", (wq.get("query") or "").lower())}
    )
    for _zq in zero_queries:
        _z_at = (_zq.get("criterion") == "AUTOTARGETING")
        _z_ai = int(_zq.get("ai_score") or 50)
        _z_junk = int(_zq.get("crm_junk") or 0)
        _z_cost = int(_zq.get("cost") or 0)
        _z_cl = int(_zq.get("clicks") or 0)
        _z_cpc = round(_z_cost / _z_cl, 1) if _z_cl else 0.0
        _zq["cpc"] = _z_cpc
        _z_toks = re.findall(r"[a-zа-яё0-9\-/]+", (_zq.get("query") or "").lower())
        _z_stops = [t for t in _z_toks if (t in STOP_TOKEN_CANDIDATES or t in _ml_bad_set_z) and t not in _camp_safe_words_z]
        if _z_junk > 0:
            _zq["action_level"] = "delete"
            _zq["verdict_title"] = "Удалить в минус"
            _zq["verdict_reason"] = f"Дал {_z_junk} брак/отказ в CRM при 0 целевых"
        elif _z_stops:
            _zq["action_level"] = "delete"
            _zq["verdict_title"] = "Удалить в минус"
            _zq["verdict_reason"] = f"Стоп-слова ({', '.join(_z_stops[:2])}) сжигают бюджет"
        elif _z_ai < 50:
            _zq["action_level"] = "delete"
            _zq["verdict_title"] = "Удалить в минус"
            _zq["verdict_reason"] = f"Нецелевой по ИИ ({_z_ai}%), 0 заявок за {_z_cl} кл."
        elif _z_at and _z_ai < 62 and _z_cost >= 150:
            _zq["action_level"] = "delete"
            _zq["verdict_title"] = "Убрать из Автотаргета"
            _zq["verdict_reason"] = f"Широкий автотаргет сжигает {_z_cost} ₽ без заявок"
        else:
            _zq["action_level"] = "review"
            _zq["verdict_title"] = "Проверить целевой" if _z_ai >= 60 else "Проверить ключ"
            _zq["verdict_reason"] = (
                f"Целевой по ИИ ({_z_ai}%), но 0 заявок — вынести в ключ или проверить посадку"
                if _z_ai >= 60 else
                f"Потратил {_z_cost} ₽ при 0 заявок ({_z_ai}%) — проверьте посадку или заминусуйте"
            )

    _applied_map_early = _load_applied_recs(db, str(cid))
    _resolved_store_early = _load_resolved_queries(db, str(cid))
    _susp_norms_early = {_norm_kw_text(k.get("Keyword") or "") for k in kws_suspended if _norm_kw_text(k.get("Keyword") or "")}
    _at_app_early = _applied_map_early.get("cut_autotarget")
    _at_cats_str_e = ", ".join(sorted(at_cats_on)) or "EXACT"
    _active_zero_q = []
    resolved_zero_queries = []
    _seen_res_norms = set()

    for _zq in zero_queries:
        _zn = _norm_kw_text(_zq.get("query") or "")
        _saved_r = _resolved_store_early.get(_zn)
        _matched_negs = _match_query_against_negatives(_zq.get("query") or "", neg_kws)
        if _matched_negs:
            _rz = dict(_zq)
            _rz["resolved_type"] = "negatives"
            _rz["resolved_badge"] = "➖ Минус-слова"
            _rz["matched_negatives"] = [m.lstrip("-").strip() for m in _matched_negs if m]
            _rz["resolved_reason"] = f"Исключён минус-словами в Директе: {', '.join(_matched_negs)}"
            _rz["direct_record"] = (_saved_r or {}).get("direct_record") or f"В минус-словах кампании (#{cid}, всего {len(neg_kws)}): {', '.join(_matched_negs)}"
            _rz["resolved_at"] = (_saved_r or {}).get("applied_at") or (_applied_map_early.get("add_negatives") or {}).get("applied_at") or "Активно в Директе"
            resolved_zero_queries.append(_rz)
            _seen_res_norms.add(_zn)
        elif _saved_r:
            _rz = dict(_zq)
            _rz["resolved_type"] = _saved_r.get("resolved_type") or "negatives"
            _rz["resolved_badge"] = _saved_r.get("resolved_badge") or "➖ Минус-слова"
            _rz["resolved_reason"] = _saved_r.get("resolved_reason") or "Удалён пользователем в Директе"
            _rz["direct_record"] = _saved_r.get("direct_record") or "Записано в Яндекс.Директ"
            _rz["resolved_at"] = _saved_r.get("applied_at") or "Применено"
            resolved_zero_queries.append(_rz)
            _seen_res_norms.add(_zn)
        elif _zq.get("criterion") == "AUTOTARGETING" and _at_app_early and (
            df_str <= (_at_app_early.get("applied_iso") or "")
            or (not any(c != "EXACT" for c in at_cats_on) and at_max_bid <= 3.0)
        ):
            _rz = dict(_zq)
            _rz["resolved_type"] = "autotarget"
            _rz["resolved_badge"] = "🤖 Автотаргетинг"
            _rz["resolved_reason"] = f"Широкий автотаргетинг отключён (оставлена категория [{_at_cats_str_e}], ставка {round(at_max_bid, 1)} ₽)"
            _rz["direct_record"] = f"В Директе: категории автотаргета [{_at_cats_str_e}], макс. ставка {round(at_max_bid, 1)} ₽ ({_at_app_early.get('applied_at') or ''})"
            _rz["resolved_at"] = _at_app_early.get("applied_at") or "В работе"
            resolved_zero_queries.append(_rz)
            _seen_res_norms.add(_zn)
        elif _zq.get("criterion") == "KEYWORD" and _zn in _susp_norms_early:
            _rz = dict(_zq)
            _rz["resolved_type"] = "suspend_kw"
            _rz["resolved_badge"] = "⏸ Ключ на паузе"
            _rz["resolved_reason"] = "Ключевая фраза поставлена на паузу в Яндекс.Директе"
            _rz["direct_record"] = "В Директе: статус ключевой фразы SUSPENDED (пауза)"
            _rz["resolved_at"] = (_applied_map_early.get("suspend_keywords") or {}).get("applied_at") or "На паузе в Директе"
            resolved_zero_queries.append(_rz)
            _seen_res_norms.add(_zn)
        else:
            _active_zero_q.append(_zq)

    for _sk, _sv in _resolved_store_early.items():
        if _sk not in _seen_res_norms and _sv.get("query"):
            resolved_zero_queries.append({
                "query": _sv.get("query"),
                "criterion": _sv.get("criterion") or "KEYWORD",
                "clicks": int(_sv.get("clicks") or 0),
                "prev_clicks": 0,
                "cost": int(_sv.get("cost") or 0),
                "cpc": 0.0,
                "resolved_type": _sv.get("resolved_type") or "negatives",
                "resolved_badge": _sv.get("resolved_badge") or "➖ Минус-слова",
                "resolved_reason": _sv.get("resolved_reason") or "Удалён в Директе",
                "direct_record": _sv.get("direct_record") or "Записано в Яндекс.Директ",
                "resolved_at": _sv.get("applied_at") or "",
            })

    zero_queries = _active_zero_q
    query_compare_raw.sort(key=lambda x: (-max(x["cost"], x["prev_cost"]), -(x["conversions"] + x["prev_conversions"])))
    query_compare = query_compare_raw[:60]
    zero_queries.sort(key=lambda x: (0 if x.get("action_level") == "delete" else 1, -x["cost"]))
    resolved_zero_queries.sort(key=lambda x: (-int(x.get("cost") or 0), str(x.get("resolved_at") or "")))
    win_queries.sort(key=lambda x: (-x["conversions"], -x.get("crm_leads", 0), -x.get("ai_score", 50), x["cost"]))

    # rep_pl уже получен параллельно выше
    pl_agg = defaultdict(lambda: {"clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0})
    for row in rep_pl:
        pl = row.get("Placement") or ""
        if not pl or pl == "--": continue
        cl = int(_fnum(row.get("Clicks")))
        pl_agg[pl]["clicks"] += cl; pl_agg[pl]["cost"] += _fnum(row.get("Cost"))
        pl_agg[pl]["bw"] += _fnum(row.get("BounceRate")) * cl; pl_agg[pl]["conv"] += _sum_conv(row)
    bad_placements = [
        {"placement": pl, "clicks": v["clicks"], "cost": round(v["cost"]),
         "bounce": round(v["bw"] / v["clicks"], 1) if v["clicks"] else 0.0}
        for pl, v in sorted(pl_agg.items(), key=lambda x: -x[1]["cost"]) if v["conv"] == 0 and v["cost"] >= 30
    ]

    # market_intel уже получен параллельно выше

    ml_bad_words = [t["word"] for t in (ml_bundle or {}).get("top_bad_tokens", [])]
    _act_kw_words = {t for k in kws if "autotargeting" not in (k.get("Keyword") or "").lower() for t in re.findall(r"[a-zа-яё0-9]+", (k.get("Keyword") or "").lower())}
    neg_candidates = _extract_negative_candidates(zero_queries, cname_real, neg_kws, ml_bad_words=ml_bad_words, win_queries=win_queries, active_words=_act_kw_words)

    # 4. Максимальная работа с ключами: что ДОБАВИТЬ и что ОСТАНОВИТЬ
    ag_map = {str(g.get("Id")): (g.get("Name") or f"Группа #{g.get('Id')}") for g in adgroups}
    ag_kw_counts = defaultdict(int)
    ag_kw_susp_counts = defaultdict(int)
    ag_perf = defaultdict(lambda: {"impr": 0, "clicks": 0, "cost": 0.0, "conv": 0.0, "leads": 0, "deals": 0, "revenue": 0})
    active_kw_norms = set()
    suspended_kw_norms = set()
    keywords_catalog_raw = []

    for k in kws_all:
        kw_txt = (k.get("Keyword") or "").strip()
        if not kw_txt:
            continue
        gid_s = str(k.get("AdGroupId") or "")
        kid_s = str(k.get("Id") or "")
        st_state = (k.get("State") or "ON").upper()
        is_at = ("autotargeting" in kw_txt.lower())
        nk = _norm_kw_text(kw_txt) if not is_at else "autotargeting"
        if st_state == "ON":
            ag_kw_counts[gid_s] += 1
            if nk and not is_at:
                active_kw_norms.add(nk)
        else:
            ag_kw_susp_counts[gid_s] += 1
            if nk and not is_at:
                suspended_kw_norms.add(nk)

        st_c = kw_perf_cur.get(kid_s) or {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0}
        st_p = kw_perf_prev.get(kid_s) or {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0}
        crm_k = crm_terms_cur.get(nk) if (nk and not is_at) else None
        crm_k = crm_k or {"leads": 0, "tier12": 0, "junk": 0, "deals": 0, "revenue": 0}
        c_im, c_cl, c_co, c_cv = int(st_c["impr"]), int(st_c["clicks"]), round(st_c["cost"]), round(st_c["conv"])
        p_im, p_cl, p_co, p_cv = int(st_p["impr"]), int(st_p["clicks"]), round(st_p["cost"]), round(st_p["conv"])
        agp = ag_perf[gid_s]
        agp["impr"] += c_im; agp["clicks"] += c_cl; agp["cost"] += st_c["cost"]; agp["conv"] += st_c["conv"]
        agp["leads"] += int(crm_k["leads"] or 0); agp["deals"] += int(crm_k["deals"] or 0); agp["revenue"] += int(crm_k["revenue"] or 0)

        keywords_catalog_raw.append({
            "keyword_id": int(k["Id"]),
            "adgroup_id": gid_s,
            "adgroup_name": ag_map.get(gid_s, f"Группа #{gid_s}"),
            "keyword": kw_txt,
            "query": ("автотаргетинг" if is_at else nk),
            "state": st_state,
            "status": (k.get("Status") or "ACCEPTED").upper(),
            "is_autotarget": is_at,
            "bid_rub": round(float(k.get("Bid") or 0) / 1_000_000, 1),
            "impressions": c_im, "prev_impressions": p_im,
            "clicks": c_cl, "prev_clicks": p_cl,
            "ctr": round(c_cl / c_im * 100, 2) if c_im else 0.0,
            "cpc": round(st_c["cost"] / c_cl, 1) if c_cl else 0.0,
            "cost": c_co, "prev_cost": p_co,
            "bounce": round(st_c["bw"] / c_cl, 1) if c_cl else 0.0,
            "conversions": c_cv, "prev_conversions": p_cv,
            "crm_leads": int(crm_k["leads"] or 0),
            "crm_tier12": int(crm_k["tier12"] or 0),
            "crm_junk": int(crm_k.get("junk", 0) or 0),
            "crm_deals": int(crm_k["deals"] or 0),
            "crm_revenue": int(crm_k["revenue"] or 0),
            "is_wasting": bool(st_state == "ON" and not is_at and c_co >= 50 and c_cv == 0 and int(crm_k["leads"] or 0) == 0),
        })

    keywords_catalog_scored = score_queries_with_ai(
        [x for x in keywords_catalog_raw if not x["is_autotarget"]], ml_bundle, cname_real
    )
    _sc_by_id = {x["keyword_id"]: x.get("ai_score", 50) for x in keywords_catalog_scored}
    for x in keywords_catalog_raw:
        x["ai_score"] = 50 if x["is_autotarget"] else _sc_by_id.get(x["keyword_id"], 50)
    keywords_catalog_raw.sort(key=lambda x: (0 if x["state"] == "ON" else 1, -x["cost"], -x["impressions"], x["keyword"].lower()))
    keywords_catalog = keywords_catalog_raw[:1500]

    ag_ad_counts = defaultdict(int)
    for a in ads:
        if a.get("AdGroupId"):
            ag_ad_counts[str(a["AdGroupId"])] += 1

    all_region_ids_union = []
    adgroups_out = []
    for g in adgroups:
        if not g.get("Id"):
            continue
        gid_s = str(g["Id"])
        rids = [int(x) for x in (g.get("RegionIds") or []) if str(x).lstrip("-").isdigit()]
        for rid in rids:
            if rid not in all_region_ids_union:
                all_region_ids_union.append(rid)
        g_negs = [str(w).strip() for w in ((g.get("NegativeKeywords") or {}).get("Items") or []) if str(w).strip()]
        agp = ag_perf.get(gid_s) or {"impr": 0, "clicks": 0, "cost": 0.0, "conv": 0.0, "leads": 0, "deals": 0, "revenue": 0}
        adgroups_out.append({
            "id": gid_s,
            "name": g.get("Name") or f"Группа #{g['Id']}",
            "status": (g.get("Status") or "ACCEPTED").upper(),
            "serving_status": (g.get("ServingStatus") or "ELIGIBLE").upper(),
            "type": g.get("Type") or "",
            "region_ids": rids,
            "regions_text": _format_direct_regions(rids),
            "neg_keywords": g_negs,
            "neg_count": len(g_negs),
            "kw_count": ag_kw_counts.get(gid_s, 0),
            "kw_suspended_count": ag_kw_susp_counts.get(gid_s, 0),
            "ad_count": ag_ad_counts.get(gid_s, 0),
            "is_full": ag_ad_counts.get(gid_s, 0) >= 3,
            "impressions": int(agp["impr"]),
            "clicks": int(agp["clicks"]),
            "ctr": round(agp["clicks"] / agp["impr"] * 100, 2) if agp["impr"] else 0.0,
            "cost": round(agp["cost"]),
            "conversions": round(agp["conv"]),
            "crm_leads": int(agp["leads"]),
            "crm_deals": int(agp["deals"]),
            "crm_revenue": int(agp["revenue"]),
        })
    adgroups_out.sort(key=lambda x: (0 if x["serving_status"] == "ELIGIBLE" else 1, -x["cost"], -x["kw_count"]))
    campaign_regions_text = _format_direct_regions(all_region_ids_union)

    neg_set_low = {w.strip("-!\"[] ").lower() for w in neg_kws}
    keywords_to_add = []
    seen_add_norm = set()

    def _add_candidate_kw(raw_q, source, clicks=0, cost=0, conv=0, crm_leads=0, ai_score=None, trend="stable"):
        clean_q = _clean_direct_keyword(raw_q)
        nq = _norm_kw_text(clean_q)
        if not nq or len(nq) < 4 or "autotargeting" in nq:
            return
        if re.match(r"^[a-zа-яё]{2,}\d{1,3}$", nq) and clicks == 0:
            return
        if nq in active_kw_norms or nq in seen_add_norm:
            return
        if any(inf in nq for inf in ("как пишется", "что входит", "грудной клетки", "стопы", "не входить", "световое табло", "санпин", "дигипакс")):
            return
        toks = set(re.findall(r"[a-zа-яё0-9]+", nq))
        if toks & STOP_TOKEN_CANDIDATES or toks & neg_set_low:
            return
        seen_add_norm.add(nq)
        keywords_to_add.append({
            "query": clean_q.lower(),
            "source": source,
            "clicks": clicks, "cost": cost, "conv": conv, "crm_leads": crm_leads,
            "ai_score": ai_score,
            "already_suspended": (nq in suspended_kw_norms),
            "trend": trend,
            "suggested_bid_rub": round(max(15.0, min(150.0, (cost / clicks * 1.05) if clicks > 0 else 45.0))),
        })

    for wq in win_queries:
        src_lbl = "Автотаргет → в точный ключ" if wq.get("criterion") == "AUTOTARGETING" else "Конверсионный запрос"
        _add_candidate_kw(wq["query"], src_lbl, wq["clicks"], wq["cost"], wq["conversions"], wq.get("crm_leads", 0), wq.get("ai_score"), wq.get("trend", "better"))
    for tk, cv_crm in crm_terms_cur.items():
        if cv_crm["tier12"] > 0 or cv_crm["deals"] > 0:
            _add_candidate_kw(cv_crm["term"], "CRM целевой лид/сделка", 0, 0, cv_crm["deals"], cv_crm["leads"], None, "better")
    for s_kw in (market_intel.get("commercial_ideas") or []) + (market_intel.get("suggestions") or []) + (market_intel.get("competitor_phrases") or []):
        src_lbl = "Фраза конкурентов" if s_kw in (market_intel.get("competitor_phrases") or []) else "Спрос Яндекса"
        _add_candidate_kw(s_kw, src_lbl, 0, 0, 0, 0, None, "new")

    need_score = [x for x in keywords_to_add if x["ai_score"] is None]
    if need_score:
        score_queries_with_ai(need_score, ml_bundle, cname_real)

    # Обогащаем запросы конкурентов: бренды конкурентов из поисковых отчётов Директа + живой спрос + проверка KeywordsResearch.hasSearchVolume
    _raw_cq_list = list(market_intel.get("competitor_queries") or [])
    _comp_list_cur = list(market_intel.get("competitors") or [])
    _seen_comp_dom = {(c.get("domain") or "").lower() for c in _comp_list_cur}
    for _qr in query_compare_raw:
        _qt = (_qr.get("query") or "").strip()
        _ql = _qt.lower()
        for _bk, _bname in _KNOWN_COMPETITOR_BRANDS:
            if _bk in _ql:
                _dlbl = f"Конкурент в Директе: {_bname}"
                if _dlbl.lower() not in _seen_comp_dom and len(_comp_list_cur) < 10:
                    _seen_comp_dom.add(_dlbl.lower())
                    _comp_list_cur.append({
                        "domain": _dlbl,
                        "title": f"Показывались по запросу «{_qt}»",
                        "snippet": f"Показов: {_qr.get('impressions') or 0} • Кликов: {_qr.get('clicks') or 0} • Расход: {_qr.get('cost') or 0} ₽",
                        "url": "",
                    })
                _raw_cq_list.append({"query": _qt, "domain": _bname, "source": "Поисковый отчёт Я.Директа"})
                break
    market_intel["competitors"] = _comp_list_cur[:10]

    _cq_enriched = []
    _seen_cq_e = set()
    for cq in _raw_cq_list:
        q_raw = str((cq.get("query") if isinstance(cq, dict) else cq) or "").strip()
        qn = _norm_kw_text(q_raw)
        if not qn or len(qn) < 4 or qn in _seen_cq_e:
            continue
        _seen_cq_e.add(qn)
        sq_hit = sq_agg.get(q_raw) or sq_agg.get(qn) or {}
        crm_hit = crm_terms_cur.get(qn) or {}
        neg_hits = _match_query_against_negatives(qn, neg_kws)
        _cq_enriched.append({
            "query": q_raw.lower(),
            "domain": (cq.get("domain") if isinstance(cq, dict) else "") or "",
            "source": (cq.get("source") if isinstance(cq, dict) else "") or "Живой спрос Яндекса",
            "in_keys": (qn in active_kw_norms),
            "in_suspended": (qn in suspended_kw_norms),
            "in_negatives": bool(neg_hits),
            "neg_words": neg_hits,
            "impressions": int(sq_hit.get("impr") or 0),
            "clicks": int(sq_hit.get("clicks") or 0),
            "cost": round(float(sq_hit.get("cost") or 0)),
            "conversions": round(float(sq_hit.get("conv") or 0)),
            "crm_leads": int(crm_hit.get("leads") or 0),
            "crm_revenue": int(crm_hit.get("revenue") or 0),
        })

    if token and _cq_enriched:
        try:
            _kw_check_list = []
            _q_to_kwr = {}
            for _x_q in _cq_enriched[:60]:
                _q_raw = str(_x_q.get("query") or "").strip()
                _q_cln = re.sub(r"[^\w\sа-яА-ЯёЁ-]", " ", _q_raw)
                _q_cln = re.sub(r"\s+", " ", re.sub(r"(?:^|\s)-+|-+(?=\s|$)", " ", _q_cln)).strip()
                _words = [w for w in _q_cln.split() if len(w) <= 35][:7]
                _q_7 = " ".join(_words).strip()
                if _q_7 and len(_q_7) >= 3:
                    _kw_check_list.append(_q_7)
                    _q_to_kwr[_q_raw.lower()] = _q_7.lower()
            _kw_check_list = list(dict.fromkeys(_kw_check_list))[:50]
            if _kw_check_list:
                _r_kwr = _direct_post(token, "keywordsresearch", "hasSearchVolume", {
                    "SelectionCriteria": {"Keywords": _kw_check_list, "RegionIds": [225]},
                    "FieldNames": ["Keyword", "RegionIds", "AllDevices", "MobilePhones", "Desktops"],
                })
                _vol_map = {}
                for _vr in ((_r_kwr.get("result") or {}).get("HasSearchVolumeResults") or []):
                    _vk = (_vr.get("Keyword") or "").strip().lower()
                    if _vk:
                        _vol_map[_vk] = _vr
                for _cqe in _cq_enriched:
                    _q_key = str(_cqe.get("query") or "").strip().lower()
                    _vh = _vol_map.get(_cqe["query"]) or _vol_map.get(_q_to_kwr.get(_q_key, ""))
                    if _vh:
                        _all_d = (_vh.get("AllDevices") == "YES")
                        _desk_d = (_vh.get("Desktops") == "YES")
                        _mob_d = (_vh.get("MobilePhones") == "YES")
                        _cqe["has_volume"] = _all_d
                        if _all_d:
                            _devs = " + ".join([lbl for flag, lbl in ((_desk_d, "ПК"), (_mob_d, "Моб")) if flag]) or "РФ"
                            _cqe["source"] = f"{_cqe['source']} • Спрос РФ ✓ ({_devs})"
                        else:
                            _cqe["source"] = f"{_cqe['source']} • Микроспрос РФ"
        except Exception:
            pass

    if _cq_enriched:
        _cq_enriched = score_queries_with_ai(_cq_enriched, ml_bundle, cname_real)
        _cq_enriched.sort(key=lambda x: (0 if x.get("has_volume") else (1 if x.get("impressions", 0) > 0 else 2), -(x.get("impressions") or 0), -(x.get("ai_score") or 50)))
    market_intel["competitor_queries"] = _cq_enriched[:22]
    _is_retarg_camp = ("ретарг" in (cname_real or "").lower())
    keywords_to_add = [
        x for x in keywords_to_add
        if (x["conv"] > 0 or x["crm_leads"] > 0)
        or (not _is_retarg_camp and ((x.get("ai_score") or 50) >= 46 or any(w in x["query"] for w in ("купить", "цена", "стоимость", "кп", "наличи", "официальн", "лизинг"))))
    ]
    keywords_to_add.sort(key=lambda x: (-(x["conv"] + x["crm_leads"]), -(x.get("ai_score") or 50), -x["clicks"]))
    keywords_to_add = keywords_to_add[:25]

    tot_cost = float(crm_row.get("cost") or sum(v["cost"] for v in by_network.values()))
    tot_clicks = int(crm_row.get("clicks") or sum(v["clicks"] for v in by_network.values()))
    tot_impr = int(crm_row.get("impressions") or sum(v["impr"] for v in by_network.values()))
    tot_dir_conv = int(crm_row.get("direct_conversions") or round(sum(v["conv"] for v in by_network.values())))
    tot_leads = int(crm_row.get("leads") or 0)
    tier1, tier2 = int(crm_row.get("tier1") or 0), int(crm_row.get("tier2") or 0)
    tot_deals, tot_rev = int(crm_row.get("deals") or 0), float(crm_row.get("revenue") or 0)
    status = crm_row.get("status") or "wait"
    _net_clicks_tot = max(sum(n["clicks"] for n in networks), 1)
    tot_bounce_cur = round(sum(n["bounce"] * n["clicks"] for n in networks) / _net_clicks_tot, 1)
    fake_goal_suspect = bool(tot_dir_conv >= 4 and tot_leads == 0 and tot_bounce_cur >= 65.0 and tot_clicks >= 10)
    _CRM_GOAL_IDS = {666033741, 702909735, 665429902, 666315548, 666315547}
    _non_crm_cpa_goal = bool(strategy_type in ("AVERAGE_CPA", "PAY_FOR_CONVERSION") and strat_goal_id and int(strat_goal_id) not in _CRM_GOAL_IDS)
    _GENERIC_1W = {
        "сервис", "ремонт", "обслуживание", "запчасти", "купить", "цена",
        "оборудование", "техника", "медоборудование", "медтехника",
        "аппарат", "прибор", "компании", "услуги", "монтаж", "то",
        "маммограф", "дефибриллятор", "инфузаматы", "урофлоуметр",
        "гастрофиброскоп", "гистерофиброскоп", "mindray", "яровит",
        "cd15", "vanb", "цами", "арц", "виллин", "easyprep", "пермед",
        "эрбаскан", "i-stat", "mediconet", "hysteromat", "spirograph",
    }

    keywords_to_suspend_raw = []
    for k in kws:
        kw_txt = (k.get("Keyword") or "").strip()
        _kw_low = kw_txt.lower()
        if not kw_txt or _kw_low.startswith("---autotargeting"):
            continue
        kid = str(k.get("Id") or "")
        st_c = kw_perf_cur.get(kid) or {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0}
        st_p = kw_perf_prev.get(kid) or {"impr": 0, "clicks": 0, "cost": 0.0, "bw": 0.0, "conv": 0.0}
        c_cl, c_co, c_cv = st_c["clicks"], round(st_c["cost"]), round(st_c["conv"])
        p_co, p_cv = round(st_p["cost"]), round(st_p["conv"])
        br = round(st_c["bw"] / c_cl, 1) if c_cl else 0.0
        cpc_kw = round(st_c["cost"] / c_cl, 1) if c_cl else 0.0
        nkw = _norm_kw_text(kw_txt)
        crm_k = crm_terms_cur.get(nkw) or {"leads": 0, "tier12": 0, "junk": 0}
        _kw_clean = re.sub(r'[+"!\[\]\-]+', " ", _kw_low).strip()
        _kw_toks = [t for t in _kw_clean.split() if t]

        reason = ""
        if _kw_clean == "autotargeting":
            reason = "Ошибочная ключевая фраза 'autotargeting' — дублирует системный автотаргетинг"
        elif len(_kw_toks) == 1 and _kw_toks[0] in _GENERIC_1W and crm_k["leads"] == 0 and c_cv == 0 and (c_co >= 25 or br >= 70.0 or c_cl >= 2):
            reason = f"Широкий/рискованный 1-словный ключ (отказы {br}%, {c_co} ₽, {c_cl} кл., 0 лидов CRM)"
        elif c_co >= 150 and crm_k["leads"] == 0 and br >= 70.0 and (c_cv == 0 or fake_goal_suspect):
            reason = f"Отказы {br}% и 0 лидов CRM ({c_co} ₽" + (f", ложные конв.: {c_cv}" if c_cv > 0 else "") + ")"
        elif c_co >= 150 and c_cl >= 3 and c_cv == 0 and crm_k["leads"] == 0:
            if p_cv > 0:
                reason = f"Пропали конверсии (ДО: {p_cv} → СЕЙЧАС: 0 при {c_co} ₽)"
            elif br >= 45:
                reason = f"Отказы {br}% и 0 лидов ({c_co} ₽)"
            else:
                reason = f"Расход {c_co} ₽ без конверсий и лидов CRM"
        elif p_co >= 400 and p_cv == 0 and c_co >= 150 and c_cv == 0 and crm_k["leads"] == 0:
            reason = f"Стабильно без отдачи (ДО {p_co} ₽ + СЕЙЧАС {c_co} ₽, 0 конв.)"

        if reason:
            keywords_to_suspend_raw.append({
                "keyword_id": int(k["Id"]),
                "adgroup_id": str(k.get("AdGroupId") or ""),
                "adgroup_name": ag_map.get(str(k.get("AdGroupId") or ""), ""),
                "keyword": kw_txt,
                "query": nkw,
                "clicks": c_cl, "cost": c_co, "cpc": cpc_kw, "bounce": br,
                "conversions": c_cv, "prev_cost": p_co, "prev_conversions": p_cv,
                "crm_leads": crm_k["leads"], "reason": reason,
                "trend": "worse" if (p_cv > 0 or c_co > p_co + 150) else "stable",
            })

    keywords_to_suspend = score_queries_with_ai(keywords_to_suspend_raw, ml_bundle, cname_real)
    keywords_to_suspend.sort(key=lambda x: (-x["cost"], x.get("ai_score", 50)))
    keywords_to_suspend = keywords_to_suspend[:25]

    anomalies = detect_campaign_anomalies(db, str(cid))

    recs = []
    potential_savings, cpc_improve, cvr_improve, ctr_improve = 0.0, 0.0, 0.12, 0.10

    mob = next((d for d in devices if d["key"] == "MOBILE"), None)
    if mob and live_mods.get("MOBILE_ADJUSTMENT", 100) > 50 and ((mob["cost"] >= 500 and mob["conversions"] == 0) or (mob["cost"] >= 400 and fake_goal_suspect and mob["bounce"] >= 70.0 and tot_leads == 0)):
        potential_savings += mob["cost"] * 0.75
        cpc_improve += 0.15
        mob_tail = "при 0 конверсий" if mob["conversions"] == 0 else f"при {mob['bounce']}% отказов и 0 лидов CRM (ложные конв.)"
        recs.append({
            "severity": "critical", "tag": "Устройства", "rec_key": "cut_mobile",
            "title": f"Смартфоны сожгли {mob['cost']:,} ₽ ({mob['share_pct']}%) {mob_tail}".replace(",", " "),
            "detail": f"Средний клик со смартфона {mob['cpc']} ₽, отказы {mob['bounce']}%. Поставьте корректировку ставок на смартфоны -50% (или -100% в ЕПК).",
            "impact_rub": round(mob["cost"] * 0.75),
        })

    tv_tab_cost = sum(d["cost"] for d in devices if d["key"] in ("SMART_TV", "TABLET") and (d["conversions"] == 0 or (fake_goal_suspect and tot_leads == 0)))
    _tv_tab_fixed = (live_mods.get("TABLET_ADJUSTMENT") == 0 and live_mods.get("SMART_TV_ADJUSTMENT") == 0)
    if not _tv_tab_fixed and (tv_tab_cost >= 100 or (tv_tab_cost >= 50 and fake_goal_suspect)):
        potential_savings += tv_tab_cost
        recs.append({
            "severity": "critical", "tag": "Устройства", "rec_key": "cut_tv_tablet",
            "title": f"Smart TV и Планшеты потратили {tv_tab_cost:,} ₽ с 0 лидов".replace(",", " "),
            "detail": "В B2B медоборудовании трафик с ТВ и планшетов даёт 75–90% отказов. Поставьте корректировку -100% на ТВ и планшеты.",
            "impact_rub": round(tv_tab_cost),
        })

    at_stat = crit_stats.get("AUTOTARGETING") or {"cost": 0, "clicks": 0, "conv": 0}
    kw_stat = crit_stats.get("KEYWORD") or {"cost": 0, "clicks": 0, "conv": 0}
    at_tot = at_stat["cost"] + kw_stat["cost"]
    at_share = (at_stat["cost"] / at_tot * 100) if at_tot > 0 else 0.0
    _at_non_exact = [c for c in at_cats_on if c != "EXACT"]
    _at_high_waste = at_stat["cost"] >= 800 and (at_stat["conv"] == 0 or at_share > 25 or "COMPETITOR" in at_cats_on)
    _at_early_leak = at_stat["cost"] >= 100 and bool(_at_non_exact) and (at_stat["conv"] == 0 or fake_goal_suspect or at_share > 15)
    if _at_non_exact and (_at_high_waste or _at_early_leak):
        save_at = at_stat["cost"] * (0.85 if (at_stat["conv"] == 0 or fake_goal_suspect) else 0.65)
        potential_savings += save_at
        cpc_improve += 0.18
        cats_txt = ", ".join(sorted(at_cats_on)) or "EXACT"
        recs.append({
            "severity": "critical", "tag": "Автотаргетинг", "rec_key": "cut_autotarget",
            "title": f"Автотаргетинг забрал {round(at_stat['cost']):,} ₽ ({at_share:.0f}% Поиска, {round(at_stat['conv'])} конв.)".replace(",", " "),
            "detail": f"Включены широкие категории [{cats_txt}], ставка {at_max_bid:.1f} ₽. Отключите COMPETITOR/BROADER/ALTERNATIVE/ACCESSORY (оставьте только EXACT) и снизьте ставку ---autotargeting.",
            "impact_rub": round(save_at),
        })

    avg_cpc_cur = round(tot_cost / max(tot_clicks, 1), 1)
    est_cap = int(min(max(round(avg_cpc_cur * 1.15, -1) if avg_cpc_cur > 0 else 80, 50), 120))
    if weekly_budget and weekly_budget >= 300:
        est_cap = min(est_cap, int(weekly_budget))
    conv_per_30d = round(tot_dir_conv * (30.0 / max(days_observed, 1)), 1)
    cur_cpa = round(tot_cost / tot_dir_conv) if tot_dir_conv > 0 else 0
    rec_cpa = int(min(max(round((cur_cpa * 0.8) if cur_cpa > 0 else 2500, -2), 800), 6000))
    cpa_ready = conv_per_30d >= 10
    cpa_exceeds_budget = bool(weekly_budget and weekly_budget > 0 and rec_cpa > weekly_budget)
    min_budget_for_cpa = max(int(weekly_budget or 0), int(round((rec_cpa * 2) / 500) * 500))
    safe_cpa_in_budget = min(rec_cpa, int(weekly_budget)) if (weekly_budget and weekly_budget >= 300) else rec_cpa

    # Живой расход за сегодня + диагностика остановки по бюджету
    today_iso_live = datetime.now().strftime("%Y-%m-%d")
    today_cost, today_clicks, today_conv = 0.0, 0, 0
    if token:
        try:
            if pdf_str <= today_iso_live <= dt_str:
                td_rows = [r for r in rep_cmp if (r.get("Date") or "")[:10] == today_iso_live]
            else:
                td_rows = _fetch_report(
                    token, f"ma_td_{cid}_{int(time.time()) % 10000}", "CAMPAIGN_PERFORMANCE_REPORT",
                    ["Date", "Clicks", "Cost", "Conversions"],
                    today_iso_live, today_iso_live,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [str(cid)]}],
                    goals=GOALS_LIST,
                )
            for tr in td_rows:
                today_cost += _fnum(tr.get("Cost"))
                today_clicks += int(_fnum(tr.get("Clicks")))
                today_conv += int(round(sum(_fnum(v) for k, v in (tr or {}).items() if k == "Conversions" or str(k).startswith("Conversions_"))))
        except Exception:
            pass

    status_clar = str(camp_info.get("StatusClarification") or "").strip()
    daily_budget_rub = round(((camp_info.get("DailyBudget") or {}).get("Amount") or 0) / 1_000_000)
    daily_est = daily_budget_rub or (round(weekly_budget / 7) if weekly_budget else 0)
    _sc_low = status_clar.lower()
    is_budget_paused = bool(
        any(w in _sc_low for w in ("бюджет", "лимит", "средств", "огранич", "счёт", "счет", "приостановлен"))
        or (daily_est > 0 and today_cost >= daily_est * 0.90)
    )
    budget_status = {
        "state": camp_info.get("State") or "",
        "status_clarification": status_clar,
        "today_cost": round(today_cost, 1),
        "today_clicks": today_clicks,
        "today_conv": today_conv,
        "daily_est": daily_est,
        "weekly_budget": weekly_budget,
        "is_budget_paused": is_budget_paused,
    }

    strategy_info = {
        "strategy_code": strategy_type,
        "strategy_ru": strategy_ru,
        "network_strategy_ru": STRAT_RU_MAP.get(net_strategy_type, net_strategy_type),
        "weekly_budget": weekly_budget,
        "bid_ceiling": bid_ceiling,
        "target_cpa": target_cpa,
        "goal_id": strat_goal_id,
        "avg_cpc": avg_cpc_cur,
        "conv_per_30d": conv_per_30d,
        "cur_cpa": cur_cpa,
        "recommended_cap": est_cap,
        "recommended_cpa": rec_cpa,
        "cpa_ready": cpa_ready,
        "cpa_exceeds_budget": cpa_exceeds_budget,
        "min_budget_for_cpa": min_budget_for_cpa,
        "safe_cpa_in_budget": safe_cpa_in_budget,
    }

    def _fspc(n):
        return f"{int(round(n)):,}".replace(",", " ")

    # ИИ-планирование бюджета для текущей кампании: текущий vs оптимальный + честный прогноз с учётом всех блоков
    _eff_leads_bp = tot_leads if tot_leads > 0 else round(tot_dir_conv * 0.65, 1)
    _actual_daily_bp = round(tot_cost / max(days_observed, 1))
    _cur_w_bp = int(weekly_budget or (daily_est * 7) or max(1000, int(round((_actual_daily_bp * 7) / 500) * 500)))
    _est_cpc_bp = round(avg_cpc_cur, 1) if avg_cpc_cur > 0 else 50.0
    _utm_broken_cnt = ads_without_utm + ads_broken_utm + ads_wrong_camp_utm
    _has_own_crm = (tot_deals > 0 and tot_rev > 0) or (tot_leads > 0)
    _has_own_conv = _eff_leads_bp > 0
    if tot_clicks >= 10 and _eff_leads_bp > 0:
        _lead_rate_bp = _eff_leads_bp / tot_clicks
        _bp_basis = "own_data"
        _bp_forecast_note = "Расчёт по фактической конверсии и сделкам этой кампании."
    elif _utm_broken_cnt > 0 and tot_clicks >= 10:
        _lead_rate_bp = 0.015
        _bp_basis = "utm_blind"
        _bp_forecast_note = f"Осторожный ориентир: { _utm_broken_cnt } объявл. без/со сломанной UTM — часть лидов CRM не привязана."
    else:
        # Байесовская консервативная оценка при 0 лидов и 0 конверсий в Директе
        _lead_rate_bp = round(min(0.015, max(0.004, 0.5 / max(tot_clicks + 40, 40))), 4)
        _bp_basis = "zero_own_prior"
        _bp_forecast_note = "Ориентир по среднему чеку CRM без своих сделок за период — сначала почините UTM и накопите лиды."
    _deal_rate_bp = (tot_deals / _eff_leads_bp) if (_eff_leads_bp > 0 and tot_deals > 0) else (min(max(acct_cr, 5.0), 25.0) / 100.0 if _has_own_conv else 0.12)
    _avg_chk_bp = round(tot_rev / tot_deals) if (tot_deals > 0 and tot_rev > 0) else int(acct_avg_check or 250000)
    _is_shared_limit = any(w in _sc_low for w in ("общего", "общий"))

    def _sim_bp(w_rub: int) -> dict:
        w_rub = max(300, int(round(w_rub)))
        d_rub = round(w_rub / 7)
        m_rub = round(w_rub * 30 / 7)
        m_clicks = round(m_rub / _est_cpc_bp) if _est_cpc_bp > 0 else 0
        m_leads = round(m_clicks * _lead_rate_bp, 1)
        m_deals = round(m_leads * _deal_rate_bp, 2)
        m_rev = round(m_deals * _avg_chk_bp)
        m_cpl = round(m_rub / m_leads) if m_leads >= 0.5 else 0
        return {
            "weekly": w_rub, "daily": d_rub, "monthly": m_rub,
            "clicks_30d": m_clicks, "leads_30d": m_leads, "deals_30d": m_deals,
            "revenue_30d": m_rev, "cpl": m_cpl,
            "delta_weekly": w_rub - _cur_w_bp,
            "delta_monthly": m_rub - round(_cur_w_bp * 30 / 7),
        }

    if status == "ok" or (tot_rev > tot_cost * 1.2 and tot_rev > 0) or (tot_deals >= 1 and tot_rev > 0):
        _opt_w_bp = max(_cur_w_bp + 1500, int(round((max(_cur_w_bp, _actual_daily_bp * 7) * 1.35) / 500) * 500))
        _opt_w_bp = min(_opt_w_bp, max(_cur_w_bp * 2, 35000))
        _bp_mode = "scale"
        _bp_reason = "Кампания окупается в CRM — ИИ предлагает увеличить лимит, чтобы убрать ограничения показов и масштабировать сделки."
        _bp_effect = "Даст больше горячих показов без остановок днём и увеличит объём целевых заявок и выручки."
    elif tier1 + tier2 >= 1 or tot_leads >= 2 or conv_per_30d >= 4:
        if is_budget_paused:
            _opt_w_bp = max(_cur_w_bp + 1000, int(round((_cur_w_bp * 1.25) / 500) * 500))
            _bp_mode = "unblock"
            _bp_reason = "Кампания даёт целевые заявки, но упирается в дневной лимит — повышение снимет остановку показов."
            _bp_effect = "Снимет паузу по бюджету, вернёт показы во второй половине дня и добавит лидов."
        else:
            _opt_w_bp = max(3000, _cur_w_bp)
            _bp_mode = "hold_opt"
            _bp_reason = "Кампания стабильно приносит лиды в рамках лимита — оптимально держать текущий бюджет или аккуратно поднять после чистки."
            _bp_effect = "Сохранит стабильный поток лидов без перегрева цены клика."
    elif status == "bad" or (tot_cost >= 2500 and tot_leads == 0 and tot_dir_conv == 0):
        _base_cut = min(_cur_w_bp, max(1000, _actual_daily_bp * 7)) if _cur_w_bp else 3000
        _has_any_conv = (tot_leads > 0 or tot_dir_conv >= 2)
        _floor_w = 2000 if _has_any_conv else 500
        _mult_w = 0.65 if _has_any_conv else 0.45
        _opt_w_bp = max(_floor_w, int(round((_base_cut * _mult_w) / 500) * 500))
        if _cur_w_bp >= (_floor_w + 1000) and _opt_w_bp >= _cur_w_bp:
            _opt_w_bp = max(_floor_w, _cur_w_bp - 500)
        _bp_mode = "cut"
        if tot_leads > 0:
            _bp_reason = f"Есть {tot_leads} лид(ов) CRM и {tot_dir_conv} конв. Директа, но пока без закрытых сделок — держим аккуратный лимит до отсева лишних запросов."
        elif tot_dir_conv > 0:
            _bp_reason = f"Есть {tot_dir_conv} конв. Директа, но 0 лидов CRM — сжимаем лимит до проверки атрибуции и чистки запросов."
        else:
            _bp_reason = "Трафик тратит деньги при 0 лидов CRM — ИИ предлагает сжать лимит до чистки ключей и минус-слов."
        _bp_effect = f"Сэкономит ~{_fspc(max(0, round((_cur_w_bp - _opt_w_bp) * 30 / 7)))} ₽/мес на сливе, которые можно перелить в окупаемые кампании."
    else:
        if is_budget_paused and _actual_daily_bp * 7 > _cur_w_bp * 0.8:
            _opt_w_bp = max(_cur_w_bp + 500, int(round((_cur_w_bp * 1.2) / 500) * 500))
            _bp_mode = "test_up"
            _bp_reason = "Кампания упирается в лимит на этапе теста — небольшое расширение ускорит сбор статистики для ИИ."
            _bp_effect = "Увеличит суточный охват и даст больше данных для оценки целевых запросов."
        else:
            _opt_w_bp = _cur_w_bp if _cur_w_bp >= 1000 else 2500
            _bp_mode = "hold"
            _bp_reason = "Тестовый бюджет сбалансирован — оставьте текущий лимит до накопления статистики по лидам."
            _bp_effect = "Зафиксирует текущий темп расхода как базу ДО → ПОСЛЕ для обучения ИИ."

    if strategy_type == "AVERAGE_CPA" and target_cpa and _opt_w_bp < int(target_cpa):
        _opt_w_bp = int(target_cpa)
        _bp_reason += f" Учтено правило Директа: бюджет ≥ целевой CPA ({_fspc(target_cpa)} ₽)."

    budget_plan = {
        "current_weekly": _cur_w_bp,
        "current_daily": round(_cur_w_bp / 7),
        "current_monthly": round(_cur_w_bp * 30 / 7),
        "actual_daily_spend": _actual_daily_bp,
        "today_cost": round(today_cost, 1),
        "is_budget_paused": is_budget_paused,
        "is_shared_account_limit": _is_shared_limit,
        "status_clarification": status_clar,
        "optimal_weekly": _opt_w_bp,
        "optimal_daily": round(_opt_w_bp / 7),
        "optimal_monthly": round(_opt_w_bp * 30 / 7),
        "min_for_cpa_strategy": min_budget_for_cpa,
        "forecast_basis": _bp_basis,
        "forecast_note": _bp_forecast_note,
        "ai_mode": _bp_mode,
        "opt_reason": _bp_reason,
        "what_happens": _bp_effect,
        "unit_economics": {
            "cpc": _est_cpc_bp,
            "lead_per_click": round(_lead_rate_bp, 4),
            "deal_per_lead": round(_deal_rate_bp, 4),
            "avg_check": _avg_chk_bp,
        },
        "current_forecast": _sim_bp(_cur_w_bp),
        "optimal_forecast": _sim_bp(_opt_w_bp),
    }

    _cpa_budget_hint = (
        f" Важно: по правилам Директа целевая CPA ({_fspc(rec_cpa)} ₽) не может превышать недельный бюджет ({_fspc(weekly_budget)} ₽) — при переключении ИИ предложит поднять лимит от {_fspc(rec_cpa)} ₽ (оптимально {_fspc(min_budget_for_cpa)} ₽/нед) или задать CPA ≤{_fspc(weekly_budget)} ₽."
        if cpa_exceeds_budget else ""
    )
    if strategy_type == "WB_MAXIMUM_CLICKS" and not bid_ceiling:
        cpc_improve += 0.15
        rec_choice_txt = (
            f"Решение 1 (быстро): поставить потолок цены клика ~{est_cap} ₽ — бюджет {_fspc(weekly_budget)} ₽/нед сохранится, дорогие клики по 150–200+ ₽ отрежутся. "
            + (f"Решение 2 (оптимально): за 30 дн ~{conv_per_30d:.0f} конв. (CPA ~{_fspc(cur_cpa)} ₽) — достаточно для перевода на «Максимум конверсий» (цель ~{_fspc(rec_cpa)} ₽)."
               if cpa_ready else
               f"Переход на «Максимум конверсий» оптимален при ≥10 конв./мес (сейчас ~{conv_per_30d:.1f}/мес) — сначала ограничьте клик до ~{est_cap} ₽.")
            + _cpa_budget_hint
        )
        recs.append({
            "severity": "critical", "tag": "Стратегия", "rec_key": "set_bid_ceiling",
            "title": f"Сейчас «{strategy_ru}» без потолка цены клика (ср. CPC {avg_cpc_cur} ₽, бюджет {_fspc(weekly_budget)} ₽/нед)",
            "detail": rec_choice_txt,
            "impact_rub": round(tot_cost * 0.2),
        })
    elif strategy_type == "WB_MAXIMUM_CLICKS" and bid_ceiling:
        recs.append({
            "severity": "growth" if cpa_ready else "info", "tag": "Стратегия", "rec_key": "strategy_status",
            "title": f"Актуально в Директе: «{strategy_ru}» • потолок {bid_ceiling} ₽ • бюджет {_fspc(weekly_budget)} ₽/нед",
            "detail": (
                f"Защита от дорогих кликов включена (ср. CPC {avg_cpc_cur} ₽, за 30 дн ~{conv_per_30d:.1f} конв.). "
                + (f"Решение для роста лидов: конверсий достаточно (≥10/мес) — нажмите «На Макс. конверсий», чтобы алгоритм приводил больше заявок по целевой CPA ~{_fspc(rec_cpa)} ₽."
                   if cpa_ready else
                   "Когда накопится ≥10 целевых конверсий в месяц, переключите кнопкой на «Максимум конверсий» (средняя CPA).")
            ),
            "impact_rub": 0,
        })
    else:
        if strategy_type in ("AVERAGE_CPA", "PAY_FOR_CONVERSION") and (fake_goal_suspect or (_non_crm_cpa_goal and tot_leads == 0 and tot_cost >= 400)):
            recs.append({
                "severity": "critical", "tag": "Стратегия", "rec_key": "strategy_status",
                "title": f"Опасная цель CPA (GoalId {strat_goal_id or '—'}): {tot_dir_conv} конв. Директа при 0 лидах CRM и {tot_bounce_cur}% отказов",
                "detail": f"Алгоритм «{strategy_ru}» видит дешёвую микро-конверсию (факт. CPA ~{_fspc(cur_cpa)} ₽ против цели {_fspc(target_cpa or 0)} ₽) и агрессивно выкупает мусорный трафик. Переключите GoalId на CRM-цель 666033741 («Качественный лид») / 665429902 («Новый Лид») или временно переведите на «Максимум кликов» с потолком ставки.",
                "impact_rub": round(tot_cost * 0.65),
            })
        else:
            recs.append({
                "severity": "info", "tag": "Стратегия", "rec_key": "strategy_status",
                "title": f"Актуально в Директе: «{strategy_ru}»" + (f" • цель CPA {_fspc(target_cpa)} ₽" if target_cpa else "") + f" • бюджет {_fspc(weekly_budget)} ₽/нед",
                "detail": f"Ср. CPC сейчас {avg_cpc_cur} ₽, за 30 дн ~{conv_per_30d:.1f} конв." + (f", факт. CPA {_fspc(cur_cpa)} ₽. Можно скорректировать целевую CPA кнопкой справа." if cur_cpa else "."),
                "impact_rub": 0,
            })

    _cur_f = budget_plan["current_forecast"]
    _opt_f = budget_plan["optimal_forecast"]
    _dlt_w = _opt_f["delta_weekly"]
    _dlt_sign = "+" if _dlt_w > 0 else ""
    if is_budget_paused:
        _b_sev = "critical" if status == "ok" else ("warning" if status != "bad" else "info")
        _b_title = f"Лимит режет показы: сейчас {_fspc(_cur_w_bp)} ₽/нед (сегодня {round(today_cost)} ₽) → ИИ-план: {_fspc(_opt_w_bp)} ₽/нед"
        _b_intro = (f"Статус Директа: «{status_clar}». " if status_clar else "") + f"Если стоит общий лимит аккаунта (напр. 28 000 ₽/нед), квоту могут забирать сливающие кампании. "
    else:
        _b_sev = "growth" if _bp_mode == "scale" else ("warning" if (_bp_mode == "cut" and _opt_w_bp < _cur_w_bp) else "info")
        _b_title = f"Планирование бюджета: сейчас {_fspc(_cur_w_bp)} ₽/нед (~{_fspc(_cur_f['monthly'])} ₽/мес) → ИИ-план: {_fspc(_opt_w_bp)} ₽/нед"
        _b_intro = ""

    _b_detail = (
        f"{_b_intro}{_bp_reason} "
        f"Цена применения ИИ-плана: {_fspc(_opt_w_bp)} ₽/нед (~{_fspc(_opt_f['monthly'])} ₽/мес, разница {_dlt_sign}{_fspc(_dlt_w)} ₽/нед). "
        f"Ожидаемый эффект за 30 дн: ~{_opt_f['clicks_30d']} кл., ~{_opt_f['leads_30d']} лидов CRM, ~{_fspc(_opt_f['revenue_30d'])} ₽ выручки. "
        f"Нажмите кнопку справа, чтобы сравнить «Текущий» vs «План ИИ» vs «Свой бюджет», проанализировать и применить."
    )
    recs.append({
        "severity": _b_sev,
        "tag": "Бюджет / Лимит",
        "rec_key": "budget_limit_alert",
        "title": _b_title,
        "detail": _b_detail,
        "impact_rub": abs(_opt_f["delta_monthly"]) if _bp_mode == "cut" else 0,
    })

    _metr_on = sets.get("ADD_METRICA_TAG", "NO") == "YES"
    if (ads_without_utm > 0 or ads_broken_utm > 0 or ads_wrong_camp_utm > 0) or (tot_dir_conv >= 3 and tot_leads == 0) or not _metr_on:
        _utm_rem_cnt = ads_without_utm + ads_broken_utm + ads_wrong_camp_utm
        _utm_title = (
            f"Не хватает UTM в {_utm_rem_cnt} объявл. (Метрика уже включена)"
            if (_metr_on and _utm_rem_cnt > 0)
            else "Ложный слив / сломанная разметка: заявки не привязываются к кампании в CRM"
        )
        recs.append({
            "severity": "critical", "tag": "Аналитика / UTM", "rec_key": "fix_utm",
            "title": _utm_title,
            "detail": f"Метрика: {'включена' if _metr_on else 'ВЫКЛ'}. Без UTM: {ads_without_utm} объявл., с битыми %7B...%7D: {ads_broken_utm}, чужая UTM: {ads_wrong_camp_utm}. Конверсий в Директе: {tot_dir_conv}, в CRM: {tot_leads}. Нажмите кнопку, чтобы прописать рабочие UTM в объявления и привязать сделки CRM к ИИ.",
            "impact_rub": 0,
        })

    if zero_queries:
        z_sum = sum(q["cost"] for q in zero_queries[:15])
        potential_savings += z_sum * 0.6
        recs.append({
            "severity": "warning", "tag": "Минус-слова", "rec_key": "add_negatives",
            "title": f"Найдено {len(zero_queries)} пустых запросов (Топ-15 съели {z_sum:,} ₽ с 0 конверсий)".replace(",", " "),
            "detail": (
                f"ML-модель нашла {len(neg_candidates)} минус-слов, приводящих к расходу без заявок и браку (список готов к копированию ниже)."
                if neg_candidates else
                f"Найдено {len(zero_queries)} пустых запросов (их корни совпадают с целевыми, поэтому лучше добавить точечные фразовые минус-слова во вкладке 3)."
            ),
            "impact_rub": round(z_sum * 0.6),
        })

    rsy = next((n for n in networks if n["key"] == "AD_NETWORK"), None)
    if rsy and (rsy["bounce"] > 45 or len(excl_sites) < 30 or bad_placements):
        bad_pl_cost = sum(p["cost"] for p in bad_placements[:15])
        if rsy["conversions"] == 0 and rsy["cost"] > 500:
            potential_savings += rsy["cost"] * 0.8
        recs.append({
            "severity": "warning", "tag": "РСЯ и площадки", "rec_key": "clean_rsy",
            "title": f"РСЯ: расход {rsy['cost']:,} ₽, отказы {rsy['bounce']}%, запрещено площадок: {len(excl_sites)}".replace(",", " "),
            "detail": f"Топ пустых площадок съели {bad_pl_cost:,} ₽. Перенесите базу запрещённых площадок и добавьте мусорные домены из списка ниже.".replace(",", " "),
            "impact_rub": round(bad_pl_cost or (rsy["cost"] * 0.5)),
        })

    ctr_val = (tot_clicks / tot_impr * 100) if tot_impr else 0.0
    if ads_no_title2 > 0 or ads_no_sitelinks > 0 or ads_no_price > 0 or ctr_val < 5.0:
        ctr_improve += 0.20
        cpc_improve += 0.08
        recs.append({
            "severity": "growth", "tag": "Снижение CPC и CTR", "rec_key": "boost_ad_ctr",
            "title": f"Рост качества объявлений поднимет CTR (сейчас {ctr_val:.2f}%) и снизит CPC на 10–20%",
            "detail": f"Проблема: без второго заголовка — {ads_no_title2}, без цены — {ads_no_price}, без быстрых ссылок — {ads_no_sitelinks}. Решение: нажмите «Создать B2B-объявление» — ИИ добавит в Директ новый вариант с Вторым заголовком, РУ РФ, оффером и вашей UTM-ссылкой (снижает CPC и отсекает нецелевых).",
            "impact_rub": round(tot_cost * 0.12),
        })

    _active_kw_norms = {re.sub(r"\s+", " ", str(k.get("Keyword") or "").strip().lower().strip("-!\"[]")) for k in kws}
    _unadded_wins = [q for q in win_queries if re.sub(r"\s+", " ", str(q.get("query") or "").strip().lower()) not in _active_kw_norms]
    if win_queries:
        top_w = ", ".join(q["query"] for q in (_unadded_wins or win_queries)[:4])
        recs.append({
            "severity": "growth" if _unadded_wins else "info",
            "tag": "Масштабирование лидов",
            "rec_key": "scale_winners",
            "title": (
                f"Точка роста: {len(_unadded_wins)} из {len(win_queries)} лидеров ещё не закреплены как отдельные ключи"
                if _unadded_wins else
                f"Лидеры конверсий ({len(win_queries)}) уже закреплены в активных ключах — можно усилить хвостами"
            ),
            "detail": f"Лидеры: {top_w}. Решение: система добавит/возобновит эти фразы-лидеры и их коммерческие хвосты (купить / цена / с РУ) в активной группе Директа.",
            "impact_rub": round(tot_cost * 0.15) if _unadded_wins else 0,
        })
    elif status != "bad" and strategy_type != "AVERAGE_CPA":
        recs.append({
            "severity": "growth", "tag": "Масштабирование лидов", "rec_key": "switch_to_cpa",
            "title": "Больше лидов за меньшие деньги: оптимизация под целевую заявку",
            "detail": f"Решение: при ≥10 целевых лидах/мес переведите стратегию на «Максимум конверсий (средняя CPA ~{_fspc(rec_cpa)} ₽)» кнопкой справа, чтобы алгоритм сам искал покупателей вместо пустых кликов.",
            "impact_rub": 0,
        })

    if len(keywords_to_add) >= 2:
        top_add_preview = ", ".join(x["query"] for x in keywords_to_add[:4])
        recs.append({
            "severity": "growth", "tag": "Семантика / Рост", "rec_key": "add_keywords",
            "title": f"Найдено {len(keywords_to_add)} целевых запросов для добавления в Директ",
            "detail": f"Проблема: конверсионные запросы ({top_add_preview}) ещё не закреплены как отдельные ключи. Решение: нажмите кнопку — добавим лучшие фразы в Директ (при желании скорректировать список откройте вкладку 3).",
            "impact_rub": 0,
        })

    if keywords_to_suspend:
        susp_cost = sum(x["cost"] for x in keywords_to_suspend)
        recs.append({
            "severity": "warning", "tag": "Ключи / Чистка", "rec_key": "suspend_keywords",
            "title": f"Найдено {len(keywords_to_suspend)} неэффективных ключей (потратили {susp_cost:,} ₽ с 0 конв.)".replace(",", " "),
            "detail": "Проблема: активные ключевые фразы тратят бюджет без заявок. Решение: нажмите «Остановить сливные ключи» — сразу поставим их на паузу в Директе без захода в кабинет.",
            "impact_rub": round(susp_cost * 0.7),
        })

    # Подключаем трекинг применённых рекомендаций (ДО -> ПОСЛЕ) и не даём внедрённым рекомендациям исчезнуть
    applied_map = _load_applied_recs(db, str(cid))
    applied_list = []
    if applied_map:
        today_iso = datetime.now().strftime("%Y-%m-%d")
        min_app_iso = min((v.get("applied_iso") or today_iso) for v in applied_map.values())
        live_after_rows = []
        if min_app_iso < today_iso and token:
            if min_app_iso >= df_str and dt_str >= today_iso:
                live_after_rows = [r for r in rep_cmp if min_app_iso <= (r.get("Date") or "")[:10] <= today_iso]
            else:
                live_after_rows = _fetch_report(
                    token, f"ma_after_{cid}_{int(time.time()) % 10000}", "CAMPAIGN_PERFORMANCE_REPORT",
                    ["Date", "Impressions", "Clicks", "Cost", "Conversions"],
                    min_app_iso, today_iso,
                    filt=[{"Field": "CampaignId", "Operator": "EQUALS", "Values": [str(cid)]}],
                    goals=GOALS_LIST,
                )
        rec_by_key = {r["rec_key"]: r for r in recs}
        for rk, entry in applied_map.items():
            tracking = _build_before_after_view(db, str(cid), cname_real, entry, live_after_rows)
            applied_list.append({
                "rec_key": rk,
                "action": entry.get("action") or rk,
                "tag": entry.get("tag") or "В работе",
                "title": entry.get("title") or entry.get("tag") or rk,
                "summary": entry.get("summary") or "",
                "applied_at": entry.get("applied_at") or "",
                "state": tracking.get("state"),
                "state_label": tracking.get("state_label"),
                "undo_info": entry.get("undo_info") or {},
            })
            target_rk = rk
            if rk not in rec_by_key and rk in ("set_bid_ceiling", "switch_strategy_cpa", "switch_to_cpa") and "strategy_status" in rec_by_key:
                target_rk = "strategy_status"
            if target_rk == "fix_utm" and (ads_without_utm + ads_broken_utm + ads_wrong_camp_utm) > 0:
                if target_rk in rec_by_key:
                    rec_by_key[target_rk]["applied"] = tracking
                    rec_by_key[target_rk]["severity"] = "warning"
            elif target_rk in rec_by_key:
                rec_by_key[target_rk]["applied"] = tracking
                rec_by_key[target_rk]["severity"] = "applied"
            else:
                recs.append({
                    "severity": "applied",
                    "tag": entry.get("tag") or "Оптимизация",
                    "rec_key": rk,
                    "title": entry.get("title") or entry.get("summary") or rk,
                    "detail": entry.get("summary") or "Изменение применено в Яндекс.Директе и отслеживается системой.",
                    "impact_rub": 0,
                    "applied": tracking,
                })
        recs.sort(key=lambda x: (0 if not x.get("applied") else 1))

    waste_share = min(potential_savings / tot_cost, 0.78) if tot_cost > 0 else 0.20
    eff_leads = tot_leads if tot_leads > 0 else round(tot_dir_conv * 0.65, 1)
    tot_bounce = sum(n["bounce"] * n["clicks"] for n in networks) / max(sum(n["clicks"] for n in networks), 1)
    forecast = build_forecast_horizons(
        str(cid),
        {
            "days_observed": days_observed, "cost": tot_cost, "impressions": tot_impr, "clicks": tot_clicks,
            "cpc": (tot_cost / tot_clicks) if tot_clicks else 0.0, "ctr": ctr_val, "bounce": tot_bounce,
            "direct_conv": tot_dir_conv, "leads": tot_leads, "eff_leads": eff_leads,
            "deals": tot_deals, "won_or_deals": tot_deals, "revenue": tot_rev,
        },
        {"waste_share": waste_share, "cpc_improve": min(cpc_improve, 0.45), "cvr_improve": cvr_improve, "ctr_improve": ctr_improve},
        acct_avg_check, acct_cr, ml_bundle=ml_bundle,
    )

    utm_template = f"?utm_source=yandex&utm_medium=cpc&utm_campaign={cid}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"

    res = {
        "campaign_id": str(cid),
        "name": cname_real,
        "period": {"date_from": df_str, "date_to": dt_str, "days": days_observed, "cmp_from": pdf_str, "cmp_to": pdt_str, "cmp_days": prev_days_observed},
        "settings": {
            "type": camp_info.get("Type") or "", "state": camp_info.get("State") or "",
            "strategy": strategy_type, "strategy_ru": strategy_ru,
            "strategy_info": strategy_info,
            "budget_status": budget_status,
            "weekly_budget": weekly_budget, "bid_ceiling": bid_ceiling, "target_cpa": target_cpa,
            "attribution": sub.get("AttributionModel") or "AUTO",
            "add_metrica_tag": sets.get("ADD_METRICA_TAG", "NO"),
            "area_of_interest": sets.get("ENABLE_AREA_OF_INTEREST_TARGETING", "NO"),
            "region_ids": all_region_ids_union, "regions_text": campaign_regions_text,
            "neg_keywords_count": len(neg_kws), "negatives_count": len(neg_kws),
            "neg_keywords_all": [str(w).strip() for w in neg_kws if str(w).strip()],
            "neg_keywords_low": sorted({w.strip("-!\"[] ").lower() for w in neg_kws if w})[:1000],
            "excluded_sites_count": len(excl_sites),
            "blocked_ips_count": len(blocked_ips), "at_max_bid": round(at_max_bid, 1),
            "at_categories": sorted(at_cats_on), "bid_modifiers": mod_summary, "device_modifiers_map": live_mods,
            "ads_without_utm": ads_without_utm, "ads_broken_utm": ads_broken_utm, "ads_wrong_camp_utm": ads_wrong_camp_utm,
        },
        "crm": {
            "leads": tot_leads, "tier1": tier1, "tier2": tier2, "deals": tot_deals,
            "revenue": round(tot_rev), "direct_conversions": tot_dir_conv, "cost": round(tot_cost), "status": status,
        },
        "slices": {
            "networks": networks, "devices": devices,
            "search_split": {
                "keyword_cost": round(kw_stat["cost"]), "keyword_clicks": kw_stat["clicks"], "keyword_conv": round(kw_stat["conv"]),
                "at_cost": round(at_stat["cost"]), "at_clicks": at_stat["clicks"], "at_conv": round(at_stat["conv"]),
                "at_share_pct": round(at_share, 1),
            },
        },
        "period_compare": period_compare,
        "adgroups": adgroups_out,
        "keywords_catalog": keywords_catalog,
        "direct_sync_check": {
            "verified": True,
            "checked_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            "groups_total": len(adgroups_out),
            "groups_eligible": sum(1 for g in adgroups_out if g["serving_status"] == "ELIGIBLE"),
            "groups_rarely_served": sum(1 for g in adgroups_out if g["serving_status"] != "ELIGIBLE"),
            "kw_on": len(kws),
            "kw_suspended": len(kws_suspended),
            "negatives_campaign": len(neg_kws),
            "negatives_groups": sum(g["neg_count"] for g in adgroups_out),
            "regions_summary": campaign_regions_text,
        },
        "keywords_summary": {
            "total_on": len(kws),
            "total_suspended": len(kws_suspended),
            "groups_total": len(adgroups_out),
            "need_add": len(keywords_to_add),
            "need_suspend": len(keywords_to_suspend),
        },
        "queries": {
            "zero": zero_queries[:30],
            "resolved_zero": resolved_zero_queries[:60],
            "winners": win_queries[:20],
            "neg_candidates": neg_candidates,
            "compare": query_compare,
            "to_add": keywords_to_add,
            "to_suspend": keywords_to_suspend,
        },
        "placements": {"bad": bad_placements[:15]},
        "ads": {"samples": ad_samples},
        "market_intel": market_intel,
        "anomalies": anomalies,
        "recommendations": recs,
        "applied_summary": {"count": len(applied_list), "items": applied_list},
        "potential_monthly_savings": round(potential_savings * (30.0 / days_observed)),
        "utm_template": utm_template,
        "budget_plan": budget_plan,
        "forecast": forecast,
    }
    # Обучаем локальный ИИ на реальных исходах ДО/ПОСЛЕ (запросы + ключи + оптимизации)
    try:
        learn_items = []
        if sq_has_cur_window:
            for qc in query_compare[:40]:
                # При произвольном сравнении А vs Б (например, год к году) опираемся на факты текущего окна А,
                # чтобы сезонные колебания не искажали тренд; при примыкающем ДО->ПОСЛЕ учитываем и тренд.
                _use_trend = (not has_custom_cmp and sq_has_prev_window)
                _crm_good_q = max(int(qc.get("crm_tier12") or 0) + int(qc.get("crm_deals") or 0), int(qc.get("crm_leads") or 0) - int(qc.get("crm_junk") or 0))
                _crm_junk_q = int(qc.get("crm_junk") or 0)
                if (_use_trend and qc["trend"] in ("better", "new_win")) or qc["conversions"] > 0 or _crm_good_q > 0:
                    learn_items.append({
                        "key": f"{cid}:q:{qc['query'].lower()}",
                        "kind": "query_win",
                        "text": qc["query"],
                        "label": 1,
                        "weight": min(2.4, 1.2 + 0.25 * (qc["conversions"] + _crm_good_q + int(qc.get("crm_deals") or 0))),
                        "reason": qc["trend_label"],
                        "cost": qc["cost"],
                        "conv": qc["conversions"] + _crm_good_q,
                    })
                elif (_crm_junk_q > 0 and _crm_good_q == 0 and qc["conversions"] == 0) or (qc["cost"] >= 1500 and qc["clicks"] >= 10 and qc["conversions"] == 0 and qc["crm_leads"] == 0):
                    learn_items.append({
                        "key": f"{cid}:q:{qc['query'].lower()}",
                        "kind": "query_waste",
                        "text": qc["query"],
                        "label": 0,
                        "weight": min(0.65, 0.30 + qc["cost"] / 6000.0),
                        "reason": ("Некачественный лид CRM" if _crm_junk_q > 0 else qc["trend_label"]),
                        "cost": qc["cost"],
                        "conv": 0,
                    })
        for _kc in keywords_catalog[:80]:
            if _kc.get("is_autotarget") or _kc.get("state") != "ON":
                continue
            _crm_good_k = max(int(_kc.get("crm_tier12") or 0) + int(_kc.get("crm_deals") or 0), int(_kc.get("crm_leads") or 0) - int(_kc.get("crm_junk") or 0))
            _crm_junk_k = int(_kc.get("crm_junk") or 0)
            if _kc["conversions"] > 0 or _crm_good_k > 0:
                learn_items.append({
                    "key": f"{cid}:kw:{_kc['keyword_id']}",
                    "kind": "query_win",
                    "text": _kc["query"],
                    "label": 1,
                    "weight": min(2.4, 1.15 + 0.25 * (_kc["conversions"] + _crm_good_k + int(_kc.get("crm_deals") or 0))),
                    "reason": f"Ключ ON дал {_kc['conversions']} конв / {_crm_good_k} целевых CRM",
                    "cost": _kc["cost"],
                    "conv": _kc["conversions"] + _crm_good_k,
                })
            elif (_crm_junk_k > 0 and _crm_good_k == 0 and _kc["conversions"] == 0) or (_kc["cost"] >= 1500 and _kc["clicks"] >= 10 and _kc["conversions"] == 0 and _kc["crm_leads"] == 0):
                learn_items.append({
                    "key": f"{cid}:kw:{_kc['keyword_id']}",
                    "kind": "query_waste",
                    "text": _kc["query"],
                    "label": 0,
                    "weight": min(0.65, 0.30 + _kc["cost"] / 6000.0),
                    "reason": ("Некачественный лид CRM" if _crm_junk_k > 0 else f"Ключ ON потратил {_kc['cost']} ₽ без заявок"),
                    "cost": _kc["cost"],
                    "conv": 0,
                })
        for ap_item in applied_list:
            if ap_item.get("state") in ("improved", "watch"):
                learn_items.append({
                    "key": f"{cid}:rec:{ap_item.get('rec_key')}",
                    "kind": "rec_outcome",
                    "tag": ap_item.get("tag") or "Оптимизация",
                    "text": ap_item.get("summary") or ap_item.get("rec_key") or "",
                    "label": 1 if ap_item.get("state") == "improved" else 0,
                    "weight": 1.5,
                    "reason": ap_item.get("state_label") or "",
                })
        if learn_items:
            record_ai_learning_outcomes(db, str(cid), cname_real, learn_items, auto_retrain=False)
            _spawn_bg_ml_retrain()
    except Exception as e:
        logger.debug(f"learn_items skip: {e}")

    # Единый реестр активных контуров управления (синхронизируется между всеми вкладками, правым блоком и ИИ)
    _app_keys_set = set(applied_map.keys()) if applied_map else set()
    _at_live_done = bool(at_cats_on) and not any(c != "EXACT" for c in at_cats_on) and (at_max_bid <= 1.0 or strategy_type in ("WB_MAXIMUM_CLICKS", "AVERAGE_CPA", "PAY_FOR_CONVERSION"))
    _mob_val = live_mods.get("MOBILE_ADJUSTMENT")
    _tv_done = (live_mods.get("TABLET_ADJUSTMENT") == 0 and live_mods.get("SMART_TV_ADJUSTMENT") == 0)
    _dev_done = bool("cut_mobile" in _app_keys_set or "cut_tv_tablet" in _app_keys_set or (_mob_val is not None and _mob_val <= 50) or _tv_done)
    _ads_with_t2 = sum(1 for _a in ad_samples if (_a.get("title2") or "").strip())
    _utm_rem_all = ads_without_utm + ads_broken_utm + ads_wrong_camp_utm
    active_controls = {
        "autotarget_done": bool("cut_autotarget" in _app_keys_set or _at_live_done),
        "devices_done": _dev_done,
        "strategy_done": bool("set_bid_ceiling" in _app_keys_set or "switch_strategy_cpa" in _app_keys_set or "strategy_status" in _app_keys_set or strategy_type == "AVERAGE_CPA" or (bid_ceiling and bid_ceiling > 0)),
        "budget_done": bool("budget_limit_alert" in _app_keys_set),
        "negatives_done": bool(("add_negatives" in _app_keys_set or len(neg_kws) > 0) and len(neg_candidates) == 0),
        "rsy_done": bool("clean_rsy" in _app_keys_set or len(bad_placements) == 0),
        "ads_ab_done": bool("boost_ad_ctr" in _app_keys_set or _ads_with_t2 >= 1),
        "utm_done": bool(sets.get("ADD_METRICA_TAG", "NO") == "YES" and _utm_rem_all == 0),
        "keywords_done": bool(("add_keywords" in _app_keys_set or len(keywords_to_add) == 0) and ("suspend_keywords" in _app_keys_set or len(keywords_to_suspend) == 0)),
    }
    _done_cnt = sum(1 for v in active_controls.values() if v)
    active_controls["done_count"] = _done_cnt
    active_controls["total_count"] = 9
    res["active_controls"] = active_controls

    # Единый мозг ИИ: живые связи и взаимодействия между всеми блоками кампании и аккаунта
    cross_links = []
    if _done_cnt >= 6:
        cross_links.append({
            "pair": f"Контур управления ({_done_cnt}/9 в работе)",
            "severity": "growth",
            "text": f"Внедрено {_done_cnt} из 9 ключевых защит (синхронизировано во всех вкладках и в правом журнале). ИИ отслеживает динамику ДО → ПОСЛЕ и обучается на новых кликах и лидах CRM (надёжная оценка через 3–7 дней).",
        })
    if cpa_exceeds_budget:
        cross_links.append({
            "pair": "Стратегия ↔ Бюджет",
            "severity": "warning",
            "text": f"Для «Макс. конверсий» (цель CPA ~{_fspc(rec_cpa)} ₽) текущий недельный бюджет {_fspc(weekly_budget)} ₽ мал (правило Директа: CPA ≤ бюджета). Сначала поднимите бюджет от {_fspc(rec_cpa)} ₽ (лучше {_fspc(min_budget_for_cpa)} ₽/нед) или ограничьте клик до ~{est_cap} ₽.",
        })
    if is_budget_paused:
        _lim_who = "общий счёт аккаунта + дневной предел" if _is_shared_limit else "недельный/дневной лимит кампании"
        cross_links.append({
            "pair": "Статус показов ↔ Планировщик",
            "severity": "critical" if status == "ok" else "warning",
            "text": f"Показы остановились ({status_clar or f'сегодня {round(today_cost)} ₽ / ~{daily_est} ₽/д'}): сработал {_lim_who}. Пока не разгрузите квоту в Планировщике аккаунта или не отрежете слив, трафик встаёт днём.",
        })
    if (ads_without_utm + ads_broken_utm + ads_wrong_camp_utm) > 0 or sets.get("ADD_METRICA_TAG", "NO") != "YES":
        cross_links.append({
            "pair": "UTM / Метрика ↔ CRM ↔ ИИ",
            "severity": "critical",
            "text": f"Объявлений со сломанной/отсутствующей UTM: {ads_without_utm + ads_broken_utm + ads_wrong_camp_utm}. Из-за этого заявки в CRM не привязываются к #{cid}, Прогноз бюджета занижен (0 своих сделок), а ИИ-память недополучает «слова-магниты».",
        })
    if potential_savings >= 300 or len(resolved_zero_queries) > 0 or len(zero_queries) > 0:
        cross_links.append({
            "pair": "Чистка запросов ↔ CPC ↔ Лиды",
            "severity": "growth",
            "text": f"Уже защищено в Директе запросов: {len(resolved_zero_queries)}, осталось на чистку: {len(zero_queries)} (резерв экономии ~{_fspc(res['potential_monthly_savings'])} ₽/мес). Высвобожденный бюджет уйдёт в {len(win_queries) or len(keywords_to_add)} целевых запросов и приблизит порог ≥10 конв./мес для CPA-стратегии.",
        })
    if ads_no_title2 > 0 or ctr_val < 5.0:
        cross_links.append({
            "pair": "Объявления (CTR) ↔ CPC ↔ Лимит",
            "severity": "info",
            "text": f"Без 2-го заголовка: {ads_no_title2} объявл., CTR {ctr_val:.2f}%. Рост CTR через B2B-объявления снижает CPC (сейчас {avg_cpc_cur} ₽), поэтому при том же лимите {_fspc(_cur_w_bp)} ₽/нед кампания приведёт больше кликов до остановки.",
        })
    res["cross_block_links"] = cross_links

    _ct_camp_name = (locals().get("crm_row") or {}).get("name") or (locals().get("camp_obj") or {}).get("Name") or ""
    _ct_camp = get_campaign_calltracking_stats(db, _ct_camp_name, str(cid), locals().get("dt_from"), locals().get("dt_to"))
    res["calltracking"] = _ct_camp
    _ct_recs = res.get("recommendations") if isinstance(res.get("recommendations"), list) else None
    if _ct_recs is not None and _ct_camp.get("total", 0) > 0:
        _ct_crm_l = int((locals().get("crm_row") or {}).get("leads", 0) or 0)
        _ct_tg_c = _ct_camp.get("target", 0)
        _ct_ms_c = _ct_camp.get("missed", 0)
        if _ct_tg_c >= 2 and _ct_crm_l == 0:
            _ct_recs.append({
                "severity": "warning", "tag": "Коллтрекинг", "rec_key": "ct_calls_no_crm",
                "title": f"Есть {_ct_tg_c} целевых звонков Mango при 0 лидах в CRM",
                "detail": "Проверьте передачу звонков по номеру 600-2472 из Mango Office в Битрикс24.",
            })
        elif _ct_ms_c >= 2:
            _ct_recs.append({
                "severity": "critical", "tag": "Коллтрекинг", "rec_key": "ct_missed_calls",
                "title": f"Пропущено {_ct_ms_c} звонков по кампании",
                "detail": "Рекламный бюджет привёл звонки, но менеджеры не взяли трубку.",
            })
    res["local_ai"] = build_local_ai_brief(res, ml_bundle, db=db)

    # Сохраняем сжатый zlib-снимок истории + полный кэш camp_audit_full для мгновенного открытия (<0.1 сек)
    try:
        save_compressed_snapshot(db, "camp_audit", str(cid), dt_str, {
            "cid": str(cid), "period": res["period"], "slices": res["slices"],
            "zero": zero_queries[:25], "winners": win_queries[:15], "bad_pl": bad_placements[:20],
            "savings": res["potential_monthly_savings"],
        })
        save_compressed_snapshot(db, "camp_audit_full", str(cid), db_date_key, res)
    except Exception as e:
        logger.debug(f"Snapshot save skip: {e}")

    _AUDIT_CACHE[cache_key] = {"ts": now, "data": res}
    return res


def prewarm_top_campaigns_audit(max_camps: int = 10):
    """Фоновый прогрев кэша camp_audit_full для топ активных кампаний по расходу (90 дн)."""
    from app.database import SessionLocal, DirectCampaign
    db = SessionLocal()
    try:
        dt_now = datetime.now()
        dt_s = dt_now.strftime("%Y-%m-%d")
        df_s = (dt_now - timedelta(days=89)).strftime("%Y-%m-%d")
        camps = db.query(DirectCampaign).filter(DirectCampaign.state == "ON").all()
        if not camps:
            return
        from app.database import Event
        spend_map = defaultdict(float)
        for st_r in db.query(DirectStat).filter(DirectStat.date >= df_s, DirectStat.date <= dt_s).all():
            spend_map[str(st_r.campaign_id)] += float(st_r.cost or 0)
        lead_cids, deal_cids, rev_cids = defaultdict(set), defaultdict(set), defaultdict(float)
        by_id = {str(c.campaign_id): str(c.campaign_id) for c in camps}
        by_name = {(c.name or "").strip().lower(): str(c.campaign_id) for c in camps if c.name}
        for ev in db.query(Event).all():
            ev_t = str(ev.time or "")[:10]
            if ev_t < df_s or ev_t > dt_s:
                continue
            uc = str(ev.utm_campaign or "").strip()
            mc = uc if uc in by_id else by_name.get(uc.lower())
            if not mc:
                m1 = re.search(r"(\d{7,12})", uc + " " + str(ev.utm_content or ""))
                if m1 and m1.group(1) in by_id:
                    mc = m1.group(1)
            if not mc:
                continue
            if ev.entity_type == "Лид":
                lead_cids[mc].add(ev.entity_id)
            elif ev.entity_type == "Сделка":
                deal_cids[mc].add(ev.entity_id)
                rev_cids[mc] += float(ev.amount or 0)
        top_camps = sorted(camps, key=lambda c: -spend_map.get(str(c.campaign_id), 0.0))[:max_camps]
        for c in top_camps:
            cid_s = str(c.campaign_id)
            crm_obj = {
                "name": c.name or f"Кампания #{cid_s}",
                "leads": len(lead_cids[cid_s]),
                "deals": len(deal_cids[cid_s]),
                "revenue": round(rev_cids[cid_s]),
            }
            try:
                analyze_campaign_deep(db, cid_s, df_s, dt_s, crm_obj, force=False, compare_mode="90")
            except Exception as ex:
                logger.debug(f"prewarm skip {cid_s}: {ex}")
            time.sleep(0.4)
    except Exception as e:
        logger.debug(f"prewarm_top_campaigns_audit err: {e}")
    finally:
        db.close()


from app.direct_sanitizer import (
    fix_b2b_medical_typos,
    sanitize_direct_keyword,
    hard_repair_direct_keyword,
    sanitize_direct_negative,
    sanitize_direct_ad_fields,
    sanitize_sitelink_fields,
    normalize_href_utm,
)


def _direct_post_raw(token: str, service: str, method: str, params: dict) -> dict:
    h = {"Authorization": f"Bearer {token}", "Accept-Language": "ru", "Content-Type": "application/json"}
    url = f"https://api.direct.yandex.com/json/v5/{service}"
    last_err = {"error": {"error_string": "Сервис временно недоступен"}}
    for attempt in range(4):
        try:
            with httpx.Client(timeout=30) as client:
                r = client.post(url, headers=h, json={"method": method, "params": params})
            if r.status_code in (429, 500, 502, 503, 504):
                last_err = {"error": {"error_string": f"HTTP {r.status_code}: {r.text[:160]}"}}
                if attempt < 3:
                    time.sleep(0.8 * (attempt + 1))
                    continue
                return last_err
            data = r.json()
            err = data.get("error") or {}
            ec = err.get("error_code")
            es = f"{err.get('error_string') or ''} {err.get('error_detail') or ''}".lower()
            if err and (ec in (53, 56, 500, 502, 503, 504, 506, 1000, 1001, 1002, 9000) or "временно недоступ" in es or "temporarily" in es):
                last_err = data
                if attempt < 3:
                    time.sleep(0.9 * (attempt + 1))
                    continue
            return data
        except Exception as e:
            last_err = {"error": {"error_string": f"Ошибка соединения с API Директа: {e}"}}
            if attempt < 3:
                time.sleep(0.8 * (attempt + 1))
                continue
    return last_err



def _sanitize_direct_payload(service: str, method: str, params: dict):
    import copy
    p = copy.deepcopy(params or {})
    auto_fixed = []

    if service == "keywords" and method == "add" and isinstance(p.get("Keywords"), list):
        new_kws = []
        seen_per_ag = set()
        for item in p["Keywords"]:
            if not isinstance(item, dict):
                continue
            orig_kw = str(item.get("Keyword") or "")
            clean_kw = sanitize_direct_keyword(orig_kw, fix_typos=True, preserve_operators=True) or hard_repair_direct_keyword(orig_kw)
            if not clean_kw:
                continue
            if clean_kw != orig_kw.strip():
                auto_fixed.append({"from": orig_kw.strip(), "to": clean_kw})
            dedup_key = (str(item.get("AdGroupId") or ""), clean_kw.lower())
            if dedup_key in seen_per_ag:
                continue
            seen_per_ag.add(dedup_key)
            it2 = dict(item)
            it2["Keyword"] = clean_kw
            new_kws.append(it2)
        p["Keywords"] = new_kws

    elif service == "campaigns" and method == "update" and isinstance(p.get("Campaigns"), list):
        for cobj in p["Campaigns"]:
            if isinstance(cobj, dict) and isinstance(cobj.get("NegativeKeywords"), dict):
                items = cobj["NegativeKeywords"].get("Items")
                if isinstance(items, list):
                    clean_items, seen_neg = [], set()
                    for nw in items:
                        orig_nw = str(nw or "")
                        cl_nw = sanitize_direct_negative(orig_nw, fix_typos=True)
                        if not cl_nw:
                            continue
                        if cl_nw != orig_nw.strip().lstrip("-"):
                            auto_fixed.append({"from": orig_nw.strip(), "to": cl_nw})
                        low_nw = cl_nw.lower()
                        if low_nw not in seen_neg:
                            seen_neg.add(low_nw)
                            clean_items.append(cl_nw)
                    cobj["NegativeKeywords"]["Items"] = clean_items

    elif service == "ads" and method in ("add", "update") and isinstance(p.get("Ads"), list):
        for ad in p["Ads"]:
            if not isinstance(ad, dict):
                continue
            ta = ad.get("TextAd")
            if isinstance(ta, dict):
                san = sanitize_direct_ad_fields(
                    title1=ta.get("Title") or "",
                    title2=ta.get("Title2") or "",
                    text=ta.get("Text") or "",
                    href=ta.get("Href") or "",
                    display_path=ta.get("DisplayUrlPath") or "",
                )
                if "Title" in ta and san["title1"]:
                    if san["title1"] != ta["Title"]:
                        auto_fixed.append({"from": ta["Title"], "to": san["title1"]})
                    ta["Title"] = san["title1"]
                if "Title2" in ta and san["title2"]:
                    if san["title2"] != ta["Title2"]:
                        auto_fixed.append({"from": ta["Title2"], "to": san["title2"]})
                    ta["Title2"] = san["title2"]
                if "Text" in ta and san["text"]:
                    if san["text"] != ta["Text"]:
                        auto_fixed.append({"from": ta["Text"], "to": san["text"]})
                    ta["Text"] = san["text"]
                if "Href" in ta and san["href"]:
                    ta["Href"] = san["href"]
                if "DisplayUrlPath" in ta:
                    if san["display_path"]:
                        ta["DisplayUrlPath"] = san["display_path"]
                    else:
                        ta.pop("DisplayUrlPath", None)
            tia = ad.get("TextImageAd")
            if isinstance(tia, dict) and tia.get("Href"):
                tia["Href"] = normalize_href_utm(tia["Href"])

    elif service == "sitelinks" and method == "add" and isinstance(p.get("SitelinksSets"), list):
        for sl_set in p["SitelinksSets"]:
            if isinstance(sl_set, dict) and isinstance(sl_set.get("Sitelinks"), list):
                for sl in sl_set["Sitelinks"]:
                    if not isinstance(sl, dict):
                        continue
                    san_sl = sanitize_sitelink_fields(
                        title=sl.get("Title") or "",
                        href=sl.get("Href") or "",
                        description=sl.get("Description") or "",
                    )
                    if san_sl["title"]:
                        sl["Title"] = san_sl["title"]
                    if san_sl["href"]:
                        sl["Href"] = san_sl["href"]
                    if "Description" in sl:
                        sl["Description"] = san_sl["description"]

    return p, auto_fixed


def _direct_post(token: str, service: str, method: str, params: dict) -> dict:
    clean_p, auto_fixed = _sanitize_direct_payload(service, method, params)
    if service == "keywords" and method == "add" and not clean_p.get("Keywords"):
        return {"error": {"error_string": "Нет ни одной валидной ключевой фразы после очистки"}}

    resp = _direct_post_raw(token, service, method, clean_p)

    if service == "keywords" and method == "add" and isinstance(clean_p.get("Keywords"), list):
        kw_list = clean_p["Keywords"]
        res_items = (resp.get("result") or {}).get("AddResults") if isinstance(resp, dict) else None
        failed_idxs = []
        if resp.get("error"):
            failed_idxs = list(range(len(kw_list)))
        elif isinstance(res_items, list):
            for idx, r_it in enumerate(res_items):
                if isinstance(r_it, dict) and r_it.get("Errors") and idx < len(kw_list):
                    failed_idxs.append(idx)

        if failed_idxs:
            retry_objs, retry_map = [], []
            for idx in failed_idxs:
                orig_item = kw_list[idx]
                repaired = hard_repair_direct_keyword(orig_item.get("Keyword") or "")
                if repaired and repaired != orig_item.get("Keyword"):
                    obj2 = dict(orig_item)
                    obj2["Keyword"] = repaired
                    retry_objs.append(obj2)
                    retry_map.append((idx, orig_item.get("Keyword"), repaired))
            if retry_objs:
                resp2 = _direct_post_raw(token, service, method, {"Keywords": retry_objs})
                res2 = (resp2.get("result") or {}).get("AddResults") or []
                if not resp2.get("error") and isinstance(res2, list) and len(res2) == len(retry_map):
                    if not isinstance(res_items, list):
                        res_items = [{"Errors": [resp.get("error")]} for _ in kw_list]
                        resp = {"result": {"AddResults": res_items}}
                    for j, (orig_idx, old_k, new_k) in enumerate(retry_map):
                        res_items[orig_idx] = res2[j]
                        if not res2[j].get("Errors"):
                            auto_fixed.append({"from": old_k, "to": f"{new_k} (повтор API)"})

    try:
        from app.ai_ops_bus import hook_direct_write_op
        hook_direct_write_op(service, method, clean_p, resp, auto_fixed)
    except Exception:
        pass
    if auto_fixed and isinstance(resp, dict):
        resp["_auto_fixed"] = auto_fixed
    return resp

def _ru_stem(tok: str) -> str:
    w = (tok or "").strip().lower()
    if len(w) <= 4:
        return w
    for suf in (
        "иями", "ями", "ами", "ого", "его", "ому", "ему", "ыми", "ими",
        "ая", "яя", "ое", "ее", "ые", "ие", "ый", "ий", "ой", "ей",
        "ую", "юю", "ых", "их", "ов", "ев", "ам", "ям", "ах", "ях",
        "ом", "ем", "ым", "им", "ия", "ья", "ие", "ье", "а", "я", "ы", "и", "у", "ю", "е", "о"
    ):
        if w.endswith(suf) and len(w) - len(suf) >= 4:
            return w[:-len(suf)]
    return w


def _match_query_against_negatives(query: str, neg_kws: list) -> list:
    q_toks = re.findall(r"[a-zа-яё0-9]+", (query or "").lower())
    if not q_toks or not neg_kws:
        return []
    q_exact = set(q_toks)
    q_stems = {_ru_stem(t) for t in q_toks}
    matched = []
    seen_m = set()
    for neg in neg_kws:
        n_clean = re.sub(r'[\-!"\[\]+]+', " ", str(neg or "")).strip().lower()
        n_toks = re.findall(r"[a-zа-яё0-9]+", n_clean)
        if not n_toks:
            continue
        ok = True
        for nt in n_toks:
            if nt in q_exact:
                continue
            ns = _ru_stem(nt)
            if len(nt) >= 5 and (ns in q_stems or any(qt.startswith(ns) for qt in q_toks if len(ns) >= 5)):
                continue
            ok = False
            break
        if ok:
            lbl = "-" + " ".join(n_toks)
            if lbl not in seen_m:
                seen_m.add(lbl)
                matched.append(lbl)
                if len(matched) >= 5:
                    break
    return matched


def _load_resolved_queries(db, cid: str) -> dict:
    try:
        row = db.query(CompressedSnapshot).filter(
            CompressedSnapshot.kind == "direct_resolved_queries",
            CompressedSnapshot.entity_id == str(cid),
            CompressedSnapshot.date_key == "latest",
        ).first()
        if not row or not row.data_zlib:
            return {}
        data = json.loads(zlib.decompress(row.data_zlib).decode("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_resolved_queries_items(db, cid: str, items: list) -> None:
    if not items:
        return
    try:
        store = _load_resolved_queries(db, str(cid))
        now = datetime.now()
        now_s = now.strftime("%d.%m.%Y %H:%M")
        today_s = now.strftime("%Y-%m-%d")
        for it in items:
            q = str(it.get("query") or "").strip()
            nq = _norm_kw_text(q)
            if not nq:
                continue
            store[nq] = {
                "query": q,
                "criterion": it.get("criterion") or "KEYWORD",
                "cost": round(float(it.get("cost") or 0)),
                "clicks": int(it.get("clicks") or 0),
                "resolved_type": it.get("resolved_type") or "negatives",
                "resolved_badge": it.get("resolved_badge") or "➖ Минус-слова",
                "resolved_reason": it.get("resolved_reason") or "",
                "direct_record": it.get("direct_record") or "",
                "applied_at": it.get("applied_at") or now_s,
                "applied_iso": it.get("applied_iso") or today_s,
            }
        if len(store) > 300:
            sorted_keys = sorted(store.keys(), key=lambda k: store[k].get("applied_iso", ""), reverse=True)[:300]
            store = {k: store[k] for k in sorted_keys}
        save_compressed_snapshot(db, "direct_resolved_queries", str(cid), "latest", store)
    except Exception:
        pass


def _remove_resolved_queries_items(db, cid: str, queries_to_remove: list = None, words_to_unblock: list = None, resolved_type: str = None) -> int:
    try:
        store = _load_resolved_queries(db, str(cid))
        if not store:
            return 0
        q_norms = {_norm_kw_text(q) for q in (queries_to_remove or []) if _norm_kw_text(q)}
        w_list = [str(w).strip() for w in (words_to_unblock or []) if str(w).strip()]
        removed = 0
        for k in list(store.keys()):
            item = store[k] or {}
            if resolved_type and item.get("resolved_type") == resolved_type:
                store.pop(k, None)
                removed += 1
                continue
            if k in q_norms:
                store.pop(k, None)
                removed += 1
                continue
            if w_list and item.get("resolved_type") == "negatives" and _match_query_against_negatives(item.get("query") or k, w_list):
                store.pop(k, None)
                removed += 1
        if removed:
            save_compressed_snapshot(db, "direct_resolved_queries", str(cid), "latest", store)
        return removed
    except Exception:
        return 0


def _remove_applied_rec(db, cid: str, rec_key: str) -> None:
    try:
        applied_map = _load_applied_recs(db, str(cid))
        if rec_key in applied_map:
            applied_map.pop(rec_key, None)
            save_compressed_snapshot(db, "direct_applied_recs", str(cid), "latest", applied_map)
    except Exception:
        pass


def _load_applied_recs(db, cid: str) -> dict:
    try:
        row = db.query(CompressedSnapshot).filter(
            CompressedSnapshot.kind == "direct_applied_recs",
            CompressedSnapshot.entity_id == str(cid),
            CompressedSnapshot.date_key == "latest",
        ).first()
        if not row or not row.data_zlib:
            return {}
        data = json.loads(zlib.decompress(row.data_zlib).decode("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def get_all_applied_counts(db) -> dict:
    out = {}
    try:
        rows = db.query(CompressedSnapshot).filter(
            CompressedSnapshot.kind == "direct_applied_recs",
            CompressedSnapshot.date_key == "latest",
        ).all()
        for r in rows:
            if not r.data_zlib:
                continue
            try:
                d = json.loads(zlib.decompress(r.data_zlib).decode("utf-8"))
                if isinstance(d, dict) and len(d) > 0:
                    out[str(r.entity_id)] = len(d)
            except Exception:
                pass
    except Exception:
        pass
    return out


def _ev_date_iso(t_str: str) -> str:
    s = (t_str or "").strip()
    if len(s) >= 10 and s[2] == "." and s[5] == ".":
        return f"{s[6:10]}-{s[3:5]}-{s[0:2]}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return ""


def _measure_campaign_window(db, cid: str, start_iso: str, end_iso: str, camp_name: str = "", direct_rows: list = None) -> dict:
    cost = clicks = impr = conv = 0.0
    active_dates = set()
    if direct_rows is not None:
        for r in direct_rows:
            d_iso = (r.get("Date") or "")[:10]
            if not d_iso or d_iso < start_iso or d_iso > end_iso:
                continue
            active_dates.add(d_iso)
            impr += _fnum(r.get("Impressions"))
            clicks += _fnum(r.get("Clicks"))
            cost += _fnum(r.get("Cost"))
            conv += _sum_conv(r)
    else:
        for s in db.query(DirectStat).filter(
            DirectStat.campaign_id == str(cid),
            DirectStat.date >= start_iso,
            DirectStat.date <= end_iso,
        ).all():
            active_dates.add(str(s.date))
            impr += float(s.impressions or 0)
            clicks += float(s.clicks or 0)
            cost += float(s.cost or 0)
            conv += float(s.conversions or 0)

    crm_leads = set()
    cname_low = (camp_name or "").strip().lower()
    cid_s = str(cid)
    try:
        for ev in db.query(Event).all():
            if not ev.lead_id:
                continue
            d_iso = _ev_date_iso(ev.time)
            if not d_iso or d_iso < start_iso or d_iso > end_iso:
                continue
            uc = (ev.utm_campaign or "").lower()
            uco = (ev.utm_content or "").lower()
            if cid_s in uc or cid_s in uco or (cname_low and uc == cname_low):
                crm_leads.add(str(ev.lead_id))
    except Exception:
        pass

    try:
        d1 = datetime.strptime(start_iso, "%Y-%m-%d")
        d2 = datetime.strptime(end_iso, "%Y-%m-%d")
        span_days = max((d2 - d1).days + 1, 1)
    except Exception:
        span_days = 1
    denom = max(len(active_dates), 1)
    return {
        "date_from": start_iso,
        "date_to": end_iso,
        "days": len(active_dates),
        "span_days": span_days,
        "cost": round(cost),
        "clicks": round(clicks),
        "impressions": round(impr),
        "conversions": round(conv),
        "crm_leads": len(crm_leads),
        "cost_per_day": round(cost / denom),
        "clicks_per_day": round(clicks / denom, 1),
        "conv_per_day": round(conv / denom, 2),
        "cpc": round(cost / clicks, 1) if clicks > 0 else 0.0,
        "ctr": round(clicks / impr * 100, 2) if impr > 0 else 0.0,
    }


def _save_applied_rec(db, cid: str, rec_key: str, action: str, tag: str, summary: str, camp_name: str = "", rec_title: str = "", undo_info: dict = None) -> dict:
    now = datetime.now()
    today_iso = now.strftime("%Y-%m-%d")
    yest_iso = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    d14_iso = (now - timedelta(days=14)).strftime("%Y-%m-%d")
    d30_iso = (now - timedelta(days=30)).strftime("%Y-%m-%d")
    base = _measure_campaign_window(db, str(cid), d14_iso, yest_iso, camp_name)
    if base["days"] < 3:
        base30 = _measure_campaign_window(db, str(cid), d30_iso, today_iso, camp_name)
        if base30["clicks"] > base["clicks"] or base30["cost"] > base["cost"]:
            base = base30

    applied_map = _load_applied_recs(db, str(cid))
    entry = {
        "rec_key": rec_key,
        "action": action,
        "tag": tag,
        "title": rec_title or summary,
        "summary": summary,
        "applied_at": now.strftime("%d.%m.%Y %H:%M"),
        "applied_iso": today_iso,
        "baseline": base,
        "undo_info": undo_info or {},
    }
    applied_map[rec_key] = entry
    try:
        save_compressed_snapshot(db, "direct_applied_recs", str(cid), "latest", applied_map)
    except Exception as e:
        logger.warning(f"save_applied_rec skip: {e}")
    return entry


def _build_before_after_view(db, cid: str, camp_name: str, entry: dict, live_after_rows: list = None) -> dict:
    now = datetime.now()
    today_iso = now.strftime("%Y-%m-%d")
    app_iso = (entry.get("applied_iso") or today_iso)[:10]
    try:
        days_since = max((now.date() - datetime.strptime(app_iso, "%Y-%m-%d").date()).days, 0)
    except Exception:
        days_since = 0

    base = entry.get("baseline") or {}
    after = _measure_campaign_window(
        db, str(cid), app_iso, today_iso, camp_name,
        direct_rows=(live_after_rows if live_after_rows else None),
    )

    def _pct_delta(new_v, old_v):
        if not old_v or old_v <= 0:
            return None
        return round((new_v - old_v) / old_v * 100, 1)

    deltas = {
        "cost_per_day_pct": _pct_delta(after["cost_per_day"], base.get("cost_per_day", 0)) if after["days"] > 0 else None,
        "cpc_pct": _pct_delta(after["cpc"], base.get("cpc", 0)) if after["clicks"] > 0 else None,
        "ctr_pct": _pct_delta(after["ctr"], base.get("ctr", 0)) if after["impressions"] > 0 else None,
        "conv_per_day_pct": _pct_delta(after["conv_per_day"], base.get("conv_per_day", 0)) if after["days"] > 0 else None,
    }

    if days_since == 0:
        state = "running_today"
        state_label = "🚀 Принято и запущено в работу (сегодня)"
        note = (
            f"Точка отсчёта ДО зафиксирована ({base.get('days', 0)} дн: {base.get('cost_per_day', 0):,} ₽/д, "
            f"CPC {base.get('cpc', 0)} ₽). Сравнение ПОСЛЕ начнёт собираться с завтрашнего дня."
        ).replace(",", " ")
    elif after["clicks"] < 10 or days_since < 3:
        state = "accumulating"
        state_label = f"⏳ В работе {days_since} дн. (набираем статистику)"
        note = f"После внедрения зафиксировано {after['clicks']} кл. и {after['cost']:,} ₽ расхода. Надёжная оценка эффекта — через 3–7 дней.".replace(",", " ")
    else:
        cpc_d = deltas.get("cpc_pct") or 0
        cost_d = deltas.get("cost_per_day_pct") or 0
        ctr_d = deltas.get("ctr_pct") or 0
        if cpc_d <= -5 or cost_d <= -10 or ctr_d >= 8:
            state = "improved"
            state_label = f"📈 Есть положительный эффект ({days_since} дн.)"
            note = "Метрики после внедрения улучшились относительно периода ДО."
        elif cpc_d >= 15 and (deltas.get("conv_per_day_pct") or 0) <= 0:
            state = "watch"
            state_label = f"⚠️ Требует внимания ({days_since} дн.)"
            note = "CPC вырос без прироста конверсий — проверьте ставки и поисковые запросы."
        else:
            state = "neutral"
            state_label = f"📊 Стабильно в работе ({days_since} дн.)"
            note = "Кампания работает в пределах базового диапазона; продолжаем накопление конверсий."

    return {
        "rec_key": entry.get("rec_key") or "",
        "applied_at": entry.get("applied_at") or "",
        "applied_iso": app_iso,
        "days_since": days_since,
        "summary": entry.get("summary") or "",
        "state": state,
        "state_label": state_label,
        "note": note,
        "baseline": base,
        "after": after,
        "deltas": deltas,
    }


def _apply_direct_optimization_core(db, cid: str, action: str, payload: dict = None) -> dict:
    """Безопасно применяет точечные оптимизации в Яндекс.Директ API v5 (без изменения бюджетов и целевых CPA)."""
    payload = payload or {}
    token = _direct_token()
    if not token:
        return {"ok": False, "error": "Не задан токен YANDEX_DIRECT_TOKEN"}
    cid_int = int(cid)

    rc = _direct_post(token, "campaigns", "get", {
        "SelectionCriteria": {"Ids": [cid_int]},
        "FieldNames": ["Id", "Name", "Type", "NegativeKeywords", "ExcludedSites"],
        "TextCampaignFieldNames": ["Settings"],
        "UnifiedCampaignFieldNames": ["Settings"],
    })
    if rc.get("error"):
        return {"ok": False, "error": (rc["error"].get("error_detail") or rc["error"].get("error_string") or "Ошибка чтения кампании")}
    camps = (rc.get("result") or {}).get("Campaigns") or []
    if not camps:
        return {"ok": False, "error": f"Кампания #{cid} не найдена в Директе"}
    camp = camps[0]
    ctype = camp.get("Type") or ""
    cname = camp.get("Name") or f"Кампания #{cid}"

    rec_key = str(payload.get("rec_key") or "").strip()
    if not rec_key:
        rec_key = {
            "add_negatives": "add_negatives",
            "exclude_sites": "clean_rsy",
            "cut_autotarget": "cut_autotarget",
            "enable_metrica_tag": "fix_utm",
            "fix_ads_utm": "fix_utm",
            "set_bid_ceiling": "set_bid_ceiling",
            "switch_strategy_cpa": "strategy_status",
            "create_ad_variant": "boost_ad_ctr",
            "scale_winners": "scale_winners",
            "update_campaign_budget": "budget_limit_alert",
            "set_device_modifiers": ("cut_mobile" if payload.get("mobile_pct") is not None else "cut_tv_tablet"),
        }.get(action, action)
    rec_title = str(payload.get("rec_title") or "").strip()

    def _invalidate_audit_cache_only():
        for k in list(_AUDIT_CACHE.keys()):
            if k.startswith(f"{cid}:"):
                _AUDIT_CACHE.pop(k, None)
        try:
            db.query(CompressedSnapshot).filter(
                CompressedSnapshot.kind == "camp_audit_full",
                CompressedSnapshot.entity_id == str(cid),
            ).delete(synchronize_session=False)
            db.commit()
        except Exception:
            db.rollback()

    def _clear_cache_and_log(tag_name: str, summary_msg: str, undo_info: dict = None):
        _invalidate_audit_cache_only()
        clean_tag = str(tag_name or action or "Оптимизация").replace(" None", "").strip()
        if not clean_tag or clean_tag.lower() == "none":
            clean_tag = "Оптимизация"
        clean_sum = summary_msg if isinstance(summary_msg, str) else __import__("json").dumps(summary_msg, ensure_ascii=False)
        try:
            db.add(AiFeedback(campaign_id=str(cid), rec_tag=clean_tag, rec_key=f"applied:{rec_key}", vote=1))
            db.commit()
        except Exception:
            db.rollback()
        return _save_applied_rec(db, str(cid), rec_key, action, clean_tag, clean_sum, cname, rec_title, undo_info=undo_info)

    # 1. Добавление минус-слов
    if action == "add_negatives":
        raw_kws = payload.get("keywords") or []
        if isinstance(raw_kws, str):
            raw_kws = [x.strip() for x in re.split(r"[\s,;]+", raw_kws) if x.strip()]
        clean_new, auto_fixed_neg = [], []
        for w in raw_kws:
            orig_w = str(w or "").strip()
            cw = sanitize_direct_negative(orig_w, fix_typos=True)
            if cw and 2 <= len(cw) <= 64:
                clean_new.append(cw)
                if cw != orig_w.lstrip("-").strip().lower():
                    auto_fixed_neg.append({"from": orig_w, "to": cw})
        existing = list((camp.get("NegativeKeywords") or {}).get("Items") or [])
        ex_low = {x.lower() for x in existing}
        cur_chars = sum(len(x) + 1 for x in existing)
        added = []
        for w in clean_new:
            if w.lower() not in ex_low and (cur_chars + len(w) + 1) <= 19800 and len(existing) < 1000:
                existing.append(w)
                ex_low.add(w.lower())
                cur_chars += len(w) + 1
                added.append(w)
        _src_queries = payload.get("source_queries") or []
        def _record_neg_resolved(used_words, note_msg):
            items = []
            words_lbl = ", ".join("-" + w for w in (used_words or clean_new)[:5])
            for sq in _src_queries:
                if isinstance(sq, str):
                    sq = {"query": sq}
                qtxt = str((sq or {}).get("query") or "").strip()
                if not qtxt:
                    continue
                matched_here = _match_query_against_negatives(qtxt, used_words or clean_new)
                w_show = ", ".join(matched_here) if matched_here else words_lbl
                items.append({
                    "query": qtxt,
                    "criterion": (sq or {}).get("criterion") or "KEYWORD",
                    "cost": (sq or {}).get("cost") or 0,
                    "clicks": (sq or {}).get("clicks") or 0,
                    "resolved_type": "negatives",
                    "resolved_badge": "➖ Минус-слова",
                    "resolved_reason": f"Исключён минус-словами: {w_show}",
                    "direct_record": f"{note_msg} • Слова в Директе: {w_show}",
                })
            if not items:
                for nw in (used_words or clean_new)[:15]:
                    items.append({
                        "query": f"Минус-слово: -{nw}",
                        "criterion": "NEGATIVE",
                        "cost": 0,
                        "clicks": 0,
                        "resolved_type": "negatives",
                        "resolved_badge": "➖ Минус-слова",
                        "resolved_reason": f"Добавлено минус-слово -{nw} на всю кампанию",
                        "direct_record": note_msg,
                    })
            _save_resolved_queries_items(db, str(cid), items)

        if not added:
            msg = "Все выбранные минус-слова уже активны в кампании."
            _record_neg_resolved(clean_new, f"{msg} (всего в кампании: {len(existing)})")
            app_rec = _clear_cache_and_log("Минус-слова", msg)
            return {"ok": True, "message": msg, "applied": app_rec}
        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, "NegativeKeywords": {"Items": existing}}]
        })
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_item = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_item.get("Errors"):
            return {"ok": False, "error": res_item["Errors"][0].get("Details") or res_item["Errors"][0].get("Message")}
        # Самопроверка в Директе: перечитываем кампанию и сверяем минус-слова
        neg_verified = True
        try:
            rc_v = _direct_post(token, "campaigns", "get", {
                "SelectionCriteria": {"Ids": [cid_int]},
                "FieldNames": ["Id", "NegativeKeywords"],
            })
            c_v = ((rc_v.get("result") or {}).get("Campaigns") or [{}])[0]
            live_n = {x.lstrip('-!"[] ').lower() for x in (((c_v.get("NegativeKeywords") or {}).get("Items")) or [])}
            def _neg_in_live(w_raw: str) -> bool:
                w_cl = re.sub(r'^[\-!"\[\]\s]+|[\-!"\[\]\s]+$', '', str(w_raw).lower())
                if not w_cl or len(w_cl) <= 2 or w_cl in live_n:
                    return True
                if " " not in w_cl and len(w_cl) >= 4:
                    p_len = max(4, len(w_cl) - 3) if len(w_cl) >= 7 else max(4, len(w_cl) - 2)
                    pref = w_cl[:p_len]
                    for lv in live_n:
                        if " " not in lv and (lv.startswith(pref) or (len(lv) >= 4 and w_cl.startswith(lv[:max(4, len(lv)-2)]))):
                            return True
                return False
            missing_n = [w for w in added if not _neg_in_live(w)]
            if missing_n:
                neg_verified = False
                return {"ok": False, "verified": False, "error": f"Самопроверка Директа: не сохранились минус-слова {missing_n[:5]}"}
        except Exception:
            neg_verified = False
        words_preview = ", ".join("-" + w for w in added[:6])
        msg = f"Добавлено {len(added)} минус-слов ({words_preview}; всего в кампании: {len(existing)})." + (" ✓ Проверено в Директе" if neg_verified else "")
        _record_neg_resolved(added, msg)
        app_rec = _clear_cache_and_log("Минус-слова", msg, undo_info={"action": "remove_negatives", "keywords": added})
        try:
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:neg:{_norm_kw_text(nw)}", "kind": "query_waste", "text": nw, "label": 0, "weight": 1.35, "reason": "Добавлено пользователем в минус-слова"}
                for nw in added[:25]
            ], auto_retrain=False)
        except Exception:
            pass
        all_af_neg = auto_fixed_neg + list((upd if "upd" in locals() and isinstance(upd, dict) else {}).get("_auto_fixed") or [])
        return {"auto_fixed": all_af_neg, "ok": True, "verified": neg_verified, "message": msg, "applied": app_rec}

    # 2. Запрет площадок РСЯ
    if action == "exclude_sites":
        raw_sites = payload.get("sites") or []
        if isinstance(raw_sites, str):
            raw_sites = [x.strip() for x in re.split(r"[\s,;]+", raw_sites) if x.strip()]
        existing = list((camp.get("ExcludedSites") or {}).get("Items") or [])
        ex_low = {re.sub(r"^www\.", "", x.strip().lower()) for x in existing}
        added = []
        base_len = len(existing)
        for s in raw_sites:
            s = re.sub(r"^https?://", "", str(s).strip().lower()).split("/")[0].split(":")[0].strip(".")
            s_canon = re.sub(r"^www\.", "", s)
            if not s or len(s) > 250 or not re.match(r"^[a-z0-9][a-z0-9._-]*\.[a-z0-9]{2,63}$", s):
                continue
            if ".." in s or s == "yandex.ru" or s.endswith(".yandex.ru") or s == "ya.ru" or s.endswith(".ya.ru"):
                continue
            if s_canon not in ex_low and len(existing) < 1000:
                existing.append(s)
                ex_low.add(s_canon)
                added.append(s)
        if not added:
            msg = "Все выбранные площадки уже в списке исключённых в Директе (или не подлежат исключению)."
            app_rec = _clear_cache_and_log("РСЯ и площадки", msg)
            return {"ok": True, "message": msg, "applied": app_rec}
        upd = None
        for _try in range(4):
            upd = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, "ExcludedSites": {"Items": existing}}]
            })
            if upd.get("error"):
                return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
            res_item = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
            if not res_item.get("Errors"):
                break
            err_det = res_item["Errors"][0].get("Details") or res_item["Errors"][0].get("Message") or ""
            m_idx = re.search(r"ExcludedSites\[(\d+)\]", err_det)
            if m_idx and int(m_idx.group(1)) >= base_len and int(m_idx.group(1)) < len(existing):
                bad_s = existing.pop(int(m_idx.group(1)))
                if bad_s in added:
                    added.remove(bad_s)
                if not added:
                    return {"ok": True, "message": "Подходящие для исключения площадки уже добавлены."}
                continue
            return {"ok": False, "error": err_det}
        msg = f"Запрещено {len(added)} площадок РСЯ (всего исключено: {len(existing)})."
        app_rec = _clear_cache_and_log("РСЯ и площадки", msg, undo_info={"action": "unexclude_sites", "sites": added})
        return {"ok": True, "message": msg, "applied": app_rec}

    # 3. Ограничение автотаргетинга (только EXACT + низкая ставка)
    if action == "cut_autotarget":
        rk = _direct_post(token, "keywords", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "States": ["ON"]},
            "FieldNames": ["Id", "Keyword", "AdGroupId", "Bid", "AutotargetingCategories"],
            "Page": {"Limit": 1000},
        })
        kws = (rk.get("result") or {}).get("Keywords") or []
        at_kws = [k for k in kws if "autotargeting" in (k.get("Keyword") or "").lower()]
        if not at_kws:
            return {"ok": False, "error": "Активных фраз автотаргетинга в кампании не найдено."}
        upd_items, bid_items = [], []
        prev_cats_set = set()
        prev_bid_max = 0.0
        target_bid_rub = max(0.3, min(float(payload.get("bid_rub", 1.0) or 1.0), 10.0))
        target_bid_micro = int(round(target_bid_rub * 1_000_000))
        for k in at_kws:
            prev_bid_max = max(prev_bid_max, float(k.get("Bid") or 0) / 1_000_000.0)
            raw_ac = k.get("AutotargetingCategories")
            ac_items = raw_ac if isinstance(raw_ac, list) else ((raw_ac or {}).get("Items") or [])
            for it in ac_items:
                if isinstance(it, dict) and it.get("Category") and it.get("Value") == "YES":
                    prev_cats_set.add(it.get("Category"))
            cur_cats = [it.get("Category") for it in ac_items if isinstance(it, dict) and it.get("Category")]
            if not cur_cats:
                cur_cats = ["EXACT", "ALTERNATIVE", "COMPETITOR", "BROADER", "ACCESSORY"]
            new_items = [{"Category": cat, "Value": ("YES" if cat == "EXACT" else "NO")} for cat in cur_cats]
            upd_items.append({"Id": k["Id"], "AutotargetingCategories": new_items})
            bid_items.append({"KeywordId": k["Id"], "SearchBid": target_bid_micro})

        uk = _direct_post(token, "keywords", "update", {"Keywords": upd_items})
        upd_res = (uk.get("result") or {}).get("UpdateResults") or []
        errs = [(r["Errors"][0].get("Details") or r["Errors"][0].get("Message")) for r in upd_res if r.get("Errors")]
        if uk.get("error"):
            return {"ok": False, "error": uk["error"].get("error_detail") or uk["error"].get("error_string")}
        if errs and len(errs) >= len(upd_items):
            return {"ok": False, "error": errs[0]}
        ub = _direct_post(token, "keywordbids", "set", {"KeywordBids": bid_items})
        bid_note = f"Ставка снижена до {target_bid_rub:.1f} ₽"
        if ub.get("error") or any(r.get("Errors") for r in ((ub.get("result") or {}).get("SetResults") or [])):
            bid_note = "Категории обновлены (ставку управляет автостратегия)"
        msg = f"Автотаргетинг ({len(upd_items)} фраз): оставлена только категория EXACT. {bid_note}."
        if errs:
            msg += f" Предупреждение: {errs[0]}"
        _at_src_q = payload.get("source_queries") or []
        if _at_src_q:
            _save_resolved_queries_items(db, str(cid), [
                {
                    "query": (sq.get("query") if isinstance(sq, dict) else str(sq)),
                    "criterion": "AUTOTARGETING",
                    "cost": (sq.get("cost") if isinstance(sq, dict) else 0),
                    "clicks": (sq.get("clicks") if isinstance(sq, dict) else 0),
                    "resolved_type": "autotarget",
                    "resolved_badge": "🤖 Автотаргетинг",
                    "resolved_reason": "Широкий автотаргетинг отключён (оставлена только категория EXACT)",
                    "direct_record": msg,
                }
                for sq in _at_src_q if sq
            ])
        app_rec = _clear_cache_and_log("Автотаргетинг", msg, undo_info={"action": "restore_autotarget", "categories": sorted(prev_cats_set) or ["EXACT", "ALTERNATIVE", "BROADER", "ACCESSORY"], "bid_rub": round(prev_bid_max, 1) if prev_bid_max > 0 else 15.0})
        return {"ok": True, "message": msg, "applied": app_rec}

    # 4. Корректировки ставок по устройствам (исправлено: обязательный Levels: ["CAMPAIGN"])
    if action == "set_device_modifiers":
        targets = []
        if payload.get("mobile_pct") is not None:
            targets.append(("MOBILE_ADJUSTMENT", "MobileAdjustment", max(0, min(1300, 100 + int(payload["mobile_pct"])))))
        if payload.get("tablet_pct") is not None:
            targets.append(("TABLET_ADJUSTMENT", "TabletAdjustment", max(0, min(1300, 100 + int(payload["tablet_pct"])))))
        if payload.get("tv_pct") is not None:
            targets.append(("SMART_TV_ADJUSTMENT", "SmartTvAdjustment", max(0, min(1300, 100 + int(payload["tv_pct"])))))
        if not targets:
            return {"ok": False, "error": "Не указаны корректировки устройств."}

        def _fetch_camp_bms():
            rb = _direct_post(token, "bidmodifiers", "get", {
                "SelectionCriteria": {"CampaignIds": [cid_int], "Levels": ["CAMPAIGN"]},
                "FieldNames": ["Id", "Type", "Level"],
            })
            bms = (rb.get("result") or {}).get("BidModifiers") or []
            return {b.get("Type"): b["Id"] for b in bms if b.get("Id")}

        by_type = _fetch_camp_bms()
        applied_notes, err_notes = [], []
        for bm_type, field_key, mod_val in targets:
            candidates = [mod_val]
            if mod_val < 10:
                candidates.extend([10, 50])
            elif mod_val < 50:
                candidates.append(50)

            done_val, last_err = None, ""
            for val_try in candidates:
                if bm_type in by_type:
                    res = _direct_post(token, "bidmodifiers", "set", {"BidModifiers": [{"Id": by_type[bm_type], "BidModifier": val_try}]})
                    r_errs = [r["Errors"][0] for r in ((res.get("result") or {}).get("SetResults") or []) if r.get("Errors")]
                else:
                    res = _direct_post(token, "bidmodifiers", "add", {"BidModifiers": [{"CampaignId": cid_int, field_key: {"BidModifier": val_try}}]})
                    r_errs = [r["Errors"][0] for r in ((res.get("result") or {}).get("AddResults") or []) if r.get("Errors")]
                    if r_errs and "существует" in (r_errs[0].get("Details") or r_errs[0].get("Message") or "").lower():
                        by_type = _fetch_camp_bms()
                        if bm_type in by_type:
                            res = _direct_post(token, "bidmodifiers", "set", {"BidModifiers": [{"Id": by_type[bm_type], "BidModifier": val_try}]})
                            r_errs = [r["Errors"][0] for r in ((res.get("result") or {}).get("SetResults") or []) if r.get("Errors")]

                if not res.get("error") and not r_errs:
                    done_val = val_try
                    break
                last_err = (res.get("error") or {}).get("error_detail") or (r_errs[0].get("Details") if r_errs else "") or (r_errs[0].get("Message") if r_errs else "ошибка")

            if done_val is not None:
                lbl = {"MobileAdjustment": "Смартфоны", "TabletAdjustment": "Планшеты", "SmartTvAdjustment": "Smart TV"}.get(field_key, field_key)
                cap_note = " (макс. для текстовой кампании; -100% доступно только в ЕПК)" if (field_key == "MobileAdjustment" and done_val > mod_val) else ""
                applied_notes.append(f"{lbl}: {done_val - 100:+d}%{cap_note}")
            else:
                err_notes.append(f"{bm_type}: {last_err}")

        if not applied_notes and err_notes:
            return {"ok": False, "error": "; ".join(err_notes)}
        msg = "Применены корректировки ставок — " + ", ".join(applied_notes)
        if err_notes:
            msg += " (не удалось: " + "; ".join(err_notes) + ")"
        app_rec = _clear_cache_and_log("Устройства", msg)
        return {"ok": True, "message": msg, "applied": app_rec}

    # 5. Включение разметки Метрики ADD_METRICA_TAG
    if action == "enable_metrica_tag":
        camp_sub_key = "UnifiedCampaign" if ctype == "UNIFIED_CAMPAIGN" else "TextCampaign"
        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, camp_sub_key: {"Settings": [{"Option": "ADD_METRICA_TAG", "Value": "YES"}]}}]
        })
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_item = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_item.get("Errors"):
            return {"ok": False, "error": res_item["Errors"][0].get("Details") or res_item["Errors"][0].get("Message")}
        msg = "Разметка Яндекс.Метрики (ADD_METRICA_TAG: YES) включена в кампании."
        app_rec = _clear_cache_and_log("Аналитика / UTM", msg)
        return {"ok": True, "message": msg, "applied": app_rec}

    # 5б. Автоисправление UTM-меток в TextAd объявлениях кампании
    if action == "fix_ads_utm":
        ra = _direct_post(token, "ads", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "States": ["ON", "SUSPENDED"]},
            "FieldNames": ["Id", "State", "Type"],
            "TextAdFieldNames": ["Href"],
            "Page": {"Limit": 100},
        })
        ads_list = (ra.get("result") or {}).get("Ads") or []
        utm_q = f"utm_source=yandex&utm_medium=cpc&utm_campaign={cid_int}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"
        upd_ads = []
        for a in ads_list:
            ta = a.get("TextAd") or {}
            href = (ta.get("Href") or "").strip()
            if not href:
                continue
            bad_h = ("utm_campaign=" not in href) or ("%7B" in href) or ("%7D" in href)
            m_uc = re.search(r"utm_campaign=([^&]+)", href)
            if m_uc and m_uc.group(1) == "Сервис" and "сервис" not in cname.lower():
                bad_h = True
            if not bad_h:
                continue
            base_url = href.split("?")[0]
            new_href = f"{base_url}?{utm_q}"
            upd_ads.append({"Id": int(a["Id"]), "TextAd": {"Href": new_href}})
        if not upd_ads:
            msg = "Во всех текстовых объявлениях кампании UTM-метки уже корректны."
            app_rec = _clear_cache_and_log("Аналитика / UTM", msg)
            return {"ok": True, "message": msg, "applied": app_rec}
        ua = _direct_post(token, "ads", "update", {"Ads": upd_ads[:100]})
        if ua.get("error"):
            return {"ok": False, "error": ua["error"].get("error_detail") or ua["error"].get("error_string")}
        u_res = (ua.get("result") or {}).get("UpdateResults") or []
        ok_ids = [r.get("Id") for r in u_res if not r.get("Errors")]
        errs = [r["Errors"][0].get("Details") or r["Errors"][0].get("Message") for r in u_res if r.get("Errors")]
        if not ok_ids and errs:
            return {"ok": False, "error": errs[0]}
        msg = f"UTM-метки автоматически прописаны/исправлены в {len(ok_ids)} объявлениях кампании #{cid_int}."
        app_rec = _clear_cache_and_log("Аналитика / UTM", msg)
        return {"ok": True, "message": msg, "applied": app_rec}

    # 6. Добавление (или возобновление) целевых ключевых фраз в Директ
    if action == "add_keywords":
        raw_kws = payload.get("keywords") or []
        if isinstance(raw_kws, str):
            raw_kws = [x.strip() for x in re.split(r"[\n,;]+", raw_kws) if x.strip()]
        cleaned = []
        seen_c = set()
        auto_fixed_kw = []
        for w in raw_kws:
            orig_w = str(w or "").strip()
            cw = _clean_direct_keyword(orig_w)
            if cw and orig_w and cw != re.sub(r"\s+", " ", orig_w).strip().lower():
                auto_fixed_kw.append({"from": orig_w, "to": cw})
            nw = _norm_kw_text(cw)
            if nw and len(nw) >= 3 and nw not in seen_c:
                seen_c.add(nw)
                cleaned.append((cw, nw))
        if not cleaned:
            return {"ok": False, "error": "Не выбрано ни одной корректной фразы для добавления."}

        existing_kws = _fetch_all_keywords_direct(token, cid_int, states=("ON", "SUSPENDED"))
        on_map = {_norm_kw_text(k.get("Keyword") or ""): k for k in existing_kws if (k.get("State") or "ON") == "ON"}
        susp_map = {_norm_kw_text(k.get("Keyword") or ""): k for k in existing_kws if k.get("State") == "SUSPENDED"}

        target_ag = payload.get("adgroup_id")
        if not target_ag or not str(target_ag).isdigit():
            ags = _fetch_adgroups_direct(token, cid_int)
            if not ags:
                return {"ok": False, "error": "В кампании не найдено ни одной группы объявлений для добавления фраз."}
            # Выбираем группу, где уже есть ключи или первую доступную
            ag_cnts = defaultdict(int)
            for k in existing_kws:
                ag_cnts[str(k.get("AdGroupId") or "")] += 1
            ags_sorted = sorted(ags, key=lambda g: -ag_cnts.get(str(g.get("Id")), 0))
            target_ag = ags_sorted[0]["Id"]
        target_ag_int = int(target_ag)

        resume_ids, resume_names, to_create = [], [], []
        already_cnt = 0
        for cw, nw in cleaned:
            if nw in on_map:
                already_cnt += 1
            elif nw in susp_map:
                resume_ids.append(int(susp_map[nw]["Id"]))
                resume_names.append(cw)
            else:
                to_create.append(cw)

        resumed_cnt, added_cnt, errs = 0, 0, []
        ka = {}
        if resume_ids:
            rr = _direct_post(token, "keywords", "resume", {"SelectionCriteria": {"Ids": resume_ids[:1000]}})
            if rr.get("error"):
                errs.append(rr["error"].get("error_detail") or rr["error"].get("error_string"))
            else:
                for r_it in ((rr.get("result") or {}).get("ResumeResults") or []):
                    if r_it.get("Errors"):
                        errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
                    else:
                        resumed_cnt += 1

        if to_create:
            bid_rub = payload.get("bid_rub")
            kw_objs = []
            for cw in to_create[:100]:
                obj = {"Keyword": cw, "AdGroupId": target_ag_int}
                if bid_rub and float(bid_rub) >= 0.3:
                    obj["Bid"] = int(round(float(bid_rub) * 1_000_000))
                kw_objs.append(obj)
            ka = _direct_post(token, "keywords", "add", {"Keywords": kw_objs})
            add_res = (ka.get("result") or {}).get("AddResults") or []
            # Если автостратегия отклонила поле Bid, повторяем без Bid
            if (ka.get("error") or (add_res and all(r.get("Errors") for r in add_res))) and any("Bid" in o for o in kw_objs):
                kw_objs_nobid = [{"Keyword": o["Keyword"], "AdGroupId": o["AdGroupId"]} for o in kw_objs]
                ka = _direct_post(token, "keywords", "add", {"Keywords": kw_objs_nobid})
                add_res = (ka.get("result") or {}).get("AddResults") or []

            if ka.get("error"):
                errs.append(ka["error"].get("error_detail") or ka["error"].get("error_string"))
            else:
                for r_it in add_res:
                    if r_it.get("Errors"):
                        errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
                    else:
                        added_cnt += 1

        if added_cnt == 0 and resumed_cnt == 0:
            if already_cnt > 0 and not errs:
                msg = f"Все выбранные фразы ({already_cnt}) уже активны в кампании."
                app_rec = _clear_cache_and_log("Семантика / Рост", msg)
                return {"ok": True, "message": msg, "applied": app_rec}
            return {"ok": False, "error": (errs[0] if errs else "Не удалось добавить фразы в Директ.")}

        add_kw_verified = True
        try:
            _live_on_after = _fetch_all_keywords_direct(token, cid_int, states=("ON",))
            _live_on_norms = {_norm_kw_text(k.get("Keyword") or "") for k in _live_on_after}
            _chk_norms = [_norm_kw_text(cw) for cw in (to_create + resume_names)]
            _miss_add = [n for n in _chk_norms if n and n not in _live_on_norms]
            if _miss_add:
                add_kw_verified = False
                return {"ok": False, "verified": False, "error": f"Самопроверка Директа: не появились в ON фразы {_miss_add[:5]}"}
        except Exception:
            add_kw_verified = False
        msg = f"В группу #{target_ag_int} добавлено {added_cnt} новых фраз" + (f", возобновлено {resumed_cnt}" if resumed_cnt else "") + (f" (уже активны: {already_cnt})" if already_cnt else "") + "." + (" ✓ Проверено в Директе" if add_kw_verified else "")
        if errs:
            msg += f" Замечание: {errs[0]}"
        app_rec = _clear_cache_and_log("Семантика / Рост", msg)
        try:
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:addkw:{_norm_kw_text(cw)}", "kind": "query_win", "text": cw, "label": 1, "weight": 1.35, "reason": "Одобрено и добавлено в Директ"}
                for cw in (to_create[:25] + resume_names[:25])
            ], auto_retrain=False)
        except Exception:
            pass
        all_af_kw = auto_fixed_kw + list((ka if isinstance(ka, dict) else {}).get("_auto_fixed") or [])
        return {"auto_fixed": all_af_kw, "ok": True, "verified": add_kw_verified, "message": msg, "applied": app_rec}

    # 7. Остановка (suspend) неэффективных ключевых фраз в Директе
    if action == "suspend_keywords":
        raw_ids = payload.get("keyword_ids") or []
        kw_ids = [int(x) for x in raw_ids if str(x).isdigit()]
        if not kw_ids:
            return {"ok": False, "error": "Не выбрано ни одной ключевой фразы для остановки."}
        ks = _direct_post(token, "keywords", "suspend", {"SelectionCriteria": {"Ids": kw_ids[:1000]}})
        if ks.get("error"):
            return {"ok": False, "error": ks["error"].get("error_detail") or ks["error"].get("error_string")}
        susp_res = (ks.get("result") or {}).get("SuspendResults") or []
        ok_cnt, errs = 0, []
        for r_it in susp_res:
            if r_it.get("Errors"):
                errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
            else:
                ok_cnt += 1
        if ok_cnt == 0 and errs:
            return {"ok": False, "error": errs[0]}
        kw_verified = True
        try:
            rk_v = _direct_post(token, "keywords", "get", {
                "SelectionCriteria": {"Ids": kw_ids[:1000]},
                "FieldNames": ["Id", "State"],
            })
            still_on = [int(k["Id"]) for k in ((rk_v.get("result") or {}).get("Keywords") or []) if (k.get("State") or "").upper() == "ON"]
            if still_on:
                kw_verified = False
                return {"ok": False, "verified": False, "error": f"Самопроверка Директа: {len(still_on)} фраз остались в ON"}
        except Exception:
            kw_verified = False
        kw_labels = [str(x) for x in (payload.get("keywords") or []) if str(x).strip()]
        msg = f"Остановлено ключевых фраз в Директе: {ok_cnt}." + (f" ({', '.join(kw_labels[:5])})" if kw_labels else "") + (" ✓ Проверено в Директе" if kw_verified else "")
        app_rec = _clear_cache_and_log("Ключи / Чистка", msg, undo_info={"action": "resume_keywords", "keyword_ids": kw_ids, "keywords": kw_labels})
        try:
            _clean_susp = []
            for kw_l in kw_labels[:25]:
                _base_k = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", str(kw_l or ""), flags=re.I).strip()
                if _base_k and "autotargeting" not in _base_k.lower() and "автотаргетинг" not in _base_k.lower():
                    _clean_susp.append({"key": f"{cid}:suspkw:{_norm_kw_text(_base_k)}", "kind": "query_waste", "text": _base_k, "label": 0, "weight": 0.9, "reason": "Остановлен пользователем как сливной"})
            if _clean_susp:
                record_ai_learning_outcomes(db, str(cid), cname, _clean_susp, auto_retrain=False)
        except Exception:
            pass
        return {"ok": True, "verified": kw_verified, "message": msg, "applied": app_rec}

    # 7b. Полное удаление (delete) ключевых фраз из Яндекс.Директа + самопроверка
    if action == "delete_keywords":
        raw_ids = payload.get("keyword_ids") or []
        kw_ids = [int(x) for x in raw_ids if str(x).isdigit()]
        if not kw_ids:
            return {"ok": False, "error": "Не выбрано ни одной ключевой фразы для удаления."}
        kd = _direct_post(token, "keywords", "delete", {"SelectionCriteria": {"Ids": kw_ids[:1000]}})
        if kd.get("error"):
            return {"ok": False, "error": kd["error"].get("error_detail") or kd["error"].get("error_string")}
        del_res = (kd.get("result") or {}).get("DeleteResults") or []
        ok_cnt, errs = 0, []
        for r_it in del_res:
            if r_it.get("Errors"):
                errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
            else:
                ok_cnt += 1
        if ok_cnt == 0 and errs:
            return {"ok": False, "error": errs[0]}
        del_verified = True
        try:
            rk_v = _direct_post(token, "keywords", "get", {
                "SelectionCriteria": {"Ids": kw_ids[:1000]},
                "FieldNames": ["Id", "State"],
            })
            still_alive = [int(k["Id"]) for k in ((rk_v.get("result") or {}).get("Keywords") or [])]
            if still_alive:
                del_verified = False
                return {"ok": False, "verified": False, "error": f"Самопроверка Директа: {len(still_alive)} фраз не удалились"}
        except Exception:
            del_verified = False
        kw_labels = [str(x) for x in (payload.get("keywords") or []) if str(x).strip()]
        msg = f"Удалено из Яндекс.Директа ключевых фраз: {ok_cnt}." + (f" ({', '.join(kw_labels[:5])})" if kw_labels else "") + (" ✓ Проверено в Директе" if del_verified else "")
        app_rec = _clear_cache_and_log("Ключи / Удаление", msg)
        try:
            _clean_del = []
            for kw_l in kw_labels[:25]:
                _base_k = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", str(kw_l or ""), flags=re.I).strip()
                if _base_k and "autotargeting" not in _base_k.lower() and "автотаргетинг" not in _base_k.lower():
                    _clean_del.append({"key": f"{cid}:delkw:{_norm_kw_text(_base_k)}", "kind": "query_waste", "text": _base_k, "label": 0, "weight": 0.95, "reason": "Удалён пользователем из Директа"})
            if _clean_del:
                record_ai_learning_outcomes(db, str(cid), cname, _clean_del, auto_retrain=False)
        except Exception:
            pass
        return {"ok": True, "verified": del_verified, "message": msg, "applied": app_rec}

    def _load_full_camp_bs():
        rc_full = _direct_post(token, "campaigns", "get", {
            "SelectionCriteria": {"Ids": [cid_int]},
            "FieldNames": ["Id", "Name", "Type", "DailyBudget"],
            "TextCampaignFieldNames": ["BiddingStrategy"],
            "UnifiedCampaignFieldNames": ["BiddingStrategy"],
            "DynamicTextCampaignFieldNames": ["BiddingStrategy"],
            "SmartCampaignFieldNames": ["BiddingStrategy"],
        })
        c_full = ((rc_full.get("result") or {}).get("Campaigns") or [{}])[0]
        real_ctype = c_full.get("Type") or ctype
        sub_key_map = {
            "TEXT_CAMPAIGN": "TextCampaign",
            "UNIFIED_CAMPAIGN": "UnifiedCampaign",
            "DYNAMIC_TEXT_CAMPAIGN": "DynamicTextCampaign",
            "SMART_CAMPAIGN": "SmartCampaign",
        }
        csub = sub_key_map.get(real_ctype, "TextCampaign")
        bs_raw = dict((c_full.get(csub) or {}).get("BiddingStrategy") or {})
        def _clean_d(obj):
            if isinstance(obj, dict):
                return {k: _clean_d(v) for k, v in obj.items() if v is not None}
            return obj
        bs_clean = _clean_d(bs_raw)
        s_bs = dict(bs_clean.get("Search") or {})
        n_bs = dict(bs_clean.get("Network") or {})
        s_type = s_bs.get("BiddingStrategyType") or ""
        n_type = n_bs.get("BiddingStrategyType") or ""
        active_branch = "Network" if (s_type in ("", "SERVING_OFF") and n_type not in ("", "SERVING_OFF")) else "Search"
        return c_full, real_ctype, csub, bs_clean, active_branch

    def _extract_weekly_micro(branch_dict: dict, c_full: dict) -> int:
        for pk in ("WbMaximumClicks", "AverageCpa", "PayForConversion", "AverageCpc", "WbMaximumConversionRate"):
            sub_o = branch_dict.get(pk)
            if isinstance(sub_o, dict) and sub_o.get("WeeklySpendLimit"):
                return int(sub_o["WeeklySpendLimit"])
        db_amt = int(((c_full.get("DailyBudget") or {}).get("Amount") or 0))
        if db_amt > 0:
            return max(300_000_000, db_amt * 7)
        return 0

    def _sync_dc_budget_cache(new_w_rub: int):
        try:
            from app.database import DirectCampaign
            dc_row = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(cid)).first()
            if dc_row:
                dc_row.daily_budget = round(float(new_w_rub) / 7.0, 2)
                db.commit()
        except Exception:
            pass
        _ACCOUNT_BUDGET_CACHE["data"] = None
        _ACCOUNT_BUDGET_CACHE["ts"] = 0.0

    # 8. Установка потолка цены клика (BidCeiling) в стратегии без/с защитой бюджета
    if action == "set_bid_ceiling":
        cap_rub = float(payload.get("bid_ceiling_rub") or 90)
        cap_rub = max(5.0, min(cap_rub, 1000.0))
        cap_micro = int(round(cap_rub)) * 1_000_000

        c_full, real_ctype, camp_sub_key, bs, active_branch = _load_full_camp_bs()
        target_bs = dict(bs.get(active_branch) or {})
        st_type = target_bs.get("BiddingStrategyType") or ""
        if st_type != "WB_MAXIMUM_CLICKS":
            return {"ok": False, "error": f"Текущая активная стратегия в Директе «{st_type or 'не определена'}» — потолок для WB_MAXIMUM_CLICKS не требуется."}

        wb = dict(target_bs.get("WbMaximumClicks") or {})
        old_w_micro = int(wb.get("WeeklySpendLimit") or _extract_weekly_micro(target_bs, c_full) or 10_500_000_000)
        req_w_rub = payload.get("weekly_budget_rub")
        weekly_lim = int(round(max(300.0, float(req_w_rub)))) * 1_000_000 if req_w_rub else old_w_micro
        if cap_micro > weekly_lim:
            cap_micro = weekly_lim
            cap_rub = round(cap_micro / 1_000_000, 1)
        wb["WeeklySpendLimit"] = weekly_lim
        wb["BidCeiling"] = cap_micro
        wb = {k: v for k, v in wb.items() if v is not None}

        new_bs = dict(bs)
        new_bs[active_branch] = {"BiddingStrategyType": "WB_MAXIMUM_CLICKS", "WbMaximumClicks": wb}

        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": new_bs}}]
        })
        if upd.get("error") or (((upd.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
            # Фоллбек на случай конфликта Network-ветки (например, в ЕПК)
            alt_bs = {active_branch: new_bs[active_branch]}
            upd2 = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": alt_bs}}]
            })
            if not upd2.get("error") and not (((upd2.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
                upd = upd2
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_it = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}

        w_rub = round(weekly_lim / 1_000_000)
        old_w_rub = round(old_w_micro / 1_000_000)
        if w_rub != old_w_rub:
            _sync_dc_budget_cache(w_rub)
        msg = f"Установлен потолок цены клика {int(round(cap_rub))} ₽ в «Максимум кликов» (недельный бюджет {w_rub:,} ₽).".replace(",", " ")
        app_rec = _clear_cache_and_log("Стратегия", msg, undo_info={
            "action": "revert_strategy", "camp_sub_key": camp_sub_key, "prev_bs": bs, "prev_weekly_rub": old_w_rub,
        })
        return {"ok": True, "message": msg, "applied": app_rec}

    # 9. Перевод кампании на «Максимум конверсий» (AVERAGE_CPA) по цели — с проверкой CPA <= WeeklySpendLimit
    if action == "switch_strategy_cpa":
        cpa_rub = float(payload.get("target_cpa_rub") or 2500)
        cpa_rub = max(50.0, min(cpa_rub, 50000.0))
        goal_id = int(payload.get("goal_id") or 666033741)
        if goal_id == 715955567 and not payload.get("allow_toxic_goal"):
            return {"ok": False, "error": "Цель 715955567 (combo_leads) заблокирована ROI Guard: вызывает слив бюджета. Используйте 666033741 (Качественный лид) или 665429902 (Новый Лид)."}
        cpa_micro = int(round(cpa_rub)) * 1_000_000
        budget_sync = str(payload.get("budget_sync") or "auto")

        c_full, real_ctype, camp_sub_key, bs, active_branch = _load_full_camp_bs()
        target_bs = dict(bs.get(active_branch) or {})
        old_w_micro = _extract_weekly_micro(target_bs, c_full) or _extract_weekly_micro(bs.get("Network") or {}, c_full) or 10_500_000_000
        old_w_rub = round(old_w_micro / 1_000_000)

        req_w_rub = payload.get("weekly_budget_rub")
        if req_w_rub is not None and str(req_w_rub).strip() != "":
            weekly_lim = int(round(max(300.0, float(req_w_rub)))) * 1_000_000
        else:
            weekly_lim = max(300_000_000, old_w_micro)

        # Жёсткий инвариант Яндекс.Директа: AverageCpa <= WeeklySpendLimit
        adjusted_txt = ""
        if cpa_micro > weekly_lim:
            if budget_sync == "clamp_cpa":
                cpa_micro = weekly_lim
                cpa_rub = round(cpa_micro / 1_000_000)
                adjusted_txt = f" (CPA автоматически ограничена до бюджета {int(cpa_rub):,} ₽)"
            else:
                weekly_lim = max(300_000_000, cpa_micro)
                adjusted_txt = f" (недельный бюджет синхронизирован до {round(weekly_lim / 1_000_000):,} ₽/нед по правилу CPA ≤ бюджета)"

        avg_cpa_obj = {
            "AverageCpa": cpa_micro,
            "GoalId": goal_id,
            "WeeklySpendLimit": weekly_lim,
        }
        new_bs = dict(bs)
        new_bs[active_branch] = {"BiddingStrategyType": "AVERAGE_CPA", "AverageCpa": avg_cpa_obj}
        # Если на Network тоже была стратегия со своим WeeklySpendLimit < AverageCpa — подтягиваем
        if active_branch == "Search" and isinstance(new_bs.get("Network"), dict):
            n_b = dict(new_bs["Network"])
            nt = n_b.get("BiddingStrategyType") or ""
            for pk in ("AverageCpa", "WbMaximumClicks", "PayForConversion"):
                if isinstance(n_b.get(pk), dict) and n_b[pk].get("WeeklySpendLimit"):
                    if int(n_b[pk]["WeeklySpendLimit"]) < weekly_lim:
                        n_b[pk] = {**n_b[pk], "WeeklySpendLimit": weekly_lim}
                    if pk == "AverageCpa" and int(n_b[pk].get("AverageCpa") or 0) > int(n_b[pk].get("WeeklySpendLimit") or weekly_lim):
                        n_b[pk]["AverageCpa"] = int(n_b[pk]["WeeklySpendLimit"])
            if nt:
                new_bs["Network"] = n_b

        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": new_bs}}]
        })
        if upd.get("error") or (((upd.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
            # Фоллбек: отправляем активную ветку (при SERVING_OFF второй ветки или ЕПК)
            alt_bs = {active_branch: new_bs[active_branch]}
            if active_branch == "Network":
                alt_bs["Search"] = {"BiddingStrategyType": "SERVING_OFF"}
            upd2 = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": alt_bs}}]
            })
            if not upd2.get("error") and not (((upd2.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
                upd = upd2
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_it = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}

        new_w_rub = round(weekly_lim / 1_000_000)
        if new_w_rub != old_w_rub:
            _sync_dc_budget_cache(new_w_rub)
        msg = f"Стратегия переключена на «Максимум конверсий (средняя CPA {int(round(cpa_rub)):,} ₽)» по цели {goal_id}, бюджет {new_w_rub:,} ₽/нед{adjusted_txt}.".replace(",", " ")
        app_rec = _clear_cache_and_log("Стратегия", msg, undo_info={
            "action": "revert_strategy", "camp_sub_key": camp_sub_key, "prev_bs": bs, "prev_weekly_rub": old_w_rub,
        })
        return {"ok": True, "message": msg, "applied": app_rec}

    # 9a. Переключение стратегии на «Максимум кликов» (WB_MAXIMUM_CLICKS) с потолком CPC и бюджетом
    if action == "switch_strategy_max_clicks":
        cap_rub = float(payload.get("bid_ceiling_rub") or 80)
        cap_rub = max(15.0, min(cap_rub, 500.0))
        cap_micro = int(round(cap_rub)) * 1_000_000

        c_full, real_ctype, camp_sub_key, bs, active_branch = _load_full_camp_bs()
        target_bs = dict(bs.get(active_branch) or {})
        old_w_micro = _extract_weekly_micro(target_bs, c_full) or _extract_weekly_micro(bs.get("Network") or {}, c_full) or 5_000_000_000
        old_w_rub = round(old_w_micro / 1_000_000)

        req_w_rub = payload.get("weekly_budget_rub")
        if req_w_rub is not None and str(req_w_rub).strip() != "":
            weekly_lim = int(round(max(300.0, float(req_w_rub)))) * 1_000_000
        else:
            weekly_lim = max(300_000_000, old_w_micro)
        if cap_micro > weekly_lim:
            cap_micro = weekly_lim
            cap_rub = round(cap_micro / 1_000_000, 1)

        new_bs = dict(bs)
        new_bs[active_branch] = {
            "BiddingStrategyType": "WB_MAXIMUM_CLICKS",
            "WbMaximumClicks": {"WeeklySpendLimit": weekly_lim, "BidCeiling": cap_micro},
        }
        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": new_bs}}]
        })
        if upd.get("error") or (((upd.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
            alt_bs = {active_branch: new_bs[active_branch]}
            if active_branch == "Network":
                alt_bs["Search"] = {"BiddingStrategyType": "SERVING_OFF"}
            upd2 = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": alt_bs}}]
            })
            if not upd2.get("error") and not (((upd2.get("result") or {}).get("UpdateResults") or [{}])[0].get("Errors")):
                upd = upd2
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_it = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}

        new_w_rub = round(weekly_lim / 1_000_000)
        if new_w_rub != old_w_rub:
            _sync_dc_budget_cache(new_w_rub)
        msg = f"Переключено на «Максимум кликов» (потолок {int(round(cap_rub))} ₽, лимит {new_w_rub:,} ₽/нед).".replace(",", " ")
        app_rec = _clear_cache_and_log("Стратегия", msg, undo_info={
            "action": "revert_strategy", "camp_sub_key": camp_sub_key, "prev_bs": bs, "prev_weekly_rub": old_w_rub,
        })
        return {"ok": True, "message": msg, "applied": app_rec}

    # 9b. Откат стратегии к прежним настройкам BiddingStrategy и бюджета
    if action == "revert_strategy":
        prev_bs = payload.get("prev_bs") or {}
        csub = payload.get("camp_sub_key") or ("UnifiedCampaign" if ctype == "UNIFIED_CAMPAIGN" else "TextCampaign")
        if not prev_bs:
            return {"ok": False, "error": "Не сохранена предыдущая стратегия для отката."}
        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, csub: {"BiddingStrategy": prev_bs}}]
        })
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        res_it = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}
        if payload.get("prev_weekly_rub"):
            _sync_dc_budget_cache(int(payload["prev_weekly_rub"]))
        if payload.get("clear_rec") and payload.get("rec_key"):
            _remove_applied_rec(db, str(cid), str(payload["rec_key"]))
        _invalidate_audit_cache_only()
        return {"ok": True, "message": "Предыдущая стратегия и бюджет восстановлены в Яндекс.Директе."}

    # 9c. Автопочинка UTM-меток в активных объявлениях кампании
    if action == "fix_ads_utm":
        from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse
        ra = _direct_post(token, "ads", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int]},
            "FieldNames": ["Id", "AdGroupId", "State", "Type"],
            "TextAdFieldNames": ["Href"],
            "TextImageAdFieldNames": ["Href"],
            "Page": {"Limit": 100},
        })
        if ra.get("error"):
            return {"ok": False, "error": ra["error"].get("error_detail") or ra["error"].get("error_string")}
        ex_ads = (ra.get("result") or {}).get("Ads") or []
        updates, undo_ads = [], []
        for a in ex_ads:
            if a.get("State") == "ARCHIVED":
                continue
            sub_k = "TextAd" if a.get("TextAd") else ("TextImageAd" if a.get("TextImageAd") else None)
            if not sub_k:
                continue
            href = str((a.get(sub_k) or {}).get("Href") or "").strip()
            if not href.startswith("http"):
                continue
            low_h = href.lower()
            has_cid_utm = f"utm_campaign={cid}" in low_h
            has_broken = "%7b" in low_h or "%7d" in low_h
            if has_cid_utm and not has_broken:
                continue
            pr = urlparse(href)
            q_items = [(k, v) for k, v in parse_qsl(pr.query, keep_blank_values=True) if not k.lower().startswith("utm_")]
            base_url = urlunparse((pr.scheme, pr.netloc, pr.path, pr.params, urlencode(q_items), ""))
            sep = "&" if "?" in base_url else "?"
            utm_tail = f"utm_source=yandex&utm_medium=cpc&utm_campaign={cid}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"
            new_href = f"{base_url}{sep}{utm_tail}" + (f"#{pr.fragment}" if pr.fragment else "")
            updates.append({"Id": int(a["Id"]), sub_k: {"Href": new_href}})
            undo_ads.append({"id": int(a["Id"]), "sub_key": sub_k, "href": href})
        if not updates:
            return {"ok": True, "message": "Все активные объявления уже содержат корректную UTM-метку кампании."}
        upd = _direct_post(token, "ads", "update", {"Ads": updates[:100]})
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        ures = (upd.get("result") or {}).get("UpdateResults") or []
        ok_cnt = sum(1 for r_it in ures if not r_it.get("Errors"))
        errs = [r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message") for r_it in ures if r_it.get("Errors")]
        if ok_cnt == 0 and errs:
            return {"ok": False, "error": errs[0]}
        msg = f"Прописана рабочая UTM-метка в {ok_cnt} объявл. (оригиналы сохранены для отката)."
        payload["rec_key"] = "fix_ads_utm"
        app_rec = _clear_cache_and_log("Аналитика / UTM", msg, undo_info={"action": "restore_ads_hrefs", "ads": undo_ads})
        return {"ok": True, "message": msg, "applied": app_rec}

    if action == "restore_ads_hrefs":
        ads_prev = payload.get("ads") or []
        if not ads_prev:
            return {"ok": False, "error": "Нет сохранённых ссылок для отката."}
        updates = [{"Id": int(x["id"]), str(x["sub_key"]): {"Href": str(x["href"])}} for x in ads_prev if x.get("id") and x.get("sub_key") and x.get("href")]
        upd = _direct_post(token, "ads", "update", {"Ads": updates[:100]})
        if upd.get("error"):
            return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        if payload.get("clear_rec") and payload.get("rec_key"):
            _remove_applied_rec(db, str(cid), str(payload["rec_key"]))
        _invalidate_audit_cache_only()
        return {"ok": True, "message": f"Восстановлены исходные ссылки у {len(updates)} объявлений."}

    # 10. Автоматическое создание объявлений (Вариант А / Вариант Б) в Яндекс.Директ API v5
    if action == "create_ad_variant":
        raw_variants = payload.get("variants")
        if not raw_variants:
            raw_variants = [{
                "key": payload.get("variant") or "A",
                "label": payload.get("label") or f"Вариант {payload.get('variant') or 'A'}",
                "title1": payload.get("title1") or "",
                "title2": payload.get("title2") or "",
                "text": payload.get("text") or "",
            }]
        clean_vars = []
        for rv in raw_variants:
            san_v = sanitize_direct_ad_fields(
                title1=str(rv.get("title1") or ""),
                title2=str(rv.get("title2") or ""),
                text=str(rv.get("text") or ""),
            )
            t1, t2, tx = san_v["title1"], san_v["title2"], san_v["text"]
            if t1 and tx:
                clean_vars.append({
                    "key": str(rv.get("key") or "A"),
                    "label": str(rv.get("label") or "Объявление ИИ"),
                    "title1": t1, "title2": t2, "text": tx,
                })
        if not clean_vars:
            return {"ok": False, "error": "Не переданы заголовок и текст объявления."}

        # Ищем существующие объявления кампании, чтобы унаследовать рабочую ссылку, SitelinkSetId, VCardId и выбрать свободную группу
        ra = _direct_post(token, "ads", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int]},
            "FieldNames": ["Id", "AdGroupId", "State", "Type"],
            "TextAdFieldNames": ["Href", "SitelinkSetId", "VCardId", "DisplayUrlPath"],
            "TextImageAdFieldNames": ["Href"],
            "TextAdBuilderAdFieldNames": ["Href"],
            "Page": {"Limit": 100},
        })
        if ra.get("error"):
            ra = _direct_post(token, "ads", "get", {
                "SelectionCriteria": {"CampaignIds": [cid_int]},
                "FieldNames": ["Id", "AdGroupId", "State", "Type"],
                "TextAdFieldNames": ["Href", "SitelinkSetId", "VCardId"],
                "Page": {"Limit": 100},
            })
        ex_ads = (ra.get("result") or {}).get("Ads") or []
        ag_ad_cnt = defaultdict(int)
        for a in ex_ads:
            if a.get("AdGroupId") and a.get("State") != "ARCHIVED":
                ag_ad_cnt[str(a["AdGroupId"])] += 1

        ags_full_res = _direct_post(token, "adgroups", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int]},
            "FieldNames": ["Id", "Name", "RegionIds", "NegativeKeywords", "TrackingParams", "Type", "Status"],
            "Page": {"Limit": 100},
        })
        ags_list = (ags_full_res.get("result") or {}).get("AdGroups") or []

        def _create_ab_adgroup(donor_ag_id: int) -> tuple:
            donor = next((g for g in ags_list if int(g.get("Id") or 0) == donor_ag_id), None) or (ags_list[0] if ags_list else {})
            new_name = f"А/Б тест ИИ ({datetime.now().strftime('%d.%m %H:%M')})"
            ag_body = {
                "Name": new_name,
                "CampaignId": cid_int,
                "RegionIds": donor.get("RegionIds") or [225],
            }
            if donor.get("NegativeKeywords") and (donor["NegativeKeywords"].get("Items") or []):
                ag_body["NegativeKeywords"] = donor["NegativeKeywords"]
            if donor.get("TrackingParams"):
                ag_body["TrackingParams"] = donor["TrackingParams"]
            if ctype == "UNIFIED_CAMPAIGN":
                ag_body["UnifiedAdGroup"] = {}
            rg_add = _direct_post(token, "adgroups", "add", {"AdGroups": [ag_body]})
            if (rg_add.get("error") or any(x.get("Errors") for x in ((rg_add.get("result") or {}).get("AddResults") or []))) and "UnifiedAdGroup" in ag_body:
                ag_body.pop("UnifiedAdGroup", None)
                rg_add = _direct_post(token, "adgroups", "add", {"AdGroups": [ag_body]})
            add_g = ((rg_add.get("result") or {}).get("AddResults") or [{}])[0]
            new_ag_id = add_g.get("Id")
            if not new_ag_id:
                err_g = (rg_add.get("error") or {}).get("error_detail") or ((add_g.get("Errors") or [{}])[0].get("Details")) or ((add_g.get("Errors") or [{}])[0].get("Message")) or "Не удалось создать группу А/Б теста"
                return None, err_g
            # Переносим до 20 активных ключевых фраз из группы-донора, чтобы новая группа сразу показывалась
            copied_kws = 0
            try:
                all_ex_kws = _fetch_all_keywords_direct(token, cid_int, states=("ON",))
                donor_kws = [k.get("Keyword") for k in all_ex_kws if k.get("Keyword") and "autotargeting" not in (k.get("Keyword") or "").lower() and (not donor_ag_id or int(k.get("AdGroupId") or 0) == donor_ag_id)]
                if not donor_kws:
                    donor_kws = [k.get("Keyword") for k in all_ex_kws if k.get("Keyword") and "autotargeting" not in (k.get("Keyword") or "").lower()]
                if donor_kws:
                    ka_res = _direct_post(token, "keywords", "add", {
                        "Keywords": [{"Keyword": kw, "AdGroupId": int(new_ag_id)} for kw in donor_kws[:20]]
                    })
                    copied_kws = sum(1 for x in ((ka_res.get("result") or {}).get("AddResults") or []) if x.get("Id"))
            except Exception:
                pass
            return int(new_ag_id), f"создана новая группа «{new_name}» (#{new_ag_id}, перенесено фраз: {copied_kws})"

        raw_ag = str(payload.get("adgroup_id") or "").strip()
        auto_group_note = ""
        donor_ag_int = int(ags_list[0]["Id"]) if ags_list else 0
        if raw_ag == "auto_new":
            new_id, note_or_err = _create_ab_adgroup(donor_ag_int)
            if not new_id:
                return {"ok": False, "error": note_or_err}
            target_ag_int = new_id
            auto_group_note = note_or_err
        else:
            if raw_ag.isdigit():
                target_ag_int = int(raw_ag)
            else:
                # Сначала ищем группу, где ещё есть свободный слот (< 3 объявлений)
                free_ags = [g for g in ags_list if ag_ad_cnt.get(str(g.get("Id")), 0) + len(clean_vars) <= 3]
                if free_ags:
                    target_ag_int = int(free_ags[0]["Id"])
                elif ags_list:
                    target_ag_int = int(ags_list[0]["Id"])
                else:
                    return {"ok": False, "error": "В кампании не найдено ни одной группы объявлений."}
            donor_ag_int = target_ag_int

        base_href, sitelink_id, vcard_id, disp_path = "", None, None, ""
        for a in sorted(ex_ads, key=lambda x: (0 if x.get("AdGroupId") == donor_ag_int else 1, 0 if x.get("State") == "ON" else 1)):
            ta = a.get("TextAd") or a.get("TextImageAd") or a.get("TextAdBuilderAd") or {}
            h = (ta.get("Href") or "").strip()
            if h.startswith("http") and not base_href:
                base_href = h
            if a.get("TextAd"):
                if not sitelink_id and ta.get("SitelinkSetId"):
                    sitelink_id = ta.get("SitelinkSetId")
                if not vcard_id and ta.get("VCardId"):
                    vcard_id = ta.get("VCardId")
                if not disp_path and ta.get("DisplayUrlPath"):
                    disp_path = str(ta.get("DisplayUrlPath") or "")[:20]

        if not base_href:
            base_href = f"https://example-clinic.ru/?utm_source=yandex&utm_medium=cpc&utm_campaign={cid_int}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"
        elif "utm_campaign=" not in base_href:
            sep = "&" if "?" in base_href else "?"
            base_href = f"{base_href}{sep}utm_source=yandex&utm_medium=cpc&utm_campaign={cid_int}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"
        elif "%7B" in base_href or "%7D" in base_href:
            base_href = base_href.replace("%7B", "{").replace("%7D", "}")

        def _build_ad_payload(ag_id_val: int, include_extras=True):
            items = []
            for v in clean_vars:
                ta_obj = {
                    "Title": v["title1"],
                    "Text": v["text"],
                    "Href": base_href,
                    "Mobile": "NO",
                }
                if v["title2"]:
                    ta_obj["Title2"] = v["title2"]
                if include_extras:
                    if sitelink_id:
                        ta_obj["SitelinkSetId"] = sitelink_id
                    if vcard_id:
                        ta_obj["VCardId"] = vcard_id
                    if disp_path:
                        ta_obj["DisplayUrlPath"] = disp_path
                items.append({"AdGroupId": ag_id_val, "TextAd": ta_obj})
            return items

        # Если целевая группа уже заполнена (лимит 3 объявления) — сразу создаём новую группу А/Б теста
        if payload.get("auto_new_if_full", True) and not auto_group_note and ag_ad_cnt.get(str(target_ag_int), 0) + len(clean_vars) > 3:
            new_id, note_or_err = _create_ab_adgroup(target_ag_int)
            if new_id:
                target_ag_int = new_id
                auto_group_note = note_or_err

        add_res_raw = _direct_post(token, "ads", "add", {"Ads": _build_ad_payload(target_ag_int, True)})
        add_items = (add_res_raw.get("result") or {}).get("AddResults") or []
        first_err_txt = " ".join((r["Errors"][0].get("Details") or r["Errors"][0].get("Message") or "") for r in add_items if r.get("Errors")).lower()
        if ("максимальн" in first_err_txt or "лимит" in first_err_txt) and payload.get("auto_new_if_full", True) and not auto_group_note:
            new_id, note_or_err = _create_ab_adgroup(target_ag_int)
            if new_id:
                target_ag_int = new_id
                auto_group_note = note_or_err
                add_res_raw = _direct_post(token, "ads", "add", {"Ads": _build_ad_payload(target_ag_int, True)})
                add_items = (add_res_raw.get("result") or {}).get("AddResults") or []

        if (add_res_raw.get("error") or (add_items and all(r.get("Errors") for r in add_items))) and (sitelink_id or vcard_id or disp_path):
            add_res_raw = _direct_post(token, "ads", "add", {"Ads": _build_ad_payload(target_ag_int, False)})
            add_items = (add_res_raw.get("result") or {}).get("AddResults") or []

        if add_res_raw.get("error"):
            return {"ok": False, "error": add_res_raw["error"].get("error_detail") or add_res_raw["error"].get("error_string")}

        new_ids, errs = [], []
        for it in add_items:
            if it.get("Id"):
                new_ids.append(int(it["Id"]))
            elif it.get("Errors"):
                errs.append(it["Errors"][0].get("Details") or it["Errors"][0].get("Message"))

        if not new_ids:
            return {"ok": False, "error": (errs[0] if errs else "Не удалось создать объявление в Директе.")}

        mod_note = " (создано как черновик)"
        if payload.get("auto_moderate", True):
            rm = _direct_post(token, "ads", "moderate", {"SelectionCriteria": {"Ids": new_ids}})
            mod_res = (rm.get("result") or {}).get("ModerateResults") or []
            if not rm.get("error") and not any(x.get("Errors") for x in mod_res):
                mod_note = " и автоматически отправлено на модерацию (после проверки начнёт показываться)"
            else:
                mod_note = " (черновик создан; отправьте на модерацию в Директе при необходимости)"

        keys_txt = " + ".join(v["key"] for v in clean_vars)
        grp_info = f" ({auto_group_note})" if auto_group_note else ""
        msg = f"В группу #{target_ag_int}{grp_info} создано {len(new_ids)} B2B-объявл. ({keys_txt}, ID {', '.join(map(str, new_ids))}){mod_note}."
        if errs:
            msg += f" Замечание: {errs[0]}"
        app_rec = _clear_cache_and_log("Снижение CPC и CTR", msg, undo_info={"action": "suspend_ads", "ad_ids": new_ids})
        return {"ok": True, "message": msg, "ad_ids": new_ids, "applied": app_rec}

    # 11. Автоматическое масштабирование фраз-лидеров (добавление/возобновление в Директе)
    if action == "scale_winners":
        raw_kws = payload.get("keywords") or []
        if isinstance(raw_kws, str):
            raw_kws = [x.strip() for x in re.split(r"[\n,;]+", raw_kws) if x.strip()]
        cleaned, seen_c = [], set()
        for w in raw_kws:
            cw = _clean_direct_keyword(str(w))
            nw = _norm_kw_text(cw)
            if nw and len(nw) >= 3 and nw not in seen_c:
                seen_c.add(nw)
                cleaned.append((cw, nw))
        if not cleaned:
            return {"ok": False, "error": "Не найдено фраз-лидеров для масштабирования."}

        existing_kws = _fetch_all_keywords_direct(token, cid_int, states=("ON", "SUSPENDED"))
        on_map = {_norm_kw_text(k.get("Keyword") or ""): k for k in existing_kws if (k.get("State") or "ON") == "ON"}
        susp_map = {_norm_kw_text(k.get("Keyword") or ""): k for k in existing_kws if k.get("State") == "SUSPENDED"}

        target_ag = payload.get("adgroup_id")
        if not target_ag or not str(target_ag).isdigit():
            ags = _fetch_adgroups_direct(token, cid_int)
            if not ags:
                return {"ok": False, "error": "Нет группы объявлений для добавления фраз-лидеров."}
            ag_cnts = defaultdict(int)
            for k in existing_kws:
                ag_cnts[str(k.get("AdGroupId") or "")] += 1
            target_ag = sorted(ags, key=lambda g: -ag_cnts.get(str(g.get("Id")), 0))[0]["Id"]
        target_ag_int = int(target_ag)

        resume_ids, to_create = [], []
        already_cnt = 0
        for cw, nw in cleaned:
            if nw in on_map:
                already_cnt += 1
            elif nw in susp_map:
                resume_ids.append(int(susp_map[nw]["Id"]))
            else:
                to_create.append(cw)

        resumed_cnt, added_cnt, errs = 0, 0, []
        if resume_ids:
            rr = _direct_post(token, "keywords", "resume", {"SelectionCriteria": {"Ids": resume_ids[:1000]}})
            for r_it in ((rr.get("result") or {}).get("ResumeResults") or []):
                if r_it.get("Errors"):
                    errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
                else:
                    resumed_cnt += 1
        if to_create:
            kw_objs = [{"Keyword": cw, "AdGroupId": target_ag_int} for cw in to_create[:60]]
            ka = _direct_post(token, "keywords", "add", {"Keywords": kw_objs})
            if ka.get("error"):
                errs.append(ka["error"].get("error_detail") or ka["error"].get("error_string"))
            else:
                for r_it in ((ka.get("result") or {}).get("AddResults") or []):
                    if r_it.get("Errors"):
                        errs.append(r_it["Errors"][0].get("Details") or r_it["Errors"][0].get("Message"))
                    else:
                        added_cnt += 1

        if added_cnt == 0 and resumed_cnt == 0:
            if already_cnt > 0 and not errs:
                msg = f"Все фразы-лидеры и их коммерческие хвосты ({already_cnt}) уже активны в Директе."
                app_rec = _clear_cache_and_log("Масштабирование лидов", msg)
                return {"ok": True, "message": msg, "applied": app_rec}
            return {"ok": False, "error": (errs[0] if errs else "Не удалось добавить фразы-лидеры.")}

        msg = f"Масштабирование лидеров в группе #{target_ag_int}: добавлено {added_cnt}, возобновлено {resumed_cnt} (уже активны: {already_cnt})."
        app_rec = _clear_cache_and_log("Масштабирование лидов", msg)
        try:
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:scale:{_norm_kw_text(cw)}", "kind": "query_win", "text": cw, "label": 1, "weight": 1.4, "reason": "Запущено масштабирование лидера"}
                for cw in to_create[:20]
            ], auto_retrain=False)
        except Exception:
            pass
        return {"ok": True, "message": msg, "applied": app_rec}

    # 12. Точечное обновление / фиксация недельного бюджета кампании + обучение ИИ
    if action == "update_campaign_budget":
        new_w_rub = float(payload.get("weekly_budget_rub") or 0)
        new_w_rub = max(300.0, min(new_w_rub, 1_000_000.0))
        new_w_rub_int = int(round(new_w_rub / 100.0) * 100) if new_w_rub >= 500 else int(round(new_w_rub))
        choice_mode = str(payload.get("choice_mode") or "optimal")
        err_msg = _apply_single_campaign_budget(token, cid_int, ctype, new_w_rub_int)
        if err_msg:
            return {"ok": False, "error": err_msg}
        m_est = round(new_w_rub_int * 30 / 7)
        mode_lbl = {"current": "Текущий бюджет подтверждён", "optimal": "Принят ИИ-план", "custom": "Установлен ваш лимит"}.get(choice_mode, "Бюджет обновлён")
        msg = f"{mode_lbl} для #{cid_int}: {new_w_rub_int:,} ₽/нед (~{round(new_w_rub_int / 7):,} ₽/день, ~{m_est:,} ₽/мес). Точка ДО → ПОСЛЕ зафиксирована в ИИ.".replace(",", " ")
        app_rec = _clear_cache_and_log("Бюджет / Лимит", msg, undo_info={"action": "update_campaign_budget", "weekly_budget_rub": int(round(float(payload.get("prev_weekly_rub") or 0))) or 5000})
        try:
            from app.database import DirectCampaign
            dc_obj = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(cid_int)).first()
            if dc_obj:
                dc_obj.daily_budget = round(new_w_rub_int / 7)
                db.commit()
        except Exception:
            db.rollback()
        try:
            _prev_w = float(payload.get("prev_weekly_rub") or 0)
            _lbl = 0 if (_prev_w > 0 and new_w_rub_int < _prev_w * 0.85) else 1
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:budget:{choice_mode}:{new_w_rub_int}", "kind": "budget_plan", "text": cname, "label": _lbl, "weight": 1.25, "reason": f"Бюджет {choice_mode}: {new_w_rub_int} ₽/нед"}
            ], auto_retrain=False)
        except Exception:
            pass
        return {"ok": True, "message": msg, "applied": app_rec}

    # 13. Откат: удаление минус-слов из Яндекс.Директа и возврат запросов в работу
    if action == "remove_negatives":
        raw_kws = payload.get("keywords") or []
        if isinstance(raw_kws, str):
            raw_kws = [x.strip() for x in re.split(r"[\s,;]+", raw_kws) if x.strip()]
        src_queries = payload.get("source_queries") or []
        rem_norms = set()
        for w in raw_kws:
            wc = re.sub(r'[\-!"\[\]+]+', " ", str(w or "")).strip().lower()
            wc = " ".join(wc.split())
            if wc:
                rem_norms.add(wc)
        existing = list((camp.get("NegativeKeywords") or {}).get("Items") or [])
        if not rem_norms and src_queries:
            for sq in src_queries:
                q_str = sq.get("query") if isinstance(sq, dict) else str(sq)
                for m in _match_query_against_negatives(q_str, existing):
                    rem_norms.add(m.lstrip("-").strip().lower())
        kept, removed = [], []
        for ex in existing:
            ex_c = " ".join(re.sub(r'[\-!"\[\]+]+', " ", str(ex or "")).strip().lower().split())
            if ex_c in rem_norms:
                removed.append(str(ex).lstrip("-").strip())
            else:
                kept.append(ex)
        if removed:
            upd = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, "NegativeKeywords": {"Items": kept}}]
            })
            if upd.get("error"):
                return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
            res_item = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
            if res_item.get("Errors"):
                return {"ok": False, "error": res_item["Errors"][0].get("Details") or res_item["Errors"][0].get("Message")}
        q_rem_list = [(sq.get("query") if isinstance(sq, dict) else str(sq)) for sq in src_queries if sq]
        _remove_resolved_queries_items(db, str(cid), queries_to_remove=q_rem_list, words_to_unblock=(removed or list(rem_norms)))
        _invalidate_audit_cache_only()
        try:
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:unneg:{_norm_kw_text(rw)}", "kind": "query_win", "text": rw, "label": 1, "weight": 1.15, "reason": "Пользователь вернул из минус-слов в работу"}
                for rw in (removed or list(rem_norms))[:20]
            ], auto_retrain=False)
        except Exception:
            pass
        rem_verified = True
        if removed:
            try:
                rc_v = _direct_post(token, "campaigns", "get", {
                    "SelectionCriteria": {"Ids": [cid_int]},
                    "FieldNames": ["Id", "NegativeKeywords"],
                })
                c_v = ((rc_v.get("result") or {}).get("Campaigns") or [{}])[0]
                live_n = {" ".join(re.sub(r'[\-!"\[\]+]+', " ", str(x or "")).strip().lower().split()) for x in (((c_v.get("NegativeKeywords") or {}).get("Items")) or [])}
                still_n = [w for w in removed if " ".join(re.sub(r'[\-!"\[\]+]+', " ", str(w or "")).strip().lower().split()) in live_n]
                if still_n:
                    rem_verified = False
                    return {"ok": False, "verified": False, "error": f"Самопроверка Директа: не удалились минус-слова {still_n[:5]}"}
            except Exception:
                rem_verified = False
            msg = f"Удалено {len(removed)} минус-слов из Директа ({', '.join('-' + w for w in removed[:5])}); осталось в кампании: {len(kept)}." + (" ✓ Проверено в Директе" if rem_verified else "")
        else:
            msg = "Запись очищена в журнале (выбранные минус-слова уже отсутствовали в кампании Директа)."
        return {"ok": True, "verified": rem_verified, "message": msg, "removed": removed, "remaining_count": len(kept)}

    # 14. Откат: возврат категорий и ставки автотаргетинга
    if action == "restore_autotarget":
        rk = _direct_post(token, "keywords", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "States": ["ON"]},
            "FieldNames": ["Id", "Keyword", "AdGroupId", "Bid", "AutotargetingCategories"],
            "Page": {"Limit": 1000},
        })
        kws = (rk.get("result") or {}).get("Keywords") or []
        at_kws = [k for k in kws if "autotargeting" in (k.get("Keyword") or "").lower()]
        if not at_kws:
            return {"ok": False, "error": "Активных фраз автотаргетинга в кампании не найдено."}
        req_cats = payload.get("categories") or ["EXACT", "ALTERNATIVE", "BROADER", "ACCESSORY"]
        req_cats_set = {str(c).upper() for c in req_cats if c}
        req_cats_set.add("EXACT")
        bid_rub = float(payload.get("bid_rub") or 0)
        upd_items, bid_items = [], []
        for k in at_kws:
            raw_ac = k.get("AutotargetingCategories")
            ac_items = raw_ac if isinstance(raw_ac, list) else ((raw_ac or {}).get("Items") or [])
            cur_cats = [it.get("Category") for it in ac_items if isinstance(it, dict) and it.get("Category")]
            if not cur_cats:
                cur_cats = ["EXACT", "ALTERNATIVE", "COMPETITOR", "BROADER", "ACCESSORY"]
            new_items = [{"Category": cat, "Value": ("YES" if cat in req_cats_set else "NO")} for cat in cur_cats]
            upd_items.append({"Id": k["Id"], "AutotargetingCategories": new_items})
            if bid_rub >= 0.3:
                bid_items.append({"KeywordId": k["Id"], "SearchBid": int(round(min(bid_rub, 300.0) * 1_000_000))})
        uk = _direct_post(token, "keywords", "update", {"Keywords": upd_items})
        if uk.get("error"):
            return {"ok": False, "error": uk["error"].get("error_detail") or uk["error"].get("error_string")}
        upd_res = (uk.get("result") or {}).get("UpdateResults") or []
        errs = [(r["Errors"][0].get("Details") or r["Errors"][0].get("Message")) for r in upd_res if r.get("Errors")]
        if errs and len(errs) >= len(upd_items):
            return {"ok": False, "error": errs[0]}
        bid_note = ""
        if bid_items:
            ub = _direct_post(token, "keywordbids", "set", {"KeywordBids": bid_items})
            if not ub.get("error") and not any(r.get("Errors") for r in ((ub.get("result") or {}).get("SetResults") or [])):
                bid_note = f" Ставка возвращена до {bid_rub:.1f} ₽."
        _remove_applied_rec(db, str(cid), "cut_autotarget")
        _remove_resolved_queries_items(db, str(cid), resolved_type="autotarget")
        _invalidate_audit_cache_only()
        msg = f"Автотаргетинг возвращён ({len(upd_items)} фраз): включены категории [{', '.join(sorted(req_cats_set))}].{bid_note}"
        return {"ok": True, "message": msg}

    # 15. Откат: возобновление остановленных ключевых фраз
    if action == "resume_keywords":
        raw_ids = payload.get("keyword_ids") or []
        kw_ids = [int(x) for x in raw_ids if str(x).isdigit()]
        kw_texts = [str(x).strip() for x in (payload.get("keywords") or []) if str(x).strip()]
        if not kw_ids and kw_texts:
            susp_kws = _fetch_all_keywords_direct(token, cid_int, ("SUSPENDED",))
            want_norms = {_norm_kw_text(t) for t in kw_texts if _norm_kw_text(t)}
            for sk in susp_kws:
                if _norm_kw_text(sk.get("Keyword") or "") in want_norms:
                    kw_ids.append(int(sk["Id"]))
        ok_cnt = 0
        if kw_ids:
            kr = _direct_post(token, "keywords", "resume", {"SelectionCriteria": {"Ids": kw_ids[:1000]}})
            if kr.get("error"):
                return {"ok": False, "error": kr["error"].get("error_detail") or kr["error"].get("error_string")}
            res_list = (kr.get("result") or {}).get("ResumeResults") or []
            errs = [(r["Errors"][0].get("Details") or r["Errors"][0].get("Message")) for r in res_list if r.get("Errors")]
            ok_cnt = sum(1 for r in res_list if not r.get("Errors"))
            if ok_cnt == 0 and errs:
                return {"ok": False, "error": errs[0]}
        _remove_resolved_queries_items(db, str(cid), queries_to_remove=kw_texts)
        if payload.get("clear_rec") or not kw_texts:
            _remove_applied_rec(db, str(cid), "suspend_keywords")
        _invalidate_audit_cache_only()
        res_verified = True
        if kw_ids:
            try:
                rk_v = _direct_post(token, "keywords", "get", {
                    "SelectionCriteria": {"Ids": kw_ids[:1000]},
                    "FieldNames": ["Id", "State"],
                })
                not_on = [int(k["Id"]) for k in ((rk_v.get("result") or {}).get("Keywords") or []) if (k.get("State") or "").upper() != "ON"]
                if not_on:
                    res_verified = False
                    return {"ok": False, "verified": False, "error": f"Самопроверка Директа: {len(not_on)} фраз не перешли в ON"}
            except Exception:
                res_verified = False
        try:
            record_ai_learning_outcomes(db, str(cid), cname, [
                {"key": f"{cid}:reskw:{_norm_kw_text(kw_l)}", "kind": "query_win", "text": kw_l, "label": 1, "weight": 1.25, "reason": "Возобновлён пользователем в Директе"}
                for kw_l in kw_texts[:25]
            ], auto_retrain=False)
        except Exception:
            pass
        msg = (f"Возобновлено ключевых фраз в Директе: {ok_cnt}." + (" ✓ Проверено в Директе" if res_verified else "")) if ok_cnt else "Ключ возвращён в работу (уже был активен в Директе)."
        return {"ok": True, "verified": res_verified, "message": msg}

    # 16. Откат: вернуть запрещённые площадки РСЯ
    if action == "unexclude_sites":
        raw_sites = {str(s).strip().lower() for s in (payload.get("sites") or []) if str(s).strip()}
        existing = list((camp.get("ExcludedSites") or {}).get("Items") or [])
        kept = [s for s in existing if str(s).strip().lower() not in raw_sites] if raw_sites else existing
        removed_cnt = len(existing) - len(kept)
        if removed_cnt > 0:
            upd = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, "ExcludedSites": {"Items": kept}}]
            })
            if upd.get("error"):
                return {"ok": False, "error": upd["error"].get("error_detail") or upd["error"].get("error_string")}
        _remove_applied_rec(db, str(cid), "clean_rsy")
        _invalidate_audit_cache_only()
        return {"ok": True, "message": f"Удалено из запрещённых площадок РСЯ: {removed_cnt} (осталось исключённых: {len(kept)})."}

    # 17. Откат: остановка созданных объявлений
    if action == "suspend_ads":
        ad_ids = [int(x) for x in (payload.get("ad_ids") or []) if str(x).isdigit()]
        if ad_ids:
            sa = _direct_post(token, "ads", "suspend", {"SelectionCriteria": {"Ids": ad_ids[:1000]}})
            if sa.get("error"):
                return {"ok": False, "error": sa["error"].get("error_detail") or sa["error"].get("error_string")}
        _remove_applied_rec(db, str(cid), "boost_ad_ctr")
        _invalidate_audit_cache_only()
        return {"ok": True, "message": f"Созданные объявления поставлены на паузу в Директе ({len(ad_ids)} шт)."}

    # 18. Откат: сброс корректировок устройств к 0%
    if action == "restore_device_modifiers":
        targets = [("MOBILE_ADJUSTMENT", "MobileAdjustment")] if payload.get("rec_key") == "cut_mobile" else [("TABLET_ADJUSTMENT", "TabletAdjustment"), ("SMART_TV_ADJUSTMENT", "SmartTvAdjustment")]
        rb = _direct_post(token, "bidmodifiers", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "Levels": ["CAMPAIGN"]},
            "FieldNames": ["Id", "Type"],
        })
        by_type = {bm.get("Type"): bm.get("Id") for bm in ((rb.get("result") or {}).get("BidModifiers") or []) if bm.get("Id")}
        del_ids = [by_type[bt] for bt, _ in targets if bt in by_type]
        if del_ids:
            _direct_post(token, "bidmodifiers", "delete", {"SelectionCriteria": {"Ids": del_ids}})
        _remove_applied_rec(db, str(cid), str(payload.get("rec_key") or "cut_mobile"))
        _invalidate_audit_cache_only()
        return {"ok": True, "message": "Корректировки ставок по устройствам сброшены к исходным (0%)."}

    # 18b. Экстренная остановка / возобновление кампании (ROI Guard)
    if action == "pause_campaign":
        sp = _direct_post(token, "campaigns", "suspend", {"SelectionCriteria": {"Ids": [cid_int]}})
        if sp.get("error"):
            return {"ok": False, "error": sp["error"].get("error_detail") or sp["error"].get("error_string")}
        res_it = ((sp.get("result") or {}).get("SuspendResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}
        try:
            from app.database import DirectCampaign
            dc_obj = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(cid_int)).first()
            if dc_obj:
                dc_obj.state = "SUSPENDED"
                db.commit()
        except Exception:
            db.rollback()
        _ACCOUNT_BUDGET_CACHE["data"] = None
        _ACCOUNT_BUDGET_CACHE["ts"] = 0.0
        msg = f"Кампания #{cid_int} поставлена на паузу в Яндекс.Директе."
        app_rec = _clear_cache_and_log("ROI Guard", msg, undo_info={"action": "resume_campaign"})
        return {"ok": True, "message": msg, "applied": app_rec}

    if action == "resume_campaign":
        rm = _direct_post(token, "campaigns", "resume", {"SelectionCriteria": {"Ids": [cid_int]}})
        if rm.get("error"):
            return {"ok": False, "error": rm["error"].get("error_detail") or rm["error"].get("error_string")}
        res_it = ((rm.get("result") or {}).get("ResumeResults") or [{}])[0]
        if res_it.get("Errors"):
            return {"ok": False, "error": res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message")}
        try:
            from app.database import DirectCampaign
            dc_obj = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(cid_int)).first()
            if dc_obj:
                dc_obj.state = "ON"
                db.commit()
        except Exception:
            db.rollback()
        _ACCOUNT_BUDGET_CACHE["data"] = None
        _ACCOUNT_BUDGET_CACHE["ts"] = 0.0
        if payload.get("clear_rec") and payload.get("rec_key"):
            _remove_applied_rec(db, str(cid), str(payload["rec_key"]))
        _invalidate_audit_cache_only()
        return {"ok": True, "message": f"Кампания #{cid_int} возобновлена в Яндекс.Директе."}

    # 19. Универсальный откат любого применённого действия из журнала кампании
    if action == "revert_applied_action":
        rk = str(payload.get("rec_key") or "").strip()
        applied_map = _load_applied_recs(db, str(cid))
        entry = applied_map.get(rk) or {}
        ui = dict(entry.get("undo_info") or {})
        undo_act = ui.get("action")
        if not undo_act:
            undo_act = {
                "add_negatives": "remove_negatives",
                "cut_autotarget": "restore_autotarget",
                "suspend_keywords": "resume_keywords",
                "clean_rsy": "unexclude_sites",
                "boost_ad_ctr": "suspend_ads",
                "cut_mobile": "restore_device_modifiers",
                "cut_tv_tablet": "restore_device_modifiers",
                "add_keywords": "suspend_keywords",
                "scale_winners": "suspend_keywords",
                "budget_limit_alert": "update_campaign_budget",
                "set_bid_ceiling": "revert_strategy",
                "switch_strategy_cpa": "revert_strategy",
                "switch_to_cpa": "revert_strategy",
                "strategy_status": "revert_strategy",
                "roi_toxic_goal": "revert_strategy",
                "switch_strategy_max_clicks": "revert_strategy",
                "roi_emergency_pause": "resume_campaign",
                "pause_campaign": "resume_campaign",
                "roi_budget_trim": "update_campaign_budget",
                "fix_ads_utm": "restore_ads_hrefs",
            }.get(rk)
        if not undo_act:
            _remove_applied_rec(db, str(cid), rk)
            _invalidate_audit_cache_only()
            return {"ok": True, "message": "Запись о применении снята."}
        merged_payload = {**ui, **payload, "rec_key": rk, "clear_rec": True}
        if undo_act == "update_campaign_budget" and not merged_payload.get("weekly_budget_rub"):
            merged_payload["weekly_budget_rub"] = ui.get("weekly_budget_rub") or 5000
            merged_payload["choice_mode"] = "custom"
        res_u = apply_direct_optimization(db, str(cid), undo_act, merged_payload)
        if res_u.get("ok"):
            _remove_applied_rec(db, str(cid), rk)
            _invalidate_audit_cache_only()
        return res_u

    return {"ok": False, "error": f"Неизвестное действие: {action}"}


def apply_direct_optimization(db, cid: str, action: str, payload: dict) -> dict:
    res = _apply_direct_optimization_core(db, cid, action, payload)
    try:
        from app.ai_ops_bus import log_ai_operation
        ok_flag = bool(res.get("ok")) if isinstance(res, dict) else False
        msg = (res.get("message") or res.get("error") or str(action)) if isinstance(res, dict) else str(action)
        log_ai_operation(
            db,
            source=str((payload or {}).get("_source") or "ui"),
            category="advisor",
            action=f"advisor.{action}",
            status="ok" if ok_flag else "error",
            campaign_id=str(cid),
            summary=msg[:280],
            auto_fixed=res.get("auto_fixed") if isinstance(res, dict) else None,
            ml_signal={"key": f"adv:{cid}:{action}:{int(time.time())}", "kind": "advisor_op", "text": f"{action} {msg}"[:180], "label": 1 if ok_flag else 0, "weight": 1.1, "reason": msg[:140]},
            defer_retrain=False,
        )
    except Exception:
        pass
    return res


def _apply_single_campaign_budget(token: str, cid_int: int, ctype: str, weekly_rub: int) -> str:
    """Обновляет WeeklySpendLimit (или DailyBudget для ручных стратегий) без смены стратегии и цели."""
    rc_full = _direct_post(token, "campaigns", "get", {
        "SelectionCriteria": {"Ids": [cid_int]},
        "FieldNames": ["Id", "Name", "Type", "DailyBudget"],
        "TextCampaignFieldNames": ["BiddingStrategy"],
        "UnifiedCampaignFieldNames": ["BiddingStrategy"],
        "DynamicTextCampaignFieldNames": ["BiddingStrategy"],
        "SmartCampaignFieldNames": ["BiddingStrategy"],
    })
    if rc_full.get("error"):
        return rc_full["error"].get("error_detail") or rc_full["error"].get("error_string") or "Ошибка чтения кампании"
    c_full = ((rc_full.get("result") or {}).get("Campaigns") or [{}])[0]
    if not c_full:
        return f"Кампания #{cid_int} не найдена"
    ctype = c_full.get("Type") or ctype
    sub_key_map = {
        "TEXT_CAMPAIGN": "TextCampaign",
        "UNIFIED_CAMPAIGN": "UnifiedCampaign",
        "DYNAMIC_TEXT_CAMPAIGN": "DynamicTextCampaign",
        "SMART_CAMPAIGN": "SmartCampaign",
    }
    camp_sub_key = sub_key_map.get(ctype, "TextCampaign")
    bs = dict((c_full.get(camp_sub_key) or {}).get("BiddingStrategy") or {})
    search_bs = dict(bs.get("Search") or {})
    net_bs = dict(bs.get("Network") or {})
    st_type = search_bs.get("BiddingStrategyType") or net_bs.get("BiddingStrategyType") or ""
    weekly_micro = int(max(300, weekly_rub)) * 1_000_000

    # Ручные стратегии — через DailyBudget
    if st_type in ("HIGHEST_POSITION", "MAXIMUM_COVERAGE", "") and not search_bs.get("WbMaximumClicks") and not search_bs.get("AverageCpa"):
        daily_micro = max(300, int(round(weekly_rub / 7.0 / 10.0) * 10)) * 1_000_000
        upd = _direct_post(token, "campaigns", "update", {
            "Campaigns": [{"Id": cid_int, "DailyBudget": {"Amount": daily_micro, "Mode": "STANDARD"}}]
        })
    else:
        key_for_st = {
            "WB_MAXIMUM_CLICKS": "WbMaximumClicks",
            "AVERAGE_CPA": "AverageCpa",
            "PAY_FOR_CONVERSION": "PayForConversion",
            "AVERAGE_CPC": "AverageCpc",
            "WB_MAXIMUM_CONVERSION_RATE": "WbMaximumConversionRate",
        }
        updated_any = False
        new_bs = {}
        for branch_name, branch_obj in (("Search", search_bs), ("Network", net_bs)):
            if not branch_obj:
                continue
            b_copy = dict(branch_obj)
            bt = b_copy.get("BiddingStrategyType") or ""
            p_key = key_for_st.get(bt)
            if p_key and isinstance(b_copy.get(p_key), dict):
                p_clean = {k: v for k, v in b_copy[p_key].items() if v is not None}
                p_clean["WeeklySpendLimit"] = weekly_micro
                if p_clean.get("AverageCpa") and int(p_clean["AverageCpa"]) > weekly_micro:
                    p_clean["AverageCpa"] = weekly_micro
                if p_clean.get("BidCeiling") and int(p_clean["BidCeiling"]) > weekly_micro:
                    p_clean["BidCeiling"] = weekly_micro
                b_copy[p_key] = p_clean
                updated_any = True
            new_bs[branch_name] = {k: v for k, v in b_copy.items() if v is not None}
        if not updated_any:
            daily_micro = max(300, int(round(weekly_rub / 7.0 / 10.0) * 10)) * 1_000_000
            upd = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, "DailyBudget": {"Amount": daily_micro, "Mode": "STANDARD"}}]
            })
        else:
            upd = _direct_post(token, "campaigns", "update", {
                "Campaigns": [{"Id": cid_int, camp_sub_key: {"BiddingStrategy": new_bs}}]
            })
    if upd.get("error"):
        return upd["error"].get("error_detail") or upd["error"].get("error_string") or "Ошибка обновления бюджета"
    res_it = ((upd.get("result") or {}).get("UpdateResults") or [{}])[0]
    if res_it.get("Errors"):
        return res_it["Errors"][0].get("Details") or res_it["Errors"][0].get("Message") or "Ошибка параметров бюджета"
    return ""


_ACCOUNT_BUDGET_CACHE = {"ts": 0.0, "key": "", "data": None}


def analyze_account_budgets(db, days: int = 30, target_weekly_budget: int = None, force: bool = False) -> dict:
    """Анализирует ВСЕ кампании аккаунта и рассчитывает оптимальное распределение недельного бюджета."""
    from app.database import DirectCampaign, Event
    from app.main import build_campaign_lookups, match_direct_campaign, parse_dt_safe, translate_status, tier_from_status

    days = min(max(int(days or 30), 7), 180)
    ckey = f"{days}:{target_weekly_budget or 'auto'}"
    now_ts = time.time()
    if not force and _ACCOUNT_BUDGET_CACHE["data"] and _ACCOUNT_BUDGET_CACHE["key"] == ckey and (now_ts - _ACCOUNT_BUDGET_CACHE["ts"]) < 300:
        return _ACCOUNT_BUDGET_CACHE["data"]

    token = _direct_token()
    if not token:
        return {"ok": False, "error": "Не задан YANDEX_DIRECT_TOKEN"}

    rc = _direct_post(token, "campaigns", "get", {
        "SelectionCriteria": {"States": ["ON", "OFF", "SUSPENDED"]},
        "FieldNames": ["Id", "Name", "Type", "Status", "State", "StatusClarification", "DailyBudget"],
        "TextCampaignFieldNames": ["BiddingStrategy"],
        "UnifiedCampaignFieldNames": ["BiddingStrategy"],
        "DynamicTextCampaignFieldNames": ["BiddingStrategy"],
        "SmartCampaignFieldNames": ["BiddingStrategy"],
    })
    if rc.get("error"):
        return {"ok": False, "error": rc["error"].get("error_detail") or rc["error"].get("error_string") or "Ошибка чтения кампаний"}
    camps = (rc.get("result") or {}).get("Campaigns") or []

    dt_now = datetime.now()
    today_iso = dt_now.strftime("%Y-%m-%d")
    df_iso = (dt_now - timedelta(days=days - 1)).strftime("%Y-%m-%d")

    rep_period = _fetch_report(
        token, f"ma_bp_{int(now_ts) % 10000}", "CAMPAIGN_PERFORMANCE_REPORT",
        ["CampaignId", "Impressions", "Clicks", "Cost", "Conversions"],
        df_iso, today_iso, goals=GOALS_LIST,
    )
    rep_today = _fetch_report(
        token, f"ma_bt_{int(now_ts) % 10000}", "CAMPAIGN_PERFORMANCE_REPORT",
        ["CampaignId", "Clicks", "Cost", "Conversions"],
        today_iso, today_iso, goals=GOALS_LIST,
    )
    def _sum_row_goals(row: dict) -> float:
        tot = 0.0
        for k, v in (row or {}).items():
            if k == "Conversions" or str(k).startswith("Conversions_"):
                tot += _fnum(v)
        return tot
    p_stats = defaultdict(lambda: {"impr": 0, "clicks": 0, "cost": 0.0, "conv": 0})
    for r in rep_period:
        c_id = str(r.get("CampaignId") or "")
        p_stats[c_id]["impr"] += int(_fnum(r.get("Impressions")))
        p_stats[c_id]["clicks"] += int(_fnum(r.get("Clicks")))
        p_stats[c_id]["cost"] += _fnum(r.get("Cost"))
        p_stats[c_id]["conv"] += int(round(_sum_row_goals(r)))

    t_stats = defaultdict(lambda: {"clicks": 0, "cost": 0.0, "conv": 0})
    for r in rep_today:
        c_id = str(r.get("CampaignId") or "")
        t_stats[c_id]["clicks"] += int(_fnum(r.get("Clicks")))
        t_stats[c_id]["cost"] += _fnum(r.get("Cost"))
        t_stats[c_id]["conv"] += int(round(_sum_row_goals(r)))

    all_db_camps = db.query(DirectCampaign).all()
    by_id, by_name_lower, by_norm = build_campaign_lookups(all_db_camps)
    df_dt = datetime.strptime(df_iso, "%Y-%m-%d")
    dt_dt = datetime.strptime(today_iso, "%Y-%m-%d").replace(hour=23, minute=59, second=59)

    from app.self_check import is_lead_qualified_events
    crm_by_cid = defaultdict(lambda: {"leads": set(), "t1": set(), "t2": set(), "deals": set(), "won_rev": 0, "_evs": defaultdict(list), "_has_deal": set()})
    for ev in db.query(Event).all():
        ev_dt = parse_dt_safe(ev.time)
        if ev_dt < df_dt or ev_dt > dt_dt:
            continue
        m_cid = match_direct_campaign({"utm_campaign": ev.utm_campaign, "utm_content": ev.utm_content}, by_id, by_name_lower, by_norm)
        if not m_cid:
            continue
        bucket = crm_by_cid[str(m_cid)]
        if ev.lead_id:
            _lk = str(ev.lead_id)
            bucket["leads"].add(_lk)
            bucket["_evs"][_lk].append(ev)
            if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0:
                bucket["_has_deal"].add(_lk)
        if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0:
            bucket["deals"].add(str(ev.entity_id))
            if translate_status(ev.status, is_deal=True) == "Сделка успешна":
                bucket["won_rev"] += int(ev.amount or 0)
    for bucket in crm_by_cid.values():
        for _lk, _evs_b in bucket["_evs"].items():
            _is_qb, _tb = is_lead_qualified_events(_evs_b, has_deal=(_lk in bucket["_has_deal"]))
            if _is_qb:
                if _tb == "1 ур. Целевой":
                    bucket["t1"].add(_lk)
                elif _tb == "2 ур. Торгующий":
                    bucket["t2"].add(_lk)

    STRAT_RU = {
        "WB_MAXIMUM_CLICKS": "Максимум кликов",
        "AVERAGE_CPA": "Максимум конверсий (CPA)",
        "PAY_FOR_CONVERSION": "Оплата за конверсии",
        "AVERAGE_CPC": "Средняя цена клика",
        "HIGHEST_POSITION": "Ручные ставки",
    }

    rows = []
    cur_active_sum = 0
    for c in camps:
        cid_s = str(c.get("Id"))
        ctype = c.get("Type") or ""
        state = c.get("State") or ""
        clar = str(c.get("StatusClarification") or "").strip()
        sub = c.get("TextCampaign") or c.get("UnifiedCampaign") or c.get("DynamicTextCampaign") or c.get("SmartCampaign") or {}
        bs = sub.get("BiddingStrategy") or {}
        s_bs = bs.get("Search") or {}
        if not s_bs or s_bs.get("BiddingStrategyType") == "SERVING_OFF":
            s_bs = bs.get("Network") or s_bs
        st_code = s_bs.get("BiddingStrategyType") or "-"
        weekly_lim = 0
        for bkey in ("WbMaximumClicks", "AverageCpa", "PayForConversion", "AverageCpc", "WbMaximumConversionRate"):
            if isinstance(s_bs.get(bkey), dict) and s_bs[bkey].get("WeeklySpendLimit"):
                weekly_lim = round((s_bs[bkey]["WeeklySpendLimit"] or 0) / 1_000_000)
                break
        daily_rub = round(((c.get("DailyBudget") or {}).get("Amount") or 0) / 1_000_000)
        if not weekly_lim and daily_rub:
            weekly_lim = daily_rub * 7
        if state == "ON":
            cur_active_sum += weekly_lim

        ps = p_stats[cid_s]
        ts = t_stats[cid_s]
        cb = crm_by_cid[cid_s]
        leads_cnt, t1_cnt, t2_cnt, deals_cnt, rev = len(cb["leads"]), len(cb["t1"]), len(cb["t2"]), len(cb["deals"]), cb["won_rev"]
        cost_p = round(ps["cost"])
        conv_p = ps["conv"]
        cpl = round(cost_p / leads_cnt) if leads_cnt > 0 else 0
        daily_est = daily_rub or (round(weekly_lim / 7) if weekly_lim else 0)
        _clar_l = clar.lower()
        is_lim = bool(
            any(w in _clar_l for w in ("бюджет", "лимит", "средств", "огранич", "счёт", "счет", "приостановлен"))
            or (state == "ON" and daily_est > 0 and ts["cost"] >= daily_est * 0.88)
        )

        # Оценка роли кампании и веса перераспределения
        if state != "ON":
            role, role_cls, weight, reason = "off", "info", 0.0, "Кампания выключена/на паузе"
        elif rev > cost_p and rev > 0:
            role, role_cls = "scale", "success"
            weight = 5.0 + min(6.0, rev / 300_000.0) + t1_cnt * 0.8 + (1.2 if is_lim else 0.0)
            reason = "Окупается по выручке — максимум приоритета" + (" (сейчас упирается в лимит!)" if is_lim else "")
        elif t1_cnt > 0 or leads_cnt >= 2 or conv_p >= 5:
            role, role_cls = "grow" if is_lim or t1_cnt >= 2 else "keep", "success" if is_lim else "info"
            weight = 2.5 + t1_cnt * 1.1 + t2_cnt * 0.5 + conv_p * 0.25 + deals_cnt * 1.5 + (1.0 if is_lim else 0.0)
            reason = (
                f"Приносит целевые лиды (1 ур.: {t1_cnt}, конв.: {conv_p})"
                + (" и тормозится лимитом днём — стоит усилить" if is_lim else " — стабильная рабочая кампания")
            )
        elif cost_p >= 3000 and leads_cnt == 0 and (conv_p <= 1 or (cost_p >= 5000 and (cost_p / max(conv_p, 1)) >= 6000)):
            role, role_cls = "cut", "bad"
            weight = 0.15
            cpa_note = f", цена конв. {round(cost_p / max(conv_p, 1)):,} ₽".replace(",", " ") if conv_p else ""
            reason = f"Расход {cost_p:,} ₽ за {days} дн при 0 лидов CRM{cpa_note} — донор (урезать/пауза)".replace(",", " ")
        elif cost_p == 0 and weekly_lim == 0:
            role, role_cls, weight, reason = "test", "wait", 0.35, "Нет расхода и лимита — тестовый минимум"
        else:
            role, role_cls = "test", "wait"
            weight = 0.8 + conv_p * 0.3 + leads_cnt * 0.7
            reason = "Мало статистики — держим умеренный тестовый лимит"

        rows.append({
            "campaign_id": cid_s,
            "name": c.get("Name") or f"Кампания #{cid_s}",
            "state": state,
            "state_ru": ("Активна" if state == "ON" else ("Пауза" if state == "SUSPENDED" else "Выкл.")),
            "status_clarification": clar,
            "is_budget_limited": is_lim,
            "strategy_ru": STRAT_RU.get(st_code, st_code),
            "today_cost": round(ts["cost"], 1),
            "today_clicks": ts["clicks"],
            "cost_period": cost_p,
            "conv_period": conv_p,
            "leads": leads_cnt,
            "tier1": t1_cnt,
            "tier2": t2_cnt,
            "deals": deals_cnt,
            "revenue": rev,
            "cpl": cpl,
            "current_weekly": weekly_lim,
            "role": role,
            "role_cls": role_cls,
            "reason": reason,
            "_weight": weight,
        })

    pool_budget = int(target_weekly_budget) if (target_weekly_budget and int(target_weekly_budget) >= 1000) else (cur_active_sum or 32000)
    active_rows = [r for r in rows if r["state"] == "ON"]
    tot_w = sum(r["_weight"] for r in active_rows) or 1.0

    # Нормализуем недельные бюджеты под pool_budget с минимальным порогом 300 ₽/нед и округлением до 100 ₽
    allocated = 0
    for r in rows:
        if r["state"] != "ON":
            r["recommended_weekly"] = r["current_weekly"]
            r["delta_weekly"] = 0
            r["checked"] = False
            continue
        raw_rec = pool_budget * (r["_weight"] / tot_w)
        if r["role"] == "cut":
            raw_rec = min(raw_rec, 1000.0)
        rec_w = max(300, int(round(raw_rec / 100.0) * 100))
        r["recommended_weekly"] = rec_w
        allocated += rec_w

    # Подгоняем остаток к самой приоритетной активной кампании
    if active_rows and allocated != pool_budget:
        diff = pool_budget - allocated
        top_r = max(active_rows, key=lambda x: x["_weight"])
        if top_r["recommended_weekly"] + diff >= 300:
            top_r["recommended_weekly"] += diff

    est_leads_now_tot, est_leads_plan_tot = 0.0, 0.0
    est_rev_now_tot, est_rev_plan_tot = 0, 0
    savings_monthly_tot = 0
    for r in rows:
        _c_p = max(float(r.get("cost_period") or 0), 1.0)
        _w_factor = 30.0 / max(days, 1)
        _cur_m_r = round((r.get("current_weekly") or 0) * 30 / 7)
        _rec_m_r = round((r.get("recommended_weekly") or 0) * 30 / 7)
        r["current_monthly"] = _cur_m_r
        r["recommended_monthly"] = _rec_m_r
        _l_per_rub = ((r.get("leads") or 0) / _c_p) if (r.get("cost_period") or 0) >= 500 else 0.0
        _rev_per_rub = ((r.get("revenue") or 0) / _c_p) if (r.get("cost_period") or 0) >= 500 else 0.0
        _l_now = round(_cur_m_r * _l_per_rub, 1) if r["state"] == "ON" else 0.0
        _l_plan = round(_rec_m_r * _l_per_rub, 1) if r["state"] == "ON" else 0.0
        _rv_now = round(_cur_m_r * _rev_per_rub) if r["state"] == "ON" else 0
        _rv_plan = round(_rec_m_r * _rev_per_rub) if r["state"] == "ON" else 0
        r["est_leads_30d"] = _l_plan
        r["est_rev_30d"] = _rv_plan
        if r["state"] == "ON":
            r["delta_weekly"] = r["recommended_weekly"] - r["current_weekly"]
            r["checked"] = abs(r["delta_weekly"]) >= 200
            est_leads_now_tot += _l_now
            est_leads_plan_tot += _l_plan
            est_rev_now_tot += _rv_now
            est_rev_plan_tot += _rv_plan
            if r["delta_weekly"] < 0 and r["role"] == "cut":
                savings_monthly_tot += (_cur_m_r - _rec_m_r)
        if r["state"] != "ON":
            r["what_happens"] = "Кампания остановлена"
        elif r["delta_weekly"] > 0:
            r["what_happens"] = f"Усилит показы (+{round(r['delta_weekly']*30/7):,} ₽/мес)".replace(",", " ")
        elif r["delta_weekly"] < 0:
            r["what_happens"] = f"Снимет лишний расход (-{round(abs(r['delta_weekly'])*30/7):,} ₽/мес)".replace(",", " ")
        else:
            r["what_happens"] = "Сохранит текущий лимит"
        r.pop("_weight", None)

    rows.sort(key=lambda x: (0 if x["state"] == "ON" else 1, -x["revenue"], -x["tier1"], -x["cost_period"]))
    limited_cnt = sum(1 for r in active_rows if r["is_budget_limited"])
    shared_limited_cnt = sum(1 for r in active_rows if "общего сч" in (r.get("status_clarification") or "").lower())
    res = {
        "ok": True,
        "days": days,
        "date_from": df_iso,
        "date_to": today_iso,
        "current_active_weekly_sum": cur_active_sum,
        "current_active_monthly_sum": round(cur_active_sum * 30 / 7),
        "target_weekly_budget": pool_budget,
        "target_monthly_budget": round(pool_budget * 30 / 7),
        "est_leads_now_30d": round(est_leads_now_tot, 1),
        "est_leads_plan_30d": round(est_leads_plan_tot, 1),
        "est_rev_now_30d": est_rev_now_tot,
        "est_rev_plan_30d": est_rev_plan_tot,
        "savings_monthly_cuts": savings_monthly_tot,
        "active_count": len(active_rows),
        "limited_count": limited_cnt,
        "shared_limited_count": shared_limited_cnt,
        "campaigns": rows,
    }
    _ACCOUNT_BUDGET_CACHE.update({"ts": now_ts, "key": ckey, "data": res})
    return res


def apply_account_budgets(db, items: list) -> dict:
    """Массово применяет утверждённые недельные бюджеты в Яндекс.Директ API v5."""
    from app.database import DirectCampaign
    token = _direct_token()
    if not token:
        return {"ok": False, "error": "Не задан YANDEX_DIRECT_TOKEN"}
    if not items:
        return {"ok": False, "error": "Не выбрано ни одной кампании."}

    ok_list, err_list = [], []
    for it in items:
        cid_s = str(it.get("campaign_id") or "")
        if not cid_s.isdigit():
            continue
        mode = str(it.get("mode") or "budget")
        if mode == "pause":
            sp = _direct_post(token, "campaigns", "suspend", {"SelectionCriteria": {"Ids": [int(cid_s)]}})
            s_errs = [r["Errors"][0].get("Details") or r["Errors"][0].get("Message") for r in ((sp.get("result") or {}).get("SuspendResults") or []) if r.get("Errors")]
            if sp.get("error"):
                err_list.append(f"#{cid_s}: {sp['error'].get('error_detail') or sp['error'].get('error_string')}")
            elif s_errs:
                err_list.append(f"#{cid_s}: {s_errs[0]}")
            else:
                ok_list.append(f"#{cid_s} → ⏸ на паузе")
                for k in list(_AUDIT_CACHE.keys()):
                    if k.startswith(f"{cid_s}:"):
                        _AUDIT_CACHE.pop(k, None)
                try:
                    dc = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == cid_s).first()
                    if dc:
                        dc.state = "SUSPENDED"
                        db.commit()
                except Exception:
                    db.rollback()
            continue

        w_rub = int(round(float(it.get("weekly_budget_rub") or 0)))
        if w_rub < 300:
            err_list.append(f"#{cid_s}: минимум 300 ₽/нед")
            continue
        err = _apply_single_campaign_budget(token, int(cid_s), "", w_rub)
        if err:
            err_list.append(f"#{cid_s}: {err}")
        else:
            ok_list.append(f"#{cid_s} → {w_rub:,} ₽/нед".replace(",", " "))
            for k in list(_AUDIT_CACHE.keys()):
                if k.startswith(f"{cid_s}:"):
                    _AUDIT_CACHE.pop(k, None)
            try:
                db.query(CompressedSnapshot).filter(CompressedSnapshot.kind == "camp_audit_full", CompressedSnapshot.entity_id == cid_s).delete(synchronize_session=False)
                db.commit()
            except Exception:
                db.rollback()
            try:
                dc = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == cid_s).first()
                if dc:
                    dc.daily_budget = round(w_rub / 7)
                    db.commit()
            except Exception:
                db.rollback()
            try:
                _cname_b = dc.name if dc else f"#{cid_s}"
                _m_r = round(w_rub * 30 / 7)
                _save_applied_rec(db, cid_s, "budget_limit_alert", "update_campaign_budget", "Бюджет / Лимит", f"Лимит обновлён до {w_rub:,} ₽/нед (~{_m_r:,} ₽/мес) по плану ИИ".replace(",", " "), _cname_b)
                record_ai_learning_outcomes(db, cid_s, _cname_b, [
                    {"key": f"{cid_s}:acct_budget:{w_rub}", "kind": "budget_plan", "text": _cname_b, "label": 1, "weight": 1.2, "reason": f"Групповой план ИИ: {w_rub} ₽/нед"}
                ], auto_retrain=False)
            except Exception:
                pass

    _ACCOUNT_BUDGET_CACHE["data"] = None
    try:
        from app.ai_ops_bus import log_ai_operation
        log_ai_operation(
            db,
            source="ui",
            category="budget",
            action="apply_account_budgets",
            status="error" if (not ok_list and err_list) else ("warn" if err_list else "ok"),
            summary=f"Бюджеты применены: ok={len(ok_list)}, err={len(err_list)}",
            details={"ok": ok_list[:8], "err": err_list[:4]},
        )
    except Exception:
        pass
    if not ok_list and err_list:
        return {"ok": False, "error": "; ".join(err_list)}
    msg = f"Обновлены бюджеты для {len(ok_list)} кампаний: " + ", ".join(ok_list[:8])
    if err_list:
        msg += " | Ошибки: " + "; ".join(err_list[:3])
    return {"ok": True, "message": msg, "updated": len(ok_list), "errors": err_list}
