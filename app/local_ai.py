from app.direct_sanitizer import sanitize_direct_keyword, sanitize_direct_ad_fields, fix_b2b_medical_typos
from app.database import MangoCall
import re
import time
import pickle
import logging
from datetime import datetime
from collections import defaultdict

import numpy as np
from datetime import timedelta
from scipy.sparse import hstack, csr_matrix
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import GradientBoostingRegressor, ExtraTreesClassifier, VotingClassifier
from sklearn.decomposition import TruncatedSVD
from sklearn.pipeline import FeatureUnion
from sklearn.model_selection import cross_val_score, cross_val_predict, StratifiedKFold
from sklearn.metrics import balanced_accuracy_score, roc_auc_score, brier_score_loss

from app.database import (
    Event, DirectStat, DirectCampaign, CompressedSnapshot, AiFeedback,
    save_compressed_snapshot, load_compressed_snapshot,
)

logger = logging.getLogger(__name__)

_ML_CACHE = {"bundle": None, "loaded_at": 0.0}

CAMPAIGN_ALIAS_MAP = {
    "drgem": "713894067",
    "oct": "713860556",
    "sinopower_s": "709883596",
    "hrk1": "709887356",
}


def _parse_ev_dt(s: str):
    for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(str(s)[:19], fmt)
        except Exception:
            pass
    return None


def _clean_text(s: str) -> str:
    s = (s or "").lower()
    s = re.sub(r"[^a-zа-яё0-9_\-\s]", " ", s)
    return re.sub(r"\s+", " ", s).strip()



def record_ai_learning_outcomes(db, cid: str, camp_name: str, outcomes: list, auto_retrain: bool = True) -> dict:
    """Сохраняет реальные исходы ДО/ПОСЛЕ по запросам и оптимизациям в сжатый журнал ai_learning_outcomes
    и при появлении новых существенных сигналов обновляет локальную ML-модель."""
    if not outcomes:
        return {"saved": 0, "changed": 0}
    try:
        cur = load_compressed_snapshot(db, "ai_learning_outcomes", "global", "latest", as_json=True) or {}
        if not isinstance(cur, dict):
            cur = {}
    except Exception:
        cur = {}

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    changed = 0
    for it in outcomes:
        key = str(it.get("key") or "").strip()
        raw_t = str(it.get("text") or "")
        if "autotargeting" in raw_t.lower() or "автотаргетинг" in raw_t.lower():
            continue
        raw_t = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", raw_t, flags=re.I)
        txt = _clean_text(raw_t)
        if not key or len(txt) < 3:
            continue
        lbl = 1 if int(it.get("label", 0) or 0) >= 1 else 0
        wt = round(min(max(float(it.get("weight", 1.0) or 1.0), 0.25), 2.5), 2)
        prev = cur.get(key)
        entry = {
            "key": key,
            "cid": str(cid),
            "camp_name": (camp_name or "")[:120],
            "kind": str(it.get("kind") or "query_trend")[:30],
            "tag": str(it.get("tag") or "")[:60],
            "text": txt[:200],
            "label": lbl,
            "weight": wt,
            "reason": str(it.get("reason") or "")[:180],
            "cost": round(float(it.get("cost") or 0), 1),
            "conv": round(float(it.get("conv") or 0), 1),
            "delta_pct": it.get("delta_pct"),
            "updated_at": now_str,
        }
        if (not prev) or prev.get("label") != lbl or abs(float(prev.get("conv", 0)) - entry["conv"]) >= 1 or abs(float(prev.get("cost", 0)) - entry["cost"]) >= 200:
            changed += 1
        cur[key] = entry

    if len(cur) > 3000:
        sorted_items = sorted(cur.items(), key=lambda kv: (kv[1].get("updated_at") or "", kv[1].get("weight") or 1.0), reverse=True)[:3000]
        cur = dict(sorted_items)

    if changed > 0:
        try:
            save_compressed_snapshot(db, "ai_learning_outcomes", "global", "latest", cur)
            _ML_CACHE["loaded_at"] = 0.0
            if auto_retrain and changed >= 3:
                train_local_ai(db)
        except Exception as e:
            logger.debug(f"record_ai_learning_outcomes skip: {e}")

    return {"saved": len(cur), "changed": changed}


B2B_ORG_RE = re.compile(
    r"(гбуз|огбуз|фгбу|фбуз|фмба|мкдоу|ркб|црб|одб|ооо|ао|зао|нии|ржд|газпром|омтс|ип\b|больниц|клиник|поликлиник|медцентр|диспансер|мединженер|медицинск\w*\s+инженер|главврач|начмед|отдел\s+закуп|поставка|кп\b|тендер|аукцион|фз|инн\b|регистрацион\w*\s+удостоверен|коммерческ\w*\s+предложен)"
)
JUNK_LEAD_RE = re.compile(
    r"(сбросили|спам|ваканс|резюме|сотрудничеств|логистик|грузоперевоз|рассылк|рекламн|практик|аренд|ремонт\b|\bбу\b|б/у|приглашаем\s+вас\s+посетить|стенд\b|выставк|вебинар|продвижен)"
)
STRUCT_FEAT_NAMES = [
    "utm_метки", "yclid", "metrika_cid", "site_touch", "touch_mail", "touch_form",
    "рабочее_время", "выходной", "b2b_орг", "стоп_паттерн",
    "канал_495", "канал_800", "канал_sales", "форма_кп", "канал_звонок",
    "разговор_mango", "пропущен_mango", "длинный_звонок", "длина_текста",
    "вх_письмо", "длина_письма", "гос_мед_домен", "корп_почта", "беспл_почта",
    "должность_компания", "поле_коммент", "шаблон_выставка", "писем_к_лиду",
    "звонков_к_лиду", "вложения_crm",
    "есть_оборудование", "есть_регион", "запрос_сервис", "запрос_кп_покупка",
]

_RICH_CACHE = {"data": {}, "loaded_at": 0.0}


_TRANSCRIPT_CACHE = {"by_eid": {}, "by_phone10": {}, "loaded_at": 0.0}


def invalidate_rich_cache():
    _RICH_CACHE["loaded_at"] = 0.0


def invalidate_transcript_cache():
    _TRANSCRIPT_CACHE["loaded_at"] = 0.0


def _load_transcript_ctx(db, force_refresh: bool = False) -> dict:
    now = time.time()
    if (not force_refresh) and _TRANSCRIPT_CACHE["loaded_at"] > 0 and (now - _TRANSCRIPT_CACHE["loaded_at"]) < 300:
        return _TRANSCRIPT_CACHE
    if db is None:
        return _TRANSCRIPT_CACHE
    try:
        data = load_compressed_snapshot(db, "mango_call_transcripts", "global", "latest", as_json=True)
        if isinstance(data, dict):
            by_p = defaultdict(list)
            for it in data.values():
                if isinstance(it, dict) and it.get("phone10"):
                    by_p[it["phone10"]].append(it)
            _TRANSCRIPT_CACHE["by_eid"] = data
            _TRANSCRIPT_CACHE["by_phone10"] = dict(by_p)
            _TRANSCRIPT_CACHE["loaded_at"] = now
            return _TRANSCRIPT_CACHE
    except Exception:
        pass
    return _TRANSCRIPT_CACHE


def _load_rich_ctx(db, force_refresh: bool = False) -> dict:
    now = time.time()
    if (not force_refresh) and _RICH_CACHE["data"] and (now - _RICH_CACHE["loaded_at"]) < 300:
        return _RICH_CACHE["data"]
    if db is None:
        return _RICH_CACHE["data"] or {}
    try:
        data = load_compressed_snapshot(db, "bitrix_lead_rich", "global", "latest", as_json=True)
        if isinstance(data, dict):
            _RICH_CACHE["data"] = data
            _RICH_CACHE["loaded_at"] = now
            return data
    except Exception:
        pass
    return _RICH_CACHE["data"] or {}


def _extract_preconversion_features(records: list, touch_by_lid: dict = None, mango_ctx: dict = None, rich_by_lid: dict = None):
    """Двухпоточные строго доконверсионные признаки:
    - X_meta_txt: чистый заголовок, UTM, тема письма, компания, должность, домены почты
    - X_body_txt: тело входящего письма + поле COMMENTS (сжимается через SVD без раздувания переобучения)
    - X_num: 30 структурных B2B/канальных признаков."""
    touch_by_lid = touch_by_lid or {}
    rich_by_lid = rich_by_lid or {}
    mango_by_yclid = (mango_ctx or {}).get("by_yclid") or {}
    mango_by_cid = (mango_ctx or {}).get("by_cid") or {}
    mango_times = (mango_ctx or {}).get("times") or []
    mango_phone_idx = (mango_ctx or {}).get("phone_idx") or {}
    from app.bitrix_crm_sync import match_mango_for_lead, extract_structured_lead_info, _phone_last10

    X_meta, X_body, X_num = [], [], []
    for rec in records:
        lid = str(rec.get("lid") or "")
        prof = rich_by_lid.get(lid) if lid else None
        meta_parts = [
            rec.get("text") or "",
            (prof or {}).get("company") or "",
            (prof or {}).get("post") or "",
            (prof or {}).get("name") or "",
            (prof or {}).get("email_subject") or "",
            " ".join((prof or {}).get("email_domains") or []),
            (prof or {}).get("source_desc") or "",
            (prof or {}).get("call_subjects") or "",
        ]
        m = _clean_text(" ".join(x for x in meta_parts if x))
        if len(m) < 3:
            m = _clean_text(rec.get("channel") or "лид")
        from app.call_transcriber import match_transcript_for_lead, sanitize_transcript_for_ml
        tr_store_by_eid = (_TRANSCRIPT_CACHE.get("by_eid") or {}) if isinstance(_TRANSCRIPT_CACHE, dict) else {}
        tr_hit = match_transcript_for_lead(tr_store_by_eid, phones=(prof or {}).get("phones") or [], lead_dt=rec.get("dt"))
        tr_ml = sanitize_transcript_for_ml((tr_hit or {}).get("text") or "")
        body_raw = f"{(prof or {}).get('email_body') or ''} {(prof or {}).get('lead_comments') or ''} {tr_ml}".strip()
        b_txt = _clean_text(body_raw)
        full_for_re = f"{m} {b_txt}".strip()
        ch = str(rec.get("channel") or "")
        dt = rec.get("dt")
        hr = dt.hour if dt else 12
        dow = dt.weekday() if dt else 2

        ts_list = touch_by_lid.get(lid, []) if lid else []
        t_types = " ".join((getattr(t, "touch_type", "") or "") for t in ts_list).lower()

        yclid = str(rec.get("yclid") or "")
        cid = str(rec.get("client_id") or "")
        mc = mango_by_yclid.get(yclid) or mango_by_cid.get(cid)
        if not mc and dt and mango_times and ("звонок" in ch.lower()):
            for mdt, cand in mango_times:
                if abs((dt - mdt).total_seconds()) <= 180:
                    mc = cand
                    break

        m_phone = None
        if not mc and mango_phone_idx:
            phs = list((prof or {}).get("phones") or [])
            for _pm in re.findall(r"(?:\+?7|8)?[\s\-\(]*(\d{3})[\s\-\)]*(\d{3})[\s\-]*(\d{2})[\s\-]*(\d{2})", m):
                _p10 = "".join(_pm)
                if len(_p10) == 10 and _p10 not in phs:
                    phs.append(_p10)
            if phs:
                m_phone = match_mango_for_lead(phs, dt, mango_phone_idx)

        talk_sec_val = int(getattr(mc, "talk_sec", 0) or 0) if mc else (int(m_phone.get("talk_sec") or 0) if m_phone else 0)
        is_missed_val = bool(getattr(mc, "is_missed", False)) if mc else (bool(m_phone.get("is_missed")) if m_phone else False)
        talk_norm = min(talk_sec_val, 300) / 300.0 if (mc or m_phone) else 0.0
        mc_missed = 1.0 if is_missed_val else 0.0
        mc_long = 1.0 if talk_sec_val >= 45 else 0.0
        st_info = extract_structured_lead_info(m, prof=prof, mango_call=m_phone, source_id=ch, call_transcript=tr_ml)

        eb_len = int((prof or {}).get("email_body_len") or 0)
        has_eb = 1.0 if eb_len > 20 else 0.0
        eb_norm = min(eb_len, 1200) / 1200.0
        is_gov_med = 1.0 if (prof or {}).get("is_gov_med_domain") else 0.0
        is_corp = 1.0 if (prof or {}).get("is_corp_mail") else 0.0
        is_free = 1.0 if (prof or {}).get("is_free_mail") else 0.0
        has_comp_post = 1.0 if ((prof or {}).get("company") or (prof or {}).get("post")) else 0.0
        has_lead_cmt = 1.0 if (prof or {}).get("lead_comments") else 0.0
        is_exhib = 1.0 if (prof or {}).get("is_exhib_spam") else 0.0
        em_cnt = min(int((prof or {}).get("email_count") or 0), 5) / 5.0
        ca_cnt = min(int((prof or {}).get("call_count") or 0), 5) / 5.0
        has_att = 1.0 if (prof or {}).get("has_attachments") else 0.0

        feats = [
            float(bool(rec.get("has_utm"))),
            float(bool(yclid)),
            float(bool(cid)),
            float(bool(ts_list)),
            1.0 if ("copy" in t_types or "mail" in t_types) else 0.0,
            1.0 if ("form" in t_types or "lead" in t_types) else 0.0,
            1.0 if (dow < 5 and 6 <= hr <= 21) else 0.0,
            1.0 if dow >= 5 else 0.0,
            1.0 if B2B_ORG_RE.search(full_for_re) else 0.0,
            1.0 if JUNK_LEAD_RE.search(full_for_re) else 0.0,
            1.0 if "495" in ch else 0.0,
            1.0 if "8-800" in ch else 0.0,
            1.0 if "sales@" in ch else 0.0,
            1.0 if "запрос кп" in ch.lower() else 0.0,
            1.0 if ch.strip().lower() == "звонок" else 0.0,
            talk_norm,
            mc_missed,
            mc_long,
            min(len(m), 900) / 900.0,
            has_eb,
            eb_norm,
            is_gov_med,
            is_corp,
            is_free,
            has_comp_post,
            has_lead_cmt,
            is_exhib,
            em_cnt,
            ca_cnt,
            has_att,
            1.0 if st_info.get("equipment") else 0.0,
            1.0 if st_info.get("region") else 0.0,
            1.0 if "Сервис" in (st_info.get("intent") or "") else 0.0,
            1.0 if ("Покупка" in (st_info.get("intent") or "") or "Тендер" in (st_info.get("intent") or "")) else 0.0,
        ]
        X_meta.append(m)
        X_body.append(b_txt if b_txt else "пусто")
        X_num.append(feats)
    return X_meta, X_body, np.array(X_num, dtype=np.float32)


def _load_mango_touch_ctx(db):
    from app.database import SiteTouch
    touch_by_lid = defaultdict(list)
    try:
        for t in db.query(SiteTouch).all():
            if t.matched_lead_id:
                touch_by_lid[str(t.matched_lead_id)].append(t)
    except Exception:
        pass
    mango_by_yclid, mango_by_cid, mango_times = {}, {}, []
    try:
        for mc in db.query(MangoCall).all():
            if mc.ym_client_id:
                mango_by_cid[str(mc.ym_client_id)] = mc
            if mc.yclid:
                mango_by_yclid[str(mc.yclid)] = mc
            if mc.call_time:
                mango_times.append((mc.call_time + timedelta(hours=3), mc))
    except Exception:
        pass
    phone_idx = {}
    try:
        pi = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True)
        if isinstance(pi, dict):
            phone_idx = pi
    except Exception:
        pass
    _load_transcript_ctx(db, force_refresh=True)
    return touch_by_lid, {"by_yclid": mango_by_yclid, "by_cid": mango_by_cid, "times": mango_times, "phone_idx": phone_idx}


def train_local_ai(db, allow_rollback: bool = True) -> dict:
    """Обучает двухконтурную ML-систему без утечки будущего и переобучения:
    1) Query Scorer (clf_pipeline): чистая семантика запросов Директа + исходы ДО/ПОСЛЕ.
    2) Lead Champion (lead_pipeline): турнир моделей строго по первичным признакам лида до Сделки,
       с контролем Overfit Gap, калибровкой порога на OOF, проверкой на будущих 20% лидов и откатом при деградации.
    3) Daily Conversion Regressor (reg_model): GradientBoosting по дневной статистике Директа."""
    t0 = time.time()
    touch_by_lid, mango_ctx = _load_mango_touch_ctx(db)
    rich_by_lid = _load_rich_ctx(db, force_refresh=True)

    events = db.query(Event).all()
    by_lead = defaultdict(lambda: {
        "lid": "", "lead_texts": [], "query_texts": [], "label": None, "date": "", "camp": "",
        "channel": "", "has_utm": False, "yclid": "", "client_id": "", "dt": None, "is_lead_row": False,
    })
    for ev in events:
        lid = str(ev.lead_id or (ev.entity_id if ev.entity_type == "Лид" else "") or "").strip()
        if not lid:
            continue
        d = by_lead[lid]
        d["lid"] = lid
        if ev.entity_type == "Лид":
            d["is_lead_row"] = True
            txt = " ".join(p for p in [ev.title or "", ev.utm_term or "", ev.utm_campaign or "", ev.entry_channel or "", ev.utm_source or "", ev.utm_medium or ""] if p)
            d["lead_texts"].append(txt)
            _raw_ut = str(ev.utm_term or "")
            if "autotargeting" in _raw_ut.lower() or "автотаргетинг" in _raw_ut.lower():
                _raw_ut = ""
            _raw_ut = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", _raw_ut, flags=re.I).strip()
            if _raw_ut:
                d["query_texts"].append(_raw_ut)
        if ev.utm_campaign and not d["camp"]:
            d["camp"] = ev.utm_campaign
        if ev.entry_channel and not d["channel"]:
            d["channel"] = ev.entry_channel
        if ev.utm_campaign or ev.utm_term:
            d["has_utm"] = True
        if ev.yclid and not d["yclid"]:
            d["yclid"] = ev.yclid
        if ev.client_id and not d["client_id"]:
            d["client_id"] = ev.client_id
        dt = _parse_ev_dt(ev.time)
        if dt:
            if not d["dt"]:
                d["dt"] = dt
            if not d["date"]:
                d["date"] = dt.strftime("%Y-%m-%d")
            if not d.get("_max_dt") or dt > d["_max_dt"]:
                d["_max_dt"] = dt

        tier = (ev.lead_tier or "").lower()
        st = (ev.status or "").lower()
        _v2_dt = datetime(2026, 12, 7, 0, 0, 0)
        is_deal_amt = (ev.entity_type == "Сделка" and int(ev.amount or 0) > 0)
        if "1 ур" in tier or "2 ур" in tier or "целев" in st or "торгу" in st:
            d["_has_tier"] = True
        if dt and dt < _v2_dt and (any(x in st for x in ("целев", "торгу", "uc_target", "uc_trader", "converted", "качественный (сделка)")) or is_deal_amt):
            d["_has_old_tier"] = True
        if st in ("в работе", "in_process", "качественный (сделка)", "converted", "обработан") or is_deal_amt:
            d["_has_work"] = True
        if is_deal_amt:
            d["_has_deal_amt"] = True
        if "некачеств" in st or "брак" in st or "провалена" in st or "отказ" in st:
            d["_has_bad"] = True

    _v2_dt_all = datetime(2026, 12, 7, 0, 0, 0)
    for _d_lbl in by_lead.values():
        if _d_lbl.get("_has_deal_amt"):
            _d_lbl["label"] = 1
        elif _d_lbl.get("_has_tier"):
            is_pre_v2 = _d_lbl.get("_has_old_tier") or (_d_lbl.get("_max_dt") and _d_lbl["_max_dt"] < _v2_dt_all)
            if is_pre_v2 or _d_lbl.get("_has_work"):
                _d_lbl["label"] = 1
            elif _d_lbl.get("_has_bad"):
                _d_lbl["label"] = 0
        elif _d_lbl.get("_has_bad"):
            _d_lbl["label"] = 0

    good_leads_by_dc = defaultdict(int)
    total_leads_by_dc = defaultdict(int)
    lead_records = []
    X_q_txt, y_q_cls, w_q = [], [], []

    for lid, info in by_lead.items():
        if info["date"] and info["camp"]:
            total_leads_by_dc[(info["date"], info["camp"].strip().lower())] += 1
            if info["label"] == 1:
                good_leads_by_dc[(info["date"], info["camp"].strip().lower())] += 1
        if info["label"] is None:
            continue
        raw_ltxt = " ".join(info["lead_texts"]).strip()
        prof_txt = (rich_by_lid.get(lid) or {}).get("rich_text") or ""
        if info["is_lead_row"] and len(_clean_text(f"{raw_ltxt} {prof_txt}")) >= 3:
            lead_records.append({
                "lid": lid,
                "text": raw_ltxt,
                "channel": info["channel"],
                "has_utm": info["has_utm"],
                "yclid": info["yclid"],
                "client_id": info["client_id"],
                "dt": info["dt"],
                "label": info["label"],
            })
        q_clean = _clean_text(" ".join(dict.fromkeys(info["query_texts"])))
        if len(q_clean) >= 3:
            X_q_txt.append(q_clean)
            y_q_cls.append(info["label"])
            if info["label"] == 1:
                _q_wt = 2.6 if info.get("_has_deal_amt") else (1.8 if info.get("_has_tier") else 1.4)
            else:
                _q_wt = 0.45
            w_q.append(_q_wt)

    crm_q_n = len(X_q_txt)
    outcomes_map = {}
    try:
        loaded_out = load_compressed_snapshot(db, "ai_learning_outcomes", "global", "latest", as_json=True)
        if isinstance(loaded_out, dict):
            outcomes_map = loaded_out
    except Exception:
        outcomes_map = {}

    outcomes_improved_q, outcomes_worsened_q = [], []
    outcomes_improved_recs, outcomes_worsened_recs = [], []
    rec_outcome_scores = defaultdict(float)

    _active_cids = set()
    try:
        _active_cids = {str(dc.campaign_id) for dc in db.query(DirectCampaign).all() if (dc.state or "").upper() == "ON"}
    except Exception:
        _active_cids = set()

    for ok, ov in outcomes_map.items():
        if not isinstance(ov, dict):
            continue
        kind = ov.get("kind") or ""
        if kind in ("advisor_op", "budget_plan"):
            continue
        lbl = 1 if int(ov.get("label", 0) or 0) >= 1 else 0
        _ov_cid = str(ov.get("cid") or str(ok).split(":")[0] or "")
        _raw_ov_t = str(ov.get("text") or "")
        if _raw_ov_t.strip().lower() == "none" or "device_modifiers none" in _raw_ov_t.lower():
            continue
        if kind in ("query_win", "query_waste", "query_trend"):
            if _active_cids and _ov_cid and _ov_cid not in _active_cids:
                continue
            if "autotargeting" in _raw_ov_t.lower() or "автотаргетинг" in _raw_ov_t.lower():
                continue
            _raw_ov_t = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", _raw_ov_t, flags=re.I).strip()
            _rsn = (ov.get("reason") or "").lower()
            if kind == "query_waste" and float(ov.get("cost") or 0) < 1500 and not any(jw in _raw_ov_t.lower() for jw in ("авито", "б у", "бу ", "ремонт", "ваканс", "инструкц", "бесплатн", "отзыв", "диабет", "шприц", "домашн")):
                continue
        txt = _clean_text(f"{_raw_ov_t} {ov.get('camp_name', '')}")
        wt = min(max(float(ov.get("weight", 1.0) or 1.0), 0.25), 2.5)
        if kind == "query_waste":
            wt = min(wt, 0.7)
        if kind in ("query_win", "query_waste", "query_trend") and len(txt) >= 3:
            X_q_txt.append(txt)
            y_q_cls.append(lbl)
            w_q.append(wt)
            short_q = (ov.get("text") or "").strip()
            if short_q:
                if lbl == 1:
                    outcomes_improved_q.append({"query": short_q, "reason": ov.get("reason") or "", "conv": ov.get("conv", 0)})
                else:
                    outcomes_worsened_q.append({"query": short_q, "reason": ov.get("reason") or "", "cost": ov.get("cost", 0)})
        elif kind == "rec_outcome":
            rtag = ov.get("tag") or "general"
            rec_outcome_scores[rtag] += (1.5 if lbl == 1 else -1.5)
            item_r = {"tag": rtag, "text": ov.get("text") or "", "reason": ov.get("reason") or ""}
            if lbl == 1:
                outcomes_improved_recs.append(item_r)
            else:
                outcomes_worsened_recs.append(item_r)

    try:
        for _mc in db.query(MangoCall).filter(MangoCall.is_target == 1).limit(500).all():
            if not (_mc.utm_term or "").strip():
                continue
            _mtxt = _clean_text(" ".join([_mc.utm_term or "", _mc.utm_campaign or ""]))
            if len(_mtxt) >= 3:
                X_q_txt.append(_mtxt)
                y_q_cls.append(1)
                w_q.append(1.1)
    except Exception:
        pass

    try:
        seen_cat = set()
        _snaps = db.query(CompressedSnapshot).filter(
            CompressedSnapshot.kind == "camp_audit_full"
        ).order_by(CompressedSnapshot.updated_at.desc()).all()
        _latest_by_cid = {}
        for _cs in _snaps:
            _eid = str(_cs.entity_id or "")
            if _active_cids and _eid not in _active_cids:
                continue
            if _eid not in _latest_by_cid:
                _latest_by_cid[_eid] = _cs.date_key
        for _eid, _dk in _latest_by_cid.items():
            _audit_obj = load_compressed_snapshot(db, "camp_audit_full", _eid, _dk, as_json=True) or {}
            _cname = str(_audit_obj.get("name") or "")
            _kw_rows = _audit_obj.get("keywords_catalog") or []
            _added_cid = 0
            for _kw in _kw_rows:
                if _kw.get("is_autotarget") or str(_kw.get("status") or "").upper() == "SUSPENDED":
                    continue
                if int(_kw.get("crm_junk") or 0) > 0:
                    continue
                _raw_kw = re.sub(r"(?:^|\s)-[a-zа-яё0-9\-]+", " ", str(_kw.get("text") or ""), flags=re.I).strip()
                _ckw = _clean_text(f"{_raw_kw} {_cname}")
                if len(_ckw) >= 3 and (_eid, _raw_kw.lower()) not in seen_cat and _added_cid < 180:
                    seen_cat.add((_eid, _raw_kw.lower()))
                    _has_res = (int(_kw.get("conversions") or 0) > 0 or int(_kw.get("crm_leads") or 0) > 0)
                    X_q_txt.append(_ckw)
                    y_q_cls.append(1)
                    w_q.append(1.4 if _has_res else 0.55)
                    _added_cid += 1
    except Exception:
        pass

    _NEG_BENCH = [
        "вакансии медтехник москва",
        "работа инженером медтехники вакансии",
        "резюме сервис инженер медоборудования",
        "зарплата медтехник обучение подработка",
        "купить авторефрактометр б у авито",
        "узи аппарат б у недорого авито",
        "ремонт авторефрактометра б у",
        "ремонт своими руками схема мануал",
        "инструкция пользователя скачать pdf бесплатно",
        "код ошибки инструкция форум отзывы",
        "реферат курсовая медицинское оборудование",
        "сервис центр висман горячая линия",
        "котел viessmann официальный сервис телефон",
        "горячая линия поддержки ремонт бытовой техники",
        "сервис центр пылесосы бош холодильник клининг",
        "тонометр omron на запястье домашний",
        "глюкометр тест полоски диабет аптека шприц ручка",
        "кровать армед рс 301 с туалетом для дома",
        "инвалидная коляска микролайф армед прокат",
        "кушетка косметологическая для парикмахерской недорого",
        "массажер для лица бытовой домашний озон",
        "ветеринарный аппарат узи для животных цена",
        "DemoMed отзывы сотрудников вакансии",
    ]
    for _nb in _NEG_BENCH:
        X_q_txt.append(_clean_text(_nb))
        y_q_cls.append(0)
        w_q.append(1.35)

    # --- Контур А: Семантический скорер запросов Директа (clf_pipeline) ---
    clf_pipeline = None
    query_cv_acc = 0.0
    top_good_tokens, top_bad_tokens = [], []
    if len(X_q_txt) >= 20 and len(set(y_q_cls)) == 2:
        SOFT_NOISE = ["600", "260", "24", "72", "ru", "com", "med", "alliance"]
        q_vec = FeatureUnion([
            ("w", TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=5000, sublinear_tf=True, stop_words=SOFT_NOISE)),
            ("c", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), min_df=3, max_features=8000, sublinear_tf=True)),
        ])
        X_q_mat = q_vec.fit_transform(X_q_txt)
        q_clf = LogisticRegression(C=0.55, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)
        try:
            k_q = min(5, min(y_q_cls[:crm_q_n].count(0), y_q_cls[:crm_q_n].count(1))) if crm_q_n >= 20 else min(5, min(y_q_cls.count(0), y_q_cls.count(1)))
            if k_q >= 2:
                skf_q = StratifiedKFold(n_splits=k_q, shuffle=True, random_state=42)
                if crm_q_n >= 20 and len(set(y_q_cls[:crm_q_n])) == 2:
                    query_cv_acc = round(float(np.mean(cross_val_score(q_clf, X_q_mat[:crm_q_n], y_q_cls[:crm_q_n], cv=skf_q, scoring="balanced_accuracy"))) * 100, 1)
                else:
                    query_cv_acc = round(float(np.mean(cross_val_score(q_clf, X_q_mat, y_q_cls, cv=skf_q, scoring="balanced_accuracy"))) * 100, 1)
        except Exception:
            query_cv_acc = 0.0
        q_clf.fit(X_q_mat, y_q_cls, sample_weight=np.array(w_q, dtype=np.float32))
        if not query_cv_acc:
            query_cv_acc = round(float(q_clf.score(X_q_mat, y_q_cls)) * 100, 1)
        clf_pipeline = (q_vec, q_clf)

    # --- Контур Б: Турнир моделей лидов (lead_pipeline) без утечки сделок и с анти-переобучением ---
    lead_records.sort(key=lambda r: r["dt"] or datetime(2020, 1, 1))
    lead_pipeline = None
    clf_accuracy = query_cv_acc
    oof_auc = 0.0
    temporal_acc = 0.0
    temporal_auc = 0.0
    overfit_gap = 0.0
    champion_name = "SPV-AI Query"
    best_threshold = 0.50
    tournament_rows = []
    brier = 0.0

    y_lead_list = [r["label"] for r in lead_records]
    body_vec = None
    body_svd = None
    if len(lead_records) >= 30 and len(set(y_lead_list)) == 2 and min(y_lead_list.count(0), y_lead_list.count(1)) >= 6:
        X_l_meta, X_l_body, X_l_num = _extract_preconversion_features(lead_records, touch_by_lid=touch_by_lid, mango_ctx=mango_ctx, rich_by_lid=rich_by_lid)
        y_l = np.array(y_lead_list, dtype=np.int32)
        n_l = len(y_l)
        # Плавные веса по времени (свежие лиды важнее на фоне сдвига конверсии 6% -> 22%)
        recency_w = np.linspace(0.60, 1.45, n_l, dtype=np.float32)

        SOFT_NOISE = ["600", "260", "24", "72", "ru", "com", "med", "alliance", "добрый", "день", "здравствуйте", "пожалуйста", "спасибо", "уважением", "пусто"]
        l_vec = FeatureUnion([
            ("w", TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=5000, sublinear_tf=True, stop_words=SOFT_NOISE)),
            ("c", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), min_df=4, max_features=8000, sublinear_tf=True)),
        ])
        X_meta_mat = l_vec.fit_transform(X_l_meta)

        body_vec = TfidfVectorizer(ngram_range=(1, 2), min_df=5, max_features=1400, sublinear_tf=True, stop_words=SOFT_NOISE)
        X_body_raw = body_vec.fit_transform(X_l_body)
        n_svd = min(32, max(2, X_body_raw.shape[1] - 1), max(2, n_l - 2))
        body_svd = TruncatedSVD(n_components=n_svd, random_state=42)
        X_body_dense = body_svd.fit_transform(X_body_raw) * 0.65

        X_l_sp = hstack([X_meta_mat, csr_matrix(X_body_dense), csr_matrix(X_l_num)]).tocsr()

        k_l = min(5, int(min(np.sum(y_l == 0), np.sum(y_l == 1))))
        skf_l = StratifiedKFold(n_splits=k_l, shuffle=True, random_state=42)
        split_idx = int(n_l * 0.8)
        can_temporal = (n_l - split_idx) >= 30 and len(set(y_l[split_idx:].tolist())) == 2 and len(set(y_l[:split_idx].tolist())) == 2

        candidates = [
            ("SPV-AI Strict (C=0.15)", LogisticRegression(C=0.15, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)),
            ("SPV-AI Reg (C=0.25)", LogisticRegression(C=0.25, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)),
            ("SPV-AI Bal (C=0.45)", LogisticRegression(C=0.45, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)),
            ("SPV-AI Rich (C=0.70)", LogisticRegression(C=0.70, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)),
            ("SPV-AI ExtraTrees (d=12)", ExtraTreesClassifier(n_estimators=100, max_depth=12, min_samples_leaf=5, class_weight="balanced", random_state=42, n_jobs=1)),
            ("SPV-AI Blend (LR+ET)", VotingClassifier([
                ("lr", LogisticRegression(C=0.35, solver="liblinear", class_weight="balanced", max_iter=600, random_state=42)),
                ("et", ExtraTreesClassifier(n_estimators=100, max_depth=12, min_samples_leaf=5, class_weight="balanced", random_state=42, n_jobs=1)),
            ], voting="soft", weights=[2.0, 1.0])),
        ]

        best_score_obj = -1e9
        best_cand = None

        for cname, cmdl in candidates:
            try:
                oof_pb = cross_val_predict(cmdl, X_l_sp, y_l, cv=skf_l, method="predict_proba")[:, 1]
                c_auc = round(float(roc_auc_score(y_l, oof_pb)) * 100, 1)
                c_brier = round(float(brier_score_loss(y_l, oof_pb)), 4)

                # Калибровка порога строго на OOF-вероятностях
                th_grid = np.linspace(0.26, 0.66, 41)
                c_th, c_oof_ba = max(
                    ((float(t), float(balanced_accuracy_score(y_l, (oof_pb >= t).astype(int)))) for t in th_grid),
                    key=lambda kv: kv[1],
                )
                c_oof_pct = round(c_oof_ba * 100, 1)

                # Временной экзамен на последних 20% «будущих» лидов
                c_temp_acc = c_oof_pct
                c_temp_auc = c_auc
                if can_temporal:
                    from sklearn.base import clone
                    t_mdl = clone(cmdl)
                    try:
                        t_mdl.fit(X_l_sp[:split_idx], y_l[:split_idx], sample_weight=recency_w[:split_idx])
                    except TypeError:
                        t_mdl.fit(X_l_sp[:split_idx], y_l[:split_idx])
                    te_pb = t_mdl.predict_proba(X_l_sp[split_idx:])[:, 1]
                    c_temp_auc = round(float(roc_auc_score(y_l[split_idx:], te_pb)) * 100, 1)
                    c_temp_acc = round(float(balanced_accuracy_score(y_l[split_idx:], (te_pb >= c_th).astype(int))) * 100, 1)

                # Финальный fit + проверка зазора переобучения (Train - OOF)
                from sklearn.base import clone
                f_mdl = clone(cmdl)
                try:
                    f_mdl.fit(X_l_sp, y_l, sample_weight=recency_w)
                except TypeError:
                    f_mdl.fit(X_l_sp, y_l)
                tr_pb = f_mdl.predict_proba(X_l_sp)[:, 1]
                tr_pct = round(float(balanced_accuracy_score(y_l, (tr_pb >= c_th).astype(int))) * 100, 1)
                c_gap = round(max(0.0, tr_pct - c_oof_pct), 1)

                # Интегральный балл выбора чемпиона со штрафом за переобучение
                overfit_pen = max(0.0, c_gap - 9.5) * 1.4 + (15.0 if c_gap > 14.0 else 0.0)
                gen_score = 0.55 * c_oof_pct + 0.25 * c_temp_acc + 0.20 * c_auc - overfit_pen

                row_t = {
                    "name": cname,
                    "oof_acc": c_oof_pct,
                    "temporal_acc": c_temp_acc,
                    "oof_auc": c_auc,
                    "temporal_auc": c_temp_auc,
                    "train_acc": tr_pct,
                    "overfit_gap": c_gap,
                    "threshold": round(c_th, 2),
                    "brier": c_brier,
                    "rejected": c_gap > 14.0,
                    "gen_score": round(gen_score, 2),
                }
                tournament_rows.append(row_t)

                if gen_score > best_score_obj:
                    best_score_obj = gen_score
                    best_cand = (row_t, f_mdl)
            except Exception as ex:
                logger.debug(f"candidate {cname} err: {ex}")

        if best_cand:
            win_meta, win_mdl = best_cand
            champion_name = win_meta["name"]
            clf_accuracy = win_meta["oof_acc"]
            oof_auc = win_meta["oof_auc"]
            temporal_acc = win_meta["temporal_acc"]
            temporal_auc = win_meta["temporal_auc"]
            overfit_gap = win_meta["overfit_gap"]
            best_threshold = win_meta["threshold"]
            brier = win_meta["brier"]
            lead_pipeline = {
                "vec": l_vec,
                "body_vec": body_vec,
                "body_svd": body_svd,
                "clf": win_mdl,
                "threshold": best_threshold,
                "model_name": champion_name,
            }

    # Основные слова для Директа берём из семантического скорера запросов (clf_pipeline), чтобы не мешать туда признаки CRM-звонков
    if clf_pipeline is not None:
        try:
            q_vec, q_clf = clf_pipeline
            fnames = list(q_vec.get_feature_names_out())
            coefs = q_clf.coef_[0]
            _junk_toks = {"канал_495", "канал_800", "канал_sales", "канал_звонок", "длина_текста", "длинный_звонок", "стоп_паттерн", "touch_mail", "звонок", "sales", "без названия", "без"}
            w_idx = [i for i, fn in enumerate(fnames) if str(fn).startswith("w__") and str(fn).replace("w__", "", 1) not in _junk_toks]
            top_good_tokens = [{"word": str(fnames[i]).replace("w__", "", 1), "weight": round(float(coefs[i]), 2)} for i in sorted([i for i in w_idx if coefs[i] > 0.1], key=lambda i: -coefs[i])[:12]]
            top_bad_tokens = [{"word": str(fnames[i]).replace("w__", "", 1), "weight": round(float(coefs[i]), 2)} for i in sorted([i for i in w_idx if coefs[i] < -0.1], key=lambda i: coefs[i])[:12]]
        except Exception:
            pass

    # 2. Регрессор прогноза конверсий по дневной статистике Директа + CRM
    stats = db.query(DirectStat).all()
    X_reg, y_reg = [], []
    camp_daily_baseline = defaultdict(lambda: {"days": 0, "cost": 0.0, "clicks": 0, "impr": 0, "conv": 0.0})

    for st in stats:
        cid = str(st.campaign_id)
        cost = float(st.cost or 0)
        clicks = int(st.clicks or 0)
        impr = int(st.impressions or 0)
        conv = float(st.conversions or 0)
        br = float(st.bounce_rate or 0)
        ctr = (clicks / impr * 100.0) if impr > 0 else 0.0
        cpc = (cost / clicks) if clicks > 0 else 0.0
        try:
            dt = datetime.strptime(st.date, "%Y-%m-%d")
            dow = dt.weekday()
            month = dt.month
        except Exception:
            dow, month = 2, 6

        camp_daily_baseline[cid]["days"] += 1
        camp_daily_baseline[cid]["cost"] += cost
        camp_daily_baseline[cid]["clicks"] += clicks
        camp_daily_baseline[cid]["impr"] += impr
        camp_daily_baseline[cid]["conv"] += conv

        if clicks > 0 or cost > 0:
            cid_num = int(cid) % 10000 if cid.isdigit() else 0
            X_reg.append([cost, clicks, impr, ctr, cpc, br, dow, month, cid_num])
            y_reg.append(conv)

    reg_model = None
    reg_r2 = 0.0
    reg_importances = {}
    if len(X_reg) >= 30:
        X_arr = np.array(X_reg, dtype=np.float32)
        y_arr = np.array(y_reg, dtype=np.float32)
        reg = GradientBoostingRegressor(n_estimators=90, max_depth=3, learning_rate=0.07, random_state=42)
        reg.fit(X_arr, y_arr)
        reg_model = reg
        try:
            reg_r2 = round(float(reg.score(X_arr, y_arr)) * 100, 1)
        except Exception:
            reg_r2 = 0.0
        feat_names = ["Расход", "Клики", "Показы", "CTR", "CPC", "Отказы%", "ДеньНедели", "Месяц", "Кампания"]
        reg_importances = {
            fn: round(float(imp) * 100, 1)
            for fn, imp in sorted(zip(feat_names, reg.feature_importances_), key=lambda x: -x[1])[:5]
        }

    # 3. Учёт обратной связи пользователя и исходов ДО/ПОСЛЕ
    fb_rows = db.query(AiFeedback).all()
    tag_scores = defaultdict(float)
    for f in fb_rows:
        rt = str(f.rec_tag or "").strip()
        if not rt or rt.lower() == "none" or " none" in rt.lower() or len(rt) > 36:
            continue
        tag_scores[rt] += float(f.vote or 0)
    for rt, sc in rec_outcome_scores.items():
        rt_s = str(rt or "").strip()
        if not rt_s or rt_s.lower() == "none" or " none" in rt_s.lower() or len(rt_s) > 36:
            continue
        tag_scores[rt_s] += sc
    tag_weights = {t: round(max(0.4, min(1.9, 1.0 + s * 0.12)), 2) for t, s in tag_scores.items()}

    audit_snaps_count = db.query(CompressedSnapshot).filter(CompressedSnapshot.kind == "camp_audit").count()

    outcomes_summary = {
        "total": len(outcomes_map),
        "improved_queries": len(outcomes_improved_q),
        "worsened_queries": len(outcomes_worsened_q),
        "improved_recs": len(outcomes_improved_recs),
        "worsened_recs": len(outcomes_worsened_recs),
        "improved_total": len(outcomes_improved_q) + len(outcomes_improved_recs),
        "worsened_total": len(outcomes_worsened_q) + len(outcomes_worsened_recs),
        "top_improved": outcomes_improved_q[:6],
        "top_worsened": [w for w in outcomes_worsened_q if (w.get("query") or "").lower() not in {(g.get("query") or "").lower() for g in outcomes_improved_q[:6]}][:6],
        "recent_rec_lessons": (outcomes_improved_recs[:3] + outcomes_worsened_recs[:3]),
    }

    bundle = {
        "trained_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
        "train_sec": round(time.time() - t0, 2),
        "samples_leads": len(lead_records) if lead_records else len(X_q_txt),
        "samples_good": int(sum(y_lead_list)) if lead_records else int(sum(y_q_cls)),
        "samples_bad": int(len(y_lead_list) - sum(y_lead_list)) if lead_records else int(len(y_q_cls) - sum(y_q_cls)),
        "samples_queries": len(X_q_txt),
        "samples_daily_stats": len(X_reg),
        "rich_leads_used": sum(1 for r in lead_records if r["lid"] in rich_by_lid),
        "audit_snapshots": audit_snaps_count,
        "feedback_count": len(fb_rows),
        "outcomes_summary": outcomes_summary,
        "clf_accuracy": clf_accuracy,
        "query_cv_acc": query_cv_acc,
        "oof_auc": oof_auc,
        "temporal_acc": temporal_acc,
        "temporal_auc": temporal_auc,
        "overfit_gap": overfit_gap,
        "threshold": best_threshold,
        "brier_score": brier,
        "champion": champion_name,
        "tournament": tournament_rows,
        "reg_r2": reg_r2,
        "reg_importances": reg_importances,
        "top_good_tokens": top_good_tokens,
        "top_bad_tokens": top_bad_tokens,
        "tag_weights": tag_weights,
        "clf_pipeline": clf_pipeline,
        "lead_pipeline": lead_pipeline,
        "reg_model": reg_model,
        "rollback_rejected": False,
    }

    # Защита от деградации/переобучения при автопереобучении: проверяем предыдущего чемпиона
    if allow_rollback and lead_pipeline is not None:
        try:
            prev_raw = load_compressed_snapshot(db, "ml_bundle", "global", "latest", as_json=False)
            prev_b = pickle.loads(prev_raw) if prev_raw else None
            if isinstance(prev_b, dict) and prev_b.get("lead_pipeline") and prev_b.get("clf_accuracy"):
                prev_acc = float(prev_b.get("clf_accuracy") or 0)
                if (overfit_gap > 15.0) or (clf_accuracy + 3.5 < prev_acc and abs(bundle["samples_leads"] - int(prev_b.get("samples_leads") or 0)) < 25):
                    prev_b["rollback_rejected"] = True
                    prev_b["rollback_reason"] = f"Новая модель ({clf_accuracy}%, gap={overfit_gap}%) уступила текущему чемпиону ({prev_acc}%)."
                    _ML_CACHE["bundle"] = prev_b
                    _ML_CACHE["loaded_at"] = time.time()
                    return get_ml_public_status(prev_b)
        except Exception:
            pass

    save_compressed_snapshot(db, "ml_bundle", "global", "latest", pickle.dumps(bundle, protocol=pickle.HIGHEST_PROTOCOL))
    _ML_CACHE["bundle"] = bundle
    _ML_CACHE["loaded_at"] = time.time()
    return get_ml_public_status(bundle)


def get_ml_bundle(db=None):
    now = time.time()
    if _ML_CACHE["bundle"] is not None and (now - _ML_CACHE["loaded_at"]) < 1800:
        return _ML_CACHE["bundle"]
    if db is not None:
        raw = load_compressed_snapshot(db, "ml_bundle", "global", "latest", as_json=False)
        if raw:
            try:
                b = pickle.loads(raw)
                _ML_CACHE["bundle"] = b
                _ML_CACHE["loaded_at"] = now
                return b
            except Exception:
                pass
        return train_and_return_bundle(db)
    return None


def train_and_return_bundle(db):
    train_local_ai(db)
    return _ML_CACHE["bundle"]


def get_ml_public_status(bundle: dict) -> dict:
    if hasattr(bundle, "query"):
        bundle = get_ml_bundle(bundle)
    if not bundle or not isinstance(bundle, dict):
        return {"ready": False, "trained_at": "-", "samples_leads": 0, "samples_daily_stats": 0}
    return {
        "ready": True,
        "trained_at": bundle.get("trained_at", "-"),
        "train_sec": bundle.get("train_sec", 0),
        "samples_leads": bundle.get("samples_leads", 0),
        "samples_good": bundle.get("samples_good", 0),
        "samples_bad": bundle.get("samples_bad", 0),
        "samples_queries": bundle.get("samples_queries", 0),
        "samples_daily_stats": bundle.get("samples_daily_stats", 0),
        "rich_leads_used": bundle.get("rich_leads_used", 0),
        "audit_snapshots": bundle.get("audit_snapshots", 0),
        "feedback_count": bundle.get("feedback_count", 0),
        "outcomes_summary": bundle.get("outcomes_summary") or {"total": 0, "improved_total": 0, "worsened_total": 0},
        "clf_accuracy": bundle.get("clf_accuracy", 0.0),
        "query_cv_acc": bundle.get("query_cv_acc", 0.0),
        "oof_auc": bundle.get("oof_auc", 0.0),
        "temporal_acc": bundle.get("temporal_acc", 0.0),
        "temporal_auc": bundle.get("temporal_auc", 0.0),
        "overfit_gap": bundle.get("overfit_gap", 0.0),
        "threshold": bundle.get("threshold", 0.5),
        "model_brand": "SPV-AI",
        "champion": bundle.get("champion", "SPV-AI"),
        "tournament": bundle.get("tournament", []),
        "rollback_rejected": bool(bundle.get("rollback_rejected")),
        "rollback_reason": bundle.get("rollback_reason", ""),
        "reg_r2": bundle.get("reg_r2", 0.0),
        "reg_importances": bundle.get("reg_importances", {}),
        "top_good_tokens": bundle.get("top_good_tokens", [])[:8],
        "top_bad_tokens": bundle.get("top_bad_tokens", [])[:8],
        "tag_weights": bundle.get("tag_weights", {}),
    }


def predict_lead_records_with_ai(db, bundle: dict, records: list) -> list:
    """Единый предконверсионный скоринг списка записей лидов для самопроверки и журнала прогнозов."""
    if not records:
        return []
    lpipe = (bundle or {}).get("lead_pipeline")
    if lpipe and isinstance(lpipe, dict):
        touch_by_lid, mango_ctx = _load_mango_touch_ctx(db)
        rich_by_lid = _load_rich_ctx(db)
        _load_transcript_ctx(db)
        X_meta, X_body, X_num = _extract_preconversion_features(records, touch_by_lid=touch_by_lid, mango_ctx=mango_ctx, rich_by_lid=rich_by_lid)
        vec, clf = lpipe["vec"], lpipe["clf"]
        b_vec, b_svd = lpipe.get("body_vec"), lpipe.get("body_svd")
        th = float(lpipe.get("threshold") or 0.50)
        parts = [vec.transform(X_meta)]
        if b_vec is not None and b_svd is not None:
            parts.append(csr_matrix(b_svd.transform(b_vec.transform(X_body)) * 0.65))
        parts.append(csr_matrix(X_num))
        X_sp = hstack(parts).tocsr()
        probs = clf.predict_proba(X_sp)[:, 1]
        return [{"prob": float(p), "pred": 1 if float(p) >= th else 0, "threshold": th} for p in probs]
    cpipe = (bundle or {}).get("clf_pipeline")
    if cpipe:
        vec, clf = cpipe
        probs = clf.predict_proba(vec.transform([_clean_text(r.get("text") or "") for r in records]))[:, 1]
        return [{"prob": float(p), "pred": 1 if float(p) >= 0.5 else 0, "threshold": 0.5} for p in probs]
    return [{"prob": 0.5, "pred": 0, "threshold": 0.5} for _ in records]


def verify_ai_predictions_and_evolve(db, auto_retrain: bool = True) -> dict:
    """Замкнутая самопроверка ИИ:
    1) Сверяет прошлые прогнозы (сделанные на открытых лидах до вердикта менеджера) с уже наступившим фактом CRM.
    2) Логирует предсказания для новых открытых лидов на будущее.
    3) Запускает безопасное переобучение при накоплении >=5 новых исходов или возрасте модели >6ч."""
    bundle = get_ml_bundle(db)
    ledger = load_compressed_snapshot(db, "ai_prediction_ledger", "global", "latest", as_json=True)
    if not isinstance(ledger, dict):
        ledger = {"pending": {}, "settled": []}
    pending = ledger.get("pending") if isinstance(ledger.get("pending"), dict) else {}
    settled = ledger.get("settled") if isinstance(ledger.get("settled"), list) else []

    events = db.query(Event).order_by(Event.id.desc()).limit(2500).all()
    by_lid = defaultdict(lambda: {"lid": "", "lead_texts": [], "label": None, "channel": "", "has_utm": False, "yclid": "", "client_id": "", "dt": None, "is_lead_row": False, "title": ""})
    for ev in events:
        lid = str(ev.lead_id or (ev.entity_id if ev.entity_type == "Лид" else "") or "").strip()
        if not lid:
            continue
        d = by_lid[lid]
        d["lid"] = lid
        if ev.entity_type == "Лид":
            d["is_lead_row"] = True
            if not d["title"] and ev.title:
                d["title"] = ev.title
            d["lead_texts"].append(" ".join(p for p in [ev.title or "", ev.utm_term or "", ev.utm_campaign or "", ev.entry_channel or "", ev.utm_source or "", ev.utm_medium or ""] if p))
        if ev.entry_channel and not d["channel"]:
            d["channel"] = ev.entry_channel
        if ev.utm_campaign or ev.utm_term:
            d["has_utm"] = True
        if ev.yclid and not d["yclid"]:
            d["yclid"] = ev.yclid
        if ev.client_id and not d["client_id"]:
            d["client_id"] = ev.client_id
        _ev_dt_p = _parse_ev_dt(ev.time)
        if not d["dt"]:
            d["dt"] = _ev_dt_p
        if _ev_dt_p and (not d.get("_max_dt") or _ev_dt_p > d["_max_dt"]):
            d["_max_dt"] = _ev_dt_p
        tier = (ev.lead_tier or "").lower()
        st = (ev.status or "").lower()
        _v2_dt_p = datetime(2026, 12, 7, 0, 0, 0)
        is_deal_amt_p = (ev.entity_type == "Сделка" and int(ev.amount or 0) > 0)
        if "1 ур" in tier or "2 ур" in tier or "целев" in st or "торгу" in st:
            d["_has_tier"] = True
        if _ev_dt_p and _ev_dt_p < _v2_dt_p and (any(x in st for x in ("целев", "торгу", "uc_target", "uc_trader", "converted", "качественный (сделка)")) or is_deal_amt_p):
            d["_has_old_tier"] = True
        if st in ("в работе", "in_process", "качественный (сделка)", "converted") or is_deal_amt_p:
            d["_has_work"] = True
        if is_deal_amt_p:
            d["_has_deal_amt"] = True
        if "некачеств" in st or "брак" in st or "провалена" in st or "отказ" in st:
            d["_has_bad"] = True

    _v2_dt_pend = datetime(2026, 12, 7, 0, 0, 0)
    for _dp_lbl in by_lid.values():
        if _dp_lbl.get("_has_deal_amt"):
            _dp_lbl["label"] = 1
        elif _dp_lbl.get("_has_tier"):
            is_pre_v2_p = _dp_lbl.get("_has_old_tier") or (_dp_lbl.get("_max_dt") and _dp_lbl["_max_dt"] < _v2_dt_pend)
            if is_pre_v2_p or _dp_lbl.get("_has_work"):
                _dp_lbl["label"] = 1
            elif _dp_lbl.get("_has_bad"):
                _dp_lbl["label"] = 0
        elif _dp_lbl.get("_has_bad"):
            _dp_lbl["label"] = 0

    newly_settled = 0
    for lid in list(pending.keys()):
        info = by_lid.get(lid)
        if not info or info["label"] is None:
            continue
        p_rec = pending.pop(lid)
        actual = int(info["label"])
        pred = int(p_rec.get("pred", 0))
        prob = float(p_rec.get("prob", 0.5))
        settled.insert(0, {
            "lid": lid,
            "title": (p_rec.get("title") or "")[:60],
            "prob": round(prob * 100, 1),
            "pred": pred,
            "actual": actual,
            "correct": (pred == actual),
            "predicted_at": p_rec.get("at", ""),
            "settled_at": datetime.now().strftime("%d.%m.%Y %H:%M"),
        })
        newly_settled += 1

    # Фиксируем открытые лиды (где исход CRM ещё не определён) для будущей честной проверки
    open_recs = []
    for lid, info in by_lid.items():
        if info["label"] is None and info["is_lead_row"] and lid not in pending:
            txt = " ".join(info["lead_texts"]).strip()
            rich_map = _load_rich_ctx(db)
            if len(_clean_text(txt + " " + ((rich_map.get(lid) or {}).get("rich_text") or ""))) >= 3:
                open_recs.append({
                    "lid": lid,
                    "text": txt,
                    "title": info["title"] or txt[:50],
                    "channel": info["channel"],
                    "has_utm": info["has_utm"],
                    "yclid": info["yclid"],
                    "client_id": info["client_id"],
                    "dt": info["dt"],
                })
    if open_recs and bundle:
        preds = predict_lead_records_with_ai(db, bundle, open_recs[:150])
        now_s = datetime.now().strftime("%d.%m.%Y %H:%M")
        for r, pr in zip(open_recs[:150], preds):
            pending[r["lid"]] = {
                "title": r["title"][:80],
                "prob": round(pr["prob"], 4),
                "pred": pr["pred"],
                "at": now_s,
            }

    if len(pending) > 400:
        pending = dict(list(pending.items())[:400])
    settled = settled[:300]

    try:
        save_compressed_snapshot(db, "ai_prediction_ledger", "global", "latest", {"pending": pending, "settled": settled})
    except Exception:
        pass

    live_acc = None
    if settled:
        pos_s = [s for s in settled if s["actual"] == 1]
        neg_s = [s for s in settled if s["actual"] == 0]
        rec_p = (sum(1 for s in pos_s if s["correct"]) / len(pos_s)) if pos_s else None
        spec_n = (sum(1 for s in neg_s if s["correct"]) / len(neg_s)) if neg_s else None
        if rec_p is not None and spec_n is not None:
            live_acc = round((rec_p + spec_n) / 2 * 100, 1)
        else:
            live_acc = round(sum(1 for s in settled if s["correct"]) / len(settled) * 100, 1)

    # Проверяем необходимость переобучения
    trained_age_h = 99.0
    if bundle and bundle.get("trained_at"):
        dt_tr = _parse_ev_dt(bundle["trained_at"])
        if dt_tr:
            trained_age_h = (datetime.now() - dt_tr).total_seconds() / 3600.0

    labeled_now = sum(1 for v in by_lid.values() if v["label"] is not None and v["is_lead_row"])
    retrained = False
    rollback_triggered = False
    rollback_reason = ""
    if auto_retrain and (not bundle or not bundle.get("lead_pipeline") or int(bundle.get("rich_leads_used") or 0) == 0 or newly_settled >= 5 or trained_age_h >= 6.0):
        st_after = train_local_ai(db, allow_rollback=True)
        if st_after.get("rollback_rejected"):
            rollback_triggered = True
            rollback_reason = st_after.get("rollback_reason") or ""
        else:
            retrained = True

    return {
        "ok": True,
        "pending_watched": len(pending),
        "settled_total": len(settled),
        "newly_settled": newly_settled,
        "live_acc": live_acc,
        "labeled_leads_recent": labeled_now,
        "retrained": retrained,
        "rollback_triggered": rollback_triggered,
        "rollback_reason": rollback_reason,
        "recent_settled": settled[:8],
        "checked_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
    }


_RE_JUNK_HR = re.compile(r"\b(ваканси\w*|работ[аеуы]|резюме|зарплат\w*|собеседовани\w*|подработк\w*|стажировк\w*)\b", re.I)
_RE_JUNK_DIY = re.compile(r"\b(б\s*/?\s*у|бу|авито|юла|своими\s+руками|инструкци\w*|скачать|руководств\w*|мануал\w*|pdf|пдф|схем[аеы]|распиновк\w*|отзыв\w*|форум\w*|реферат\w*|курсов\w*|код\s+ошибк\w*)\b", re.I)
_RE_JUNK_CONSUMER = re.compile(r"\b(горячая\s+линия|висман\w*|viessmann|vaillant|вайллант|baxi|бакси|ariston|аристон|navien|навьен|пылесос\w*|холодильник\w*|стиральн\w*|котел|котл\w*|кондиционер\w*|клининг\w*|каталик\w*|армед\w*|armed|омрон\w*|omron|микролайф\w*|microlife|beurer|глюкометр\w*|шприц\w*|подгузник\w*|памперс\w*|инвалидн\w*\s+коляск\w*|коляск\w*\s+инвалидн\w*|с\s+туалетом|прокат\w*)\b", re.I)
_RE_B2B_EQUIP = re.compile(r"\b(узи|самсунг|samsung|huvitz|хувиц|DemoBeds|DemoBeds|drgem|sinopower|синопауэр|sonoscape|соноскейп|mindray|миндрей|fujifilm|canon|medison|comen|edwards|авторефрактометр\w*|офтальмолог\w*|рентген\w*|инжектор\w*|кровать\s+медицинск\w*|медицинск\w*\s+кровать|функциональн\w*\s+кровать|монитор\w*\s+пациент\w*|ивл|наркозн\w*|эндоскоп\w*|лапароскоп\w*|кольпоскоп\w*|спирометр\w*|флюорограф\w*|маммограф\w*|томограф\w*|купить|цена|стоимость|лизинг|тендер|кп|коммерческ\w*|поставк\w*|официальн\w*)\b", re.I)


def score_queries_with_ai(queries: list, bundle: dict, camp_name: str = "") -> list:
    """Оценивает каждый поисковый запрос обученным NLP-классификатором + B2B-семантикой (вероятность целевого лида %)."""
    if not queries:
        return []
    pipe = (bundle or {}).get("clf_pipeline")
    if not pipe:
        for q in queries:
            q["ai_score"] = 50
            q["ai_label"] = "Нейтрально"
        return queries

    vec, clf = pipe
    texts = [_clean_text(f"{q.get('query', '')} {camp_name}") for q in queries]
    try:
        probs = clf.predict_proba(vec.transform(texts))[:, 1]
    except Exception:
        probs = [0.5] * len(queries)

    for q, p in zip(queries, probs):
        raw_q = _clean_text(str(q.get("query") or ""))
        pct = int(round(float(p) * 100))
        is_hr = bool(_RE_JUNK_HR.search(raw_q))
        is_diy = bool(_RE_JUNK_DIY.search(raw_q))
        is_cons = bool(_RE_JUNK_CONSUMER.search(raw_q))
        if is_hr:
            pct = min(pct, 22)
        elif is_cons:
            pct = min(pct, 26)
        elif is_diy:
            pct = min(pct, 32)
        elif _RE_B2B_EQUIP.search(raw_q):
            pct = max(pct, 66 if pct < 66 else pct)
            pct = min(96, int(round(pct * 0.72 + 78 * 0.28)))
        q["ai_score"] = max(1, min(99, pct))
        if q["ai_score"] >= 62:
            q["ai_label"] = "Целевой"
        elif q["ai_score"] <= 38:
            q["ai_label"] = "Риск брака"
        else:
            q["ai_label"] = "Средний"
    return queries


def detect_campaign_anomalies(db, cid: str) -> list:
    """Robust Z-score (медиана + MAD) аномалии за последние 7 дней против истории кампании."""
    rows = (
        db.query(DirectStat)
        .filter(DirectStat.campaign_id == str(cid))
        .order_by(DirectStat.date.asc())
        .all()
    )
    if len(rows) < 14:
        return []

    hist = rows[:-7]
    recent = rows[-7:]

    def metrics_arr(rlist):
        cpcs, brs, ctrs, costs = [], [], [], []
        for r in rlist:
            cl = int(r.clicks or 0)
            co = float(r.cost or 0)
            im = int(r.impressions or 0)
            costs.append(co)
            if cl > 0:
                cpcs.append(co / cl)
                brs.append(float(r.bounce_rate or 0))
            if im > 0:
                ctrs.append(cl / im * 100.0)
        return cpcs, brs, ctrs, costs

    h_cpc, h_br, h_ctr, h_cost = metrics_arr(hist)
    r_cpc, r_br, r_ctr, r_cost = metrics_arr(recent)

    anomalies = []
    def check_jump(name, h_arr, r_arr, up_bad=True, unit="", min_pct=25):
        if len(h_arr) < 5 or not r_arr:
            return
        med = float(np.median(h_arr))
        cur = float(np.mean(r_arr))
        if med <= 0:
            return
        pct = (cur - med) / med * 100.0
        if up_bad and pct >= min_pct:
            anomalies.append(f"{name} вырос за 7 дней на +{pct:.0f}% (было {med:.1f}{unit}, стало {cur:.1f}{unit})")
        elif (not up_bad) and pct <= -min_pct:
            anomalies.append(f"{name} просел за 7 дней на {pct:.0f}% (было {med:.1f}{unit}, стало {cur:.1f}{unit})")

    check_jump("Ср. CPC", h_cpc, r_cpc, up_bad=True, unit="₽", min_pct=30)
    check_jump("Отказы", h_br, r_br, up_bad=True, unit="%", min_pct=25)
    check_jump("CTR", h_ctr, r_ctr, up_bad=False, unit="%", min_pct=25)
    check_jump("Дневной расход", h_cost, r_cost, up_bad=True, unit="₽", min_pct=45)
    return anomalies


def predict_ml_daily_conv(bundle: dict, cid: str, daily_cost: float, daily_clicks: float, daily_impr: float, ctr: float, cpc: float, bounce: float) -> float:
    """Предсказывает дневные конверсии с помощью обученного GradientBoostingRegressor."""
    reg = (bundle or {}).get("reg_model")
    if reg is None or (daily_cost <= 0 and daily_clicks <= 0):
        return 0.0
    cid_num = int(cid) % 10000 if str(cid).isdigit() else 0
    now = datetime.now()
    # Усредняем по 7 дням недели для ровной суточной оценки
    samples = np.array(
        [[daily_cost, daily_clicks, daily_impr, ctr, cpc, bounce, dow, now.month, cid_num] for dow in range(7)],
        dtype=np.float32,
    )
    try:
        preds = np.clip(reg.predict(samples), 0.0, None)
        return float(np.mean(preds))
    except Exception:
        return 0.0


def build_local_ai_brief(audit: dict, bundle: dict, db=None) -> dict:
    """Формирует итоговый интеллектуальный разбор и варианты объявлений строго в разрезе конкретной кампании."""
    cid = str(audit.get("campaign_id") or "")
    name = audit.get("name") or "Кампания"
    st = audit.get("settings") or {}
    recs = audit.get("recommendations") or []
    anomalies = audit.get("anomalies") or []
    sugs = [sanitize_direct_keyword(s, fix_typos=True, preserve_operators=False) or s for s in ((audit.get("market_intel") or {}).get("suggestions") or [])]
    wins = (audit.get("queries") or {}).get("winners") or []
    zeros = (audit.get("queries") or {}).get("zero") or []
    qcmp = (audit.get("queries") or {}).get("compare") or []
    negs = (audit.get("queries") or {}).get("neg_candidates") or []

    # Применяем веса самообучения из AiFeedback
    tw = (bundle or {}).get("tag_weights") or {}
    for r in recs:
        w = tw.get(r.get("tag", ""), 1.0)
        r["priority_score"] = round((r.get("impact_rub") or 500) * w + (2000 if r.get("severity") == "critical" else 300), 1)
    recs.sort(key=lambda x: -x.get("priority_score", 0))

    _DANGLING_PREPS = {"для", "с", "по", "в", "на", "к", "от", "под", "при", "без", "из", "и", "или", "до", "за", "о", "об", "у"}

    def _trim_words(s: str, lim: int) -> str:
        s = re.sub(r"\s+", " ", str(s or "")).strip(" -–—,.;:")
        if len(s) <= lim:
            parts = s.split()
            while len(parts) > 2 and parts[-1].lower() in _DANGLING_PREPS:
                parts.pop()
            return " ".join(parts)
        cut = s[:lim].rsplit(" ", 1)[0].strip(" -–—,.;:")
        parts = cut.split()
        while len(parts) > 2 and parts[-1].lower() in _DANGLING_PREPS:
            parts.pop()
        cleaned = " ".join(parts)
        return cleaned if len(cleaned) >= max(8, lim // 2) else s[:lim].strip()

    clean_camp = fix_b2b_medical_typos(re.sub(r"^\[[^\]]+\]\s*", "", re.sub(r"\s+", " ", name)).strip())
    short_prod = _trim_words(clean_camp, 35)
    raw_lead = fix_b2b_medical_typos(wins[0]["query"] if wins else (sugs[0] if sugs else short_prod))
    lead_kw = _trim_words(raw_lead, 34)
    lead_cap = (lead_kw[:1].upper() + lead_kw[1:]) if lead_kw else short_prod
    if re.search(r"\bкупить\b", lead_cap, re.I):
        t1_a = _trim_words(f"{lead_cap} с РУ РФ и НДС", 56)
        if len(t1_a) < len(lead_cap) + 5:
            t1_a = _trim_words(f"{lead_cap} с РУ РФ", 56)
    else:
        t1_a = _trim_words(f"{lead_cap} — купить с РУ РФ", 56)

    # Строго изолированная память и слова-маркеры конкретно для этой кампании (cid)
    _STOP_LOCAL = {
        "для", "под", "при", "без", "или", "как", "что", "это", "все", "где", "купить", "цена",
        "стоимость", "москва", "россия", "рф", "сайт", "официальный", "яндекс", "директ",
        "medalyans", "medalyans1", "medalyans2", "http", "https", "www", "ru", "utm", "cpc", "yandex", "email", "web", "call",
        "лид", "лида", "лиды", "лидов", "сайта", "заявка", "заявки", "звонок", "звонки", "обратный",
        "форма", "сделка", "новый", "новая", "нового", "bitrix", "битрикс", "crm", "тест",
        "прибор", "приборы", "прибора", "приборов", "аппарат", "аппараты", "аппарата", "аппаратов",
        "оборудование", "устройство", "устройства", "устройств", "система", "системы", "техника",
        "медицинский", "медицинская", "медицинское", "медицинские", "медицинских", "клиника", "центр",
        "кровать", "кровати", "функциональная", "функциональные", "кератотопограф", "сканер", "томограф", "кольпоскоп", "инжектор", "анализатор",
    }
    good_tok_cnt = defaultdict(float)
    bad_tok_cnt = defaultdict(float)

    def _ai_stem_ru(w: str) -> str:
        w = (w or "").lower().strip()
        if len(w) <= 4:
            return w
        return re.sub(r"(?:ами|ями|ого|его|ому|ему|ими|ыми|ою|ею|ой|ей|ом|ем|ах|ях|ие|ые|ых|их|ый|ий|ая|яя|ое|ее|ов|ев|а|я|о|е|и|ы|у|ю)$", "", w) or w[:5]

    _HGLYPH = str.maketrans("авекмнорстх", "abekmhpoctx")
    def _fold_hg(s: str) -> str:
        return (s or "").lower().translate(_HGLYPH)
    _camp_fold = _fold_hg(_clean_text(clean_camp))
    _core_toks = set(re.findall(r"[a-zа-яё0-9]{3,}", _clean_text(clean_camp))) | set(re.findall(r"[a-z0-9]{3,}", _camp_fold)) | set(re.findall(r"[a-z0-9]{3,}", re.sub(r"[-–—_\s]+", "", _camp_fold)))
    for _ad in ((audit.get("ads") or {}).get("samples") or [])[:5]:
        for _atk in re.findall(r"[a-zа-яё0-9]{3,}", _clean_text((_ad.get("title") or "") + " " + (_ad.get("title2") or ""))):
            if _atk not in _STOP_LOCAL and not _atk.isdigit():
                _core_toks.add(_atk)
    for wq in wins:
        for tk in re.findall(r"[a-zа-яё0-9]{3,}", _clean_text(wq.get("query") or "")):
            if tk not in _STOP_LOCAL and not tk.isdigit():
                _core_toks.add(tk)
    for ta in ((audit.get("queries") or {}).get("to_add") or [])[:15]:
        for tk in re.findall(r"[a-zа-яё0-9]{3,}", _clean_text(ta.get("query") or "")):
            if tk not in _STOP_LOCAL and not tk.isdigit():
                _core_toks.add(tk)
    _core_stems = {t[:6] for t in _core_toks if len(t) >= 5} | {_ai_stem_ru(t) for t in _core_toks if len(t) >= 4}

    _CORE_SHORT_B2B = {"узи", "мрт", "кт", "экг", "ээг", "фгдс", "окт", "ивл", "нда", "кщс", "hrk", "oct", "hfc"}
    def _is_core_tok(tk: str) -> bool:
        tk_hg = _fold_hg(tk)
        if tk in _CORE_SHORT_B2B or tk_hg in _CORE_SHORT_B2B:
            return True
        if tk in _core_toks or tk_hg in _core_toks:
            return True
        if any(len(ct) >= 5 and (ct in tk_hg or tk_hg in ct) for ct in _core_toks):
            return True
        if len(tk) >= 5 and tk[:6] in _core_stems:
            return True
        if len(tk) >= 4 and _ai_stem_ru(tk) in _core_stems:
            return True
        return False

    def _add_toks(bucket, txt, w=1.0, skip_core=False):
        for tk in re.findall(r"[a-zа-яё0-9]{3,}", _clean_text(txt)):
            if tk not in _STOP_LOCAL and not tk.isdigit():
                if skip_core and _is_core_tok(tk):
                    continue
                bucket[tk] += w

    for wq in wins:
        _add_toks(good_tok_cnt, wq.get("query") or "", 2.0 + float(wq.get("conversions") or 0) + float(wq.get("crm_leads") or 0))
    for zq in zeros[:20]:
        _add_toks(bad_tok_cnt, zq.get("query") or "", 1.0 + min(3.0, float(zq.get("cost") or 0) / 1000.0), skip_core=True)
    for nw in negs:
        _add_toks(bad_tok_cnt, nw, 2.5, skip_core=True)

    # Добавляем токены CRM-лидов именно ЭТОЙ кампании (без импорта app.main)
    if db is not None and cid:
        try:
            _tr_map = {
                "а":"a","б":"b","в":"v","г":"g","д":"d","е":"e","ё":"e","ж":"zh","з":"z","и":"i","й":"y",
                "к":"k","л":"l","м":"m","н":"n","о":"o","п":"p","р":"r","с":"s","т":"t","у":"u","ф":"f",
                "х":"h","ц":"ts","ч":"ch","ш":"sh","щ":"sch","ъ":"","ы":"y","ь":"","э":"e","ю":"yu","я":"ya",
            }
            def _nc(s):
                return re.sub(r"[^a-z0-9]+", "", "".join(_tr_map.get(c, c) for c in (s or "").strip().lower()))
            all_dc = db.query(DirectCampaign).all()
            by_id, by_name_l, by_norm = {}, {}, {}
            for dc in all_dc:
                dcid = str(dc.campaign_id)
                by_id[dcid] = dcid
                if dc.name:
                    by_name_l[dc.name.strip().lower()] = dcid
                    nn = _nc(dc.name)
                    if nn:
                        by_norm[nn] = dcid
            def _match_cid(ucamp, ucont):
                c_s = (ucamp or "").strip()
                if c_s.isdigit() and c_s in by_id:
                    return by_id[c_s]
                m1 = re.search(r"(?:^|[_|-])(\d{7,12})(?:$|[_|-])", c_s)
                if m1 and m1.group(1) in by_id:
                    return by_id[m1.group(1)]
                m2 = re.search(r"(?:cid\||Кампания:\s*)(\d+)", ucont or "")
                if m2 and m2.group(1) in by_id:
                    return by_id[m2.group(1)]
                if c_s:
                    low = c_s.lower()
                    if low in CAMPAIGN_ALIAS_MAP and CAMPAIGN_ALIAS_MAP[low] in by_id:
                        return CAMPAIGN_ALIAS_MAP[low]
                    if low in by_name_l:
                        return by_name_l[low]
                    nc = _nc(c_s)
                    if nc in CAMPAIGN_ALIAS_MAP and CAMPAIGN_ALIAS_MAP[nc] in by_id:
                        return CAMPAIGN_ALIAS_MAP[nc]
                    if nc and nc in by_norm:
                        return by_norm[nc]
                    if nc and len(nc) >= 5:
                        hits = list({v for nk, v in by_norm.items() if nc in nk or nk in nc})
                        if len(hits) == 1:
                            return hits[0]
                return None
            for ev in db.query(Event).all():
                mc = _match_cid(ev.utm_campaign, ev.utm_content)
                if str(mc or "") != cid:
                    continue
                txt_ev = " ".join(x for x in (ev.title or "", ev.utm_term or "") if x)
                tier_l = (ev.lead_tier or "").lower()
                st_l = (ev.status or "").lower()
                mcls = (ev.metrika_class or "").lower()
                _ev_dt_tok = _parse_ev_dt(ev.time)
                _is_v2_tok = bool(_ev_dt_tok and _ev_dt_tok >= datetime(2026, 12, 7, 0, 0, 0))
                _is_t12_tok = ("1 ур" in tier_l or "2 ур" in tier_l)
                _is_wk_tok = st_l in ("в работе", "in_process", "качественный (сделка)", "converted", "обработан")
                if ((_is_t12_tok and _is_wk_tok) if _is_v2_tok else (_is_t12_tok or "целев" in st_l or "торгу" in st_l)) or (ev.entity_type == "Сделка" and int(ev.amount or 0) > 0):
                    _add_toks(good_tok_cnt, ev.utm_term or txt_ev, 2.5)
                elif "некачеств" in st_l or "брак" in st_l or mcls == "bad":
                    if ev.utm_term:
                        _add_toks(bad_tok_cnt, ev.utm_term, 2.5)
        except Exception:
            pass

    # Исключаем слова целевых лидов и корневые слова самой кампании (чтобы продукт не попадал в «брак»)
    good_stems = {gw[:6] for gw in good_tok_cnt.keys() if len(gw) >= 5} | {_ai_stem_ru(gw) for gw in good_tok_cnt.keys() if len(gw) >= 4}
    for bw in list(bad_tok_cnt.keys()):
        if _is_core_tok(bw):
            bad_tok_cnt.pop(bw, None)
        elif bw in good_tok_cnt and good_tok_cnt[bw] >= bad_tok_cnt[bw]:
            bad_tok_cnt.pop(bw, None)
        elif (len(bw) >= 5 and bw[:6] in good_stems) or (len(bw) >= 4 and _ai_stem_ru(bw) in good_stems):
            bad_tok_cnt.pop(bw, None)

    good_words = [w for w, _ in sorted(good_tok_cnt.items(), key=lambda kv: -kv[1])[:5]]
    bad_words = [w for w, _ in sorted(bad_tok_cnt.items(), key=lambda kv: -kv[1])[:6]]

    # Изолированный опыт ДО/ПОСЛЕ именно для этой кампании cid
    camp_outcomes_summary = {"total": 0, "improved_total": 0, "worsened_total": 0, "top_improved": [], "top_worsened": []}
    if db is not None and cid:
        try:
            all_out = load_compressed_snapshot(db, "ai_learning_outcomes", "global", "latest", as_json=True) or {}
            c_imp_q, c_wrs_q, c_imp_r, c_wrs_r = [], [], 0, 0
            c_total = 0
            for k_out, it_out in all_out.items():
                if not isinstance(it_out, dict):
                    continue
                it_cid = str(it_out.get("cid") or "")
                if it_cid != cid and not str(k_out).startswith(f"{cid}:"):
                    continue
                c_total += 1
                kind_o = it_out.get("kind") or ""
                if kind_o in ("advisor_op", "budget_plan"):
                    continue
                lbl_o = int(it_out.get("label") or 0)
                if kind_o == "rec_outcome":
                    if lbl_o == 1:
                        c_imp_r += 1
                    else:
                        c_wrs_r += 1
                elif kind_o in ("query_win", "query_waste", "query_trend"):
                    _qt = str(it_out.get("text") or "").strip()
                    if not _qt or any(x in _qt for x in ("switch_strategy", "set_device_modifiers", "add_negatives")):
                        continue
                    rec_q = {"query": _qt, "conv": it_out.get("conv", 0), "cost": it_out.get("cost", 0)}
                    if lbl_o == 1:
                        c_imp_q.append(rec_q)
                    else:
                        c_wrs_q.append(rec_q)
            c_imp_q.sort(key=lambda x: -(float(x.get("conv") or 0)))
            c_wrs_q.sort(key=lambda x: -(float(x.get("cost") or 0)))
            camp_outcomes_summary = {
                "total": c_total,
                "improved_total": len(c_imp_q) + c_imp_r,
                "worsened_total": len(c_wrs_q) + c_wrs_r,
                "top_improved": c_imp_q[:5],
                "top_worsened": c_wrs_q[:5],
            }
        except Exception:
            pass

    # Если журнал ещё не заполнен по этой кампании — подтягиваем из текущего среза ДО/СЕЙЧАС этой же кампании
    if camp_outcomes_summary["total"] == 0 and qcmp:
        loc_imp = [{"query": q["query"], "conv": q.get("conversions", 0)} for q in qcmp if q.get("trend") in ("better", "new_win")]
        loc_wrs = [{"query": q["query"], "cost": q.get("cost", 0)} for q in qcmp if q.get("trend") in ("worse", "new_waste")]
        camp_outcomes_summary = {
            "total": len(loc_imp) + len(loc_wrs),
            "improved_total": len(loc_imp),
            "worsened_total": len(loc_wrs),
            "top_improved": loc_imp[:5],
            "top_worsened": loc_wrs[:5],
        }

    ad_variants = [
        {
            "key": "A",
            "label": "Вариант А — под целевого B2B-закупщика (РУ + КП)",
            "problem": "Общие объявления собирают розничные и нецелевые клики с высоким отказом.",
            "solution": "Сразу в заголовке показывает РУ РФ, КП и НДС — отсекает нецелевых до клика и повышает качество лидов CRM.",
            "title1": t1_a,
            "title2": "КП с НДС за 15 минут"[:30],
            "text": _trim_words("Поставка медоборудования по РФ. Монтаж, обучение, гарантия и сервис DemoMed.", 81),
        },
        {
            "key": "B",
            "label": "Вариант Б — наличие / лизинг / скидки (рост CTR и снижение CPC)",
            "problem": "Низкий CTR заставляет Директ повышать цену каждого клика (CPC).",
            "solution": "Оффер «в наличии / лизинг 0% / доставка РФ» поднимает кликабельность (CTR), за счёт чего Директ снижает CPC.",
            "title1": _trim_words(f"{short_prod} в наличии на складе", 56),
            "title2": "Лизинг 0% • Доставка РФ"[:30],
            "text": _trim_words("Официальный поставщик. Скидки клиникам, ввод в эксплуатацию и пусконаладка.", 81),
        },
    ]

    for _av in (ad_variants if "ad_variants" in locals() else []):
        if isinstance(_av, dict):
            _san = sanitize_direct_ad_fields(
                title1=_av.get("title1") or "",
                title2=_av.get("title2") or "",
                text=_av.get("text") or "",
            )
            for _kf in ("title1", "title2", "text"):
                if _san[_kf]:
                    _av[_kf] = _san[_kf]

    return {
        "model_trained_at": (bundle or {}).get("trained_at", "-"),
        "model_accuracy": (bundle or {}).get("clf_accuracy", 0.0),
        "model_r2": (bundle or {}).get("reg_r2", 0.0),
        "samples_leads": (bundle or {}).get("samples_leads", 0),
        "samples_daily": (bundle or {}).get("samples_daily_stats", 0),
        "feedback_count": (bundle or {}).get("feedback_count", 0),
        "outcomes_summary": camp_outcomes_summary,
        "learned_good_words": good_words,
        "learned_bad_words": bad_words,
        "anomalies": anomalies,
        "ad_variants": ad_variants,
        "negatives_ready": negs,
        "active_controls": audit.get("active_controls") or {},
    }


def score_entities_with_ai(entities: list, bundle: dict, db=None) -> list:
    """Оценивает каждый лид/сделку в CRM обученным чемпионом (без утечки сделок) + даёт объяснение."""
    if not entities:
        return entities
    lpipe = (bundle or {}).get("lead_pipeline")
    pipe = (bundle or {}).get("clf_pipeline")
    if not lpipe and not pipe:
        for e in entities:
            t = (e.get("lead_tier") or "").lower()
            amt = int(e.get("amount") or 0)
            sc = 82 if ("1 ур" in t or amt > 0) else (65 if "2 ур" in t else 50)
            e["ai_raw_score"] = sc
            e["ai_mismatch"] = ""
            e["ai_score"] = sc
            e["ai_label"] = "Целевой" if sc >= 65 else ("Средний" if sc >= 40 else "Риск брака")
            e["ai_class"] = "success" if sc >= 65 else ("wait" if sc >= 40 else "bad")
            e["ai_reasons"] = "базовая оценка (модель обучается)"
        return entities

    if lpipe and isinstance(lpipe, dict):
        vec, clf = lpipe["vec"], lpipe["clf"]
        th = float(lpipe.get("threshold") or 0.50)
        recs = []
        for e in entities:
            utm = e.get("utm") or {}
            txt = " ".join(p for p in [
                e.get("title") or "",
                utm.get("utm_term") or "",
                utm.get("utm_campaign") or "",
                e.get("entry_channel") or "",
                utm.get("utm_source") or "",
                utm.get("utm_medium") or "",
            ] if p)
            recs.append({
                "lid": str(e.get("lead_id") or e.get("entity_id") or ""),
                "text": txt,
                "channel": e.get("entry_channel") or "",
                "has_utm": bool(utm.get("utm_campaign") or utm.get("utm_term")),
                "yclid": e.get("yclid") or "",
                "client_id": e.get("client_id") or "",
                "dt": _parse_ev_dt(e.get("time") or ""),
            })
        rich_by_lid = _load_rich_ctx(db)
        X_meta, X_body, X_num = _extract_preconversion_features(recs, rich_by_lid=rich_by_lid)
        b_vec, b_svd = lpipe.get("body_vec"), lpipe.get("body_svd")
        svd_names = [f"body_f{i}" for i in range(b_svd.n_components)] if b_svd is not None else []
        try:
            parts = [vec.transform(X_meta)]
            if b_vec is not None and b_svd is not None:
                parts.append(csr_matrix(b_svd.transform(b_vec.transform(X_body)) * 0.65))
            parts.append(csr_matrix(X_num))
            X_mat = hstack(parts).tocsr()
            probs = clf.predict_proba(X_mat)[:, 1]
        except Exception:
            X_mat = None
            probs = [0.5] * len(entities)
        fnames = list(vec.get_feature_names_out()) + svd_names + STRUCT_FEAT_NAMES
        base_clf = clf.named_estimators_["lr"] if hasattr(clf, "named_estimators_") and "lr" in clf.named_estimators_ else clf
        coefs = base_clf.coef_[0] if hasattr(base_clf, "coef_") else None
    else:
        vec, clf = pipe
        th = 0.50
        fnames = list(vec.get_feature_names_out())
        coefs = clf.coef_[0] if hasattr(clf, "coef_") else None
        texts = []
        for e in entities:
            utm = e.get("utm") or {}
            parts = [
                e.get("title") or "", utm.get("utm_term") or "", utm.get("utm_campaign") or "",
                e.get("entry_channel") or "", utm.get("utm_source") or "",
            ]
            texts.append(_clean_text(" ".join(p for p in parts if p)))
        try:
            X_mat = vec.transform(texts)
            probs = clf.predict_proba(X_mat)[:, 1]
        except Exception:
            X_mat = None
            probs = [0.5] * len(entities)

    th_pct = int(round(th * 100))
    for idx, (e, p) in enumerate(zip(entities, probs)):
        raw_pct = int(round(float(p) * 100))
        reasons = []
        if X_mat is not None and coefs is not None:
            row = X_mat[idx]
            contribs = []
            for c_idx, val in zip(row.indices, row.data):
                fn = str(fnames[c_idx])
                if fn.startswith("c__") or fn.startswith("body_f"):
                    continue
                w = float(coefs[c_idx]) * float(val)
                contribs.append((abs(w), w, fn.replace("w__", "", 1)))
            contribs.sort(reverse=True)
            for _, w, word in contribs[:3]:
                reasons.append(f"{'+' if w >= 0 else '-'}{word}")

        tier_l = (e.get("lead_tier") or "").lower()
        st_l = (e.get("status") or "").lower()
        amt = int(e.get("amount") or 0)
        is_t1_or_deal = ("1 ур" in tier_l) or ("сделка успешна" in st_l) or amt > 0
        is_t2 = ("2 ур" in tier_l) and not is_t1_or_deal
        is_crm_bad = (not is_t1_or_deal and not is_t2) and ("некачеств" in st_l or "брак" in st_l or "провалена" in st_l or "отказ" in st_l)

        pct = raw_pct
        mismatch = ""
        calib_note = ""
        if is_t1_or_deal:
            if raw_pct < th_pct:
                mismatch = "under"
                calib_note = f"подтв. CRM ({'Сделка' if amt > 0 else '1 ур.'}), NLP прогноз {raw_pct}%"
                pct = max(raw_pct, 82)
            elif pct < 70:
                pct = max(pct, 76)
        elif is_t2:
            if raw_pct < th_pct:
                mismatch = "under"
                calib_note = f"подтв. CRM (2 ур.), NLP прогноз {raw_pct}%"
                pct = max(raw_pct, 68)
        elif is_crm_bad and raw_pct >= max(55, th_pct + 12):
            mismatch = "over"
            calib_note = f"брак/отказ CRM, NLP прогноз {raw_pct}%"
            pct = min(raw_pct, 25)

        e["ai_raw_score"] = raw_pct
        e["ai_mismatch"] = mismatch
        e["ai_score"] = pct
        if pct >= max(58, th_pct + 10):
            e["ai_label"] = "Целевой"
            e["ai_class"] = "success"
        elif pct < max(35, th_pct):
            e["ai_label"] = "Риск брака"
            e["ai_class"] = "bad"
        else:
            e["ai_label"] = "Средний"
            e["ai_class"] = "wait"
        base_r = ", ".join(reasons) if reasons else "общий профиль запроса"
        e["ai_reasons"] = f"{calib_note} • {base_r}" if calib_note else base_r
    return entities


def build_global_analytics_insights(
    entities: list,
    direct_summary: dict,
    seo_summary: dict,
    no_ad: dict,
    kpi: dict,
    campaign_analytics: dict,
    metrika_entry_stats: list,
    metrika_site_total: dict,
    entry_points_rows: list,
    ml_bundle: dict,
    direct_stats_rows: list,
    calltracking_summary: dict = None,
    roi_guard: dict = None,
    period_label: str = "",
) -> dict:
    """Формирует сквозную аналитику по всем блокам: атрибуция, точки входа, топ запросов CRM, брак, дневной тренд и AI Health Score."""
    # --- 1. Уточнённая атрибуция каналов (CRM + Метрика) ---
    m_by_k = {m["key"]: m for m in (metrika_entry_stats or [])}
    m_dir_act = int((m_by_k.get("direct") or {}).get("actions_total", 0) or 0)
    m_seo_act = int((m_by_k.get("seo") or {}).get("actions_total", 0) or 0)
    m_tot_act = int((metrika_site_total or {}).get("actions_total", 0) or 0)

    dir_leads = int(direct_summary.get("leads", 0) or 0)
    seo_leads = int(seo_summary.get("leads", 0) or 0)
    noad_leads = int(no_ad.get("leads", 0) or 0)
    dir_cost = int(direct_summary.get("cost", 0) or 0)
    dir_rev = int(direct_summary.get("revenue", 0) or 0)
    seo_rev = int(seo_summary.get("revenue", 0) or 0)
    noad_rev = int(no_ad.get("revenue", 0) or 0)

    # Неатрибутированные обращения с сайта (почта/звонки), которые в Метрике видны за Директом/SEO
    dir_hidden_est = max(m_dir_act - dir_leads, 0)
    seo_hidden_est = max(m_seo_act - seo_leads, 0)
    est_dir_share = (m_dir_act / m_tot_act) if m_tot_act > 0 else 0.0
    est_seo_share = (m_seo_act / m_tot_act) if m_tot_act > 0 else 0.0

    # Оценочно перераспределяем только ту часть "без меток", которая соответствует сайт-обращениям (почта + звонки)
    site_noad_pool = max(
        sum(int(r.get("leads_noad", 0) or 0) for r in entry_points_rows if r.get("key") != "crm_other"),
        0
    )
    attr_dir_extra = min(dir_hidden_est, round(site_noad_pool * est_dir_share))
    attr_seo_extra = min(seo_hidden_est, round(site_noad_pool * est_seo_share))
    attr_dir_leads = dir_leads + attr_dir_extra
    attr_seo_leads = seo_leads + attr_seo_extra
    attr_dir_cpl = round(dir_cost / attr_dir_leads) if attr_dir_leads > 0 else 0

    avg_noad_rev_per_lead = (noad_rev / noad_leads) if noad_leads > 0 else 0.0
    attr_dir_rev = round(dir_rev + attr_dir_extra * avg_noad_rev_per_lead)
    attr_dir_romi = round((attr_dir_rev - dir_cost) / dir_cost * 100, 1) if dir_cost > 0 else 0.0

    def _drr(cost, rev):
        return round(cost / rev * 100, 1) if rev > 0 and cost > 0 else (0.0 if cost == 0 else None)

    def _avg_chk(rev, won):
        return round(rev / won) if won > 0 and rev > 0 else 0

    def _qual(t1, t2, leads):
        return round((t1 + t2) / leads * 100, 1) if leads > 0 else 0.0

    dir_won = sum(1 for e in entities if e.get("direct_campaign") not in ("", "SEO (Поиск)", "Без рекламной кампании") and e.get("status") == "Сделка успешна" and int(e.get("amount") or 0) > 0)
    kpi_won = dir_won + int(seo_summary.get("won_deals", 0) or 0) + int(no_ad.get("won_deals", 0) or 0)

    channel_insights = {
        "direct": {
            "drr": _drr(dir_cost, dir_rev),
            "avg_check": _avg_chk(dir_rev, dir_won),
            "qual_pct": _qual(direct_summary.get("tier1", 0), direct_summary.get("tier2", 0), dir_leads),
        },
        "seo": {
            "drr": 0.0,
            "avg_check": _avg_chk(seo_rev, seo_summary.get("won_deals", 0)),
            "qual_pct": _qual(seo_summary.get("tier1", 0), seo_summary.get("tier2", 0), seo_leads),
        },
        "noad": {
            "drr": 0.0,
            "avg_check": _avg_chk(noad_rev, no_ad.get("won_deals", 0)),
            "qual_pct": _qual(no_ad.get("tier1", 0), no_ad.get("tier2", 0), noad_leads),
        },
        "total": {
            "drr": _drr(dir_cost, int(kpi.get("revenue", 0) or 0)),
            "avg_check": _avg_chk(int(kpi.get("revenue", 0) or 0), kpi_won),
            "qual_pct": _qual(kpi.get("tier1", 0), kpi.get("tier2", 0), int(kpi.get("leads", 0) or 0)),
        },
        "attribution": {
            "m_dir_actions": m_dir_act,
            "m_seo_actions": m_seo_act,
            "dir_hidden_est": attr_dir_extra,
            "seo_hidden_est": attr_seo_extra,
            "attr_dir_leads": attr_dir_leads,
            "attr_dir_cpl": attr_dir_cpl,
            "attr_dir_rev": attr_dir_rev,
            "attr_dir_romi": attr_dir_romi,
            "attr_seo_leads": attr_seo_leads,
        },
        "notes": [],
    }
    if attr_dir_extra > 0:
        channel_insights["notes"].append(
            f"Метрика зафиксировала {m_dir_act} целевых действий на сайте с Директа, но с UTM в CRM попали только {dir_leads}. "
            f"Около {attr_dir_extra} обращений (почта sales@ и звонки) осели в «Без меток» — реальный CPL Директа ближе к {attr_dir_cpl:,} ₽ вместо {direct_summary.get('cpl', 0):,} ₽.".replace(",", " ")
        )
    if seo_leads > 0 or m_seo_act > 0:
        channel_insights["notes"].append(
            f"SEO: {m_seo_act} действий на сайте, {seo_leads} лидов с UTM и {seo_rev:,} ₽ выручки при 0 ₽ прямого рекламного расхода.".replace(",", " ")
        )
    if int(direct_summary.get("in_progress", 0) or 0) > 0:
        channel_insights["notes"].append(
            f"В активной работе по Директу сейчас сделки на {int(direct_summary['in_progress']):,} ₽ (помимо уже закрытой выручки).".replace(",", " ")
        )

    # --- 2. Обогащение точек входа и диагностика ---
    ep_stats_extra = defaultdict(lambda: {"junk": 0, "won": 0, "in_progress": 0})
    junk_total = 0
    junk_by_camp = defaultdict(int)
    junk_by_entry = defaultdict(int)
    junk_words = defaultdict(int)

    for e in entities:
        ec = e.get("entry_channel") or ""
        if "Почта" in ec:
            ek = "email"
        elif "8-800" in ec:
            ek = "call_800"
        elif "495" in ec:
            ek = "call_495"
        elif "Звонок" in ec:
            ek = "call_other"
        elif "Запрос КП" in ec:
            ek = "form_kp"
        elif "Консультация" in ec:
            ek = "form_consult"
        elif "Форма сайта" in ec or ec == "Сайт":
            ek = "form_other"
        else:
            ek = "crm_other"

        st_l = (e.get("status") or "").lower()
        tier_l = (e.get("lead_tier") or "").lower()
        amt = int(e.get("amount") or 0)
        is_junk = ("некачеств" in st_l or "брак" in st_l or "спам" in st_l or "отказ" in st_l or "провален" in st_l)
        if e.get("lead_id") and is_junk and not ("1 ур" in tier_l or "2 ур" in tier_l):
            ep_stats_extra[ek]["junk"] += 1
            junk_total += 1
            dc_name = e.get("direct_campaign") or "Без рекламной кампании"
            junk_by_camp[dc_name] += 1
            junk_by_entry[ec or "Без источника"] += 1
            for w in re.findall(r"[a-zа-яё]{4,}", _clean_text(f"{e.get('title', '')} {(e.get('utm') or {}).get('utm_term', '')}")):
                if w not in ("звонок", "входящий", "запрос", "обратный", "почта", "сайта", "форма", "лида", "сделка", "sales"):
                    junk_words[w] += 1

        if e.get("deal_id") and amt > 0:
            if "успешн" in st_l:
                ep_stats_extra[ek]["won"] += 1
            elif "провален" not in st_l and "отказ" not in st_l:
                ep_stats_extra[ek]["in_progress"] += amt

    best_ep = None
    worst_junk_ep = None
    entry_alerts = []
    for r in entry_points_rows:
        k = r["key"]
        ex = ep_stats_extra[k]
        lt = int(r.get("leads_total", 0) or 0)
        mt = r.get("metrika_total")
        rev = int(r.get("revenue", 0) or 0)
        r["junk"] = ex["junk"]
        r["won_deals"] = ex["won"]
        r["in_progress"] = ex["in_progress"]
        r["qual_pct"] = _qual(r.get("tier1", 0), r.get("tier2", 0), lt)
        r["junk_pct"] = round(ex["junk"] / lt * 100, 1) if lt > 0 else 0.0
        r["avg_check"] = round(rev / ex["won"]) if ex["won"] > 0 else 0
        r["val_per_lead"] = round(rev / lt) if lt > 0 else 0
        r["reach_pct"] = round(lt / mt * 100, 1) if (mt is not None and mt > 0) else None

        if k == "crm_other":
            r["verdict"], r["verdict_class"] = "Прямые сделки / CRM", "info"
        elif lt > 0 and r["junk_pct"] >= 55:
            r["verdict"], r["verdict_class"] = "Высокий брак", "bad"
        elif mt and mt >= 20 and r["reach_pct"] is not None and r["reach_pct"] < 35 and k != "crm_other":
            r["verdict"], r["verdict_class"] = "Потеря меток/связи", "wait"
        elif rev > 0 and r["cr"] >= 10:
            r["verdict"], r["verdict_class"] = "Топ-доходность", "success"
        elif r["qual_pct"] >= 45:
            r["verdict"], r["verdict_class"] = "Качественный", "success"
        else:
            r["verdict"], r["verdict_class"] = "Рабочий", "info"

        if k != "crm_other" and rev > 0 and (best_ep is None or rev > best_ep["revenue"]):
            best_ep = r
        if lt >= 10 and (worst_junk_ep is None or r["junk_pct"] > worst_junk_ep["junk_pct"]):
            worst_junk_ep = r

    if best_ep:
        entry_alerts.append(
            f"🏆 Лучшая точка входа с сайта: «{best_ep['label']}» — {best_ep['revenue']:,} ₽ выручки, CR {best_ep['cr']}%, ценность лида {best_ep['val_per_lead']:,} ₽.".replace(",", " ")
        )
    if worst_junk_ep and worst_junk_ep["junk_pct"] >= 30:
        entry_alerts.append(
            f"⚠️ Максимум некачественных лидов в «{worst_junk_ep['label']}» ({worst_junk_ep['junk']} из {worst_junk_ep['leads_total']}, {worst_junk_ep['junk_pct']}%) — стоит фильтровать входящие и обучать коллтрекинг/формы."
        )
    email_row = next((r for r in entry_points_rows if r["key"] == "email"), None)
    if email_row and email_row.get("metrika_total") and email_row["leads_direct"] < 5:
        entry_alerts.append(
            f"📧 На сайте зафиксировано {email_row['metrika_total']} копирований/кликов почты sales@, но в CRM с Директа с UTM пришло {email_row['leads_direct']}. Подключение email-трекинга вернёт атрибуцию этих заявок."
        )

    # --- 3. Топ поисковых запросов CRM (с реальными деньгами) ---
    q_agg = defaultdict(lambda: {
        "term": "", "leads": 0, "tier1": 0, "tier2": 0, "junk": 0,
        "deals": 0, "won_deals": 0, "revenue": 0, "in_progress": 0,
        "ai_sum": 0, "campaigns": set(),
    })
    for e in entities:
        utm = e.get("utm") or {}
        term = (utm.get("utm_term") or "").strip()
        if not term or term == "---autotargeting" or term.startswith("{"):
            continue
        tk = term.lower()
        qa = q_agg[tk]
        if not qa["term"]:
            qa["term"] = term
        if e.get("direct_campaign"):
            qa["campaigns"].add(e["direct_campaign"])
        st_l = (e.get("status") or "").lower()
        tier_l = (e.get("lead_tier") or "").lower()
        amt = int(e.get("amount") or 0)
        if e.get("lead_id"):
            qa["leads"] += 1
            qa["ai_sum"] += int(e.get("ai_score", 50) or 50)
            if "1 ур" in tier_l:
                qa["tier1"] += 1
            elif "2 ур" in tier_l:
                qa["tier2"] += 1
            elif "некачеств" in st_l or "брак" in st_l:
                qa["junk"] += 1
        if e.get("deal_id") and amt > 0:
            qa["deals"] += 1
            if "успешн" in st_l:
                qa["won_deals"] += 1
                qa["revenue"] += amt
            elif "провален" not in st_l and "отказ" not in st_l:
                qa["in_progress"] += amt

    top_crm_queries = []
    for _, qa in sorted(
        q_agg.items(),
        key=lambda kv: (kv[1]["revenue"], kv[1]["won_deals"], kv[1]["deals"], kv[1]["tier1"], kv[1]["leads"]),
        reverse=True,
    )[:30]:
        lds = qa["leads"] or 1
        top_crm_queries.append({
            "term": qa["term"],
            "leads": qa["leads"],
            "tier1": qa["tier1"],
            "tier2": qa["tier2"],
            "junk": qa["junk"],
            "deals": qa["deals"],
            "won_deals": qa["won_deals"],
            "revenue": qa["revenue"],
            "in_progress": qa["in_progress"],
            "ai_score": round(qa["ai_sum"] / lds),
            "campaign": next(iter(qa["campaigns"])) if qa["campaigns"] else "-",
        })

    # --- 4. Анализ брака ---
    total_leads_cnt = sum(1 for e in entities if e.get("lead_id"))
    junk_share = round(junk_total / total_leads_cnt * 100, 1) if total_leads_cnt > 0 else 0.0
    junk_analysis = {
        "total": junk_total,
        "share_pct": junk_share,
        "by_campaign": [{"name": k, "count": v} for k, v in sorted(junk_by_camp.items(), key=lambda x: -x[1])[:8]],
        "by_entry": [{"name": k, "count": v} for k, v in sorted(junk_by_entry.items(), key=lambda x: -x[1])[:7]],
        "top_words": [{"word": k, "count": v} for k, v in sorted(junk_words.items(), key=lambda x: -x[1])[:15]],
    }

    # --- 5. Дневной тренд (DirectStat + CRM) ---
    by_day = defaultdict(lambda: {"date": "", "cost": 0, "clicks": 0, "impr": 0, "leads": 0, "deals": 0, "revenue": 0})
    for st in (direct_stats_rows or []):
        d = (st.date or "")[:10]
        if not d:
            continue
        row = by_day[d]
        row["date"] = d
        row["cost"] += int(st.cost or 0)
        row["clicks"] += int(st.clicks or 0)
        row["impr"] += int(st.impressions or 0)

    seen_d = set()
    for e in entities:
        dt = _parse_ev_dt(e.get("time"))
        if not dt:
            continue
        d = dt.strftime("%Y-%m-%d")
        row = by_day[d]
        row["date"] = d
        if e.get("lead_id"):
            row["leads"] += 1
        did = str(e.get("deal_id") or "")
        if did and did not in seen_d and int(e.get("amount") or 0) > 0:
            seen_d.add(did)
            row["deals"] += 1
            if e.get("status") == "Сделка успешна":
                row["revenue"] += int(e.get("amount") or 0)

    daily_series = [by_day[d] for d in sorted(by_day.keys())]

    # --- 6. Executive AI Health Score & Top Global Alerts (Синхронизация с ROI Guard и SPV-AI) ---
    def _plural_camp(n: int) -> str:
        n = abs(int(n))
        if n % 10 == 1 and n % 100 != 11:
            return "кампания"
        if 2 <= (n % 10) <= 4 and not (12 <= (n % 100) <= 14):
            return "кампании"
        return "кампаний"

    def _plural_adj(n: int, f1: str, f2: str, f5: str) -> str:
        n = abs(int(n))
        if n % 10 == 1 and n % 100 != 11:
            return f1
        if 2 <= (n % 10) <= 4 and not (12 <= (n % 100) <= 14):
            return f2
        return f5

    rg_rows = (roi_guard or {}).get("campaigns") or (roi_guard or {}).get("rows") or []
    rg_by_cid = {str(r.get("cid")): r for r in rg_rows if isinstance(r, dict) and r.get("cid")}
    rg_sum = (roi_guard or {}).get("summary") or {}
    rg_enabled = bool((roi_guard or {}).get("enabled") or rg_sum.get("enabled") or rg_rows)

    all_camps_list = list(campaign_analytics.values())
    active_camps_list = [c for c in all_camps_list if str(c.get("state") or "").upper() == "ON"]
    active_camps_cnt = len(active_camps_list)
    active_cost = sum(int(c.get("cost") or 0) for c in active_camps_list)
    archived_cost = max(dir_cost - active_cost, 0)

    waste_camps = [c for c in all_camps_list if int(c.get("cost", 0) or 0) >= 5000 and int(c.get("leads", 0) or 0) == 0]
    waste_cost = sum(int(c.get("cost", 0) or 0) for c in waste_camps)
    waste_pct = round(waste_cost / dir_cost * 100, 1) if dir_cost > 0 else 0.0

    b2b_warmup_camps = []
    active_bleed_camps = []
    archived_waste_camps = []
    for wc in waste_camps:
        wcid = str(wc.get("campaign_id") or "")
        is_on = str(wc.get("state") or "").upper() == "ON"
        rg_row = rg_by_cid.get(wcid) or {}
        rg_st = rg_row.get("roi_status") or ""
        if is_on and (rg_st in ("working_b2b", "profitable") or bool(rg_row.get("is_protected_b2b"))):
            b2b_warmup_camps.append(wc)
        elif is_on:
            active_bleed_camps.append(wc)
        else:
            archived_waste_camps.append(wc)

    active_bleed_cost = sum(int(c.get("cost", 0) or 0) for c in active_bleed_camps)
    active_bleed_pct = round(active_bleed_cost / active_cost * 100, 1) if active_cost > 0 else 0.0
    b2b_warmup_cost = sum(int(c.get("cost", 0) or 0) for c in b2b_warmup_camps)
    archived_waste_cost = sum(int(c.get("cost", 0) or 0) for c in archived_waste_camps)

    dir_junk_total = sum(
        1 for e in entities
        if e.get("lead_id")
        and (e.get("direct_campaign") or "") not in ("", "SEO (Поиск)", "Без рекламной кампании")
        and ("некачеств" in (e.get("status") or "").lower() or "брак" in (e.get("status") or "").lower())
    )
    dir_junk_share = round(dir_junk_total / dir_leads * 100, 1) if dir_leads > 0 else 0.0

    total_pipeline = sum(c.get("in_progress", 0) for c in campaign_analytics.values()) + int(seo_summary.get("in_progress", 0) or 0) + int(no_ad.get("in_progress", 0) or 0)

    score = 78
    romi = float(direct_summary.get("romi", 0) or 0)
    if romi >= 100:
        score += 12
    elif romi >= 0:
        score += 5
    elif total_pipeline >= max(active_cost, dir_cost) * 2 and (dir_leads > 0 or active_cost > 0):
        score += 2
    else:
        score -= 8
    score -= min(round(active_bleed_pct * 0.45), 22)
    if archived_waste_cost > 0 and dir_cost > 0 and (archived_waste_cost / dir_cost * 100.0) >= 25.0:
        score -= 5
    score -= min(round(dir_junk_share * 0.22), 12)
    if junk_share >= 70.0:
        score -= 3
    if attr_dir_extra > 10:
        score -= 5
    elif attr_dir_extra > 4:
        score -= 2
    if (ml_bundle or {}).get("ready"):
        score += 3
    if rg_enabled and active_bleed_cost == 0:
        score += 3
    health_score = max(15, min(98, int(score)))

    exec_alerts = []
    if active_bleed_camps:
        top_wc = sorted(active_bleed_camps, key=lambda x: -x["cost"])[:3]
        names_str = ", ".join(c["name"] for c in top_wc)
        n_ab = len(active_bleed_camps)
        exec_alerts.append({
            "severity": "critical",
            "tag": "Слив активных РК",
            "title": f"{n_ab} {_plural_adj(n_ab, 'активная', 'активные', 'активных')} {_plural_camp(n_ab)} без защиты: {active_bleed_cost:,} ₽ ({active_bleed_pct}% активного расхода) и 0 лидов".replace(",", " "),
            "text": f"Крупнейшие: {names_str}. Откройте «▾» под ними или вкладку «Кампании Директа» для чистки ключей и ставок.",
        })
    elif b2b_warmup_camps:
        top_bw = sorted(b2b_warmup_camps, key=lambda x: -x["cost"])[:2]
        names_str = ", ".join(c["name"] for c in top_bw)
        n_bw = len(b2b_warmup_camps)
        arch_note = f" В архиве за период: {archived_waste_cost:,} ₽.".replace(",", " ") if archived_waste_cost > 0 else ""
        exec_alerts.append({
            "severity": "warning",
            "tag": "Прогрев B2B (SPV-AI)",
            "title": f"{n_bw} {_plural_camp(n_bw)} на B2B-прогреве: {b2b_warmup_cost:,} ₽ без лидов (критичного слива 0 ₽)".replace(",", " "),
            "text": f"Под защитой ROI Guard: {names_str}. Идёт ранняя чистка ключей/минус-слов/АТ в длинном цикле.{arch_note}",
        })
    elif archived_waste_camps:
        top_ar = sorted(archived_waste_camps, key=lambda x: -x["cost"])[:3]
        names_str = ", ".join(c["name"] for c in top_ar)
        n_ar = len(archived_waste_camps)
        exec_alerts.append({
            "severity": "warning",
            "tag": "Архив периода",
            "title": f"По активным РК слива 0 ₽ • В истории периода {n_ar} {_plural_adj(n_ar, 'остановленная', 'остановленные', 'остановленных')} {_plural_camp(n_ar)} ({archived_waste_cost:,} ₽)".replace(",", " "),
            "text": f"Крупнейшие архивные за период: {names_str}. Текущие {active_camps_cnt} активных РК работают без слива.",
        })
    else:
        exec_alerts.append({
            "severity": "growth",
            "tag": "Контроль бюджета",
            "title": f"Активного слива бюджета за период нет (0 ₽)",
            "text": f"Все {active_camps_cnt} активных РК (расход {active_cost:,} ₽) укладываются в пороги защиты ROI Guard и SPV-AI.".replace(",", " "),
        })

    if attr_dir_extra >= 5:
        exec_alerts.append({
            "severity": "warning",
            "tag": "Потеря UTM (Метрика → CRM)",
            "title": f"~{attr_dir_extra} обращений с Директа (почта/звонки) осели в «Без меток»",
            "text": f"В CRM с UTM попали {dir_leads} лидов; с учётом скрытых касаний в Метрике реальный CPL Директа ~{attr_dir_cpl:,} ₽.".replace(",", " "),
        })
    else:
        exec_alerts.append({
            "severity": "growth",
            "tag": "Атрибуция UTM",
            "title": "Передача UTM из Директа в CRM стабильна",
            "text": f"Оценка неатрибутированных обращений с сайта за период минимальна (~{attr_dir_extra} при {dir_leads} лидах с UTM).",
        })

    if junk_total > 0:
        top_jc = junk_analysis["by_campaign"][0] if junk_analysis["by_campaign"] else {"name": "-", "count": 0}
        exec_alerts.append({
            "severity": "warning" if dir_junk_share >= 45 else "info",
            "tag": "Качество лидов CRM",
            "title": f"Брак Директ: {dir_junk_total} ({dir_junk_share}%) • Всего в CRM: {junk_total} ({junk_share}%)",
            "text": f"Больше всего брака идёт из «{top_jc['name']}» ({top_jc['count']} шт.). В таблице ниже доступен фильтр риска SPV-AI.",
        })

    ml_pub = get_ml_public_status(ml_bundle) if ml_bundle else {}
    spv_note = (
        f" Контроль SPV-AI ({ml_pub.get('champion') or 'Blend'}): OOF {ml_pub.get('clf_accuracy') or ml_pub.get('oof_accuracy') or 0}% / AUC {ml_pub.get('oof_auc') or 0}%."
        if ml_pub.get("ready") else ""
    )
    exec_alerts.append({
        "severity": "growth",
        "tag": "Воронка и SPV-AI",
        "title": f"В активной работе сделки на {total_pipeline:,} ₽".replace(",", " "),
        "text": (
            f"Топ запрос CRM: «{top_crm_queries[0]['term']}» ({top_crm_queries[0]['leads']} лидов, {top_crm_queries[0]['revenue']:,} ₽).{spv_note}".replace(",", " ")
            if top_crm_queries else f"Накапливается статистика по запросам с выручкой.{spv_note}"
        ),
    })

    ai_exec = {
        "health_score": health_score,
        "health_class": "success" if health_score >= 70 else ("wait" if health_score >= 45 else "bad"),
        "waste_cost": waste_cost,
        "waste_pct": waste_pct,
        "waste_count": len(waste_camps),
        "active_camps_cnt": active_camps_cnt,
        "active_cost": active_cost,
        "archived_cost": archived_cost,
        "active_bleed_cost": active_bleed_cost,
        "active_bleed_pct": active_bleed_pct,
        "active_bleed_count": len(active_bleed_camps),
        "b2b_warmup_cost": b2b_warmup_cost,
        "b2b_warmup_count": len(b2b_warmup_camps),
        "archived_waste_cost": archived_waste_cost,
        "archived_waste_count": len(archived_waste_camps),
        "dir_junk_total": dir_junk_total,
        "dir_junk_share": dir_junk_share,
        "total_pipeline": total_pipeline,
        "attr_dir_extra": attr_dir_extra,
        "junk_total": junk_total,
        "junk_share": junk_share,
        "period_label": period_label or "",
        "alerts": exec_alerts,
    }

    return {
        "ai_exec": ai_exec,
        "channel_insights": channel_insights,
        "entry_alerts": entry_alerts,
        "top_crm_queries": top_crm_queries,
        "junk_analysis": junk_analysis,
        "daily_series": daily_series,
    }
