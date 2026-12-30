"""Единый санитайзер и авто-исправитель синтаксиса, опечаток и лимитов Яндекс.Директа (v5)."""
import re

STOP_WORDS_RU = {
    "и", "в", "во", "на", "с", "со", "по", "для", "от", "к", "из", "за", "о", "об", "у", "до", "при", "без", "над", "под",
}

MEDICAL_TYPO_RULES = [
    (r"колькоскоп([а-яё]*)", r"кольпоскоп\1"),
    (r"кальпоскоп([а-яё]*)", r"кольпоскоп\1"),
    (r"инектор([а-яё]*)", r"инжектор\1"),
    (r"инжекор([а-яё]*)", r"инжектор\1"),
    (r"инжэктор([а-яё]*)", r"инжектор\1"),
    (r"ренген([а-яё]*)", r"рентген\1"),
    (r"рентгэн([а-яё]*)", r"рентген\1"),
    (r"ринтген([а-яё]*)", r"рентген\1"),
    (r"тамограф([а-яё]*)", r"томограф\1"),
    (r"томаграф([а-яё]*)", r"томограф\1"),
    (r"флюрограф([а-яё]*)", r"флюорограф\1"),
    (r"флюраграф([а-яё]*)", r"флюорограф\1"),
    (r"флюорогроф([а-яё]*)", r"флюорограф\1"),
    (r"мамограф([а-яё]*)", r"маммограф\1"),
    (r"моммограф([а-яё]*)", r"маммограф\1"),
    (r"дефибрилятор([а-яё]*)", r"дефибриллятор\1"),
    (r"дифибрилятор([а-яё]*)", r"дефибриллятор\1"),
    (r"дифибриллятор([а-яё]*)", r"дефибриллятор\1"),
    (r"дефебрилятор([а-яё]*)", r"дефибриллятор\1"),
    (r"стерилизотор([а-яё]*)", r"стерилизатор\1"),
    (r"стерелизатор([а-яё]*)", r"стерилизатор\1"),
    (r"рициркулятор([а-яё]*)", r"рециркулятор\1"),
    (r"рецеркулятор([а-яё]*)", r"рециркулятор\1"),
    (r"каагулятор([а-яё]*)", r"коагулятор\1"),
    (r"коогулятор([а-яё]*)", r"коагулятор\1"),
    (r"куагулятор([а-яё]*)", r"коагулятор\1"),
    (r"индоскоп([а-яё]*)", r"эндоскоп\1"),
    (r"эндаскоп([а-яё]*)", r"эндоскоп\1"),
    (r"бранхоскоп([а-яё]*)", r"бронхоскоп\1"),
    (r"гистироскоп([а-яё]*)", r"гистероскоп\1"),
    (r"гестероскоп([а-яё]*)", r"гистероскоп\1"),
    (r"лапороскоп([а-яё]*)", r"лапароскоп\1"),
    (r"лопароскоп([а-яё]*)", r"лапароскоп\1"),
    (r"афтаклав([а-яё]*)", r"автоклав\1"),
    (r"автоклаф([а-яё]*)", r"автоклав\1"),
    (r"ультрозвук([а-яё]*)", r"ультразвук\1"),
    (r"бенокулярн([а-яё]*)", r"бинокулярн\1"),
    (r"бинакулярн([а-яё]*)", r"бинокулярн\1"),
    (r"медалянс([а-яё]*)", r"DemoMed\1"),
]

_COMPILED_TYPOS = [(re.compile(r"\b" + pat + r"\b", re.IGNORECASE), rep) for pat, rep in MEDICAL_TYPO_RULES]


def _apply_case(orig: str, repl: str) -> str:
    if not orig or not repl:
        return repl
    if len(orig) > 1 and orig.isupper():
        return repl.upper()
    if orig[0].isupper():
        return repl[0].upper() + repl[1:]
    return repl


def fix_b2b_medical_typos(text: str) -> str:
    if not text:
        return ""
    s = str(text)
    for rx, rep in _COMPILED_TYPOS:
        s = rx.sub(lambda m, r=rep: _apply_case(m.group(0), m.expand(r)), s)
    return s


def normalize_href_utm(href: str) -> str:
    s = str(href or "").strip()
    if not s:
        return ""
    for mac in ("keyword", "campaign_id", "adgroup_id", "gbid", "ad_id", "phrase_id", "source", "source_type", "position", "position_type", "region_name", "region_id", "device_type", "match_type", "creative_id", "adtarget_id", "addphrases", "retargeting_id"):
        s = re.sub(rf"%7b{mac}%7d", "{" + mac + "}", s, flags=re.IGNORECASE)
    return s


def _normalize_dashes(s: str) -> str:
    return s.replace("—", "-").replace("–", "-").replace("−", "-").replace("―", "-")


def sanitize_direct_keyword(raw: str, *, fix_typos: bool = True, preserve_operators: bool = True, max_words: int = 7) -> str:
    s = str(raw or "").replace("·", "-").strip().lower()
    if not s:
        return ""
    s = _normalize_dashes(s)
    s = re.sub(r"\bб\s*/\s*у\b", "бу", s)
    if fix_typos:
        s = fix_b2b_medical_typos(s)

    if preserve_operators:
        s = re.sub(r"[^a-zа-яё0-9\s\-\+!\"\[\]]+", " ", s)
    else:
        s = re.sub(r"[^a-zа-яё0-9\s\-]+", " ", s)

    s = re.sub(r"-{2,}", "-", s)
    s = re.sub(r"([a-zа-яё0-9])-(?=$|\s)", r"\1", s)
    s = re.sub(r"(?:^|\s)-(?=$|\s)", " ", s)

    raw_tokens = [t for t in re.split(r"\s+", s.strip()) if t]
    pos_tokens, neg_tokens, seen_norm = [], [], set()

    for tok in raw_tokens:
        t = tok.strip("\"'[](){}")
        if not t:
            continue
        is_neg = False
        prefix = ""
        if preserve_operators and t.startswith("-") and len(t) > 1:
            is_neg = True
            t = t.lstrip("-")
        elif not preserve_operators:
            t = t.lstrip("-+!")
        if preserve_operators and not is_neg and t[0] in ("+", "!") and len(t) > 1:
            prefix = t[0]
            t = t[1:].lstrip("+!")

        t = re.sub(r"^[+!\"\[\]-]+|[+!\"\[\]-]+$", "", t)
        t = re.sub(r"-{2,}", "-", t)
        if not t or not re.search(r"[a-zа-яё0-9]", t):
            continue

        segs = [sg[:35] for sg in t.split("-") if sg and re.search(r"[a-zа-яё0-9]", sg)]
        if not segs:
            continue
        t_clean = "-".join(segs)[:35].strip("-")
        if not t_clean:
            continue

        norm_key = t_clean.lower()
        if norm_key in seen_norm:
            continue
        seen_norm.add(norm_key)

        if is_neg:
            neg_tokens.append("-" + t_clean)
        else:
            pos_tokens.append(prefix + t_clean)

    if not pos_tokens and neg_tokens:
        pos_tokens = [nt.lstrip("-") for nt in neg_tokens]
        neg_tokens = []

    if not pos_tokens:
        return ""

    total = pos_tokens + neg_tokens
    if len(total) > max_words:
        trimmed_pos = [w for w in pos_tokens if w.lstrip("+!") not in STOP_WORDS_RU]
        if not trimmed_pos:
            trimmed_pos = pos_tokens
        pos_tokens = trimmed_pos[:max_words]
        rem_slots = max(0, max_words - len(pos_tokens))
        neg_tokens = neg_tokens[:rem_slots]

    res = " ".join(pos_tokens + neg_tokens).strip()
    if fix_typos:
        res = fix_b2b_medical_typos(res)
    return res[:200].strip()


def hard_repair_direct_keyword(raw: str) -> str:
    """Аварийное восстановление фразы при отклонении API: убирает ВСЕ операторы и дефисы."""
    s = sanitize_direct_keyword(raw, fix_typos=True, preserve_operators=False, max_words=6)
    s = re.sub(r"[^a-zа-яё0-9\s]+", " ", s.lower())
    toks, seen = [], set()
    for w in s.split():
        w = w[:30]
        if w and w not in seen:
            seen.add(w)
            toks.append(w)
        if len(toks) >= 6:
            break
    return " ".join(toks).strip()


def sanitize_direct_negative(raw: str, *, fix_typos: bool = True) -> str:
    s = str(raw or "").strip().lower()
    if not s:
        return ""
    s = _normalize_dashes(s)
    s = re.sub(r"\bб\s*/\s*у\b", "бу", s)
    if fix_typos:
        s = fix_b2b_medical_typos(s)
    s = s.lstrip("-").strip()
    s = re.sub(r"[^a-zа-яё0-9\s\-\+!\"]+", " ", s)
    s = re.sub(r"-{2,}", "-", s)
    s = re.sub(r"([a-zа-яё0-9])-(?=$|\s)", r"\1", s)
    s = re.sub(r"(?:^|\s)-(?=$|\s)", " ", s)
    toks, seen = [], set()
    for t in re.split(r"\s+", s.strip()):
        t = t.strip("-")
        t = re.sub(r"[+!\"]+$", "", t)
        if not t or not re.search(r"[a-zа-яё0-9]", t):
            continue
        pref = ""
        if t[0] in ("+", "!") and len(t) > 1:
            pref = t[0]
            t = t[1:]
        t = re.sub(r"[^a-zа-яё0-9\-]+", "", t).strip("-")[:35]
        if not t or t in seen:
            continue
        seen.add(t)
        toks.append(pref + t)
        if len(toks) >= 7:
            break
    out = " ".join(toks).strip()
    return out if len(out) >= 2 else ""


def clip_ad_text(s: str, limit: int) -> str:
    txt = re.sub(r"\s+", " ", str(s or "")).strip()
    if len(txt) <= limit:
        return txt.rstrip(" ,;:-")
    cut = txt[:limit]
    if " " in cut and len(cut.rsplit(" ", 1)[0]) >= max(8, int(limit * 0.55)):
        cut = cut.rsplit(" ", 1)[0]
    return cut.rstrip(" ,;:-")


# middle dot (·) forbidden by Direct Code 5002
def _clean_ad_copy_line(raw: str, limit: int) -> str:
    s = re.sub(r"\s+", " ", str(raw or "")).strip()
    if not s:
        return ""
    s = fix_b2b_medical_typos(s)
    s = re.sub(r"([A-Za-zА-Яа-яЁё0-9])-+(?=$|[\s,.;:!?()\"»])", r"\1", s)
    s = re.sub(r"(^|[\s(«\"])-+(?=[A-Za-zА-Яа-яЁё0-9])", r"\1", s)
    s = re.sub(r"!{2,}", "!", s)
    s = re.sub(r"\?{2,}", "?", s)
    s = re.sub(r"\.{3,}", "...", s)
    if s.count("!") > 1:
        idx = s.find("!")
        s = s[:idx + 1] + s[idx + 1:].replace("!", ".")
    s = re.sub(r"\s+", " ", s).strip()
    if s and s[0].isalpha() and s[0].islower():
        s = s[0].upper() + s[1:]
    return clip_ad_text(s, limit)


def sanitize_display_path(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    s = _normalize_dashes(s).replace("\\", "/").replace(" ", "-")
    s = re.sub(r"[^A-Za-zА-Яа-яЁё0-9№_/-]+", "-", s)
    s = re.sub(r"-*/-*", lambda m: "/" if "/" in m.group(0) else "-", s)
    s = re.sub(r"/{2,}", "/", s)
    s = re.sub(r"-{2,}", "-", s)
    s = s.strip("/-")
    return s[:20].strip("/-")


def sanitize_direct_ad_fields(title1: str = "", title2: str = "", text: str = "", href: str = "", display_path: str = "") -> dict:
    return {
        "title1": _clean_ad_copy_line(title1, 56),
        "title2": _clean_ad_copy_line(title2, 30),
        "text": _clean_ad_copy_line(text, 81),
        "href": normalize_href_utm(href),
        "display_path": sanitize_display_path(display_path),
    }


def _clean_sitelink_text(raw: str, limit: int) -> str:
    import re as _re
    s = str(raw or "").replace("•", ",").replace("—", "-").replace("–", "-")
    s = s.replace("!", ".").replace("?", "")
    s = _re.sub(r"[^A-Za-zА-Яа-яЁё0-9\s.,:;()/%+-]+", " ", s)
    return _clean_ad_copy_line(s.replace("!", ".").replace("?", ""), limit)


def sanitize_sitelink_fields(title: str = "", href: str = "", description: str = "") -> dict:
    return {
        "title": _clean_sitelink_text(title, 30),
        "href": normalize_href_utm(href),
        "description": _clean_sitelink_text(description, 60),
    }



def build_quality_utm_url(base_url: str, master_code: str = "c1", group_slug: str = "main", role: str = "ad", sub_slug: str = "") -> str:
    """Формирует эталонную сквозную UTM-ссылку Яндекс.Директа для точной атрибуции в Bitrix24, Метрике и SPV Analytics."""
    from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse
    raw = str(base_url or "https://example-clinic.ru/").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://example-clinic.ru/" + raw.lstrip("/")
    pr = urlparse(raw)
    drop_keys = {"utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "yclid", "etext", "from", "_openstat"}
    kept = [(k, v) for k, v in parse_qsl(pr.query, keep_blank_values=False) if k.lower() not in drop_keys]

    mc = re.sub(r"[^a-z0-9_]", "", str(master_code or "c1").lower())[:12] or "c1"
    gs = re.sub(r"[^a-z0-9_]", "_", str(group_slug or "main").lower()).strip("_")[:28] or "main"
    rl = re.sub(r"[^a-z0-9_]", "_", str(role or "ad").lower()).strip("_")[:20] or "ad"
    if sub_slug:
        ss = re.sub(r"[^a-z0-9_]", "_", str(sub_slug).lower()).strip("_")[:18]
        if ss:
            rl = f"{rl}_{ss}"[:24]

    utm_content = (
        f"m_{mc}-ag_{gs}-cid_{{campaign_id}}-gid_{{gbid}}-aid_{{ad_id}}-pid_{{phrase_id}}"
        f"-src_{{source_type}}-dom_{{source}}-dev_{{device_type}}-pos_{{position_type}}{{position}}"
        f"-reg_{{region_id}}-mt_{{match_type}}-role_{rl}"
    )
    prefix_q = urlencode(kept)
    utm_q = (
        "utm_source=yandex&utm_medium=cpc&utm_campaign={campaign_id}"
        f"&utm_content={utm_content}&utm_term={{keyword}}"
    )
    final_q = f"{prefix_q}&{utm_q}" if prefix_q else utm_q
    path = pr.path or "/"
    out = urlunparse((pr.scheme or "https", pr.netloc or "example-clinic.ru", path, "", final_q, ""))
    return normalize_href_utm(out)[:950]
