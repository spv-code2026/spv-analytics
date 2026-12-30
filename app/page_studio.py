import os
import re
import time
import json
import logging
from html.parser import HTMLParser
from datetime import datetime, timedelta
from urllib.parse import urlparse, urljoin, parse_qsl, urlencode, urlunparse
import httpx

from app.database import (
    Event, DirectStat, DirectCampaign, CompressedSnapshot,
    save_compressed_snapshot, load_compressed_snapshot,
)
from app.local_ai import (
    get_ml_bundle, score_queries_with_ai, record_ai_learning_outcomes,
)
from app.direct_sanitizer import (
    sanitize_direct_keyword,
    sanitize_direct_negative,
    sanitize_direct_ad_fields,
    sanitize_sitelink_fields,
    fix_b2b_medical_typos,
)
from app.campaign_advisor import (
    _direct_token, _direct_post, _fetch_all_keywords_direct,
    _ru_stem, _norm_kw_text, _spawn_bg_ml_retrain,
    STOP_TOKEN_CANDIDATES, SAFE_BUYER_AND_PROD_WORDS,
    apply_direct_optimization,
)

logger = logging.getLogger(__name__)

UNIVERSAL_B2B_NEGATIVES = [
    "бу", "б/у", "авито", "инструкция", "ремонт", "схема", "чертеж", "скачать",
    "форум", "отзывы", "вакансия", "работа", "резюме", "бесплатно", "самостоятельно",
    "своими", "руками", "алиэкспресс", "aliexpress", "ozon", "озон", "wildberries",
    "вайлдберриз", "ветеринарный", "домашний", "детский", "реферат", "курсовая",
    "учебник", "презентация", "картинки", "фото", "википедия",
]

SAFE_SHORT_ACRONYMS = {"КТ", "РУ", "КП", "РФ", "УЗ", "МР", "ИВ", "НД", "ДЦ", "РН", "ФЗ"}


def normalize_target_url(raw_url: str) -> str:
    u = (raw_url or "").strip()
    if not u:
        return ""
    if u.startswith("/"):
        u = "https://example-clinic.ru" + u
    elif not re.match(r"^https?://", u, re.I):
        if "." in u.split("/")[0]:
            u = "https://" + u
        else:
            u = "https://example-clinic.ru/" + u.lstrip("/")
    pr = urlparse(u)
    clean_q = [(k, v) for k, v in parse_qsl(pr.query, keep_blank_values=False) if not k.lower().startswith("utm_") and k.lower() != "yclid"]
    return urlunparse((pr.scheme or "https", pr.netloc, pr.path or "/", pr.params, urlencode(clean_q), ""))


def _clip_ad_text(s: str, limit: int) -> str:
    txt = re.sub(r"\s+", " ", (s or "").strip())
    if len(txt) <= limit:
        return txt
    cut = txt[:limit].rsplit(" ", 1)[0].strip(" ,.;:-—")
    return cut if len(cut) >= max(8, limit // 2) else txt[:limit].strip()


class _PageDOMParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_tag = []
        self.skip_depth = 0
        self.hf_depth = 0
        self.title = ""
        self.meta_desc = ""
        self.canonical = ""
        self.h1 = []
        self.h2 = []
        self.h3 = []
        self.buttons = []
        self.breadcrumbs = []
        self.forms_count = 0
        self.inputs_count = 0
        self.tables_count = 0
        self.images_total = 0
        self.images_no_alt = 0
        self.videos_or_pdfs = 0
        self.links_tel = []
        self.links_mail = []
        self.all_text_parts = []
        self.main_text_parts = []
        self._cur_buf = []
        self._capture_stack = []

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        attr = dict(attrs or [])
        cls_id = f"{attr.get('class', '')} {attr.get('id', '')}".lower()
        self.in_tag.append(t)

        if t in ("script", "style", "noscript", "svg"):
            self.skip_depth += 1
            return
        if t in ("header", "footer", "nav") or any(x in cls_id for x in ("navbar", "footer-wrap", "cookie")):
            self.hf_depth += 1

        if t == "title":
            self._capture_stack.append(("title", []))
        elif t == "meta" and (attr.get("name") or "").lower() == "description":
            self.meta_desc = (attr.get("content") or "").strip()
        elif t == "link" and "canonical" in (attr.get("rel") or "").lower():
            self.canonical = (attr.get("href") or "").strip()
        elif t in ("h1", "h2", "h3"):
            self._capture_stack.append((t, []))
        elif t == "form":
            self.forms_count += 1
        elif t == "input":
            itype = (attr.get("type") or "text").lower()
            if itype == "submit":
                val = (attr.get("value") or "").strip()
                if val:
                    self.buttons.append(val[:60])
            elif itype != "hidden":
                self.inputs_count += 1
        elif t == "button":
            self._capture_stack.append(("btn", []))
        elif t == "a":
            href = (attr.get("href") or "").strip()
            if href.startswith("tel:"):
                self.links_tel.append(href[4:].strip())
            elif href.startswith("mailto:"):
                self.links_mail.append(href[7:].split("?")[0].strip())
            if ".pdf" in href.lower():
                self.videos_or_pdfs += 1
            if any(x in cls_id for x in ("btn", "button", "cta", "order", "kp", "buy")):
                self._capture_stack.append(("btn", []))
            if "breadcrumb" in cls_id:
                self._capture_stack.append(("bc", []))
        elif t == "img":
            src = (attr.get("src") or attr.get("data-src") or "").lower()
            if src and not src.startswith("data:image/svg") and "metrica" not in src and "mc.yandex" not in src:
                self.images_total += 1
                if not (attr.get("alt") or "").strip():
                    self.images_no_alt += 1
        elif t == "table":
            self.tables_count += 1
        elif t in ("video", "iframe"):
            src = (attr.get("src") or "").lower()
            if "youtube" in src or "rutube" in src or "vk.com/video" in src or t == "video":
                self.videos_or_pdfs += 1

    def handle_endtag(self, tag):
        t = tag.lower()
        if self.in_tag and self.in_tag[-1] == t:
            self.in_tag.pop()
        if t in ("script", "style", "noscript", "svg"):
            if self.skip_depth > 0:
                self.skip_depth -= 1
            return
        if t in ("header", "footer", "nav") and self.hf_depth > 0:
            self.hf_depth -= 1

        if self._capture_stack:
            kind, buf = self._capture_stack[-1]
            if (kind == t) or (kind == "btn" and t in ("button", "a")) or (kind == "bc" and t == "a"):
                self._capture_stack.pop()
                txt = re.sub(r"\s+", " ", "".join(buf)).strip()
                if txt:
                    if kind == "title" and not self.title:
                        self.title = txt[:240]
                    elif kind == "h1":
                        self.h1.append(txt[:240])
                    elif kind == "h2":
                        self.h2.append(txt[:160])
                    elif kind == "h3":
                        self.h3.append(txt[:160])
                    elif kind == "btn" and len(txt) <= 60:
                        self.buttons.append(txt)
                    elif kind == "bc" and len(txt) <= 80:
                        self.breadcrumbs.append(txt)

    def handle_data(self, data):
        if self.skip_depth > 0 or not data:
            return
        txt = re.sub(r"\s+", " ", data).strip()
        if not txt:
            return
        for _, buf in self._capture_stack:
            buf.append(" " + txt)
        self.all_text_parts.append(txt)
        if self.hf_depth == 0:
            self.main_text_parts.append(txt)


def _extract_product_identity(parsed: _PageDOMParser, final_url: str) -> dict:
    raw_h1 = (parsed.h1[0] if parsed.h1 else "") or ""
    raw_title = parsed.title or ""
    base_name = raw_h1 or raw_title
    # Очищаем типовые брендовые хвосты сайта
    base_name = re.sub(r"\s*[|\-—–]\s*(?:DemoMed|Med[- ]?Alliance|купить.*|цена.*)$", "", base_name, flags=re.I).strip()
    base_name = re.sub(r"^(?:Купить\s+)", "", base_name, flags=re.I).strip()
    base_name = re.sub(r"\b([A-Za-zА-Яа-яЁё0-9]{1,10})\s+-\s+([A-Za-zА-Яа-яЁё0-9]{1,8})\b", r"\1-\2", base_name)
    if not base_name:
        slug = urlparse(final_url).path.strip("/").split("/")[-1]
        base_name = re.sub(r"[-_]+", " ", slug).strip() or "Медицинское оборудование"

    words = re.findall(r"[A-Za-zА-Яа-яЁё0-9\-]+", base_name)
    brand_or_model = []
    ru_type_words = []
    stop_core = {"купить", "цена", "цены", "москва", "россия", "доставка", "каталог", "оборудование", "медицинский", "медицинское", "медицинская", "медицинской", "аппарат", "система", "устройство", "для", "при", "под", "техники"}
    for w in words:
        wl = w.lower()
        if re.search(r"[A-Za-z]", w) or re.search(r"\d", w):
            if len(w) >= 2 and wl not in ("html", "php", "www"):
                brand_or_model.append(w)
        elif re.search(r"[а-яё]", wl) and len(wl) >= 4 and wl not in stop_core:
            ru_type_words.append(wl)

    # Формируем осмысленное короткое название без обрыва прилагательного перед существительным
    sn_words = words[:5] if words else []
    if len(words) > 5 and sn_words and (sn_words[-1].lower() in ("и", "для", "с", "по", "в") or re.search(r"(ой|ей|ый|ая|ое|ие|ого|ому|ых|их)$", sn_words[-1].lower())):
        sn_words = words[:6]
    short_name = " ".join(sn_words) if sn_words else base_name
    is_service_page = any(w in base_name.lower() or w in final_url.lower() for w in ("сервис", "ремонт", "обслуживан", "монтаж", "/service"))

    # Чистое короткое ядро для поисковых подсказок (существительное + бренд/тип)
    ru_all = [w for w in words if re.search(r"[а-яё]", w, re.I) and w.lower() not in ("и", "для", "при", "под", "с", "по")]
    th_list = ru_all[:2]
    if len(ru_all) >= 3 and re.search(r"(ый|ая|ое|ие|ой|ей|ого|его|ская|ское|ской)$", (th_list[-1] if th_list else "").lower()):
        th_list = ru_all[:3]
    type_head = " ".join(th_list).strip()
    model_tail = " ".join(brand_or_model[:3]).strip()

    seeds = []
    for cand in (
        f"{type_head} {model_tail}".strip() if model_tail else "",
        f"{model_tail}".strip() if len(model_tail) >= 4 else "",
        short_name if len(short_name.split()) <= 4 else type_head,
        f"{type_head} медицинской техники".strip() if is_service_page and "техник" not in type_head.lower() else (f"{type_head} купить".strip() if type_head else ""),
        "ремонт медицинского оборудования" if is_service_page else "",
    ):
        c = re.sub(r"\s+", " ", cand or "").strip()
        if len(c) >= 4 and c.lower() not in {x.lower() for x in seeds}:
            seeds.append(c)
    if not seeds:
        seeds = [base_name[:50]]

    core_tokens = {w.lower() for w in words if len(w) >= 3} | {w.lower() for w in brand_or_model if len(w) >= 2}
    return {
        "product_name": base_name[:120],
        "short_name": short_name[:90],
        "type_head": type_head[:60],
        "model_tail": model_tail[:60],
        "is_service": is_service_page,
        "seeds": seeds[:4],
        "core_tokens": core_tokens,
    }


def _fetch_competitors_and_suggest(seeds: list, product_type: str = "", is_service: bool = False) -> dict:
    suggestions = []
    sug_commercial = []
    sug_negative = []
    seen_s = set()

    queries_to_ask = list(seeds[:3])
    if product_type and len(product_type) >= 4 and product_type.lower() not in {x.lower() for x in queries_to_ask}:
        queries_to_ask.append(product_type)
    if seeds:
        q0 = seeds[0]
        if "купить" not in q0.lower():
            queries_to_ask.append(f"{q0} купить")
        if "цена" not in q0.lower():
            queries_to_ask.append(f"{q0} цена")

    with httpx.Client(timeout=6) as cl:
        for q in queries_to_ask[:5]:
            try:
                r = cl.get("https://suggest.yandex.ru/suggest-ya.cgi", params={"part": q, "v": "4", "uil": "ru"})
                if r.status_code == 200:
                    data = r.json()
                    raw = data[1] if isinstance(data, list) and len(data) > 1 else []
                    for item in raw:
                        s = (item[0] if isinstance(item, list) else str(item)).strip()
                        sl = s.lower()
                        if not s or sl in seen_s:
                            continue
                        seen_s.add(sl)
                        suggestions.append(s)
                        if any(w in sl for w in ("бу", "б/у", "авито", "инструкция", "отзыв", "ремонт", "схема", "скачать", "форум", "ваканси", "своими")):
                            sug_negative.append(s)
                        elif any(w in sl for w in ("купить", "цена", "стоимость", "кп", "москва", "россия", "наличии", "характеристик", "официальн")):
                            sug_commercial.append(s)
            except Exception:
                pass

    competitors = []
    seen_doms = set()
    try:
        import xml.etree.ElementTree as ET
        if is_service:
            search_q = f"{seeds[0]} москва договор" if seeds else "ремонт и обслуживание медицинской техники москва"
        else:
            search_q = f"{seeds[0]} купить цена поставщик" if seeds else f"{product_type} купить цена"
        with httpx.Client(timeout=7, follow_redirects=True, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}) as cl:
            sr = cl.get("https://www.bing.com/search", params={"q": search_q, "mkt": "ru-RU", "setlang": "ru", "format": "rss"})
            if sr.status_code == 200 and "<item>" in sr.text:
                root = ET.fromstring(sr.text)
                for item in root.findall(".//item")[:14]:
                    title = (item.findtext("title") or "").strip()
                    link = (item.findtext("link") or "").strip()
                    desc = (item.findtext("description") or "").strip()
                    dom = urlparse(link).netloc.replace("www.", "").lower()
                    if not dom or dom in seen_doms:
                        continue
                    bad_doms = (
                        "example-clinic.ru", "yandex.", "ya.ru", "google.", "mail.ru", "vk.com", "dzen.ru",
                        "wildberries.", "ozon.", "avito.", "youtube.", "market.", "wikipedia.", "dns-shop.",
                        "gosuslugi.", "metro-cc.", "fabirlic.", "faberlic.", "komus.", "mvideo.", "vseinstrumenti.",
                    )
                    if any(b in dom for b in bad_doms):
                        continue
                    seed_toks = [w for w in re.findall(r"[a-zа-яё0-9]+", (seeds[0] if seeds else "").lower()) if len(w) >= 3]
                    blob_check = f"{title} {desc}".lower()
                    if not re.search(r"[а-яё]{4,}", blob_check):
                        continue
                    if seed_toks and not any((wt if len(wt) <= 4 else wt[:5]) in blob_check for wt in seed_toks):
                        continue
                    seen_doms.add(dom)
                    blob = f"{title} {desc}".lower()
                    offers = []
                    if any(w in blob for w in ("цен", "руб", "₽", "прайс")):
                        offers.append("Цена/прайс")
                    if "наличи" in blob:
                        offers.append("В наличии")
                    if "ру" in blob or "регистрац" in blob:
                        offers.append("РУ")
                    if "лизинг" in blob or "рассроч" in blob:
                        offers.append("Лизинг")
                    if "доставк" in blob:
                        offers.append("Доставка")
                    if "гарант" in blob:
                        offers.append("Гарантия")
                    competitors.append({
                        "domain": dom[:50],
                        "title": title[:115],
                        "desc": desc[:160],
                        "offers": offers or ["Коммерческая выдача"],
                    })
                    if len(competitors) >= 7:
                        break
    except Exception as ex:
        logger.debug(f"competitor search skip: {ex}")

    return {
        "suggestions": suggestions[:28],
        "commercial_ideas": sug_commercial[:14],
        "negative_ideas": sug_negative[:12],
        "competitors": competitors,
    }


def _build_page_cro_audit(parsed: _PageDOMParser, final_url: str, status_code: int, load_ms: int, ident: dict, metrika_stats: dict, competitors: list) -> dict:
    full_low = " ".join(parsed.all_text_parts).lower()
    main_low = " ".join(parsed.main_text_parts).lower()
    pname = ident["product_name"]

    has_price = bool(re.search(r"(\d[\d\s]{2,}\s*(?:₽|руб\.?|р\.))", main_low))
    has_price_on_request = ("по запросу" in main_low or "узнать цену" in main_low or "запросить цену" in main_low)
    has_ru = bool(re.search(r"(регистрационн\w*\s+удостоверен|\bрзн\b|\bфсз\b|\bру\s*№|\bру\s+минздрава|\bс\s+ру\b)", full_low))
    has_warranty = ("гаранти" in main_low)
    has_delivery = ("доставк" in main_low)
    has_leasing = ("лизинг" in full_low or "рассрочк" in full_low)
    has_service = ("сервис" in main_low or "пусконалад" in main_low or "ввод в эксплуатац" in main_low or "обучени" in main_low)
    has_stock = ("в наличии" in main_low or "на складе" in main_low or "срок поставк" in main_low)
    has_44fz = ("44-фз" in full_low or "223-фз" in full_low or "ктру" in full_low or "тендер" in full_low or "аукцион" in full_low)
    has_kp_cta = any(any(k in b.lower() for k in ("кп", "коммерческ", "узнать цену", "запросить", "заказать", "купить", "консультац")) for b in parsed.buttons)
    has_specs = parsed.tables_count > 0 or ("характеристик" in main_low and len(main_low) > 600)
    words_cnt = len(re.findall(r"[a-zа-яё0-9]+", main_low))
    h1_text = parsed.h1[0] if parsed.h1 else ""

    cards = []
    missing_elements = []
    change_recommendations = []
    strengths = []
    score = 92

    if status_code >= 400 or load_ms > 3500:
        score -= 22
        cards.append({
            "severity": "critical", "area": "Доступность и скорость загрузки",
            "problem": f"Страница вернула HTTP {status_code} за {load_ms} мс — рекламный трафик уйдёт в отказы до показа контента.",
            "solution": "Проверить доступность URL, кэширование и оптимизацию изображений (WebP), чтобы ответ сервера был < 600 мс и строго HTTP 200.",
            "impact": "Снижение отказов на 15–25%",
        })
        missing_elements.append("Быстрая загрузка / корректный HTTP 200")
    else:
        strengths.append(f"HTTP {status_code} ({load_ms} мс)")

    if not h1_text:
        score -= 14
        missing_elements.append("Заголовок H1 с точным названием модели и коммерческим оффером")
        cards.append({
            "severity": "critical", "area": "Первый экран и H1",
            "problem": "На странице отсутствует тег H1 — пользователь из Директа в первые 3 секунды не видит подтверждения, что попал именно на нужный аппарат.",
            "solution": f"Добавьте H1 на первый экран: «{pname} — поставка для клиник с РУ и гарантией» и подзаголовок со сроком отгрузки.",
            "impact": "Рост вовлечённости и снижение отказов на 10–18%",
        })
    else:
        strengths.append(f"H1: «{h1_text[:55]}»")
        if not any(w in h1_text.lower() for w in ("купить", "кп", "ру", "гарант", "поставк", "клиник")):
            change_recommendations.append(f"Усилить первый экран рядом с H1 «{h1_text[:45]}»: добавить УТП («Официальная поставка • РУ Минздрава • Лизинг и 44-ФЗ • Отгрузка со склада»)")

    if not has_price and not has_price_on_request:
        score -= 12
        missing_elements.append("Блок цены / ориентира стоимости «от ... ₽» или заметной кнопки «Получить КП с ценой за 15 минут»")
        cards.append({
            "severity": "warning", "area": "Цена и коммерческое предложение",
            "problem": "На первом экране и в теле страницы не найдена ни точная цена (₽), ни явный сценарий расчёта КП. Конкуренты в поиске показывают цену/вилку или «КП за 15 мин», забирая часть заявок.",
            "solution": f"Добавьте блок цены «от ... ₽ (с НДС / 0% НДС при наличии РУ)» или чёткий бейдж «Расчёт цены и КП за 15 мин под комплектацию вашей клиники» рядом с кнопкой.",
            "impact": "Рост конверсии в заявку на +1.5–3%",
        })
    elif has_price_on_request and not has_price:
        score -= 5
        change_recommendations.append("Сейчас цена скрыта («по запросу») — добавьте хотя бы ориентир «от ... ₽» или диапазон комплектаций, чтобы отсечь нецелевые клики ещё до звонка и повысить доверие B2B-клиник.")
        cards.append({
            "severity": "warning", "area": "Прозрачность цены",
            "problem": "Цена указана как «по запросу» — в B2B часть закупщиков уходит к конкурентам с ценой или диапазоном «от ₽», а нецелевая розница наоборот оставляет мусорные лиды.",
            "solution": "Укажите стартовую цену базовой комплектации («от X ₽») и пояснение «Точная цена с доставкой, пусконаладкой и 44-ФЗ — в КП». Это фильтр от розничного брака.",
            "impact": "Снижение брака лидов в CRM на 15–25%",
        })
    else:
        strengths.append("Цена указана на странице")

    if not has_ru:
        score -= 10
        missing_elements.append("Номер Регистрационного удостоверения (РУ Минздрава) и скан/ссылка на PDF")
        cards.append({
            "severity": "critical", "area": "B2B-доверие (РУ Минздрава)",
            "problem": "На странице не упоминается Регистрационное удостоверение (РУ / РЗН). Для клиник, больниц и тендеров это стоп-фактор #1 при выборе поставщика медоборудования.",
            "solution": "Добавьте на видное место блок: «✅ Есть действующее РУ Минздрава РФ №... (приложим копию к КП и документам для лицензирования)».",
            "impact": "Рост доли 1 ур. Целевой (+15–20%)",
        })
    else:
        strengths.append("Упомянуто РУ / сертификация")

    if not has_kp_cta or parsed.forms_count == 0:
        score -= 14
        missing_elements.append("Форма «Получить КП и прайс» на первом экране (минимум полей: Телефон / Email / ИНН)")
        cards.append({
            "severity": "critical", "area": "Конверсионные формы и CTA",
            "problem": f"На странице мало/нет конверсионных элементов (форм: {parsed.forms_count}, кнопок КП: {'есть' if has_kp_cta else 'нет'}). Посетитель не видит простого действия.",
            "solution": "Добавьте на первый экран 2 чёткие CTA-кнопки: «Получить КП с ценой» (основная) и «Подобрать комплектацию / Консультация инженера», плюс дубль формы после характеристик.",
            "impact": "Прямой рост CR страницы на +2–4%",
        })
    else:
        strengths.append(f"Есть формы ({parsed.forms_count}) и CTA ({', '.join(parsed.buttons[:3])})")

    missing_b2b = []
    if not has_44fz:
        missing_b2b.append("блок работы по 44-ФЗ / 223-ФЗ / КТРУ и подготовка ТЗ")
    if not has_leasing:
        missing_b2b.append("лизинг / рассрочка для частных клиник")
    if not has_service:
        missing_b2b.append("пусконаладка, обучение персонала и собственный сервис-центр")
    if not has_warranty:
        missing_b2b.append("официальная гарантия (мес.)")
    if not has_delivery or not has_stock:
        missing_b2b.append("статус «в наличии / срок поставки» и доставка по всей РФ")

    if missing_b2b:
        score -= min(14, len(missing_b2b) * 3)
        missing_elements.extend(missing_b2b)
        cards.append({
            "severity": "warning", "area": "B2B-триггеры сделки и закрытие возражений",
            "problem": f"На странице не раскрыты важные для клиник и госзакупок условия: {', '.join(missing_b2b)}.",
            "solution": "Добавьте плитку преимуществ из 4 иконок под ценой: 1) РУ + 44-ФЗ/223-ФЗ (помощь с ТЗ); 2) В наличии / срок поставки по РФ; 3) Лизинг от 0% аванса; 4) Пусконаладка и сервис DemoMed.",
            "impact": "Рост конверсии из лида в сделку",
        })

    if not has_specs or parsed.videos_or_pdfs == 0:
        score -= 7
        if not has_specs:
            missing_elements.append("Структурированная таблица технических характеристик")
        if parsed.videos_or_pdfs == 0:
            missing_elements.append("PDF-буклет / коммерческая спецификация или видеообзор")
        cards.append({
            "severity": "warning", "area": "Контент, характеристики и доказательства",
            "problem": f"Таблиц характеристик: {parsed.tables_count}, PDF/видео-материалов: {parsed.videos_or_pdfs}, объём текста: {words_cnt} слов.",
            "solution": "Оформите ключевые параметры в таблицу сравнения комплектаций и добавьте кнопку «Скачать PDF-описание / ТЗ для 44-ФЗ» (это также даёт доп. микроконверсию).",
            "impact": "Глубина просмотра +0.6 стр., меньше пустых вопросов менеджерам",
        })
    else:
        strengths.append("Есть характеристики / таблицы")

    if not parsed.meta_desc or parsed.images_no_alt > 0:
        score -= 4
        seo_bits = []
        if not parsed.meta_desc:
            seo_bits.append("отсутствует meta description")
        if parsed.images_no_alt > 0:
            seo_bits.append(f"у {parsed.images_no_alt} из {parsed.images_total} фото пустой alt")
        change_recommendations.append(f"SEO-правка страницы: {', '.join(seo_bits)} — пропишите «{pname} — купить с РУ в DemoMed, доставка по РФ, гарантия».")

    if metrika_stats and metrika_stats.get("visits", 0) >= 15:
        br = float(metrika_stats.get("bounce_rate") or 0)
        cr = float(metrika_stats.get("conv_pct") or 0)
        if br >= 50 or cr < 1.5:
            score -= 8
            cards.append({
                "severity": "critical" if br >= 60 else "warning",
                "area": "Фактические данные Яндекс.Метрики по странице",
                "problem": f"По Метрике уже есть {metrika_stats['visits']} визитов: отказы {br}%, конверсия в обращение {cr}% (1 ур.: {metrika_stats.get('tier1', 0)}).",
                "solution": "При отказах выше 50% причина обычно в первом экране (нет цены/РУ/кнопки КП) или нецелевых автотаргетинг/мобильных кликах. Перед масштабированием рекламы внедрите блоки выше и отрежьте смартфоны -50%.",
                "impact": f"Цель: снизить отказы с {br}% до <30% и поднять CR до 3–5%",
            })
        else:
            strengths.append(f"Метрика: {metrika_stats['visits']} визитов, CR {cr}%, отказы {br}%")

    if competitors:
        comp_offers_all = set()
        for c in competitors:
            comp_offers_all.update(c.get("offers") or [])
        if comp_offers_all:
            change_recommendations.append(
                f"У конкурентов в поиске ({', '.join(c['domain'] for c in competitors[:3])}) акценты на: {', '.join(sorted(comp_offers_all))}. Убедитесь, что все эти пункты видны у вас на первом экране."
            )

    score = max(18, min(98, score))
    return {
        "cro_score": score,
        "cro_class": "success" if score >= 75 else ("wait" if score >= 50 else "bad"),
        "signals": {
            "status_code": status_code, "load_ms": load_ms, "words": words_cnt,
            "h1": h1_text, "title": parsed.title, "meta_desc": parsed.meta_desc,
            "forms": parsed.forms_count, "tables": parsed.tables_count,
            "images": parsed.images_total, "images_no_alt": parsed.images_no_alt,
            "phones": parsed.links_tel[:3], "emails": parsed.links_mail[:2],
            "buttons": parsed.buttons[:6],
            "has_price": has_price, "has_price_on_request": has_price_on_request,
            "has_ru": has_ru, "has_warranty": has_warranty, "has_delivery": has_delivery,
            "has_leasing": has_leasing, "has_service": has_service,
            "has_stock": has_stock, "has_44fz": has_44fz, "has_specs": has_specs,
        },
        "cards": cards,
        "missing_elements": missing_elements,
        "change_recommendations": change_recommendations,
        "strengths": strengths,
    }


def _sanitize_neg_word(raw: str) -> str:
    return sanitize_direct_negative(raw, fix_typos=True)



def _generate_semantics_and_ads(db, ident: dict, parsed: _PageDOMParser, market: dict, cro: dict, final_url: str, ml_bundle: dict, camp_name: str):
    pname = ident["product_name"]
    short = ident["short_name"]
    type_head = ident["type_head"] or short
    model_tail = ident["model_tail"]
    core_tokens = set(ident["core_tokens"])

    raw_kws = []
    seen_k = set()

    is_srv = bool(ident.get("is_service"))
    kw_trash = {"бу", "б/у", "авито", "инструкция", "ремонт", "скачать", "отзыв", "форум", "вакансия", "своими"}
    kw_trash -= {_ru_stem(ct) for ct in core_tokens}
    kw_trash -= core_tokens

    def _push_kw(phrase: str, intent: str):
        p = re.sub(r"\s+", " ", (phrase or "").strip().lower())
        p = re.sub(r"[^\w\s\-а-яёa-z0-9]", " ", p, flags=re.I)
        p = re.sub(r"\b([a-zа-яё0-9]{1,10})\s+-\s+([a-zа-яё0-9]{1,8})\b", r"\1-\2", p)
        p = re.sub(r"\s+-\s+", " ", p)
        p = re.sub(r"\s+", " ", p).strip()
        if len(p) < 4 or len(p.split()) > 7 or p in seen_k:
            return
        toks_p = p.split()
        if any((t in kw_trash or _ru_stem(t) in kw_trash) and t not in core_tokens for t in toks_p):
            return
        seen_k.add(p)
        raw_kws.append({"query": p, "intent": intent, "cost": 0, "clicks": 0, "conversions": 0, "crm_leads": 0})

    # 1. Ядро модели / услуги и прямые коммерческие связки
    _push_kw(short, "Модель / Услуга")
    mods = ("цена", "стоимость", "договор", "для клиники", "москва", "лицензия", "44 фз") if is_srv else ("купить", "цена", "кп", "для клиники", "в наличии", "поставщик", "под заказ", "44 фз")
    for mod in mods:
        if len((short + " " + mod).split()) <= 7:
            _push_kw(f"{short} {mod}", "Коммерческий B2B")
    if model_tail and type_head and model_tail.lower() != short.lower():
        _push_kw(f"{type_head} {model_tail}", "Модель / Точный запрос")
        _push_kw(f"{type_head} {model_tail} купить", "Коммерческий B2B")
        _push_kw(f"{type_head} {model_tail} цена", "Коммерческий B2B")
    if len(model_tail) >= 4:
        _push_kw(f"{model_tail} купить", "Модель / Бренд")
        _push_kw(f"{model_tail} цена", "Модель / Бренд")
        _push_kw(f"{model_tail} характеристики", "Инфо / Выбор")
    if type_head and len(type_head) >= 5:
        if is_srv:
            for srv_kw in (f"{type_head} медтехники", f"{type_head} медоборудования", "ремонт медицинского оборудования", "техническое обслуживание медтехники цена"):
                _push_kw(srv_kw, "Коммерческий B2B")
        else:
            _push_kw(f"{type_head} купить", "Категория / Спрос")
            _push_kw(f"{type_head} цена", "Категория / Спрос")
            _push_kw(f"{type_head} для клиники купить", "Коммерческий B2B")

    # 2. Живые коммерческие подсказки Яндекса
    for s in (market.get("commercial_ideas") or []) + (market.get("suggestions") or []):
        _push_kw(s, "Спрос Яндекса (Suggest)")

    scored_kws = score_queries_with_ai(raw_kws, ml_bundle, camp_name or pname)
    for k in scored_kws:
        k["selected"] = bool(k.get("ai_score", 50) >= 45 or k.get("intent") in ("Модель / Точный запрос", "Коммерческий B2B"))

    # 3. Сбор чистых минус-слов (ML CRM + подсказки + B2B-фильтр) с жёсткой защитой ядра товара
    safe_prod = core_tokens | SAFE_BUYER_AND_PROD_WORDS
    neg_candidates = []
    seen_neg = set()
    ml_bad_words = [t["word"] for t in (ml_bundle or {}).get("top_bad_tokens", []) if len(t.get("word", "")) >= 3]
    sug_neg_tokens = [
        tok for ns in (market.get("negative_ideas") or [])
        for tok in re.findall(r"[а-яёa-z0-9\-]+", ns.lower())
    ]

    for w in list(UNIVERSAL_B2B_NEGATIVES) + sug_neg_tokens + list(STOP_TOKEN_CANDIDATES) + ml_bad_words:
        nw = _sanitize_neg_word(w)
        if not nw or nw in seen_neg or nw in safe_prod or nw.isdigit():
            continue
        if any(_ru_stem(nw) == _ru_stem(ct) for ct in core_tokens if len(ct) >= 3):
            continue
        seen_neg.add(nw)
        neg_candidates.append(nw)
        if len(neg_candidates) >= 75:
            break

    # 4. Подбор A/B объявлений (строгие лимиты Я.Директа: T1<=56, T2<=30, Text<=81)
    utm_slug = re.sub(r"[^a-zа-яё0-9]+", "_", short.lower()).strip("_")[:48] or "new_campaign"
    sep = "&" if "?" in final_url else "?"
    utm_href = f"{final_url}{sep}utm_source=yandex&utm_medium=cpc&utm_campaign={utm_slug}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"

    disp_path = re.sub(r"[^a-zа-яё0-9\-/]", "-", urlparse(final_url).path.strip("/").split("/")[-1][:18]).strip("-") or "catalog"

    def _smart_t1(pref_full: str, fallback_short: str) -> str:
        if len(pref_full) <= 56:
            return pref_full
        if len(fallback_short) <= 56:
            return fallback_short
        return _clip_ad_text(fallback_short, 56)

    ad_sub = _clip_ad_text((type_head if len(type_head) <= 32 else short) if len(short) > 33 else short, 32)
    if is_srv:
        ad_variants = [
            {
                "key": "A",
                "label": "Вариант А — B2B сервис: Лицензия + Договор + Выезд",
                "title1": _smart_t1(f"{short} — сервис для клиник", f"{ad_sub} — ремонт и ТО медтехники"),
                "title2": _clip_ad_text("Лицензия • Выезд инженера", 30),
                "text": _clip_ad_text("Лицензированный сервис-центр DemoMed. Договор ТО, диагностика и пусконаладка.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
            {
                "key": "B",
                "label": "Вариант Б — Коммерческий: Расчёт КП + Гарантия",
                "title1": _smart_t1(f"{short} по договору с НДС", f"{ad_sub} — договор ТО и ремонта"),
                "title2": _clip_ad_text("КП за 15 мин • 44-ФЗ / 223-ФЗ", 30),
                "text": _clip_ad_text("Техническое обслуживание и ремонт медтехники с гарантией, актами и полным пакетом.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
            {
                "key": "C",
                "label": "Вариант В — Срочный ремонт и регламентное ТО",
                "title1": _smart_t1(f"Сервис и ТО: {ad_sub}", f"Ремонт и ТО медтехники по РФ"),
                "title2": _clip_ad_text("Срочный выезд • Оригиналы ЗИП", 30),
                "text": _clip_ad_text("Своя инженерная служба DemoMed. Плановое ТО, дефектация и ремонт оборудования.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
        ]
    else:
        ad_variants = [
            {
                "key": "A",
                "label": "Вариант А — B2B: РУ + КП + поставка по РФ",
                "title1": _smart_t1(f"{short} — купить с РУ для клиник", f"{ad_sub} — купить с РУ (КП)"),
                "title2": _clip_ad_text("КП за 15 мин • Доставка по РФ", 30),
                "text": _clip_ad_text("Официальный поставщик DemoMed. Гарантия, сервис, помощь с 44-ФЗ и лизинг.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
            {
                "key": "B",
                "label": "Вариант Б — Коммерческий: В наличии + Гарантия",
                "title1": _smart_t1(f"{short} — цена и комплектации", f"{ad_sub} — цена и комплектации"),
                "title2": _clip_ad_text("Гарантия • Сервис • 44-ФЗ", 30),
                "text": _clip_ad_text(f"Поставка {ad_sub} для медцентров. Документы для лицензии, пусконаладка и обучение.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
            {
                "key": "C",
                "label": "Вариант В — Лизинг + Комплектация под ключ",
                "title1": _smart_t1(f"{short} от DemoMed — под ключ", f"{ad_sub} от DemoMed — под ключ"),
                "title2": _clip_ad_text("Лизинг • Ввод в эксплуатацию", 30),
                "text": _clip_ad_text(f"Прямые условия на {ad_sub}. Бесплатный подбор ТЗ, быстрый расчёт КП для клиники.", 81),
                "href": utm_href, "display_path": disp_path[:20],
            },
        ]

    # 5. Быстрые ссылки (уникальные #якоря обязательны по правилам API Директа)
    sitelinks = [
        {"title": "Получить КП за 15 мин", "href": f"{utm_href}#kp", "description": "Расчёт цены и спецификации с НДС"},
        {"title": "Характеристики и модели", "href": f"{utm_href}#specs", "description": "Сравнение комплектаций и параметров"},
        {"title": "РУ Минздрава и 44-ФЗ", "href": f"{utm_href}#docs", "description": "Полный пакет документов для лицензии"},
        {"title": "Доставка, монтаж, сервис", "href": f"{utm_href}#delivery", "description": "Отгрузка по всей РФ и пусконаладка"},
    ]

    return {
        "keywords": scored_kws[:35],
        "negatives": neg_candidates,
        "ad_variants": ad_variants,
        "sitelinks": sitelinks,
        "utm_href": utm_href,
        "utm_slug": utm_slug,
    }


def _inspect_existing_campaign_diff(token: str, target_cid: str, sem: dict, final_url: str) -> dict:
    if not target_cid or not str(target_cid).isdigit() or not token:
        return {}
    cid_int = int(target_cid)
    try:
        rc = _direct_post(token, "campaigns", "get", {
            "SelectionCriteria": {"Ids": [cid_int]},
            "FieldNames": ["Id", "Name", "Type", "State", "NegativeKeywords"],
            "TextCampaignFieldNames": ["BiddingStrategy", "Settings"],
            "UnifiedCampaignFieldNames": ["BiddingStrategy", "Settings"],
        })
        camp = ((rc.get("result") or {}).get("Campaigns") or [{}])[0]
        if not camp:
            return {"error": f"Кампания #{cid_int} не найдена в Директе"}
        ex_negs = list((camp.get("NegativeKeywords") or {}).get("Items") or [])
        ex_neg_low = {w.strip("-!\"[] ").lower() for w in ex_negs}
        ex_neg_stems = {_ru_stem(w) for w in ex_neg_low if len(w) >= 3}

        ex_kws = _fetch_all_keywords_direct(token, cid_int, states=("ON", "SUSPENDED"))
        ex_kw_norms = {_norm_kw_text((k.get("Keyword") or "").split(" -")[0]) for k in ex_kws if k.get("Keyword")}

        ra = _direct_post(token, "ads", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int]},
            "FieldNames": ["Id", "AdGroupId", "State", "Type"],
            "TextAdFieldNames": ["Title", "Title2", "Text", "Href", "SitelinkSetId"],
            "Page": {"Limit": 50},
        })
        ex_ads = (ra.get("result") or {}).get("Ads") or []
        ads_bad_utm = sum(1 for a in ex_ads if (a.get("TextAd") or {}).get("Href") and ("utm_campaign=" not in (a.get("TextAd") or {}).get("Href", "") or "%7B" in (a.get("TextAd") or {}).get("Href", "")))
        ads_no_t2 = sum(1 for a in ex_ads if a.get("TextAd") and not ((a.get("TextAd") or {}).get("Title2") or "").strip())
        ads_same_url = sum(1 for a in ex_ads if urlparse(final_url).path.strip("/") and urlparse(final_url).path.strip("/") in ((a.get("TextAd") or {}).get("Href") or ""))

        rb = _direct_post(token, "bidmodifiers", "get", {
            "SelectionCriteria": {"CampaignIds": [cid_int], "Levels": ["CAMPAIGN"]},
            "FieldNames": ["Id", "Type"],
            "MobileAdjustmentFieldNames": ["BidModifier"],
            "TabletAdjustmentFieldNames": ["BidModifier"],
            "SmartTvAdjustmentFieldNames": ["BidModifier"],
        })
        bms = (rb.get("result") or {}).get("BidModifiers") or []
        has_mob_cut = any(b.get("Type") == "MOBILE_ADJUSTMENT" and int((b.get("MobileAdjustment") or {}).get("BidModifier") or 100) <= 60 for b in bms)

        missing_kws = [k["query"] for k in sem["keywords"] if _norm_kw_text(k["query"]) not in ex_kw_norms]
        missing_negs = [w for w in sem["negatives"] if w.lower() not in ex_neg_low and _ru_stem(w) not in ex_neg_stems]

        for k in sem["keywords"]:
            k["in_existing"] = (_norm_kw_text(k["query"]) in ex_kw_norms)

        return {
            "cid": str(cid_int),
            "name": camp.get("Name") or f"#{cid_int}",
            "state": camp.get("State") or "",
            "type": camp.get("Type") or "",
            "existing_kw_count": len(ex_kws),
            "existing_neg_count": len(ex_negs),
            "existing_ads_count": len(ex_ads),
            "missing_keywords": missing_kws,
            "missing_negatives": missing_negs,
            "ads_bad_utm": ads_bad_utm,
            "ads_no_title2": ads_no_t2,
            "ads_pointing_to_page": ads_same_url,
            "has_mobile_cut": has_mob_cut,
        }
    except Exception as ex:
        return {"error": str(ex)}


def scan_landing_page(db, url: str, target_cid: str = "") -> dict:
    """Полный маркетинговый CRO-сканер страницы + поиск конкурентов + AI-семантика + план запуска в Директе."""
    norm_url = normalize_target_url(url)
    if not norm_url:
        return {"ok": False, "error": "Укажите URL страницы товара или услуги (например: https://example-clinic.ru/...)"}

    t0 = time.time()
    status_code = 0
    html_text = ""
    final_url = norm_url
    try:
        with httpx.Client(timeout=18, follow_redirects=True, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Accept-Language": "ru-RU,ru;q=0.9",
        }) as cl:
            resp = cl.get(norm_url)
            status_code = int(resp.status_code)
            final_url = normalize_target_url(str(resp.url)) or norm_url
            html_text = resp.text or ""
    except Exception as ex:
        return {"ok": False, "error": f"Не удалось загрузить страницу {norm_url}: {ex}"}

    if status_code >= 400:
        return {"ok": False, "error": f"Страница {final_url} вернула HTTP {status_code} (не найдена или недоступна). Проверьте URL."}

    load_ms = int(round((time.time() - t0) * 1000))
    parser = _PageDOMParser()
    try:
        parser.feed(html_text)
    except Exception:
        pass

    ident = _extract_product_identity(parser, final_url)
    ml_bundle = get_ml_bundle(db)

    # Запрашиваем живую статистику Метрики по этому конкретному URL (за 90 дней)
    path_clean = urlparse(final_url).path or "/"
    metrika_stats = {}
    try:
        m_tok = (os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()
        m_cid = (os.getenv("METRIKA_COUNTER_ID") or "").strip()
        if m_tok and m_cid:
            m_metrics = ",".join([
                "ym:s:visits", "ym:s:bounceRate", "ym:s:pageDepth", "ym:s:avgVisitDurationSeconds",
                "ym:s:goal667321601reaches", "ym:s:goal461325016reaches",
                "ym:s:goal461147763reaches", "ym:s:goal667426772reaches",
                "ym:s:goal667427249reaches", "ym:s:goal666033741reaches",
            ])
            with httpx.Client(timeout=8) as mcl:
                mr = mcl.get(
                    "https://api-metrika.yandex.net/stat/v1/data",
                    headers={"Authorization": f"OAuth {m_tok}"},
                    params={
                        "ids": m_cid, "metrics": m_metrics,
                        "filters": f"ym:s:startURLPath=='{path_clean}'",
                        "date1": "90daysAgo", "date2": "today",
                    },
                )
                if mr.status_code == 200:
                    m_tot = mr.json().get("totals") or []
                    if m_tot and float(m_tot[0] or 0) > 0:
                        vis = int(round(float(m_tot[0] or 0)))
                        actions = int(round(sum(float(m_tot[i] or 0) for i in range(4, 9))))
                        metrika_stats = {
                            "visits": vis,
                            "bounce_rate": round(float(m_tot[1] or 0), 1),
                            "page_depth": round(float(m_tot[2] or 0), 2),
                            "avg_sec": int(round(float(m_tot[3] or 0))),
                            "actions_total": actions,
                            "conv_pct": round(actions / vis * 100, 1) if vis else 0.0,
                            "tier1": int(round(float(m_tot[9] or 0))),
                        }
    except Exception:
        pass
    # Проверяем CRM лиды, относящиеся к этому товару/URL
    core_kws = [w for w in ident["core_tokens"] if len(w) >= 4]
    crm_matches = {"leads": 0, "tier1": 0, "tier2": 0, "deals": 0, "revenue": 0}
    if core_kws:
        seen_l, seen_d = set(), set()
        for ev in db.query(Event).order_by(Event.id.desc()).limit(3500).all():
            blob = f"{ev.title or ''} {ev.utm_term or ''} {ev.utm_campaign or ''}".lower()
            if any(cw in blob for cw in core_kws[:4]):
                if ev.lead_id and ev.lead_id not in seen_l:
                    seen_l.add(ev.lead_id)
                    crm_matches["leads"] += 1
                    t = (ev.lead_tier or "").lower()
                    if "1 ур" in t:
                        crm_matches["tier1"] += 1
                    elif "2 ур" in t:
                        crm_matches["tier2"] += 1
                if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0 and ev.entity_id not in seen_d:
                    seen_d.add(ev.entity_id)
                    crm_matches["deals"] += 1
                    if ev.status == "Сделка успешна":
                        crm_matches["revenue"] += int(ev.amount or 0)

    # Поиск похожих существующих кампаний в Директе
    dcs = db.query(DirectCampaign).all()
    matched_campaigns = []
    core_stems = {_ru_stem(cw) for cw in core_kws if len(cw) >= 4}
    for c in dcs:
        cn_low = (c.name or "").lower()
        cn_toks = re.findall(r"[a-zа-яё0-9]+", cn_low)
        cn_stems = {_ru_stem(t) for t in cn_toks if len(t) >= 3}
        hit = sum(1 for cw in core_kws if cw in cn_low) + sum(2 for st in core_stems if st in cn_stems)
        if hit > 0 or (c.state == "ON"):
            matched_campaigns.append({
                "cid": str(c.campaign_id), "name": c.name, "state": c.state, "score": hit,
            })
    matched_campaigns.sort(key=lambda x: (-x["score"], 0 if x["state"] == "ON" else 1, x["name"]))
    auto_cid = str(target_cid or "").strip()
    if not auto_cid and matched_campaigns and matched_campaigns[0]["score"] > 0:
        auto_cid = matched_campaigns[0]["cid"]

    market = _fetch_competitors_and_suggest(ident["seeds"], ident["type_head"], is_service=bool(ident.get("is_service")))
    cro = _build_page_cro_audit(parser, final_url, status_code, load_ms, ident, metrika_stats, market["competitors"])
    sem = _generate_semantics_and_ads(db, ident, parser, market, cro, final_url, ml_bundle, matched_campaigns[0]["name"] if (auto_cid and matched_campaigns and matched_campaigns[0]["score"] > 0) else "")

    token = _direct_token()
    existing_diff = _inspect_existing_campaign_diff(token, auto_cid, sem, final_url) if auto_cid else {}

    # Подробная картина «Проблема → Подробное решение → Кнопка» для запуска/апгрейда Директа
    blueprint_cards = [
        {
            "key": "keywords",
            "title": "1. Семантическое ядро и целевой спрос",
            "severity": "growth",
            "problem": f"Без целевой семантики по «{ident['short_name']}» Директ либо не набирает показов, либо тратит бюджет на широкие фразы конкурентов и автотаргетинг.",
            "solution": f"Подобрано {len(sem['keywords'])} B2B-запросов (модель + купить/цена/КП + спрос Яндекса) с проверкой нашим ML-ИИ."
                        + (f" В выбранной кампании #{existing_diff['cid']} уже есть {existing_diff.get('existing_kw_count', 0)}, не хватает {len(existing_diff.get('missing_keywords', []))}." if existing_diff and not existing_diff.get("error") else ""),
            "action_label": "➕ Добавить недостающие фразы в РК",
        },
        {
            "key": "negatives",
            "title": "2. Щит минус-слов от нецелевых и розницы",
            "severity": "warning",
            "problem": "Медицинские запросы часто собирают «б/у», «ремонт», «инструкция скачать», «авито», «домашний» — до 35–55% бюджета уходит в брак CRM.",
            "solution": f"Подготовлен щит из {len(sem['negatives'])} минус-слов (подсказки Яндекса + стоп-лист + ML-токены брака CRM) с защитой слов бренда и модели."
                        + (f" В РК #{existing_diff['cid']} не хватает {len(existing_diff.get('missing_negatives', []))} минус-слов." if existing_diff and not existing_diff.get("error") else ""),
            "action_label": "🚫 Добавить недостающие минус-слова в РК",
        },
        {
            "key": "ads_ab",
            "title": "3. B2B-объявления (А/Б) + Быстрые ссылки на страницу",
            "severity": "growth",
            "problem": "Общие объявления без второго заголовка, РУ, цены/лизинга и быстрых ссылок получают низкий CTR, высокий CPC и розничные клики.",
            "solution": "Сформировано 3 A/B-объявления строго в лимитах Я.Директа (56/30/81) + 4 быстрые ссылки (#kp, #specs, #docs, #delivery) с динамическими UTM-метками."
                        + (f" В РК #{existing_diff['cid']} без Title2: {existing_diff.get('ads_no_title2', 0)}, с битой/чужой UTM: {existing_diff.get('ads_bad_utm', 0)}." if existing_diff and not existing_diff.get("error") else ""),
            "action_label": "✍️ Создать эти B2B-объявления в РК",
        },
        {
            "key": "devices",
            "title": "4. Устройства и отсечение мобильного/TV слива",
            "severity": "warning",
            "problem": "По статистике ваших кампаний смартфоны (мелкий экран без заявки на сложное медоборудование), планшеты и SmartTV дают высокий % отказов.",
            "solution": "На старте устанавливаются корректировки: Смартфоны −50%, Планшеты −100%, SmartTV −100% — основной бюджет идёт на закупщиков с десктопов.",
            "action_label": "📱 Применить корректировки устройств в РК",
        },
        {
            "key": "utm",
            "title": "5. Сквозная UTM-атрибуция и привязка Метрики",
            "severity": "ok",
            "problem": "Без точных макросов {campaign_id}/{adgroup_id}/{ad_id}/{keyword} и привязанного счётчика Метрики лиды в Битрикс24 падают в «Без меток», а ИИ теряет точность.",
            "solution": f"В Href каждого объявления зашит чистый шаблон UTM без %7B, привязан счётчик Метрики #{os.getenv('METRIKA_COUNTER_ID') or '103802181'} и авторазметка ADD_METRICA_TAG=YES.",
            "action_label": "🔗 Починить UTM в объявлениях РК",
        },
        {
            "key": "strategy",
            "title": "6. Безопасная стратегия старта и бюджет",
            "severity": "ok",
            "problem": "Запуск новой кампании без потолка цены клика сливает дневной бюджет на разогреве аукциона, а CPA-стратегия при CPA > Недельный бюджет блокируется Яндексом.",
            "solution": "Рекомендуемый старт: «Максимум кликов» с потолком CPC ~90 ₽ и недельным лимитом от 7 000–10 000 ₽; после 10+ конверсий Метрики перевод на «Максимум конверсий (CPA ≤ Бюджет)».",
            "action_label": "",
        },
    ]

    result = {
        "ok": True,
        "scanned_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
        "url": final_url,
        "metrika_stats": metrika_stats,
        "identity": {
            "product_name": ident["product_name"],
            "short_name": ident["short_name"],
            "type_head": ident["type_head"],
            "model_tail": ident["model_tail"],
            "seeds": ident["seeds"],
        },
        "cro": cro,
        "crm_matches": crm_matches,
        "market": market,
        "semantics": sem,
        "direct_plan": {
            "campaign_name": f"Поиск — {ident['short_name']}",
            "network_mode": "SEARCH_ONLY",
            "weekly_budget_rub": 10000,
            "bid_ceiling_rub": 90,
            "strategy_mode": "WB_MAXIMUM_CLICKS",
            "target_cpa_rub": 3000,
            "goal_id": int(os.getenv("METRIKA_GOOD_GOAL_ID_NUM") or 666033741),
            "region_ids": [225],
            "mobile_modifier": 50,
        },
        "blueprint_cards": blueprint_cards,
        "matched_campaigns": matched_campaigns[:25],
        "existing_diff": existing_diff,
    }

    try:
        hist = load_compressed_snapshot(db, "page_studio_history", "global", "latest", as_json=True) or []
        if not isinstance(hist, list):
            hist = []
        hist = [h for h in hist if h.get("url") != final_url]
        hist.insert(0, {
            "url": final_url,
            "title": ident["short_name"],
            "cro_score": cro["cro_score"],
            "kw_count": len(sem["keywords"]),
            "neg_count": len(sem["negatives"]),
            "scanned_at": result["scanned_at"],
        })
        save_compressed_snapshot(db, "page_studio_history", "global", "latest", hist[:20])
    except Exception:
        pass

    return result


def get_studio_history(db) -> list:
    try:
        h = load_compressed_snapshot(db, "page_studio_history", "global", "latest", as_json=True)
        return h if isinstance(h, list) else []
    except Exception:
        return []


def _launch_new_campaign_from_studio_core(db, payload: dict) -> dict:
    """Создаёт полностью настроенную новую кампанию в Яндекс.Директе из отсканированной страницы."""
    token = _direct_token()
    if not token:
        return {"ok": False, "error": "Не найден OAuth-токен Яндекс.Директа"}

    camp_name = re.sub(r"\s+", " ", str(payload.get("campaign_name") or "").strip())[:100]
    raw_url = normalize_target_url(str(payload.get("url") or ""))
    if not camp_name or not raw_url:
        return {"ok": False, "error": "Укажите название кампании и URL посадочной страницы"}

    studio_auto_fixed = []
    keywords_clean = []
    for k in (payload.get("keywords") or []):
        raw_k = str(k or "").strip()
        if not raw_k:
            continue
        ck = sanitize_direct_keyword(raw_k, fix_typos=True, preserve_operators=False)
        if ck:
            if ck != raw_k.lower():
                studio_auto_fixed.append({"from": raw_k, "to": ck})
            keywords_clean.append(ck)
    keywords = list(dict.fromkeys(keywords_clean))
    negatives = []
    for w in (payload.get("negatives") or []):
        orig_nw = str(w or "").strip()
        cnw = _sanitize_neg_word(orig_nw)
        if cnw:
            if cnw != orig_nw.lstrip("-").strip().lower():
                studio_auto_fixed.append({"from": orig_nw, "to": cnw})
            negatives.append(cnw)
    negatives = list(dict.fromkeys(negatives))[:150]
    ads_in = list(payload.get("ads") or [])
    sitelinks_in = list(payload.get("sitelinks") or [])

    if not keywords:
        return {"ok": False, "error": "Выберите хотя бы 1 ключевую фразу для запуска"}
    if not ads_in:
        return {"ok": False, "error": "Должно быть хотя бы 1 объявление"}

    weekly_rub = max(300, int(round(float(payload.get("weekly_budget_rub") or 10000))))
    cap_rub = max(10, int(round(float(payload.get("bid_ceiling_rub") or 90))))
    cpa_rub = max(100, int(round(float(payload.get("target_cpa_rub") or 3000))))
    if cpa_rub > weekly_rub:
        weekly_rub = cpa_rub
    strat_mode = str(payload.get("strategy_mode") or "WB_MAXIMUM_CLICKS")
    net_mode = str(payload.get("network_mode") or "SEARCH_ONLY")
    goal_id = int(payload.get("goal_id") or 666033741)
    auto_moderate = bool(payload.get("auto_moderate", True))
    cut_devices = bool(payload.get("cut_devices", True))

    steps_log = []

    # Ищем донорские настройки аккаунта (VCardId и Email уведомлений) из активной кампании
    donor_vcard_id = None
    donor_notif_email = None
    try:
        rc_don = _direct_post(token, "campaigns", "get", {
            "SelectionCriteria": {"States": ["ON"], "Types": ["TEXT_CAMPAIGN", "UNIFIED_CAMPAIGN"]},
            "FieldNames": ["Id", "Notification"],
            "Page": {"Limit": 5},
        })
        for dc in ((rc_don.get("result") or {}).get("Campaigns") or []):
            notif = dc.get("Notification") or {}
            if notif.get("EmailSettings") and not donor_notif_email:
                donor_notif_email = notif["EmailSettings"].get("Email")
            ra_don = _direct_post(token, "ads", "get", {
                "SelectionCriteria": {"CampaignIds": [int(dc["Id"])]},
                "FieldNames": ["Id"],
                "TextAdFieldNames": ["VCardId"],
                "Page": {"Limit": 10},
            })
            for a in ((ra_don.get("result") or {}).get("Ads") or []):
                vid = (a.get("TextAd") or {}).get("VCardId")
                if vid:
                    donor_vcard_id = int(vid)
                    break
            if donor_vcard_id:
                break
    except Exception:
        pass

    msk_today = (datetime.utcnow() + timedelta(hours=3)).strftime("%Y-%m-%d")
    weekly_micro = weekly_rub * 1_000_000
    cap_micro = min(cap_rub * 1_000_000, weekly_micro)
    cpa_micro = min(cpa_rub * 1_000_000, weekly_micro)

    if strat_mode == "AVERAGE_CPA":
        search_bs = {"BiddingStrategyType": "AVERAGE_CPA", "AverageCpa": {"AverageCpa": cpa_micro, "GoalId": goal_id, "WeeklySpendLimit": weekly_micro}}
    else:
        search_bs = {"BiddingStrategyType": "WB_MAXIMUM_CLICKS", "WbMaximumClicks": {"WeeklySpendLimit": weekly_micro, "BidCeiling": cap_micro}}

    if net_mode == "SEARCH_AND_RSYA":
        net_bs = dict(search_bs)
    else:
        net_bs = {"BiddingStrategyType": "SERVING_OFF"}

    counter_raw = (os.getenv("METRIKA_COUNTER_ID") or "").strip()
    text_camp_obj = {
        "BiddingStrategy": {"Search": search_bs, "Network": net_bs},
        "Settings": [
            {"Option": "ADD_METRICA_TAG", "Value": "YES"},
            {"Option": "ADD_OPENSTAT_TAG", "Value": "NO"},
            {"Option": "ENABLE_AREA_OF_INTEREST_TARGETING", "Value": "YES"},
        ],
    }
    if counter_raw.isdigit():
        text_camp_obj["CounterIds"] = {"Items": [int(counter_raw)]}

    camp_obj = {
        "Name": camp_name,
        "StartDate": msk_today,
        "TextCampaign": text_camp_obj,
    }
    if negatives:
        camp_obj["NegativeKeywords"] = {"Items": negatives}
    if donor_notif_email:
        camp_obj["Notification"] = {"EmailSettings": {"Email": donor_notif_email, "SendAccountNews": "NO", "SendWarnings": "YES"}}

    rc_add = _direct_post(token, "campaigns", "add", {"Campaigns": [camp_obj]})
    add_c_res = ((rc_add.get("result") or {}).get("AddResults") or [{}])[0]
    if (rc_add.get("error") or add_c_res.get("Errors")) and "CounterIds" in text_camp_obj:
        text_camp_obj.pop("CounterIds", None)
        rc_add = _direct_post(token, "campaigns", "add", {"Campaigns": [camp_obj]})
        add_c_res = ((rc_add.get("result") or {}).get("AddResults") or [{}])[0]

    new_cid = add_c_res.get("Id")
    if not new_cid:
        err = (rc_add.get("error") or {}).get("error_detail") or ((add_c_res.get("Errors") or [{}])[0].get("Details")) or ((add_c_res.get("Errors") or [{}])[0].get("Message")) or "Не удалось создать кампанию в Яндекс.Директе"
        return {"ok": False, "error": err, "steps": steps_log}
    new_cid = int(new_cid)
    steps_log.append(f"✅ Создана кампания «{camp_name}» (#{new_cid}), минус-слов: {len(negatives)}")

    # Шаг 2: Создаём группу объявлений
    ag_name = f"Основная — {camp_name}"[:250]
    rg_add = _direct_post(token, "adgroups", "add", {"AdGroups": [{"Name": ag_name, "CampaignId": new_cid, "RegionIds": [225]}]})
    add_g_res = ((rg_add.get("result") or {}).get("AddResults") or [{}])[0]
    new_ag_id = add_g_res.get("Id")
    if not new_ag_id:
        err_g = (rg_add.get("error") or {}).get("error_detail") or ((add_g_res.get("Errors") or [{}])[0].get("Details")) or "Не удалось создать группу объявлений"
        return {"ok": False, "error": err_g, "campaign_id": new_cid, "steps": steps_log}
    new_ag_id = int(new_ag_id)
    steps_log.append(f"✅ Создана группа «{ag_name}» (#{new_ag_id}, Гео: Россия)")

    # Шаг 3: Ключевые фразы
    rk_add = _direct_post(token, "keywords", "add", {"Keywords": [{"Keyword": kw, "AdGroupId": new_ag_id} for kw in keywords[:100]]})
    kw_added = sum(1 for x in ((rk_add.get("result") or {}).get("AddResults") or []) if x.get("Id"))
    steps_log.append(f"✅ Добавлено ключевых фраз: {kw_added}/{len(keywords[:100])}")

    # Шаг 4: Корректировки устройств
    if cut_devices:
        mods = [
            {"CampaignId": new_cid, "MobileAdjustment": {"BidModifier": 50}},
            {"CampaignId": new_cid, "TabletAdjustment": {"BidModifier": 0}},
            {"CampaignId": new_cid, "SmartTvAdjustment": {"BidModifier": 0}},
        ]
        rbm = _direct_post(token, "bidmodifiers", "add", {"BidModifiers": mods})
        bm_cnt = sum(1 for x in ((rbm.get("result") or {}).get("AddResults") or []) if x.get("Id"))
        steps_log.append(f"✅ Установлены корректировки устройств ({bm_cnt}: Смартфоны -50%, Планшеты/SmartTV -100%)")

    # Шаг 5: Быстрые ссылки
    sitelink_set_id = None
    if sitelinks_in:
        sl_items = []
        used_hrefs = set()
        for idx, sl in enumerate(sitelinks_in[:4]):
            san_sl = sanitize_sitelink_fields(
                title=sl.get("title") or f"Раздел {idx+1}",
                href=str(sl.get("href") or f"{raw_url}#s{idx+1}"),
                description=sl.get("description") or "Подробная информация и заказ КП",
            )
            st = san_sl["title"] or f"Раздел {idx+1}"
            sh = san_sl["href"] or f"{raw_url}#s{idx+1}"
            if sh in used_hrefs:
                sh = f"{sh}#r{idx+1}"
            used_hrefs.add(sh)
            sd = san_sl["description"] or "Подробная информация и заказ КП"
            sl_items.append({"Title": st, "Href": sh, "Description": sd})
        if sl_items:
            rsl = _direct_post(token, "sitelinks", "add", {"SitelinksSets": [{"Sitelinks": sl_items}]})
            sl_res = ((rsl.get("result") or {}).get("AddResults") or [{}])[0]
            if sl_res.get("Id"):
                sitelink_set_id = int(sl_res["Id"])
                steps_log.append(f"✅ Создан набор быстрых ссылок (#{sitelink_set_id}, {len(sl_items)} шт.)")

    # Шаг 6: Объявления
    ad_payloads = []
    for ad in ads_in[:3]:
        san_ad = sanitize_direct_ad_fields(
            title1=ad.get("title1") or camp_name,
            title2=ad.get("title2") or "КП за 15 мин • Доставка по РФ",
            text=ad.get("text") or "Официальный поставщик DemoMed. РУ, гарантия, лизинг и 44-ФЗ.",
            href=str(ad.get("href") or raw_url),
            display_path=ad.get("display_path") or "catalog",
        )
        t1, t2, txt, href, disp = san_ad["title1"], san_ad["title2"], san_ad["text"], san_ad["href"], san_ad["display_path"]
        ta = {"Title": t1, "Title2": t2, "Text": txt, "Href": href, "Mobile": "NO"}
        if disp:
            ta["DisplayUrlPath"] = disp
        if sitelink_set_id:
            ta["SitelinkSetId"] = sitelink_set_id
        if donor_vcard_id:
            ta["VCardId"] = donor_vcard_id
        ad_payloads.append({"AdGroupId": new_ag_id, "TextAd": ta})

    ra_add = _direct_post(token, "ads", "add", {"Ads": ad_payloads})
    ad_items = (ra_add.get("result") or {}).get("AddResults") or []
    new_ad_ids = [int(x["Id"]) for x in ad_items if x.get("Id")]
    if not new_ad_ids and (sitelink_set_id or donor_vcard_id):
        for ap in ad_payloads:
            ap["TextAd"].pop("SitelinkSetId", None)
            ap["TextAd"].pop("VCardId", None)
        ra_add = _direct_post(token, "ads", "add", {"Ads": ad_payloads})
        ad_items = (ra_add.get("result") or {}).get("AddResults") or []
        new_ad_ids = [int(x["Id"]) for x in ad_items if x.get("Id")]

    ad_errs = [x["Errors"][0].get("Details") or x["Errors"][0].get("Message") for x in ad_items if x.get("Errors")]
    if new_ad_ids:
        mod_txt = " (черновики)"
        if auto_moderate:
            rm = _direct_post(token, "ads", "moderate", {"SelectionCriteria": {"Ids": new_ad_ids}})
            if not rm.get("error"):
                mod_txt = " (отправлены на модерацию)"
        steps_log.append(f"✅ Создано объявлений: {len(new_ad_ids)} (ID {', '.join(map(str, new_ad_ids))}){mod_txt}")
    else:
        steps_log.append(f"⚠ Объявления не созданы: {ad_errs[0] if ad_errs else 'ошибка API'}")

    # Сохраняем новую кампанию в БД и обучаем ИИ
    try:
        if not db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(new_cid)).first():
            db.add(DirectCampaign(
                campaign_id=str(new_cid), name=camp_name, campaign_type="TEXT_CAMPAIGN",
                daily_budget=round(weekly_rub / 7), start_date=msk_today,
                state="ON", status="MODERATION" if auto_moderate else "DRAFT",
            ))
            db.commit()
    except Exception:
        db.rollback()

    try:
        learn_items = [{"key": f"{new_cid}:studio_kw:{_norm_kw_text(k)}", "kind": "query_win", "text": k, "label": 1, "weight": 1.15, "reason": "Запущено из Студии"} for k in keywords[:20]]
        learn_items += [{"key": f"{new_cid}:studio_neg:{_norm_kw_text(n)}", "kind": "query_waste", "text": n, "label": 0, "weight": 1.1, "reason": "Минус-слово из Студии"} for n in negatives[:25]]
        record_ai_learning_outcomes(db, str(new_cid), camp_name, learn_items, auto_retrain=False)
        _spawn_bg_ml_retrain()
    except Exception:
        pass

    return {
        "ok": True,
        "campaign_id": new_cid,
        "adgroup_id": new_ag_id,
        "ad_ids": new_ad_ids,
        "keywords_added": kw_added,
        "negatives_added": len(negatives),
        "steps": steps_log,
        "auto_fixed": studio_auto_fixed,
        "direct_url": f"https://direct.yandex.ru/dna/campaigns-edit?campaigns-ids={new_cid}",
    }


def _apply_studio_plan_to_existing_core(db, payload: dict) -> dict:
    """Применяет выбранные элементы плана со сканирования к существующей кампании Яндекс.Директа."""
    cid = str(payload.get("target_cid") or "").strip()
    if not cid.isdigit():
        return {"ok": False, "error": "Выберите существующую кампанию Директа"}

    blocks = list(payload.get("blocks") or ["keywords", "negatives", "ads_ab", "devices", "utm"])
    keywords = [k for k in dict.fromkeys(sanitize_direct_keyword(str(k), fix_typos=True, preserve_operators=False) for k in (payload.get("keywords") or []) if str(k).strip()) if k]
    negatives = [_sanitize_neg_word(w) for w in (payload.get("negatives") or [])]
    negatives = [w for w in dict.fromkeys(negatives) if w]
    ads_in = list(payload.get("ads") or [])

    results = []
    if "keywords" in blocks and keywords:
        rk = apply_direct_optimization(db, cid, "add_keywords", {"keywords": keywords[:60], "rec_key": "add_keywords", "rec_title": "Ключи из сканера страниц"})
        results.append(rk.get("message") or rk.get("error") or "Ключи обработаны")
    if "negatives" in blocks and negatives:
        rn = apply_direct_optimization(db, cid, "add_negatives", {"keywords": negatives[:80], "rec_key": "add_negatives", "rec_title": "Минус-слова из сканера страниц"})
        results.append(rn.get("message") or rn.get("error") or "Минус-слова обработаны")
    if "ads_ab" in blocks and ads_in:
        ra = apply_direct_optimization(db, cid, "boost_ad_ctr", {"variants": ads_in[:2], "auto_new_if_full": True, "auto_moderate": True, "rec_key": "boost_ad_ctr", "rec_title": "B2B-объявления из сканера"})
        results.append(ra.get("message") or ra.get("error") or "Объявления созданы")
    if "devices" in blocks:
        rm = apply_direct_optimization(db, cid, "cut_mobile", {"modifier": 50, "rec_key": "cut_mobile", "rec_title": "Смартфоны -50%"})
        rt = apply_direct_optimization(db, cid, "cut_tv_tablet", {"rec_key": "cut_tv_tablet", "rec_title": "Планшеты/SmartTV -100%"})
        results.append(rm.get("message") or rm.get("error") or "Мобильные обработаны")
        results.append(rt.get("message") or rt.get("error") or "Планшеты/TV обработаны")
    if "utm" in blocks:
        ru = apply_direct_optimization(db, cid, "fix_ads_utm", {"rec_key": "fix_ads_utm", "rec_title": "Починка UTM"})
        results.append(ru.get("message") or ru.get("error") or "UTM проверены")

    try:
        db.query(CompressedSnapshot).filter(CompressedSnapshot.kind == "camp_audit_full", CompressedSnapshot.entity_id == cid).delete(synchronize_session=False)
        db.commit()
    except Exception:
        db.rollback()

    return {"ok": True, "campaign_id": cid, "steps": results}



def launch_new_campaign_from_studio(db, payload: dict) -> dict:
    res = _launch_new_campaign_from_studio_core(db, payload)
    try:
        from app.ai_ops_bus import log_ai_operation
        ok_f = bool(res.get("ok")) if isinstance(res, dict) else False
        log_ai_operation(
            db,
            source="ui",
            category="studio",
            action="studio.launch",
            status="ok" if ok_f else "error",
            campaign_id=str((res or {}).get("campaign_id") or ""),
            campaign_name=str((payload or {}).get("campaign_name") or ""),
            summary=str((res or {}).get("message") or (res or {}).get("error") or "Запуск из Студии")[:260],
            auto_fixed=(res or {}).get("auto_fixed"),
        )
    except Exception:
        pass
    return res


def apply_studio_plan_to_existing(db, payload: dict) -> dict:
    res = _apply_studio_plan_to_existing_core(db, payload)
    try:
        from app.ai_ops_bus import log_ai_operation
        ok_f = bool(res.get("ok")) if isinstance(res, dict) else False
        log_ai_operation(
            db,
            source="ui",
            category="studio",
            action="studio.apply_existing",
            status="ok" if ok_f else "error",
            campaign_id=str((payload or {}).get("target_cid") or ""),
            summary=str((res or {}).get("message") or (res or {}).get("error") or "Правка из Студии")[:260],
            auto_fixed=(res or {}).get("auto_fixed"),
        )
    except Exception:
        pass
    return res
