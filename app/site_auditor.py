import os
import re
import time
import json
import uuid
import hashlib
import logging
import threading
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from datetime import datetime, timedelta
from urllib.parse import urlparse, urljoin, parse_qsl, urlencode, urlunparse, quote
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
from sklearn.linear_model import Ridge

from app.database import (
    Event, DirectCampaign, DirectStat, CompressedSnapshot,
    save_compressed_snapshot, load_compressed_snapshot,
)
from app.direct_sanitizer import sanitize_direct_keyword, sanitize_direct_negative
from app.campaign_advisor import (
    _direct_token, _direct_post, _fetch_adgroups_direct, _fetch_all_keywords_direct,
    _ru_stem, _norm_kw_text, apply_direct_optimization,
)

logger = logging.getLogger(__name__)

SITE_BASE = "https://example-clinic.ru"
SITE_DOMAIN = "example-clinic.ru"

DEFAULT_SITE_AUDIT_CONFIG = {
    "enabled": True,
    "schedule_mode": "daily",      # daily | weekly | interval_hours
    "schedule_time": "03:00",      # HH:MM МСК
    "schedule_weekday": 0,         # 0=Пн .. 6=Вс (для weekly)
    "interval_hours": 24,          # для interval_hours
    "max_pages": 500,              # лимит страниц на один краулинг (20..1500)
    "concurrency": 8,              # потоки (2..16)
    "crawl_include_bfs": True,     # дообход внутренних ссылок помимо sitemap
    "ai_autopilot_mode": "safe_auto",  # off | monitor | safe_auto | full_auto
    "ai_control_all_systems": True,
    "max_auto_direct_changes_per_run": 8,
    "last_scheduled_key": "",
    "last_run_at": "",
}

_CRAWL_LOCK = threading.Lock()
_CRAWL_PROGRESS = {
    "running": False,
    "phase": "idle",
    "crawled": 0,
    "total": 0,
    "current_url": "",
    "started_at": "",
    "finished_at": "",
    "last_error": "",
}

_SKIP_EXT_RE = re.compile(
    r"\.(?:jpg|jpeg|png|gif|webp|svg|ico|pdf|doc|docx|xls|xlsx|zip|rar|7z|mp4|avi|mov|mp3|css|js|woff2?|ttf|eot|xml|json)(?:\?.*)?$",
    re.I,
)
_SKIP_PATH_PARTS = (
    "/wp-content/", "/wp-includes/", "/wp-json/", "/wp-admin/",
    "/cart/", "/checkout/", "/my-account/", "/feed/", "/comments/",
    "/tag/", "/author/", "?add-to-cart=", "replytocom=",
    "/pgc_simply_gallery/", "ahr0ch", "?y_ref=", "/wp-login.php", "/xmlrpc.php",
)
_RU_STOP_WORDS = {
    "и", "в", "во", "не", "на", "с", "со", "по", "к", "ко", "от", "до", "из", "у",
    "для", "при", "о", "об", "за", "над", "под", "без", "через", "или", "а", "но",
    "как", "что", "это", "все", "всё", "вы", "мы", "он", "она", "они", "так", "же",
    "то", "бы", "ли", "или", "DemoMed", "DemoMed", "мед", "россии", "рф", "москва",
    "цена", "купить", "заказать", "официальный", "сайт", "компания", "ооо",
}


def _now_msk() -> datetime:
    return datetime.utcnow() + timedelta(hours=3)


def _now_msk_str() -> str:
    return _now_msk().strftime("%d.%m.%Y %H:%M:%S")


def get_crawl_progress() -> dict:
    with _CRAWL_LOCK:
        return dict(_CRAWL_PROGRESS)


def _set_progress(**kwargs):
    with _CRAWL_LOCK:
        _CRAWL_PROGRESS.update(kwargs)


def normalize_site_url(raw_url: str, keep_trailing_slash: bool = True) -> str:
    u = (raw_url or "").strip()
    if not u:
        return ""
    if u.startswith("//"):
        u = "https:" + u
    elif u.startswith("/"):
        u = SITE_BASE + u
    elif not re.match(r"^https?://", u, re.I):
        if "." in u.split("/")[0]:
            u = "https://" + u
        else:
            u = SITE_BASE + "/" + u.lstrip("/")
    try:
        pr = urlparse(u)
    except Exception:
        return ""
    netloc = (pr.netloc or "").lower().replace("www.", "")
    if SITE_DOMAIN not in netloc:
        return ""
    path = pr.path or "/"
    path = re.sub(r"/{2,}", "/", path)
    if keep_trailing_slash and path != "/" and not re.search(r"\.[a-z0-9]{2,5}$", path, re.I):
        if not path.endswith("/"):
            path += "/"
    clean_q = [
        (k, v) for k, v in parse_qsl(pr.query, keep_blank_values=False)
        if not k.lower().startswith("utm_")
        and k.lower() not in ("yclid", "gclid", "fbclid", "_openstat", "etext", "from", "rsya")
    ]
    return urlunparse(("https", SITE_DOMAIN, path, "", urlencode(clean_q), ""))


def normalize_path_key(raw_url: str) -> str:
    if not raw_url:
        return "/"
    s = str(raw_url).strip()
    if s.startswith("http"):
        p = urlparse(s).path or "/"
    else:
        p = s.split("?")[0].split("#")[0] or "/"
    p = re.sub(r"/{2,}", "/", p)
    if p != "/" and not p.endswith("/") and not re.search(r"\.[a-z0-9]{2,5}$", p, re.I):
        p += "/"
    return p.lower()


def get_site_audit_config(db) -> dict:
    raw = load_compressed_snapshot(db, "site_audit_config", "global", "latest", as_json=True)
    cfg = dict(DEFAULT_SITE_AUDIT_CONFIG)
    if isinstance(raw, dict):
        for k, v in raw.items():
            if k in cfg and v is not None:
                cfg[k] = v
    return cfg


def save_site_audit_config(db, updates: dict) -> dict:
    cfg = get_site_audit_config(db)
    if isinstance(updates, dict):
        if "enabled" in updates:
            cfg["enabled"] = bool(updates["enabled"])
        if "crawl_include_bfs" in updates:
            cfg["crawl_include_bfs"] = bool(updates["crawl_include_bfs"])
        if "ai_control_all_systems" in updates:
            cfg["ai_control_all_systems"] = bool(updates["ai_control_all_systems"])
        if updates.get("schedule_mode") in ("daily", "weekly", "interval_hours"):
            cfg["schedule_mode"] = updates["schedule_mode"]
        if updates.get("schedule_time"):
            m = re.match(r"^(\d{1,2}):(\d{2})$", str(updates["schedule_time"]).strip())
            if m:
                hh = max(0, min(23, int(m.group(1))))
                mm = max(0, min(59, int(m.group(2))))
                cfg["schedule_time"] = f"{hh:02d}:{mm:02d}"
        if "schedule_weekday" in updates and updates["schedule_weekday"] is not None:
            try:
                cfg["schedule_weekday"] = max(0, min(6, int(updates["schedule_weekday"])))
            except Exception:
                pass
        if "interval_hours" in updates and updates["interval_hours"] is not None:
            try:
                cfg["interval_hours"] = max(1, min(168, int(updates["interval_hours"])))
            except Exception:
                pass
        if "max_pages" in updates and updates["max_pages"] is not None:
            try:
                cfg["max_pages"] = max(20, min(1500, int(updates["max_pages"])))
            except Exception:
                pass
        if "concurrency" in updates and updates["concurrency"] is not None:
            try:
                cfg["concurrency"] = max(2, min(16, int(updates["concurrency"])))
            except Exception:
                pass
        if updates.get("ai_autopilot_mode") in ("off", "monitor", "safe_auto", "full_auto"):
            cfg["ai_autopilot_mode"] = updates["ai_autopilot_mode"]
        if "max_auto_direct_changes_per_run" in updates and updates["max_auto_direct_changes_per_run"] is not None:
            try:
                cfg["max_auto_direct_changes_per_run"] = max(1, min(25, int(updates["max_auto_direct_changes_per_run"])))
            except Exception:
                pass
    save_compressed_snapshot(db, "site_audit_config", "global", "latest", cfg)
    return cfg


def should_run_scheduled_crawl(db) -> tuple[bool, str]:
    """Проверяет расписание краулера по МСК (UTC+3). Возвращает (due, slot_key)."""
    if get_crawl_progress().get("running"):
        return False, ""
    cfg = get_site_audit_config(db)
    if not cfg.get("enabled"):
        return False, ""

    now = _now_msk()
    mode = cfg.get("schedule_mode") or "daily"
    if mode == "interval_hours":
        hrs = max(1, int(cfg.get("interval_hours") or 24))
        last_at = (cfg.get("last_run_at") or "").strip()
        if not last_at:
            return True, f"int:{now.strftime('%Y-%m-%d_%H')}"
        try:
            dt_last = datetime.strptime(last_at[:19], "%d.%m.%Y %H:%M:%S")
            if (now - dt_last).total_seconds() >= hrs * 3600:
                return True, f"int:{now.strftime('%Y-%m-%d_%H')}"
        except Exception:
            return True, f"int:{now.strftime('%Y-%m-%d_%H')}"
        return False, ""

    try:
        hh, mm = [int(x) for x in str(cfg.get("schedule_time") or "03:00").split(":")]
    except Exception:
        hh, mm = 3, 0

    if mode == "weekly":
        wd = int(cfg.get("schedule_weekday") or 0)
        if now.weekday() != wd:
            return False, ""
        slot_key = f"w:{now.strftime('%Y-W%W')}:{hh:02d}:{mm:02d}"
    else:
        slot_key = f"d:{now.strftime('%Y-%m-%d')}:{hh:02d}:{mm:02d}"

    if cfg.get("last_scheduled_key") == slot_key:
        return False, ""

    sched_today = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    delta_sec = (now - sched_today).total_seconds()
    # Окно срабатывания 0..3600 сек после заданного времени
    if 0 <= delta_sec <= 3600:
        return True, slot_key
    return False, ""


class _DeepSiteParser(HTMLParser):
    """Быстрый DOM/SEO/CRO/Метрика парсер одной HTML-страницы без внешних C-зависимостей."""
    def __init__(self, page_url: str):
        super().__init__()
        self.page_url = page_url
        self.skip_depth = 0
        self.hf_depth = 0
        self.title = ""
        self.meta_desc = ""
        self.meta_robots = ""
        self.viewport = ""
        self.canonical = ""
        self.og_title = ""
        self.og_desc = ""
        self.h1 = []
        self.h2 = []
        self.h3 = []
        self.buttons = []
        self.breadcrumbs = []
        self.schemas = []
        self.forms_count = 0
        self.inputs_count = 0
        self.tables_count = 0
        self.images_total = 0
        self.images_no_alt = 0
        self.videos_or_pdfs = 0
        self.links_tel = []
        self.links_mail = []
        self.internal_links = []
        self.all_text_parts = []
        self.main_text_parts = []
        self._capture_stack = []
        self._in_script = False
        self._script_type = ""
        self._script_buf = []
        self.metrika_ids = set()
        self.has_mango = False
        self.has_messenger = False

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        attr = dict(attrs or [])
        cls_id = f"{attr.get('class', '')} {attr.get('id', '')}".lower()

        if t == "script":
            self._in_script = True
            self._script_type = (attr.get("type") or "").lower()
            self._script_buf = []
            src = (attr.get("src") or "").lower()
            if "mango" in src or "mgo-cdn" in src:
                self.has_mango = True
            if "mc.yandex" in src:
                self.metrika_ids.add("mc.yandex")
            if "jivosite" in src or "bitrix24" in src or "whatsapp" in src:
                self.has_messenger = True
            self.skip_depth += 1
            return

        if t in ("style", "noscript", "svg"):
            if t == "noscript":
                pass
            self.skip_depth += 1
            return

        if t in ("header", "footer", "nav") or any(x in cls_id for x in ("navbar", "footer-wrap", "cookie", "megamenu")):
            self.hf_depth += 1

        if t == "title":
            self._capture_stack.append(("title", []))
        elif t == "meta":
            name = (attr.get("name") or "").lower().strip()
            prop = (attr.get("property") or "").lower().strip()
            cnt = (attr.get("content") or "").strip()
            if name == "description" and not self.meta_desc:
                self.meta_desc = cnt[:400]
            elif name == "robots":
                self.meta_robots = cnt.lower()[:120]
            elif name == "viewport":
                self.viewport = cnt[:120]
            elif prop == "og:title":
                self.og_title = cnt[:250]
            elif prop == "og:description":
                self.og_desc = cnt[:400]
        elif t == "link":
            rel = (attr.get("rel") or "").lower()
            href = (attr.get("href") or "").strip()
            if "canonical" in rel and href and not self.canonical:
                self.canonical = href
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
            low_h = href.lower()
            if low_h.startswith("tel:"):
                self.links_tel.append(href[4:].strip()[:40])
            elif low_h.startswith("mailto:"):
                self.links_mail.append(href[7:].split("?")[0].strip()[:80])
            elif any(x in low_h for x in ("wa.me", "whatsapp.com", "t.me/", "telegram.me")):
                self.has_messenger = True
            elif href and not low_h.startswith(("#", "javascript:", "data:")):
                abs_u = urljoin(self.page_url, href)
                norm = normalize_site_url(abs_u)
                if norm and not _SKIP_EXT_RE.search(norm) and not any(sp in norm.lower() for sp in _SKIP_PATH_PARTS):
                    if len(self.internal_links) < 160:
                        self.internal_links.append(norm)
            if ".pdf" in low_h:
                self.videos_or_pdfs += 1
            if any(x in cls_id for x in ("btn", "button", "cta", "order", "kp", "buy")):
                self._capture_stack.append(("btn", []))
            if "breadcrumb" in cls_id:
                self._capture_stack.append(("bc", []))
        elif t == "img":
            src = (attr.get("src") or attr.get("data-src") or "").lower()
            if "mc.yandex.ru/watch/" in src:
                m = re.search(r"/watch/(\d+)", src)
                if m:
                    self.metrika_ids.add(m.group(1))
            elif src and not src.startswith("data:image/svg"):
                self.images_total += 1
                if not (attr.get("alt") or "").strip():
                    self.images_no_alt += 1
        elif t == "table":
            self.tables_count += 1
        elif t in ("video", "iframe"):
            src = (attr.get("src") or "").lower()
            if any(x in src for x in ("youtube", "rutube", "vk.com/video")) or t == "video":
                self.videos_or_pdfs += 1

    def handle_endtag(self, tag):
        t = tag.lower()
        if t == "script":
            self._in_script = False
            script_txt = "".join(self._script_buf)
            if "ld+json" in self._script_type and script_txt:
                for sm in re.findall(r'"@type"\s*:\s*"([^"]+)"', script_txt):
                    if sm not in self.schemas:
                        self.schemas.append(sm)
            if "mc.yandex" in script_txt or "ym(" in script_txt:
                for mm in re.findall(r"ym\(\s*(\d{6,11})\s*,", script_txt):
                    self.metrika_ids.add(mm)
                for mm2 in re.findall(r"yaCounter(\d{6,11})", script_txt):
                    self.metrika_ids.add(mm2)
                if not self.metrika_ids and "mc.yandex" in script_txt:
                    self.metrika_ids.add("mc.yandex")
            if "mango" in script_txt.lower() or "mgo" in script_txt.lower():
                self.has_mango = True
            self._script_buf = []
            if self.skip_depth > 0:
                self.skip_depth -= 1
            return

        if t in ("style", "noscript", "svg"):
            if t == "noscript":
                pass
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
        if self._in_script:
            if data and len(self._script_buf) < 40:
                self._script_buf.append(data[:4000])
            return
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


def _extract_tokens(text: str) -> list[str]:
    toks = re.findall(r"[a-zа-яё0-9]+(?:-[a-zа-яё0-9]+)*", (text or "").lower())
    out = []
    for t in toks:
        if len(t) < 2 or t in _RU_STOP_WORDS or t.isdigit():
            continue
        out.append(t)
    return out


def _extract_model_tokens(text: str) -> set[str]:
    """Выделяет точные коды моделей, артикулы и латинские бренды (MRXperion, HOCT, W10, V7, GASTAT)."""
    toks = re.findall(r"[a-zа-яё0-9]{2,}(?:[-/][a-zа-яё0-9]+)*", (text or "").lower())
    out = set()
    for t in toks:
        has_latin = bool(re.search(r"[a-z]", t))
        has_digit = bool(re.search(r"\d", t))
        if (has_latin and len(t) >= 3) or (has_digit and any(c.isalpha() for c in t) and len(t) >= 2):
            if t not in ("44-фз", "223-фз", "utf-8", "100%", "15мин", "24/7"):
                out.add(t)
    return out


def _discover_sitemap_urls(client: httpx.Client, max_sitemaps: int = 30) -> tuple[list[str], dict]:
    """Читает robots.txt + sitemap_index.xml + sitemap.xml на example-clinic.ru."""
    robots_info = {"ok": False, "disallow": [], "sitemaps": []}
    seeds = []
    try:
        rr = client.get(f"{SITE_BASE}/robots.txt", timeout=8)
        if rr.status_code == 200:
            robots_info["ok"] = True
            for ln in rr.text.splitlines():
                ls = ln.strip()
                if ls.lower().startswith("sitemap:"):
                    sm = ls.split(":", 1)[1].strip()
                    if sm not in seeds:
                        seeds.append(sm)
                        robots_info["sitemaps"].append(sm)
                elif ls.lower().startswith("disallow:"):
                    d = ls.split(":", 1)[1].strip()
                    if d:
                        robots_info["disallow"].append(d)
    except Exception:
        pass

    for default_sm in (f"{SITE_BASE}/sitemap_index.xml", f"{SITE_BASE}/sitemap.xml"):
        if default_sm not in seeds:
            seeds.append(default_sm)

    seen_sm = set()
    queue = list(seeds)
    found_urls = []
    seen_u = set()

    while queue and len(seen_sm) < max_sitemaps:
        sm_url = queue.pop(0)
        if sm_url in seen_sm:
            continue
        seen_sm.add(sm_url)
        try:
            r = client.get(sm_url, timeout=12)
            if r.status_code != 200 or not r.text.strip():
                continue
            root = ET.fromstring(r.text.strip())
            tag_low = root.tag.lower()
            if tag_low.endswith("sitemapindex"):
                for el in root.iter():
                    if el.tag.lower().endswith("loc") and el.text:
                        child = el.text.strip()
                        if child not in seen_sm:
                            queue.append(child)
            else:
                for el in root.iter():
                    if el.tag.lower().endswith("loc") and el.text:
                        u = normalize_site_url(el.text.strip())
                        if u and u not in seen_u and not _SKIP_EXT_RE.search(u) and not any(sp in u.lower() for sp in _SKIP_PATH_PARTS):
                            seen_u.add(u)
                            found_urls.append(u)
        except Exception as e:
            logger.debug(f"sitemap parse skip {sm_url}: {e}")

    return found_urls, robots_info


def _fetch_webmaster_intel() -> dict:
    """Собирает данные из Яндекс.Вебмастера v4: сводка ИКС, диагностика ошибок и популярные URL/запросы."""
    tok = (os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()
    out = {
        "ok": False, "error": "", "user_id": None, "host_id": "",
        "sqi": 0, "searchable_pages": 0, "excluded_pages": 0,
        "problems_summary": {}, "diagnostics": [], "url_queries": {}, "top_queries": [],
    }
    if not tok:
        out["error"] = "Не задан YANDEX_OAUTH_TOKEN"
        return out

    headers = {"Authorization": f"OAuth {tok}"}
    try:
        with httpx.Client(timeout=10) as cl:
            ru = cl.get("https://api.webmaster.yandex.net/v4/user", headers=headers)
            if ru.status_code != 200:
                out["error"] = f"Webmaster /user HTTP {ru.status_code}"
                return out
            uid = ru.json().get("user_id")
            out["user_id"] = uid

            rh = cl.get(f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts", headers=headers)
            if rh.status_code != 200:
                out["error"] = f"Webmaster /hosts HTTP {rh.status_code}"
                return out
            hosts = (rh.json().get("hosts") or [])
            host_id = ""
            for h in hosts:
                hid = h.get("host_id") or ""
                if SITE_DOMAIN in hid or SITE_DOMAIN in (h.get("ascii_host_url") or ""):
                    host_id = hid
                    break
            if not host_id and hosts:
                host_id = hosts[0].get("host_id") or ""
            if not host_id:
                out["error"] = "Хост example-clinic.ru не найден в Вебмастере"
                return out
            out["host_id"] = host_id
            h_enc = quote(host_id, safe="")
            out["ok"] = True

            # 1. Summary (ИКС, индексация)
            try:
                rs = cl.get(f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts/{h_enc}/summary", headers=headers)
                if rs.status_code == 200:
                    js = rs.json()
                    out["sqi"] = int(js.get("sqi") or 0)
                    out["searchable_pages"] = int(js.get("searchable_pages_count") or 0)
                    out["excluded_pages"] = int(js.get("excluded_pages_count") or 0)
                    out["problems_summary"] = js.get("site_problems") or {}
            except Exception:
                pass

            # 2. Diagnostics (проблемы сайта по версии Яндекса)
            try:
                rd = cl.get(f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts/{h_enc}/diagnostics", headers=headers)
                if rd.status_code == 200:
                    probs = (rd.json().get("problems") or {})
                    diag_list = []
                    for code, info in probs.items():
                        if isinstance(info, dict):
                            st = info.get("state") or ""
                            sev = info.get("severity") or ""
                            if st in ("PRESENT", "UNDEFINED", "") or sev:
                                diag_list.append({
                                    "code": code,
                                    "severity": sev or "POSSIBLE_PROBLEM",
                                    "state": st or "PRESENT",
                                    "last_updated": info.get("last_state_update") or "",
                                })
                    out["diagnostics"] = diag_list
            except Exception:
                pass

            # 3. Query analytics (URL + запросы + показы/клики/позиция)
            got_qa = False
            try:
                d_to = (_now_msk() - timedelta(days=2)).strftime("%Y-%m-%d")
                d_from = (_now_msk() - timedelta(days=62)).strftime("%Y-%m-%d")
                rq = cl.post(
                    f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts/{h_enc}/query-analytics/list",
                    headers=headers,
                    json={
                        "offset": 0, "limit": 500,
                        "device_type_indicator": "ALL",
                        "text_indicator": "URL",
                        "region_ids": [],
                        "filters": {"date_from": d_from, "date_to": d_to},
                    },
                )
                if rq.status_code == 200:
                    got_qa = True
                    for item in (rq.json().get("text_indicator_to_statistics") or []):
                        ti = item.get("text_indicator") or {}
                        u_val = ti.get("value") or ""
                        pk = normalize_path_key(u_val)
                        stats = item.get("statistics") or []
                        imps = sum(float(s.get("value") or 0) for s in stats if s.get("field") == "IMPRESSIONS")
                        clks = sum(float(s.get("value") or 0) for s in stats if s.get("field") == "CLICKS")
                        poss = [float(s.get("value") or 0) for s in stats if s.get("field") == "POSITION" and float(s.get("value") or 0) > 0]
                        avg_pos = round(sum(poss) / len(poss), 1) if poss else 0.0
                        if pk:
                            prev = out["url_queries"].setdefault(pk, {"url": u_val, "impressions": 0, "clicks": 0, "avg_pos": avg_pos, "queries": []})
                            prev["impressions"] += int(round(imps))
                            prev["clicks"] += int(round(clks))
                            if avg_pos > 0:
                                prev["avg_pos"] = avg_pos
            except Exception:
                pass

            # 4. Топ поисковых запросов с привязкой к тексту (query-analytics text_indicator=QUERY + popular)
            try:
                d_to = (_now_msk() - timedelta(days=2)).strftime("%Y-%m-%d")
                d_from = (_now_msk() - timedelta(days=62)).strftime("%Y-%m-%d")
                rq2 = cl.post(
                    f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts/{h_enc}/query-analytics/list",
                    headers=headers,
                    json={
                        "offset": 0, "limit": 400,
                        "device_type_indicator": "ALL",
                        "text_indicator": "QUERY",
                        "filters": {"date_from": d_from, "date_to": d_to},
                    },
                )
                if rq2.status_code == 200:
                    for item in (rq2.json().get("text_indicator_to_statistics") or []):
                        q_txt = ((item.get("text_indicator") or {}).get("value") or "").strip()
                        if not q_txt:
                            continue
                        stats = item.get("statistics") or []
                        imps = int(round(sum(float(s.get("value") or 0) for s in stats if s.get("field") == "IMPRESSIONS")))
                        clks = int(round(sum(float(s.get("value") or 0) for s in stats if s.get("field") == "CLICKS")))
                        poss = [float(s.get("value") or 0) for s in stats if s.get("field") == "POSITION" and float(s.get("value") or 0) > 0]
                        pos = round(sum(poss) / len(poss), 1) if poss else 0.0
                        out["top_queries"].append({
                            "query": q_txt, "impressions": imps, "clicks": clks, "position": pos,
                            "ctr": round(clks / imps * 100, 1) if imps > 0 else 0.0,
                        })
                elif not got_qa:
                    rp = cl.get(
                        f"https://api.webmaster.yandex.net/v4/user/{uid}/hosts/{h_enc}/search-queries/popular",
                        headers=headers,
                        params={"order_by": "TOTAL_SHOWS", "query_indicator": ["TOTAL_SHOWS", "TOTAL_CLICKS", "AVG_SHOW_POSITION", "AVG_CLICK_POSITION"]},
                    )
                    if rp.status_code == 200:
                        for qit in (rp.json().get("queries") or [])[:300]:
                            inds = qit.get("indicators") or {}
                            imps = int(round(float(inds.get("TOTAL_SHOWS") or 0)))
                            clks = int(round(float(inds.get("TOTAL_CLICKS") or 0)))
                            pos = round(float(inds.get("AVG_SHOW_POSITION") or 0), 1)
                            q_txt = (qit.get("query_text") or "").strip()
                            if q_txt:
                                out["top_queries"].append({
                                    "query": q_txt, "impressions": imps, "clicks": clks, "position": pos,
                                    "ctr": round(clks / imps * 100, 1) if imps > 0 else 0.0,
                                })
            except Exception:
                pass
    except Exception as ex:
        out["error"] = str(ex)

    out["top_queries"].sort(key=lambda x: (-x["clicks"], -x["impressions"]))
    return out


def _fetch_metrika_all_landings(days: int = 90) -> dict:
    """Загружает расширенную статистику Метрики по ВСЕМ посадочным страницам (limit=500)."""
    tok = (os.getenv("YANDEX_OAUTH_TOKEN") or "").strip()
    cid = (os.getenv("METRIKA_COUNTER_ID") or "103802181").strip()
    by_path = {}
    if not tok or not cid:
        return by_path

    metrics = ",".join([
        "ym:s:visits",
        "ym:s:bounceRate",
        "ym:s:pageDepth",
        "ym:s:avgVisitDurationSeconds",
        "ym:s:goal667321601reaches",
        "ym:s:goal461325016reaches",
        "ym:s:goal461147763reaches",
        "ym:s:goal667426772reaches",
        "ym:s:goal667427249reaches",
        "ym:s:goal666033741reaches",
    ])
    try:
        with httpx.Client(timeout=15) as cl:
            r = cl.get(
                "https://api-metrika.yandex.net/stat/v1/data",
                headers={"Authorization": f"OAuth {tok}"},
                params={
                    "ids": cid,
                    "dimensions": "ym:s:startURLPath",
                    "metrics": metrics,
                    "sort": "-ym:s:visits",
                    "date1": f"{days}daysAgo",
                    "date2": "today",
                    "limit": 500,
                },
            )
            if r.status_code == 200:
                for it in (r.json().get("data") or []):
                    raw_p = (it["dimensions"][0].get("name") or "/").strip() or "/"
                    pk = normalize_path_key(raw_p)
                    m = it.get("metrics") or [0] * 10
                    vis = int(round(float(m[0] or 0)))
                    if vis <= 0:
                        continue
                    act = int(round(sum(float(m[i] or 0) for i in range(4, 9))))
                    t1 = int(round(float(m[9] or 0)))
                    prev = by_path.get(pk)
                    if prev:
                        tot_v = prev["visits"] + vis
                        prev["bounce_rate"] = round((prev["bounce_rate"] * prev["visits"] + float(m[1] or 0) * vis) / max(1, tot_v), 1)
                        prev["page_depth"] = round((prev["page_depth"] * prev["visits"] + float(m[2] or 0) * vis) / max(1, tot_v), 1)
                        prev["avg_sec"] = int(round((prev["avg_sec"] * prev["visits"] + float(m[3] or 0) * vis) / max(1, tot_v)))
                        prev["visits"] = tot_v
                        prev["actions"] += act
                        prev["tier1"] += t1
                        prev["cr_pct"] = round(prev["actions"] / tot_v * 100, 2) if tot_v else 0.0
                    else:
                        by_path[pk] = {
                            "path": pk,
                            "visits": vis,
                            "bounce_rate": round(float(m[1] or 0), 1),
                            "page_depth": round(float(m[2] or 0), 1),
                            "avg_sec": int(round(float(m[3] or 0))),
                            "actions": act,
                            "tier1": t1,
                            "cr_pct": round(act / vis * 100, 2) if vis else 0.0,
                        }
    except Exception as ex:
        logger.warning(f"site_auditor metrika err: {ex}")
    return by_path


def _fetch_direct_full_inventory(db) -> dict:
    """Читает из API Директа все активные/на паузе кампании, группы, объявления (Href/Title/Text) и ключи."""
    tok = _direct_token()
    camps = db.query(DirectCampaign).all()
    camp_map = {str(c.campaign_id): {"cid": str(c.campaign_id), "name": c.name, "state": c.state} for c in camps}
    out = {"ok": False, "campaigns": camp_map, "groups": [], "ads_by_group": {}, "kws_by_group": {}, "all_urls": set()}
    if not tok:
        return out

    active_cids = [int(c.campaign_id) for c in camps if str(c.campaign_id).isdigit() and c.state == "ON"]
    if not active_cids:
        active_cids = [int(c.campaign_id) for c in camps if str(c.campaign_id).isdigit()][:10]
    if not active_cids:
        return out

    # Чанками по 10 кампаний (ограничение API v5)
    for i in range(0, len(active_cids), 10):
        chunk = active_cids[i:i + 10]
        try:
            # Кампании (минус-слова на уровне РК)
            rc = _direct_post(tok, "campaigns", "get", {
                "SelectionCriteria": {"Ids": chunk},
                "FieldNames": ["Id", "Name", "State", "NegativeKeywords"],
            })
            for cm in ((rc.get("result") or {}).get("Campaigns") or []):
                scid = str(cm.get("Id"))
                c_negs = ((cm.get("NegativeKeywords") or {}).get("Items") or [])
                if scid in camp_map:
                    camp_map[scid]["state"] = cm.get("State") or camp_map[scid]["state"]
                    camp_map[scid]["negatives"] = [str(w).strip() for w in c_negs if str(w).strip()]

            # Группы объявлений
            rag = _direct_post(tok, "adgroups", "get", {
                "SelectionCriteria": {"CampaignIds": chunk},
                "FieldNames": ["Id", "Name", "CampaignId", "Status", "ServingStatus", "NegativeKeywords"],
                "Page": {"Limit": 10000},
            })
            for ag in ((rag.get("result") or {}).get("AdGroups") or []):
                gid = str(ag.get("Id"))
                scid = str(ag.get("CampaignId"))
                out["groups"].append({
                    "adgroup_id": gid,
                    "campaign_id": scid,
                    "campaign_name": (camp_map.get(scid) or {}).get("name") or f"#{scid}",
                    "campaign_state": (camp_map.get(scid) or {}).get("state") or "UNKNOWN",
                    "name": ag.get("Name") or f"Группа {gid}",
                    "status": ag.get("Status") or "",
                    "serving_status": ag.get("ServingStatus") or "",
                    "negatives": ((ag.get("NegativeKeywords") or {}).get("Items") or []),
                })

            # Объявления (без фильтра States возвращаются и ON, и проходящие модерацию; отсеиваем только ARCHIVED)
            rads = _direct_post(tok, "ads", "get", {
                "SelectionCriteria": {"CampaignIds": chunk},
                "FieldNames": ["Id", "AdGroupId", "CampaignId", "State", "Status", "Type"],
                "TextAdFieldNames": ["Href", "Title", "Title2", "Text"],
                "TextImageAdFieldNames": ["Href"],
                "Page": {"Limit": 10000},
            })
            if rads.get("error"):
                logger.warning(f"site_auditor Ads.get err on {chunk}: {rads.get('error')}")
            for ad in ((rads.get("result") or {}).get("Ads") or []):
                if ad.get("State") == "ARCHIVED":
                    continue
                gid = str(ad.get("AdGroupId"))
                ta = ad.get("TextAd") or ad.get("TextImageAd") or {}
                href = (ta.get("Href") or "").strip()
                norm_u = normalize_site_url(href)
                if norm_u:
                    out["all_urls"].add(norm_u)
                out["ads_by_group"].setdefault(gid, []).append({
                    "id": int(ad.get("Id")),
                    "campaign_id": str(ad.get("CampaignId")),
                    "state": ad.get("State") or "",
                    "status": ad.get("Status") or "",
                    "type": ad.get("Type") or "",
                    "href": href,
                    "clean_url": norm_u,
                    "path_key": normalize_path_key(norm_u or href),
                    "title": (ta.get("Title") or "").strip(),
                    "title2": (ta.get("Title2") or "").strip(),
                    "text": (ta.get("Text") or "").strip(),
                })

            # Ключевые фразы
            rkws = _direct_post(tok, "keywords", "get", {
                "SelectionCriteria": {"CampaignIds": chunk, "States": ["ON", "SUSPENDED"]},
                "FieldNames": ["Id", "AdGroupId", "CampaignId", "Keyword", "State", "Status"],
                "Page": {"Limit": 10000},
            })
            for kw in ((rkws.get("result") or {}).get("Keywords") or []):
                gid = str(kw.get("AdGroupId"))
                out["kws_by_group"].setdefault(gid, []).append({
                    "id": int(kw.get("Id")),
                    "keyword": kw.get("Keyword") or "",
                    "state": kw.get("State") or "",
                    "status": kw.get("Status") or "",
                })
            out["ok"] = True
        except Exception as ex:
            logger.warning(f"site_auditor direct chunk {chunk} err: {ex}")
    return out


def _crawl_single_url(client: httpx.Client, url: str) -> dict:
    """Сканирует один URL сайта example-clinic.ru и возвращает сырые сигналы DOM и скорости."""
    t0 = time.time()
    res = {
        "url": url,
        "path_key": normalize_path_key(url),
        "final_url": url,
        "status_code": 0,
        "redirect_hops": 0,
        "ttfb_ms": 0,
        "html_kb": 0.0,
        "error": "",
    }
    try:
        r = client.get(url)
        ttfb_ms = int(round((time.time() - t0) * 1000))
        final_u = normalize_site_url(str(r.url)) or str(r.url)
        res["status_code"] = int(r.status_code)
        res["final_url"] = final_u
        res["path_key"] = normalize_path_key(final_u)
        res["redirect_hops"] = len(r.history or [])
        res["ttfb_ms"] = ttfb_ms
        body = r.text or ""
        res["html_kb"] = round(len(body.encode("utf-8", errors="ignore")) / 1024.0, 1)

        ctype = (r.headers.get("content-type") or "").lower()
        if r.status_code >= 400 or not body or (ctype and "html" not in ctype):
            return res

        parser = _DeepSiteParser(final_u)
        try:
            parser.feed(body)
        except Exception:
            pass

        full_text = re.sub(r"\s+", " ", " ".join(parser.all_text_parts)).strip()
        main_text = re.sub(r"\s+", " ", " ".join(parser.main_text_parts)).strip()
        main_low = main_text.lower()
        full_low = full_text.lower()

        words = re.findall(r"[a-zа-яё0-9]+", main_low)
        h1_txt = parser.h1[0] if parser.h1 else ""
        title_txt = parser.title or ""
        desc_txt = parser.meta_desc or ""

        # Проверка коммерческих и медицинских требований Яндекс.Директа
        m_price = re.search(r"(\d[\d\s]{2,12})\s*(?:₽|руб\.?|р\.)", main_low)
        has_price = bool(m_price)
        has_price_req = any(x in main_low for x in ("по запросу", "узнать цену", "запросить цену", "цена по запросу"))
        has_ru = bool(re.search(r"(регистрационн\w*\s+удостоверен|\bрзн\b|\bфсз\b|\bру\s*№|\bру\s+минздрав)", full_low))
        has_warranty = ("гаранти" in main_low)
        has_delivery = ("доставк" in main_low or "отгрузк" in main_low or "поставк" in main_low)
        has_leasing = ("лизинг" in full_low or "рассрочк" in full_low)
        has_service = any(x in main_low for x in ("сервис", "пусконалад", "ввод в эксплуатац", "монтаж", "обучени"))
        has_stock = any(x in main_low for x in ("в наличии", "на складе", "срок поставк"))
        has_44fz = any(x in full_low for x in ("44-фз", "223-фз", "ктру", "тендер", "госзакуп", "аукцион"))
        has_nds = any(x in full_low for x in ("с ндс", "без ндс", "инн", "огрн", "юридическ", "безналичн"))
        has_med_disclaimer = any(x in full_low for x in ("медицинское изделие", "противопоказан", "консультац", "медицинских учрежден", "лпу", "клиник"))
        has_kp_cta = any(any(k in b.lower() for k in ("кп", "коммерческ", "цен", "запрос", "заказ", "куп", "консультац", "заявк")) for b in parser.buttons)

        soft_404 = (
            ("страница не найдена" in main_low and len(words) < 180)
            or ("ошибка 404" in main_low and len(words) < 180)
        )
        out_of_stock = any(x in main_low for x in ("снят с производства", "снято с производства", "нет в наличии"))

        target_mc = (os.getenv("METRIKA_COUNTER_ID") or "103802181").strip()
        has_metrika = (target_mc in parser.metrika_ids) or (len(parser.metrika_ids) > 0)
        has_target_metrika = (target_mc in parser.metrika_ids)

        canon_norm = normalize_site_url(urljoin(final_u, parser.canonical)) if parser.canonical else ""
        canon_mismatch = bool(canon_norm and normalize_path_key(canon_norm) != res["path_key"])

        sig_hash = hashlib.md5(f"{title_txt}|{h1_txt}|{desc_txt}|{len(words)}|{has_price}|{has_ru}|{parser.forms_count}".encode("utf-8", errors="ignore")).hexdigest()[:12]

        res.update({
            "title": title_txt,
            "title_len": len(title_txt),
            "meta_desc": desc_txt,
            "meta_desc_len": len(desc_txt),
            "meta_robots": parser.meta_robots,
            "noindex": ("noindex" in parser.meta_robots),
            "viewport": parser.viewport,
            "canonical": canon_norm or parser.canonical,
            "canon_mismatch": canon_mismatch,
            "h1": h1_txt,
            "h1_count": len(parser.h1),
            "h2_count": len(parser.h2),
            "h2_top": parser.h2[:5],
            "breadcrumbs": parser.breadcrumbs[:5],
            "schemas": parser.schemas[:6],
            "words": len(words),
            "forms_count": parser.forms_count,
            "inputs_count": parser.inputs_count,
            "tables_count": parser.tables_count,
            "images_total": parser.images_total,
            "images_no_alt": parser.images_no_alt,
            "videos_or_pdfs": parser.videos_or_pdfs,
            "phones": list(dict.fromkeys(parser.links_tel))[:3],
            "emails": list(dict.fromkeys(parser.links_mail))[:2],
            "buttons": list(dict.fromkeys(parser.buttons))[:8],
            "has_kp_cta": has_kp_cta,
            "has_metrika": has_metrika,
            "has_target_metrika": has_target_metrika,
            "metrika_ids": sorted(parser.metrika_ids),
            "has_mango": parser.has_mango,
            "has_messenger": parser.has_messenger,
            "has_price": has_price,
            "price_sample": m_price.group(0) if m_price else "",
            "has_price_on_request": has_price_req,
            "has_ru": has_ru,
            "has_warranty": has_warranty,
            "has_delivery": has_delivery,
            "has_leasing": has_leasing,
            "has_service": has_service,
            "has_stock": has_stock,
            "has_44fz": has_44fz,
            "has_nds": has_nds,
            "has_med_disclaimer": has_med_disclaimer,
            "has_og": bool(parser.og_title and parser.og_desc),
            "soft_404": soft_404,
            "out_of_stock": out_of_stock,
            "model_tokens": sorted(_extract_model_tokens(f"{title_txt} {h1_txt} {final_u}")),
            "internal_links": list(dict.fromkeys(parser.internal_links))[:120],
            "text_blob": f"{title_txt} {title_txt} {h1_txt} {h1_txt} {' '.join(parser.h2[:6])} {desc_txt} {main_text[:2800]}",
            "main_snippet": main_text[:350],
            "sig_hash": sig_hash,
        })
    except Exception as ex:
        res["error"] = str(ex)[:180]
    return res


def _clean_product_title(page: dict) -> str:
    base = (page.get("h1") or page.get("title") or "").strip()
    base = re.sub(r"\s*[|—–-]\s*(?:купить|цена|DemoMed|example-clinic|официальный).*$", "", base, flags=re.I).strip()
    if not base:
        slug = (urlparse(page.get("final_url") or page.get("url") or "").path or "/").strip("/").split("/")[-1]
        base = slug.replace("-", " ").replace("_", " ").strip().capitalize() or "Медоборудование"
    return base[:90]


def _build_site_instructions(page: dict, direct_refs: list, webmaster_queries: list, metrika: dict, learned_insights: dict) -> tuple[list, list]:
    """Формирует список ошибок страницы + пошаговую инструкцию для WordPress строго по правилам Яндекс.Директа."""
    errors = []
    instructions = []
    pname = _clean_product_title(page)
    pk = page.get("path_key") or "/"
    status = int(page.get("status_code") or 0)
    in_direct = len(direct_refs) > 0

    if status >= 400 or status == 0 or page.get("soft_404"):
        errors.append({
            "code": "HTTP_ERROR", "severity": "crit",
            "title": f"Страница недоступна (HTTP {status or 'ERR'}" + (", soft-404" if page.get("soft_404") else "") + ")",
        })
        instructions.append({
            "priority": "crit",
            "block": "Доступность URL (Требование Директа п. 1: «Страница должна корректно открываться»)",
            "problem": f"URL возвращает HTTP {status or 'ошибку сети'}. В Яндекс.Директе модерация отклоняет такие ссылки (Ошибка «Неработающая страница»), а клики уходят в пустоту.",
            "was": f"HTTP {status} на {page.get('url')}",
            "recommended": "Восстановить HTTP 200 в WordPress / настроить 301 редирект на актуальную модель ИЛИ переключить URL в Директе кнопкой справа.",
            "wp_steps": [
                "Проверьте статус записи/товара в WordPress (возможно, переведён в «Черновик» или удалён).",
                "Если модель снята с поставки — поставьте 301-редирект на актуальный аналог или категорию.",
                "Если эта страница используется в Директе — нажмите кнопку «Применить в Директе» для мгновенной замены ссылки в объявлениях.",
            ],
        })
        return errors, instructions

    if page.get("noindex"):
        errors.append({"code": "NOINDEX", "severity": "crit", "title": "Мета-тег robots=noindex запрещает индексацию страницы"})
        instructions.append({
            "priority": "crit",
            "block": "Индексация (Яндекс.Вебмастер и SEO)",
            "problem": f"На странице найден `<meta name=\"robots\" content=\"{page.get('meta_robots')}\">`. Поисковый робот Яндекса выкинет её из поиска.",
            "was": page.get("meta_robots"),
            "recommended": "index, follow (убрать noindex в Yoast / RankMath SEO)",
            "wp_steps": [
                f"Откройте редактирование страницы {pk} в админке WordPress.",
                "Прокрутите до блока SEO-плагина (Yoast SEO / Rank Math) -> вкладка «Дополнительно» (Advanced).",
                "Установите «Разрешить поисковым системам показывать страницу в выдаче?» -> «Да» (index).",
            ],
        })

    if not page.get("has_target_metrika"):
        sev = "crit" if in_direct else "high"
        cid_m = (os.getenv("METRIKA_COUNTER_ID") or "103802181").strip()
        errors.append({"code": "NO_METRIKA", "severity": sev, "title": f"Не обнаружен счётчик Яндекс.Метрики #{cid_m}"})
        instructions.append({
            "priority": sev,
            "block": "Аналитика и автостратегии Директа (Требование Директа: счётчик Метрики обязателен)",
            "problem": f"В HTML страницы не найден код счётчика #{cid_m}. Директ не сможет отслеживать конверсии, а автостратегии и сквозная аналитика ослепнут.",
            "was": f"Найдены ID: {', '.join(page.get('metrika_ids') or []) or 'нет'}",
            "recommended": f"Подключить единый код счётчика #{cid_m} в header.php / WP-плагине.",
            "wp_steps": [
                "Проверьте шаблон темы WordPress (header.php / WPCode / Header & Footer Scripts), возможно, для этого типа страниц выбран другой шаблон без счётчика.",
                f"Убедитесь, что инициализация `ym({cid_m}, 'init', ...)` срабатывает до закрытия `</head>`.",
            ],
        })

    if int(page.get("redirect_hops") or 0) > 0:
        errors.append({"code": "REDIRECT_CHAIN", "severity": "med", "title": f"Редирект ({page['redirect_hops']} прыж.) перед открытием страницы"})
        instructions.append({
            "priority": "med",
            "block": "Скорость и прямая ссылка (Рекомендация Директа)",
            "problem": f"Исходный URL переадресует на `{page.get('final_url')}`. Лишний редирект добавляет задержку ~150–400 мс и может затирать параметры при некорректных правилах Nginx.",
            "was": page.get("url"),
            "recommended": page.get("final_url"),
            "wp_steps": [
                "В Директе ведите объявления сразу на конечный канонический URL с `https://` и `/` на конце (можно кнопкой «Применить в Директе»).",
            ],
        })

    if int(page.get("ttfb_ms") or 0) > 2200:
        errors.append({"code": "SLOW_TTFB", "severity": "high", "title": f"Медленный ответ сервера: {page['ttfb_ms']} мс (норма < 800 мс)"})
        instructions.append({
            "priority": "high",
            "block": "Скорость загрузки (Показатель отказов Директа)",
            "problem": f"Ответ HTML занял {page['ttfb_ms']} мс. По требованиям Директа, при загрузке дольше 2–3 сек до 25% платного мобильного трафика закрывает вкладку до отрисовки (отказы Метрики).",
            "was": f"{page['ttfb_ms']} мс",
            "recommended": "< 800 мс (кэш страниц + WebP + оптимизация SQL-запросов каталога)",
            "wp_steps": [
                "Включите/очистите кэш страницы в WP Super Cache / WP Rocket / LiteSpeed Cache для данного шаблона.",
                "Убедитесь, что изображения сжаты в WebP и включён `loading=\"lazy\"` для фото ниже первого экрана.",
            ],
        })

    # Title check
    t_txt = page.get("title") or ""
    t_len = len(t_txt)
    rec_title = f"{pname} — купить с РУ Минздрава, цена, доставка по РФ | DemoMed"
    if len(rec_title) > 72:
        rec_title = f"{pname} — купить, цена с НДС, РУ, доставка по РФ"
    if not t_txt or t_len < 20 or t_len > 85:
        errors.append({"code": "TITLE_BAD", "severity": "high" if not t_txt else "med", "title": f"Проблема <title>: длина {t_len} симв. (норма 35–70)"})
        instructions.append({
            "priority": "high" if not t_txt else "med",
            "block": "Мета-тег <title> (Вебмастер + Релевантность объявления Директа)",
            "problem": "Директ при оценке релевантности посадочной страницы в первую очередь сверяет `<title>` и `<h1>` с ключевой фразой, а Вебмастер строит сниппет в органике.",
            "was": t_txt or "(пусто)",
            "recommended": rec_title,
            "wp_steps": [
                f"Откройте {pk} в WordPress -> SEO-блок (Yoast / Rank Math) -> поле «SEO-заголовок / Title».",
                f"Вставьте рекомендуемый Title с названием модели и B2B-УТП: `{rec_title}`.",
            ],
        })

    # Meta Description check
    md_txt = page.get("meta_desc") or ""
    md_len = len(md_txt)
    rec_desc = f"{pname} в наличии и под заказ для клиник и медучреждений. Действующее РУ Минздрава, работа по 44-ФЗ/223-ФЗ, лизинг, пусконаладка и сервис по РФ. Запросить КП!"
    if not md_txt or md_len < 60:
        errors.append({"code": "META_DESC_BAD", "severity": "med", "title": f"Слабый или пустой Meta Description ({md_len} симв.)"})
        instructions.append({
            "priority": "med",
            "block": "Мета-тег <meta name=\"description\"> (Яндекс.Вебмастер + SEO)",
            "problem": "Отсутствующий или слишком короткий Description снижает CTR из органической выдачи Яндекса.",
            "was": md_txt or "(отсутствует)",
            "recommended": rec_desc,
            "wp_steps": [
                f"В SEO-блоке страницы {pk} вставьте в поле «Meta Description»: `{rec_desc}`.",
            ],
        })

    # H1 check
    h1_txt = page.get("h1") or ""
    h1_cnt = int(page.get("h1_count") or 0)
    if h1_cnt == 0 or not h1_txt:
        errors.append({"code": "NO_H1", "severity": "crit" if in_direct else "high", "title": "Отсутствует заголовок H1 на странице"})
        instructions.append({
            "priority": "crit" if in_direct else "high",
            "block": "Первый экран и H1 (Правило релевантности Директа)",
            "problem": "Без H1 пользователь с рекламы не видит мгновенного подтверждения, что попал на нужный аппарат/услугу (резко растёт показатель отказов).",
            "was": "(нет H1)",
            "recommended": f"{pname} — поставка для клиник (РУ, 44-ФЗ, гарантия)",
            "wp_steps": [
                "В шаблоне товара/страницы WordPress выведите главный заголовок ровно одним тегом `<h1>` в верхней части первого экрана.",
                "Убедитесь, что ключевое название модели из рекламных объявлений Директа присутствует в H1 целиком.",
            ],
        })
    elif h1_cnt > 1:
        errors.append({"code": "MULTI_H1", "severity": "med", "title": f"На странице {h1_cnt} тегов H1 (должен быть строго 1)"})
        instructions.append({
            "priority": "med",
            "block": "Семантическая иерархия H1–H3 (Яндекс.Вебмастер)",
            "problem": f"Найдено {h1_cnt} заголовков `<h1>`. По правилам Вебмастера `<h1>` должен быть единственным главным заголовком страницы.",
            "was": f"H1 x{h1_cnt} (первый: {h1_txt[:70]})",
            "recommended": "Оставить 1 главный `<h1>` с названием товара/услуги, остальные перевести в `<h2>` или `<div>`.",
            "wp_steps": [
                "Проверьте шапку сайта или виджеты темы: часто дублирующий `<h1>` ставится на логотип или название формы.",
            ],
        })

    # B2B Conversion & Direct Landing Readiness Checks
    if not page.get("has_kp_cta") or int(page.get("forms_count") or 0) == 0:
        errors.append({"code": "NO_FORM_CTA", "severity": "crit" if in_direct else "high", "title": f"Нет формы заявки / кнопки КП (форм: {page.get('forms_count', 0)})"})
        instructions.append({
            "priority": "crit" if in_direct else "high",
            "block": "Конверсионный элемент на 1-м экране (Требование Директа к посадочным страницам)",
            "problem": "Директ требует понятное целевое действие сразу на странице приземления. При отсутствии заметной формы/кнопки КП рекламный трафик уходит с нулевой конверсией.",
            "was": f"Форм на странице: {page.get('forms_count', 0)}, CTA-кнопки: {', '.join(page.get('buttons') or []) or 'не найдены'}",
            "recommended": "Кнопка «Получить КП с ценой за 15 минут» на 1-м экране + открытая/модальная форма (Имя, Телефон, ИНН/Клиника) + мессенджеры.",
            "wp_steps": [
                "Добавьте на первый экран рядом с ценой/фото контрастную кнопку «Получить КП» и короткую форму захвата (минимум полей: Телефон + Почта).",
                "Проверьте, что при отправке формы срабатывает цель Метрики (`sendFormCommercial` / `sendFormCall`).",
            ],
        })

    if not page.get("has_price"):
        sev_p = "high" if in_direct else "med"
        errors.append({"code": "NO_EXACT_PRICE", "severity": sev_p, "title": "Не указана цена или вилка «от ... ₽»" + (" (только «по запросу»)" if page.get("has_price_on_request") else "")})
        instructions.append({
            "priority": sev_p,
            "block": "Ценовое позиционирование и фильтр розницы (Гайд Директа + Качество CRM)",
            "problem": "В B2B медоборудовании отсутствие цены снижает CTR и повышает отказы с поиска, а также приводит нецелевые частные заявки в CRM.",
            "was": "«По запросу»" if page.get("has_price_on_request") else "Цена не найдена в теле страницы",
            "recommended": "Указать ориентир «от ... ₽ (с НДС / 0% НДС при наличии РУ)» или «Базовая комплектация: от ... ₽ — расчёт под ТЗ за 15 мин».",
            "wp_steps": [
                "Заполните поле базовой цены в карточке товара WooCommerce или добавьте текстовый блок «Ориентир стоимости базовой комплектации: от ... ₽».",
            ],
        })

    if not page.get("has_ru") and pk != "/":
        errors.append({"code": "NO_RU_CERT", "severity": "high" if in_direct else "med", "title": "Не упомянуто Регистрационное удостоверение (РУ Минздрава)"})
        instructions.append({
            "priority": "high" if in_direct else "med",
            "block": "Модерация Директа для медтехники и B2B-доверие",
            "problem": "Для рекламы медицинского оборудования Яндекс.Директ и госзаказчики (44-ФЗ) обращают критическое внимание на наличие РУ Росздравнадзора и правовой информации.",
            "was": "Упоминание РУ/РЗН/ФСЗ на странице не найдено",
            "recommended": "Блок: «✅ Регистрационное удостоверение Росздравнадзора № ... (предоставим скан для лицензирования клиники и тендеров)».",
            "wp_steps": [
                "Добавьте в карточку товара поле/плашку с номером РУ Минздрава и кнопкой скачивания PDF или текстом «РУ в наличии».",
            ],
        })

    missing_b2b = []
    if not page.get("has_44fz"):
        missing_b2b.append("44-ФЗ / 223-ФЗ и подготовка ТЗ")
    if not page.get("has_leasing"):
        missing_b2b.append("лизинг для клиник")
    if not page.get("has_service"):
        missing_b2b.append("пусконаладка и сервис-центр")
    if not page.get("has_warranty"):
        missing_b2b.append("гарантия")
    if not page.get("has_delivery"):
        missing_b2b.append("доставка по РФ и сроки")
    if missing_b2b and pk != "/":
        errors.append({"code": "WEAK_B2B_TRUST", "severity": "med", "title": f"Не хватает B2B-триггеров: {', '.join(missing_b2b[:3])}"})
        instructions.append({
            "priority": "med",
            "block": "B2B-оффер и снятие возражений (Снижение отказов Метрики)",
            "problem": f"На странице не раскрыты ключевые факторы принятия решения в B2B: {', '.join(missing_b2b)}.",
            "was": "Часть условий отсутствует на странице",
            "recommended": f"Добавить блок из 4–5 иконок под ценой: {', '.join(missing_b2b)}.",
            "wp_steps": [
                "Вставьте универсальный глобальный блок B2B-преимуществ DemoMed в шаблон карточки товара (однократно для всех товаров!).",
            ],
        })

    words = int(page.get("words") or 0)
    if words < 180 and pk != "/":
        errors.append({"code": "THIN_CONTENT", "severity": "high" if in_direct else "med", "title": f"Мало уникального текста ({words} слов) и слабые характеристики"})
        rec_keys = [q["query"] for q in webmaster_queries[:5]] if webmaster_queries else []
        kw_note = f" Органические запросы из Вебмастера, которые стоит естественно включить в H2 и описание: {', '.join(rec_keys)}." if rec_keys else ""
        instructions.append({
            "priority": "high" if in_direct else "med",
            "block": "Полнота контента и таблица характеристик (Яндекс.Вебмастер + Директ)",
            "problem": f"На странице всего {words} слов основного текста (таблиц: {page.get('tables_count', 0)}). Пустые карточки плохо ранжируются в поиске Яндекса и проигрывают по глубине просмотра в Директе.",
            "was": f"{words} слов, таблиц: {page.get('tables_count', 0)}",
            "recommended": f"Расширить описание до 350–600 слов: Назначение -> Преимущества для ЛПУ -> Таблица тех. характеристик -> Комплектация -> 3–4 FAQ.{kw_note}",
            "wp_steps": [
                "Добавьте структурированную HTML-таблицу характеристик и раздел «Комплектация поставки / Ответы на частые вопросы (FAQ)».",
            ],
        })

    if not page.get("viewport"):
        errors.append({"code": "NO_VIEWPORT", "severity": "high", "title": "Отсутствует meta viewport для мобильной адаптации"})
        instructions.append({
            "priority": "high",
            "block": "Мобильная версия (Обязательно для мобильного трафика Директа и РСЯ)",
            "problem": "Без `<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">` страница открывается на смартфонах в десктопном масштабе.",
            "was": "(нет тега viewport)",
            "recommended": "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">",
            "wp_steps": ["Проверьте `<head>` в `header.php` активной темы WordPress."],
        })

    if int(page.get("images_no_alt") or 0) > 2:
        errors.append({"code": "IMG_NO_ALT", "severity": "low", "title": f"У {page['images_no_alt']} фото не заполнен атрибут alt"})
        instructions.append({
            "priority": "low",
            "block": "SEO-атрибуты изображений (Вебмастер / Картинки)",
            "problem": f"Найдено {page['images_no_alt']} изображений без описания alt.",
            "was": f"{page['images_no_alt']} из {page.get('images_total', 0)} без alt",
            "recommended": f"Прописать alt вида: `{pname} — фото оборудования DemoMed`.",
            "wp_steps": ["Заполните поле «Атрибут Alt» в медиатеке WordPress или включите автогенерацию в RankMath/Yoast."],
        })

    # Поведенческая проверка по Метрике
    vis = int((metrika or {}).get("visits") or 0)
    br = float((metrika or {}).get("bounce_rate") or 0.0)
    cr = float((metrika or {}).get("cr_pct") or 0.0)
    if vis >= 25 and (br >= 52.0 or cr < 1.2):
        errors.append({"code": "METRIKA_POOR_UX", "severity": "crit" if br >= 65 else "high", "title": f"Метрика: высокий отказ {br}% / низкий CR {cr}% ({vis} виз.)"})
        extra_ai = learned_insights.get("top_driver_hint") or ""
        instructions.append({
            "priority": "crit" if br >= 65 else "high",
            "block": "Фактические отказы и конверсия Яндекс.Метрики",
            "problem": f"За 90д страница получила {vis} визитов при отказах {br}% и конверсии в цель {cr}%. Это прямой сигнал алгоритмам Директа о нерелевантности или слабом 1-м экране.",
            "was": f"Визитов {vis} • Отказы {br}% • CR {cr}%",
            "recommended": f"Переработать первый экран (фото + цена «от ₽» + РУ + кнопка КП), проверить мобильную вёрстку и отсечь нецелевые ключи в Директе. {extra_ai}".strip(),
            "wp_steps": [
                "Откройте страницу на смартфоне и десктопе: помещаются ли заголовок H1, фото, цена/ориентир и кнопка КП на первый экран без скролла?",
                "Сравните запросы из Директа по этой группе с фактическим ассортиментом на странице.",
            ],
        })

    return errors, instructions


def _score_page_readiness(page: dict, errors: list, metrika: dict) -> int:
    """Рассчитывает итоговую оценку 0..100 готовности страницы к Яндекс.Директу."""
    st = int(page.get("status_code") or 0)
    if st >= 400 or st == 0 or page.get("soft_404"):
        return 5
    score = 96
    sev_pen = {"crit": 16, "high": 9, "med": 4, "low": 1}
    for er in errors:
        score -= sev_pen.get(er.get("severity"), 3)
    if page.get("has_price") and page.get("has_ru") and page.get("has_kp_cta") and int(page.get("forms_count") or 0) > 0:
        score += 4
    vis = int((metrika or {}).get("visits") or 0)
    if vis >= 20:
        cr = float((metrika or {}).get("cr_pct") or 0.0)
        br = float((metrika or {}).get("bounce_rate") or 0.0)
        if cr >= 4.0 and br < 35.0:
            score += 6
        elif br >= 60.0:
            score -= 8
    return max(10, min(100, int(round(score))))


def _learn_from_site_outcomes(db, page_rows: list, prev_pages_map: dict, metrika_map: dict) -> dict:
    """Самообучение ИИ на реальных страницах example-clinic.ru:
    1) Вычисляет эмпирические веса факторов страницы (Ridge-регрессия по отказам и CR Метрики).
    2) Сравнивает изменения DOM между прошлым и текущим краулингом (До/После) и фиксирует уроки."""
    train_x, train_y = [], []
    feature_names = [
        ("H1 задан", lambda p: 1.0 if p.get("h1_count", 0) >= 1 else 0.0),
        ("Title оптимален (20–85)", lambda p: 1.0 if 20 <= p.get("title_len", 0) <= 85 else 0.0),
        ("Meta Description >= 60", lambda p: 1.0 if p.get("meta_desc_len", 0) >= 60 else 0.0),
        ("Указана цена (₽)", lambda p: 1.0 if p.get("has_price") else 0.0),
        ("Есть РУ Минздрава", lambda p: 1.0 if p.get("has_ru") else 0.0),
        ("Есть форма и кнопка КП", lambda p: 1.0 if (p.get("has_kp_cta") and p.get("forms_count", 0) > 0) else 0.0),
        ("Есть блок 44-ФЗ/223-ФЗ", lambda p: 1.0 if p.get("has_44fz") else 0.0),
        ("Есть лизинг", lambda p: 1.0 if p.get("has_leasing") else 0.0),
        ("Есть сервис/гарантия", lambda p: 1.0 if (p.get("has_service") or p.get("has_warranty")) else 0.0),
        ("Есть таблица характеристик", lambda p: 1.0 if p.get("tables_count", 0) > 0 else 0.0),
        ("Счётчик Метрики #103802181", lambda p: 1.0 if p.get("has_target_metrika") else 0.0),
        ("Быстрый ответ (<1.2с)", lambda p: 1.0 if 0 < p.get("ttfb_ms", 9999) < 1200 else 0.0),
        ("Текста >= 200 слов", lambda p: 1.0 if p.get("words", 0) >= 200 else 0.0),
    ]

    for p in page_rows:
        if int(p.get("status_code") or 0) != 200:
            continue
        m = metrika_map.get(p["path_key"]) or {}
        vis = int(m.get("visits") or 0)
        if vis < 8:
            continue
        br = float(m.get("bounce_rate") or 50.0)
        cr = float(m.get("cr_pct") or 0.0)
        # Целевая метрика качества вовлечения и конверсии (0..100)
        target = (max(0.0, 100.0 - br) * 0.45) + (min(cr, 15.0) / 15.0 * 100.0 * 0.55)
        train_x.append([fn(p) for _, fn in feature_names])
        train_y.append(target)

    weights_out = []
    model_r2 = 0.0
    top_driver_hint = ""
    if len(train_x) >= 12:
        try:
            X = np.array(train_x, dtype=float)
            y = np.array(train_y, dtype=float)
            reg = Ridge(alpha=3.0)
            reg.fit(X, y)
            preds = reg.predict(X)
            ss_res = float(np.sum((y - preds) ** 2))
            ss_tot = float(np.sum((y - np.mean(y)) ** 2)) + 1e-6
            model_r2 = round(max(0.0, 1.0 - ss_res / ss_tot), 3)
            for idx, (fname, _) in enumerate(feature_names):
                coef = round(float(reg.coef_[idx]), 2)
                pos_y = [y[i] for i in range(len(X)) if X[i, idx] > 0.5]
                neg_y = [y[i] for i in range(len(X)) if X[i, idx] <= 0.5]
                lift = round((sum(pos_y) / len(pos_y)) - (sum(neg_y) / len(neg_y)), 1) if (pos_y and neg_y) else coef
                weights_out.append({
                    "feature": fname,
                    "coef": coef,
                    "empirical_lift": lift,
                    "with_cnt": len(pos_y),
                    "without_cnt": len(neg_y),
                })
            weights_out.sort(key=lambda w: -abs(w["empirical_lift"]))
            pos_w = [w for w in weights_out if w["empirical_lift"] > 0]
            if pos_w:
                top_driver_hint = f"По данным ИИ на вашем сайте фактор «{pos_w[0]['feature']}» даёт +{pos_w[0]['empirical_lift']} п. индекса вовлечения/CR."
        except Exception as ex:
            logger.debug(f"site_auditor ridge err: {ex}")

    # Сравнение с прошлым сканом (До/После изменений на сайте)
    lessons = load_compressed_snapshot(db, "site_audit_lessons", "global", "latest", as_json=True)
    if not isinstance(lessons, list):
        lessons = []

    new_diffs = []
    if isinstance(prev_pages_map, dict) and prev_pages_map:
        for p in page_rows:
            pk = p["path_key"]
            old = prev_pages_map.get(pk)
            if not old:
                continue
            if old.get("sig_hash") and p.get("sig_hash") and old.get("sig_hash") != p.get("sig_hash"):
                old_sc = int(old.get("readiness_score") or 0)
                new_sc = int(p.get("readiness_score") or 0)
                old_br = float((old.get("metrika") or {}).get("bounce_rate") or 0)
                new_br = float((metrika_map.get(pk) or {}).get("bounce_rate") or 0)
                old_cr = float((old.get("metrika") or {}).get("cr_pct") or 0)
                new_cr = float((metrika_map.get(pk) or {}).get("cr_pct") or 0)
                msg = (
                    f"Обнаружено изменение {pk}: Score {old_sc}→{new_sc} "
                    f"(отказы {old_br}%→{new_br}%, CR {old_cr}%→{new_cr}%)"
                )
                new_diffs.append({
                    "at": _now_msk_str(),
                    "path": pk,
                    "score_delta": new_sc - old_sc,
                    "bounce_delta": round(new_br - old_br, 1),
                    "cr_delta": round(new_cr - old_cr, 2),
                    "summary": msg,
                })

    if new_diffs:
        lessons = (new_diffs[:10] + lessons)[:40]
        try:
            save_compressed_snapshot(db, "site_audit_lessons", "global", "latest", lessons)
        except Exception:
            pass

    model_info = {
        "trained_at": _now_msk_str(),
        "samples_pages": len(train_x),
        "fit_r2": model_r2,
        "feature_impacts": weights_out[:10],
        "top_driver_hint": top_driver_hint,
        "lessons": lessons[:15],
        "changes_detected_now": len(new_diffs),
    }
    try:
        save_compressed_snapshot(db, "site_audit_ml_model", "global", "latest", model_info)
    except Exception:
        pass
    return model_info


def _audit_direct_vs_pages(
    direct_inv: dict,
    crawled_by_pk: dict,
    metrika_map: dict,
    webmaster: dict,
) -> tuple[list, dict]:
    """Сверяет каждую группу Директа (и её объявления/ключи/минус-слова) со всеми страницами сайта через TF-IDF + правила."""
    _NON_LANDING_PARTS = (
        "/privacy-policy", "/forma-soglasiya", "/vakansii", "/news/", "/charity",
        "/assotsiatsiya", "/priglashaem-k-sotrudnichestvu", "/komanda/",
    )
    ok_pages = [
        p for p in crawled_by_pk.values()
        if int(p.get("status_code") or 0) == 200 and not p.get("soft_404") and not p.get("noindex")
        and not any(nl in (p.get("path_key") or "") for nl in _NON_LANDING_PARTS)
    ]
    if not ok_pages:
        return [], {}

    # Строим TF-IDF матрицу по всем рабочим страницам сайта
    corpus = []
    for p in ok_pages:
        pk = p["path_key"]
        slug_words = pk.replace("/", " ").replace("-", " ").replace("_", " ")
        wm_q = webmaster.get("url_queries", {}).get(pk, {}).get("url") or ""
        doc = f"{p.get('text_blob', '')} {slug_words} {slug_words} {wm_q}"
        corpus.append(doc.lower())

    vec = TfidfVectorizer(max_features=12000, ngram_range=(1, 2), min_df=1)
    try:
        page_mat = vec.fit_transform(corpus)
    except Exception:
        page_mat = None

    top_wm_queries = webmaster.get("top_queries") or []
    direct_refs_by_pk = {}
    audits = []

    camp_map = direct_inv.get("campaigns") or {}
    groups = direct_inv.get("groups") or []

    for g in groups:
        gid = g["adgroup_id"]
        cid = g["campaign_id"]
        ads = direct_inv["ads_by_group"].get(gid) or []
        kws = direct_inv["kws_by_group"].get(gid) or []
        on_kws = [k["keyword"] for k in kws if k.get("state") == "ON"]
        if not ads and not on_kws:
            continue

        # Текстовый профиль спроса этой группы Директа
        ad_titles = " ".join(f"{a.get('title', '')} {a.get('title2', '')}" for a in ads)
        kw_blob = " ".join(on_kws[:40]) if on_kws else g["name"]
        group_query_text = f"{g['name']} {g['name']} {kw_blob} {ad_titles}".lower()
        group_tokens = set(_extract_tokens(group_query_text))
        group_stems = {_ru_stem(t) for t in group_tokens if len(t) >= 4}
        group_models = _extract_model_tokens(f"{g['name']} {kw_blob} {ad_titles}")

        # Ранжируем ВСЕ просканированные страницы для этой группы Директа
        cos_scores = np.zeros(len(ok_pages))
        if page_mat is not None and group_query_text.strip():
            try:
                q_vec = vec.transform([group_query_text])
                cos_scores = cosine_similarity(q_vec, page_mat)[0]
            except Exception:
                pass

        candidates = []
        for idx, p in enumerate(ok_pages):
            pk = p["path_key"]
            p_head = f"{p.get('h1', '')} {p.get('title', '')} {pk}".lower()
            p_head_toks = set(_extract_tokens(p_head))
            p_head_stems = {_ru_stem(t) for t in p_head_toks if len(t) >= 4}
            p_models = set(p.get("model_tokens") or [])

            cos_part = float(cos_scores[idx]) * 52.0
            stem_cov = (len(group_stems & p_head_stems) / max(1, min(6, len(group_stems)))) * 28.0 if group_stems else 0.0
            model_bonus = 0.0
            if group_models:
                m_hit = len(group_models & p_models)
                if m_hit > 0:
                    model_bonus = min(22.0, 12.0 + m_hit * 5.0)
                elif pk == "/":
                    model_bonus = -18.0
            # Небольшой бонус за готовность самой страницы
            ready_bonus = (float(p.get("readiness_score") or 50) - 50.0) * 0.14
            # Коммерческий приоритет: карточки и разделы каталога с формой/ценой/РУ выше статей блога
            is_article_like = ("kak-" in pk or "chto-" in pk or "sravnenie" in pk or pk.count("/") <= 2 and not (p.get("has_price") or p.get("has_ru") or p.get("forms_count", 0) > 1))
            comm_bonus = -14.0 if (is_article_like and pk not in ("/", "/shop/", "/service/", "/about/")) else 8.0
            home_pen = -20.0 if (pk == "/" and len(group_stems) >= 2 and "бренд" not in (g["campaign_name"] or "").lower()) else 0.0

            fit = max(0, min(100, int(round(cos_part + stem_cov + model_bonus + ready_bonus + comm_bonus + home_pen))))
            candidates.append((fit, p))

        candidates.sort(key=lambda x: (-x[0], -int(x[1].get("readiness_score") or 0), len(x[1]["path_key"])))
        best_fit, best_page = candidates[0]
        top3 = [
            {
                "url": p["final_url"], "path_key": p["path_key"],
                "fit_score": sc, "readiness": p.get("readiness_score", 0),
                "h1": p.get("h1") or p.get("title") or p["path_key"],
            }
            for sc, p in candidates[:3]
        ]

        # Определяем текущий URL объявлений группы
        active_ads = [a for a in ads if a.get("state") == "ON"] or ads
        cur_hrefs = [a.get("href") or "" for a in active_ads if a.get("href")]
        primary_ad = active_ads[0] if active_ads else {}
        cur_href = primary_ad.get("href") or ""
        cur_clean_url = primary_ad.get("clean_url") or ""
        cur_pk = normalize_path_key(cur_clean_url or cur_href) if cur_href else ""

        cur_page = crawled_by_pk.get(cur_pk)
        cur_fit = 0
        if cur_page:
            for sc, cp in candidates:
                if cp["path_key"] == cur_pk:
                    cur_fit = sc
                    break

        # Записываем связь Страница <- Директ
        if cur_pk:
            direct_refs_by_pk.setdefault(cur_pk, []).append({
                "campaign_id": cid, "campaign_name": g["campaign_name"],
                "adgroup_id": gid, "adgroup_name": g["name"],
                "fit_score": cur_fit, "on_kws": len(on_kws),
            })

        # Выявление ошибок на стыке Директ <-> Сайт
        d_errors = []
        s_errors = []
        direct_actions = []

        # 1. URL не найден или HTTP 4xx/5xx / soft-404
        cur_status = int((cur_page or {}).get("status_code") or 0)
        if not cur_href:
            d_errors.append({"code": "NO_AD_HREF", "severity": "crit", "title": "У объявлений группы не задана посадочная ссылка"})
        elif cur_page and (cur_status >= 400 or cur_status == 0 or cur_page.get("soft_404")):
            d_errors.append({"code": "BROKEN_URL", "severity": "crit", "title": f"Посадочная страница Директа отдаёт HTTP {cur_status or 'ошибку'}"})
            if best_fit >= 45:
                direct_actions.append({
                    "action": "switch_ad_href",
                    "label": f"Заменить битый URL на рабочий → {best_page['path_key']}",
                    "safe_auto": True,
                    "campaign_id": cid, "adgroup_id": gid,
                    "ad_ids": [a["id"] for a in active_ads],
                    "target_url": best_page["final_url"],
                })
        elif cur_page and cur_page.get("out_of_stock"):
            d_errors.append({"code": "OUT_OF_STOCK", "severity": "high", "title": "Товар на посадочной странице отмечен как «снят с производства / нет в наличии»"})

        # 2. Лучшая страница совпадает существенно лучше текущей (учитываем хабы, бренд и РСЯ)
        fit_delta = best_fit - cur_fit
        is_retarget_or_brand = any(w in (g["campaign_name"] + " " + g["name"]).lower() for w in ("бренд", "ретаргет", "дожим", "охват", "похожие"))
        cur_readiness_pre = int((cur_page or {}).get("readiness_score") or 0)
        is_broad_cat_hub = bool(
            cur_page and cur_status == 200 and cur_readiness_pre >= 75 and cur_pk and cur_pk != "/"
            and len(on_kws) >= 20 and len(cur_pk.strip("/").split("/")) <= 2
            and (not cur_page.get("model_tokens") or "/" in g["name"] or len(group_models) >= 3)
            and bool(best_page.get("model_tokens"))
        )
        cur_is_parent_hub = bool((cur_pk and cur_pk != "/" and best_page["path_key"].startswith(cur_pk) and len(on_kws) >= 8) or is_broad_cat_hub)
        if cur_href and best_page["path_key"] != cur_pk and not is_retarget_or_brand and not cur_is_parent_hub and fit_delta >= 18 and best_fit >= 62:
            sev_w = "crit" if (cur_fit < 35 and fit_delta >= 30) else "high"
            d_errors.append({
                "code": "WRONG_LANDING",
                "severity": sev_w,
                "title": f"Неидеальный URL: текущая релевантность {cur_fit}/100, а страница {best_page['path_key']} даёт {best_fit}/100 (+{fit_delta})",
            })
            direct_actions.append({
                "action": "switch_ad_href",
                "label": f"Переключить URL в Директе → {best_page['path_key']} ({best_fit}% совпадение)",
                "safe_auto": bool(cur_fit < 35 and best_fit >= 76 and fit_delta >= 32),
                "campaign_id": cid, "adgroup_id": gid,
                "ad_ids": [a["id"] for a in active_ads],
                "target_url": best_page["final_url"],
            })

        # 3. Проверка UTM и редиректов в Href
        bad_utm_ads = []
        for a in active_ads:
            h = a.get("href") or ""
            if h and (("utm_campaign=" not in h) or ("utm_source=" not in h) or ("%7B" in h) or ("%7D" in h)):
                bad_utm_ads.append(a["id"])
        if bad_utm_ads:
            d_errors.append({"code": "UTM_ERROR", "severity": "high", "title": f"В {len(bad_utm_ads)} объявл. битая/неполная UTM-разметка (нет utm_campaign или %7B)"})
            direct_actions.append({
                "action": "fix_ad_utm",
                "label": f"Исправить UTM-разметку в {len(bad_utm_ads)} объявл.",
                "safe_auto": True,
                "campaign_id": cid, "adgroup_id": gid,
                "ad_ids": bad_utm_ads,
                "target_url": (cur_page or best_page)["final_url"],
            })
        elif cur_page and int(cur_page.get("redirect_hops") or 0) > 0 and cur_page.get("final_url") != cur_clean_url:
            d_errors.append({"code": "HREF_REDIRECT", "severity": "med", "title": f"Ссылка объявления идёт через 301-редирект на {cur_page['final_url']}"})
            direct_actions.append({
                "action": "switch_ad_href",
                "label": f"Убрать редирект 301 (указать прямой URL {cur_page['path_key']})",
                "safe_auto": True,
                "campaign_id": cid, "adgroup_id": gid,
                "ad_ids": [a["id"] for a in active_ads],
                "target_url": cur_page["final_url"],
            })

        # 4. Проверка отсутствующих целевых запросов из Вебмастера, относящихся к идеальной странице
        target_p = cur_page or best_page
        t_models = set(target_p.get("model_tokens") or [])
        t_stems = {_ru_stem(t) for t in _extract_tokens(f"{target_p.get('h1','')} {target_p.get('title','')}") if len(t) >= 4}
        on_kw_norms = {_norm_kw_text(k) for k in on_kws}
        missing_wm_kws = []
        _GENERIC_MED_STEMS = {_ru_stem(x) for x in ("купить", "цена", "медицинский", "оборудование", "аппарат", "система", "устройство", "компания", "официальный", "москва")}
        t_spec_stems = {s for s in t_stems if s not in _GENERIC_MED_STEMS}
        if t_models or len(t_spec_stems) >= 2:
            for wq in top_wm_queries:
                q_str = wq["query"]
                qn = _norm_kw_text(q_str)
                if not qn or qn in on_kw_norms:
                    continue
                if any(b in qn for b in ("отзыв", "инструкц", "скачать", "ремонт", "ваканси", "авито", "форум", "озон", "wildberries", "как ", "что такое", "почему", "зачем", "example-clinic", ".ru", ".com", ".рф")):
                    continue
                q_models = _extract_model_tokens(q_str)
                q_stems = {_ru_stem(t) for t in _extract_tokens(q_str) if len(t) >= 4} - _GENERIC_MED_STEMS
                hit_model = bool(t_models and (t_models & q_models))
                hit_stem = len(t_spec_stems & q_stems) >= 2
                if (hit_model or hit_stem) and (wq.get("clicks", 0) >= 2 or wq.get("impressions", 0) >= 25):
                    missing_wm_kws.append(q_str)
                if len(missing_wm_kws) >= 10:
                    break
        if missing_wm_kws:
            d_errors.append({"code": "MISSING_WM_KEYS", "severity": "med", "title": f"Вебмастер показывает {len(missing_wm_kws)} целевых запроса по этой теме, которых нет в группе Директа"})
            direct_actions.append({
                "action": "add_keywords",
                "label": f"Добавить {len(missing_wm_kws)} запросов из Вебмастера в группу",
                "safe_auto": False,
                "campaign_id": cid, "adgroup_id": gid,
                "keywords": missing_wm_kws[:10],
            })

        # 5. Проверка самоблокирующих минус-слов в группе и кампании
        c_negs = (camp_map.get(cid) or {}).get("negatives") or []
        g_negs = g.get("negatives") or []
        all_negs = [sanitize_direct_negative(x) for x in (c_negs + g_negs) if str(x).strip()]
        t_title_toks = set(_extract_tokens(f"{target_p.get('h1','')} {target_p.get('title','')}")) | t_models
        blocking_negs = []
        for nw in dict.fromkeys(all_negs):
            clean_n = nw.lstrip("!-").strip().lower()
            if len(clean_n) >= 3 and clean_n in t_title_toks and clean_n in (group_tokens | group_models):
                blocking_negs.append(nw)
        if blocking_negs:
            d_errors.append({"code": "SELF_BLOCK_NEG", "severity": "crit", "title": f"Минус-слова пересекаются с моделью/H1 страницы: {', '.join(blocking_negs[:5])}"})
            g_block = [b for b in blocking_negs if b in [sanitize_direct_negative(x) for x in g_negs]]
            if g_block:
                direct_actions.append({
                    "action": "remove_group_negatives",
                    "label": f"Убрать самоблокирующие минус-слова группы ({len(g_block)})",
                    "safe_auto": True,
                    "campaign_id": cid, "adgroup_id": gid,
                    "negatives": g_block,
                })

        # 6. Ошибки самой страницы, влияющие на эту группу Директа
        if cur_page:
            if not cur_page.get("has_target_metrika"):
                s_errors.append("Нет счётчика Метрики #103802181")
            if not cur_page.get("has_kp_cta") or int(cur_page.get("forms_count") or 0) == 0:
                s_errors.append("Нет формы КП / CTA")
            if not cur_page.get("has_ru"):
                s_errors.append("Не указано РУ Минздрава")
            if not cur_page.get("has_price"):
                s_errors.append("Нет цены («от ₽»)")
            if not cur_page.get("h1"):
                s_errors.append("Отсутствует H1")
            elif group_models and not (group_models & set(cur_page.get("model_tokens") or [])) and cur_pk != "/":
                s_errors.append(f"В H1/Title нет моделей из ключей ({', '.join(sorted(group_models)[:3])})")

        cur_metrika = metrika_map.get(cur_pk) or {}
        cur_readiness = int((cur_page or {}).get("readiness_score") or 0)
        ideal_score = int(round((cur_fit * 0.55) + (cur_readiness * 0.45))) if cur_page else 0

        audits.append({
            "campaign_id": cid,
            "campaign_name": g["campaign_name"],
            "campaign_state": g["campaign_state"],
            "adgroup_id": gid,
            "adgroup_name": g["name"],
            "on_keywords_count": len(on_kws),
            "sample_keywords": on_kws[:6],
            "ads_count": len(active_ads),
            "ad_title": primary_ad.get("title") or "",
            "current_href": cur_href,
            "current_url": cur_clean_url,
            "current_path": cur_pk or "(нет URL)",
            "current_status": cur_status,
            "current_fit_score": cur_fit,
            "current_readiness": cur_readiness,
            "ideal_score": ideal_score,
            "best_url": best_page["final_url"],
            "best_path": best_page["path_key"],
            "best_fit_score": best_fit,
            "best_readiness": int(best_page.get("readiness_score") or 0),
            "fit_delta": fit_delta,
            "top_candidates": top3,
            "metrika": cur_metrika,
            "direct_errors": d_errors,
            "site_errors": s_errors,
            "direct_actions": direct_actions,
            "missing_wm_keywords": missing_wm_kws,
            "status_verdict": (
                "critical" if any(e["severity"] == "crit" for e in d_errors)
                else ("needs_fix" if (d_errors or s_errors or ideal_score < 70) else "ideal")
            ),
        })

    audits.sort(key=lambda x: (
        0 if x.get("campaign_state") == "ON" else 1,
        0 if x["status_verdict"] == "critical" else (1 if x["status_verdict"] == "needs_fix" else 2),
        x["ideal_score"],
        -x["on_keywords_count"],
    ))
    return audits, direct_refs_by_pk


def apply_direct_site_fix(db, payload: dict) -> dict:
    """Выполняет 1-клик исправление в Яндекс.Директе по результатам аудита сайта (с бэкапом и логом ИИ)."""
    action = str((payload or {}).get("action") or "").strip()
    cid = str((payload or {}).get("campaign_id") or "").strip()
    gid = str((payload or {}).get("adgroup_id") or "").strip()
    source = str((payload or {}).get("_source") or "site_audit_ui")
    if not cid.isdigit():
        return {"ok": False, "error": "Некорректный ID кампании"}

    tok = _direct_token()
    if not tok:
        return {"ok": False, "error": "Не задан YANDEX_DIRECT_TOKEN"}

    if action == "add_keywords":
        kws = [sanitize_direct_keyword(str(k), fix_typos=True, preserve_operators=False) for k in (payload.get("keywords") or [])]
        kws = [k for k in dict.fromkeys(kws) if k]
        if not kws:
            return {"ok": False, "error": "Нет валидных ключевых фраз"}
        res = apply_direct_optimization(db, cid, "add_keywords", {
            "keywords": kws[:25],
            "adgroup_id": gid,
            "rec_key": "site_audit_add_keywords",
            "rec_title": "Ключи из Вебмастера/анализа посадочной",
            "_source": source,
        })
        return res

    if action in ("switch_ad_href", "fix_ad_utm"):
        target_url = normalize_site_url(str(payload.get("target_url") or ""))
        if not target_url:
            return {"ok": False, "error": "Не указан корректный целевой URL сайта"}
        ad_ids = [int(x) for x in (payload.get("ad_ids") or []) if str(x).isdigit()]
        sel = {"Ids": ad_ids} if ad_ids else ({"AdGroupIds": [int(gid)]} if gid.isdigit() else {"CampaignIds": [int(cid)]})
        ra = _direct_post(tok, "ads", "get", {
            "SelectionCriteria": sel,
            "FieldNames": ["Id", "AdGroupId", "CampaignId", "State", "Type"],
            "TextAdFieldNames": ["Href"],
            "Page": {"Limit": 200},
        })
        if ra.get("error"):
            return {"ok": False, "error": ra["error"].get("error_detail") or ra["error"].get("error_string")}
        ads = (ra.get("result") or {}).get("Ads") or []
        if not ads:
            return {"ok": False, "error": "Объявления в указанной группе не найдены"}

        rollback_items = []
        upd_payload = []
        default_utm = f"utm_source=yandex&utm_medium=cpc&utm_campaign={cid}&utm_content=cid_{{campaign_id}}-gid_{{adgroup_id}}-aid_{{ad_id}}&utm_term={{keyword}}"

        for a in ads:
            ta = a.get("TextAd") or {}
            old_href = (ta.get("Href") or "").strip()
            if not old_href and a.get("Type") != "TEXT_AD":
                continue
            rollback_items.append({"id": int(a["Id"]), "href": old_href})

            # Сохраняем существующие чистые UTM-метки или чиним битые
            old_q = old_href.split("?", 1)[1] if "?" in old_href else ""
            bad_utm = (not old_q) or ("utm_campaign=" not in old_q) or ("utm_source=" not in old_q) or ("%7B" in old_q) or ("%7D" in old_q)
            use_q = default_utm if (action == "fix_ad_utm" or bad_utm) else old_q
            base_target = target_url.split("?")[0] if action == "switch_ad_href" else (old_href.split("?")[0] or target_url.split("?")[0])
            new_href = f"{base_target}?{use_q}"
            if new_href != old_href:
                upd_payload.append({"Id": int(a["Id"]), "TextAd": {"Href": new_href}})

        if not upd_payload:
            return {"ok": True, "message": "Ссылки объявлений уже соответствуют целевому URL и UTM."}

        rb_id = f"rb_{int(time.time())}_{uuid.uuid4().hex[:6]}"
        save_compressed_snapshot(db, "site_audit_rollback", rb_id, "latest", {
            "action": action, "campaign_id": cid, "adgroup_id": gid, "ads": rollback_items,
        })

        ua = _direct_post(tok, "ads", "update", {"Ads": upd_payload[:100]})
        if ua.get("error"):
            return {"ok": False, "error": ua["error"].get("error_detail") or ua["error"].get("error_string")}
        ures = (ua.get("result") or {}).get("UpdateResults") or []
        ok_ids = [r.get("Id") for r in ures if not r.get("Errors")]
        errs = [r["Errors"][0].get("Details") or r["Errors"][0].get("Message") for r in ures if r.get("Errors")]
        if not ok_ids and errs:
            return {"ok": False, "error": errs[0]}

        # Отправка в модерацию (требование Директа после обновления URL)
        if ok_ids:
            try:
                _direct_post(tok, "ads", "moderate", {"SelectionCriteria": {"Ids": ok_ids[:100]}})
            except Exception:
                pass

        try:
            db.query(CompressedSnapshot).filter(
                CompressedSnapshot.kind == "camp_audit_full",
                CompressedSnapshot.entity_id == cid,
            ).delete(synchronize_session=False)
            db.commit()
        except Exception:
            db.rollback()

        msg = f"Обновлено {len(ok_ids)} объявлений группы #{gid} → {target_url} (бэкап: {rb_id})"
        try:
            from app.ai_ops_bus import log_ai_operation
            log_ai_operation(
                db, source=source, category="site_auditor", action=f"site_audit.{action}",
                status="ok", campaign_id=cid, summary=msg[:260],
                details={"adgroup_id": gid, "target_url": target_url, "rollback_id": rb_id},
            )
        except Exception:
            pass
        return {"ok": True, "message": msg, "updated_ads": len(ok_ids), "rollback_id": rb_id}

    if action == "remove_group_negatives":
        if not gid.isdigit():
            return {"ok": False, "error": "Не указан ID группы"}
        to_rem = {sanitize_direct_negative(str(w)).lower() for w in (payload.get("negatives") or []) if str(w).strip()}
        rag = _direct_post(tok, "adgroups", "get", {
            "SelectionCriteria": {"Ids": [int(gid)]},
            "FieldNames": ["Id", "Name", "NegativeKeywords"],
        })
        ag_list = (rag.get("result") or {}).get("AdGroups") or []
        if not ag_list:
            return {"ok": False, "error": "Группа не найдена в Директе"}
        cur_negs = ((ag_list[0].get("NegativeKeywords") or {}).get("Items") or [])
        rb_id = f"rb_{int(time.time())}_{uuid.uuid4().hex[:6]}"
        save_compressed_snapshot(db, "site_audit_rollback", rb_id, "latest", {
            "action": "remove_group_negatives", "campaign_id": cid, "adgroup_id": gid, "negatives": cur_negs,
        })
        new_negs = [w for w in cur_negs if sanitize_direct_negative(str(w)).lower() not in to_rem]
        uag = _direct_post(tok, "adgroups", "update", {
            "AdGroups": [{"Id": int(gid), "NegativeKeywords": {"Items": new_negs}}]
        })
        if uag.get("error"):
            return {"ok": False, "error": uag["error"].get("error_detail") or uag["error"].get("error_string")}
        msg = f"Удалены самоблокирующие минус-слова в группе #{gid}: снято {len(cur_negs) - len(new_negs)} слов"
        try:
            from app.ai_ops_bus import log_ai_operation
            log_ai_operation(
                db, source=source, category="site_auditor", action="site_audit.remove_group_negatives",
                status="ok", campaign_id=cid, summary=msg[:260],
                details={"adgroup_id": gid, "rollback_id": rb_id},
            )
        except Exception:
            pass
        return {"ok": True, "message": msg, "rollback_id": rb_id}

    return {"ok": False, "error": f"Неизвестное действие: {action}"}


def rollback_direct_site_fix(db, rollback_id: str) -> dict:
    """Откатывает применённое исправление Директа по ID бэкапа."""
    snap = load_compressed_snapshot(db, "site_audit_rollback", rollback_id, "latest", as_json=True)
    if not isinstance(snap, dict):
        return {"ok": False, "error": f"Снимок отката {rollback_id} не найден"}
    tok = _direct_token()
    if not tok:
        return {"ok": False, "error": "Не задан YANDEX_DIRECT_TOKEN"}
    act = snap.get("action")
    if act in ("switch_ad_href", "fix_ad_utm"):
        upd = [{"Id": int(a["id"]), "TextAd": {"Href": a["href"]}} for a in (snap.get("ads") or []) if a.get("href")]
        if not upd:
            return {"ok": False, "error": "В снимке нет исходных URL"}
        r = _direct_post(tok, "ads", "update", {"Ads": upd[:100]})
        if r.get("error"):
            return {"ok": False, "error": r["error"].get("error_detail") or r["error"].get("error_string")}
        return {"ok": True, "message": f"Откачено {len(upd)} объявлений ({rollback_id})"}
    if act == "remove_group_negatives":
        gid = int(snap["adgroup_id"])
        r = _direct_post(tok, "adgroups", "update", {
            "AdGroups": [{"Id": gid, "NegativeKeywords": {"Items": snap.get("negatives") or []}}]
        })
        if r.get("error"):
            return {"ok": False, "error": r["error"].get("error_detail") or r["error"].get("error_string")}
        return {"ok": True, "message": f"Минус-слова группы #{gid} восстановлены ({rollback_id})"}
    return {"ok": False, "error": "Неизвестный формат отката"}


def run_full_site_audit(
    db,
    trigger: str = "manual",
    max_pages_override: int = None,
    slot_key: str = "",
    run_autopilot: bool = True,
) -> dict:
    """Главный цикл краулера и единого аудита: Сайт + Вебмастер + Метрика + Директ + CRM + ИИ-обучение + Автопилот."""
    if get_crawl_progress().get("running"):
        return {"ok": False, "error": "Краулинг уже выполняется в фоне"}

    cfg = get_site_audit_config(db)
    max_pages = int(max_pages_override or cfg.get("max_pages") or 500)
    max_pages = max(20, min(1500, max_pages))
    conc = max(2, min(16, int(cfg.get("concurrency") or 8)))

    t0 = time.time()
    _set_progress(
        running=True, phase="Собираю URL из Sitemap, Директа, Метрики и Вебмастера...",
        crawled=0, total=0, current_url="", started_at=_now_msk_str(), finished_at="", last_error="",
    )

    try:
        # 1. Сбор внешних источников (Вебмастер, Метрика, Директ, Sitemap)
        webmaster = _fetch_webmaster_intel()
        metrika_map = _fetch_metrika_all_landings(days=90)
        direct_inv = _fetch_direct_full_inventory(db)
        try:
            db.rollback()
        except Exception:
            pass

        headers_http = {
            "User-Agent": "Mozilla/5.0 (compatible; DemoMedSiteAuditor/2.0; +https://example-clinic.ru)",
            "Accept-Language": "ru-RU,ru;q=0.9",
        }
        with httpx.Client(timeout=15, follow_redirects=True, headers=headers_http) as cl_sm:
            sitemap_urls, robots_info = _discover_sitemap_urls(cl_sm)

        # Объединяем все очереди URL (приоритет: Директ -> Главная -> Метрика -> Вебмастер -> Sitemap)
        url_queue = []
        seen_pk = set()

        def _push_u(u):
            nu = normalize_site_url(u)
            if not nu or _SKIP_EXT_RE.search(nu) or any(sp in nu.lower() for sp in _SKIP_PATH_PARTS):
                return
            pk = normalize_path_key(nu)
            if pk not in seen_pk:
                seen_pk.add(pk)
                url_queue.append(nu)

        for u in sorted(direct_inv.get("all_urls") or []):
            _push_u(u)
        _push_u(SITE_BASE + "/")
        for pk in metrika_map:
            _push_u(SITE_BASE + pk)
        for pk in (webmaster.get("url_queries") or {}):
            _push_u(SITE_BASE + pk)
        for u in sitemap_urls:
            _push_u(u)

        # 2. Многопоточный краулинг всех страниц (до max_pages, с дообходом внутренних ссылок)
        crawled_raw = []
        crawled_by_pk = {}
        idx_cursor = 0
        include_bfs = bool(cfg.get("crawl_include_bfs", True))

        _set_progress(phase="Сканирую страницы сайта (HTML, мета-теги, формы, Метрика)...", total=min(max_pages, max(len(url_queue), 1)))

        with httpx.Client(
            timeout=14,
            follow_redirects=True,
            headers=headers_http,
            limits=httpx.Limits(max_connections=conc * 2, max_keepalive_connections=conc),
        ) as crawl_cl:
            while idx_cursor < len(url_queue) and len(crawled_raw) < max_pages:
                batch = url_queue[idx_cursor: idx_cursor + max(conc * 3, 24)]
                idx_cursor += len(batch)
                remaining_quota = max_pages - len(crawled_raw)
                batch = batch[:remaining_quota]
                if not batch:
                    break

                with ThreadPoolExecutor(max_workers=conc) as pool:
                    futs = {pool.submit(_crawl_single_url, crawl_cl, u): u for u in batch}
                    for fut in as_completed(futs):
                        item = fut.result()
                        crawled_raw.append(item)
                        pk = item["path_key"]
                        if pk not in crawled_by_pk or (int(item.get("status_code") or 0) == 200 and int(crawled_by_pk[pk].get("status_code") or 0) != 200):
                            crawled_by_pk[pk] = item

                        if include_bfs and len(url_queue) < max_pages * 2:
                            for il in (item.get("internal_links") or []):
                                _push_u(il)

                        _set_progress(
                            crawled=len(crawled_raw),
                            total=min(max_pages, max(len(url_queue), len(crawled_raw))),
                            current_url=item.get("url") or "",
                        )

        _set_progress(phase="Синтез: CRM-лиды, самообучение ИИ и сверка с Яндекс.Директом...")

        # 3. Загружаем прошлый снимок страниц для До/После обучения (сброс старой транзакции + защита от 1412)
        try:
            db.rollback()
        except Exception:
            pass
        prev_snap = load_compressed_snapshot(db, "site_audit_full", "global", "latest", as_json=True)
        prev_pages_map = {}
        if isinstance(prev_snap, dict):
            for op in (prev_snap.get("pages") or []):
                if op.get("path_key"):
                    prev_pages_map[op["path_key"]] = op

        # Привязка CRM (Event) по ключевым моделям/путям с ретраем при OPTIMIZE TABLE (MySQL 1412)
        crm_events = []
        for _att in range(3):
            try:
                crm_events = db.query(Event).order_by(Event.id.desc()).limit(3500).all()
                break
            except Exception as _ev_ex:
                try:
                    db.rollback()
                except Exception:
                    pass
                if _att == 2:
                    logger.warning(f"site_auditor Event retry exhausted: {_ev_ex}")
                else:
                    time.sleep(0.6)
        crm_blobs = []
        seen_crm_l = set()
        for ev in crm_events:
            if ev.lead_id and ev.lead_id not in seen_crm_l:
                seen_crm_l.add(ev.lead_id)
                crm_blobs.append({
                    "blob": f"{ev.title or ''} {ev.utm_term or ''} {ev.utm_campaign or ''}".lower(),
                    "tier1": "1 ур" in (ev.lead_tier or "").lower(),
                    "won_rev": int(ev.amount or 0) if ev.status == "Сделка успешна" else 0,
                })

        # 4. Предварительная оценка всех страниц (для передачи Readiness в сверку с Директом)
        for p in crawled_by_pk.values():
            pk = p["path_key"]
            m_info = metrika_map.get(pk) or {}
            errs0, _ = _build_site_instructions(p, [], [], m_info, {})
            p["readiness_score"] = _score_page_readiness(p, errs0, m_info)

        # 5. Сверка Директа со всеми просканированными страницами
        direct_audits, direct_refs_by_pk = _audit_direct_vs_pages(direct_inv, crawled_by_pk, metrika_map, webmaster)

        # 6. Самообучение ИИ на реальных страницах (Ridge по Метрике + diff с прошлым сканом)
        page_values = list(crawled_by_pk.values())
        ml_site_model = _learn_from_site_outcomes(db, page_values, prev_pages_map, metrika_map)

        # 7. Финальный детальный разбор каждой страницы + инструкции для WP + привязка Вебмастера/CRM/Директа
        top_wm_q = webmaster.get("top_queries") or []
        wm_by_pk = webmaster.get("url_queries") or {}
        final_pages = []
        for p in page_values:
            pk = p["path_key"]
            m_info = metrika_map.get(pk) or {}
            d_refs = direct_refs_by_pk.get(pk) or []
            p_models = set(p.get("model_tokens") or [])
            p_stems = {_ru_stem(t) for t in _extract_tokens(f"{p.get('h1','')} {p.get('title','')}") if len(t) >= 4}

            # Релевантные запросы из Вебмастера для этой страницы
            page_wm_qs = []
            if p_models or len(p_stems) >= 2:
                for wq in top_wm_q:
                    qm = _extract_model_tokens(wq["query"])
                    qs = {_ru_stem(t) for t in _extract_tokens(wq["query"]) if len(t) >= 4}
                    if (p_models and (p_models & qm)) or len(p_stems & qs) >= 2:
                        page_wm_qs.append(wq)
                    if len(page_wm_qs) >= 8:
                        break

            # CRM совпадения
            crm_l, crm_t1, crm_rev = 0, 0, 0
            match_toks = list(p_models)[:3] + [t for t in _extract_tokens(p.get("h1") or p.get("title") or "") if len(t) >= 5][:2]
            if match_toks and pk != "/":
                for cb in crm_blobs:
                    if any(mt in cb["blob"] for mt in match_toks[:3]):
                        crm_l += 1
                        if cb["tier1"]:
                            crm_t1 += 1
                        crm_rev += cb["won_rev"]

            errs, instrs = _build_site_instructions(p, d_refs, page_wm_qs, m_info, ml_site_model)
            r_score = _score_page_readiness(p, errs, m_info)

            # Очищаем тяжёлые текстовые поля перед сохранением снимка в MySQL
            p_clean = {k: v for k, v in p.items() if k not in ("text_blob", "internal_links")}
            p_clean.update({
                "readiness_score": r_score,
                "verdict": (
                    "critical" if (r_score < 45 or int(p.get("status_code") or 0) >= 400 or any(e["severity"] == "crit" for e in errs))
                    else ("ideal" if r_score >= 82 and not any(e["severity"] in ("crit", "high") for e in errs) else ("good" if r_score >= 65 else "needs_fix"))
                ),
                "errors": errs,
                "instructions": instrs,
                "metrika": m_info,
                "webmaster": wm_by_pk.get(pk) or {},
                "webmaster_queries": page_wm_qs,
                "direct_groups": d_refs,
                "in_direct": len(d_refs) > 0,
                "crm": {"leads": crm_l, "tier1": crm_t1, "revenue": crm_rev},
            })
            final_pages.append(p_clean)

        final_pages.sort(key=lambda x: (
            0 if x["in_direct"] else 1,
            0 if x["verdict"] == "critical" else (1 if x["verdict"] == "needs_fix" else 2),
            x["readiness_score"],
            -(int((x.get("metrika") or {}).get("visits") or 0)),
        ))

        # 8. Автономный ИИ-Автопилот (если включён safe_auto / full_auto)
        autopilot_actions = []
        ap_mode = cfg.get("ai_autopilot_mode") or "safe_auto"
        max_auto = int(cfg.get("max_auto_direct_changes_per_run") or 8)
        if run_autopilot and ap_mode in ("safe_auto", "full_auto"):
            _set_progress(phase="ИИ-Автопилот: безопасное автоустранение найденных проблем в Директе и системе...")
            applied_cnt = 0
            for da in direct_audits:
                if da.get("campaign_state") != "ON":
                    continue
                if applied_cnt >= max_auto:
                    break
                for act in da.get("direct_actions") or []:
                    if applied_cnt >= max_auto:
                        break
                    allow = False
                    if ap_mode == "full_auto" and act.get("action") in ("switch_ad_href", "fix_ad_utm", "remove_group_negatives"):
                        if act["action"] != "switch_ad_href" or (da["best_fit_score"] >= 72 and da["fit_delta"] >= 24):
                            allow = True
                    elif ap_mode == "safe_auto" and act.get("safe_auto"):
                        allow = True
                    if allow:
                        act_p = dict(act)
                        act_p["_source"] = f"ai_autopilot:{trigger}"
                        res_fix = apply_direct_site_fix(db, act_p)
                        applied_cnt += 1
                        autopilot_actions.append({
                            "at": _now_msk_str(),
                            "ok": bool(res_fix.get("ok")),
                            "campaign_id": act.get("campaign_id"),
                            "adgroup_id": act.get("adgroup_id"),
                            "action": act.get("action"),
                            "title": act.get("label"),
                            "result": res_fix.get("message") or res_fix.get("error") or "",
                            "rollback_id": res_fix.get("rollback_id") or "",
                        })

            if cfg.get("ai_control_all_systems", True):
                try:
                    from app.ai_brain import run_autonomous_brain_cycle
                    br_res = run_autonomous_brain_cycle(db, trigger=f"site_audit:{trigger}", include_live=True, force_self_check=False)
                    for ar in (br_res.get("auto_resolved") or [])[:5]:
                        autopilot_actions.append({
                            "at": _now_msk_str(),
                            "ok": True,
                            "campaign_id": "-",
                            "adgroup_id": "-",
                            "action": ar.get("kind") or "brain",
                            "title": ar.get("title") or "ИИ-Контроль системы",
                            "result": ar.get("detail") or "",
                            "rollback_id": "",
                        })
                except Exception as ex:
                    logger.debug(f"site_auditor brain link err: {ex}")

        if autopilot_actions:
            ap_hist = load_compressed_snapshot(db, "site_audit_autopilot_log", "global", "latest", as_json=True)
            if not isinstance(ap_hist, list):
                ap_hist = []
            ap_hist = (autopilot_actions + ap_hist)[:60]
            save_compressed_snapshot(db, "site_audit_autopilot_log", "global", "latest", ap_hist)

        # 9. Запросы из Вебмастера, которые ещё вообще не покрыты Директом
        all_direct_kw_norms = {
            _norm_kw_text(k["keyword"])
            for klist in (direct_inv.get("kws_by_group") or {}).values()
            for k in klist
            if k.get("state") == "ON"
        }
        wm_uncovered = []
        for wq in top_wm_q:
            qn = _norm_kw_text(wq["query"])
            if not qn or qn in all_direct_kw_norms:
                continue
            if any(b in qn for b in ("отзыв", "инструкц", "скачать", "ремонт", "ваканси", "авито", "форум", "озон", "wildberries", "реферат")):
                continue
            if wq.get("impressions", 0) >= 10 or wq.get("clicks", 0) >= 1:
                wm_uncovered.append(wq)
            if len(wm_uncovered) >= 40:
                break

        # 10. Сводка отчёта
        cnt_tot = len(final_pages)
        avg_score = round(sum(p["readiness_score"] for p in final_pages) / cnt_tot, 1) if cnt_tot else 0.0
        cnt_ideal = sum(1 for p in final_pages if p["verdict"] == "ideal")
        cnt_crit = sum(1 for p in final_pages if p["verdict"] == "critical")
        cnt_fix = sum(1 for p in final_pages if p["verdict"] in ("needs_fix", "good") and p["errors"])
        cnt_no_met = sum(1 for p in final_pages if int(p.get("status_code") or 0) == 200 and not p.get("has_target_metrika"))
        cnt_d_crit = sum(1 for d in direct_audits if d["status_verdict"] == "critical")
        cnt_d_fix = sum(1 for d in direct_audits if d["direct_actions"])
        dur_sec = round(time.time() - t0, 1)

        report = {
            "ok": True,
            "generated_at": _now_msk_str(),
            "trigger": trigger,
            "duration_sec": dur_sec,
            "summary": {
                "pages_crawled": cnt_tot,
                "sitemap_urls_found": len(sitemap_urls),
                "avg_readiness_score": avg_score,
                "ideal_pages": cnt_ideal,
                "critical_pages": cnt_crit,
                "needs_fix_pages": cnt_fix,
                "no_metrika_pages": cnt_no_met,
                "direct_groups_checked": len(direct_audits),
                "direct_groups_critical": cnt_d_crit,
                "direct_groups_actionable": cnt_d_fix,
                "autopilot_applied_now": len(autopilot_actions),
                "webmaster_sqi": webmaster.get("sqi", 0),
                "webmaster_indexed": webmaster.get("searchable_pages", 0),
                "webmaster_excluded": webmaster.get("excluded_pages", 0),
            },
            "robots": robots_info,
            "webmaster": {
                "ok": webmaster.get("ok", False),
                "error": webmaster.get("error", ""),
                "host_id": webmaster.get("host_id", ""),
                "sqi": webmaster.get("sqi", 0),
                "searchable_pages": webmaster.get("searchable_pages", 0),
                "excluded_pages": webmaster.get("excluded_pages", 0),
                "problems_summary": webmaster.get("problems_summary") or {},
                "diagnostics": webmaster.get("diagnostics") or [],
                "uncovered_queries": wm_uncovered,
                "top_queries": top_wm_q[:50],
            },
            "direct_audits": direct_audits,
            "pages": final_pages[:600],
            "ml_learning": ml_site_model,
            "autopilot_actions_now": autopilot_actions,
        }

        save_compressed_snapshot(db, "site_audit_full", "global", "latest", report)
        cfg["last_run_at"] = report["generated_at"]
        if slot_key:
            cfg["last_scheduled_key"] = slot_key
        save_compressed_snapshot(db, "site_audit_config", "global", "latest", cfg)

        try:
            from app.ai_ops_bus import log_ai_operation
            log_ai_operation(
                db, source=f"crawler:{trigger}", category="site_auditor", action="site_audit.crawl",
                status="ok" if cnt_crit == 0 else "warn",
                summary=f"Краулинг {cnt_tot} стр. ({dur_sec}с): ср.оценка {avg_score}/100, крит.стр {cnt_crit}, правок Директа {cnt_d_fix}, авто-испр. {len(autopilot_actions)}",
                ai_lesson=ml_site_model.get("top_driver_hint") or "",
            )
        except Exception:
            pass

        _set_progress(running=False, phase="Готово", finished_at=_now_msk_str(), crawled=cnt_tot, total=cnt_tot)
        return report
    except Exception as ex:
        logger.exception("run_full_site_audit failed")
        _set_progress(running=False, phase="Ошибка", last_error=str(ex), finished_at=_now_msk_str())
        return {"ok": False, "error": str(ex)}


def get_site_audit_dashboard_data(db) -> dict:
    """Возвращает последний отчёт краулера, настройки расписания, статус ИИ-обучения и историю автопилота."""
    report = load_compressed_snapshot(db, "site_audit_full", "global", "latest", as_json=True)
    cfg = get_site_audit_config(db)
    ap_log = load_compressed_snapshot(db, "site_audit_autopilot_log", "global", "latest", as_json=True)
    ml_info = load_compressed_snapshot(db, "site_audit_ml_model", "global", "latest", as_json=True)
    brain_st = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True)
    health_st = load_compressed_snapshot(db, "system_health", "global", "latest", as_json=True)

    return {
        "ok": True,
        "has_report": isinstance(report, dict) and bool(report.get("ok")),
        "report": report if isinstance(report, dict) else {},
        "config": cfg,
        "progress": get_crawl_progress(),
        "autopilot_log": ap_log if isinstance(ap_log, list) else [],
        "ml_learning": ml_info if isinstance(ml_info, dict) else {},
        "brain": brain_st if isinstance(brain_st, dict) else {},
        "system_health": health_st if isinstance(health_st, dict) else {},
    }
