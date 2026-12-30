import os
import re
import logging
from datetime import datetime, timedelta
from sqlalchemy import func

from app.database import (
    Event, DirectCampaign, DirectStat, WebhookQueue, SiteTouch, MangoCall,
    load_compressed_snapshot,
)
from app.self_check import is_lead_qualified_events, get_latest_self_check
from app.system_scanner import get_latest_system_health
from app.roi_guard import get_roi_guard_state
from app.metrika_cdp import inspect_direct_priority_goals

logger = logging.getLogger(__name__)


SECTIONS_REGISTRY = [
    {
        "slug": "overview",
        "tab_name": "Обзор и Каналы",
        "title": "Обзор и Каналы привлечения (Трафик, Лиды, Сделки и ROMI)",
        "route": "/docs/section/overview",
        "tab_id": "overview",
        "summary": "Главный управленческий экран: сквозная эффективность каналов (Директ, SEO, прямые/звонки/почта), 7 верхних KPI, Индекс аналитики ИИ, графики динамики и сравнение периодов А vs Б.",
        "sources": ["DirectCampaign / DirectStat (Яндекс.Директ)", "Event (Битрикс24)", "Яндекс.Метрика #103802181 (Data-Driven вклад каналов)", "local_ai (прогноз и скоринг)"],
        "how_it_works": [
            "Все лиды группируются с привязанными сделками в единую сквозную цепочку (root_id), исключая двойной счёт.",
            "Таблица 1.1 сопоставляет прямые метки UTM/YCLID с расходом Директа: Показы, Клики, Расход, Лиды, 1/2 уровень качества, CPL, Сделки > 0, Выручка, ДРР и ROMI.",
            "Таблица 1.2 (Метрика) показывает скрытый вклад рекламы через копирование почты, клики по телефону и формы даже там, где CRM потеряла UTM.",
            "Индекс аналитики ИИ (0–100) суммирует ROMI, долю слива бюджета (кампании с 0 лидов), процент брака в CRM и долю потерянных меток.",
        ],
        "formulas": [
            "CPL = Расход Директа / Лиды с UTM-меткой Директа",
            "Конверсия Лид -> Сделка = Сделки (> 0 ₽) / Всего лидов * 100%",
            "ДРР % = Расход Директа / Выручка успешных сделок * 100%",
            "ROMI (%) = (Выручка успешных сделок - Расход) / Расход * 100%",
        ],
        "ai_control": "ИИ отслеживает разрыв между таблицей 1.1 и 1.2 (скрытые лиды Директа без меток), кампании с 0 лидами при высоком расходе и дельту показателей при сравнении периодов.",
    },
    {
        "slug": "site",
        "tab_name": "Сайт и Точки входа",
        "title": "Сайт и Точки входа: Посадочные страницы и SiteTouch",
        "route": "/docs/section/site",
        "tab_id": "site",
        "summary": "Показывает, через какие каналы связи (формы сайта, почта sales@, звонки 8-800/+7-495, мессенджеры, CRM) посетители example-clinic.ru становятся лидами и какие URL конвертят лучше всего.",
        "sources": ["SiteTouch (клики tel:/mailto:, копирования, отправки форм на WP)", "Яндекс.Метрика Stat API (визиты и отказы по посадочным)", "Event (Битрикс24)"],
        "how_it_works": [
            "Скрипт на WordPress фиксирует микро-касания (email_copy, phone_click, callback_open, form_submit) с UTM, ClientID и YCLID в таблицу SiteTouch.",
            "При создании лида по почте или звонку в течение 48 часов система автоматически доклеивает потерянные UTM и ClientID обратно в Битрикс24.",
            "Блок посадочных страниц объединяет трафик Метрики по каждому URL с реальными лидами, качеством и выручкой из CRM.",
        ],
        "formulas": [
            "Конверсия страницы = Лиды CRM (по URL) / Визиты Метрики по странице * 100%",
            "Атрибуция SiteTouch = совпадение по окну времени (-25..+3 мин) и каналу (почта/телефон/форма)",
        ],
        "ai_control": "ИИ контролирует поступление свежих событий SiteTouch с сайта и сигнализирует о страницах с высоким трафиком, но нулевой конверсией или высоким показателем отказов.",
    },
    {
        "slug": "direct",
        "tab_name": "Кампании Директа",
        "title": "Кампании Яндекс.Директа, Глубокий аудит, Ставки и ROI Guard",
        "route": "/docs/section/direct",
        "tab_id": "direct",
        "summary": "Полная сводка по всем рекламным кампаниям (ПОИСК и РСЯ), автономный контроль слива ROI Guard, глубокий аудит каждой кампании, подбор минус-слов и управление ключевыми целями.",
        "sources": ["Яндекс.Директ API v5 (Campaigns, AdGroups, Ads, Keywords)", "DirectStat (ежедневные отчёты)", "Event (CRM-лиды, сделки и выручка)", "ROI Guard"],
        "how_it_works": [
            "Для каждой кампании считаются реальные CRM-лиды, качественные лиды 1/2 уровня, сделки, Pipeline в работе, закрытая выручка, ДРР и ROMI.",
            "Кнопка «▾» открывает глубокий аудит кампании: проверка фраз, объявлений, минус-слов, 3-месячный прогноз ИИ и безопасное применение правок в Директ.",
            "Кнопка «Цели в Директ» привязывает 5 ключевых целей Метрики (Заказ оплачен, Качественный лид, Заказ создан, Целевой звонок, Все заявки) в PriorityGoals.",
        ],
        "formulas": [
            "Итог кампании «Сливает» = Расход > порога при 0 качественных лидов и 0 сделок",
            "Приоритет цели в Директе = Микроединицы ценности (RUB * 1 000 000)",
        ],
        "ai_control": "ROI Guard круглосуточно отслеживает расход без лидов, а Архитектор проверяет соответствие кампаний реальным запросам из CRM и наличие PriorityGoals.",
    },
    {
        "slug": "studio",
        "tab_name": "Создать / Сканер (URL -> Директ)",
        "title": "ИИ-Студия запуска кампаний (URL -> CRO -> Конкуренты -> Директ)",
        "route": "/docs/section/studio",
        "tab_id": "studio",
        "summary": "Инструмент создания новых поисковых/РСЯ кампаний или сравнения текущей кампании прямо по URL посадочной страницы example-clinic.ru.",
        "sources": ["HTTP-парсер example-clinic.ru", "Яндекс.Поиск / анализ конкурентов", "local_ai (семантика и минус-слова)", "Яндекс.Директ API v5"],
        "how_it_works": [
            "Сканирует указанную страницу: проверяет заголовки H1/Title, коммерческие факторы (цена, доставка, КП, 44-ФЗ/РУ, телефон 8-800).",
            "Подбирает целевые коммерческие запросы, формирует минус-слова, черновики объявлений и сравнивает структуру с выбранной существующей кампанией.",
            "Позволяет выгрузить черновик новой кампании в Директ или применить недостающие ключи/минус-слова к существующей.",
        ],
        "formulas": [
            "CRO-готовность страницы = наличие формы КП, кликабельного 8-800, характеристик товара, РУ/сертификатов и скорости ответа",
        ],
        "ai_control": "ИИ проверяет готовность посадочной страницы до запуска трафика и не допускает смешивания B2B-запросов с розничным/бытовым мусором.",
    },
    {
        "slug": "sales",
        "tab_name": "Отдел продаж",
        "title": "Отдел продаж, Скорость реакции и Цикл сделок (Битрикс24)",
        "route": "/docs/section/sales",
        "tab_id": "sales",
        "summary": "Аналитика работы менеджеров Битрикс24: распределение лидов, качество обработки, скорость перевода в работу, зависшие сделки без движения и закрытая выручка.",
        "sources": ["Bitrix24 CRM (crm.lead.list, crm.deal.list, crm.user.get)", "Event (история смен стадий)"],
        "how_it_works": [
            "Группирует все лиды и сделки по ответственному менеджеру (`ASSIGNED_BY_ID`), рассчитывая конверсию из лида в сделку и средний чек.",
            "Вычисляет время реакции от создания лида до первого рабочего статуса и находит «зависшие» сделки в работе с наибольшим простоем.",
            "Помогает отличить просадки рекламы от просадок на стороне обработки заявок в отделе продаж.",
        ],
        "formulas": [
            "Конверсия менеджера = Сделки менеджера (> 0 ₽) / Всего лидов на менеджере * 100%",
            "Простой сделки = Текущая дата - Последняя смена статуса/активность в CRM (дн.)",
        ],
        "ai_control": "ИИ фиксирует сделки без ответственного или без привязанного родительского лида, а также падение доли целевых лидов, взятых в работу.",
    },
    {
        "slug": "queries",
        "tab_name": "Запросы и Брак",
        "title": "Сквозная аналитика поисковых запросов, брака и минус-слов",
        "route": "/docs/section/queries",
        "tab_id": "queries",
        "summary": "Разбирает реальные поисковые запросы (utm_term), по которым приходили лиды, разделяет коммерческий спрос и нецелевой/бракованный трафик для минусации.",
        "sources": ["Event.utm_term", "Яндекс.Метрика Stat API (ym:s:searchPhrase через /update_queries)", "local_ai (классификация запросов)"],
        "how_it_works": [
            "Агрегирует лиды по каждому поисковому запросу: всего лидов, 1 ур. Целевой, Некачественный (брак), сделки, Pipeline и выручка.",
            "Подсвечивает красным запросы с 100% браком или нулевой ценностью для быстрого добавления в минус-слова кампаний Директа.",
            "Кнопка «Обновить запросы» подменяет пустые utm_term и заглушки «---autotargeting» реальными фразами визита из Метрики.",
        ],
        "formulas": [
            "Доля брака по запросу = Некачественные лиды / Всего лидов по запросу * 100%",
        ],
        "ai_control": "ИИ считает процент записей с ClientID, где остаётся «---autotargeting» или пустой запрос, и подсказывает запуск дозагрузки из Метрики.",
    },
    {
        "slug": "leads",
        "tab_name": "Лиды и Сделки",
        "title": "Лента карточек Лидов и Сделок, ML-скоринг и Передача в Метрику",
        "route": "/docs/section/leads",
        "tab_id": "leads",
        "summary": "Детальная CRM-лента с полной историей переходов стадий, оценкой вероятности сделки ИИ (ai_score), UTM-разметкой, атрибуцией и статусами передачи в Метрику (UPLOADED / CDP).",
        "sources": ["Bitrix24 Webhooks & CRM API", "Event (MySQL)", "local_ai (ai_score 0–100%)", "Metrika Offline + CDP API (#103802181)"],
        "how_it_works": [
            "Каждая карточка объединяет лид, все смены его стадий, переписку/звонки и привязанную сделку в один раскрывающийся блок.",
            "Двойная отправка в Метрику: при наличии ClientID или YCLID срабатывают точечные цели воронки, а через CDP отправляются ВСЕ клиенты по телефону/email (включая звонки 8-800 и почту).",
            "Правило «Качественный лид» (`crm_lead_good`): срабатывает автоматически при комбинации 1 или 2 уровня И перевода в «В работе» / «Качественный».",
        ],
        "formulas": [
            "AI-оценка (ai_score) = ансамблевый прогноз вероятности целевого/сделочного исхода по каналу, тексту, домену, звонку и UTM",
        ],
        "ai_control": "Самопроверка ИИ каждые 30 минут (и по кнопке) проверяет несинхронизированные лиды, доотправляет цели Метрики и следит, чтобы не оставалось записей «Не отправлен» при наличии телефона/email.",
    },
    {
        "slug": "site_audit",
        "tab_name": "Анализ сайта",
        "title": "Краулер example-clinic.ru, Вебмастер, Метрика и Единый мозг ИИ",
        "route": "/docs/section/site_audit",
        "tab_id": "site_audit",
        "summary": "Технический, SEO и коммерческий (CRO) аудит всего сайта по расписанию: коды ответа, скорость, H1/Meta, счётчик Метрики, формы КП/8-800, Вебмастер и Единый Мозг ИИ.",
        "sources": ["Site Auditor (краулер example-clinic.ru)", "Яндекс.Вебмастер API (ИКС, индексация, ошибки)", "Яндекс.Метрика #103802181", "system_scanner + ai_brain"],
        "how_it_works": [
            "Регулярно обходит страницы сайта и выставляет оценку (Score 0–100) с готовыми инструкциями исправления для каждой ошибки.",
            "Сопоставляет URL из кампаний Директа с краулером: находит битые ссылки, страницы без форм захвата или без счётчика Метрики #103802181.",
            "Вкладка «Единый Мозг ИИ» объединяет диагностику всех 7 технических контуров, самообучение ML и перекрёстные нестыковки системы.",
        ],
        "formulas": [
            "Оценка страницы = базовые 100 баллов минус штрафы за критические (404/нет формы/нет Метрики) и предупреждения (Title/H1/скорость)",
        ],
        "ai_control": "ИИ проверяет, не льётся ли бюджет Директа на критические страницы сайта с низким Score или отсутствующим счётчиком Метрики.",
    },
    {
        "slug": "calls",
        "tab_name": "Звонки 8-800",
        "title": "Телефония +7 (900) 000-00-00: Mango ВАТС, География, Пропущенные и Whisper",
        "route": "/docs/section/calls",
        "tab_id": "calls",
        "summary": "Полный контроль входящих звонков без подмены бренд-номера 8-800: статистика ВАТС Mango, география по кодам операторов/регионов, повторные обращения, пропущенные без перезвона и ИИ-расшифровка.",
        "sources": ["Mango Office VPBX API (история и записи разговоров)", "mango_phone_index (полные 10-значные номера 90д)", "Whisper (транскрипция речи)", "SiteTouch + Bitrix24 Event", "Metrika upload_calls + CDP"],
        "how_it_works": [
            "На сайте всегда отображается единый номер +7 (900) 000-00-00 (статический режим без подмены пулом +7-495).",
            "Система связывает звонки с сайтом по 3 уровням (ClientID/YCLID -> временное окно SiteTouch -> телефонный индекс в Bitrix24).",
            "Вычисляет клиентов с непринятыми звонками, которым менеджеры так и не перезвонили, определяет регион/оператора по ABC/DEF кодам и расшифровывает разговоры через Whisper.",
        ],
        "formulas": [
            "Целевой звонок = входящий принятый разговор длительностью >= 30 секунд",
            "Без перезвона = пропущенный вызов, после которого в течение окна не было успешного контакта/исходящего звонка",
        ],
        "ai_control": "ИИ автоматически сверяет пропущенные 8-800 с исходящими звонками, поднимает задачу при наличии неперезвоненных клиентов и выгружает контакты/звонки в Метрику CDP и upload_calls.",
    },
    {
        "slug": "metrika_cdp",
        "tab_name": "Метрика CDP и Директ",
        "title": "Передача всех контактов в Метрику CDP и обучение Яндекс.Директа",
        "route": "/docs/section/metrika_cdp",
        "tab_id": "leads",
        "summary": "Мост полной синхронизации клиентских касаний (телефоны 8-800, email sales@, лиды, сделки, спам и оплаты) с Метрикой CDP и ключевыми целями Директа.",
        "sources": ["Yandex.Metrika CDP API (/cdp/api/v1/counter/103802181/data/contacts & orders)", "Offline Conversions & upload_calls", "Yandex.Direct API PriorityGoals"],
        "how_it_works": [
            "Преобразует все этапы Битрикс24 в точные статусы CDP счётчика #103802181 (IN_PROGRESS, PAID с суммой выручки, SPAM, CANCELLED).",
            "Объединяет контакты по CRM CONTACT_ID / телефону / email, включая номера из mango_phone_index (даже по пропущенным звонкам без лида).",
            "Включает PriorityGoals в активных кампаниях Директа, чтобы алгоритм видел ценность оплат, качественных лидов и целевых звонков.",
        ],
        "formulas": [
            "Статус CDP = точное сопоставление статуса Б24 с настроенными в Метрике (won -> PAID, junk -> SPAM, lose -> CANCELLED, рабочие -> IN_PROGRESS)",
        ],
        "ai_control": "ИИ отслеживает долю событий с непустым телефоном/почтой, не отправленных в CDP, и проверяет наличие PriorityGoals на всех активных кампаниях Директа.",
    },
    {
        "slug": "ai_brain",
        "tab_name": "Центр контроля SPV-AI",
        "title": "Центр оперативного контроля — Всё под контролем SPV-AI, ROI Guard и 8 контуров",
        "route": "/docs/section/ai_brain",
        "tab_id": "overview",
        "summary": "Верхний командный блок дашборда показывает состояние системы строго за выбранный период: разделяет активные кампании под защитой ROI Guard и архивные РК, контролирует потери UTM (Метрика ↔ CRM), брак Директа vs CRM и самообучение ансамбля SPV-AI.",
        "sources": ["SPV-AI Blend (турнир моделей на лидах CRM)", "ROI Guard (защита B2B-кампаний)", "system_scanner (8 контуров)", "self_check (6 авто-правок)", "section_docs.verify_all_blocks_consistency (14/14)"],
        "how_it_works": [
            "Активные РК (состояние ON, 6 мастер-кампаний) и остановленные/архивные кампании прошлых периодов разделены: архивный расход не маскируется под текущий слив.",
            "Кампании длинного B2B-цикла под защитой ROI Guard помечаются как «Прогрев B2B (SPV-AI)», а красным «Сливом активных РК» считаются только реальные незащищённые потери >= 5 000 ₽ с 0 лидов.",
            "Брак лидов выводится отдельно по Яндекс.Директу и по всей CRM целиком, чтобы органический и телефонный спам «Без меток» не искажал оценку рекламы.",
            "Каждые 5–30 минут SPV-AI сверяет прогнозы с закрытыми лидами, лечит вебхуки/Метрику и проверяет 14 перекрёстных связок между всеми блоками дашборда.",
        ],
        "formulas": [
            "Индекс SPV-AI (15–98) = База 78 + поправка ROMI / B2B-воронки − активный слив без защиты − брак Директа − потеря UTM + бонус SPV-AI/ROI Guard",
            "Перекрёстная сверка блоков = совпадение KPI, таблицы каналов, Директа, точек входа, менеджеров, графиков и потерь (14/14)",
        ],
        "ai_control": "Всё под контролем SPV-AI: ансамбль моделей непрерывно обучается на фактических сделках CRM, ROI Guard бережёт B2B-кампании на прогреве, а нестыковки сразу попадают в журнал и на страницу документации.",
    },
    {
        "slug": "report",
        "tab_name": "Отчёт (Веб / PDF / Word)",
        "title": "Исполнительный отчёт руководителя: графики, диаграммы, Word и PDF",
        "route": "/docs/section/report",
        "tab_id": "overview",
        "summary": "Отдельная интерактивная презентационная страница /report с графиками Chart.js, анимацией появления блоков с разных сторон при скролле, выгрузкой в Word (.docx) и векторный PDF (.pdf) за любой период.",
        "sources": ["Агрегация периода (main.py)", "Chart.js / ReportLab Vector Charts", "ai_ops_journal", "verify_all_blocks_consistency (14/14)"],
        "how_it_works": [
            "Кнопка «Отчёт» открывает страницу /report с учётом выбранного периода дашборда (7/30/90/365/Всё время или произвольные даты).",
            "Блоки плавно появляются слева, справа и снизу при прокрутке (IntersectionObserver) и содержат 4 графика: динамика по дням, структура каналов, ТОП кампаний Директа, менеджеры Б24.",
            "Внутри страницы /report доступны кнопки скачивания коммерческих отчётов в Word (.docx), PDF (.pdf с векторными диаграммами) и печать A4.",
            "Перед выводом любого отчёта ИИ выполняет перекрёстную сверку 14 пар связок между всеми блоками, чтобы цифры в KPI, таблицах, графиках и файлах совпадали на 100%."
        ],
        "formulas": [
            "Общий балл периода = round(Бизнес-балл * 0.55 + Согласованность модулей * 0.25 + Здоровье системы * 0.20)",
            "Вердикт: >= 82 «КАЧЕСТВЕННО», 65–81 «ХОРОШО С ЗОНАМИ РОСТА», < 65 «ТРЕБУЕТ ВМЕШАТЕЛЬСТВА»",
            "Сверка 14/14: контроль равенства сумм (KPI = Каналы = Директ-таблица = Точки входа = Отдел продаж = График)"
        ],
        "ai_control": "ИИ автоматически контролирует отсутствие расхождений (14/14 связок), собирает выполненные автоисправления из ai_ops_journal и формирует план действий на следующий период."
    },
]

SECTIONS_BY_SLUG = {s["slug"]: s for s in SECTIONS_REGISTRY}


def run_cross_section_discrepancy_audit(db, include_live_direct: bool = False) -> dict:
    """
    Перекрёстный аудит нестыковок между ВСЕМИ разделами системы:
    ИИ видит, сравнивает показатели разных модулей и подсвечивает расхождения.
    """
    discrepancies = []
    checks_summary = []
    now_utc = datetime.utcnow()
    now_msk = now_utc + timedelta(hours=3)
    cutoff_30 = now_msk - timedelta(days=30)
    cutoff_14 = now_msk - timedelta(days=14)

    def _parse_ru_dt(s: str):
        s = str(s or "").strip()
        for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(s[:19], fmt)
            except Exception:
                pass
        return None

    # 1. CRM <-> Лиды и Сделки: Сделки с суммой > 0 без LEAD_ID (разделяем веб/рекламные и повторные/офлайн сделки)
    deals_all = db.query(Event).filter(Event.entity_type == "Сделка", Event.amount > 0).all()
    uniq_deals_all = {}
    for d in deals_all:
        did = str(d.entity_id or "")
        if did:
            uniq_deals_all[did] = d
    orphan_web_deals = set()
    offline_no_lead = set()
    _STRICT_WEB_SRC = {"WEB", "WEBFORM", "CALLBACK", "OPENLINE"}
    for did, d in uniq_deals_all.items():
        if not str(d.lead_id or "").strip() or str(d.lead_id).strip() == "0":
            src_u = (d.source_id or "").strip().upper()
            has_attr = (bool(d.client_id and d.client_id != "Нет") or bool(d.yclid) or bool(d.utm_campaign) or src_u in _STRICT_WEB_SRC)
            if has_attr:
                orphan_web_deals.add(did)
            else:
                offline_no_lead.add(did)
    if orphan_web_deals:
        sev = "crit" if len(orphan_web_deals) >= 15 else "warn"
        discrepancies.append({
            "id": "orphan_deals",
            "section": "sales",
            "section_name": "Отдел продаж / Лиды и Сделки",
            "severity": sev,
            "title": f"Веб/звонковые сделки без лида ({len(orphan_web_deals)} из {len(uniq_deals_all)})",
            "detail": f"У {len(orphan_web_deals)} сделок с веб/звонковым источником отсутствует связь с лидом (LEAD_ID); ещё {len(offline_no_lead)} — повторные/офлайн сделки менеджеров без первичного веб-лида.",
            "fix": "Запустите полную синхронизацию «Обновить Директ и CRM» для авто-склейки сделок с лидами по телефону/email.",
            "docs_slug": "sales",
        })
    checks_summary.append({"section": "sales", "ok": len(orphan_web_deals) == 0, "metric": f"{len(orphan_web_deals)} веб-сирот"})

    # 2. Лиды и Сделки <-> Метрика (цели + CDP): свежие события за 14д со статусом "Не отправлен"
    from app.database import load_compressed_snapshot
    q_checked_cache = load_compressed_snapshot(db, "metrika_query_checked_cids", "global", "latest") or {}
    if not isinstance(q_checked_cache, dict):
        q_checked_cache = {}
    recent_evs = db.query(Event).order_by(Event.id.desc()).limit(2500).all()
    unsent_14 = 0
    cid_auto_term = 0
    seen_unsent_eids = set()
    seen_term_lids = set()
    now_ts_q = datetime.utcnow().timestamp()
    for e in recent_evs:
        dt = _parse_ru_dt(e.time)
        ms_low = (e.metrika_status or "").lower()
        has_track_id = bool((e.client_id and e.client_id != "Нет") or e.yclid)
        if dt and dt >= cutoff_14:
            is_real_fail = (e.metrika_class == "bad") or ("ошибка" in ms_low) or ("не отправлен" in ms_low and has_track_id)
            if is_real_fail and (e.entity_type, e.entity_id) not in seen_unsent_eids:
                seen_unsent_eids.add((e.entity_type, e.entity_id))
                unsent_14 += 1
        if dt and dt >= cutoff_30 and e.entity_type == "Лид":
            cid_ok = bool(e.client_id and e.client_id != "Нет")
            term_v = (e.utm_term or "").strip()
            camp_low = (e.utm_campaign or "").strip().lower()
            med_low = (e.utm_medium or "").strip().lower()
            is_paid_ad = bool(camp_low.isdigit() or med_low in ("cpc", "ppc") or (camp_low and camp_low not in ("seo_organic", "organic", "direct", "test_live", "none", "-")))
            last_chk = float(q_checked_cache.get(str(e.client_id or ""), 0) or 0)
            already_checked = bool(last_chk and (now_ts_q - last_chk) < 604800)
            if cid_ok and is_paid_ad and not already_checked and (not term_v or term_v == "---autotargeting" or "xnj nen ytn" in term_v):
                if e.entity_id not in seen_term_lids:
                    seen_term_lids.add(e.entity_id)
                    cid_auto_term += 1

    if unsent_14 > 0:
        discrepancies.append({
            "id": "metrika_unsent_14d",
            "section": "metrika_cdp",
            "section_name": "Лиды и Сделки / Метрика CDP",
            "severity": "crit" if unsent_14 >= 10 else "warn",
            "title": f"Не передано в Метрику/CDP за 14д: {unsent_14} карточек",
            "detail": f"Обнаружено {unsent_14} свежих лидов/сделок со статусом «Не отправлен» или ошибкой Метрики.",
            "fix": "Нажмите «Все в Метрику (CDP)» на вкладке Лиды и Сделки или дождитесь 30-минутного цикла автосинхронизации.",
            "docs_slug": "metrika_cdp",
        })
    checks_summary.append({"section": "metrika_cdp", "ok": unsent_14 == 0, "metric": f"{unsent_14} не отпр."})

    # 3. Запросы и Брак <-> Обновить запросы
    if cid_auto_term >= 5:
        discrepancies.append({
            "id": "queries_unresolved",
            "section": "queries",
            "section_name": "Запросы и Брак",
            "severity": "warn",
            "title": f"Не раскрыты поисковые фразы за 30д: {cid_auto_term} лидов",
            "detail": f"У {cid_auto_term} лидов с известным ClientID в поле utm_term осталась заглушка «---autotargeting» или пустота.",
            "fix": "Нажмите кнопку «Обновить запросы» в верхней шапке (см. документацию /docs/queries) для подтягивания фраз из Метрики.",
            "docs_slug": "queries",
        })
    checks_summary.append({"section": "queries", "ok": cid_auto_term < 5, "metric": f"{cid_auto_term} не раскр."})

    # 4. Директ <-> ROI Guard (сливающие кампании)
    rg = get_roi_guard_state(db) or {}
    crit_rg = int(rg.get("critical_count") or 0)
    wasted_cost = int(rg.get("wasted_cost_30d") or 0)
    if crit_rg > 0 or wasted_cost >= 15000:
        discrepancies.append({
            "id": "direct_waste_roi_guard",
            "section": "direct",
            "section_name": "Кампании Директа (ROI Guard)",
            "severity": "crit" if wasted_cost >= 40000 or crit_rg >= 2 else "warn",
            "title": f"Расход Директа без лидов за 30д: {wasted_cost:,} ₽ (сигналов: {crit_rg})".replace(",", " "),
            "detail": "ROI Guard выявил кампании/группы с расходом бюджета без целевой отдачи в CRM.",
            "fix": "Откройте проблемные кампании в разделе «Кампании Директа» или примените минус-слова из «Запросы и Брак».",
            "docs_slug": "direct",
        })
    checks_summary.append({"section": "direct", "ok": crit_rg == 0 and wasted_cost < 15000, "metric": f"слив {wasted_cost} ₽"})

    # 5. Звонки 8-800 (Mango) <-> CRM / Перезвоны
    brain_snap = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True) or {}
    c8_b = brain_snap.get("calls_800") or {}
    unreturned_cnt = int(c8_b.get("unreturned_count") or 0)
    if unreturned_cnt > 0:
        discrepancies.append({
            "id": "calls_800_unreturned",
            "section": "calls",
            "section_name": "Звонки 8-800 (Mango ВАТС)",
            "severity": "crit" if unreturned_cnt >= 5 else "warn",
            "title": f"Пропущенные 8-800 без перезвона: {unreturned_cnt} клиентов",
            "detail": f"ВАТС Mango зафиксировала {unreturned_cnt} входящих пропущенных обращений, по которым менеджеры не совершили обратный звонок.",
            "fix": "Откройте вкладку «Звонки 8-800» -> таблицу «Пропущенные 8-800 без перезвона» и передайте номера в отдел продаж.",
            "docs_slug": "calls",
        })
    checks_summary.append({"section": "calls", "ok": unreturned_cnt == 0, "metric": f"{unreturned_cnt} без перезвона"})

    # 6. Анализ сайта <-> Посадочные Директа
    sa_snap = load_compressed_snapshot(db, "site_audit_latest", "global", "latest", as_json=True) or {}
    sa_crit = int(sa_snap.get("critical_pages") or 0)
    sa_no_metrika = int(sa_snap.get("no_metrika_pages") or 0)
    if sa_crit > 0 or sa_no_metrika > 0:
        discrepancies.append({
            "id": "site_audit_critical",
            "section": "site_audit",
            "section_name": "Анализ сайта и Сайт/Точки входа",
            "severity": "crit" if sa_no_metrika > 0 else "warn",
            "title": f"Критические проблемы страниц сайта: {sa_crit} стр. (без Метрики: {sa_no_metrika})",
            "detail": "Краулер нашёл посадочные с ошибками CRO/SEO или отсутствующим кодом счётчика Метрики #103802181.",
            "fix": "Перейдите на вкладку «Анализ сайта» и проверьте пошаговые инструкции исправления для посадочных Директа.",
            "docs_slug": "site_audit",
        })
    checks_summary.append({"section": "site_audit", "ok": sa_crit == 0 and sa_no_metrika == 0, "metric": f"{sa_crit} крит."})

    # 7. Директ PriorityGoals (опционально live check)
    if include_live_direct:
        try:
            pg = inspect_direct_priority_goals()
            if pg.get("ok") and int(pg.get("without_priority_goals") or 0) > 0:
                discrepancies.append({
                    "id": "direct_missing_priority_goals",
                    "section": "direct",
                    "section_name": "Кампании Директа / Метрика CDP",
                    "severity": "crit",
                    "title": f"У {pg['without_priority_goals']} активных кампаний Директа не заданы ключевые цели",
                    "detail": "Без PriorityGoals алгоритмы Директа не учитывают ценность сделок и звонков из Метрики.",
                    "fix": "Нажмите «Цели в Директ» на вкладке «Лиды и Сделки».",
                    "docs_slug": "metrika_cdp",
                })
        except Exception:
            pass

    # 8. Очередь вебхуков и свежесть DirectStat
    failed_q = db.query(func.count(WebhookQueue.id)).filter(WebhookQueue.status == "failed").scalar() or 0
    max_ds_date = db.query(func.max(DirectStat.date)).scalar() or ""
    stale_ds = False
    if max_ds_date:
        try:
            d_max = datetime.strptime(str(max_ds_date)[:10], "%Y-%m-%d")
            if (now_msk - d_max).days > 2:
                stale_ds = True
        except Exception:
            pass
    if failed_q > 0 or stale_ds:
        discrepancies.append({
            "id": "pipeline_freshness",
            "section": "overview",
            "section_name": "Обзор и Каналы / Система",
            "severity": "warn",
            "title": f"Техническая задержка контура (failed_webhooks={failed_q}, посл. дата Директа={max_ds_date or '—'})",
            "detail": "Обнаружены упавшие задачи вебхуков или устаревшая выгрузка дневного расхода Директа (> 2 дней).",
            "fix": "Нажмите «Обновить Директ и CRM» и проверьте статус в «Система активна» (/docs/system-health).",
            "docs_slug": "ai_brain",
        })
    checks_summary.append({"section": "overview", "ok": not (failed_q > 0 or stale_ds), "metric": max_ds_date or "—"})

    crit_cnt = sum(1 for x in discrepancies if x["severity"] == "crit")
    warn_cnt = sum(1 for x in discrepancies if x["severity"] == "warn")
    score = max(35, 100 - crit_cnt * 12 - warn_cnt * 5)

    return {
        "checked_at": now_msk.strftime("%d.%m.%Y %H:%M"),
        "sections_count": len(SECTIONS_REGISTRY),
        "discrepancies_count": len(discrepancies),
        "critical_count": crit_cnt,
        "warning_count": warn_cnt,
        "consistency_score": score,
        "discrepancies": discrepancies,
        "checks_summary": checks_summary,
    }


def get_section_live_snapshot(db, slug: str = "") -> dict:
    """Живые метрики по конкретному разделу и сквозная матрица нестыковок для страниц /docs."""
    sc = get_latest_self_check(db) or {}
    sh = get_latest_system_health(db) or {}
    brain = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True) or {}
    disc = brain.get("discrepancies")
    if not isinstance(disc, dict) or not disc.get("checked_at"):
        disc = run_cross_section_discrepancy_audit(db, include_live_direct=False)

    sec_discs = [
        d for d in (disc.get("discrepancies") or [])
        if not slug or d.get("section") == slug or d.get("docs_slug") == slug
    ]

    total_events = db.query(func.count(Event.id)).scalar() or 0
    total_camps = db.query(func.count(DirectCampaign.id)).scalar() or 0
    active_camps = db.query(func.count(DirectCampaign.id)).filter(DirectCampaign.state == "ON").scalar() or 0
    total_calls = db.query(func.count(MangoCall.id)).scalar() or 0
    total_touches = db.query(func.count(SiteTouch.id)).scalar() or 0

    return {
        "generated_at": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
        "total_events": int(total_events),
        "total_campaigns": int(total_camps),
        "active_campaigns": int(active_camps),
        "total_calls": int(total_calls),
        "total_touches": int(total_touches),
        "self_check_score": sc.get("overall_score", 0),
        "system_health_score": sh.get("health_score", 100),
        "consistency_score": disc.get("consistency_score", 100),
        "discrepancies_total": disc.get("discrepancies_count", 0),
        "critical_count": disc.get("critical_count", 0),
        "warning_count": disc.get("warning_count", 0),
        "all_discrepancies": disc.get("discrepancies") or [],
        "section_discrepancies": sec_discs,
        "ml": brain.get("ml") or {},
        "roi_guard": brain.get("roi_guard") or {},
        "calls_800": brain.get("calls_800") or {},
    }


def verify_all_blocks_consistency(ctx: dict = None) -> dict:
    """Строгая математическая перекрёстная сверка цифр между всеми блоками дашборда и отчётов."""
    if not isinstance(ctx, dict) or not ctx:
        return {"ok": True, "checks_total": 0, "checks_passed": 0, "mismatches_count": 0, "score": 100, "checks": []}

    kpi = ctx.get("kpi") or {}
    ds = ctx.get("direct_summary") or {}
    seo = ctx.get("seo_summary") or {}
    no_ad = ctx.get("no_ad") or {}
    ep_tot = ctx.get("entry_points_total") or {}
    ep_rows = ctx.get("entry_points_rows") or []
    camps = ctx.get("campaign_analytics") or {}
    sales = ctx.get("sales_analytics") or {}
    mgrs = sales.get("managers") or []
    gi = ctx.get("global_insights") or {}
    ci = gi.get("channel_insights") or {}
    attr = ci.get("attribution") or {}
    ex = gi.get("ai_exec") or {}
    daily = gi.get("daily_series") or []
    entities = ctx.get("entities") or []
    lead_stats = ctx.get("lead_stats") or {}
    deal_stats = ctx.get("deal_stats") or {}
    ct = ctx.get("calltracking_summary") or {}

    checks = []
    def _chk(code: str, block_a: str, block_b: str, metric: str, val_a, val_b, note: str = "", docs_slug: str = "overview"):
        ok = (val_a == val_b)
        checks.append({
            "code": code,
            "block_a": block_a,
            "block_b": block_b,
            "metric": metric,
            "val_a": val_a,
            "val_b": val_b,
            "diff": (val_a - val_b) if isinstance(val_a, (int, float)) and isinstance(val_b, (int, float)) else 0,
            "ok": ok,
            "note": note,
            "docs_slug": docs_slug,
        })

    # 1-4. Карточки KPI <-> Таблица 1.1 «Каналы привлечения»
    _chk("kpi_vs_ch_leads", "KPI-панель (верх)", "Таблица 1.1 (Каналы)", "Всего лидов",
         int(kpi.get("leads") or 0),
         int(ds.get("leads") or 0) + int(seo.get("leads") or 0) + int(no_ad.get("leads") or 0),
         "Сумма Директ + SEO + Без меток", "overview")
    _chk("kpi_vs_ch_deals", "KPI-панель (верх)", "Таблица 1.1 (Каналы)", "Сделки (> 0 ₽)",
         int(kpi.get("deals") or 0),
         int(ds.get("deals") or 0) + int(seo.get("deals") or 0) + int(no_ad.get("deals") or 0),
         "Уникальные сделки с суммой > 0", "overview")
    _chk("kpi_vs_ch_rev", "KPI-панель (верх)", "Таблица 1.1 (Каналы)", "Выручка успешных (₽)",
         int(kpi.get("revenue") or 0),
         int(ds.get("revenue") or 0) + int(seo.get("revenue") or 0) + int(no_ad.get("revenue") or 0),
         "Сумма закрытых сделок по 3 каналам", "overview")
    _chk("kpi_profit", "KPI-панель (Итог)", "Формула (Выручка - Расход)", "Чистый итог (₽)",
         int(kpi.get("profit") or 0),
         int(kpi.get("revenue") or 0) - int(kpi.get("cost") or 0),
         "Выручка минус расход Директа", "overview")

    # 5-7. Таблица 1.1 (Директ) <-> Таблица «Кампании Директа»
    c_vals = list(camps.values()) if isinstance(camps, dict) else []
    _chk("dir_vs_camps_cost", "Таблица 1.1 (Директ)", "Таблица «Кампании Директа»", "Расход Директ (₽)",
         int(ds.get("cost") or 0), sum(int(c.get("cost") or 0) for c in c_vals),
         "Все активные и расходные кампании", "direct")
    _chk("dir_vs_camps_leads", "Таблица 1.1 (Директ)", "Таблица «Кампании Директа»", "Лиды Директа",
         int(ds.get("leads") or 0), sum(int(c.get("leads") or 0) for c in c_vals),
         "Лиды с UTM/YCLID Директа", "direct")
    _chk("dir_vs_camps_rev", "Таблица 1.1 (Директ)", "Таблица «Кампании Директа»", "Выручка Директа (₽)",
         int(ds.get("revenue") or 0), sum(int(c.get("revenue") or 0) for c in c_vals),
         "Успешные сделки Директа", "direct")

    # 8-9. KPI <-> Блок 2 «Точки входа»
    ep_sum_leads = sum(int(r.get("leads_total") or 0) for r in ep_rows) if ep_rows else int(ep_tot.get("leads_total") or 0)
    ep_sum_rev = sum(int(r.get("revenue") or 0) for r in ep_rows) if ep_rows else int(ep_tot.get("revenue") or 0)
    _chk("kpi_vs_ep_leads", "KPI-панель (верх)", "Блок 2 «Точки входа»", "Лиды по точкам входа",
         int(kpi.get("leads") or 0), ep_sum_leads,
         "Почта + Звонки + Формы + CRM", "site")
    _chk("kpi_vs_ep_rev", "KPI-панель (верх)", "Блок 2 «Точки входа»", "Выручка по точкам входа (₽)",
         int(kpi.get("revenue") or 0), ep_sum_rev,
         "Сумма выручки всех точек входа", "site")

    # 10-11. KPI <-> Вкладка «Отдел продаж (Менеджеры)»
    if mgrs:
        _chk("kpi_vs_sales_leads", "KPI-панель (верх)", "Вкладка «Отдел продаж»", "Лиды по менеджерам",
             int(kpi.get("leads") or 0), sum(int(m.get("leads") or 0) for m in mgrs),
             "Все менеджеры + Не назначен", "sales")
        _chk("kpi_vs_sales_rev", "KPI-панель (верх)", "Вкладка «Отдел продаж»", "Выручка по менеджерам (₽)",
             int(kpi.get("revenue") or 0), sum(int(m.get("revenue") or 0) for m in mgrs),
             "Успешные сделки менеджеров", "sales")

    # 12. KPI <-> График динамики (daily_series)
    if daily:
        _chk("kpi_vs_daily_rev", "KPI-панель (верх)", "График «Динамика по дням»", "Выручка на графике (₽)",
             int(kpi.get("revenue") or 0), sum(int(d.get("revenue") or 0) for d in daily),
             "Сумма по всем датам периода", "overview")

    # 13. Лиды KPI <-> Строки таблицы «Лиды и Сделки» (сделки-сироты без lead_id)
    if entities:
        orphan_deals = sum(1 for e in entities if not e.get("lead_id"))
        _chk("leads_vs_entities", "KPI «Всего лидов» + Сироты", "Вкладка «Лиды и Сделки» (строки)", "Записи CRM периода",
             int(kpi.get("leads") or 0) + orphan_deals, len(entities),
             f"Лиды ({int(kpi.get('leads') or 0)}) + сделки без лида ({orphan_deals})", "leads")

    # 14. Плашка ИИ (Потери Директа) <-> Сумма 0-лидовых кампаний >= 5 000 ₽ за выбранный период
    if ex and c_vals:
        calc_waste = sum(int(c.get("cost") or 0) for c in c_vals if int(c.get("cost") or 0) >= 5000 and int(c.get("leads") or 0) == 0)
        _chk("ai_exec_vs_waste", "ИИ-полоса «Потери 0 лидов»", "Кампании Директа (>=5т, 0 лидов)", "Слив за период (₽)",
             int(ex.get("waste_cost") or 0), calc_waste,
             "Совпадение расчёта потерь по периоду", "direct")

    passed = sum(1 for c in checks if c["ok"])
    total = len(checks)
    score = round(passed / total * 100) if total else 100
    return {
        "ok": (passed == total),
        "checks_total": total,
        "checks_passed": passed,
        "mismatches_count": total - passed,
        "score": score,
        "checks": checks,
    }
