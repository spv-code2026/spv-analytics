import os
import re
import json
import gzip
import time
import argparse
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from app.database import SessionLocal, DirectCampaign, DirectStat, Event, CompressedSnapshot, save_compressed_snapshot, load_compressed_snapshot
from app.direct_api import get_direct_token
from app.direct_sanitizer import (
    sanitize_direct_keyword,
    sanitize_direct_negative,
    sanitize_direct_ad_fields,
    sanitize_sitelink_fields,
    build_quality_utm_url,
)
from app.ai_ops_bus import ai_ops_batch, log_ai_operation

TOTAL_WEEKLY_BUDGET_RUB = 32000
TARGET_BUSINESS_ID = 163682971618
TARGET_COUNTER_ID = int(os.getenv("METRIKA_COUNTER_ID") or "103802181")
TARGET_GOAL_QUAL = 666033741        # Качественный лид
TARGET_GOAL_COMBO = TARGET_GOAL_QUAL # Заменено ROI Guard: 715955567 (combo_leads) заблокирована
TOXIC_GOAL_IDS = {715955567}
BAD_CRM_RETARG_LIST_ID = 43506760   # CRM: Некачественный лид
NOTIF_EMAIL = "info@example.com"

MASTER_SPECS = [
    {
        "code": "c1",
        "name": "ПОИСК | Бренд и защита спроса",
        "channel": "SEARCH_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 70,
        "cpa_rub": 900,
        "mob_modifier": 90,
        "min_weekly": 3500,
        "max_weekly": 5600,
        "base_share": 0.11,
        "donors": ["100000099", "100000099"],
        "display_path": "ООО-DemoMed",
        "default_url": "https://example-clinic.ru/",
        "subgroups": [
            {"slug": "brand_rf", "name": "Бренд DemoMed (РФ)", "regions": [225], "url": "https://example-clinic.ru/", "match_cids": ["100000099"], "brand_only": True, "match_kw": ["DemoMed", "DemoMed", "demomed", "example-clinic"], "seed_kws": ["DemoMed", "ооо DemoMed", "DemoMed медоборудование", "DemoMed официальный сайт", "DemoMed каталог", "DemoMed купить", "DemoMed сервис", "demomed", "example-clinic", "example-clinic.ru"], "h1": "ООО DemoMed — официальный дистрибьютор", "h2": "РУ РФ, гарантия и сервис по РФ", "txt": "Поставка медоборудования для клиник с НДС и регистрацией. КП за 15 мин!"},
            {"slug": "brand_siberia", "name": "Бренд DemoMed-Сибирь", "regions": [225], "url": "https://example-clinic.ru/shop/", "match_cids": ["100000099"], "brand_only": True, "match_kw": ["DemoMed", "DemoMed", "demomed"], "seed_kws": ["DemoMed сибирь", "DemoMed красноярск", "DemoMed новосибирск", "DemoMed красноярск медоборудование", "DemoMed сибирь каталог"], "h1": "DemoMed-Сибирь — каталог медоборудования", "h2": "Склад в наличии, КП с НДС", "txt": "Оснащение клиник и больниц под ключ. Монтаж, обучение, гарантия и сервис."},
        ],
    },
    {
        "code": "c2",
        "name": "ПОИСК | Локомотивы и Средний чек",
        "channel": "SEARCH_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 95,
        "cpa_rub": 2200,
        "mob_modifier": 50,
        "min_weekly": 7000,
        "max_weekly": 10000,
        "base_share": 0.33,
        "donors": ["709883596", "713812150", "713827770", "709887356", "713860556", "709720334", "708658144", "712998639", "702901065", "706797782"],
        "display_path": "DemoMed-Каталог",
        "default_url": "https://example-clinic.ru/shop/",
        "subgroups": [
            {"slug": "sinopower_s", "name": "Инжектор SinoPower S", "regions": [225], "url": "https://example-clinic.ru/inzhektory/inzhektor-sinopower-s/", "match_cids": ["709883596"], "match_kw": ["sinopower", "синопауэр", "синопавер"], "h1": "Инжектор SinoPower S с РУ Минздрава РФ", "h2": "В наличии! КП с НДС за 15 мин", "txt": "Двухколбовый инжектор для КТ с установкой и обучением персонала. Гарантия."},
            {"slug": "injectors_pro", "name": "Инжекторы Salient D / MRXperion / КТ", "regions": [225], "url": "https://example-clinic.ru/shop/", "match_cids": ["713812150", "713827770"], "match_kw": ["salient", "mrxperion", "инжектор"], "h1": "Ангиографические и КТ-инжекторы B2B", "h2": "Salient D, MRXperion с РУ РФ", "txt": "Официальный поставщик DemoMed. Монтаж, ввод в эксплуатацию и сервис по РФ."},
            {"slug": "ophthalmology", "name": "Офтальмология (HRK-1 / ОКТ / HFC-1)", "regions": [225], "url": "https://example-clinic.ru/oftalmologiya/", "match_cids": ["709887356", "713860556", "709720334"], "match_kw": ["hrk", "hfc", "окт", "офтальм", "авторефрактометр", "фундус"], "h1": "Офтальмологическое оборудование с РУ РФ", "h2": "HRK-1, ОКТ, HFC-1 со склада", "txt": "Поставка для клиник и оптик. КП с НДС, лизинг, пусконаладка и гарантия."},
            {"slug": "colposcopes_b2b", "name": "Кольпоскопы B2B (коммерч. фильтр)", "regions": [225], "url": "https://example-clinic.ru/ginekologicheskoe-oborudovanie/kolposkopy/kolposkop-napolnyy-binokulyarnyy-knb-04-01led-zenit/", "match_cids": ["708658144"], "match_kw": ["кольпоскоп", "зенит"], "strict_commercial": True, "h1": "Кольпоскопы для клиник и медцентров", "h2": "КП с НДС и РУ РФ за 15 минут", "txt": "Профессиональные кольпоскопы B2B. Гарантия, сервис, доставка по РФ!"},
            {"slug": "mebel_lab", "name": "Кровати DemoBeds / Анализаторы GASTAT", "regions": [225], "url": "https://example-clinic.ru/shop/", "match_cids": ["712998639", "702901065", "706797782"], "match_kw": ["DemoBeds", "кроват", "gastat", "неомедикс", "анализатор газов"], "h1": "Медицинские кровати и анализаторы газов", "h2": "Для больниц и клиник с РУ РФ", "txt": "Поставка по 44-ФЗ и 223-ФЗ, коммерческие клиники. КП с НДС, сервис и монтаж."},
        ],
    },
    {
        "code": "c3",
        "name": "ПОИСК | Тяжёлое оборудование (Тендер B2B)",
        "channel": "SEARCH_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 95,
        "cpa_rub": 2400,
        "mob_modifier": 50,
        "min_weekly": 7000,
        "max_weekly": 10000,
        "base_share": 0.25,
        "donors": ["713894067", "702968556", "702835665", "704748793", "710422076", "702969738", "702896069", "714438044", "100000099", "702831545", "704135521", "702829974", "704134661", "704138185", "702859982"],
        "display_path": "Тендер-DemoMed",
        "default_url": "https://example-clinic.ru/radiology_and_radiography/rentgenovskie-apparaty/rentgenovskiy-apparat-drgem-diamond-expert/",
        "subgroups": [
            {"slug": "xray_drgem", "name": "Рентгены (DRGEM / АПР-ОКО / Цифровые)", "regions": [225], "url": "https://example-clinic.ru/radiology_and_radiography/rentgenovskie-apparaty/rentgenovskiy-apparat-drgem-diamond-expert/", "match_cids": ["713894067", "702968556"], "match_kw": ["рентген", "drgem", "апр-око", "апр око", "флюорограф"], "h1": "Цифровые рентген-аппараты DRGEM и РФ", "h2": "Тендер B2B, 44-ФЗ, КП с НДС", "txt": "Проектирование, поставка, монтаж, СЭЗ и обучение персонала. Гарантия!"},
            {"slug": "angiograph", "name": "Ангиографы и С-дуги Электрон", "regions": [225], "url": "https://example-clinic.ru/radiology_and_radiography/", "match_cids": ["702835665"], "match_kw": ["ангиограф", "с-дуга", "дуга"], "h1": "Ангиографы и С-дуги с РУ Минздрава", "h2": "Поставка клиникам и по 44-ФЗ", "txt": "Официальный дистрибьютор DemoMed. Монтаж, ввод в эксплуатацию и сервис."},
            {"slug": "clinic_complex", "name": "Комплексное оснащение клиник", "regions": [225], "url": "https://example-clinic.ru/kompleksnoe-osnashchenie/", "match_cids": ["704748793"], "match_kw": ["оснащени", "лицензировани", "приказ"], "h1": "Комплексное оснащение клиник под ключ", "h2": "По приказам Минздрава РФ", "txt": "Подбор оборудования для лицензирования кабинета/клиники. Смета и КП за 1 день."},
            {"slug": "uzi_expert", "name": "УЗИ экспертные (EDAN / Samsung / Fujifilm)", "regions": [225], "url": "https://example-clinic.ru/uzi/", "match_cids": ["710422076", "702969738", "702896069"], "match_kw": ["узи", "edan", "lisendo", "samsung"], "h1": "УЗИ аппараты экспертного класса B2B", "h2": "EDAN, Samsung, Fujifilm с РУ", "txt": "Апробация, лизинг, пусконаладка и обучение врачей. Официальная гарантия."},
            {"slug": "icu_endo", "name": "Реанимация Comen / Эндоскопия MGB", "regions": [225], "url": "https://example-clinic.ru/reanimatsionnoe-oborudovanie/", "match_cids": ["714438044", "100000099", "702831545", "704135521"], "match_kw": ["comen", "нда", "наркоз", "эндоскоп", "mgb", "fencer"], "h1": "Наркозные аппараты Comen и эндоскопия", "h2": "Поставка в стационары с РУ РФ", "txt": "Реанимация, ИВЛ, эндоскопические стойки. КП с НДС и сервис по всей РФ."},
            {"slug": "rehab_func", "name": "Реабилитация и функц. диагностика", "regions": [225], "url": "https://example-clinic.ru/reabilitatsiya/", "match_cids": ["702829974", "704134661", "704138185", "702859982"], "match_kw": ["oxyterra", "neuro", "спиро", "нейрософт", "стейнер", "als"], "h1": "Оборудование реабилитации и диагностики", "h2": "OXYTERRA, Neuro-MSX, Спиро-Спектр", "txt": "Официальная поставка в клиники и санатории. Гарантия, РУ и обучение."},
        ],
    },
    {
        "code": "c4",
        "name": "ПОИСК | Сервис, ТО и Запчасти",
        "channel": "SEARCH_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 70,
        "cpa_rub": 1300,
        "mob_modifier": 50,
        "min_weekly": 4500,
        "max_weekly": 6500,
        "base_share": 0.16,
        "donors": ["100000099", "704534454", "708266483", "100000099"],
        "display_path": "Сервис-DemoMed",
        "default_url": "https://example-clinic.ru/service/",
        "service_mode": True,
        "subgroups": [
            {"slug": "service_rf", "name": "Лицензионное ТО и ремонт медтехники (РФ)", "regions": [225], "url": "https://example-clinic.ru/service/", "match_cids": ["100000099"], "match_kw": ["ремонт мед", "обслуживан", "сервис мед"], "h1": "Лицензионный ремонт и ТО медтехники", "h2": "Договор с Росздравнадзор-лиц.", "txt": "Выезд инженеров по РФ, диагностика, договор ТО для лицензирования клиник."},
            {"slug": "service_msk", "name": "Сервисный центр Москва и МО", "regions": [1], "url": "https://example-clinic.ru/service/", "match_cids": ["708266483"], "match_kw": ["москва", "москве", "област", "сервисный центр"], "h1": "Сервисный центр медтехники в Москве", "h2": "Выезд инженера в день заявки", "txt": "Лицензия на ТО и ремонт. Склад запчастей, акт дефектации и договор."},
            {"slug": "to_xray_kt", "name": "ТО рентгенов, КТ и МРТ", "regions": [225], "url": "https://example-clinic.ru/service/", "match_cids": ["704534454"], "match_kw": ["то рентген", "ремонт рентген", "обслуживание рентген", "кт", "мрт"], "h1": "ТО и ремонт рентген-аппаратов и КТ", "h2": "Сертифицированные инженеры", "txt": "Пусконаладка, калибровка, дозиметрический контроль и договор на ТО."},
            {"slug": "tubes_kt", "name": "Рентгеновские трубки КТ", "regions": [225], "url": "https://example-clinic.ru/service/", "match_cids": ["100000099"], "match_kw": ["трубк", "siemens", "toshiba", "philips", "canon"], "h1": "Рентгеновские трубки КТ Siemens, Toshiba", "h2": "Оригинал со склада с заменой", "txt": "Поставка и замена трубок КТ с калибровкой и гарантией. Срочный выезд."},
        ],
    },
    {
        "code": "c5",
        "name": "РСЯ | Ретаргетинг + Похожие CRM (Дожим B2B)",
        "channel": "RSY_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 32,
        "cpa_rub": 1200,
        "mob_modifier": 65,
        "min_weekly": 2000,
        "max_weekly": 4000,
        "base_share": 0.08,
        "donors": ["100000099", "709883596", "713894067"],
        "display_path": "Рентген-КТ-МРТ-РФ",
        "default_url": "https://example-clinic.ru/kompleksnoe-osnaschenie-meduchrezhdeniy/kompleksnoe-osnaschenie-meditsinskih-kabinetov-i-uchrezhdeniy/",
        "is_retargeting": True,
        "subgroups": [
            {
                "slug": "retarg_xray_kt",
                "name": "Рентген-кабинеты, КТ, МРТ и Ангиография (Возврат B2B)",
                "regions": [225],
                "display_path": "Рентген-КТ-МРТ-РФ",
                "url": "https://example-clinic.ru/radiology_and_radiography/rentgenovskie-apparaty/rentgenovskiy-apparat-drgem-diamond-expert/",
                "use_retargeting_audience": True,
                "retarg_list_id": 43749851,
                "sitelinks": [
                    ("Стационарный рентген", "https://example-clinic.ru/radiology_and_radiography/rentgenovskie-apparaty/", "DRGEM и Электрон с РУ РФ", "xray"),
                    ("Мобильный АПР-ОКО", "https://example-clinic.ru/radiology_and_radiography/mobilnye-rentgeny/palatnyy-rentgenovskiy-apparat-apr-oko-elektron/", "Палатный рентген в наличии", "aproko"),
                    ("КТ томографы", "https://example-clinic.ru/computed_tomography/", "SinoVision, GE, Neusoft 32-128 ср.", "ct"),
                    ("Ангиографы", "https://example-clinic.ru/radiology_and_radiography/angiography/angiograf-elektron-akr/", "Поставка, монтаж, обучение", "angio"),
                ],
                "ads": [
                    ("Рентгены DRGEM и КТ с РУ РФ", "КП с НДС за 15 минут", "Смотрели тяжёлое оборудование? Поставка, монтаж, обучение и сервис DemoMed.", "qLDd4HHDsype7yUo9HP4CQ", None),
                    ("Рентгены и ангиографы по РФ", "В наличии и под 44-ФЗ", "Стационарные и палатные рентгены, КТ 32–128 ср. Гарантия до 24 мес по РФ.", "YH9VVbjfHnumoBDBRY-IxA", None),
                    ("Расчёт цены на рентген и КТ", "Официальный дилер РФ", "Лизинг, пусконаладка и документация под лицензирование клиники. Оставьте заявку!", "fp9kio-D45ftRE1XsXUPxw", None),
                ],
            },
            {
                "slug": "retarg_injectors",
                "name": "КТ-инжекторы SinoPower, Salient и MRXperion (Возврат)",
                "regions": [225],
                "display_path": "КТ-Инжекторы-РФ",
                "url": "https://example-clinic.ru/inzhektory/inzhektor-sinopower-s/",
                "use_retargeting_audience": True,
                "retarg_list_id": 43749852,
                "sitelinks": [
                    ("Все КТ-инжекторы", "https://example-clinic.ru/inzhektory/", "Сравнение помп для КТ и МРТ", "inj_all"),
                    ("Инжектор Salient D", "https://example-clinic.ru/inzhektory/inektor-salient-d/", "Bayer Medrad со склада РФ", "salient"),
                    ("Bayer MRXperion", "https://example-clinic.ru/inzhektory/inektor-mrxperion/", "Расчёт КП с НДС за 15 мин", "mrx"),
                    ("Спецпредложения", "https://example-clinic.ru/special_offers/", "Выгодные условия для клиник", "offers"),
                ],
                "ads": [
                    ("Инжекторы SinoPower и Salient", "Со склада с РУ РФ", "Выбирали помпу для КТ или МРТ? Колбы, монтаж, обучение и КП с НДС за 15 минут!", "7ivj0fWrqSYbqjjDRAOe5w", None),
                    ("КТ-помпы Salient и MRXperion", "Монтаж и сервис РФ", "Совместимые расходники в наличии. Гарантия до 24 мес. Оформите расчёт сегодня!", "CZRmZbmSY_M8JLY_7xUF3g", None),
                    ("Шприцевые помпы для КТ и МРТ", "КП с НДС и лизинг", "Официальная поставка DemoMed, ввод в эксплуатацию и техподдержка по всей РФ.", "KlYETTPdvG-ggIi6UsPDVg", None),
                ],
            },
            {
                "slug": "retarg_ophth_uzi_gyn",
                "name": "Офтальмология, УЗИ и Кольпоскопы (Возврат клиник)",
                "regions": [225],
                "display_path": "Офтальмо-УЗИ-РФ",
                "url": "https://example-clinic.ru/oftalmologiya/",
                "use_retargeting_audience": True,
                "retarg_list_id": 43749853,
                "sitelinks": [
                    ("Рефрактометр HRK-1", "https://example-clinic.ru/oftalmologiya/avtorefraktometry/hrk-1/", "Huvitz (Ю. Корея) с РУ РФ", "hrk1"),
                    ("ОКТ томографы", "https://example-clinic.ru/oftalmologiya/sokt-kogerentnye-tomografy/", "HOCT-1 и Mocean для клиник", "oct"),
                    ("УЗИ Acclarix LX85", "https://example-clinic.ru/uzi-apparaty/apparat-uzi-acclarix-lx85/", "Экспертный сканер EDAN в наличии", "lx85"),
                    ("Кольпоскопы", "https://example-clinic.ru/ginekologicheskoe-oborudovanie/kolposkopy/", "Зенит КНб-04-01LED и C6A", "kolp"),
                ],
                "ads": [
                    ("Офтальмология, УЗИ, кольпоскопы", "КП с НДС за 15 мин", "HRK-1, ОКТ-томографы, УЗИ Acclarix LX85 и кольпоскопы Зенит с РУ Минздрава РФ.", "1uNIyIgFSjSnz_EtFtBefA", None),
                    ("HRK-1, ОКТ, УЗИ и кольпоскопы", "Гарантия до 24 мес", "Подбор под стандарт оснащения кабинета. Доставка, обучение и сервис по РФ.", "k1Fh3TtsRlB8nUPJHYtLWw", None),
                    ("Оснащение кабинета под ключ", "Лизинг и сервис по РФ", "Сравните комплектации HRK-1, HFC-1, EDAN и кольпоскопов КНб. Запросите расчёт!", "GVY4sGhGP2Vp8qodFfrc0A", None),
                ],
            },
            {
                "slug": "retarg_service_tubes",
                "name": "Сервис медтехники, ТО и трубки КТ (Возврат РФ)",
                "regions": [225],
                "display_path": "Сервис-МедТехники",
                "url": "https://example-clinic.ru/service/",
                "use_retargeting_audience": True,
                "retarg_list_id": 43749854,
                "sitelinks": [
                    ("Рентген-трубки КТ", "https://example-clinic.ru/rentgenovskie-trubki/", "Поставка и замена на месте", "tubes"),
                    ("Canon CXB 500B", "https://example-clinic.ru/rentgenovskie-trubki/rentgenovskaya-trubka-toshiba-cxb-500b/", "Оригинал с гарантией в РФ", "cxb"),
                    ("Лицензии центра", "https://example-clinic.ru/litsenzii/", "Лицензия Росздравнадзора РФ", "lic"),
                    ("Контакты сервиса", "https://example-clinic.ru/contacts/", "Выезд инженеров по всей РФ", "contacts"),
                ],
                "ads": [
                    ("Сервис и ТО медтехники по РФ", "Выезд инженеров РФ", "ТО и ремонт рентгенов, КТ, МРТ, УЗИ и эндоскопов. Договор и оригинальные детали.", "CFoBGXUJ2fLapiwo4B29PA", None),
                    ("Рентгеновские трубки КТ и ремонт", "Лицензия Минздрава", "Трубки Canon CXB 500B в наличии, замена на месте и поверка. Расчёт за 15 минут!", "WGW2gqL-DwkXJyBZxYlMuA", None),
                    ("Договор ТО для лицензирования", "Сервис DemoMed", "Оперативный выезд и диагностика в Москве, МО и регионах РФ. Закажите расчёт ТО!", "-4Vk6B7_Z4FjipN2bmF8tg", None),
                ],
            },
            {
                "slug": "retarg_kompleks_b2b",
                "name": "Комплексное оснащение клиник и кабинетов (Посетители B2B)",
                "regions": [225],
                "display_path": "Оснащение-Клиник",
                "url": "https://example-clinic.ru/kompleksnoe-osnaschenie-meduchrezhdeniy/kompleksnoe-osnaschenie-meditsinskih-kabinetov-i-uchrezhdeniy/",
                "use_retargeting_audience": True,
                "retarg_list_id": 43656879,
                "sitelinks": [
                    ("Оснащение клиник", "https://example-clinic.ru/kompleksnoe-osnaschenie-meduchrezhdeniy/", "Подбор под приказы Минздрава", "kompl"),
                    ("Каталог с РУ РФ", "https://example-clinic.ru/shop/", "Официальный дистрибьютор", "shop"),
                    ("Спецпредложения", "https://example-clinic.ru/special_offers/", "Скидки и отсрочка для клиник", "spec"),
                    ("О компании", "https://example-clinic.ru/o-nas/", "Поставки и лизинг по РФ", "about"),
                ],
                "ads": [
                    ("Комплексное оснащение клиник", "КП с НДС за 15 минут", "Возвращайтесь в DemoMed! Подбор под приказы Минздрава, доставка, монтаж и сервис.", "9P3Vnf4hdCMr6DEdsSh14Q", None),
                    ("Медтехника по приказам Минздрава", "Лизинг 0% под ключ", "Полный пакет документов для лицензирования. Свыше 500 моделей с РУ на складе РФ.", "2x_RnrTlOk_NUgbM4WURjQ", None),
                    ("Смотрели технику в DemoMed?", "Фиксируем цену в КП", "Официальный дистрибьютор. Сертификаты, ввод в эксплуатацию и обучение врачей.", "-GxcPbFz5G3XGoGcKFTPxw", None),
                ],
            },
            {
                "slug": "DemoMed_comen_oxy",
                "name": "DemoMed, НДА Comen, OXYTERRA и Похожие",
                "regions": [225],
                "display_path": "DemoMed-Поставки",
                "url": "https://example-clinic.ru/kompleksnoe-osnaschenie-meduchrezhdeniy/kompleksnoe-osnaschenie-meditsinskih-kabinetov-i-uchrezhdeniy/",
                "seed_kws": [
                    "DemoMed медоборудование",
                    "ооо DemoMed",
                    "DemoMed официальный сайт",
                    "DemoMed сервис",
                    "наркозно дыхательный аппарат comen ax 500",
                    "наркозный аппарат comen ax400",
                    "гипоксикатор oxyterra купить",
                    "анализатор газов крови gastat pro",
                    "кровати медицинские DemoBeds",
                    "нейростимулятор neuro msx",
                ],
                "sitelinks": [
                    ("НДА Comen AX-500", "https://example-clinic.ru/reanimatsionnoe-oborudovanie/narkozno-dyhatelnye-apparaty/narkozno-dyhatelnyy-apparat-comen-ax-500/", "Наркозные аппараты с РУ РФ", "comen"),
                    ("Аппарат OXYTERRA", "https://example-clinic.ru/reabilitatsiya/oxyterra/", "Гипокситерапия для клиник", "oxy"),
                    ("GASTAT-Pro анализ", "https://example-clinic.ru/laboratornoe-oborudovanie/analizatory-gazov-krovi-i-elektrolitov/gastat-pro-analizator-gazov-krovi-i-elektrolitov/", "Анализатор газов крови в РФ", "gastat"),
                    ("Кровати DemoBeds", "https://example-clinic.ru/meditsinskaya-mebel/krovati-meditsinskie/", "Функциональные кровати с РУ", "stavr"),
                ],
                "ads": [
                    ("ООО DemoMed — медоборудование", "Дистрибьютор по РФ", "НДА Comen AX-500, гипоксикаторы OXYTERRA, анализаторы GASTAT-Pro. КП с НДС за 1ч!", "QLrukVvItHG-rGHb6fOYfg", "https://example-clinic.ru/kompleksnoe-osnaschenie-meduchrezhdeniy/kompleksnoe-osnaschenie-meditsinskih-kabinetov-i-uchrezhdeniy/"),
                    ("НДА Comen AX-500 и ИВЛ с РУ РФ", "В наличии и сервис", "Оснащение реанимации и операционных от DemoMed. Лизинг и пусконаладка по РФ!", "QLrukVvItHG-rGHb6fOYfg", "https://example-clinic.ru/reanimatsionnoe-oborudovanie/narkozno-dyhatelnye-apparaty/narkozno-dyhatelnyy-apparat-comen-ax-500/"),
                    ("Гипоксикаторы OXYTERRA с РУ РФ", "КП от дилера с НДС", "Аппараты интервальной гипокситерапии OXYTERRA, Neuro-MSX, кровати DemoBeds в РФ.", "ViNXiSML2Rh1VXRxPpCqNQ", "https://example-clinic.ru/reabilitatsiya/oxyterra/"),
                ],
            },
        ],
    },
    {
        "code": "c6",
        "name": "РСЯ | Холодный охват по горячим ключам",
        "channel": "RSY_ONLY",
        "strategy_mode": "WB_MAXIMUM_CLICKS",
        "bid_ceiling": 28,
        "cpa_rub": 1300,
        "mob_modifier": 60,
        "min_weekly": 2000,
        "max_weekly": 4500,
        "base_share": 0.07,
        "donors": ["709883596", "713894067", "100000099", "704748793"],
        "display_path": "Охват-DemoMed",
        "default_url": "https://example-clinic.ru/shop/",
        "subgroups": [
            {"slug": "rsy_locomotives", "name": "РСЯ Горячие локомотивы (Инжекторы/Офт)", "regions": [225], "url": "https://example-clinic.ru/inzhektory/inzhektor-sinopower-s/", "seed_kws": ["купить инжектор sinopower s", "инжектор для кт цена", "авторефрактометр hrk 1 купить", "оптический когерентный томограф цена", "кольпоскоп медицинский купить кп"], "h1": "КТ-инжекторы и офтальмология для клиник", "h2": "В наличии с РУ РФ — КП за 15 мин", "txt": "Поставка с НДС, пусконаладка и обучение врачей от ООО DemoMed."},
            {"slug": "rsy_heavy_service", "name": "РСЯ Тяжёлое B2B и Сервис/Трубки КТ", "regions": [225], "url": "https://example-clinic.ru/radiology_and_radiography/rentgenovskie-apparaty/rentgenovskiy-apparat-drgem-diamond-expert/", "seed_kws": ["цифровой рентген аппарат купить", "комплексное оснащение клиники под ключ", "рентгеновская трубка кт купить", "техническое обслуживание медтехники", "ангиограф медицинский цена"], "h1": "Рентгены, КТ-трубки и оснащение клиник", "h2": "Тендер B2B, 44-ФЗ и сервис по РФ", "txt": "Официальный дистрибьютор и лицензированный сервис DemoMed. Запросите КП!"},
        ],
    },
]

BASE_B2B_NEGATIVES = [
    "авито", "бу", "бесплатно", "своими руками", "инструкция", "руководство", "паспорт скачать",
    "скачать", "pdf", "фото", "картинка", "видео", "ютуб", "youtube", "отзывы", "форум",
    "википедия", "реферат", "курсовая", "диплом", "презентация", "обучение", "курсы",
    "вакансия", "вакансии", "работа", "резюме", "зарплата", "алиэкспресс", "aliexpress",
    "ozon", "озон", "wildberries", "вайлдберриз", "wb", "яндекс маркет", "сбермегамаркет",
    "домашний", "для дома", "бытовой", "игрушка", "детский", "ветаптека", "ветеринарный",
    "взять в аренду", "прокат", "лизинг для физлиц", "чертеж", "схема электрическая",
    "поверка", "калибровка", "лежачих", "адреса", "телефоны",
]
SALES_ONLY_EXTRA_NEGATIVES = ["ремонт своими", "поломка", "ошибка код", "запчасти бу"]
SERVICE_KEEP_TOKENS = {"ремонт", "сервис", "обслуживание", "то", "запчасти", "трубка", "трубки", "инженер", "договор", "монтаж", "пусконаладка"}
JUNK_QUERY_PATTERNS = re.compile(r"\b(авито|скачать|реферат|курсов|википед|отзыв|форум|ваканс|работ|резюме|зарплат|своими руками|инструкц|паспорт|чертеж|фото|видео|алиэкспресс|ozon|wildberries|дом|домашн|бытов|ветеринар|nav)\b", re.I)
COMMERCIAL_B2B_HINT = re.compile(r"\b(купить|цена|стоимость|кп|коммерческ|клиник|больниц|медцентр|постав|тендер|44\s*фз|223\s*фз|официальн|дистрибьютор|ру\s*рф|москв|спб|росси|наличи|заказ)\b", re.I)

EXTRA_RSY_EXCLUDED_SITES = [
    "dzen.ru", "zen.yandex.ru", "games.yandex.ru", "mail.ru", "ok.ru",
    "vk.com", "avito.ru", "youla.ru", "irecommend.ru", "otzovik.com", "drive2.ru",
    "woman.ru", "babyblog.ru", "playground.ru", "pikabu.ru", "fishki.net",
    "com.yandex.games", "com.outfit7", "com.kiloo", "com.playrix", "com.fingersoft",
]


def _dp(token: str, service: str, method: str, params: dict) -> dict:
    from app.campaign_advisor import _direct_post
    return _direct_post(token, service, method, params) or {}


def _dp_raw(token: str, service: str, method: str, params: dict) -> dict:
    from app.campaign_advisor import _direct_post_raw
    return _direct_post_raw(token, service, method, params) or {}


def backup_current_cabinet(db=None, save_file: bool = True) -> dict:
    own_db = db is None
    sess = db or SessionLocal()
    try:
        tok = get_direct_token()
        if not tok:
            return {"ok": False, "error": "Не найден токен Директа"}

        sess.commit()
        print("-> [Architect] Загрузка кампаний, групп, ключей, объявлений из Директа...", flush=True)
        camps = ((_dp_raw(tok, "campaigns", "get", {
            "SelectionCriteria": {},
            "FieldNames": ["Id", "Name", "State", "Status", "StatusPayment", "StatusClarification", "Type", "DailyBudget", "StartDate", "NegativeKeywords", "ExcludedSites", "Notification"],
            "TextCampaignFieldNames": ["BiddingStrategy", "Settings", "CounterIds"],
            "UnifiedCampaignFieldNames": ["BiddingStrategy", "Settings", "CounterIds"],
            "DynamicTextCampaignFieldNames": ["BiddingStrategy"],
            "SmartCampaignFieldNames": ["BiddingStrategy"],
        }).get("result") or {}).get("Campaigns") or [])

        cids = [int(c["Id"]) for c in camps if c.get("Id")]
        adgroups, keywords, ads, bidmods = [], [], [], []
        for i in range(0, len(cids), 10):
            ch = cids[i:i+10]
            adgroups.extend(((_dp_raw(tok, "adgroups", "get", {
                "SelectionCriteria": {"CampaignIds": ch},
                "FieldNames": ["Id", "CampaignId", "Name", "RegionIds", "NegativeKeywords", "Status", "ServingStatus", "Type"],
            }).get("result") or {}).get("AdGroups") or []))
            keywords.extend(((_dp_raw(tok, "keywords", "get", {
                "SelectionCriteria": {"CampaignIds": ch},
                "FieldNames": ["Id", "CampaignId", "AdGroupId", "Keyword", "State", "Status", "Bid", "ContextBid"],
            }).get("result") or {}).get("Keywords") or []))
            ads.extend(((_dp_raw(tok, "ads", "get", {
                "SelectionCriteria": {"CampaignIds": ch},
                "FieldNames": ["Id", "CampaignId", "AdGroupId", "State", "Status", "Type"],
                "TextAdFieldNames": ["Title", "Title2", "Text", "Href", "DisplayUrlPath", "VCardId", "SitelinkSetId", "BusinessId"],
            }).get("result") or {}).get("Ads") or []))
            bidmods.extend(((_dp_raw(tok, "bidmodifiers", "get", {
                "SelectionCriteria": {"CampaignIds": ch},
                "FieldNames": ["Id", "CampaignId", "AdGroupId", "Type", "Level"],
                "MobileAdjustmentFieldNames": ["BidModifier"],
                "DemographicsAdjustmentFieldNames": ["Gender", "Age", "BidModifier"],
                "RetargetingAdjustmentFieldNames": ["RetargetingConditionId", "BidModifier"],
            }).get("result") or {}).get("BidModifiers") or []))

        sitelinks = ((_dp_raw(tok, "sitelinks", "get", {"FieldNames": ["Id", "Sitelinks"]}).get("result") or {}).get("SitelinksSets") or [])
        retarg = ((_dp_raw(tok, "retargetinglists", "get", {"FieldNames": ["Id", "Name", "Type", "IsAvailable", "Description", "Rules"]}).get("result") or {}).get("RetargetingLists") or [])
        vcards = ((_dp_raw(tok, "vcards", "get", {"FieldNames": ["Id", "CompanyName", "City", "Phone", "WorkTime"]}).get("result") or {}).get("VCards") or [])

        db_camps = [
            {col.name: str(getattr(c, col.name)) for col in DirectCampaign.__table__.columns}
            for c in sess.query(DirectCampaign).all()
        ]
        sess.commit()
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        snap = {
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "campaigns": camps,
            "adgroups": adgroups,
            "keywords": keywords,
            "ads": ads,
            "bidmodifiers": bidmods,
            "sitelinks": sitelinks,
            "retargetinglists": retarg,
            "vcards": vcards,
            "db_campaigns": db_camps,
        }
        st_comp = save_compressed_snapshot(sess, "direct_backup", "pre_6camp", ts, snap)
        save_compressed_snapshot(sess, "direct_backup", "pre_6camp", "latest", snap)
        sess.commit()

        file_path = ""
        if save_file:
            bdir = Path("/app/backups")
            bdir.mkdir(parents=True, exist_ok=True)
            fpath = bdir / f"direct_backup_{ts}.json.gz"
            with gzip.open(fpath, "wt", encoding="utf-8") as gz:
                json.dump(snap, gz, ensure_ascii=False)
            file_path = str(fpath)

        log_ai_operation(
            sess,
            category="architect",
            action="backup_cabinet",
            status="ok",
            summary=f"Снят полный бэкап: кампаний={len(camps)}, групп={len(adgroups)}, ключей={len(keywords)}, объявл={len(ads)}",
            details={"ts": ts, "file": file_path, **st_comp},
        )
        return {
            "ok": True,
            "ts": ts,
            "file": file_path,
            "counts": {
                "campaigns": len(camps),
                "adgroups": len(adgroups),
                "keywords": len(keywords),
                "ads": len(ads),
                "sitelinks": len(sitelinks),
            },
            "snapshot": snap,
        }
    finally:
        if own_db:
            sess.close()


def _collect_donor_metrics(db, days: int = 90) -> dict:
    from app.main import build_campaign_lookups, match_direct_campaign, parse_dt_safe, translate_status, tier_from_status
    d_cut = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    cut_dt = datetime.now() - timedelta(days=days)
    metrics = defaultdict(lambda: {"cost": 0, "clicks": 0, "impr": 0, "dconv": 0, "leads": 0, "t1": 0, "t2": 0, "deals": 0, "won": 0, "pipe": 0})
    for st in db.query(DirectStat).filter(DirectStat.date >= d_cut).all():
        b = metrics[str(st.campaign_id)]
        b["cost"] += int(st.cost or 0)
        b["clicks"] += int(st.clicks or 0)
        b["impr"] += int(st.impressions or 0)
        b["dconv"] += int(st.conversions or 0)

    by_id, by_nl, by_n = build_campaign_lookups(db.query(DirectCampaign).all())
    seen_l, seen_t1, seen_t2, seen_d = defaultdict(set), defaultdict(set), defaultdict(set), defaultdict(set)
    for ev in db.query(Event).all():
        if parse_dt_safe(ev.time) < cut_dt:
            continue
        mc = match_direct_campaign({"utm_campaign": ev.utm_campaign, "utm_content": ev.utm_content}, by_id, by_nl, by_n)
        if not mc:
            continue
        cid = str(mc)
        if ev.lead_id:
            seen_l[cid].add(str(ev.lead_id))
            t = ev.lead_tier or tier_from_status(ev.status)
            if t == "1 ур. Целевой":
                seen_t1[cid].add(str(ev.lead_id))
            elif t == "2 ур. Торгующий":
                seen_t2[cid].add(str(ev.lead_id))
        if ev.entity_type == "Сделка" and int(ev.amount or 0) > 0 and str(ev.entity_id) not in seen_d[cid]:
            seen_d[cid].add(str(ev.entity_id))
            if translate_status(ev.status, is_deal=True) == "Сделка успешна":
                metrics[cid]["won"] += int(ev.amount or 0)
            else:
                metrics[cid]["pipe"] += int(ev.amount or 0)
    for cid in set(seen_l) | set(seen_d):
        metrics[cid]["leads"] = len(seen_l[cid])
        metrics[cid]["t1"] = len(seen_t1[cid])
        metrics[cid]["t2"] = len(seen_t2[cid])
        metrics[cid]["deals"] = len(seen_d[cid])
    return metrics


def compute_32k_portfolio_plan(db, days: int = 90, total_weekly: int = TOTAL_WEEKLY_BUDGET_RUB) -> dict:
    total_weekly = max(3000, int(total_weekly or TOTAL_WEEKLY_BUDGET_RUB))
    m_by_c = _collect_donor_metrics(db, days=days)
    items = []
    for spec in MASTER_SPECS:
        agg = {"cost": 0, "clicks": 0, "dconv": 0, "leads": 0, "t1": 0, "t2": 0, "deals": 0, "won": 0, "pipe": 0}
        for dcid in spec["donors"]:
            dm = m_by_c.get(dcid) or {}
            for k in agg:
                agg[k] += int(dm.get(k) or 0)

        # Экономический скоринг кластера для перераспределения пула 32 000 ₽/нед
        won_score = min(4.0, agg["won"] / 400_000.0)
        pipe_score = min(2.5, agg["pipe"] / 25_000_000.0)
        t1_score = min(3.0, (agg["t1"] * 1.2 + agg["t2"] * 0.6))
        lead_score = min(2.5, agg["leads"] * 0.08)
        eff_score = 1.0 + won_score + pipe_score + t1_score + lead_score
        if spec["code"] == "c1":
            eff_score = max(eff_score, 2.2)
        elif spec["code"] in ("c5", "c6"):
            eff_score = max(1.1, min(eff_score * 0.55, 1.9))

        raw_w = spec["base_share"] * 0.6 + (eff_score / 12.0) * 0.4
        items.append({"spec": spec, "agg": agg, "raw_w": raw_w, "eff_score": round(eff_score, 2)})

    # Нормализация строго в total_weekly с уважением min/max границ и кратностью 100 ₽
    scale = total_weekly / TOTAL_WEEKLY_BUDGET_RUB
    bounds = []
    for it in items:
        mn = max(300, int(round(it["spec"]["min_weekly"] * scale / 100.0) * 100))
        mx = max(mn, int(round(it["spec"]["max_weekly"] * scale / 100.0) * 100))
        bounds.append([mn, mx])

    tot_raw = sum(it["raw_w"] for it in items) or 1.0
    budgets = []
    for idx, it in enumerate(items):
        mn, mx = bounds[idx]
        w_val = int(round((total_weekly * it["raw_w"] / tot_raw) / 100.0) * 100)
        budgets.append(max(mn, min(mx, w_val)))

    # Доводка точной суммы до total_weekly шагами по 100 ₽
    guard = 0
    while sum(budgets) != total_weekly and guard < 500:
        guard += 1
        diff = total_weekly - sum(budgets)
        step = 100 if diff > 0 else -100
        cand_idxs = sorted(
            range(len(items)),
            key=lambda i: items[i]["eff_score"],
            reverse=(diff > 0),
        )
        moved = False
        for i in cand_idxs:
            mn, mx = bounds[i]
            nxt = budgets[i] + step
            if mn <= nxt <= mx and nxt >= 300:
                budgets[i] = nxt
                moved = True
                break
        if not moved:
            budgets[cand_idxs[0]] = max(300, budgets[cand_idxs[0]] + diff)
            break

    plan_rows = []
    for idx, it in enumerate(items):
        sp = it["spec"]
        wb = budgets[idx]
        cpa = min(int(sp["cpa_rub"]), max(300, int(wb * 0.28)))
        ag = it["agg"]
        plan_rows.append({
            "code": sp["code"],
            "name": sp["name"],
            "channel": sp["channel"],
            "strategy_mode": sp["strategy_mode"],
            "weekly_budget_rub": wb,
            "monthly_budget_rub": round(wb * 30 / 7),
            "target_cpa_rub": cpa,
            "bid_ceiling_rub": sp["bid_ceiling"],
            "mob_modifier": sp["mob_modifier"],
            "eff_score": it["eff_score"],
            "history_90d": ag,
        })
    return {
        "ok": True,
        "days": days,
        "total_weekly_budget_rub": sum(r["weekly_budget_rub"] for r in plan_rows),
        "total_monthly_budget_rub": round(sum(r["weekly_budget_rub"] for r in plan_rows) * 30 / 7),
        "campaigns": plan_rows,
    }


_TOXIC_ARCH_KWS = {"cd15", "vanb", "цами", "арц", "виллин", "easyprep", "медоборудование", "медицинское оборудование", "пермед", "праймбиомед", "ооо медэкс", "эрбаскан", "i-stat", "инъектор инсулиновый", "мтл это"}

def _clean_kw_for_cluster(raw_kw: str, strict_comm: bool = False) -> str:
    s = sanitize_direct_keyword(raw_kw, fix_typos=True, preserve_operators=False, max_words=7)
    low_s = (s or "").lower().strip()
    if not low_s or low_s in _TOXIC_ARCH_KWS or any(m in low_s for m in ("отзывы", "инсулинов", "глюкометр", "катетер", " мтл это", "электроинструмент")):
        return ""
    if not s or len(s) < 3:
        return ""
    if JUNK_QUERY_PATTERNS.search(s):
        return ""
    if strict_comm and not COMMERCIAL_B2B_HINT.search(s):
        return ""
    return s


def _build_master_sitelinks(master_code: str, spec: dict) -> list:
    subgroups = spec.get("subgroups") or []
    u1 = subgroups[0]["url"] if len(subgroups) > 0 else spec["default_url"]
    u2 = subgroups[1]["url"] if len(subgroups) > 1 else "https://example-clinic.ru/kompleksnoe-osnashchenie/"
    raw_links = [
        ("Каталог техники", "https://example-clinic.ru/shop/", "Все позиции с РУ Минздрава РФ", "catalog"),
        ("Запрос КП с НДС", u1, "Расчёт стоимости и сроков за 15 минут", "kp"),
        ("Сервис и ТО", "https://example-clinic.ru/service/", "Лицензированный сервисный центр РФ", "service"),
        ("Контакты РФ", "https://example-clinic.ru/contacts/", "+7 (900) 000-00-00, Доставка по РФ", "contacts"),
    ]
    if spec["code"] == "c3":
        raw_links[1] = ("Тендер 44-ФЗ", u2, "Техзадания и поставка под ключ", "tender")
    elif spec["code"] == "c4":
        raw_links[0] = ("Ремонт и ТО", "https://example-clinic.ru/service/", "Лицензия Росздравнадзора, выезд по РФ", "service_main")
    out = []
    for title, url, desc, s_slug in raw_links:
        href = build_quality_utm_url(url, master_code, "sitelink", role="sl", sub_slug=s_slug)
        sl_s = sanitize_sitelink_fields(title=title, href=href, description=desc)
        out.append({"Title": sl_s["title"], "Href": sl_s["href"], "Description": sl_s["description"]})
    return out


def build_restructure_plan(db, total_weekly: int = TOTAL_WEEKLY_BUDGET_RUB, use_live_direct: bool = True) -> dict:
    snap = load_compressed_snapshot(db, "direct_backup", "pre_6camp", "latest", as_json=True)
    if (not snap) and use_live_direct:
        bk = backup_current_cabinet(db, save_file=True)
        if not bk.get("ok"):
            return {"ok": False, "error": bk.get("error") or "Ошибка чтения кабинета"}
        snap = bk["snapshot"]
    if not snap:
        return {"ok": False, "error": "Нет бэкапа или доступа к API Директа"}

    budget_plan = compute_32k_portfolio_plan(db, days=90, total_weekly=total_weekly)
    b_by_code = {r["code"]: r for r in budget_plan["campaigns"]}

    old_camps = snap.get("campaigns") or []
    old_kws = snap.get("keywords") or []
    old_ads = snap.get("ads") or []
    old_ags = snap.get("adgroups") or []

    # Собираем общий пул минус-слов и исключённых площадок из всех старых кампаний
    all_old_neg = set()
    all_old_excl = set(EXTRA_RSY_EXCLUDED_SITES)
    for c in old_camps:
        for nw in ((c.get("NegativeKeywords") or {}).get("Items") or []):
            cn = sanitize_direct_negative(str(nw), fix_typos=True)
            if cn:
                all_old_neg.add(cn)
        for dom in ((c.get("ExcludedSites") or {}).get("Items") or []):
            d_cl = str(dom or "").strip().lower()
            if d_cl and "/" not in d_cl and re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,250}\.[a-z]{2,20}", d_cl):
                all_old_excl.add(d_cl)

    # Индексируем старые ключи и посадочные по donor CampaignId
    kw_by_cid = defaultdict(list)
    for k in old_kws:
        if (k.get("State") or "ON") == "ON":
            kw_by_cid[str(k.get("CampaignId"))].append(str(k.get("Keyword") or ""))
    url_by_cid = {}
    for a in old_ads:
        cid_s = str(a.get("CampaignId") or "")
        href = ((a.get("TextAd") or {}).get("Href") or "").split("?")[0].strip()
        if cid_s and href.startswith("http") and cid_s not in url_by_cid:
            url_by_cid[cid_s] = href

    # Скоринг фраз локальной ML
    all_raw_kws = list(dict.fromkeys((k.get("Keyword") or "") for k in old_kws if k.get("Keyword")))[:4000]
    print(f"-> [Architect] Расчёт 32k портфеля и ML-скоринг {len(all_raw_kws)} уникальных ключей...", flush=True)
    ai_scores = {}
    try:
        from app.local_ai import score_queries_with_ai, get_ml_bundle
        ml_b = get_ml_bundle(db)
        sc_res = score_queries_with_ai(ml_b, all_raw_kws)
        if isinstance(sc_res, dict):
            ai_scores = sc_res
    except Exception:
        pass

    masters = []
    for spec in MASTER_SPECS:
        mc = spec["code"]
        bp = b_by_code[mc]
        seen_in_camp = set()
        adgroups_built = []
        tot_kws_c = 0
        tot_ads_c = 0

        for sg in spec["subgroups"]:
            sg_kws = []
            for dcid in (sg.get("match_cids") or []):
                for rk in kw_by_cid.get(dcid, []):
                    if sg.get("brand_only") and not any(bs in rk.lower() for bs in ("DemoMed", "DemoMed", "demomed", "example-clinic", "demomed")):
                        continue
                    ck = _clean_kw_for_cluster(rk, strict_comm=bool(sg.get("strict_commercial")))
                    if ck and ck not in seen_in_camp:
                        seen_in_camp.add(ck)
                        sc_v = float(ai_scores.get(rk, ai_scores.get(ck, 0.5)) or 0.5)
                        sg_kws.append((sc_v, ck))
            for sk in (sg.get("seed_kws") or []):
                ck = _clean_kw_for_cluster(sk, strict_comm=False)
                if ck and ck not in seen_in_camp:
                    seen_in_camp.add(ck)
                    sg_kws.append((0.85, ck))

            sg_kws.sort(key=lambda x: (-x[0], len(x[1])))
            final_kws = [x[1] for x in sg_kws[:200]]

            # Лучший посадочный URL из донора (только HTML, без картинок/404 и редиректов на медиа)
            landing_url = sg["url"]
            bad_donor_fragments = ("angiograf-elektron-akr", ".jpg", ".jpeg", ".png", ".pdf", "kolposkop-napolnyy-binokulyarnyy-knb-04-01led-zenit")
            for dcid in (sg.get("match_cids") or []):
                cand_u = url_by_cid.get(dcid) or ""
                if "example-clinic.ru" in cand_u and not any(bf in cand_u.lower() for bf in bad_donor_fragments):
                    landing_url = cand_u
                    break

            sg_dpath = sg.get("display_path") or spec["display_path"]
            href_ad = build_quality_utm_url(landing_url, mc, sg["slug"], role="ad1")
            if sg.get("ads"):
                ads_list = []
                for idx_a, (t1, t2, txt_a, img_h, ov_u) in enumerate(sg["ads"], 1):
                    h_a = build_quality_utm_url(ov_u or landing_url, mc, sg["slug"], role=f"ad{idx_a}")
                    s_a = sanitize_direct_ad_fields(title1=t1, title2=t2, text=txt_a, href=h_a, display_path=sg_dpath)
                    ad_item = {"Title": s_a["title1"], "Title2": s_a["title2"], "Text": s_a["text"], "Href": s_a["href"], "DisplayUrlPath": s_a["display_path"]}
                    if img_h:
                        ad_item["AdImageHash"] = img_h
                    ads_list.append(ad_item)
            else:
                ad1 = sanitize_direct_ad_fields(title1=sg["h1"], title2=sg["h2"], text=sg["txt"], href=href_ad, display_path=sg_dpath)
                ad2 = sanitize_direct_ad_fields(
                    title1=sg["h1"].split("—")[0].strip()[:40] + " — в наличии",
                    title2="Гарантия, сервис, НДС РФ",
                    text="Официальный дистрибьютор DemoMed. Монтаж, обучение и КП за 15 мин!",
                    href=href_ad,
                    display_path=sg_dpath,
                )
                ads_list = [
                    {"Title": ad1["title1"], "Title2": ad1["title2"], "Text": ad1["text"], "Href": ad1["href"], "DisplayUrlPath": ad1["display_path"]},
                    {"Title": ad2["title1"], "Title2": ad2["title2"], "Text": ad2["text"], "Href": ad2["href"], "DisplayUrlPath": ad2["display_path"]},
                ]

            sg_sitelinks = None
            if sg.get("sitelinks"):
                sg_sitelinks = []
                for stitle, surl, sdesc, sslug in sg["sitelinks"]:
                    shref = build_quality_utm_url(surl, mc, sg["slug"], role="sl", sub_slug=sslug)
                    sls = sanitize_sitelink_fields(title=stitle, href=shref, description=sdesc)
                    sg_sitelinks.append({"Title": sls["title"], "Href": sls["href"], "Description": sls["description"]})

            tot_kws_c += len(final_kws)
            tot_ads_c += len(ads_list)
            adgroups_built.append({
                "slug": sg["slug"],
                "name": sg["name"][:250],
                "regions": sg.get("regions") or [225],
                "landing_url": landing_url,
                "utm_sample": href_ad,
                "use_retargeting_audience": bool(sg.get("use_retargeting_audience")),
                "retarg_list_id": sg.get("retarg_list_id"),
                "sitelinks": sg_sitelinks,
                "keywords": final_kws,
                "ads": ads_list,
            })

        # Мастер-список минус-слов: для РСЯ (c5/c6) не тащим 500+ поисковых минусов, чтобы не резать сервис/B2B-контекст
        if spec["channel"] == "RSY_ONLY":
            rsy_keep = SERVICE_KEEP_TOKENS | {"фз", "44", "223", "сертификат", "документ", "ру", "характеристика", "параметры", "офтальмолог", "анализатор", "эндоскоп", "газ", "кровь", "гинекология", "узи", "кт", "мрт", "рентген", "инжектор", "окситерра", "oxyterra", "comen", "drgem", "sinopower", "salient", "mrxperion"}
            neg_pool = {w for w in BASE_B2B_NEGATIVES if w not in ("фото", "картинка", "обучение") and not (set(w.split()) & rsy_keep)}
        else:
            neg_pool = set(all_old_neg) | set(BASE_B2B_NEGATIVES)
            if not spec.get("service_mode"):
                neg_pool |= set(SALES_ONLY_EXTRA_NEGATIVES)
            else:
                neg_pool = {w for w in neg_pool if not (set(w.split()) & SERVICE_KEEP_TOKENS)}
        neg_sorted = sorted(neg_pool, key=lambda x: (len(x.split()), len(x), x))
        neg_final, chars_cnt = [], 0
        for w in neg_sorted:
            if len(neg_final) >= 950 or chars_cnt + len(w) + 1 > 19200:
                break
            neg_final.append(w)
            chars_cnt += len(w) + 1

        _bad_own = {"ya.ru", "yandex.ru", "yandex.net", "ya.cc"}
        _seen_ex = set()
        excl_final = []
        if spec["channel"] == "RSY_ONLY":
            for _d in sorted(all_old_excl):
                _dn = _d[4:] if _d.startswith("www.") else _d
                if _dn in _bad_own or _dn.endswith(".yandex.ru") or _dn.startswith("com.") or _dn in _seen_ex:
                    continue
                _seen_ex.add(_dn)
                excl_final.append(_dn)
            excl_final = excl_final[:1000]
        sitelinks_set = _build_master_sitelinks(mc, spec)

        masters.append({
            **bp,
            "display_path": spec["display_path"],
            "counter_id": TARGET_COUNTER_ID,
            "business_id": TARGET_BUSINESS_ID,
            "goal_id": TARGET_GOAL_QUAL if spec["strategy_mode"] == "AVERAGE_CPA" else None,
            "negative_keywords": neg_final,
            "excluded_sites": excl_final,
            "sitelinks": sitelinks_set,
            "bid_modifiers": {
                "bad_crm_retargeting_id": BAD_CRM_RETARG_LIST_ID,
                "age_0_17": 0,
                "mobile": bp["mob_modifier"],
            },
            "adgroups": adgroups_built,
            "keywords_count": tot_kws_c,
            "ads_count": tot_ads_c,
        })

    master_names = {m["name"] for m in masters}
    to_suspend = [
        {"id": c["Id"], "name": c.get("Name"), "state": c.get("State")}
        for c in old_camps
        if c.get("State") == "ON" and c.get("Name") not in master_names
    ]
    already_suspended = [
        {"id": c["Id"], "name": c.get("Name"), "state": c.get("State")}
        for c in old_camps
        if c.get("State") == "SUSPENDED" and c.get("Name") not in master_names
    ]

    plan = {
        "ok": True,
        "mode": "dry_run",
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "total_weekly_budget_rub": sum(m["weekly_budget_rub"] for m in masters),
        "total_monthly_budget_rub": sum(m["monthly_budget_rub"] for m in masters),
        "existing_campaigns_total": len(old_camps),
        "to_suspend_after_launch": to_suspend,
        "already_suspended": already_suspended,
        "masters": masters,
        "utm_standard": masters[1]["adgroups"][0]["utm_sample"] if len(masters) > 1 and masters[1]["adgroups"] else "",
    }
    save_compressed_snapshot(db, "architect_plan", "global", "latest", plan)
    log_ai_operation(
        db,
        category="architect",
        action="dry_run_plan",
        status="dry_run",
        summary=f"Dry-Run план: 6 мастер-кампаний, ровно {plan['total_weekly_budget_rub']} ₽/нед, ключей={sum(m['keywords_count'] for m in masters)}, объявл={sum(m['ads_count'] for m in masters)}, к паузе={len(to_suspend)}",
    )
    return plan


def _ensure_retarg_visitors_list(tok: str) -> int:
    existing = ((_dp_raw(tok, "retargetinglists", "get", {"FieldNames": ["Id", "Name", "IsAvailable"]}).get("result") or {}).get("RetargetingLists") or [])
    for rl in existing:
        if "MA:" in str(rl.get("Name") or ""):
            return int(rl["Id"])
    # Создаём ретаргетинг по микро/макро-целям просмотра/взаимодействия без отправки заявки
    resp = _dp(tok, "retargetinglists", "add", {
        "RetargetingLists": [{
            "Name": "MA: Интересовались оборудованием без заявки (30д)",
            "Description": "Автоматический сегмент для дожима в РСЯ C5",
            "Rules": [
                {"Operator": "ANY", "Arguments": [{"MembershipLifeSpan": 90, "ExternalId": 1008178521}, {"MembershipLifeSpan": 60, "ExternalId": 461147763}, {"MembershipLifeSpan": 60, "ExternalId": 461325016}, {"MembershipLifeSpan": 60, "ExternalId": 468221777}, {"MembershipLifeSpan": 60, "ExternalId": 507052205}, {"MembershipLifeSpan": 60, "ExternalId": 667321601}]},
                {"Operator": "NONE", "Arguments": [{"MembershipLifeSpan": 90, "ExternalId": gid} for gid in [460941672, 667426772, 667427249, 461983730, 669436676, 715865935, 715865939, 665429902, 666033741, 666033941, 666315547, 666315548, 666603666, 666603807, 666603994, 666604197, 666604397, 666604566]] + [{"MembershipLifeSpan": 540, "ExternalId": 1007671655}]},
            ],
        }]
    })
    ar = ((resp.get("result") or {}).get("AddResults") or [{}])[0]
    if ar.get("Id"):
        return int(ar["Id"])
    return 0


def execute_restructure(db=None, *, apply_live: bool = False, archive_old: bool = False, total_weekly: int = TOTAL_WEEKLY_BUDGET_RUB, source: str = "terminal") -> dict:
    own_db = db is None
    sess = db or SessionLocal()
    try:
        with ai_ops_batch(sess, source=source, defer_retrain=True):
            bk = None
            if not apply_live:
                cached_bk = load_compressed_snapshot(sess, "direct_backup", "pre_6camp", "latest", as_json=True)
                sess.commit()
                if isinstance(cached_bk, dict) and cached_bk.get("campaigns"):
                    print("-> [Architect] Используем свежий снимок бэкапа из БД для расчёта Dry-Run...", flush=True)
                    bk = {"ok": True, "counts": {"campaigns": len(cached_bk.get("campaigns") or [])}, "file": "db:direct_backup/pre_6camp/latest", "snapshot": cached_bk}
            if bk is None:
                bk = backup_current_cabinet(sess, save_file=True)
            if not bk.get("ok"):
                return {"ok": False, "error": bk.get("error")}
            plan = build_restructure_plan(sess, total_weekly=total_weekly, use_live_direct=False)
            if not plan.get("ok"):
                return plan
            if not apply_live:
                return {"ok": True, "mode": "dry_run", "backup": bk["counts"], "file": bk.get("file"), "plan": plan}

            tok = get_direct_token()
            if not tok:
                return {"ok": False, "error": "Нет токена Директа"}

            existing_camps = ((_dp_raw(tok, "campaigns", "get", {"SelectionCriteria": {}, "FieldNames": ["Id", "Name", "State"]}).get("result") or {}).get("Campaigns") or [])
            by_name = {c.get("Name"): int(c["Id"]) for c in existing_camps if c.get("Name") and c.get("State") != "ARCHIVED"}
            msk_today = (datetime.utcnow() + timedelta(hours=3)).strftime("%Y-%m-%d")

            retarg_list_id = _ensure_retarg_visitors_list(tok)
            created_summary = []
            new_master_ids = []
            errors = []

            for m in plan["masters"]:
                w_micro = int(m["weekly_budget_rub"]) * 1_000_000
                cap_micro = min(int(m["bid_ceiling_rub"]) * 1_000_000, w_micro)
                cpa_micro = min(int(m["target_cpa_rub"]) * 1_000_000, w_micro)

                if m["strategy_mode"] == "AVERAGE_CPA":
                    bs_obj = {"BiddingStrategyType": "AVERAGE_CPA", "AverageCpa": {"AverageCpa": cpa_micro, "GoalId": TARGET_GOAL_QUAL, "WeeklySpendLimit": w_micro, "BidCeiling": cap_micro}}
                else:
                    bs_obj = {"BiddingStrategyType": "WB_MAXIMUM_CLICKS", "WbMaximumClicks": {"WeeklySpendLimit": w_micro, "BidCeiling": cap_micro}}

                if m["channel"] == "RSY_ONLY":
                    bidding = {"Search": {"BiddingStrategyType": "SERVING_OFF"}, "Network": bs_obj}
                else:
                    bidding = {"Search": bs_obj, "Network": {"BiddingStrategyType": "SERVING_OFF"}}

                tc_obj = {
                    "BiddingStrategy": bidding,
                    "CounterIds": {"Items": [TARGET_COUNTER_ID]},
                    "Settings": [
                        {"Option": "ADD_METRICA_TAG", "Value": "YES"},
                        {"Option": "ADD_OPENSTAT_TAG", "Value": "NO"},
                        {"Option": "ENABLE_AREA_OF_INTEREST_TARGETING", "Value": "YES"},
                    ],
                }

                cid_int = by_name.get(m["name"])
                if not cid_int:
                    add_c = _dp(tok, "campaigns", "add", {
                        "Campaigns": [{
                            "Name": m["name"],
                            "StartDate": msk_today,
                            "Notification": {"EmailSettings": {"Email": NOTIF_EMAIL, "CheckPositionInterval": 60, "WarningBalance": 20, "SendAccountNews": "YES", "SendWarnings": "YES"}},
                            "TextCampaign": tc_obj,
                        }]
                    })
                    cr = ((add_c.get("result") or {}).get("AddResults") or [{}])[0]
                    if cr.get("Id"):
                        cid_int = int(cr["Id"])
                    else:
                        msg = str(add_c.get("error") or cr.get("Errors") or "Ошибка создания кампании")
                        errors.append(f"{m['name']}: {msg}")
                        continue
                else:
                    _dp(tok, "campaigns", "update", {"Campaigns": [{"Id": cid_int, "TextCampaign": tc_obj}]})

                new_master_ids.append(cid_int)

                print(f"-> [Architect] Настройка [{m['code'].upper()}] id={cid_int} ({m['weekly_budget_rub']} ₽/нед)...", flush=True)
                _dp(tok, "campaigns", "update", {"Campaigns": [{"Id": cid_int, "NegativeKeywords": {"Items": m["negative_keywords"][:950]}}]})
                if m["excluded_sites"]:
                    _dp(tok, "campaigns", "update", {"Campaigns": [{"Id": cid_int, "ExcludedSites": {"Items": m["excluded_sites"][:1000]}}]})

                # Быстрые ссылки
                sl_res = _dp(tok, "sitelinks", "add", {"SitelinksSets": [{"Sitelinks": m["sitelinks"]}]})
                sl_id = (((sl_res.get("result") or {}).get("AddResults") or [{}])[0]).get("Id")

                # Существующие группы в кампании (идемпотентность)
                ex_ags = ((_dp_raw(tok, "adgroups", "get", {"SelectionCriteria": {"CampaignIds": [cid_int]}, "FieldNames": ["Id", "Name"]}).get("result") or {}).get("AdGroups") or [])
                ex_ag_by_name = {g.get("Name"): int(g["Id"]) for g in ex_ags if g.get("Name")}

                ads_to_moderate = []
                for ag in m["adgroups"]:
                    ag_id = ex_ag_by_name.get(ag["name"])
                    if not ag_id:
                        ag_add = _dp(tok, "adgroups", "add", {
                            "AdGroups": [{"Name": ag["name"], "CampaignId": cid_int, "RegionIds": ag["regions"]}]
                        })
                        ag_id = (((ag_add.get("result") or {}).get("AddResults") or [{}])[0]).get("Id")
                    if not ag_id:
                        continue
                    ag_id = int(ag_id)

                    if ag.get("keywords"):
                        for ch_i in range(0, len(ag["keywords"]), 150):
                            kw_chunk = [{"Keyword": kw, "AdGroupId": ag_id} for kw in ag["keywords"][ch_i:ch_i+150]]
                            _dp(tok, "keywords", "add", {"Keywords": kw_chunk})
                    elif ag.get("use_retargeting_audience"):
                        at_ok = False
                        target_rl_id = int(ag.get("retarg_list_id") or retarg_list_id or 0)
                        if target_rl_id:
                            at_r = _dp(tok, "audiencetargets", "add", {
                                "AudienceTargets": [{"AdGroupId": ag_id, "RetargetingListId": target_rl_id, "ContextBid": min(28, int(m["bid_ceiling_rub"])) * 1_000_000}]
                            })
                            at_ar = ((at_r.get("result") or {}).get("AddResults") or [{}])[0]
                            at_ok = bool(at_ar.get("Id"))
                        if not at_ok:
                            fb_kws = [{"Keyword": kw, "AdGroupId": ag_id} for kw in ["DemoMed оборудование", "DemoMed каталог", "купить медоборудование с ру"]]
                            _dp(tok, "keywords", "add", {"Keywords": fb_kws})

                    ex_ads = ((_dp_raw(tok, "ads", "get", {"SelectionCriteria": {"AdGroupIds": [ag_id]}, "FieldNames": ["Id"]}).get("result") or {}).get("Ads") or [])
                    if not ex_ads:
                        ad_objs = []
                        for ad_spec in ag["ads"]:
                            ta = {
                                "Title": ad_spec["Title"],
                                "Title2": ad_spec["Title2"],
                                "Text": ad_spec["Text"],
                                "Href": ad_spec["Href"],
                                "DisplayUrlPath": ad_spec["DisplayUrlPath"],
                                "Mobile": "NO",
                                "BusinessId": TARGET_BUSINESS_ID,
                            }
                            ag_sl_id = sl_id
                            if ag.get("sitelinks"):
                                _ag_sl_res = _dp(tok, "sitelinks", "add", {"SitelinksSets": [{"Sitelinks": ag["sitelinks"]}]})
                                ag_sl_id = (((_ag_sl_res.get("result") or {}).get("AddResults") or [{}])[0]).get("Id") or sl_id
                            if ag_sl_id:
                                ta["SitelinkSetId"] = int(ag_sl_id)
                            if ad_spec.get("AdImageHash"):
                                ta["AdImageHash"] = ad_spec["AdImageHash"]
                            ad_objs.append({"AdGroupId": ag_id, "TextAd": ta})
                        ad_res = _dp(tok, "ads", "add", {"Ads": ad_objs})
                        for r_a in ((ad_res.get("result") or {}).get("AddResults") or []):
                            if r_a.get("Id"):
                                ads_to_moderate.append(int(r_a["Id"]))

                if ads_to_moderate:
                    _dp(tok, "ads", "moderate", {"SelectionCriteria": {"Ids": ads_to_moderate}})

                # Корректировки ставок (идемпотентно): -100% на CRM брак (43506760), -100% <18, mobile
                ex_bms = ((_dp_raw(tok, "bidmodifiers", "get", {"SelectionCriteria": {"CampaignIds": [cid_int], "Levels": ["CAMPAIGN"]}, "FieldNames": ["Type"]}).get("result") or {}).get("BidModifiers") or [])
                ex_bm_types = {b.get("Type") for b in ex_bms}
                if "RETARGETING_ADJUSTMENT" not in ex_bm_types:
                    _dp(tok, "bidmodifiers", "add", {"BidModifiers": [{"CampaignId": cid_int, "RetargetingAdjustments": [{"RetargetingConditionId": BAD_CRM_RETARG_LIST_ID, "BidModifier": 0}]}]})
                if "MOBILE_ADJUSTMENT" not in ex_bm_types:
                    _dp(tok, "bidmodifiers", "add", {"BidModifiers": [{"CampaignId": cid_int, "MobileAdjustment": {"BidModifier": int(m["mob_modifier"])}}]})
                if "DEMOGRAPHICS_ADJUSTMENT" not in ex_bm_types:
                    _dp(tok, "bidmodifiers", "add", {"BidModifiers": [{"CampaignId": cid_int, "DemographicsAdjustments": [{"Gender": "GENDER_MALE", "Age": "AGE_0_17", "BidModifier": 0}, {"Gender": "GENDER_FEMALE", "Age": "AGE_0_17", "BidModifier": 0}]}]})

                created_summary.append({"code": m["code"], "id": cid_int, "name": m["name"], "weekly_budget_rub": m["weekly_budget_rub"]})

            # Остановка старых разрозненных кампаний ТОЛЬКО если все 6 мастер-кампаний созданы
            suspended_ids = []
            archived_ids = []
            if len(new_master_ids) == 6 and not errors:
                susp_cands = [int(x["id"]) for x in (plan.get("to_suspend_after_launch") or []) if int(x["id"]) not in new_master_ids]
                if susp_cands:
                    sp = _dp(tok, "campaigns", "suspend", {"SelectionCriteria": {"Ids": susp_cands}})
                    for r_s in ((sp.get("result") or {}).get("SuspendResults") or []):
                        if not r_s.get("Errors") and r_s.get("Id"):
                            suspended_ids.append(int(r_s["Id"]))
                    for sid in suspended_ids:
                        dc = sess.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(sid)).first()
                        if dc:
                            dc.state = "SUSPENDED"
                    sess.commit()

                if archive_old:
                    arch_cands = [int(x["id"]) for x in (plan.get("already_suspended") or [])] + suspended_ids
                    arch_cands = [x for x in set(arch_cands) if x not in new_master_ids]
                    if arch_cands:
                        ar = _dp(tok, "campaigns", "archive", {"SelectionCriteria": {"Ids": arch_cands}})
                        for r_ar in ((ar.get("result") or {}).get("ArchiveResults") or []):
                            if not r_ar.get("Errors") and r_ar.get("Id"):
                                archived_ids.append(int(r_ar["Id"]))

            try:
                from app.main import run_direct_sync_sync
                run_direct_sync_sync("30")
            except Exception:
                pass

            save_compressed_snapshot(sess, "architect_migration", "global", "latest", {
                "applied_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "masters": created_summary,
                "suspended_old": suspended_ids,
                "archived_old": archived_ids,
                "errors": errors,
            })
            log_ai_operation(
                sess,
                source=source,
                category="architect",
                action="apply_6_master_campaigns",
                status="warn" if errors else "ok",
                summary=f"Пересборка завершена: мастер-кампаний={len(created_summary)}/6 (сумма={sum(x['weekly_budget_rub'] for x in created_summary)} ₽/нед), остановлено старых={len(suspended_ids)}, архив={len(archived_ids)}",
                details={"masters": created_summary, "errors": errors[:5]},
                ml_signal={"key": f"arch_apply:{int(time.time())}", "kind": "architect", "text": "Консолидация в 6 мастер-кампаний 32000 руб", "label": 1 if not errors else 0, "weight": 2.0, "reason": "Запуск новой структуры 32 000 ₽/нед"},
            )
            return {
                "ok": len(created_summary) == 6 and not errors,
                "mode": "applied",
                "backup_file": bk.get("file"),
                "masters": created_summary,
                "total_weekly_budget_rub": sum(x["weekly_budget_rub"] for x in created_summary),
                "suspended_old": suspended_ids,
                "archived_old": archived_ids,
                "errors": errors,
            }
    finally:
        if own_db:
            sess.close()


def rebalance_master_portfolio(db, target_weekly: int = TOTAL_WEEKLY_BUDGET_RUB, source: str = "ui") -> dict:
    from app.campaign_advisor import _apply_single_campaign_budget, _ACCOUNT_BUDGET_CACHE
    tok = get_direct_token()
    if not tok:
        return {"ok": False, "error": "Нет токена Директа"}
    target_weekly = max(3000, int(target_weekly or TOTAL_WEEKLY_BUDGET_RUB))
    plan = compute_32k_portfolio_plan(db, days=90, total_weekly=target_weekly)
    live = ((_dp_raw(tok, "campaigns", "get", {"SelectionCriteria": {"States": ["ON"]}, "FieldNames": ["Id", "Name", "Type"]}).get("result") or {}).get("Campaigns") or [])
    by_name = {c.get("Name"): c for c in live}

    applied, errs = [], []
    with ai_ops_batch(db, source=source, defer_retrain=True):
        for r in plan["campaigns"]:
            lc = by_name.get(r["name"])
            if not lc:
                continue
            err = _apply_single_campaign_budget(tok, int(lc["Id"]), lc.get("Type") or "", int(r["weekly_budget_rub"]))
            if err:
                errs.append(f"{r['name']}: {err}")
            else:
                applied.append({"id": lc["Id"], "name": r["name"], "weekly_budget_rub": r["weekly_budget_rub"]})
                dc = db.query(DirectCampaign).filter(DirectCampaign.campaign_id == str(lc["Id"])).first()
                if dc:
                    dc.daily_budget = round(r["weekly_budget_rub"] / 7)
        db.commit()
        _ACCOUNT_BUDGET_CACHE["data"] = None
        log_ai_operation(
            db,
            source=source,
            category="budget",
            action="rebalance_32k",
            status="warn" if errs else "ok",
            summary=f"Перебалансировка портфеля 32 000 ₽/нед: обновлено {len(applied)} кампаний" + (f", ошибок={len(errs)}" if errs else ""),
            details={"applied": applied, "errors": errs},
            ml_signal={"key": f"rebal32k:{int(time.time())}", "kind": "budget_plan", "text": "ИИ-перебалансировка 32000 руб 6 мастер-кампаний", "label": 1 if not errs else 0, "weight": 1.5, "reason": "Динамическая аллокация 32к"},
        )
    if not applied:
        return {"ok": False, "error": "Активные 6 мастер-кампаний ещё не созданы (сначала примените архитектор)", "plan": plan}
    return {"ok": True, "applied": applied, "total_weekly_budget_rub": sum(x["weekly_budget_rub"] for x in applied), "errors": errs}


def main():
    parser = argparse.ArgumentParser(description="SPV Analytics 6-Master-Campaign Direct Architect")
    parser.add_argument("--backup", action="store_true", help="Только снять полный бэкап")
    parser.add_argument("--plan", action="store_true", help="Бэкап + Dry-Run план (без изменений в Директе)")
    parser.add_argument("--apply", action="store_true", help="Создать 6 мастер-кампаний и остановить старые")
    parser.add_argument("--archive-old", action="store_true", help="Архивировать старые остановленные кампании")
    parser.add_argument("--rebalance", action="store_true", help="Перебалансировать 6 мастер-кампаний под 32 000 ₽/нед")
    parser.add_argument("--diagnose", action="store_true", help="Системная AI-диагностика")
    parser.add_argument("--weekly", type=int, default=TOTAL_WEEKLY_BUDGET_RUB)
    args = parser.parse_args()

    db = SessionLocal()
    try:
        if args.diagnose:
            from app.ai_ops_bus import get_ai_ops_feed
            res = get_ai_ops_feed(db, limit=25, include_live_direct=True)
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return
        if args.backup:
            res = backup_current_cabinet(db, save_file=True)
            print(json.dumps({"ok": res["ok"], "counts": res.get("counts"), "file": res.get("file")}, ensure_ascii=False, indent=2))
            return
        if args.rebalance:
            res = rebalance_master_portfolio(db, target_weekly=args.weekly, source="terminal")
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return
        if args.apply:
            res = execute_restructure(db, apply_live=True, archive_old=args.archive_old, total_weekly=args.weekly, source="terminal")
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return

        # По умолчанию Dry-Run (--plan)
        res = execute_restructure(db, apply_live=False, total_weekly=args.weekly, source="terminal")
        if not res.get("ok"):
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return
        pl = res["plan"]
        print(f"\n=== DRY-RUN ПЛАН (БЭКАП: {res.get('file')}) ===")
        print(f"Всего старых кампаний: {pl['existing_campaigns_total']} | Будет остановлено после запуска новых: {len(pl['to_suspend_after_launch'])}")
        print(f"СУММА НЕДЕЛЬНОГО БЮДЖЕТА: {pl['total_weekly_budget_rub']} ₽/нед (~{pl['total_monthly_budget_rub']} ₽/мес)\n")
        for m in pl["masters"]:
            print(f"[{m['code'].upper()}] {m['name']} | {m['channel']} | {m['strategy_mode']} | Бюджет: {m['weekly_budget_rub']} ₽/нед (CPA<={m['target_cpa_rub']}₽, max_cpc={m['bid_ceiling_rub']}₽, mob={m['mob_modifier']}%) | Групп: {len(m['adgroups'])} | Ключей: {m['keywords_count']} | Объявл: {m['ads_count']} | Минус-слов: {len(m['negative_keywords'])} | Площадок искл: {len(m['excluded_sites'])}")
            for ag in m["adgroups"]:
                print(f"    -> {ag['name']} | reg={ag['regions']} | kw={len(ag['keywords'])} | ads={len(ag['ads'])} | url={ag['landing_url']}")
        print("\n=== ЭТАЛОННЫЙ UTM-ШАБЛОН ===")
        print(pl.get("utm_standard") or "")
    finally:
        db.close()


if __name__ == "__main__":
    main()
